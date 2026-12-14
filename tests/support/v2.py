# -*- coding: utf-8 -*-
"""共享 API v2 极速测试底座：会话级 SQLite 模板库拷贝、密码哈希缓存与统一 HTTP/DB 夹具。"""

import atexit
from collections.abc import AsyncIterator, Awaitable, Callable, Sequence
from contextlib import asynccontextmanager
from dataclasses import dataclass
from functools import lru_cache
import inspect
from pathlib import Path
import shutil
import tempfile

import httpx
import pytest
from sqlalchemy import create_engine
from sqlalchemy.ext.asyncio import AsyncEngine, AsyncSession, async_sessionmaker, create_async_engine

from app.core.config import get_config
from app.core.enums.common import UserRole
from app.core.enums.governance import BuiltinRoleCode
from app.core.password import hash_password
from app.core.tenant import system_cross_tenant_scope, tenant_scope
from app.db.session import get_db_session
from app import models as _app_models  # noqa: F401
from app.main import app as fastapi_app
from app.models.auth import Admin
from app.models.base import Base
from app.models.provider import ModelCatalog, ProviderConnection
from app.services.agents.service import ensure_system_default_agent
from app.services.auth.rbac import ensure_builtin_roles
from app.services.auth.tenants import enroll_tenant_member, ensure_default_tenant


def seed_model(
    db,
    *,
    model_id: int = 1,
    provider_id: int = 1,
    provider_name: str = "test-provider",
    external_id: str = "test-model",
    display_name: str = "测试模型",
    verified_capabilities: Sequence[str] = ("text", "tools"),
    capability_overrides: dict[str, bool] | None = None,
    context_window: int | None = 32768,
    creator_id: int = 1,
    add_provider: bool = True,
) -> ModelCatalog:
    """在测试库中快速写入 ProviderConnection + ModelCatalog。"""
    if add_provider:
        db.add(
            ProviderConnection(
                id=provider_id,
                name=provider_name,
                name_key=provider_name.lower(),
                kind="openai_chat",
                base_url="http://127.0.0.1:8000/v1",
                creator_id=creator_id,
                status=1,
                is_deleted=0,
            )
        )
    vcaps = list(verified_capabilities)
    model = ModelCatalog(
        id=model_id,
        provider_id=provider_id,
        external_id=external_id,
        display_name=display_name,
        verified_capabilities=vcaps,
        capability_overrides=dict(capability_overrides or {}),
        probe_status="verified" if vcaps else "idle",
        context_window=context_window,
        creator_id=creator_id,
        status=1,
        is_deleted=0,
    )
    db.add(model)
    return model

_TEMPLATE_DB_PATH: Path | None = None


def _ensure_template_sqlite_db() -> Path:
    """每个测试进程仅建表一次，生成空 Schema 模板 SQLite 文件供各用例毫秒级拷贝。"""
    global _TEMPLATE_DB_PATH
    if _TEMPLATE_DB_PATH is not None and _TEMPLATE_DB_PATH.exists():
        return _TEMPLATE_DB_PATH
    tpl_dir = Path(tempfile.mkdtemp(prefix="ypoint-test-tpl-"))
    atexit.register(shutil.rmtree, tpl_dir, True)
    tpl_path = tpl_dir / "template.db"
    engine = create_engine(f"sqlite:///{tpl_path}")
    try:
        Base.metadata.create_all(engine)
    finally:
        engine.dispose()
    _TEMPLATE_DB_PATH = tpl_path
    return tpl_path


def copy_template_sqlite_db(target: Path) -> Path:
    """将预建 Schema 模板库拷贝到目标路径，避免单用例重复执行 create_all。"""
    target.parent.mkdir(parents=True, exist_ok=True)
    shutil.copyfile(_ensure_template_sqlite_db(), target)
    return target


def create_test_sqlite_engine(db_path: Path) -> AsyncEngine:
    """创建指向独立拷贝模板 SQLite 文件的异步数据库引擎。"""
    copy_template_sqlite_db(db_path)
    return create_async_engine(f"sqlite+aiosqlite:///{db_path}")


@lru_cache(maxsize=32)
def cached_password_hash(password: str) -> str:
    """按明文缓存测试密码哈希，避免重复计算 bcrypt。"""
    return hash_password(password)


@dataclass(frozen=True)
class TestUserSpec:
    """测试用户初始化规格。"""

    __test__ = False

    id: int
    username: str
    role: UserRole = UserRole.USER
    password: str = "StrongPass123!"
    nickname: str | None = None
    mail: str | None = None


@dataclass
class V2TestEnv:
    """统一的 API v2 隔离测试环境句柄。"""

    sessions: async_sessionmaker[AsyncSession]
    client: httpx.AsyncClient
    headers: dict[str, dict[str, str]]

    def auth(self, username: str) -> dict[str, str]:
        """返回指定测试用户的 Bearer 鉴权头。"""
        return self.headers[username]


@asynccontextmanager
async def v2_test_env(
    tmp_path: Path,
    *,
    db_name: str = "v2.db",
    users: Sequence[TestUserSpec] = (
        TestUserSpec(id=1, username="admin", role=UserRole.ADMIN),
        TestUserSpec(id=2, username="user", role=UserRole.USER),
    ),
    seed_default_model: bool = False,
    seed_default_agent: bool = False,
    seed: Callable[[AsyncSession], Awaitable[None] | None] | None = None,
    login_users: bool = True,
    monkeypatch: pytest.MonkeyPatch | None = None,
    sandbox_storage: bool = False,
) -> AsyncIterator[V2TestEnv]:
    """构建隔离 SQLite、ASGI 客户端与测试用户的公共 API v2 测试环境。"""
    if sandbox_storage:
        assert monkeypatch is not None, "启用 sandbox_storage 时必须传入 monkeypatch"
        cfg = get_config()
        sandbox_dir = tmp_path / "sandbox-store"
        sandbox_dir.mkdir(mode=0o700, exist_ok=True)
        monkeypatch.setattr(cfg, "SANDBOX_STORAGE_DIR", str(sandbox_dir))

    engine = create_test_sqlite_engine(tmp_path / db_name)
    sessions = async_sessionmaker(engine, expire_on_commit=False)

    with system_cross_tenant_scope("v2_test_env_bootstrap"):
        async with sessions.begin() as db:
            tenant, root_org = await ensure_default_tenant(db)
            await ensure_builtin_roles(db)
            for spec in users:
                fields: dict[str, object] = {
                    "id": spec.id,
                    "username": spec.username,
                    "password": cached_password_hash(spec.password),
                    "role": spec.role,
                    "status": 1,
                    "is_deleted": 0,
                }
                if spec.nickname is not None:
                    fields["nickname"] = spec.nickname
                if spec.mail is not None:
                    fields["mail"] = spec.mail
                db.add(Admin(**fields))
            await db.flush()
            for spec in users:
                role_codes = (
                    (BuiltinRoleCode.TENANT_ADMIN.value,)
                    if spec.role == UserRole.ADMIN
                    else (BuiltinRoleCode.BUILDER.value, BuiltinRoleCode.MEMBER.value)
                )
                await enroll_tenant_member(
                    db,
                    tenant_id=tenant.id,
                    user_id=spec.id,
                    primary_org_unit_id=root_org.id,
                    role_codes=role_codes,
                )

    with tenant_scope(1):
        if seed_default_model or seed is not None:
            async with sessions.begin() as db:
                if seed_default_model:
                    seed_model(
                        db,
                        model_id=1,
                        provider_id=1,
                        external_id="qwen3",
                        display_name="Qwen3",
                        creator_id=1,
                    )
                if seed is not None:
                    result = seed(db)
                    if inspect.isawaitable(result):
                        await result

        if seed_default_agent:
            async with sessions.begin() as db:
                for spec in users:
                    await ensure_system_default_agent(db, owner_id=spec.id)

        async def override_db():
            async with sessions() as db:
                yield db

        fastapi_app.dependency_overrides[get_db_session] = override_db
        try:
            async with httpx.AsyncClient(
                transport=httpx.ASGITransport(app=fastapi_app),
                base_url="http://testserver",
            ) as client:
                headers: dict[str, dict[str, str]] = {}
                if login_users:
                    for spec in users:
                        resp = await client.post(
                            "/api/v2/auth/tokens",
                            json={
                                "identifier": spec.username,
                                "password": spec.password,
                            },
                        )
                        assert resp.status_code == 201, resp.text
                        headers[spec.username] = {
                            "Authorization": f"Bearer {resp.json()['access_token']}",
                        }
                yield V2TestEnv(sessions=sessions, client=client, headers=headers)
        finally:
            fastapi_app.dependency_overrides.pop(get_db_session, None)
            await engine.dispose()
