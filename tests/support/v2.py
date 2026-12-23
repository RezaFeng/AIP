# -*- coding: utf-8 -*-
"""共享 API v2 极速测试底座：会话级 SQLite 模板库拷贝、密码哈希缓存与统一 HTTP/DB 夹具。"""

import atexit
from collections.abc import AsyncGenerator, Awaitable, Callable, Generator, Sequence
from contextlib import asynccontextmanager, contextmanager
from dataclasses import dataclass
from functools import lru_cache
import inspect
from pathlib import Path
import shutil
import tempfile
from typing import Any

import httpx
import pytest
from sqlalchemy import create_engine
from sqlalchemy.ext.asyncio import AsyncEngine, AsyncSession, async_sessionmaker, create_async_engine

from app.core.config import get_config
from app.core.enums.common import UserRole
from app.core.enums.governance import BuiltinRoleCode
from app.core.password import hash_password
from app.core.tenant import TenantScopeMode, get_tenant_scope, system_cross_tenant_scope, tenant_scope
from app.db.session import get_db_session
from app import models as _app_models  # noqa: F401
from app.main import app as fastapi_app
from app.models.auth import Admin
from app.models.base import Base
from app.models.governance import ResourceGrant
from app.models.provider import ModelCatalog, ProviderConnection
from app.services.agents.service import ensure_system_default_agent
from app.services.auth.rbac import ensure_builtin_roles
from app.services.auth.tenants import enroll_tenant_member, ensure_default_tenant


_AUTO_TENANT_ID: object = object()


@contextmanager
def isolated_auth_hooks() -> Generator[None, None, None]:
    """快照全部 auth 钩子注册表，清空以隔离单测并在退出时完整还原。"""
    import app.services.auth.hooks as _auth_hooks

    registries = (
        _auth_hooks._member_event_listeners,
        _auth_hooks._member_deactivated_callbacks,
        _auth_hooks._member_org_changed_callbacks,
        _auth_hooks._grant_target_validators,
        _auth_hooks._grantee_validators,
        _auth_hooks._grant_revoked_listeners,
        _auth_hooks._approval_webhook_listeners,
        _auth_hooks._asset_publication_adapters,
    )
    snapshots = [reg.capture() for reg in registries]
    _auth_hooks.clear_auth_hooks()
    try:
        yield
    finally:
        _auth_hooks.clear_auth_hooks()
        for reg, snap in zip(registries, snapshots, strict=True):
            reg.restore(snap)


def seed_model(
    db,
    *,
    model_id: int = 1,
    provider_id: int = 1,
    provider_name: str = "test-provider",
    external_id: str = "test-model",
    display_name: str = "测试模型",
    verified_capabilities: Sequence[str] | None = None,
    capability_overrides: dict[str, bool] | None = None,
    context_window: int | None = 32768,
    creator_id: int = 1,
    add_provider: bool = True,
    tenant_id: int | None | object = _AUTO_TENANT_ID,
    published: bool = True,
    grant_to_tenant: bool = True,
) -> ModelCatalog:
    """在测试库中快速写入 ProviderConnection + ModelCatalog（可选同步写入租户级授权）。"""
    if tenant_id is _AUTO_TENANT_ID:
        scope = get_tenant_scope()
        resolved_tenant_id: int | None = scope.tenant_id if scope.mode == TenantScopeMode.TENANT and scope.tenant_id is not None else 1
    else:
        assert tenant_id is None or isinstance(tenant_id, int)
        resolved_tenant_id = tenant_id

    if add_provider:
        db.add(
            ProviderConnection(
                id=provider_id,
                tenant_id=resolved_tenant_id,
                name=provider_name,
                name_key=provider_name.lower(),
                kind="openai_chat",
                base_url="http://127.0.0.1:8000/v1",
                creator_id=creator_id,
                status=1,
                is_deleted=0,
            )
        )

    overrides: dict[str, bool] = {}
    if verified_capabilities is not None:
        vcaps = {str(cap) for cap in verified_capabilities if cap}
        for cap in vcaps:
            overrides[cap] = True
        for cap_name in ("text", "tools", "vision", "reasoning"):
            if cap_name not in vcaps:
                overrides[cap_name] = False
    if capability_overrides:
        overrides.update(capability_overrides)

    model = ModelCatalog(
        id=model_id,
        tenant_id=resolved_tenant_id,
        provider_id=provider_id,
        external_id=external_id,
        display_name=display_name,
        capability_overrides=overrides,
        probe_status="verified" if (verified_capabilities is None or len(verified_capabilities) > 0) else "idle",
        context_window=context_window,
        creator_id=creator_id,
        published_version=1 if published else None,
        status=1,
        is_deleted=0,
    )
    db.add(model)

    if grant_to_tenant and resolved_tenant_id is not None:
        db.add(
            ResourceGrant(
                tenant_id=resolved_tenant_id,
                resource_type="model",
                resource_id=model_id,
                grantee_type="tenant",
                grantee_id=str(resolved_tenant_id),
                access_level="use",
                policy_payload={},
                granted_by_user_id=creator_id,
                version=1,
                status=1,
                is_deleted=0,
            )
        )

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
) -> AsyncGenerator[V2TestEnv, None]:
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
                    (BuiltinRoleCode.TENANT_ADMIN.value,) if spec.role == UserRole.ADMIN else (BuiltinRoleCode.BUILDER.value, BuiltinRoleCode.MEMBER.value)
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


async def initialize_root_budget(
    db: AsyncSession,
    run_id: str,
    *,
    max_total_actions: int | None = None,
    max_model_calls: int | None = None,
    max_total_tokens: int | None = None,
) -> None:
    """Test helper: set root budget limit columns directly on AgentRun."""
    from sqlalchemy import update
    from app.models.run import AgentRun

    values: dict[str, Any] = {}
    if max_total_actions is not None:
        values["root_max_total_actions"] = max_total_actions
    if max_model_calls is not None:
        values["root_max_model_calls"] = max_model_calls
    if max_total_tokens is not None:
        values["root_max_total_tokens"] = max_total_tokens
    if values:
        await db.execute(update(AgentRun).where(AgentRun.id == run_id).values(**values))
        await db.flush()
