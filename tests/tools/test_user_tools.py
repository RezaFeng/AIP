# -*- coding: utf-8 -*-
"""工具域 v2 测试：内置能力目录、用户脚本工具 CRUD（If-Match）、AST/Schema 校验、版本列表、环境重建与试运行验证。"""

from contextlib import asynccontextmanager
from pathlib import Path
from unittest.mock import AsyncMock, patch

import httpx
import pytest
from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine

from app.core.enums.common import UserRole
from app.core.password import hash_password
from app.db.session import get_db_session
from app.main import app
from app.models.auth import Admin
from app.models.base import Base


@asynccontextmanager
async def _tools_env(tmp_path: Path):
    engine = create_async_engine(f"sqlite+aiosqlite:///{tmp_path / 'tools-v2.db'}")
    sessions = async_sessionmaker(engine, expire_on_commit=False)
    async with engine.begin() as conn:
        await conn.run_sync(Base.metadata.create_all)
    async with sessions.begin() as db:
        db.add(Admin(id=1, username="tl-owner", password=hash_password("StrongPass123!"), role=UserRole.USER, status=1, is_deleted=0))
        db.add(Admin(id=2, username="tl-other", password=hash_password("StrongPass123!"), role=UserRole.USER, status=1, is_deleted=0))

    async def override_db():
        async with sessions() as db:
            yield db

    app.dependency_overrides[get_db_session] = override_db
    try:
        async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://testserver") as client:
            h1 = {"Authorization": f"Bearer {(await client.post('/api/v2/auth/tokens', json={'identifier': 'tl-owner', 'password': 'StrongPass123!'})).json()['access_token']}"}
            h2 = {"Authorization": f"Bearer {(await client.post('/api/v2/auth/tokens', json={'identifier': 'tl-other', 'password': 'StrongPass123!'})).json()['access_token']}"}
            yield client, h1, h2
    finally:
        app.dependency_overrides.pop(get_db_session, None)
        await engine.dispose()


@pytest.mark.anyio
async def test_builtin_capabilities_and_script_tool_lifecycle(tmp_path: Path):
    async with _tools_env(tmp_path) as (client, h1, h2):
        # 平台内置能力目录
        caps = await client.get("/api/v2/builtin-capabilities", headers=h1)
        assert caps.status_code == 200
        assert len(caps.json()) >= 1

        # 拒绝语法错误的 Python 脚本
        bad_syntax = await client.post(
            "/api/v2/script-tools",
            headers=h1,
            json={
                "name": "bad_py",
                "display_name": "坏脚本",
                "description": "语法错误",
                "input_schema": {"type": "object", "properties": {}},
                "script_language": "python",
                "source_code": "def broken(:",
            },
        )
        assert bad_syntax.status_code == 400

        # 创建合法脚本工具（初始私有、未验证、停用）
        created = await client.post(
            "/api/v2/script-tools",
            headers=h1,
            json={
                "name": "word_count",
                "display_name": "词数统计",
                "description": "统计文本词数",
                "input_schema": {"type": "object", "properties": {"text": {"type": "string"}}, "required": ["text"]},
                "script_language": "python",
                "source_code": "import json, sys\ndata = json.load(sys.stdin)\nprint(json.dumps({'words': len(data['text'].split())}))\n",
            },
        )
        assert created.status_code == 201, created.text
        tool = created.json()
        tid = tool["id"]
        assert tool["visibility"] == "private"
        assert tool["verified"] is False
        assert created.headers["etag"] == '"v1"'

        # 非所有者不可见
        assert (await client.get(f"/api/v2/script-tools/{tid}", headers=h2)).status_code == 404

        # 试运行通过后自动标记 verified=True 且 enabled=True
        fake_backend = AsyncMock()
        fake_backend.aclose = AsyncMock()
        with (
            patch("app.services.tools.user_tools.pin_script_image", new=AsyncMock()),
            patch("app.services.tools.user_tools.require_script_environment", new=AsyncMock(return_value=None)),
            patch("app.services.tools.user_tools.resolve_default_sandbox_backend", return_value=fake_backend),
            patch("app.services.tools.user_tools.run_script", new=AsyncMock(return_value='{"words": 2}')),
        ):
            tested = await client.post(f"/api/v2/script-tools/{tid}/test", headers=h1, json={"arguments": {"text": "hello world"}})
        assert tested.status_code == 200, tested.text
        assert tested.json()["result"] == '{"words": 2}'

        detail = await client.get(f"/api/v2/script-tools/{tid}", headers=h1)
        assert detail.json()["verified"] is True
        assert detail.json()["enabled"] is True

        # If-Match 乐观锁更新描述与公开可见性（生成 v2）
        upd = await client.post(
            f"/api/v2/script-tools/{tid}/update",
            headers={**h1, "If-Match": detail.headers["etag"]},
            json={"description": "统计英文词数 v2", "visibility": "public"},
        )
        assert upd.status_code == 200
        assert upd.json()["current_version"] == 2
        assert upd.headers["etag"] == '"v2"'

        # 版本历史查询 + 公开工具对其他用户可见（隐藏源码）
        versions = await client.get(f"/api/v2/script-tools/{tid}/versions", headers=h1)
        assert versions.status_code == 200 and len(versions.json()) == 2

        other_view = await client.get(f"/api/v2/script-tools/{tid}", headers=h2)
        assert other_view.status_code == 200
        assert other_view.json()["source_code"] is None

        # 删除脚本工具（需 If-Match）
        deleted = await client.post(f"/api/v2/script-tools/{tid}/delete", headers={**h1, "If-Match": '"v2"'})
        assert deleted.status_code == 204
        assert (await client.get(f"/api/v2/script-tools/{tid}", headers=h1)).status_code == 404
