# -*- coding: utf-8 -*-
"""工具域 v2 测试：内置能力目录、用户脚本工具 CRUD（If-Match）、AST/Schema 校验、版本列表、环境重建与试运行验证。"""

from pathlib import Path
from unittest.mock import AsyncMock, patch

import pytest

from app.core.enums.common import UserRole
from tests.support.v2 import TestUserSpec, v2_test_env


@pytest.mark.anyio
async def test_builtin_capabilities_and_script_tool_lifecycle(tmp_path: Path):
    async with v2_test_env(
        tmp_path,
        db_name="tools-v2.db",
        users=(
            TestUserSpec(id=1, username="tl-owner", role=UserRole.USER),
            TestUserSpec(id=2, username="tl-other", role=UserRole.USER),
        ),
    ) as env:
        client = env.client
        h1 = env.auth("tl-owner")
        h2 = env.auth("tl-other")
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

        from app.services.sandbox.script_runner import ScriptEnvironment

        # 试运行通过后自动标记 verified=True 且 enabled=True
        fake_backend = AsyncMock()
        fake_backend.aclose = AsyncMock()
        with (
            patch("app.services.tools.user_tools.pin_script_image", new=AsyncMock()),
            patch(
                "app.services.tools.user_tools.require_script_environment",
                new=AsyncMock(return_value=ScriptEnvironment(image="y-point-script-sandbox:1")),
            ),
            patch("app.services.tools.user_tools.get_shared_sandbox_backend", return_value=fake_backend),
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
