# -*- coding: utf-8 -*-
"""工具域 v2 测试：平台内置能力目录查询与已下线用户脚本工具路由确认。"""

from pathlib import Path

import pytest

from app.core.enums.common import UserRole
from tests.support.v2 import TestUserSpec, v2_test_env


@pytest.mark.anyio
async def test_builtin_capabilities_catalog(tmp_path: Path):
    async with v2_test_env(
        tmp_path,
        db_name="tools-v2.db",
        users=(TestUserSpec(id=1, username="tl-owner", role=UserRole.USER),),
    ) as env:
        client = env.client
        h1 = env.auth("tl-owner")

        caps = await client.get("/api/v2/builtin-capabilities", headers=h1)
        assert caps.status_code == 200
        items = caps.json()
        names = {item["model_name"] for item in items}
        assert {"search_tools", "write_plan", "ask_user_question", "execute_python", "read_file", "run_command"} <= names
        assert all(isinstance(item["description"], str) and item["description"] for item in items)

        # 旧版自定义用户脚本工具路由已彻底下线
        removed = await client.get("/api/v2/script-tools", headers=h1)
        assert removed.status_code == 404
