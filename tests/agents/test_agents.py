# -*- coding: utf-8 -*-
"""智能体域 v2 测试：CRUD、If-Match 乐观锁、所有权隔离、Skill 绑定健康度与系统默认助手。"""

from pathlib import Path

import pytest

from app.core.enums.common import UserRole
from tests.support.v2 import TestUserSpec, v2_test_env


@pytest.mark.anyio
async def test_agent_crud_bindings_health_and_isolation(tmp_path: Path):
    async with v2_test_env(
        tmp_path,
        db_name="agents-v2.db",
        users=(
            TestUserSpec(id=1, username="ag-admin", role=UserRole.ADMIN),
            TestUserSpec(id=2, username="ag-owner", role=UserRole.USER),
            TestUserSpec(id=3, username="ag-other", role=UserRole.USER),
        ),
        seed_default_model=True,
        seed_default_agent=True,
    ) as env:
        client = env.client
        admin_h = env.auth("ag-admin")
        owner_h = env.auth("ag-owner")
        other_h = env.auth("ag-other")

        # 创建智能体
        created = await client.post(
            "/api/v2/agents",
            headers=owner_h,
            json={
                "name": "合同审查专员",
                "category": "法务",
                "system_prompt": "你是严谨的合同审查助手 v1",
                "default_model_id": 1,
                "enabled": True,
            },
        )
        assert created.status_code == 201, created.text
        agent = created.json()
        aid = agent["id"]
        assert created.headers["etag"] == '"v1"'

        # 跨用户隔离：非所有者不可读写
        assert (await client.get(f"/api/v2/agents/{aid}", headers=other_h)).status_code == 404
        assert (
            await client.post(
                f"/api/v2/agents/{aid}/update",
                headers={**other_h, "If-Match": '"v1"'},
                json={"name": "窃取"},
            )
        ).status_code == 404

        # 筛选检索
        filtered = await client.get("/api/v2/agents?q=合同&category=法务&enabled=true", headers=owner_h)
        assert filtered.status_code == 200
        assert filtered.json()["total"] == 1

        # 更新智能体并递增 ETag
        upd = await client.post(
            f"/api/v2/agents/{aid}/update",
            headers={**owner_h, "If-Match": '"v1"'},
            json={"system_prompt": "你是严谨的合同审查助手 v2"},
        )
        assert upd.status_code == 200, upd.text
        assert upd.headers["etag"] == '"v2"'
        assert "v2" in upd.json()["system_prompt"]

        # Skill 绑定健康检查与升级端点保持可用
        health = await client.get(f"/api/v2/agents/{aid}/bindings/health", headers=owner_h)
        assert health.status_code == 200
        assert health.json()["outdated_count"] == 0

        upgrade = await client.post(
            f"/api/v2/agents/{aid}/bindings/upgrade",
            headers={**owner_h, "If-Match": upd.headers["etag"]},
            json={},
        )
        assert upgrade.status_code == 200, upgrade.text
        assert upgrade.json()["upgraded_skills"] == 0

        # 个人专属默认主控 Leader Agent：每人拥有独立私有实例且均可编辑，互不可见
        u_def = await client.get("/api/v2/platform/default-agent", headers=owner_h)
        assert u_def.status_code == 200
        assert u_def.json()["can_edit"] is True
        assert u_def.json()["config"] is not None

        a_def = await client.get("/api/v2/platform/default-agent", headers=admin_h)
        assert a_def.status_code == 200
        assert a_def.json()["can_edit"] is True
        assert a_def.json()["id"] != u_def.json()["id"]

        # 普通用户可更新自己的 Leader Agent，不影响管理员的 Leader Agent
        u_def_upd = await client.post(
            "/api/v2/platform/default-agent/update",
            headers={**owner_h, "If-Match": u_def.headers["etag"]},
            json={"welcome_message": "普通用户的专属主控欢迎语"},
        )
        assert u_def_upd.status_code == 200, u_def_upd.text
        assert u_def_upd.json()["welcome_message"] == "普通用户的专属主控欢迎语"

        # 管理员更新自己的 Leader Agent
        a_def_upd = await client.post(
            "/api/v2/platform/default-agent/update",
            headers={**admin_h, "If-Match": a_def.headers["etag"]},
            json={"welcome_message": "欢迎使用 Y-Point v2"},
        )
        assert a_def_upd.status_code == 200
        assert a_def_upd.json()["welcome_message"] == "欢迎使用 Y-Point v2"

        # 互不可访问或编辑对方的个人 Leader Agent
        assert (await client.get(f"/api/v2/agents/{a_def.json()['id']}", headers=owner_h)).status_code == 404
        assert (
            await client.post(
                f"/api/v2/agents/{a_def.json()['id']}/update",
                headers={**owner_h, "If-Match": a_def_upd.headers["etag"]},
                json={"welcome_message": "越权修改"},
            )
        ).status_code == 404

        # 软删除智能体（需 If-Match）
        deleted = await client.post(
            f"/api/v2/agents/{aid}/delete",
            headers={**owner_h, "If-Match": upgrade.headers["etag"]},
        )
        assert deleted.status_code == 204
        assert (await client.get(f"/api/v2/agents/{aid}", headers=owner_h)).status_code == 404
