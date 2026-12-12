# -*- coding: utf-8 -*-
"""供应商与模型目录 v2 测试：双线协议、直连模型 CRUD、直接能力配置、轻量连通性探活、多槽位默认绑定与引用保护。"""

from pathlib import Path
from unittest.mock import patch

import pytest

from app.core.enums.common import UserRole
from app.models.agent import AgentConfig
from app.schemas.provider import ModelTestOut
from tests.support.v2 import TestUserSpec, v2_test_env


@pytest.mark.anyio
async def test_provider_model_crud_direct_capabilities_defaults_and_connectivity_probe(tmp_path: Path):
    async with v2_test_env(
        tmp_path,
        db_name="providers-v2.db",
        users=(
            TestUserSpec(id=1, username="p-admin", role=UserRole.ADMIN),
            TestUserSpec(id=2, username="p-user", role=UserRole.USER),
        ),
    ) as env:
        client = env.client
        admin_h = env.auth("p-admin")
        user_h = env.auth("p-user")

        # 仅保留 2 种标准线协议，且普通用户无权访问
        kinds = await client.get("/api/v2/providers/kinds", headers=admin_h)
        assert kinds.status_code == 200
        assert [item["kind"] for item in kinds.json()] == ["openai_chat", "openai_responses"]
        assert (await client.get("/api/v2/providers/kinds", headers=user_h)).status_code == 403

        # 创建供应商
        p_resp = await client.post(
            "/api/v2/providers",
            headers=admin_h,
            json={
                "name": "OpenAI-Intranet",
                "kind": "openai_chat",
                "base_url": "http://127.0.0.1:8001/v1",
                "auth_type": "bearer",
                "api_key": "sk-secret-1",
            },
        )
        assert p_resp.status_code == 201, p_resp.text
        provider = p_resp.json()
        assert provider["has_api_key"] is True
        p_etag = p_resp.headers["etag"]

        # Merge Patch 更新：省略 api_key 保留原密钥，传 null 清空密钥
        p_upd1 = await client.post(
            f"/api/v2/providers/{provider['id']}/update",
            headers={**admin_h, "If-Match": p_etag},
            json={"remark": "主力通道"},
        )
        assert p_upd1.status_code == 200
        assert p_upd1.json()["has_api_key"] is True

        p_upd2 = await client.post(
            f"/api/v2/providers/{provider['id']}/update",
            headers={**admin_h, "If-Match": p_upd1.headers["etag"]},
            json={"api_key": None, "auth_type": "none"},
        )
        assert p_upd2.status_code == 200
        assert p_upd2.json()["has_api_key"] is False

        # 创建逻辑模型：默认附带 text/streaming/tools 能力，不再排队后台探活
        m_resp = await client.post(
            "/api/v2/models",
            headers=admin_h,
            json={
                "provider_id": provider["id"],
                "external_id": "Qwen3-32B",
                "display_name": "Qwen3 32B",
                "context_window": 32768,
            },
        )
        assert m_resp.status_code == 201, m_resp.text
        model = m_resp.json()
        assert model["provider_id"] == provider["id"]
        assert model["external_id"] == "Qwen3-32B"
        assert model["probe_status"] == "idle"
        assert set(model["effective_capabilities"]) == {"text", "streaming", "tools"}

        # 批量导入支持直接声明 capabilities（重复项自动跳过）
        imp = await client.post(
            "/api/v2/models/batch-import",
            headers=admin_h,
            json={
                "provider_id": provider["id"],
                "models": [
                    {"external_id": "Qwen3-32B", "display_name": "dup"},
                    {
                        "external_id": "Qwen3-8B",
                        "display_name": "Qwen3 8B",
                        "capabilities": ["text", "streaming", "tools", "reasoning"],
                    },
                ],
            },
        )
        assert imp.status_code == 201, imp.text
        assert len(imp.json()["created"]) == 1
        assert imp.json()["skipped_existing"] == ["Qwen3-32B"]
        imported_id = imp.json()["created"][0]["id"]
        assert set(imp.json()["created"][0]["effective_capabilities"]) == {"text", "streaming", "tools", "reasoning"}

        # POST /models/{id}/probes 执行轻量连通性 Ping 并返回 ModelTestOut
        async def _fake_probe_model(*, target):
            return ModelTestOut(
                model_id=target.model_id,
                external_id=target.external_id,
                available=True,
                latency_ms=42,
                upstream_status_code=200,
                failure=None,
            )

        with patch("app.services.providers.catalog.probe_model", new=_fake_probe_model):
            probe = await client.post(f"/api/v2/models/{model['id']}/probes", headers=admin_h)
        assert probe.status_code == 200, probe.text
        assert probe.json()["available"] is True
        assert probe.json()["latency_ms"] == 42

        m_latest = await client.get(f"/api/v2/models/{model['id']}", headers=admin_h)
        assert m_latest.status_code == 200
        assert m_latest.json()["probe_status"] == "verified"

        # 直接更新能力清单与覆写项
        m_upd = await client.post(
            f"/api/v2/models/{model['id']}/update",
            headers={**admin_h, "If-Match": m_latest.headers["etag"]},
            json={"capabilities": ["text", "tools"], "capability_overrides": {"vision": True, "tools": False}},
        )
        assert m_upd.status_code == 200, m_upd.text
        assert set(m_upd.json()["effective_capabilities"]) == {"text", "vision"}

        # 普通用户仅可见具备 text 生效能力的模型
        avail_for_user = await client.get("/api/v2/models?available_only=true", headers=user_h)
        assert avail_for_user.status_code == 200
        assert {m["id"] for m in avail_for_user.json()["items"]} == {model["id"], imported_id}

        # 多槽位默认绑定（4 槽位）
        set_def = await client.post(
            "/api/v2/models/defaults/update",
            headers=admin_h,
            json={"chat_default": model["id"], "summary_default": imported_id},
        )
        assert set_def.status_code == 200
        assert set_def.json() == {
            "chat_default": model["id"],
            "summary_default": imported_id,
            "embedding_default": None,
            "rerank_default": None,
        }

        # 引用保护：被 Agent 引用的模型禁止删除
        async with env.sessions.begin() as db:
            db.add(
                AgentConfig(
                    owner_id=1,
                    name="Ref Guard Agent",
                    default_model_id=model["id"],
                    summary_model_id=imported_id,
                    fallback_model_ids=[imported_id],
                    system_prompt="hi",
                    status=1,
                    is_deleted=0,
                )
            )
        imp_latest = await client.get(f"/api/v2/models/{imported_id}", headers=admin_h)
        del_blocked = await client.post(
            f"/api/v2/models/{imported_id}/delete",
            headers={**admin_h, "If-Match": imp_latest.headers["etag"]},
        )
        assert del_blocked.status_code == 409
        assert del_blocked.json()["code"] == "MODEL_IN_USE"
