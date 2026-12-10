# -*- coding: utf-8 -*-
"""供应商与模型目录 v2 测试：双线协议、直连模型 CRUD、If-Match、批量导入串行探活、人工覆写、多槽位默认绑定与引用保护。"""

from pathlib import Path
from unittest.mock import patch

import pytest

from app.core.enums.common import UserRole
from app.core.enums.model import ModelCapability, ModelProbeStatus
from app.models.agent import AgentConfig
from app.models.provider import ModelCatalog
from app.schemas.provider import ModelTestOut
from app.services.providers.probe import recover_stuck_probes, wait_provider_probes
from tests.support.v2 import TestUserSpec, v2_test_env


@pytest.mark.anyio
async def test_provider_model_crud_overrides_defaults_and_probes(tmp_path: Path):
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

        # 创建逻辑模型（直连 provider_id + external_id，关闭 auto_probe 以验证初始 idle 状态）
        m_resp = await client.post(
            "/api/v2/models",
            headers=admin_h,
            json={
                "provider_id": provider["id"],
                "external_id": "Qwen3-32B",
                "display_name": "Qwen3 32B",
                "context_window": 32768,
                "auto_probe": False,
            },
        )
        assert m_resp.status_code == 201, m_resp.text
        model = m_resp.json()
        assert model["provider_id"] == provider["id"]
        assert model["external_id"] == "Qwen3-32B"
        assert model["probe_status"] == "idle"
        assert model["capabilities_verified"] is False
        assert model["effective_capabilities"] == []

        # 批量导入并自动排队串行探活（重复项自动跳过）
        probe_order: list[str] = []

        async def _fake_auto_probe(*, target, capabilities=None):
            probe_order.append(target.external_id)
            caps = capabilities or [ModelCapability.TEXT, ModelCapability.STREAMING, ModelCapability.TOOLS]
            return [
                (
                    cap,
                    ModelTestOut(
                        model_id=target.model_id,
                        external_id=target.external_id,
                        available=True,
                        latency_ms=42,
                        upstream_status_code=200,
                        failure=None,
                    ),
                    idx == 0,
                )
                for idx, cap in enumerate(caps)
            ]

        with patch("app.services.providers.probe.probe_model_capabilities_auto", new=_fake_auto_probe):
            imp = await client.post(
                "/api/v2/models/batch-import",
                headers=admin_h,
                json={
                    "provider_id": provider["id"],
                    "auto_probe": True,
                    "models": [
                        {"external_id": "Qwen3-32B", "display_name": "dup"},
                        {"external_id": "Qwen3-8B", "display_name": "Qwen3 8B"},
                    ],
                },
            )
            assert imp.status_code == 201, imp.text
            assert len(imp.json()["created"]) == 1
            assert imp.json()["created"][0]["probe_status"] == "queued"
            assert imp.json()["skipped_existing"] == ["Qwen3-32B"]
            await wait_provider_probes(provider["id"], timeout=5.0)

        imported_id = imp.json()["created"][0]["id"]
        assert probe_order == ["Qwen3-8B"]
        imported_after = await client.get(f"/api/v2/models/{imported_id}", headers=admin_h)
        assert imported_after.status_code == 200
        assert imported_after.json()["probe_status"] == "verified"
        assert set(imported_after.json()["verified_capabilities"]) == {"text", "streaming", "tools"}

        # 同步能力探活 + 人工能力覆写（capability_overrides 合并为 effective_capabilities）
        with patch("app.services.providers.catalog.probe_model_capabilities_auto", new=_fake_auto_probe):
            probe = await client.post(
                f"/api/v2/models/{model['id']}/probes",
                headers=admin_h,
                json={"capabilities": ["text", "tools"]},
            )
        assert probe.status_code == 200, probe.text
        assert set(probe.json()["verified_capabilities"]) == {"text", "tools"}
        assert probe.json()["probe_status"] == "verified"

        m_latest = await client.get(f"/api/v2/models/{model['id']}", headers=admin_h)
        m_upd = await client.post(
            f"/api/v2/models/{model['id']}/update",
            headers={**admin_h, "If-Match": m_latest.headers["etag"]},
            json={"capability_overrides": {"vision": True, "tools": False}},
        )
        assert m_upd.status_code == 200, m_upd.text
        assert set(m_upd.json()["effective_capabilities"]) == {"text", "vision"}

        # 普通用户仅可见已具备 text 生效能力的模型
        avail_for_user = await client.get("/api/v2/models?available_only=true", headers=user_h)
        assert avail_for_user.status_code == 200
        assert set(m["id"] for m in avail_for_user.json()["items"]) == {model["id"], imported_id}

        # 网关调用记录分页
        calls = await client.get(f"/api/v2/models/{model['id']}/gateway-calls?page=1&page_size=10", headers=admin_h)
        assert calls.status_code == 200
        assert calls.json()["total"] >= 1

        # 多槽位默认绑定（4 槽位，不含 ocr_default）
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

        # 引用保护：被 Agent 的 summary_model_id / fallback_model_ids 引用的模型禁止删除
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


@pytest.mark.anyio
async def test_recover_stuck_probes_resets_queued_and_probing_models(tmp_path: Path):
    async with v2_test_env(
        tmp_path,
        db_name="recover-probes.db",
        users=(TestUserSpec(id=1, username="rp-admin", role=UserRole.ADMIN),),
        seed_default_model=True,
    ) as env:
        async with env.sessions.begin() as db:
            m = await db.get(ModelCatalog, 1)
            assert m is not None
            m.probe_status = ModelProbeStatus.PROBING.value
            m.verified_capabilities = []

        recovered = await recover_stuck_probes(env.sessions)
        assert recovered == 1

        async with env.sessions() as db:
            m_after = await db.get(ModelCatalog, 1)
            assert m_after is not None
            assert m_after.probe_status == ModelProbeStatus.IDLE.value
