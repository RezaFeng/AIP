# -*- coding: utf-8 -*-
"""供应商与模型目录 v2 测试：双线协议、直连模型 CRUD、直接能力配置、轻量连通性探活、多槽位默认绑定与引用保护。"""

from pathlib import Path
from unittest.mock import patch

import pytest
from pydantic_ai.exceptions import ModelContextWindowExceededError

from app.core.enums.common import UserRole
from app.core.enums.governance import GrantAccessLevel, GranteeType, ResourceType
from app.models.agent import AgentConfig
from app.schemas.provider import ModelTestOut
from app.services.auth.grants import upsert_resource_grant
from app.services.auth.hooks import get_asset_publication_adapter
from app.services.providers.dialects import (
    ProviderContextOverflowError,
    get_standard_model,
    list_standard_models,
    normalize_standard_model_id,
    resolve_effective_context_window,
)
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

        # 创建逻辑模型：默认从 Pydantic AI 原生 ModelProfile 派生能力（Qwen3 原生含 reasoning/vision/structured_output），不再排队后台探活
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
        assert model["owner_scope"] == "tenant"
        assert model["publish_status"] == "draft"
        assert model["published_version"] is None
        assert {"text", "streaming", "tools", "vision", "structured_output", "reasoning"} <= set(model["native_capabilities"])
        assert set(model["effective_capabilities"]) == set(model["native_capabilities"])

        # 批量导入支持能力差量覆写（重复项自动跳过）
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
                        "capability_overrides": {"vision": False, "reasoning": True},
                    },
                ],
            },
        )
        assert imp.status_code == 201, imp.text
        assert len(imp.json()["created"]) == 1
        assert imp.json()["skipped_existing"] == ["Qwen3-32B"]
        imported_id = imp.json()["created"][0]["id"]
        assert "reasoning" in imp.json()["created"][0]["effective_capabilities"]
        assert "vision" not in imp.json()["created"][0]["effective_capabilities"]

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

        # 差量更新能力覆写项（关闭 tools/vision/reasoning）
        m_upd = await client.post(
            f"/api/v2/models/{model['id']}/update",
            headers={**admin_h, "If-Match": m_latest.headers["etag"]},
            json={"capability_overrides": {"vision": True, "tools": False, "reasoning": False}},
        )
        assert m_upd.status_code == 200, m_upd.text
        assert "vision" in m_upd.json()["effective_capabilities"]
        assert "tools" not in m_upd.json()["effective_capabilities"]
        assert "reasoning" not in m_upd.json()["effective_capabilities"]

        # 未发布模型普通用户在消费态不可见；发布并授权给本租户后可见
        avail_before = await client.get("/api/v2/models?available_only=true", headers=user_h)
        assert avail_before.status_code == 200
        assert avail_before.json()["items"] == []

        adapter = get_asset_publication_adapter(ResourceType.MODEL.value)
        assert adapter is not None
        async with env.sessions.begin() as db:
            for mid in (model["id"], imported_id):
                ver, snap, digest = await adapter.capture_publish_snapshot(db, mid)
                await adapter.commit_publication(db, mid, target_version=ver, snapshot=snap, snapshot_sha256=digest)
                await upsert_resource_grant(
                    db,
                    tenant_id=1,
                    resource_type=ResourceType.MODEL,
                    resource_id=mid,
                    grantee_type=GranteeType.TENANT,
                    grantee_id="1",
                    access_level=GrantAccessLevel.USE,
                    granted_by_user_id=1,
                    skip_validators=True,
                )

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

        # 引用保护：被 Agent 引用且未传迁移策略的模型禁止删除，并返回结构化引用摘要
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
        assert del_blocked.json()["data"]["total_agents"] == 1
        assert del_blocked.json()["data"]["agents"][0]["usage_fields"] == ["summary", "fallback"]


@pytest.mark.anyio
async def test_capability_overrides_respected_across_all_six_sites(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
):
    """[Audit P1-2] 验证 capability_overrides（vision/tools 开与关）在 6 个消费点全部经 effective_capabilities() 生效。"""
    import hashlib
    import io
    from uuid import uuid4

    from PIL import Image
    from pydantic_ai import Tool

    from app.core.enums.artifact import ArtifactOrigin, ArtifactState
    from app.core.enums.model import ModelKind, ProviderKind
    from app.core.enums.tool import RecoveryPolicy, ToolEffect
    from app.core.http import CustomException
    from app.core.settings import AppSettings, ArtifactStorageSettings
    from app.models.artifact import Artifact
    from app.models.auth import Admin
    from app.models.mcp import McpConnection, McpConnectionTool, RunMcpTool
    from app.services.mcp.bindings import compute_mcp_schema_hash
    from app.models.provider import ModelCatalog, ProviderConnection
    from app.schemas.agent import AgentCreateIn, AgentMcpConnectionIn, AgentUpdateIn
    from app.schemas.agent_session import SessionCreateIn, SessionRunCreateIn
    from app.services.agents.service import create_agent_config, update_agent_config
    from app.services.artifacts.blob import write_bytes_blob
    from app.services.mcp.tool_source import McpToolSource
    from app.services.runtime.attempts import claim_run
    from app.services.runtime.lifecycle import create_run
    from app.services.sandbox.mounts import MAX_WORKSPACE_IMAGE_BYTES
    from app.services.sessions.execution import create_session_run
    from app.services.sessions.service import create_agent_session
    from app.services.tools.builtin.workspace import WorkspaceToolSource
    from app.services.tools.bindings import (
        ToolContext,
        ToolRegistry,
        ToolSourceContext,
    )
    from tests.support.artifacts import StaticCodeSandbox

    async with v2_test_env(
        tmp_path,
        db_name="capability-overrides.db",
        users=(TestUserSpec(id=1, username="cap-admin", role=UserRole.ADMIN),),
    ) as env:
        png_buf = io.BytesIO()
        Image.new("RGB", (8, 8), color=(10, 20, 30)).save(png_buf, format="PNG")
        png_bytes = png_buf.getvalue()
        storage_key = uuid4().hex
        await write_bytes_blob(storage_key, png_bytes)

        async with env.sessions.begin() as db:
            provider = ProviderConnection(
                name="cap-provider",
                name_key="cap-provider",
                kind=ProviderKind.OPENAI_CHAT,
                base_url="http://127.0.0.1:8001/v1",
                auth_type="none",
                creator_id=1,
                status=1,
                is_deleted=0,
            )
            db.add(provider)
            await db.flush()

            # 模型 A：通过 capability_overrides 显式开启 vision/tools
            model_on = ModelCatalog(
                provider_id=provider.id,
                external_id="override-on",
                display_name="Override ON",
                model_kind=ModelKind.CHAT,
                capability_overrides={"vision": True, "tools": True},
                published_version=1,
                creator_id=1,
                status=1,
                is_deleted=0,
            )
            # 模型 B：通过 capability_overrides 同时关闭 tools 与 vision
            model_off = ModelCatalog(
                provider_id=provider.id,
                external_id="override-off",
                display_name="Override OFF",
                model_kind=ModelKind.CHAT,
                capability_overrides={"vision": False, "tools": False},
                published_version=1,
                creator_id=1,
                status=1,
                is_deleted=0,
            )
            # 模型 C：保留原生 tools，仅通过 capability_overrides 关闭 vision（验证 workspace FileSystem.max_media_bytes）
            model_vision_off = ModelCatalog(
                provider_id=provider.id,
                external_id="override-vision-off",
                display_name="Override Vision OFF",
                model_kind=ModelKind.CHAT,
                capability_overrides={"vision": False},
                published_version=1,
                creator_id=1,
                status=1,
                is_deleted=0,
            )
            db.add_all([model_on, model_off, model_vision_off])
            await db.flush()
            for seeded in (model_on, model_off, model_vision_off):
                await upsert_resource_grant(
                    db,
                    tenant_id=1,
                    resource_type=ResourceType.MODEL,
                    resource_id=seeded.id,
                    grantee_type=GranteeType.TENANT,
                    grantee_id="1",
                    access_level=GrantAccessLevel.USE,
                    granted_by_user_id=1,
                    skip_validators=True,
                )

            conn = McpConnection(
                owner_id=1,
                name="cap-mcp",
                config={"url": "https://mcp.example/v1", "transport": "streamable_http", "auth_type": "none"},
                enabled=True,
                status=1,
                is_deleted=0,
            )
            db.add(conn)
            await db.flush()
            conn_tool = McpConnectionTool(
                connection_id=conn.id,
                remote_name="remote_ping",
                description="ping",
                input_schema={"type": "object", "properties": {}},
                effect=ToolEffect.READ,
                enabled=True,
                status=1,
                is_deleted=0,
            )
            db.add(conn_tool)
            await db.flush()

            img_artifact = Artifact(
                id=str(uuid4()),
                owner_id=1,
                filename="pic.png",
                media_type="image/png",
                byte_size=len(png_bytes),
                sha256=hashlib.sha256(png_bytes).hexdigest(),
                storage_key=storage_key,
                source=ArtifactOrigin.UPLOAD,
                state=ArtifactState.READY,
                status=1,
                is_deleted=0,
            )
            db.add(img_artifact)

            run = await create_run(
                db,
                1,
                input_text="cap-check",
                model_id=model_on.id,
                agent_builtin_capabilities=["code_execution"],
            )
            claimed = await claim_run(db, run.id)
            db.add(
                RunMcpTool(
                    run_id=claimed.id,
                    connection_id=conn.id,
                    connection_tool_id=conn_tool.id,
                    remote_name="remote_ping",
                    display_name="mcp_remote_ping",
                    description="ping",
                    input_schema_hash=compute_mcp_schema_hash(conn_tool.input_schema),
                    effect=ToolEffect.READ,
                    requires_approval=False,
                    status=1,
                    is_deleted=0,
                )
            )
            await db.flush()
            model_on_id, model_off_id, model_vision_off_id, conn_id, art_id, run_id = (
                model_on.id,
                model_off.id,
                model_vision_off.id,
                conn.id,
                img_artifact.id,
                claimed.id,
            )

        sandbox_mgr = StaticCodeSandbox([]).manager()
        app_settings = AppSettings(artifact=ArtifactStorageSettings())

        # 1) WorkspaceToolSource (app/services/tools/builtin/workspace.py)
        async with env.sessions() as db:
            m_on = await db.get(ModelCatalog, model_on_id)
            m_off = await db.get(ModelCatalog, model_off_id)
            m_vis_off = await db.get(ModelCatalog, model_vision_off_id)
            run_row = await db.get(type(claimed), run_id)
            assert m_on is not None and m_off is not None and m_vis_off is not None and run_row is not None
            ws = WorkspaceToolSource()
            caps_on = await ws.capabilities(
                db,
                run_row,
                context=ToolSourceContext(
                    sessions=env.sessions,
                    settings=app_settings,
                    sandbox_manager=sandbox_mgr,
                    model=m_on,
                ),
            )
            caps_off = await ws.capabilities(
                db,
                run_row,
                context=ToolSourceContext(
                    sessions=env.sessions,
                    settings=app_settings,
                    sandbox_manager=sandbox_mgr,
                    model=m_off,
                ),
            )
            caps_vis_off = await ws.capabilities(
                db,
                run_row,
                context=ToolSourceContext(
                    sessions=env.sessions,
                    settings=app_settings,
                    sandbox_manager=sandbox_mgr,
                    model=m_vis_off,
                ),
            )
            assert caps_on[1].max_media_bytes == MAX_WORKSPACE_IMAGE_BYTES
            assert caps_off == ()
            assert caps_vis_off[1].max_media_bytes == 1

        # 2) ToolRegistry.resolve (app/services/tools/registry.py)
        seen_registry_vision: list[bool | None] = []

        def _capture_factory(ctx: ToolContext) -> Tool[object]:
            seen_registry_vision.append(ctx.supports_vision)

            async def _noop() -> str:
                return "ok"

            return Tool(_noop, name="cap_probe", takes_ctx=False)

        from app.services.auth.authorization import ToolDefinition
        from app.services.tools.bindings import build_tool_spec

        registry = ToolRegistry()
        registry.register(
            build_tool_spec(
                ToolDefinition(
                    name="cap_probe",
                    effect=ToolEffect.READ,
                    recovery=RecoveryPolicy.SAFE,
                ),
                factory=_capture_factory,
                enabled=lambda _r: True,
                require_active_on_resolve=False,
            )
        )
        async with env.sessions() as db:
            m_on = await db.get(ModelCatalog, model_on_id)
            m_off = await db.get(ModelCatalog, model_off_id)
            run_row = await db.get(type(claimed), run_id)
            assert m_on is not None and m_off is not None and run_row is not None
            await registry.resolve(db, run_row, env.sessions, model=m_on)
            await registry.resolve(db, run_row, env.sessions, model=m_off)
        assert seen_registry_vision == [True, False]

        # 3) McpToolSource.extra_toolsets (app/services/mcp/tool_source.py)
        seen_mcp_vision: list[bool] = []
        mcp_src = McpToolSource()

        def _capture_mcp(self, *, supports_vision: bool, **_kwargs):
            seen_mcp_vision.append(supports_vision)
            return object()

        monkeypatch.setattr(McpToolSource, "_build_connection_toolset", _capture_mcp)
        async with env.sessions() as db:
            m_on = await db.get(ModelCatalog, model_on_id)
            m_off = await db.get(ModelCatalog, model_off_id)
            run_row = await db.get(type(claimed), run_id)
            assert m_on is not None and m_off is not None and run_row is not None
            await mcp_src.extra_toolsets(
                db,
                run_row,
                context=ToolSourceContext(sessions=env.sessions, settings=app_settings, model=m_on),
            )
            await mcp_src.extra_toolsets(
                db,
                run_row,
                context=ToolSourceContext(sessions=env.sessions, settings=app_settings, model=m_off),
            )
        assert seen_mcp_vision == [True, False]

        # 4) & 5) Agent create + update validation (app/services/agents/service.py x2)
        mcp_binding = [AgentMcpConnectionIn(connection_id=conn_id)]
        async with env.sessions() as db:
            # 创建：tools 覆写关闭 -> 409
            with pytest.raises(CustomException) as exc_create:
                await create_agent_config(
                    db,
                    1,
                    AgentCreateIn(name="Blocked Agent", default_model_id=model_off_id, mcp_connections=mcp_binding),
                )
            assert exc_create.value.status_code == 409

            # 创建：tools 覆写开启 -> 成功
            created_agent = await create_agent_config(
                db,
                1,
                AgentCreateIn(name="Allowed Agent", default_model_id=model_on_id, mcp_connections=mcp_binding),
            )
            created_agent_id = int(created_agent["id"])
            created_agent_ver = int(created_agent["version"])

        async with env.sessions() as db:
            # 更新：切换到 tools 覆写关闭的模型 -> 409
            with pytest.raises(CustomException) as exc_upd:
                await update_agent_config(
                    db,
                    created_agent_id,
                    1,
                    AgentUpdateIn(default_model_id=model_off_id),
                    expected_version=created_agent_ver,
                )
            assert exc_upd.value.status_code == 409

            # 更新：保持 tools 覆写开启的模型 -> 成功
            updated_agent = await update_agent_config(
                db,
                created_agent_id,
                1,
                AgentUpdateIn(description="ok with override"),
                expected_version=created_agent_ver,
            )
            assert updated_agent["description"] == "ok with override"

        # 6) Session execution vision check (app/services/sessions/execution.py)
        async with env.sessions() as db:
            sess_off = await create_agent_session(db, SessionCreateIn(model_id=model_off_id, title="vision-off"), 1)
            sess_on = await create_agent_session(db, SessionCreateIn(model_id=model_on_id, title="vision-on"), 1)
            sess_off_id, sess_on_id = sess_off.id, sess_on.id

        # vision 覆写关闭 -> 携带图片上下文返回 409
        async with env.sessions() as db:
            actor = await db.get(Admin, 1)
            assert actor is not None
            with pytest.raises(CustomException) as exc_vis:
                await create_session_run(
                    sess_off_id,
                    SessionRunCreateIn(
                        input_text="看图",
                        artifact_ids=[art_id],
                        context_artifact_ids=[art_id],
                        request_key=str(uuid4()),
                    ),
                    actor,
                    db,
                    artifact_settings=app_settings.artifact,
                )
            assert exc_vis.value.status_code == 409

        # vision 覆写开启 -> 携带图片上下文成功建 Run
        async with env.sessions() as db:
            actor = await db.get(Admin, 1)
            assert actor is not None
            vis_run = await create_session_run(
                sess_on_id,
                SessionRunCreateIn(
                    input_text="看图",
                    artifact_ids=[art_id],
                    context_artifact_ids=[art_id],
                    request_key=str(uuid4()),
                ),
                actor,
                db,
                artifact_settings=app_settings.artifact,
            )
            assert vis_run.id


@pytest.mark.anyio
async def test_model_probe_preserves_capability_overrides_without_clearing(tmp_path: Path):
    """模块 1 回归：连通探测仅更新 probe_status 与可用性，严禁清空或改写手工 capability_overrides。"""
    async with v2_test_env(tmp_path, db_name="probe-caps.db") as env:
        client = env.client
        admin_h = env.auth("admin")
        prov = await client.post(
            "/api/v2/providers",
            headers=admin_h,
            json={"name": "DeepSeek-Test", "kind": "openai_chat", "base_url": "https://api.deepseek.com/v1", "api_key": "sk-test"},
        )
        assert prov.status_code == 201
        pid = prov.json()["id"]

        # 1. 手动覆写 reasoning=True, vision=False -> 探测成功后严禁清空 capability_overrides
        m1 = (
            await client.post(
                "/api/v2/models",
                headers=admin_h,
                json={
                    "provider_id": pid,
                    "external_id": "deepseek-chat",
                    "display_name": "DeepSeek Chat",
                    "capability_overrides": {"reasoning": True, "vision": False},
                },
            )
        ).json()
        assert "reasoning" not in m1["native_capabilities"]
        assert "reasoning" in m1["effective_capabilities"]
        assert "vision" not in m1["effective_capabilities"]

        async def _ok_plain(*, target):
            return ModelTestOut(model_id=target.model_id, external_id=target.external_id, available=True, latency_ms=25, upstream_status_code=200)

        with patch("app.services.providers.catalog.probe_model", new=_ok_plain):
            assert (await client.post(f"/api/v2/models/{m1['id']}/probes", headers=admin_h)).status_code == 200
        m1_after = (await client.get(f"/api/v2/models/{m1['id']}", headers=admin_h)).json()
        assert m1_after["probe_status"] == "verified"
        assert m1_after["capability_overrides"] == {"reasoning": True, "vision": False}
        assert "reasoning" in m1_after["effective_capabilities"]
        assert "vision" not in m1_after["effective_capabilities"]

        # 2. 原生 deepseek-reasoner 自动派生 reasoning；手工关闭 reasoning=False 探测后依然保留关闭
        m2 = (
            await client.post(
                "/api/v2/models",
                headers=admin_h,
                json={
                    "provider_id": pid,
                    "external_id": "deepseek-reasoner",
                    "display_name": "DeepSeek Reasoner",
                    "capability_overrides": {"reasoning": False},
                },
            )
        ).json()
        assert "reasoning" in m2["native_capabilities"]
        assert "reasoning" not in m2["effective_capabilities"]

        async def _ok_reasoning(*, target):
            return ModelTestOut(
                model_id=target.model_id,
                external_id=target.external_id,
                available=True,
                latency_ms=30,
                upstream_status_code=200,
                reasoning_tokens=16,
                reasoning_detected=True,
            )

        with patch("app.services.providers.catalog.probe_model", new=_ok_reasoning):
            assert (await client.post(f"/api/v2/models/{m2['id']}/probes", headers=admin_h)).status_code == 200
        m2_resp = await client.get(f"/api/v2/models/{m2['id']}", headers=admin_h)
        m2_after = m2_resp.json()
        assert m2_after["probe_status"] == "verified"
        assert m2_after["capability_overrides"] == {"reasoning": False}
        assert "reasoning" not in m2_after["effective_capabilities"]

        # 3. 传 capability_overrides={"reasoning": None} 删除该覆写恢复原生 reasoning=True
        m2_restored = await client.post(
            f"/api/v2/models/{m2['id']}/update",
            headers={**admin_h, "If-Match": m2_resp.headers["etag"]},
            json={"capability_overrides": {"reasoning": None}},
        )
        assert m2_restored.status_code == 200, m2_restored.text
        assert m2_restored.json()["capability_overrides"] == {}
        assert "reasoning" in m2_restored.json()["effective_capabilities"]

        # 4. 探测失败时不改写 capability_overrides
        m4 = (
            await client.post(
                "/api/v2/models",
                headers=admin_h,
                json={
                    "provider_id": pid,
                    "external_id": "deepseek-down",
                    "display_name": "DeepSeek Down",
                    "capability_overrides": {"reasoning": True},
                },
            )
        ).json()

        async def _fail_probe(*, target):
            return ModelTestOut(
                model_id=target.model_id,
                external_id=target.external_id,
                available=False,
                latency_ms=10,
                upstream_status_code=503,
                failure="upstream",
            )

        with patch("app.services.providers.catalog.probe_model", new=_fail_probe):
            assert (await client.post(f"/api/v2/models/{m4['id']}/probes", headers=admin_h)).status_code == 200
        m4_after = (await client.get(f"/api/v2/models/{m4['id']}", headers=admin_h)).json()
        assert m4_after["probe_status"] == "failed"
        assert m4_after["capability_overrides"] == {"reasoning": True}


def test_standard_model_resolution_priority_and_overflow_inheritance() -> None:
    # 1) ProviderContextOverflowError 继承原生 ModelContextWindowExceededError，打通溢出自愈链路
    err = ProviderContextOverflowError("模型上下文窗口已满")
    assert isinstance(err, ModelContextWindowExceededError)

    # 2) 标准模型目录检索
    found = list_standard_models(q="deepseek-flash", limit=10)
    assert any(item.canonical_id == "deepseek:deepseek-flash" and item.context_window == 1_000_000 for item in found)
    assert get_standard_model("openai:gpt-5") is not None

    # 3) 四级解析优先级：explicit > standard_model > external_id（含前缀剥离）> None
    assert (
        resolve_effective_context_window(
            explicit_context_window=65_536,
            standard_model="deepseek:deepseek-flash",
            external_id="gpt-5",
        )
        == 65_536
    )
    assert (
        resolve_effective_context_window(
            explicit_context_window=None,
            standard_model="deepseek:deepseek-flash",
            external_id="sub2api/custom-unknown-model",
        )
        == 1_000_000
    )
    assert (
        resolve_effective_context_window(
            explicit_context_window=None,
            standard_model=None,
            external_id="workbuddy-ai/deepseek-flash",
        )
        == 1_000_000
    )
    assert (
        resolve_effective_context_window(
            explicit_context_window=None,
            standard_model=None,
            external_id="totally-unknown-private-model-xyz",
        )
        is None
    )

    with pytest.raises(ValueError):
        normalize_standard_model_id("nonexistent:model-xyz")


@pytest.mark.anyio
async def test_standard_models_endpoint_and_model_mapping_crud(tmp_path: Path) -> None:
    async with v2_test_env(
        tmp_path,
        db_name="std-model-mapping.db",
        users=(TestUserSpec(id=1, username="admin", role=UserRole.ADMIN),),
    ) as env:
        headers = env.auth("admin")

        # 1) 检索标准模型目录端点
        resp = await env.client.get("/api/v2/providers/standard-models", params={"q": "deepseek-flash"}, headers=headers)
        assert resp.status_code == 200, resp.text
        items = resp.json()
        assert any(item["canonical_id"] == "deepseek:deepseek-flash" and item["context_window"] == 1_000_000 for item in items)

        # 2) 创建供应商并挂载一个带手动 standard_model 映射的自定义别名模型
        prov = await env.client.post(
            "/api/v2/providers",
            headers=headers,
            json={
                "name": "proxy-channel",
                "kind": "openai_chat",
                "base_url": "https://api.example.com/v1",
                "api_key": "sk-test",
            },
        )
        assert prov.status_code == 201, prov.text
        provider_id = prov.json()["id"]

        created = await env.client.post(
            "/api/v2/models",
            headers=headers,
            json={
                "provider_id": provider_id,
                "external_id": "sub2api/gpt-5.6-luna",
                "display_name": "GPT-5.6 Luna",
                "standard_model": "openai:gpt-5",
            },
        )
        assert created.status_code == 201, created.text
        body = created.json()
        assert body["standard_model"] == "openai:gpt-5"
        assert body["context_window"] is None
        assert body["effective_context_window"] == 400_000
        etag = created.headers["etag"]

        # 3) 更新为非法 standard_model 返回 422
        bad = await env.client.post(
            f"/api/v2/models/{body['id']}/update",
            headers={**headers, "If-Match": etag},
            json={"standard_model": "unknown:no-such-model"},
        )
        assert bad.status_code == 422

        # 4) 更新映射为 deepseek:deepseek-flash 生效
        updated = await env.client.post(
            f"/api/v2/models/{body['id']}/update",
            headers={**headers, "If-Match": etag},
            json={"standard_model": "deepseek:deepseek-flash"},
        )
        assert updated.status_code == 200, updated.text
        assert updated.json()["standard_model"] == "deepseek:deepseek-flash"
        assert updated.json()["effective_context_window"] == 1_000_000
