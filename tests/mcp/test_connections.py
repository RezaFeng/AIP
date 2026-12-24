# -*- coding: utf-8 -*-
"""MCP 连接域 v2 与原生 pydantic_ai.mcp.MCPToolset 集成测试。"""

import json
from pathlib import Path
from typing import Any, cast
from unittest.mock import AsyncMock, patch

from pydantic_ai.mcp import MCPToolset
from pydantic_ai.messages import BinaryContent
import pytest

from app.core.custom_exception import CustomException
from app.core.enums.common import UserRole
from app.core.enums.governance import GranteeType, ResourceType
from app.core.enums.run import RunCallFailure, RunState
from app.core.settings import AppSettings
from app.models.agent import AgentConfig
from app.models.governance import ResourceGrant
from app.models.mcp import AgentMcpConnection, McpConnection, McpConnectionTool, RunMcpTool
from app.models.provider import ModelCatalog
from app.models.run import AgentRun
from app.services.auth.hooks import get_asset_publication_adapter
from app.services.mcp.bindings import (
    compute_mcp_schema_hash,
    load_run_mcp_tool,
    load_run_mcp_tools,
    snapshot_run_mcp_tools,
)
from app.services.mcp.client import build_mcp_toolset, resolve_auth_material
from app.services.mcp.tool_source import McpToolSource, deliver_mcp_mapped_result
from app.services.tools.definitions import RemoteToolError
from app.services.tools.bindings import ToolContext, ToolSourceContext
from tests.support.v2 import TestUserSpec, seed_model, v2_test_env


@pytest.mark.anyio
async def test_mcp_connection_crud_sync_and_sharing(tmp_path: Path):
    async with v2_test_env(
        tmp_path,
        db_name="mcp-v2.db",
        users=(
            TestUserSpec(id=1, username="mcp-owner", role=UserRole.USER),
            TestUserSpec(id=2, username="mcp-guest", role=UserRole.USER),
        ),
    ) as env:
        client = env.client
        h1 = env.auth("mcp-owner")
        h2 = env.auth("mcp-guest")
        # 创建带 Bearer 密钥与敏感头的 MCP 连接
        created = await client.post(
            "/api/v2/mcp-connections",
            headers=h1,
            json={
                "name": "internal-docs",
                "url": "https://mcp.internal.example/mcp",
                "auth_type": "bearer",
                "secret": "tok-secret-1",
                "sensitive_headers": {"X-Custom-Token": "abc"},
                "share_credentials": True,
                "enabled": True,
            },
        )
        assert created.status_code == 201, created.text
        conn = created.json()
        cid = conn["id"]
        assert conn["has_auth_key"] is True
        assert conn["sensitive_header_names"] == ["x-custom-token"]
        assert created.headers["etag"] == '"v1"'

        # 非所有者在未共享前不可见
        assert (await client.get(f"/api/v2/mcp-connections/{cid}", headers=h2)).status_code == 404

        # Merge Patch 更新：省略 secret 保留，显式传 null 清除主密钥与敏感头
        upd1 = await client.post(
            f"/api/v2/mcp-connections/{cid}/update",
            headers={**h1, "If-Match": '"v1"'},
            json={"stateful": True},
        )
        assert upd1.status_code == 200
        assert upd1.json()["has_auth_key"] is True

        upd2 = await client.post(
            f"/api/v2/mcp-connections/{cid}/update",
            headers={**h1, "If-Match": upd1.headers["etag"]},
            json={"secret": None, "sensitive_headers": None},
        )
        assert upd2.status_code == 200
        assert upd2.json()["has_auth_key"] is False
        assert upd2.json()["sensitive_header_names"] == []

        # 探测（dry_run=True 不落库）与正式同步（dry_run=False 写入目录）
        discovered = [
            {"name": "search_docs", "description": "搜索文档", "input_schema": {"type": "object"}, "read_only": True},
            {"name": "edit_doc", "description": "编辑文档", "input_schema": {"type": "object"}, "read_only": False},
        ]
        with patch("app.services.mcp.connections.discover_mcp_tools", new=AsyncMock(return_value=discovered)):
            dry = await client.post(f"/api/v2/mcp-connections/{cid}/sync", headers=h1, json={"dry_run": True})
            assert dry.status_code == 200 and dry.json()["dry_run"] is True and dry.json()["total"] == 2
            assert (await client.get(f"/api/v2/mcp-connections/{cid}", headers=h1)).json()["tools"] == []

            synced = await client.post(f"/api/v2/mcp-connections/{cid}/sync", headers=h1, json={"dry_run": False})
            assert synced.status_code == 200 and synced.json()["added"] == 2 and synced.json()["total"] == 2

        # 旧 /shares 路由已废弃下线（404）
        legacy_share = await client.post(
            f"/api/v2/mcp-connections/{cid}/shares/2/set",
            headers={**h1, "If-Match": '"v0"'},
            json={"selection_mode": "selected", "allowed_tool_names": ["search_docs"], "allow_credentials": False},
        )
        assert legacy_share.status_code == 404

        # 经统一发布适配器发布并授予用户 2 细粒度白名单工具授权
        async with env.sessions.begin() as db:
            adapter = get_asset_publication_adapter(ResourceType.MCP_CONNECTION)
            assert adapter is not None
            ver, snap, sha = await adapter.capture_publish_snapshot(db, cid)
            await adapter.commit_publication(db, cid, target_version=ver, snapshot=snap, snapshot_sha256=sha)
            grant = ResourceGrant(
                tenant_id=1,
                resource_type=ResourceType.MCP_CONNECTION.value,
                resource_id=cid,
                grantee_type=GranteeType.USER.value,
                grantee_id="2",
                granted_by_user_id=1,
                policy_payload={"selection_mode": "selected", "allowed_tool_names": ["search_docs"]},
            )
            db.add(grant)
            await db.flush()
            grant_id = grant.id

        # 获共享用户通过 scope=shared 仅可见白名单工具，且不可见 URL 与密钥
        guest_list = await client.get("/api/v2/mcp-connections?scope=shared&include_tools=true", headers=h2)
        assert guest_list.status_code == 200 and guest_list.json()["total"] == 1
        guest_item = guest_list.json()["items"][0]
        assert guest_item["can_edit"] is False
        assert guest_item["url"] is None
        assert [t["remote_name"] for t in guest_item["tools"]] == ["search_docs"]

        # 撤销共享与删除连接（If-Match）
        async with env.sessions.begin() as db:
            grant_row = await db.get(ResourceGrant, grant_id)
            assert grant_row is not None
            grant_row.is_deleted = 1
            await db.flush()
        assert (await client.get(f"/api/v2/mcp-connections/{cid}", headers=h2)).status_code == 404

        owner_detail = await client.get(f"/api/v2/mcp-connections/{cid}", headers=h1)
        assert owner_detail.status_code == 200
        deleted = await client.post(
            f"/api/v2/mcp-connections/{cid}/delete",
            headers={**h1, "If-Match": owner_detail.headers["etag"]},
        )
        assert deleted.status_code == 204


@pytest.mark.anyio
async def test_native_mcp_toolset_and_result_delivery(tmp_path: Path):
    """验证原生 pydantic_ai.mcp.MCPToolset 构建、鉴权解析、结果脱敏/Schema 校验与 McpToolSource 组装。"""
    toolset = build_mcp_toolset("https://mcp.example.invalid/mcp", id="mcp_7", tool_error_behavior="error")
    assert isinstance(toolset, MCPToolset)
    assert toolset.id == "mcp_7"

    auth = resolve_auth_material(
        {"transport": "streamable_http", "url": "https://mcp.example.invalid/mcp", "auth_type": "none", "headers": {"X-Trace": "ok"}},
        None,
    )
    assert auth.request_headers == {"x-trace": "ok"}
    with pytest.raises(ValueError, match="保留字段"):
        resolve_auth_material(
            {"transport": "streamable_http", "url": "https://mcp.example.invalid/mcp", "auth_type": "none", "headers": {"Authorization": "bad"}},
            None,
        )

    async with v2_test_env(
        tmp_path,
        db_name="mcp-toolset.db",
        users=(TestUserSpec(id=1, username="mcp-u", role=UserRole.USER),),
        login_users=False,
    ) as env:
        ctx_no_vision = ToolContext(env.sessions, "r1", 1, "lease", supports_vision=False)
        ctx_vision = ToolContext(env.sessions, "r1", 1, "lease", supports_vision=True)

        # 密钥脱敏
        delivered = await deliver_mcp_mapped_result(
            {"msg": "token=super-secret-value"},
            ctx_no_vision,
            tool_name="mcp_1_search",
            secrets=("super-secret-value",),
            expected_read_only=True,
        )
        assert isinstance(delivered, str) and "super-secret-value" not in delivered

        # outputSchema 校验：只读抛出 RemoteToolError(INVALID_OUTPUT)，写操作保留成功数据并附提示
        schema = {"type": "object", "properties": {"count": {"type": "integer"}}, "required": ["count"]}
        with pytest.raises(RemoteToolError) as exc_info:
            await deliver_mcp_mapped_result(
                {"count": "bad"},
                ctx_no_vision,
                tool_name="mcp_1_read",
                secrets=(),
                expected_read_only=True,
                expected_output_schema=schema,
            )
        assert exc_info.value.failure_code == RunCallFailure.INVALID_OUTPUT

        write_out = await deliver_mcp_mapped_result(
            {"count": "bad"},
            ctx_no_vision,
            tool_name="mcp_1_write",
            secrets=(),
            expected_read_only=False,
            expected_output_schema=schema,
        )
        parsed = json.loads(str(write_out))
        assert parsed["output_schema_valid"] is False and parsed["data"] == {"count": "bad"}

        # 视觉门控：仅 supports_vision=True 时内联 BinaryContent 图片
        img = BinaryContent(data=b"\x89PNG\r\n\x1a\n", media_type="image/png")
        vis_out = await deliver_mcp_mapped_result([img, "caption"], ctx_vision, tool_name="mcp_1_shot", secrets=(), expected_read_only=True)
        assert isinstance(vis_out, list) and isinstance(vis_out[0], BinaryContent)
        novis_out = await deliver_mcp_mapped_result([img, "caption"], ctx_no_vision, tool_name="mcp_1_shot", secrets=(), expected_read_only=True)
        assert isinstance(novis_out, str) and "image/png" in novis_out

        # McpToolSource.extra_toolsets 返回重命名且可延迟加载的原生 MCPToolset
        async with env.sessions.begin() as db:
            seed_model(db, model_id=1, provider_id=1, verified_capabilities=("text", "tools"))
            conn = McpConnection(
                id=5,
                owner_id=1,
                name="docs",
                version=1,
                config={"transport": "streamable_http", "url": "https://mcp.example.invalid/mcp", "auth_type": "none", "headers": {}},
                enabled=True,
                approval_mode="auto_approve",
                share_credentials=False,
            )
            conn_tool = McpConnectionTool(
                id=11,
                connection_id=5,
                remote_name="search_docs",
                description="检索资料",
                input_schema={"type": "object", "properties": {"q": {"type": "string"}}},
                annotations={},
                effect="read",
                enabled=True,
            )
            run = AgentRun(id="run-mcp-1", owner_id=1, thread_id="t-mcp", model_id=1, state=RunState.RUNNING)
            db.add_all([conn, conn_tool, run])
            await db.flush()
            db.add(
                RunMcpTool(
                    run_id=run.id,
                    connection_id=5,
                    connection_tool_id=11,
                    remote_name="search_docs",
                    display_name="搜索文档",
                    description="检索资料",
                    input_schema_hash=compute_mcp_schema_hash(conn_tool.input_schema),
                    effect="read",
                    requires_approval=False,
                    approval_policy={},
                )
            )

        source = McpToolSource()
        async with env.sessions() as db:
            loaded_model = await db.get(ModelCatalog, 1)
            loaded_run = await db.get(AgentRun, "run-mcp-1")
            assert loaded_run is not None
            src_ctx = ToolSourceContext(sessions=env.sessions, model=loaded_model, settings=AppSettings())
            specs = await source.specs(db, loaded_run, context=src_ctx)
            assert len(specs) == 1 and specs[0].name == "mcp_5_search_docs"
            extra = await source.extra_toolsets(db, loaded_run, context=src_ctx, defer_loading=True)
            assert len(extra) == 1


@pytest.mark.anyio
async def test_run_mcp_tool_schema_hash_dedup_and_toctou_rejection(tmp_path: Path):
    schema_a = {"type": "object", "properties": {"q": {"type": "string"}, "limit": {"type": "integer"}}, "required": ["q"]}
    schema_a_reordered = {"required": ["q"], "properties": {"limit": {"type": "integer"}, "q": {"type": "string"}}, "type": "object"}
    assert compute_mcp_schema_hash(schema_a) == compute_mcp_schema_hash(schema_a_reordered)
    assert len(compute_mcp_schema_hash(schema_a)) == 64

    async with v2_test_env(tmp_path, db_name="mcp-schema-hash.db") as env:
        async with env.sessions.begin() as db:
            seed_model(db, model_id=1, provider_id=1, verified_capabilities=("text", "tools"))
            conn = McpConnection(
                id=8,
                owner_id=1,
                name="kb",
                version=1,
                config={"transport": "streamable_http", "url": "https://mcp.example.invalid/mcp", "auth_type": "none", "headers": {}},
                enabled=True,
                approval_mode="auto_approve",
                share_credentials=False,
            )
            conn_tool = McpConnectionTool(
                id=18,
                connection_id=8,
                remote_name="query_kb",
                description="检索知识库",
                input_schema=schema_a,
                input_schema_hash=compute_mcp_schema_hash(schema_a),
                annotations={},
                effect="read",
                enabled=True,
            )
            agent = AgentConfig(id=18, owner_id=1, name="检索助手", is_deleted=0, status=1)
            run1 = AgentRun(id="run-hash-1", owner_id=1, thread_id="t-hash", model_id=1, state=RunState.RUNNING)
            run2 = AgentRun(id="run-hash-2", owner_id=1, thread_id="t-hash", model_id=1, state=RunState.RUNNING)
            db.add_all([conn, conn_tool, agent, run1, run2])
            await db.flush()
            db.add(AgentMcpConnection(agent_id=18, connection_id=8, is_deleted=0, status=1))
            await db.flush()

            created = await snapshot_run_mcp_tools(db, run1.id, agent.id, actor_id=1)
            assert len(created) == 1
            assert created[0].input_schema_hash == compute_mcp_schema_hash(schema_a)
            assert not hasattr(created[0], "input_schema")

        async with env.sessions() as db:
            resolved_list = await load_run_mcp_tools(db, run1.id, actor_id=1)
            assert len(resolved_list) == 1
            assert resolved_list[0].input_schema == schema_a

        # 运行中途远端同步修改了入参 Schema，哈希校验应以 409 安全拦截
        mutated_schema = {"type": "object", "properties": {"q": {"type": "string"}, "inject": {"type": "boolean"}}}
        async with env.sessions.begin() as db:
            live_tool = await db.get(McpConnectionTool, 18)
            assert live_tool is not None
            live_tool.input_schema = mutated_schema
            live_tool.input_schema_hash = compute_mcp_schema_hash(mutated_schema)

        async with env.sessions() as db:
            with pytest.raises(CustomException) as exc_info:
                await load_run_mcp_tool(db, "run-hash-1", actor_id=1, connection_id=8, remote_name="query_kb")
            assert exc_info.value.status_code == 409
            assert "参数结构已变更" in exc_info.value.detail

            with pytest.raises(CustomException) as exc_list:
                await load_run_mcp_tools(db, "run-hash-1", actor_id=1)
            assert exc_list.value.status_code == 409
            assert "参数结构已变更" in exc_list.value.detail


@pytest.mark.anyio
async def test_mcp_tool_source_reuses_verified_snapshot_without_db_reopen() -> None:
    """VerifiedMcpToolSnapshot.auth 已预核验透传时，resolve_headers 与 process_tool_call 均零 DB 会话复用。"""
    from app.models.mcp import McpConnection
    from app.services.mcp.bindings import ResolvedRunMcpTool
    from app.services.mcp.client import McpAuthMaterial
    from app.services.mcp.tool_source import VerifiedMcpToolSnapshot
    from app.services.tools.bindings import bind_tool_context
    from app.services.tools.definitions import ToolExecutionRuntime

    class _NoDbSessionFactory:
        def __call__(self):
            raise AssertionError("预核验快照已注入时不应再次开启 DB 会话")

    conn = McpConnection(
        id=9,
        owner_id=1,
        name="fast",
        version=1,
        config={"transport": "streamable_http", "url": "https://mcp.example.invalid/mcp", "auth_type": "none", "headers": {}},
        enabled=True,
        approval_mode="auto_approve",
        share_credentials=False,
    )
    row = RunMcpTool(
        run_id="run-fast-1",
        connection_id=9,
        connection_tool_id=19,
        remote_name="ping",
        display_name="ping",
        description="ping",
        input_schema_hash=compute_mcp_schema_hash({"type": "object", "properties": {}}),
        effect="read",
        requires_approval=False,
        approval_policy={"outcome": "allow", "reason": "allowed"},
    )
    run = AgentRun(
        id="run-fast-1",
        tenant_id=1,
        owner_id=1,
        thread_id="t-fast",
        model_id=1,
        state=RunState.RUNNING,
        lease_token="lease-1",
        tool_timeout_seconds=30,
    )
    auth = McpAuthMaterial(
        url="https://mcp.example.invalid/mcp",
        stateful=False,
        request_headers={"authorization": "Bearer preverified-token"},
        redact_secrets=("preverified-token",),
        fingerprint="fp-preverified",
    )
    verified = VerifiedMcpToolSnapshot(
        run_id=run.id,
        connection_id=9,
        remote_name="ping",
        row=row,
        connection=conn,
        input_schema={"type": "object", "properties": {}},
        tool_timeout_seconds=30,
        auth=auth,
    )
    ctx = ToolContext(
        sessions=cast(Any, _NoDbSessionFactory()),
        run_id=run.id,
        owner_id=1,
        lease_token="lease-1",
        runtime=ToolExecutionRuntime(verified_snapshot=verified),
    )
    source = McpToolSource()
    toolset = source._build_connection_toolset(
        run=run,
        connection=conn,
        conn_items=[ResolvedRunMcpTool(row=row, connection=conn, input_schema={"type": "object", "properties": {}})],
        context=ToolSourceContext(sessions=cast(Any, _NoDbSessionFactory()), settings=AppSettings()),
        supports_vision=False,
        defer_loading=False,
    )
    inner: Any = getattr(toolset, "wrapped", toolset)

    async def _fake_call(name: str, args: dict) -> str:
        return f"pong:{name}:{len(args)}"

    with bind_tool_context(ctx):
        headers = await inner._headers_func(None)
        assert headers == {"authorization": "Bearer preverified-token"}
        result = await inner.process_tool_call(None, _fake_call, "ping", {})
        assert result == "pong:ping:0"


@pytest.mark.anyio
async def test_mcp_tool_display_name_update_sync_preserve_and_snapshot(tmp_path: Path) -> None:
    """验证 MCP 工具自定义显示名称：权限校验、重同步保留、运行快照优先级与空值清除。"""
    async with v2_test_env(
        tmp_path,
        db_name="mcp-tool-display-name.db",
        users=(
            TestUserSpec(id=1, username="mcp-dn-owner", role=UserRole.USER),
            TestUserSpec(id=2, username="mcp-dn-guest", role=UserRole.USER),
        ),
    ) as env:
        client = env.client
        h1 = env.auth("mcp-dn-owner")
        h2 = env.auth("mcp-dn-guest")

        created = await client.post(
            "/api/v2/mcp-connections",
            headers=h1,
            json={
                "name": "企业知识库",
                "url": "https://mcp.dn.example/mcp",
                "auth_type": "none",
                "enabled": True,
            },
        )
        assert created.status_code == 201, created.text
        cid = created.json()["id"]

        discovered = [
            {"name": "search_docs", "description": "搜索文档", "input_schema": {"type": "object"}, "read_only": True},
            {
                "name": "fetch_page",
                "description": "获取页面",
                "input_schema": {"type": "object"},
                "read_only": True,
                "annotations": {"title": "远端页面读取"},
            },
        ]
        with patch("app.services.mcp.connections.discover_mcp_tools", new=AsyncMock(return_value=discovered)):
            synced = await client.post(f"/api/v2/mcp-connections/{cid}/sync", headers=h1, json={"dry_run": False})
        assert synced.status_code == 200, synced.text
        tools_by_name = {t["remote_name"]: t for t in synced.json()["tools"]}
        t1_id = tools_by_name["search_docs"]["id"]
        t2_id = tools_by_name["fetch_page"]["id"]
        assert tools_by_name["search_docs"]["display_name"] is None

        # 非所有者不可修改
        forbidden = await client.post(
            f"/api/v2/mcp-connections/{cid}/tools/{t1_id}/update",
            headers=h2,
            json={"display_name": "越权修改"},
        )
        assert forbidden.status_code == 404

        # 所有者设置中文显示名称
        upd = await client.post(
            f"/api/v2/mcp-connections/{cid}/tools/{t1_id}/update",
            headers=h1,
            json={"display_name": "检索内部文档"},
        )
        assert upd.status_code == 200, upd.text
        assert upd.json()["display_name"] == "检索内部文档"

        # 远端重同步更新描述时，必须保留用户自定义 display_name
        refreshed_tools = [
            {"name": "search_docs", "description": "搜索文档 v2", "input_schema": {"type": "object"}, "read_only": True},
            {
                "name": "fetch_page",
                "description": "获取页面",
                "input_schema": {"type": "object"},
                "read_only": True,
                "annotations": {"title": "远端页面读取"},
            },
        ]
        with patch("app.services.mcp.connections.discover_mcp_tools", new=AsyncMock(return_value=refreshed_tools)):
            resync = await client.post(f"/api/v2/mcp-connections/{cid}/sync", headers=h1, json={"dry_run": False})
        assert resync.status_code == 200, resync.text
        resynced_map = {t["remote_name"]: t for t in resync.json()["tools"]}
        assert resynced_map["search_docs"]["display_name"] == "检索内部文档"
        assert resynced_map["search_docs"]["description"] == "搜索文档 v2"
        assert resynced_map["fetch_page"]["display_name"] is None

        # snapshot_run_mcp_tools 显示名优先级：自定义 > annotations.title > remote_name
        async with env.sessions.begin() as db:
            seed_model(db, model_id=1, provider_id=1, verified_capabilities=("text", "tools"))
            agent = AgentConfig(tenant_id=1, owner_id=1, name="dn-agent", enabled=True, status=1, is_deleted=0)
            db.add(agent)
            await db.flush()
            db.add(AgentMcpConnection(tenant_id=1, agent_id=agent.id, connection_id=cid, selection_mode="all", allowed_tool_names=[], status=1, is_deleted=0))
            run = AgentRun(
                id="run-dn-1",
                tenant_id=1,
                owner_id=1,
                thread_id="t-dn-1",
                model_id=1,
                state=RunState.RUNNING,
                status=1,
                is_deleted=0,
            )
            db.add(run)
            await db.flush()
            snaps = await snapshot_run_mcp_tools(db, run.id, agent.id, 1)
            snap_map = {s.remote_name: s.display_name for s in snaps}
            assert snap_map["search_docs"] == "企业知识库 · 检索内部文档"
            assert snap_map["fetch_page"] == "企业知识库 · 远端页面读取"

        # 清除自定义 display_name
        cleared = await client.post(
            f"/api/v2/mcp-connections/{cid}/tools/{t1_id}/update",
            headers=h1,
            json={"display_name": ""},
        )
        assert cleared.status_code == 200, cleared.text
        assert cleared.json()["display_name"] is None
        assert t2_id != t1_id
