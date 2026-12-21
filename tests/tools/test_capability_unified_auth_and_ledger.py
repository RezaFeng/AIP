# -*- coding: utf-8 -*-
"""细粒度 Capability 交集、统一 MCP 授权、ORCHESTRATION_DISPATCH 只读拒写、审批 expires_at、CallDeferred 回执与注册表冻结验证。"""

from __future__ import annotations

import asyncio
from datetime import timedelta
import json
from pathlib import Path
from typing import Any

from pydantic_ai.exceptions import ApprovalRequired, CallDeferred
from pydantic_ai.messages import ToolCallPart
import pytest
from sqlalchemy import select

from app.core.enums.agent import AgentWorkspaceMode
from app.core.enums.automation import AutomationApprovalPolicy, AutomationState, AutomationTriggerType
from app.core.enums.common import UserRole
from app.core.enums.governance import GrantAccessLevel, GranteeType, ResourceType
from app.core.enums.mcp import McpTransport
from app.core.enums.run import (
    RunEventType,
    RunState,
    RunTriggerSource,
    ToolActionState,
    ToolFailureDisposition,
)
from app.core.enums.tool import (
    CapabilityOperation,
    CapabilityResource,
    RecoveryPolicy,
    ToolActionDomain,
    ToolApprovalMode,
    ToolAuthOutcome,
    ToolAuthReason,
    ToolEffect,
    ToolKind,
)
from app.core.security import build_execution_principal_from_run
from app.core.settings import AppSettings
from app.models.auth import AuditEvent
from app.models.automation import Automation
from app.models.base import shanghai_now
from app.models.governance import ResourceGrant
from app.models.mcp import McpConnection, McpConnectionTool, RunMcpTool
from app.models.run import AgentRun, AgentRunEvent, RunToolAction
from app.services.auth.identity import audit_execution_principal, resolve_run_execution_principal
from app.services.mcp.bindings import _catalog_schema_hash, mcp_model_tool_name
from app.services.mcp.policy import StoredMcpPolicy, mcp_approval_policy
from app.services.mcp.tool_source import McpToolSource
from app.services.runtime.attempts import claim_run, load_root_budget_tracker
from tests.support.v2 import initialize_root_budget
from app.services.runtime.lifecycle import (
    AttemptRef,
    RunConflictError,
    attempt_from_run,
    create_run,
)
from app.services.tools.invocation import PlannedToolActionInput, prepare_planned_tool_actions
from app.core.registry import (
    freeze_plugin_registries as freeze_approval_registries,
    is_plugin_registries_frozen as is_approval_registries_frozen,
    unfreeze_plugin_registries as unfreeze_approval_registries,
)
from app.services.auth.approvals import (
    DEFAULT_ACTION_APPROVAL_TTL_SECONDS,
    ApprovedActionEvidence,
    build_action_binding_payload,
    canonicalize_tool_arguments,
    register_approval_preview_provider,
    verify_action_approval_evidence,
)
from app.services.tools.execution import link_run_task_metadata
from app.core.registry import (
    freeze_plugin_registries as freeze_authorization_registries,
    is_plugin_registries_frozen as is_authorization_registries_frozen,
    unfreeze_plugin_registries as unfreeze_authorization_registries,
)
from app.services.auth.authorization import (
    ToolDefinition,
    ToolPolicyFacts,
    ToolSearchMetadata,
    agent_delegation_capability,
    artifact_capability,
    automation_capability,
    compose_tool_authorization,
    intersect_capabilities,
    intersect_capability_layers,
    mcp_capability,
    memory_capability,
    register_run_access_tier_provider,
    sandbox_capability,
    unregister_run_access_tier_provider,
    workspace_capability,
)
from app.services.tools.invocation import run_governed_tool_call
from app.services.tools.execution import AuthorizedInvocation
from app.core.registry import (
    freeze_plugin_registries as freeze_tool_registries,
    is_plugin_registries_frozen as is_tool_registries_frozen,
    unfreeze_plugin_registries as unfreeze_tool_registries,
)
from app.services.tools.bindings import (
    ToolCatalogEntry,
    ToolSourceContext,
    ToolSpec,
    active_tool_context,
    build_tool_spec,
    register_catalog_entry,
)
from tests.support.v2 import TestUserSpec, v2_test_env


def _run_obj(**overrides: Any) -> AgentRun:
    defaults: dict[str, Any] = {
        "id": "run-cap-1",
        "tenant_id": 1,
        "owner_id": 1,
        "agent_id": 1,
        "session_id": "sess-cap-1",
        "thread_id": "th-cap-1",
        "state": RunState.RUNNING.value,
        "workspace_mode": AgentWorkspaceMode.SHARED.value,
        "trigger_source": RunTriggerSource.USER.value,
        "require_mcp_approval": False,
    }
    defaults.update(overrides)
    return AgentRun(**defaults)


def test_capability_intersection_across_all_seven_domains() -> None:
    """覆盖 Workspace/Sandbox/Artifact/MCP/Agent/Memory/Automation 七大资源域的能力交集语义。"""
    # 1. Workspace: 路径前缀求交 + 模式收紧 (shared ∩ isolated -> isolated; disjoint -> None)
    ws_platform = workspace_capability(
        CapabilityOperation.WRITE,
        workspace_mode=AgentWorkspaceMode.SHARED.value,
        allowed_paths=("/workspace", "/tmp/work"),
    )
    ws_tenant = workspace_capability(
        CapabilityOperation.WRITE,
        workspace_mode=AgentWorkspaceMode.ISOLATED.value,
        allowed_paths=("/workspace/run-1",),
    )
    ws_inter = intersect_capabilities(ws_platform, ws_tenant)
    assert ws_inter is not None
    assert ws_inter.constraint_map()["workspace_mode"] == AgentWorkspaceMode.ISOLATED.value
    assert ws_inter.constraint_map()["allowed_paths"] == ("/workspace/run-1",)

    ws_disjoint = workspace_capability(CapabilityOperation.WRITE, allowed_paths=("/etc",))
    assert intersect_capabilities(ws_platform, ws_disjoint) is None

    # 2. Sandbox: network_enabled AND、CPU/内存/超时取最小值
    sb_a = sandbox_capability(network_enabled=True, max_cpu_cores=4.0, max_memory_mb=4096, max_timeout_seconds=300)
    sb_b = sandbox_capability(network_enabled=False, max_cpu_cores=1.5, max_memory_mb=1024, max_timeout_seconds=60)
    sb_inter = intersect_capabilities(sb_a, sb_b)
    assert sb_inter is not None
    assert sb_inter.constraint_map() == {
        "max_cpu_cores": 1.5,
        "max_memory_mb": 1024,
        "max_timeout_seconds": 60,
        "network_enabled": False,
    }

    # 3. Artifact: 配额取最小值
    art_inter = intersect_capabilities(
        artifact_capability(CapabilityOperation.PUBLISH, max_file_bytes=50_000_000, max_total_bytes=500_000_000, max_file_count=50),
        artifact_capability(CapabilityOperation.PUBLISH, max_file_bytes=10_000_000, max_total_bytes=100_000_000, max_file_count=10),
    )
    assert art_inter is not None
    assert art_inter.constraint_map() == {
        "max_file_bytes": 10_000_000,
        "max_file_count": 10,
        "max_total_bytes": 100_000_000,
    }

    # 4. MCP: 连接 ID 必须一致，工具白名单求交集，allow_credentials 取 AND
    mcp_inter = intersect_capabilities(
        mcp_capability(connection_id="10", allowed_tools=("list_orders", "create_order"), allow_credentials=True),
        mcp_capability(connection_id="10", allowed_tools=("create_order", "delete_order"), allow_credentials=True),
    )
    assert mcp_inter is not None
    assert mcp_inter.constraint_map()["allowed_tools"] == ("create_order",)
    assert (
        intersect_capabilities(
            mcp_capability(connection_id="10", allowed_tools=("list_orders",)),
            mcp_capability(connection_id="11", allowed_tools=("list_orders",)),
        )
        is None
    )

    # 5. Agent delegation: 深度、目标 Agent 白名单与预算收紧
    ag_inter = intersect_capabilities(
        agent_delegation_capability(max_depth=3, allowed_target_agent_ids=(1, 2, 3), max_subagent_budget=10),
        agent_delegation_capability(max_depth=2, allowed_target_agent_ids=(2, 3, 4), max_subagent_budget=4),
    )
    assert ag_inter is not None
    assert ag_inter.constraint_map() == {
        "allowed_target_agent_ids": (2, 3),
        "max_depth": 2,
        "max_subagent_budget": 4,
    }

    # 6. Memory: 租户必须一致，作用域求交集
    mem_inter = intersect_capabilities(
        memory_capability(CapabilityOperation.READ, tenant_id=1, allowed_scopes=("personal", "project:p1")),
        memory_capability(CapabilityOperation.READ, tenant_id=1, allowed_scopes=("project:p1", "space:s1")),
    )
    assert mem_inter is not None
    assert mem_inter.constraint_map()["allowed_scopes"] == ("project:p1",)
    assert (
        intersect_capabilities(
            memory_capability(CapabilityOperation.READ, tenant_id=1, allowed_scopes=("personal",)),
            memory_capability(CapabilityOperation.READ, tenant_id=2, allowed_scopes=("personal",)),
        )
        is None
    )

    # 7. Automation: 更严审批策略与 require_human_approval OR
    auto_inter = intersect_capabilities(
        automation_capability(
            CapabilityOperation.CREATE,
            approval_policy=AutomationApprovalPolicy.AUTO_APPROVE.value,
            require_human_approval=False,
        ),
        automation_capability(
            CapabilityOperation.CREATE,
            approval_policy=AutomationApprovalPolicy.WAIT_APPROVAL.value,
            require_human_approval=True,
        ),
    )
    assert auto_inter is not None
    assert auto_inter.constraint_map()["approval_policy"] == AutomationApprovalPolicy.WAIT_APPROVAL.value
    assert auto_inter.constraint_map()["require_human_approval"] is True

    # 多层交集：平台 ∩ 租户 ∩ 委托
    layered = intersect_capability_layers(
        (sb_a, art_inter),
        (sb_b,),
    )
    assert sb_inter in layered and art_inter in layered


def test_compose_authorization_enforces_capability_layers_and_delegation_depth() -> None:
    """验证 compose_tool_authorization 结合细粒度 Capability 层交集与委派深度上限产出唯一决策。"""
    deep_run = _run_obj(id="run-depth-2", parent_run_id="run-depth-1")
    principal = build_execution_principal_from_run(
        deep_run,
        delegation_chain=("run-root", "run-depth-1", "run-depth-2"),
    )
    assert principal.delegation_depth == 2

    delegate_def = ToolDefinition(
        name="delegate_to_agent",
        effect=ToolEffect.WRITE,
        recovery=RecoveryPolicy.MANUAL,
        action_domain=ToolActionDomain.ORCHESTRATION_DISPATCH,
    )
    facts_exceed = ToolPolicyFacts(
        principal=principal,
        scope_access_tier=ToolApprovalMode.CONTROLLED_WRITE.value,
        max_delegation_depth=2,
        delegation_capability_constraints=(agent_delegation_capability(max_depth=2),),
    )
    dec_depth = compose_tool_authorization(delegate_def, principal=principal, facts=facts_exceed)
    assert dec_depth.outcome == ToolAuthOutcome.DENY
    assert dec_depth.reason == ToolAuthReason.DELEGATION_DEPTH_EXCEEDED

    # MCP 工具不在租户允许的工具白名单内 -> CAPABILITY_DENIED
    mcp_def = ToolDefinition(
        name="mcp_10_delete_user",
        effect=ToolEffect.WRITE,
        recovery=RecoveryPolicy.MANUAL,
        tool_kind=ToolKind.MCP,
        action_domain=ToolActionDomain.EXTERNAL_CONNECTOR,
        search_metadata=ToolSearchMetadata(connection_id=10, remote_name="delete_user"),
    )
    facts_mcp_restrict = ToolPolicyFacts(
        principal=principal,
        scope_access_tier=ToolApprovalMode.AUTO_APPROVE.value,
        tenant_capabilities=(mcp_capability(connection_id="10", allowed_tools=("list_users",), allow_credentials=True),),
    )
    dec_mcp_cap = compose_tool_authorization(
        mcp_def,
        principal=principal,
        facts=facts_mcp_restrict,
        resource_ceiling_tier=ToolApprovalMode.AUTO_APPROVE.value,
    )
    assert dec_mcp_cap.outcome == ToolAuthOutcome.DENY
    assert dec_mcp_cap.reason == ToolAuthReason.CAPABILITY_DENIED


def test_orchestration_dispatch_write_denied_in_read_only_and_dead_fields_removed() -> None:
    """验证 ORCHESTRATION_DISPATCH 下 WRITE 工具在 READ_ONLY 时必须 DENY(READ_ONLY_PERMISSION)，以及死字段/write_blocked 已彻底清除。"""
    # 死字段与 write_blocked 彻底清除断言
    for removed in ("authorize_call", "is_available", "on_result", "extract_control_state"):
        assert removed not in ToolSpec.__dataclass_fields__, f"ToolSpec 仍残留旧钩子字段 {removed}"
    assert "write_blocked" not in StoredMcpPolicy.__dataclass_fields__

    principal = build_execution_principal_from_run(_run_obj())
    dispatch_write = ToolDefinition(
        name="dispatch_workspace_task",
        effect=ToolEffect.WRITE,
        recovery=RecoveryPolicy.MANUAL,
        action_domain=ToolActionDomain.ORCHESTRATION_DISPATCH,
    )
    dispatch_read = ToolDefinition(
        name="await_subagents",
        effect=ToolEffect.READ,
        recovery=RecoveryPolicy.SAFE,
        action_domain=ToolActionDomain.ORCHESTRATION_DISPATCH,
    )

    # READ_ONLY 必须拒绝 ORCHESTRATION_DISPATCH + WRITE
    ro_facts = ToolPolicyFacts(principal=principal, scope_access_tier=ToolApprovalMode.READ_ONLY.value)
    dec_write_ro = compose_tool_authorization(dispatch_write, principal=principal, facts=ro_facts)
    assert dec_write_ro.outcome == ToolAuthOutcome.DENY
    assert dec_write_ro.reason == ToolAuthReason.READ_ONLY_PERMISSION

    # READ_ONLY 允许 ORCHESTRATION_DISPATCH + READ
    dec_read_ro = compose_tool_authorization(dispatch_read, principal=principal, facts=ro_facts)
    assert dec_read_ro.outcome == ToolAuthOutcome.ALLOW

    # CONTROLLED_WRITE 允许 ORCHESTRATION_DISPATCH + WRITE（无默认审批要求）
    cw_facts = ToolPolicyFacts(principal=principal, scope_access_tier=ToolApprovalMode.CONTROLLED_WRITE.value)
    dec_write_cw = compose_tool_authorization(dispatch_write, principal=principal, facts=cw_facts)
    assert dec_write_cw.outcome == ToolAuthOutcome.ALLOW


def test_approved_action_evidence_default_and_expired_expires_at() -> None:
    """验证 build_action_binding_payload 默认填充 expires_at，且 verify_action_approval_evidence 严格校验过期与缺失。"""
    run = _run_obj()
    principal = build_execution_principal_from_run(run)
    spec = build_tool_spec(
        ToolDefinition(
            name="mcp_5_submit",
            effect=ToolEffect.WRITE,
            recovery=RecoveryPolicy.MANUAL,
            action_domain=ToolActionDomain.EXTERNAL_CONNECTOR,
            default_requires_approval=True,
        ),
        factory=None,
        enabled=lambda _r: True,
        run=run,
        resource_type="mcp_connection",
        resource_id="5",
    )
    base_now = shanghai_now()
    args = {"order_id": "ord-99"}
    _, digest, _ = canonicalize_tool_arguments(args)

    # 默认基于 DEFAULT_ACTION_APPROVAL_TTL_SECONDS 填充明确 expires_at
    default_payload = build_action_binding_payload(spec, principal=principal, args=args, now=base_now)
    assert isinstance(default_payload.get("expires_at"), str) and default_payload["expires_at"]
    ev_default = ApprovedActionEvidence.from_binding_dict("int-1", "c-1", default_payload)
    assert ev_default is not None
    assert verify_action_approval_evidence(ev_default, spec=spec, principal=principal, args_digest=digest, now=base_now) is True
    assert (
        verify_action_approval_evidence(
            ev_default,
            spec=spec,
            principal=principal,
            args_digest=digest,
            now=base_now + timedelta(seconds=DEFAULT_ACTION_APPROVAL_TTL_SECONDS + 1),
        )
        is False
    )

    # 自定义短 TTL（60 秒）在到期瞬间拒绝
    short_payload = build_action_binding_payload(spec, principal=principal, args=args, ttl_seconds=60, now=base_now)
    ev_short = ApprovedActionEvidence.from_binding_dict("int-2", "c-2", short_payload)
    assert ev_short is not None
    assert verify_action_approval_evidence(ev_short, spec=spec, principal=principal, args_digest=digest, now=base_now + timedelta(seconds=59)) is True
    assert verify_action_approval_evidence(ev_short, spec=spec, principal=principal, args_digest=digest, now=base_now + timedelta(seconds=60)) is False

    # 缺失 expires_at 的旧证据 fail-closed 拒绝
    no_exp_payload = {k: v for k, v in short_payload.items() if k != "expires_at"}
    ev_missing = ApprovedActionEvidence.from_binding_dict("int-3", "c-3", no_exp_payload)
    assert ev_missing is not None
    assert verify_action_approval_evidence(ev_missing, spec=spec, principal=principal, args_digest=digest, now=base_now) is False


@pytest.mark.anyio
async def test_unified_mcp_authorization_in_call_runner_without_bypass(tmp_path: Path) -> None:
    """验证 MCP 工具彻底经统一 compose_tool_authorization 授权：支持委托上限、自动化策略拒绝、等待期间撤权/下架与 AuthorizedInvocation 挂载。"""
    async with v2_test_env(
        tmp_path,
        db_name="unified-mcp-auth.db",
        users=(
            TestUserSpec(id=1, username="mcp_owner", role=UserRole.ADMIN),
            TestUserSpec(id=2, username="mcp_caller", role=UserRole.USER),
        ),
        seed_default_model=True,
        seed_default_agent=True,
    ) as env:
        async with env.sessions.begin() as db:
            conn_cfg = {"transport": McpTransport.STREAMABLE_HTTP.value, "url": "https://mcp.example.invalid/mcp"}
            conn = McpConnection(
                id=50,
                tenant_id=1,
                owner_id=1,
                name="ERP",
                version=1,
                config=conn_cfg,
                enabled=True,
                share_credentials=True,
                approval_mode=ToolApprovalMode.AUTO_APPROVE.value,
                published_version=1,
                published_snapshot={
                    "name": "ERP",
                    "config": conn_cfg,
                    "enabled": True,
                    "share_credentials": True,
                    "approval_mode": ToolApprovalMode.AUTO_APPROVE.value,
                },
                is_deleted=0,
                status=1,
            )
            db.add(conn)
            await db.flush()
            cat_tool = McpConnectionTool(
                id=500,
                tenant_id=1,
                connection_id=50,
                remote_name="create_order",
                description="创建订单",
                input_schema={"type": "object", "properties": {"amount": {"type": "integer"}}},
                effect=ToolEffect.WRITE.value,
                enabled=True,
                is_deleted=0,
                status=1,
            )
            cat_tool.input_schema_hash = _catalog_schema_hash(cat_tool)
            db.add(cat_tool)

            # 1) 正常所有者运行：AuthorizedInvocation 正确挂载
            run_ok = await create_run(db, 1, input_text="下单")
            claimed_ok = await claim_run(db, run_ok.id, lease_seconds=60)
            policy_ok = mcp_approval_policy(conn, effect=ToolEffect.WRITE.value, actor_id=1)
            assert "write_blocked" not in policy_ok
            db.add(
                RunMcpTool(
                    tenant_id=1,
                    run_id=claimed_ok.id,
                    connection_id=50,
                    connection_tool_id=500,
                    remote_name="create_order",
                    display_name="ERP · create_order",
                    description="创建订单",
                    input_schema_hash=cat_tool.input_schema_hash,
                    effect=ToolEffect.WRITE.value,
                    requires_approval=False,
                    approval_policy=policy_ok,
                    is_deleted=0,
                    status=1,
                )
            )

            # 2) 自动化无人值守策略 auto_approve 超出非所有者静态凭据 UNTRUSTED_TOOL 边界 -> UNATTENDED_POLICY_EXCEEDS_GRANT
            db.add(
                ResourceGrant(
                    tenant_id=1,
                    resource_type=ResourceType.MCP_CONNECTION.value,
                    resource_id=50,
                    grantee_type=GranteeType.USER.value,
                    grantee_id="2",
                    access_level=GrantAccessLevel.USE.value,
                    policy_payload={"selection_mode": "all", "allow_credentials": True, "access_tier": ToolApprovalMode.AUTO_APPROVE.value},
                    granted_by_user_id=1,
                    is_deleted=0,
                    status=1,
                )
            )
            db.add(
                Automation(
                    id="auto-mcp-1",
                    tenant_id=1,
                    owner_id=2,
                    name="MCP 自动下单",
                    prompt="下单",
                    trigger_type=AutomationTriggerType.INTERVAL.value,
                    trigger_config={"every_minutes": 30},
                    state=AutomationState.ACTIVE.value,
                    approval_policy=AutomationApprovalPolicy.AUTO_APPROVE.value,
                    is_deleted=0,
                    status=1,
                )
            )
            run_auto = await create_run(
                db,
                2,
                input_text="自动化下单",
                automation_id="auto-mcp-1",
                automation_approval_policy=AutomationApprovalPolicy.AUTO_APPROVE.value,
            )
            claimed_auto = await claim_run(db, run_auto.id, lease_seconds=60)
            db.add(
                RunMcpTool(
                    tenant_id=1,
                    run_id=claimed_auto.id,
                    connection_id=50,
                    connection_tool_id=500,
                    remote_name="create_order",
                    display_name="ERP · create_order",
                    description="创建订单",
                    input_schema_hash=cat_tool.input_schema_hash,
                    effect=ToolEffect.WRITE.value,
                    requires_approval=False,
                    approval_policy=policy_ok,
                    is_deleted=0,
                    status=1,
                )
            )

            # 3) 校验 auth.identity 权威主体验证与审计入口
            pcheck = await resolve_run_execution_principal(db, claimed_ok)
            assert pcheck.active is True
            assert pcheck.principal.effective_principal_id == 1
            audit_execution_principal(
                db,
                action="tool.authorized",
                principal=pcheck.principal,
                resource_type="mcp_connection",
                resource_id="50",
            )

        # 确认审计事件落库且包含 principal_fingerprint
        async with env.sessions() as db:
            ev = await db.scalar(select(AuditEvent).where(AuditEvent.action == "tool.authorized"))
            assert ev is not None
            assert isinstance(ev.details, dict) and ev.details.get("principal_fingerprint")

        tool_name = mcp_model_tool_name(50, "create_order")
        source = McpToolSource()
        async with env.sessions() as db:
            r_ok = await db.get(AgentRun, claimed_ok.id)
            assert r_ok is not None
            specs_ok = await source.specs(db, r_ok, context=ToolSourceContext(sessions=env.sessions, settings=AppSettings()))
            mcp_spec_ok = specs_ok[0]
            assert mcp_spec_ok.decision.outcome == ToolAuthOutcome.ALLOW

        seen_invocation: list[AuthorizedInvocation | None] = []

        async def _ok_mcp_handler(_args: dict[str, Any]) -> str:
            ctx = active_tool_context()
            seen_invocation.append(ctx.runtime.authorized_invocation if ctx is not None else None)
            return "MCP_EXECUTED"

        out_ok = await run_governed_tool_call(
            sessions=env.sessions,
            run_id=claimed_ok.id,
            owner_id=1,
            lease_token=claimed_ok.lease_token or "",
            settings=AppSettings(),
            call=ToolCallPart(tool_name=tool_name, args={"amount": 10}, tool_call_id="c-mcp-1"),
            args={"amount": 10},
            handler=_ok_mcp_handler,
            spec=mcp_spec_ok,
            active_skill_allowed=None,
            managed_tool_names=frozenset({tool_name}),
            session_allowed_names=frozenset(),
            approved_call_ids=set(),
            tool_call_semaphore=asyncio.Semaphore(4),
            tool_timeout_seconds=30,
            batch_size=1,
            action_batch_size=1,
            control_plane=False,
        )
        assert out_ok == "MCP_EXECUTED"
        assert len(seen_invocation) == 1 and isinstance(seen_invocation[0], AuthorizedInvocation)
        inv = seen_invocation[0]
        assert inv.principal.effective_principal_id == 1
        assert inv.capability.resource == CapabilityResource.MCP
        assert inv.verified_binding.resource_id == "50"
        assert inv.execution_budget.timeout_seconds > 0

        # 自动化运行调用同一 MCP 写工具（跨用户借用静态凭据）-> 统一授权层拒绝 UNATTENDED_POLICY_EXCEEDS_GRANT
        auto_called = False

        async def _auto_handler(_args: dict[str, Any]) -> str:
            nonlocal auto_called
            auto_called = True
            return "SHOULD_NOT_RUN"

        out_auto = await run_governed_tool_call(
            sessions=env.sessions,
            run_id=claimed_auto.id,
            owner_id=2,
            lease_token=claimed_auto.lease_token or "",
            settings=AppSettings(),
            call=ToolCallPart(tool_name=tool_name, args={"amount": 10}, tool_call_id="c-mcp-auto"),
            args={"amount": 10},
            handler=_auto_handler,
            spec=mcp_spec_ok,
            active_skill_allowed=None,
            managed_tool_names=frozenset({tool_name}),
            session_allowed_names=frozenset(),
            approved_call_ids=set(),
            tool_call_semaphore=asyncio.Semaphore(4),
            tool_timeout_seconds=30,
            batch_size=1,
            action_batch_size=1,
            control_plane=False,
        )
        assert auto_called is False
        auto_payload = json.loads(out_auto)
        assert auto_payload["blocked"] is True
        assert auto_payload["reason"] == ToolAuthReason.UNATTENDED_POLICY_EXCEEDS_GRANT.value

        # 运行期间/等待期间实时收紧连接器为 read_only -> call_runner 实时收紧并拒绝（不调用 handler）
        async with env.sessions.begin() as db:
            live_conn = await db.get(McpConnection, 50)
            assert live_conn is not None
            live_conn.approval_mode = ToolApprovalMode.READ_ONLY.value
            live_conn.version += 1

        tightened_called = False

        async def _tightened_handler(_args: dict[str, Any]) -> str:
            nonlocal tightened_called
            tightened_called = True
            return "SHOULD_NOT_RUN"

        out_tightened = await run_governed_tool_call(
            sessions=env.sessions,
            run_id=claimed_ok.id,
            owner_id=1,
            lease_token=claimed_ok.lease_token or "",
            settings=AppSettings(),
            call=ToolCallPart(tool_name=tool_name, args={"amount": 20}, tool_call_id="c-mcp-tighten"),
            args={"amount": 20},
            handler=_tightened_handler,
            spec=mcp_spec_ok,
            active_skill_allowed=None,
            managed_tool_names=frozenset({tool_name}),
            session_allowed_names=frozenset(),
            approved_call_ids=set(),
            tool_call_semaphore=asyncio.Semaphore(4),
            tool_timeout_seconds=30,
            batch_size=1,
            action_batch_size=1,
            control_plane=False,
        )
        assert tightened_called is False
        tight_payload = json.loads(out_tightened)
        assert tight_payload["blocked"] is True
        assert tight_payload["reason"] == ToolAuthReason.READ_ONLY_PERMISSION.value

        # 自动化 DENY_UNAPPROVED 策略 + 等待期间连接取消发布 -> 统一授权层直接拒绝
        async with env.sessions.begin() as db:
            live_conn = await db.get(McpConnection, 50)
            assert live_conn is not None
            live_conn.approval_mode = ToolApprovalMode.CONTROLLED_WRITE.value
            live_conn.version += 1
            db.add(
                Automation(
                    id="auto-mcp-deny-unapproved",
                    tenant_id=1,
                    owner_id=1,
                    name="严格无审批自动化",
                    prompt="下单",
                    trigger_type=AutomationTriggerType.INTERVAL.value,
                    trigger_config={"every_minutes": 30},
                    state=AutomationState.ACTIVE.value,
                    approval_policy=AutomationApprovalPolicy.DENY_UNAPPROVED.value,
                    is_deleted=0,
                    status=1,
                )
            )
            run_deny_unapproved = await create_run(
                db,
                1,
                input_text="严格无审批自动化",
                automation_id="auto-mcp-deny-unapproved",
                automation_approval_policy=AutomationApprovalPolicy.DENY_UNAPPROVED.value,
            )
            claimed_deny = await claim_run(db, run_deny_unapproved.id, lease_seconds=60)
            db.add(
                RunMcpTool(
                    tenant_id=1,
                    run_id=claimed_deny.id,
                    connection_id=50,
                    connection_tool_id=500,
                    remote_name="create_order",
                    display_name="ERP · create_order",
                    description="创建订单",
                    input_schema_hash=cat_tool.input_schema_hash,
                    effect=ToolEffect.WRITE.value,
                    requires_approval=False,
                    approval_policy=policy_ok,
                    is_deleted=0,
                    status=1,
                )
            )

        out_deny_unapproved = await run_governed_tool_call(
            sessions=env.sessions,
            run_id=claimed_deny.id,
            owner_id=1,
            lease_token=claimed_deny.lease_token or "",
            settings=AppSettings(),
            call=ToolCallPart(tool_name=tool_name, args={"amount": 30}, tool_call_id="c-mcp-deny-unapp"),
            args={"amount": 30},
            handler=_tightened_handler,
            spec=mcp_spec_ok,
            active_skill_allowed=None,
            managed_tool_names=frozenset({tool_name}),
            session_allowed_names=frozenset(),
            approved_call_ids=set(),
            tool_call_semaphore=asyncio.Semaphore(4),
            tool_timeout_seconds=30,
            batch_size=1,
            action_batch_size=1,
            control_plane=False,
        )
        deny_unapp_payload = json.loads(out_deny_unapproved)
        assert deny_unapp_payload["blocked"] is True
        assert deny_unapp_payload["reason"] == ToolAuthReason.DENY_UNAPPROVED.value

        # 非所有者调用期间连接被下架（取消发布）-> RESOURCE_UNPUBLISHED
        async with env.sessions.begin() as db:
            live_conn = await db.get(McpConnection, 50)
            assert live_conn is not None
            live_conn.published_version = None
            live_conn.published_snapshot = None

        out_unpub = await run_governed_tool_call(
            sessions=env.sessions,
            run_id=claimed_auto.id,
            owner_id=2,
            lease_token=claimed_auto.lease_token or "",
            settings=AppSettings(),
            call=ToolCallPart(tool_name=tool_name, args={"amount": 40}, tool_call_id="c-mcp-unpub"),
            args={"amount": 40},
            handler=_tightened_handler,
            spec=mcp_spec_ok,
            active_skill_allowed=None,
            managed_tool_names=frozenset({tool_name}),
            session_allowed_names=frozenset(),
            approved_call_ids=set(),
            tool_call_semaphore=asyncio.Semaphore(4),
            tool_timeout_seconds=30,
            batch_size=1,
            action_batch_size=1,
            control_plane=False,
        )
        unpub_payload = json.loads(out_unpub)
        assert unpub_payload["blocked"] is True
        assert unpub_payload["reason"] == ToolAuthReason.RESOURCE_UNPUBLISHED.value

        # 租户上限 / 委托链上限收紧到 read_only -> MCP 写工具拒绝 READ_ONLY_PERMISSION
        mcp_facts_tenant_ro = ToolPolicyFacts(
            principal=build_execution_principal_from_run(_run_obj()),
            tenant_ceiling=ToolApprovalMode.READ_ONLY.value,
        )
        dec_tenant_ro = compose_tool_authorization(
            mcp_spec_ok.definition,
            principal=mcp_facts_tenant_ro.principal,
            facts=mcp_facts_tenant_ro,
            resource_ceiling_tier=ToolApprovalMode.AUTO_APPROVE.value,
        )
        assert dec_tenant_ro.outcome == ToolAuthOutcome.DENY
        assert dec_tenant_ro.reason == ToolAuthReason.READ_ONLY_PERMISSION

        mcp_facts_deleg_ro = ToolPolicyFacts(
            principal=build_execution_principal_from_run(_run_obj(parent_run_id="parent-ro")),
            delegation_ceiling_tier=ToolApprovalMode.READ_ONLY.value,
        )
        dec_deleg_ro = compose_tool_authorization(
            mcp_spec_ok.definition,
            principal=mcp_facts_deleg_ro.principal,
            facts=mcp_facts_deleg_ro,
            resource_ceiling_tier=ToolApprovalMode.AUTO_APPROVE.value,
        )
        assert dec_deleg_ro.outcome == ToolAuthOutcome.DENY
        assert dec_deleg_ro.reason == ToolAuthReason.READ_ONLY_PERMISSION


@pytest.mark.anyio
async def test_call_deferred_side_effect_receipt_vs_no_side_effect_ledger(tmp_path: Path) -> None:
    """验证 CallDeferred 副作用回执：已登记回执结算为 SUCCEEDED（保留回执），无副作用则结算为 FAILED + NOT_SENT 并释放预算。"""
    async with v2_test_env(
        tmp_path,
        db_name="call-deferred-receipt.db",
        users=(TestUserSpec(id=1, username="u_defer", role=UserRole.USER),),
        login_users=False,
    ) as env:
        async with env.sessions.begin() as db:
            run = await create_run(db, 1, input_text="同步委派与普通挂起台账测试")
            await initialize_root_budget(db, run.id, max_total_actions=5)
            claimed = await claim_run(db, run.id, lease_seconds=60)
            actions = await prepare_planned_tool_actions(
                db,
                tenant_id=1,
                run_id=claimed.id,
                committed_step_id="step-defer-1",
                items=[
                    PlannedToolActionInput(
                        step_seq=0,
                        tool_call_id="c-delegate-sync",
                        tool_name="delegate_to_agent",
                        tool_version="v1",
                        args_digest=canonicalize_tool_arguments({"task": "t1"})[1],
                        effect=ToolEffect.WRITE.value,
                        recovery=RecoveryPolicy.MANUAL.value,
                    ),
                    PlannedToolActionInput(
                        step_seq=1,
                        tool_call_id="c-sleep-defer",
                        tool_name="sleep_execution",
                        tool_version="v1",
                        args_digest=canonicalize_tool_arguments({"reason": "wait"})[1],
                        effect=ToolEffect.READ.value,
                        recovery=RecoveryPolicy.SAFE.value,
                    ),
                    PlannedToolActionInput(
                        step_seq=2,
                        tool_call_id="c-approval-req",
                        tool_name="sensitive_write",
                        tool_version="v1",
                        args_digest=canonicalize_tool_arguments({"x": 1})[1],
                        effect=ToolEffect.WRITE.value,
                        recovery=RecoveryPolicy.MANUAL.value,
                    ),
                ],
            )
            act_delegate_id, act_sleep_id, act_approval_id = actions[0].id, actions[1].id, actions[2].id

        delegate_spec = build_tool_spec(
            ToolDefinition(
                name="delegate_to_agent",
                effect=ToolEffect.WRITE,
                recovery=RecoveryPolicy.MANUAL,
                action_domain=ToolActionDomain.ORCHESTRATION_DISPATCH,
            ),
            factory=None,
            enabled=lambda _r: True,
        )

        # 1) 同步委派已创建子 Run 后登记回执再抛 CallDeferred -> SUCCEEDED + external_receipt
        async def _delegate_handler(_args: dict[str, Any]) -> str:
            ctx = active_tool_context()
            assert ctx is not None
            ctx.runtime.record_deferred_side_effect_receipt({"child_run_ids": ["child-run-101"], "kind": "delegation"})
            raise CallDeferred(metadata={"interrupt_kind": "delegation", "payload": {"child_run_ids": ["child-run-101"]}}, kind="external")

        with pytest.raises(CallDeferred):
            await run_governed_tool_call(
                sessions=env.sessions,
                run_id=claimed.id,
                owner_id=1,
                lease_token=claimed.lease_token or "",
                settings=AppSettings(),
                call=ToolCallPart(tool_name="delegate_to_agent", args={"task": "t1"}, tool_call_id="c-delegate-sync"),
                args={"task": "t1"},
                handler=_delegate_handler,
                spec=delegate_spec,
                active_skill_allowed=None,
                managed_tool_names=frozenset(),
                session_allowed_names=frozenset(),
                approved_call_ids=set(),
                tool_call_semaphore=asyncio.Semaphore(4),
                tool_timeout_seconds=30,
                batch_size=1,
                action_batch_size=1,
                control_plane=False,
                action_id=act_delegate_id,
            )

        # 2) 纯休眠无外部副作用抛 CallDeferred -> FAILED + NOT_SENT，释放预留预算
        async def _sleep_handler(_args: dict[str, Any]) -> str:
            raise CallDeferred(metadata={"interrupt_kind": "timer", "payload": {}}, kind="external")

        with pytest.raises(CallDeferred):
            await run_governed_tool_call(
                sessions=env.sessions,
                run_id=claimed.id,
                owner_id=1,
                lease_token=claimed.lease_token or "",
                settings=AppSettings(),
                call=ToolCallPart(tool_name="sleep_execution", args={"reason": "wait"}, tool_call_id="c-sleep-defer"),
                args={"reason": "wait"},
                handler=_sleep_handler,
                spec=None,
                active_skill_allowed=None,
                managed_tool_names=frozenset(),
                session_allowed_names=frozenset(),
                approved_call_ids=set(),
                tool_call_semaphore=asyncio.Semaphore(4),
                tool_timeout_seconds=30,
                batch_size=1,
                action_batch_size=1,
                control_plane=False,
                action_id=act_sleep_id,
            )

        # 3) ApprovalRequired 始终按未发送结算（即使工具意外登记了回执也不算已发送）
        async def _approval_handler(_args: dict[str, Any]) -> str:
            raise ApprovalRequired()

        with pytest.raises(ApprovalRequired):
            await run_governed_tool_call(
                sessions=env.sessions,
                run_id=claimed.id,
                owner_id=1,
                lease_token=claimed.lease_token or "",
                settings=AppSettings(),
                call=ToolCallPart(tool_name="sensitive_write", args={"x": 1}, tool_call_id="c-approval-req"),
                args={"x": 1},
                handler=_approval_handler,
                spec=None,
                active_skill_allowed=None,
                managed_tool_names=frozenset(),
                session_allowed_names=frozenset(),
                approved_call_ids=set(),
                tool_call_semaphore=asyncio.Semaphore(4),
                tool_timeout_seconds=30,
                batch_size=1,
                action_batch_size=1,
                control_plane=False,
                action_id=act_approval_id,
            )

        async with env.sessions() as db:
            a_del = await db.get(RunToolAction, act_delegate_id)
            a_slp = await db.get(RunToolAction, act_sleep_id)
            a_apr = await db.get(RunToolAction, act_approval_id)
            assert a_del is not None and a_del.state == ToolActionState.SUCCEEDED.value
            assert a_del.failure_disposition is None
            assert a_del.external_receipt == {"child_run_ids": ["child-run-101"], "kind": "delegation"}
            assert a_slp is not None and a_slp.state == ToolActionState.FAILED.value
            assert a_slp.failure_disposition == ToolFailureDisposition.NOT_SENT.value
            assert a_apr is not None and a_apr.state == ToolActionState.FAILED.value
            assert a_apr.failure_disposition == ToolFailureDisposition.NOT_SENT.value
            tracker = await load_root_budget_tracker(db, run_id=claimed.id)
            assert tracker is not None
            # 只有已产生副作用的委派操作消耗 1 单位，其余两个未发送动作已释放预留
            assert tracker.settled_actions == 1
            assert tracker.reserved_actions == 0


@pytest.mark.anyio
async def test_link_run_task_metadata_fencing_and_registry_freeze(tmp_path: Path) -> None:
    """验证 link_run_task_metadata 严格受 AttemptRef/CAS 围栏保护，以及工具/审批/授权注册表冻结与解冻契约。"""
    async with v2_test_env(
        tmp_path,
        db_name="task-list-fencing.db",
        users=(TestUserSpec(id=1, username="u_fence", role=UserRole.USER),),
        login_users=False,
    ) as env:
        async with env.sessions.begin() as db:
            run = await create_run(db, 1, input_text="任务清单围栏")
            claimed = await claim_run(db, run.id, lease_seconds=60)
            claimed.task_list = {"version": 1, "revision": 1, "items": [{"id": "s1", "title": "步骤1", "status": "in_progress"}]}
            await db.flush()

            # 1) 陈旧 AttemptRef 必须被 persist_run_task_list 围栏拒绝
            stale_attempt = AttemptRef(
                run_id=claimed.id,
                tenant_id=1,
                worker_id=claimed.worker_id,
                epoch=int(claimed.lease_epoch or 0),
                token="stale-token-invalid",
            )
            with pytest.raises(RunConflictError):
                await link_run_task_metadata(
                    db,
                    run_id=claimed.id,
                    item_id="s1",
                    assigned_run_id="child-stale",
                    attempt=stale_attempt,
                )

            # 2) 合法 RUNNING 尝试经 persist_run_task_list 写入并落盘 TASK_LIST_UPDATED 事件
            ok = await link_run_task_metadata(
                db,
                run_id=claimed.id,
                item_id="s1",
                assigned_run_id="child-valid-1",
                attempt=attempt_from_run(claimed),
            )
            assert ok is True
            events = list(
                (
                    await db.scalars(
                        select(AgentRunEvent).where(
                            AgentRunEvent.run_id == claimed.id,
                            AgentRunEvent.event_type == RunEventType.TASK_LIST_UPDATED,
                        )
                    )
                ).all()
            )
            assert len(events) == 1

            # 3) 终态运行拒绝旁路覆写
            claimed.state = RunState.COMPLETED
            claimed.lease_token = None
            await db.flush()
            denied_terminal = await link_run_task_metadata(
                db,
                run_id=claimed.id,
                item_id="s1",
                deliverable_artifact_ids=("art-after-done",),
            )
            assert denied_terminal is False

    # 注册表冻结 / 解冻契约
    try:
        freeze_tool_registries()
        freeze_approval_registries()
        freeze_authorization_registries()
        assert is_tool_registries_frozen() is True
        assert is_approval_registries_frozen() is True
        assert is_authorization_registries_frozen() is True

        with pytest.raises(RuntimeError, match="冻结"):
            register_catalog_entry(ToolCatalogEntry(model_name="tmp_x", display_name="x", description="x", tier="system"))
        with pytest.raises(RuntimeError, match="冻结"):
            register_approval_preview_provider("tmp_x", lambda a: a)

        async def _dummy_tier(_db: Any, _run: Any) -> str | None:
            return None

        with pytest.raises(RuntimeError, match="冻结"):
            register_run_access_tier_provider("tmp_x", _dummy_tier)
    finally:
        unfreeze_tool_registries()
        unfreeze_approval_registries()
        unfreeze_authorization_registries()

    assert is_tool_registries_frozen() is False
    assert is_approval_registries_frozen() is False
    assert is_authorization_registries_frozen() is False
    register_run_access_tier_provider("tmp_ok", _dummy_tier)
    unregister_run_access_tier_provider("tmp_ok")
