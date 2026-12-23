# -*- coding: utf-8 -*-
"""Stage 2A 验收测试：ExecutionPrincipal、Definition/Binding 分离、交集授权决策与四类来源拒绝矩阵。"""

from __future__ import annotations

import asyncio
from dataclasses import FrozenInstanceError
from pathlib import Path
from types import SimpleNamespace
from typing import Any, cast

import pytest
from pydantic_ai.messages import ToolCallPart

from app.core.enums.agent import AgentWorkspaceMode
from app.core.enums.automation import AutomationApprovalPolicy, AutomationState, AutomationTriggerType
from app.core.enums.governance import TenantMemberStatus
from app.core.enums.mcp import McpTransport
from app.core.enums.run import RunCallKind, RunState, RunTriggerSource
from app.core.enums.tool import (
    BuiltinCapability,
    RecoveryPolicy,
    ToolActionDomain,
    ToolApprovalMode,
    ToolAuthOutcome,
    ToolAuthReason,
    ToolBlockReason,
    ToolCallability,
    ToolEffect,
    ToolKind,
)
from app.core.security import ExecutionPrincipal, PrincipalResourceScope, build_execution_principal_from_run
from app.core.settings import AppSettings
from app.models.automation import Automation
from app.models.project import Project
from app.models.run import AgentRun
from app.models.space import CollabSpace, CollabSpaceMember
from app.models.tenant import TenantMember
from app.services.mcp.policy import McpApprovalConstraint, mcp_approval_policy, mcp_tool_callability
from app.services.tools import bindings as tools_registry
from app.services.auth.authorization import (
    ToolAuthorizationDecision,
    ToolPolicyFacts,
    compose_tool_authorization,
    resolve_run_policy_facts,
)
from app.services.tools.invocation import run_governed_tool_call
from app.services.tools.bindings import (
    ToolBinding,
    ToolDefinition,
    ToolSpec,
)
from tests.support.v2 import TestUserSpec, v2_test_env


def _dummy_run(**overrides: Any) -> AgentRun:
    defaults: dict[str, Any] = {
        "id": "run-2a-1",
        "tenant_id": 1,
        "owner_id": 10,
        "agent_id": 20,
        "session_id": "sess-1",
        "parent_run_id": None,
        "handoff_from_run_id": None,
        "trigger_source": RunTriggerSource.USER.value,
        "workspace_mode": AgentWorkspaceMode.SHARED.value,
        "agent_builtin_capabilities": [BuiltinCapability.CODE_EXECUTION.value],
        "require_mcp_approval": False,
        "thread_id": "th-1",
        "state": RunState.RUNNING.value,
        "space_id": None,
        "project_id": None,
        "automation_id": None,
        "automation_approval_policy": None,
        "triggered_by_user_id": None,
        "credential_actor_id": None,
    }
    defaults.update(overrides)
    return AgentRun(**defaults)


def test_execution_principal_immutable_and_server_derived() -> None:
    run = _dummy_run(
        id="run-space-1",
        owner_id=10,
        triggered_by_user_id=11,
        credential_actor_id=12,
        space_id="sp-1",
        agent_id=25,
        parent_run_id="run-parent-0",
        trigger_source=RunTriggerSource.DELEGATION.value,
    )
    principal = build_execution_principal_from_run(
        run,
        delegation_chain=("run-parent-0", "run-space-1"),
        publisher_user_id=99,
        delegator_user_id=12,
    )
    assert isinstance(principal, ExecutionPrincipal)
    assert isinstance(principal.resource_scope, PrincipalResourceScope)
    assert principal.tenant_id == 1
    assert principal.run_owner_id == 10
    assert principal.initiator_user_id == 11
    assert principal.effective_principal_id == 12
    assert principal.credential_actor_id == 12
    assert principal.publisher_user_id == 99
    assert principal.space_member_id == 11
    assert principal.delegator_user_id == 12
    assert principal.delegated_agent_id == 25
    assert principal.delegation_chain == ("run-parent-0", "run-space-1")
    assert principal.resource_scope.space_id == "sp-1"
    # per-user MCP uses initiator, static uses effective/credential actor (never publisher fallback)
    assert principal.credential_subject_for(per_user=True) == 11
    assert principal.credential_subject_for(per_user=False) == 12

    with pytest.raises(FrozenInstanceError):
        principal.effective_principal_id = 999  # ty: ignore[invalid-assignment]
    with pytest.raises(FrozenInstanceError):
        principal.resource_scope.space_id = "sp-hacked"  # ty: ignore[invalid-assignment]


def test_tool_spec_definition_binding_split_and_legacy_flags_deleted() -> None:
    # Legacy scattered flags and resolve_builtin_write_policy must be deleted
    assert not hasattr(tools_registry, "resolve_builtin_write_policy")
    for legacy_field in ("staged", "policy_verified", "write_blocked", "respects_access_tier"):
        assert legacy_field not in ToolSpec.__dataclass_fields__, f"遗留布尔策略字段 {legacy_field} 尚未清理"

    defn = ToolDefinition(
        name="demo_write",
        effect=ToolEffect.WRITE,
        recovery=RecoveryPolicy.MANUAL,
        call_kind=RunCallKind.TOOL,
        display_name="演示写工具",
        action_domain=ToolActionDomain.PERSISTENT_ACTION,
        default_requires_approval=True,
    )
    decision = ToolAuthorizationDecision(
        outcome=ToolAuthOutcome.REQUIRE_APPROVAL,
        reason=ToolAuthReason.APPROVAL_REQUIRED,
        constraints=(),
        policy_version="v1",
        effective_tier=ToolApprovalMode.CONTROLLED_WRITE.value,
        source="space",
    )
    binding = ToolBinding(
        tool_name="demo_write",
        resource_type="automation",
        resource_id="auto-1",
        published_version=2,
        binding_version="automation:auto-1:v2",
        credential_ref="principal:10",
        constraints=decision.constraints,
        decision=decision,
    )
    spec = ToolSpec(
        definition=defn,
        binding=binding,
        factory=None,
        enabled=lambda _r: True,
    )
    assert spec.name == "demo_write"
    assert spec.effect == ToolEffect.WRITE
    assert spec.requires_approval is True
    assert spec.decision.outcome == ToolAuthOutcome.REQUIRE_APPROVAL
    assert spec.binding.published_version == 2
    assert spec.binding.credential_ref == "principal:10"


def test_compose_authorization_fail_closed_on_invalid_policy_for_read_and_write() -> None:
    principal = build_execution_principal_from_run(_dummy_run())
    facts = ToolPolicyFacts(principal=principal, scope_access_tier="corrupt_tier_value")
    read_def = ToolDefinition(
        name="list_orders",
        effect=ToolEffect.READ,
        recovery=RecoveryPolicy.SAFE,
        action_domain=ToolActionDomain.EXTERNAL_CONNECTOR,
        tool_kind=ToolKind.MCP,
    )
    write_def = ToolDefinition(
        name="create_order",
        effect=ToolEffect.WRITE,
        recovery=RecoveryPolicy.MANUAL,
        action_domain=ToolActionDomain.EXTERNAL_CONNECTOR,
        tool_kind=ToolKind.MCP,
    )
    # Fail closed: invalid policy MUST DENY both READ and WRITE, never degrade to read-only allow
    read_dec = compose_tool_authorization(read_def, principal=principal, facts=facts)
    write_dec = compose_tool_authorization(write_def, principal=principal, facts=facts)
    assert read_dec.outcome == ToolAuthOutcome.DENY
    assert read_dec.reason == ToolAuthReason.INVALID_POLICY
    assert write_dec.outcome == ToolAuthOutcome.DENY
    assert write_dec.reason == ToolAuthReason.INVALID_POLICY

    # Also verify mcp_approval_policy + mcp_tool_callability fail closed on invalid tier even for READ
    bad_conn = SimpleNamespace(
        id=1,
        owner_id=10,
        name="bad",
        version=1,
        enabled=True,
        is_deleted=0,
        status=1,
        approval_mode="broken_tier",
        share_credentials=True,
        visibility="private",
        config={"transport": McpTransport.STREAMABLE_HTTP.value, "url": "https://mcp.example.com/mcp"},
        encrypted_credentials=None,
    )
    read_tool = SimpleNamespace(id=1, connection_id=1, remote_name="list_orders", effect=ToolEffect.READ.value, enabled=True, is_deleted=0)
    pol = mcp_approval_policy(cast(Any, bad_conn), effect=ToolEffect.READ.value, actor_id=10)
    assert pol["outcome"] == ToolAuthOutcome.DENY.value
    assert pol["reason"] == ToolAuthReason.INVALID_POLICY.value
    callability = mcp_tool_callability(cast(Any, bad_conn), cast(Any, read_tool), actor_id=10)
    assert callability["status"] == ToolCallability.BLOCKED
    assert callability["reason"] == ToolBlockReason.ACCESS_DENIED


def test_compose_authorization_intersection_matrix_and_unattended_automation_refusal() -> None:
    write_def = ToolDefinition(
        name="mcp_1_create",
        effect=ToolEffect.WRITE,
        recovery=RecoveryPolicy.MANUAL,
        action_domain=ToolActionDomain.EXTERNAL_CONNECTOR,
        tool_kind=ToolKind.MCP,
    )
    # 1. Intersection picks strictest tier: tenant auto_approve ∩ resource auto_approve ∩ grant controlled_write ∩ delegation auto_approve -> REQUIRE_APPROVAL
    p = build_execution_principal_from_run(_dummy_run())
    dec = compose_tool_authorization(
        write_def,
        principal=p,
        facts=ToolPolicyFacts(
            principal=p,
            tenant_ceiling=ToolApprovalMode.AUTO_APPROVE.value,
            scope_access_tier=ToolApprovalMode.AUTO_APPROVE.value,
            delegation_ceiling_tier=ToolApprovalMode.AUTO_APPROVE.value,
        ),
        resource_ceiling_tier=ToolApprovalMode.AUTO_APPROVE.value,
        grant_access_tier=ToolApprovalMode.CONTROLLED_WRITE.value,
    )
    assert dec.outcome == ToolAuthOutcome.REQUIRE_APPROVAL
    assert dec.effective_tier == ToolApprovalMode.CONTROLLED_WRITE.value
    assert dec.source == "grant"

    # 2. Automation unattended auto_approve exceeds controlled_write grant -> DENY (unattended_policy_exceeds_grant)
    auto_run = _dummy_run(
        automation_id="auto-1",
        automation_approval_policy=AutomationApprovalPolicy.AUTO_APPROVE.value,
    )
    auto_p = build_execution_principal_from_run(auto_run)
    dec_auto_exceed = compose_tool_authorization(
        write_def,
        principal=auto_p,
        facts=ToolPolicyFacts(principal=auto_p, scope_access_tier=ToolApprovalMode.AUTO_APPROVE.value),
        resource_ceiling_tier=ToolApprovalMode.AUTO_APPROVE.value,
        grant_access_tier=ToolApprovalMode.CONTROLLED_WRITE.value,
    )
    assert dec_auto_exceed.outcome == ToolAuthOutcome.DENY
    assert dec_auto_exceed.reason == ToolAuthReason.UNATTENDED_POLICY_EXCEEDS_GRANT

    # 3. Automation unattended auto_approve with UNTRUSTED_TOOL hard constraint -> DENY (unattended_policy_exceeds_grant)
    dec_auto_untrusted = compose_tool_authorization(
        write_def,
        principal=auto_p,
        facts=ToolPolicyFacts(principal=auto_p, scope_access_tier=ToolApprovalMode.AUTO_APPROVE.value),
        resource_ceiling_tier=ToolApprovalMode.AUTO_APPROVE.value,
        extra_constraints=(McpApprovalConstraint.UNTRUSTED_TOOL.value,),
    )
    assert dec_auto_untrusted.outcome == ToolAuthOutcome.DENY
    assert dec_auto_untrusted.reason == ToolAuthReason.UNATTENDED_POLICY_EXCEEDS_GRANT

    # 4. Automation unattended auto_approve within full auto_approve grant & zero hard constraints -> ALLOW
    dec_auto_ok = compose_tool_authorization(
        write_def,
        principal=auto_p,
        facts=ToolPolicyFacts(principal=auto_p, scope_access_tier=ToolApprovalMode.AUTO_APPROVE.value),
        resource_ceiling_tier=ToolApprovalMode.AUTO_APPROVE.value,
        grant_access_tier=ToolApprovalMode.AUTO_APPROVE.value,
    )
    assert dec_auto_ok.outcome == ToolAuthOutcome.ALLOW
    assert dec_auto_ok.reason == ToolAuthReason.ALLOWED

    # 5. Readonly workspace denies EPHEMERAL_SANDBOX write
    ws_write = ToolDefinition(
        name="write_file",
        effect=ToolEffect.WRITE,
        recovery=RecoveryPolicy.IDEMPOTENT,
        action_domain=ToolActionDomain.EPHEMERAL_SANDBOX,
    )
    ro_p = build_execution_principal_from_run(_dummy_run(workspace_mode=AgentWorkspaceMode.READONLY.value))
    dec_ro_ws = compose_tool_authorization(ws_write, principal=ro_p, facts=ToolPolicyFacts(principal=ro_p))
    assert dec_ro_ws.outcome == ToolAuthOutcome.DENY
    assert dec_ro_ws.reason == ToolAuthReason.READONLY_WORKSPACE


@pytest.mark.anyio
async def test_four_source_refusal_conditions_end_to_end_db(tmp_path: Path) -> None:
    """覆盖 2A 四行来源矩阵的真实数据库拒绝条件：项目失效、空间受托人失效、自动化所有人停用、子代理越权/跨租户/作用域不匹配。"""
    async with v2_test_env(
        tmp_path,
        db_name="stage2a-refusal-matrix.db",
        users=(
            TestUserSpec(id=1, username="owner_2a", nickname="所有者"),
            TestUserSpec(id=2, username="member_2a", nickname="成员"),
        ),
        seed_default_model=True,
        seed_default_agent=True,
    ) as env:
        async with env.sessions.begin() as db:
            # 1) Project deleted/archived mid-run -> project_unavailable
            proj = Project(id="proj-2a", tenant_id=1, owner_id=1, name="已归档项目", archived=True, is_deleted=0, status=1)
            db.add(proj)
            proj_run = _dummy_run(id="run-proj-2a", owner_id=1, agent_id=1, project_id="proj-2a", lease_token="lease-p")
            db.add(proj_run)

            # 2) Space assistant whose credential delegator left space -> space_delegator_inactive (no fallback to publisher!)
            space = CollabSpace(id="sp-2a", tenant_id=1, owner_id=1, title="测试空间", is_deleted=0, status=1)
            db.add(space)
            db.add(CollabSpaceMember(tenant_id=1, space_id="sp-2a", user_id=1, role="owner", is_deleted=0, status=1))
            db.add(
                CollabSpaceMember(
                    tenant_id=1,
                    space_id="sp-2a",
                    user_id=2,
                    role="admin",
                    removed_at=proj.create_time,
                    is_deleted=1,
                    status=1,
                )
            )
            space_run = _dummy_run(
                id="run-space-2a",
                owner_id=1,
                agent_id=None,
                space_id="sp-2a",
                triggered_by_user_id=1,
                credential_actor_id=2,
                lease_token="lease-s",
            )
            db.add(space_run)

            # 3) Automation whose owner is deactivated in tenant -> automation_owner_inactive / principal_inactive
            auto = Automation(
                id="auto-2a",
                tenant_id=1,
                owner_id=2,
                name="停用所有者自动任务",
                prompt="hi",
                trigger_type=AutomationTriggerType.INTERVAL.value,
                trigger_config={"every_minutes": 30},
                state=AutomationState.ACTIVE.value,
                approval_policy=AutomationApprovalPolicy.WAIT_APPROVAL.value,
                is_deleted=0,
                status=1,
            )
            db.add(auto)
            auto_run = _dummy_run(
                id="run-auto-2a",
                owner_id=2,
                agent_id=1,
                automation_id="auto-2a",
                automation_approval_policy=AutomationApprovalPolicy.WAIT_APPROVAL.value,
                lease_token="lease-a",
            )
            db.add(auto_run)
            # Deactivate user 2's tenant membership
            member2 = await db.get(TenantMember, 2)
            if member2 is not None:
                member2.member_status = TenantMemberStatus.SUSPENDED.value

            # 4) Subagent capability escalation, cross-tenant, and scope mismatch
            parent_run = _dummy_run(
                id="run-parent-2a",
                owner_id=1,
                agent_id=1,
                workspace_mode=AgentWorkspaceMode.READONLY.value,
                agent_builtin_capabilities=[],
                space_id="sp-2a",
                triggered_by_user_id=1,
                lease_token="lease-par",
            )
            db.add(parent_run)
            child_escalated = _dummy_run(
                id="run-child-esc",
                owner_id=1,
                agent_id=1,
                parent_run_id="run-parent-2a",
                trigger_source=RunTriggerSource.DELEGATION.value,
                workspace_mode=AgentWorkspaceMode.SHARED.value,
                agent_builtin_capabilities=[BuiltinCapability.CODE_EXECUTION.value],
                space_id="sp-2a",
                triggered_by_user_id=1,
                lease_token="lease-ce",
            )
            child_scope_mismatch = _dummy_run(
                id="run-child-scope",
                owner_id=1,
                agent_id=1,
                parent_run_id="run-parent-2a",
                trigger_source=RunTriggerSource.DELEGATION.value,
                workspace_mode=AgentWorkspaceMode.READONLY.value,
                agent_builtin_capabilities=[],
                space_id=None,
                lease_token="lease-cs",
            )
            db.add_all([child_escalated, child_scope_mismatch])

        async with env.sessions() as db:
            # 1) Project archived -> denied
            r_proj = await db.get(AgentRun, "run-proj-2a")
            assert r_proj is not None
            facts_proj = await resolve_run_policy_facts(db, r_proj)
            assert facts_proj.principal_active is False
            assert facts_proj.principal_denial_reason == ToolAuthReason.PROJECT_UNAVAILABLE

            # 2) Space delegator removed -> denied
            r_space = await db.get(AgentRun, "run-space-2a")
            assert r_space is not None
            facts_space = await resolve_run_policy_facts(db, r_space)
            assert facts_space.principal_active is False
            assert facts_space.principal_denial_reason == ToolAuthReason.SPACE_DELEGATOR_INACTIVE

            # 3) Automation owner deactivated -> denied
            r_auto = await db.get(AgentRun, "run-auto-2a")
            assert r_auto is not None
            facts_auto = await resolve_run_policy_facts(db, r_auto)
            assert facts_auto.principal_active is False
            assert facts_auto.principal_denial_reason in {
                ToolAuthReason.AUTOMATION_OWNER_INACTIVE,
                ToolAuthReason.PRINCIPAL_INACTIVE,
            }

            # 4a) Subagent capability escalation -> denied
            r_esc = await db.get(AgentRun, "run-child-esc")
            assert r_esc is not None
            facts_esc = await resolve_run_policy_facts(db, r_esc)
            assert facts_esc.principal_active is False
            assert facts_esc.principal_denial_reason == ToolAuthReason.DELEGATION_CAPABILITY_ESCALATION

            # 4b) Subagent scope mismatch -> denied
            r_scope = await db.get(AgentRun, "run-child-scope")
            assert r_scope is not None
            facts_scope = await resolve_run_policy_facts(db, r_scope)
            assert facts_scope.principal_active is False
            assert facts_scope.principal_denial_reason == ToolAuthReason.DELEGATION_SCOPE_MISMATCH

            # 4c) Subagent cross-tenant -> tenant_mismatch
            cross_tenant_child = _dummy_run(
                id="run-child-cross-t",
                tenant_id=2,
                owner_id=1,
                agent_id=1,
                parent_run_id="run-parent-2a",
                trigger_source=RunTriggerSource.DELEGATION.value,
                workspace_mode=AgentWorkspaceMode.READONLY.value,
                agent_builtin_capabilities=[],
                space_id="sp-2a",
            )
            facts_xt = await resolve_run_policy_facts(db, cross_tenant_child)
            assert facts_xt.principal_active is False
            assert facts_xt.principal_denial_reason == ToolAuthReason.TENANT_MISMATCH

        # 5) Visibility vs live dispatch parity: project archived after assembly blocks dispatch
        called = False

        async def _handler(_args: dict[str, Any]) -> str:
            nonlocal called
            called = True
            return "ok"

        spec = tools_registry.build_tool_spec(
            ToolDefinition(
                name="demo_action",
                effect=ToolEffect.WRITE,
                recovery=RecoveryPolicy.MANUAL,
                action_domain=ToolActionDomain.PERSISTENT_ACTION,
                default_requires_approval=False,
            ),
            factory=None,
            enabled=lambda _r: True,
        )
        assert spec.decision.outcome == ToolAuthOutcome.ALLOW
        with pytest.raises(PermissionError, match="项目工作区"):
            await run_governed_tool_call(
                sessions=env.sessions,
                run_id="run-proj-2a",
                owner_id=1,
                lease_token="lease-p",
                settings=AppSettings(),
                call=ToolCallPart(tool_name="demo_action", args={}, tool_call_id="tc-proj-1"),
                args={},
                handler=_handler,
                spec=spec,
                active_skill_allowed=None,
                managed_tool_names=frozenset(),
                session_allowed_names=frozenset(),
                approved_call_ids=set(),
                tool_call_semaphore=asyncio.Semaphore(4),
                tool_timeout_seconds=30,
                batch_size=1,
                action_batch_size=1,
                control_plane=False,
            )
        assert called is False
