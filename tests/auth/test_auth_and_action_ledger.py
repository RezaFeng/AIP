# -*- coding: utf-8 -*-
"""P0/P1 授权恢复、动作台账取消结算、写工具租约围栏、RBAC 与工具计量回归测试（复现先行）。"""

from __future__ import annotations

import asyncio
from dataclasses import replace
from datetime import timedelta
from pathlib import Path
from typing import Any, TypedDict, cast
from uuid import uuid4

from pydantic import BaseModel
from pydantic_ai.exceptions import ModelRetry, ToolFailed
from pydantic_ai.messages import ModelResponse, TextPart, ToolCallPart
from pydantic_ai.tools import Tool
import pytest
from sqlalchemy import delete, select

from app.core.enums.artifact import ArtifactState
from app.core.enums.common import UserRole
from app.core.enums.governance import BuiltinRoleCode
from app.core.enums.space import SpaceAutomationManagePolicy, SpaceMemberRole
from app.core.enums.run import (
    InterruptDecision,
    InterruptKind,
    InterruptState,
    RunState,
    ToolActionState,
)
from app.core.enums.tool import (
    BuiltinCapability,
    CapabilityOperation,
    CapabilityResource,
    RecoveryPolicy,
    ToolActionDomain,
    ToolApprovalMode,
    ToolAuthOutcome,
    ToolAuthReason,
    ToolEffect,
)
from app.core.security import build_execution_principal_from_run
from app.core.settings import AppSettings, ArtifactStorageSettings
from app.models.artifact import Artifact
from app.models.automation import Automation
from app.models.base import shanghai_now
from app.models.governance import Role, RoleBinding
from app.models.memory import MemoryItem
from app.models.project import Project
from app.models.provider import ModelCatalog
from app.models.run import AgentRun, RunInterrupt, RunToolAction
from app.models.session import AgentSession
from app.models.space import CollabSpace, CollabSpaceMember
from app.services.auth.approvals import ApprovedActionEvidence, build_action_binding_payload
from app.services.auth.authorization import (
    Capability,
    ToolAuthorizationDecision,
    ToolBinding,
    ToolDefinition,
    compose_tool_authorization,
    resolve_run_policy_facts,
)
from app.services.tools.definitions import AuthorizedInvocation, ExecutionBudget
from app.services.automations.tool_source import AutomationToolSource
from app.services.harness.decisions import is_tracked_side_effect_tool
from app.services.harness.state import HarnessState
from app.services.memory.hooks import build_memory_deps
from app.services.memory.protocols import MemoryRuntimeSettings, NullMemoryModelResolver
import app.services.memory.service as memory_service
from app.services.memory.service import configure_memory_runtime, memory_runtime_or_none
from app.services.memory.tool_source import MemoryToolSource
from app.services.projects.tool_source import ProjectToolSource
from app.services.runtime.attempts import (
    AttemptRef,
    attempt_from_run,
    claim_run,
    load_root_budget_tracker,
    transition_run_state,
)
from tests.support.v2 import initialize_root_budget
from app.services.runtime.contracts import CursorPhase, RunConflictError, StepCursor
from app.services.runtime.execution import execute_text_run
from app.services.runtime.interrupts import resolve_interrupt
from app.services.runtime.lifecycle import create_run, request_cancel
from app.services.runtime.recovery import reconcile_checkpoint
from app.services.runtime.steps import (
    PreparedExecution,
    RunExecutionContext,
    RuntimeRunConfig,
    load_step_snapshot,
    save_step_snapshot,
)
from app.services.sandbox.lifecycle import SandboxSessionManager
from app.services.sandbox.workspace import SandboxWorkspaceBackend, SandboxWorkspaceCapability, wrap_run_workspace
from app.services.sessions.delegation import DelegationToolSource
from app.services.sessions.subagent_tools import (
    AWAIT_SUBAGENTS_TOOL,
    CANCEL_SUBAGENT_TOOL,
    DELEGATE_TO_AGENT_TOOL,
    SEND_MESSAGE_TO_SUBAGENT_TOOL,
)
from app.services.tools.bindings import (
    ResolvedToolset,
    ToolContext,
    ToolExecutionRuntime,
    ToolSourceContext,
    build_tool_spec,
    finalize_resolved_toolset,
    make_native_tool,
)
from app.services.tools.execution import link_run_task_metadata
from app.services.tools.invocation import (
    PlannedToolActionInput,
    acquire_action_dispatch,
    complete_action_dispatch,
    prepare_planned_tool_actions,
    run_governed_tool_call,
)
from app.services.auth.approvals import canonicalize_tool_arguments
import app.services.runtime.finalization as finalization_module
from tests.support.models import ScriptedChatModel, ai_text, ai_tool_calls, invoke_tool, resolved_toolset
from tests.support.v2 import TestUserSpec, v2_test_env


class _TargetArgs(BaseModel):
    target: str


@pytest.mark.anyio
async def test_p0_3_held_call_ids_rechecked_when_policy_tightens_during_wait(tmp_path: Path) -> None:
    """[P0-3] 审批等待期间策略收紧（REQUIRE_APPROVAL / DENY_UNAPPROVED）后，held_call_ids 绝不得免审偷跑。"""
    async with v2_test_env(tmp_path, db_name="p0-3-held.db", seed_default_model=True, seed_default_agent=True) as env:
        risky_calls: list[str] = []
        held_calls: list[str] = []

        class _HeldMode(TypedDict):
            decision: ToolAuthOutcome
            reason: ToolAuthReason

        held_mode: _HeldMode = {"decision": ToolAuthOutcome.ALLOW, "reason": ToolAuthReason.ALLOWED}

        async def _run_risky(_ctx: ToolContext, args: dict[str, Any]) -> str:
            risky_calls.append(str(args["target"]))
            return f"RISKY:{args['target']}"

        async def _run_held(_ctx: ToolContext, args: dict[str, Any]) -> str:
            held_calls.append(str(args["target"]))
            return f"HELD:{args['target']}"

        def _build_specs():
            risky_spec = build_tool_spec(
                ToolDefinition(
                    name="deploy_release",
                    effect=ToolEffect.WRITE,
                    recovery=RecoveryPolicy.MANUAL,
                    action_domain=ToolActionDomain.PERSISTENT_ACTION,
                    default_requires_approval=True,
                ),
                factory=lambda ctx: make_native_tool(
                    name="deploy_release",
                    description="发布变更",
                    handler=_run_risky,
                    args_model=_TargetArgs,
                    base_context=ctx,
                ),
                enabled=lambda _run: True,
                decision=ToolAuthorizationDecision(
                    outcome=ToolAuthOutcome.REQUIRE_APPROVAL,
                    reason=ToolAuthReason.APPROVAL_REQUIRED,
                    source="test",
                ),
            )
            held_spec = build_tool_spec(
                ToolDefinition(
                    name="mutate_config",
                    effect=ToolEffect.WRITE,
                    recovery=RecoveryPolicy.MANUAL,
                    action_domain=ToolActionDomain.PERSISTENT_ACTION,
                    default_requires_approval=(held_mode["decision"] == ToolAuthOutcome.REQUIRE_APPROVAL),
                ),
                factory=lambda ctx: make_native_tool(
                    name="mutate_config",
                    description="变更配置",
                    handler=_run_held,
                    args_model=_TargetArgs,
                    base_context=ctx,
                ),
                enabled=lambda _run: True,
                decision=ToolAuthorizationDecision(
                    outcome=held_mode["decision"],
                    reason=held_mode["reason"],
                    source="test",
                ),
            )
            return risky_spec, held_spec

        async def _resolve_tools(_db, _run: AgentRun):
            r_spec, h_spec = _build_specs()
            r_tool = r_spec.factory(None)  # type: ignore[arg-type]
            h_tool = h_spec.factory(None)  # type: ignore[arg-type]
            interrupt_on = {"deploy_release": True}
            if held_mode["decision"] == ToolAuthOutcome.REQUIRE_APPROVAL:
                interrupt_on["mutate_config"] = True
            return resolved_toolset(
                [r_tool, h_tool],
                tool_specs={"deploy_release": r_spec, "mutate_config": h_spec},
                interrupt_on=interrupt_on,
            )

        # Case A: 等待期间 held 工具策略从 ALLOW 收紧为 REQUIRE_APPROVAL
        async with env.sessions.begin() as db:
            run_a = await create_run(db, 2, input_text="发布并修改配置")
        pause_model_a = ScriptedChatModel(
            responses=[
                ai_tool_calls(
                    [
                        {"name": "deploy_release", "args": {"target": "prod"}, "id": "call-risky-a"},
                        {"name": "mutate_config", "args": {"target": "prod"}, "id": "call-held-a"},
                    ]
                )
            ]
        )
        paused_a = await execute_text_run(env.sessions, run_a.id, pause_model_a, resolve_tools=_resolve_tools)
        assert paused_a.state == RunState.INTERRUPTED, paused_a.failure_code
        async with env.sessions() as db:
            snap_a = await load_step_snapshot(db, paused_a.checkpoint_id or "", thread_id=run_a.thread_id)
            assert snap_a is not None and snap_a.pending_interrupt_json is not None
            assert snap_a.pending_interrupt_json["held_call_ids"] == ["call-held-a"]

        # 批准 call-risky-a 前，策略收紧：mutate_config 变为 REQUIRE_APPROVAL
        held_mode["decision"] = ToolAuthOutcome.REQUIRE_APPROVAL
        held_mode["reason"] = ToolAuthReason.APPROVAL_REQUIRED
        async with env.sessions.begin() as db:
            await resolve_interrupt(db, run_a.id, 2, InterruptDecision.APPROVE.value)

        resume_model_a = ScriptedChatModel(responses=[ai_text("完成")])
        resumed_a = await execute_text_run(env.sessions, run_a.id, resume_model_a, resolve_tools=_resolve_tools, resume=True)
        assert risky_calls == ["prod"]
        # 绝不能绕过审批执行 mutate_config！应再次挂起审批或被拒绝，且 held_calls 必须为空
        assert held_calls == [], f"held_call_ids 在策略收紧为 REQUIRE_APPROVAL 后被违规免审执行: {held_calls}"
        assert resumed_a.state in (RunState.INTERRUPTED, RunState.COMPLETED)

        # Case B: 等待期间 held 工具策略收紧为 DENY_UNAPPROVED
        risky_calls.clear()
        held_calls.clear()
        held_mode["decision"] = ToolAuthOutcome.ALLOW
        held_mode["reason"] = ToolAuthReason.ALLOWED
        async with env.sessions.begin() as db:
            run_b = await create_run(db, 2, input_text="发布并修改配置 B")
        pause_model_b = ScriptedChatModel(
            responses=[
                ai_tool_calls(
                    [
                        {"name": "deploy_release", "args": {"target": "stage"}, "id": "call-risky-b"},
                        {"name": "mutate_config", "args": {"target": "stage"}, "id": "call-held-b"},
                    ]
                )
            ]
        )
        paused_b = await execute_text_run(env.sessions, run_b.id, pause_model_b, resolve_tools=_resolve_tools)
        assert paused_b.state == RunState.INTERRUPTED

        held_mode["decision"] = ToolAuthOutcome.DENY
        held_mode["reason"] = ToolAuthReason.DENY_UNAPPROVED
        async with env.sessions.begin() as db:
            await resolve_interrupt(db, run_b.id, 2, InterruptDecision.APPROVE.value)

        resume_model_b = ScriptedChatModel(responses=[ai_text("已处理")])
        resumed_b = await execute_text_run(env.sessions, run_b.id, resume_model_b, resolve_tools=_resolve_tools, resume=True)
        assert resumed_b.state == RunState.COMPLETED, resumed_b.failure_code
        assert risky_calls == ["stage"]
        assert held_calls == [], f"held_call_ids 在策略收紧为 DENY_UNAPPROVED 后被违规执行: {held_calls}"


@pytest.mark.anyio
async def test_p1_6_recovery_verifies_interrupt_approval_evidence_for_authorized_action(tmp_path: Path) -> None:
    """[P1-6] 故障接管重放 AUTHORIZED(auth_ref=interrupt:<id>) 动作时，必须还原 ApprovedActionEvidence 并走校验。"""
    async with v2_test_env(tmp_path, db_name="p1-6-recovery.db", seed_default_model=True, seed_default_agent=True) as env:
        exec_calls: list[str] = []

        async def _run_write(_ctx: ToolContext, args: dict[str, Any]) -> str:
            exec_calls.append(str(args["target"]))
            return f"DONE:{args['target']}"

        write_spec = build_tool_spec(
            ToolDefinition(
                name="danger_write",
                effect=ToolEffect.WRITE,
                recovery=RecoveryPolicy.MANUAL,
                action_domain=ToolActionDomain.PERSISTENT_ACTION,
                default_requires_approval=True,
            ),
            factory=lambda ctx: make_native_tool(
                name="danger_write",
                description="高风险写操作",
                handler=_run_write,
                args_model=_TargetArgs,
                base_context=ctx,
            ),
            enabled=lambda _run: True,
            decision=ToolAuthorizationDecision(
                outcome=ToolAuthOutcome.REQUIRE_APPROVAL,
                reason=ToolAuthReason.APPROVAL_REQUIRED,
                source="test",
            ),
            binding_version="builtin:danger_write:v2",
        )
        # 1) 构造已过期/版本不匹配的 RunInterrupt 审批绑定 + AUTHORIZED 台账动作，验证接管时被 verify_action_approval_evidence 拦截
        async with env.sessions.begin() as db:
            run = await create_run(db, 2, input_text="恢复校验测试")
            claimed = await claim_run(db, run.id, worker_id="w-rec-1", lease_seconds=60)
            principal = build_execution_principal_from_run(claimed)
            model_resp = ai_tool_calls([{"name": "danger_write", "args": {"target": "db-1"}, "id": "tc-auth-1"}])
            state = HarnessState(
                messages=[model_resp],
                cursor=StepCursor(phase=CursorPhase.TOOL_PLANNED).to_dict(),
            )
            snap = await save_step_snapshot(
                db,
                thread_id=claimed.thread_id,
                run_id=claimed.id,
                owner_id=claimed.owner_id,
                node_name="action",
                step_index=1,
                state=state,
                lease_token=claimed.lease_token or "",
                tenant_id=int(claimed.tenant_id),
            )
            claimed.checkpoint_id = snap.id
            # 绑定为已过期时间 + 旧版本 v1（与实时 v2 不一致）
            expired_binding = build_action_binding_payload(
                write_spec,
                principal=principal,
                args={"target": "db-1"},
                tool_name="danger_write",
                expires_at=shanghai_now() - timedelta(minutes=10),
            )
            intr = RunInterrupt(
                id="intr-expired-1",
                tenant_id=int(claimed.tenant_id),
                run_id=claimed.id,
                owner_id=claimed.owner_id,
                checkpoint_id=snap.id,
                kind=InterruptKind.TOOL_APPROVAL,
                state=InterruptState.RESOLVED,
                payload={"actions": [{"name": "danger_write", "call_id": "tc-auth-1", "binding": expired_binding}]},
                resolution={"decision": "approve", "decisions": ["approve"]},
            )
            db.add(intr)
            await db.flush()
            _, args_dig, _ = canonicalize_tool_arguments({"target": "db-1"})
            actions = await prepare_planned_tool_actions(
                db,
                tenant_id=int(claimed.tenant_id),
                run_id=claimed.id,
                committed_step_id=snap.id,
                items=[
                    PlannedToolActionInput(
                        step_seq=0,
                        tool_call_id="tc-auth-1",
                        tool_name="danger_write",
                        tool_version="v2",
                        args_digest=args_dig,
                        effect=ToolEffect.WRITE.value,
                        recovery=RecoveryPolicy.MANUAL.value,
                    )
                ],
            )
            actions[0].state = ToolActionState.AUTHORIZED.value
            actions[0].auth_ref = f"interrupt:{intr.id}"
            await db.flush()
            attempt = attempt_from_run(claimed)

        assert write_spec.factory is not None
        tool_obj = write_spec.factory(cast(ToolContext, None))
        ts = resolved_toolset([tool_obj], tool_specs={"danger_write": write_spec}, interrupt_on={"danger_write": True})
        async with env.sessions() as db:
            run_row = await db.get(AgentRun, run.id)
            assert run_row is not None
        exec_ctx = RunExecutionContext(
            sessions=env.sessions,
            run=run_row,
            attempt=attempt,
            model=ScriptedChatModel(responses=[ai_text("ok")]),
            catalog_model=None,
            resolved_toolset=ts,
            interrupt=None,
            session_allowed_names=frozenset(),
            input_content="恢复校验测试",
            runtime_config=RuntimeRunConfig.from_run(run_row, ts.tools, tool_specs=ts.tool_specs),
            resume=False,
            resolve_tools=None,
            settings=AppSettings(),
            timeout_seconds=30.0,
            cancel_poll_seconds=1.0,
            last_checkpoint_id=snap.id,
            last_step_index=1,
            drain_snapshot=snap,
        )
        # Wave-2：reconcile_checkpoint 不再内联重放审批动作，仅剥离未闭合 tool call 并交由执行层校验审批证据
        exp_rec = await reconcile_checkpoint(exec_ctx)
        assert isinstance(exp_rec, PreparedExecution)
        assert exec_calls == [], "过期审批证据在故障接管重放时被绕过执行！"

        expired_ev = ApprovedActionEvidence.from_binding_dict(intr.id, "tc-auth-1", expired_binding)
        assert expired_ev is not None
        sem_p16 = asyncio.Semaphore(2)
        with pytest.raises(PermissionError, match="审批绑定校验失败"):
            await run_governed_tool_call(
                sessions=env.sessions,
                run_id=run.id,
                owner_id=2,
                lease_token=attempt.token,
                settings=AppSettings(),
                call=ToolCallPart(tool_name="danger_write", args={"target": "db-1"}, tool_call_id="tc-auth-1"),
                args={"target": "db-1"},
                handler=lambda a: _run_write(cast(ToolContext, None), a),
                spec=write_spec,
                active_skill_allowed=None,
                managed_tool_names=frozenset(),
                session_allowed_names=frozenset(),
                approved_call_ids=set(),
                approved_evidence={"tc-auth-1": expired_ev},
                tool_call_semaphore=sem_p16,
                tool_timeout_seconds=30,
                batch_size=1,
                action_batch_size=1,
                control_plane=False,
                action_id=actions[0].id,
            )
        assert exec_calls == [], "过期审批证据在 run_governed_tool_call 执行时被绕过！"

        # 2) 当 auth_ref="interrupt:missing" 无法还原 RunInterrupt 证据时，绝不跳过审批直接执行
        async with env.sessions.begin() as db:
            act_row = await db.get(RunToolAction, actions[0].id)
            assert act_row is not None
            act_row.auth_ref = "interrupt:nonexistent-intr-id"
        missing_res = await reconcile_checkpoint(exec_ctx)
        assert isinstance(missing_res, PreparedExecution)
        assert exec_calls == [], "缺失 RunInterrupt 审批证据时被绕过执行！"

        # 3) 当 RunInterrupt 审批绑定合法且未过期时，经 run_governed_tool_call 通过校验并正常执行一次
        async with env.sessions.begin() as db:
            run_ok = await create_run(db, 2, input_text="恢复有效审批校验")
            claimed_ok = await claim_run(db, run_ok.id, worker_id="w-rec-ok", lease_seconds=60)
            principal_ok = build_execution_principal_from_run(claimed_ok)
            resp_ok = ai_tool_calls([{"name": "danger_write", "args": {"target": "db-ok"}, "id": "tc-auth-ok"}])
            snap_ok = await save_step_snapshot(
                db,
                thread_id=claimed_ok.thread_id,
                run_id=claimed_ok.id,
                owner_id=claimed_ok.owner_id,
                node_name="action",
                step_index=1,
                state=HarnessState(
                    messages=[resp_ok],
                    cursor=StepCursor(phase=CursorPhase.TOOL_PLANNED).to_dict(),
                ),
                lease_token=claimed_ok.lease_token or "",
                tenant_id=int(claimed_ok.tenant_id),
            )
            claimed_ok.checkpoint_id = snap_ok.id
            valid_binding = build_action_binding_payload(
                write_spec,
                principal=principal_ok,
                args={"target": "db-ok"},
                tool_name="danger_write",
                expires_at=shanghai_now() + timedelta(minutes=15),
            )
            intr_ok = RunInterrupt(
                id="intr-valid-1",
                tenant_id=int(claimed_ok.tenant_id),
                run_id=claimed_ok.id,
                owner_id=claimed_ok.owner_id,
                checkpoint_id=snap_ok.id,
                kind=InterruptKind.TOOL_APPROVAL,
                state=InterruptState.RESOLVED,
                payload={"actions": [{"name": "danger_write", "call_id": "tc-auth-ok", "binding": valid_binding}]},
                resolution={"decision": "approve", "decisions": ["approve"]},
            )
            db.add(intr_ok)
            await db.flush()
            _, args_dig_ok, _ = canonicalize_tool_arguments({"target": "db-ok"})
            acts_ok = await prepare_planned_tool_actions(
                db,
                tenant_id=int(claimed_ok.tenant_id),
                run_id=claimed_ok.id,
                committed_step_id=snap_ok.id,
                items=[
                    PlannedToolActionInput(
                        step_seq=0,
                        tool_call_id="tc-auth-ok",
                        tool_name="danger_write",
                        tool_version="v2",
                        args_digest=args_dig_ok,
                        effect=ToolEffect.WRITE.value,
                        recovery=RecoveryPolicy.MANUAL.value,
                    )
                ],
            )
            acts_ok[0].state = ToolActionState.AUTHORIZED.value
            acts_ok[0].auth_ref = f"interrupt:{intr_ok.id}"
            await db.flush()
            attempt_ok = attempt_from_run(claimed_ok)
        async with env.sessions() as db:
            run_ok_row = await db.get(AgentRun, run_ok.id)
            assert run_ok_row is not None
        exec_ctx_ok = RunExecutionContext(
            sessions=env.sessions,
            run=run_ok_row,
            attempt=attempt_ok,
            model=ScriptedChatModel(responses=[ai_text("ok")]),
            catalog_model=None,
            resolved_toolset=ts,
            interrupt=None,
            session_allowed_names=frozenset(),
            input_content="恢复有效审批校验",
            runtime_config=RuntimeRunConfig.from_run(run_ok_row, ts.tools, tool_specs=ts.tool_specs),
            resume=False,
            resolve_tools=None,
            settings=AppSettings(),
            timeout_seconds=30.0,
            cancel_poll_seconds=1.0,
            last_checkpoint_id=snap_ok.id,
            last_step_index=1,
            drain_snapshot=snap_ok,
        )
        ok_rec = await reconcile_checkpoint(exec_ctx_ok)
        assert isinstance(ok_rec, PreparedExecution)
        assert exec_calls == []
        valid_ev = ApprovedActionEvidence.from_binding_dict(intr_ok.id, "tc-auth-ok", valid_binding)
        assert valid_ev is not None
        ok_out = await run_governed_tool_call(
            sessions=env.sessions,
            run_id=run_ok.id,
            owner_id=2,
            lease_token=attempt_ok.token,
            settings=AppSettings(),
            call=ToolCallPart(tool_name="danger_write", args={"target": "db-ok"}, tool_call_id="tc-auth-ok"),
            args={"target": "db-ok"},
            handler=lambda a: _run_write(cast(ToolContext, None), a),
            spec=write_spec,
            active_skill_allowed=None,
            managed_tool_names=frozenset(),
            session_allowed_names=frozenset(),
            approved_call_ids=set(),
            approved_evidence={"tc-auth-ok": valid_ev},
            tool_call_semaphore=sem_p16,
            tool_timeout_seconds=30,
            batch_size=1,
            action_batch_size=1,
            control_plane=False,
            action_id=acts_ok[0].id,
        )
        assert ok_out == "DONE:db-ok"
        assert exec_calls == ["db-ok"]

        # 4) [P1-6 旁路回归] auth_ref="policy:allow" 的 AUTHORIZED 动作（如崩溃重开的幂等动作），策略收紧为 REQUIRE_APPROVAL 时绝不跳过审批
        exec_calls.clear()
        async with env.sessions.begin() as db:
            run_pol = await create_run(db, 2, input_text="非中断授权策略收紧")
            claimed_pol = await claim_run(db, run_pol.id, worker_id="w-rec-pol", lease_seconds=60)
            resp_pol = ai_tool_calls([{"name": "danger_write", "args": {"target": "db-tight"}, "id": "tc-pol-1"}])
            snap_pol = await save_step_snapshot(
                db,
                thread_id=claimed_pol.thread_id,
                run_id=claimed_pol.id,
                owner_id=claimed_pol.owner_id,
                node_name="action",
                step_index=1,
                state=HarnessState(
                    messages=[resp_pol],
                    cursor=StepCursor(phase=CursorPhase.TOOL_PLANNED).to_dict(),
                ),
                lease_token=claimed_pol.lease_token or "",
                tenant_id=int(claimed_pol.tenant_id),
            )
            claimed_pol.checkpoint_id = snap_pol.id
            _, args_dig_pol, _ = canonicalize_tool_arguments({"target": "db-tight"})
            acts_pol = await prepare_planned_tool_actions(
                db,
                tenant_id=int(claimed_pol.tenant_id),
                run_id=claimed_pol.id,
                committed_step_id=snap_pol.id,
                items=[
                    PlannedToolActionInput(
                        step_seq=0,
                        tool_call_id="tc-pol-1",
                        tool_name="danger_write",
                        tool_version="v2",
                        args_digest=args_dig_pol,
                        effect=ToolEffect.WRITE.value,
                        recovery=RecoveryPolicy.IDEMPOTENT.value,
                    )
                ],
            )
            acts_pol[0].state = ToolActionState.AUTHORIZED.value
            acts_pol[0].auth_ref = "policy:allow"
            await db.flush()
            attempt_pol = attempt_from_run(claimed_pol)
        async with env.sessions() as db:
            run_pol_row = await db.get(AgentRun, run_pol.id)
            assert run_pol_row is not None
        exec_ctx_pol = RunExecutionContext(
            sessions=env.sessions,
            run=run_pol_row,
            attempt=attempt_pol,
            model=ScriptedChatModel(responses=[ai_text("ok")]),
            catalog_model=None,
            resolved_toolset=ts,
            interrupt=None,
            session_allowed_names=frozenset(),
            input_content="非中断授权策略收紧",
            runtime_config=RuntimeRunConfig.from_run(run_pol_row, ts.tools, tool_specs=ts.tool_specs),
            resume=False,
            resolve_tools=None,
            settings=AppSettings(),
            timeout_seconds=30.0,
            cancel_poll_seconds=1.0,
            last_checkpoint_id=snap_pol.id,
            last_step_index=1,
            drain_snapshot=snap_pol,
        )
        pol_res = await reconcile_checkpoint(exec_ctx_pol)
        assert isinstance(pol_res, PreparedExecution)
        assert exec_calls == [], "auth_ref='policy:allow' 在策略收紧为 REQUIRE_APPROVAL 后被绕过执行！"
        pol_out = await run_governed_tool_call(
            sessions=env.sessions,
            run_id=run_pol.id,
            owner_id=2,
            lease_token=attempt_pol.token,
            settings=AppSettings(),
            call=ToolCallPart(tool_name="danger_write", args={"target": "db-tight"}, tool_call_id="tc-pol-1"),
            args={"target": "db-tight"},
            handler=lambda a: _run_write(cast(ToolContext, None), a),
            spec=replace(
                write_spec,
                binding=replace(
                    write_spec.binding,
                    decision=ToolAuthorizationDecision(outcome=ToolAuthOutcome.ALLOW, reason=ToolAuthReason.ALLOWED, source="test"),
                ),
            ),
            active_skill_allowed=None,
            managed_tool_names=frozenset(),
            session_allowed_names=frozenset(),
            approved_call_ids=set(),
            tool_call_semaphore=sem_p16,
            tool_timeout_seconds=30,
            batch_size=1,
            action_batch_size=1,
            control_plane=False,
            action_id=acts_pol[0].id,
        )
        assert "approval_required" in str(pol_out)
        assert exec_calls == [], "auth_ref='policy:allow' 在策略收紧为 REQUIRE_APPROVAL 后被绕过执行！"


@pytest.mark.anyio
async def test_p1_1_cancel_requested_settles_action_and_terminal_cleans_budget(tmp_path: Path) -> None:
    """[P1-1] CANCEL_REQUESTED 宽限期内允许在途 RunToolAction 结算并释放/结算根预算；终态清理残留预留。"""
    async with v2_test_env(tmp_path, db_name="p1-1-cancel-settle.db", seed_default_model=True, seed_default_agent=True) as env:
        async with env.sessions.begin() as db:
            run = await create_run(db, 2, input_text="取消期间工具结算")
            claimed = await claim_run(db, run.id, worker_id="w-cancel-1", lease_seconds=60)
            await initialize_root_budget(db, claimed.id, max_total_actions=5)
            attempt = attempt_from_run(claimed)
            actions = await prepare_planned_tool_actions(
                db,
                tenant_id=int(claimed.tenant_id),
                run_id=claimed.id,
                committed_step_id="step-cancel-1",
                items=[
                    PlannedToolActionInput(
                        step_seq=0,
                        tool_call_id="tc-c1",
                        tool_name="write_item",
                        tool_version="v1",
                        args_digest="a" * 64,
                        effect=ToolEffect.WRITE.value,
                        recovery=RecoveryPolicy.MANUAL.value,
                    ),
                    PlannedToolActionInput(
                        step_seq=1,
                        tool_call_id="tc-c2",
                        tool_name="write_item",
                        tool_version="v1",
                        args_digest="b" * 64,
                        effect=ToolEffect.WRITE.value,
                        recovery=RecoveryPolicy.MANUAL.value,
                    ),
                ],
            )
            act1, act2 = actions[0], actions[1]
            await acquire_action_dispatch(db, act1.id, attempt=attempt, auth_ref="policy:allowed")
            await acquire_action_dispatch(db, act2.id, attempt=attempt, auth_ref="policy:allowed")
            # 请求取消 -> CANCEL_REQUESTED
            await request_cancel(db, claimed.id, 2)

        # 1) 陈旧 Attempt 在 CANCEL_REQUESTED 期间仍必须被拒绝
        stale_attempt = AttemptRef(
            run_id=claimed.id,
            tenant_id=int(claimed.tenant_id),
            worker_id=claimed.worker_id,
            epoch=attempt.epoch,
            token="wrong-token",
        )
        async with env.sessions.begin() as db:
            _, stale_committed = await complete_action_dispatch(
                db,
                act1.id,
                attempt=stale_attempt,
                outcome=ToolActionState.SUCCEEDED,
                result_ref={"content": "stale"},
            )
            assert stale_committed is False

        # 2) 当前合法 Attempt 在 CANCEL_REQUESTED 期间完成 act1 -> 必须推进终态并结算 reserved_actions
        async with env.sessions.begin() as db:
            updated_act1, committed = await complete_action_dispatch(
                db,
                act1.id,
                attempt=attempt,
                outcome=ToolActionState.SUCCEEDED,
                result_ref={"content": "done_in_grace"},
            )
            assert committed is True
            assert updated_act1.state == ToolActionState.SUCCEEDED.value
            tracker = await load_root_budget_tracker(db, run_id=claimed.id)
            assert tracker is not None
            assert tracker.settled_actions == 1
            assert tracker.reserved_actions == 1

        # 3) 若 act2 未结算且运行进入 FAILED / CANCELLED（如宽限超时），终态边界不得保留残留预留；未决动作状态应保留为待核对
        async with env.sessions.begin() as db:
            cur = await db.get(AgentRun, claimed.id)
            assert cur is not None
            await transition_run_state(
                db,
                cur,
                RunState.CANCELLED,
                now=shanghai_now(naive=True),
                attempt=attempt,
                failure_code="cancel_timeout",
            )
        async with env.sessions() as db:
            tracker_after = await load_root_budget_tracker(db, run_id=claimed.id)
            act2_after = await db.get(RunToolAction, act2.id)
            assert tracker_after is not None
            assert tracker_after.reserved_actions == 0
            assert act2_after is not None and act2_after.state == ToolActionState.UNKNOWN.value


@pytest.mark.anyio
async def test_p1_2_and_p2_8_detach_guards_and_finalize_cancel_deletes_pending_artifacts(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    fake_s3: Any,
) -> None:
    """[P2-8] finalize_run 取消即作废 PENDING 产物（detach_interrupted_run 静默转后台已下线）。"""
    art_settings = ArtifactStorageSettings(s3_bucket="test-p1-2-art", s3_prefix="y-point/artifacts/")
    fake_s3.create_bucket(Bucket=art_settings.s3_bucket)
    settings = AppSettings(artifact=art_settings)

    async with v2_test_env(
        tmp_path,
        db_name="p1-2-detach-art.db",
        seed_default_model=True,
        seed_default_agent=True,
        monkeypatch=monkeypatch,
        sandbox_storage=True,
    ) as env:
        # [P2-8] finalize_run 暂存期间取消胜出 -> 立即将该 Run 的 PENDING 产物置为 DELETED
        async with env.sessions.begin() as db:
            run_c = await create_run(db, 2, input_text="暂存后取消作废产物")
            run_c_id = run_c.id
        async with env.sessions() as db:
            run_c_row = await db.get(AgentRun, run_c_id)
            assert run_c_row is not None
        manager = SandboxSessionManager(settings=settings)
        b_c = SandboxWorkspaceBackend(manager=manager, sessions=env.sessions, run=run_c_row, settings=settings)
        w_c = wrap_run_workspace(b_c, readonly=False)
        await w_c.write_bytes("/workspace/output/cancel_draft.md", b"# Should be deleted\n")

        orig_pub = finalization_module.publish_workspace_output_deliverables

        async def _stage_then_cancel(sess_maker, target_run, lease_tok, caps, **kwargs):
            staged = await orig_pub(sess_maker, target_run, lease_tok, caps, **kwargs)
            async with sess_maker.begin() as db:
                await request_cancel(db, target_run.id, 2)
            return staged

        async def _resolve_ws(_db, target_run):
            backend = SandboxWorkspaceBackend(manager=manager, sessions=env.sessions, run=target_run, settings=settings)
            ws = wrap_run_workspace(backend, readonly=False)
            cap = SandboxWorkspaceCapability(ws, backend=backend)
            backend._acquired = True
            return ResolvedToolset(tools=[], capabilities=(cap,))

        monkeypatch.setattr(finalization_module, "publish_workspace_output_deliverables", _stage_then_cancel)
        try:
            res_c = await execute_text_run(
                env.sessions,
                run_c_id,
                ScriptedChatModel([ModelResponse(parts=[TextPart(content="草稿完成")])]),
                resolve_tools=_resolve_ws,
                settings=settings,
            )
            assert res_c.state == RunState.CANCELLED
        finally:
            monkeypatch.setattr(finalization_module, "publish_workspace_output_deliverables", orig_pub)

        async with env.sessions() as db:
            arts_c = list((await db.scalars(select(Artifact).where(Artifact.run_id == run_c_id))).all())
            assert len(arts_c) == 1
            assert arts_c[0].state == ArtifactState.DELETED


@pytest.mark.anyio
async def test_p1_3_and_p1_4_write_tools_lease_fence_authorized_invocation_and_version_zero_cas(
    tmp_path: Path,
) -> None:
    """[P1-3 & P1-4] link_run_task_metadata 修复 version=0 CAS；写工具消费 AuthorizedInvocation 并在提交前校租约围栏。"""
    async with v2_test_env(tmp_path, db_name="p1-3-4-fence.db", seed_default_model=True, seed_default_agent=True) as env:
        # 1) [P1-4] version == 0 的 QUEUED 运行使用 link_run_task_metadata 不得因 int(0 or 1) 误失败
        async with env.sessions.begin() as db:
            run_v0 = await create_run(db, 2, input_text="v0 CAS 测试")
            run_v0.version = 0
            run_v0.task_list = {"version": 1, "revision": 1, "items": [{"id": "t1", "title": "步1", "status": "pending"}]}
            await db.flush()
            linked = await link_run_task_metadata(
                db,
                run_id=run_v0.id,
                item_id="t1",
                assigned_run_id="child-v0",
            )
            assert linked is True
            assert int(run_v0.version) == 1

        # 2) [P1-3] ProjectToolSource / MemoryToolSource / AutomationToolSource 消费 AuthorizedInvocation + 提交前租约失权回滚
        h2 = env.auth("user")
        proj_resp = await env.client.post(
            "/api/v2/projects",
            headers=h2,
            json={"name": "围栏测试项目", "instructions": "原始指令"},
        )
        assert proj_resp.status_code == 201, proj_resp.text
        proj_id = proj_resp.json()["id"]

        async with env.sessions.begin() as db:
            sess = AgentSession(
                id=str(uuid4()),
                tenant_id=1,
                owner_id=2,
                thread_id=str(uuid4()),
                title="围栏会话",
                project_id=proj_id,
            )
            db.add(sess)
            await db.flush()
            run_w = await create_run(
                db,
                2,
                session_id=sess.id,
                thread_id=sess.thread_id,
                project_id=proj_id,
                input_text="写工具围栏",
                agent_system_prompt="",
                agent_max_output_tokens=None,
            )
            claimed_w = await claim_run(db, run_w.id, worker_id="w-fence", lease_seconds=60)
            model_row = await db.get(ModelCatalog, 1)
            assert model_row is not None
            proj_specs = await ProjectToolSource().specs(db, claimed_w, context=ToolSourceContext(sessions=env.sessions, model=model_row))
            auto_specs = await AutomationToolSource().specs(db, claimed_w, context=ToolSourceContext(sessions=env.sessions, model=model_row))
            valid_token = claimed_w.lease_token or ""
            principal = build_execution_principal_from_run(claimed_w)

        prev_mem = memory_runtime_or_none()
        configure_memory_runtime(
            build_memory_deps(
                env.sessions,
                dialect_name="sqlite",
                settings=MemoryRuntimeSettings(enabled=True),
                model_resolver=NullMemoryModelResolver(),
            )
        )
        try:
            async with env.sessions() as db:
                run_mem = await db.get(AgentRun, claimed_w.id)
                model_row2 = await db.get(ModelCatalog, 1)
                assert run_mem is not None and model_row2 is not None
                mem_specs = await MemoryToolSource().specs(db, run_mem, context=ToolSourceContext(sessions=env.sessions, model=model_row2))

            upd_proj_spec = next(s for s in proj_specs if s.name == "update_project_instructions")
            save_mem_spec = next(s for s in mem_specs if s.name == "save_memory")
            create_auto_spec = next(s for s in auto_specs if s.name == "create_automation")
            assert upd_proj_spec.factory is not None
            assert save_mem_spec.factory is not None
            assert create_auto_spec.factory is not None

            # 2a) Denied AuthorizedInvocation -> 拒绝且零落库
            deny_decision = ToolAuthorizationDecision(
                outcome=ToolAuthOutcome.DENY,
                reason=ToolAuthReason.CAPABILITY_DENIED,
                message="授权上下文拒绝",
                source="test",
            )
            deny_inv = AuthorizedInvocation(
                invocation_id="inv-deny-1",
                principal=principal,
                capability=Capability.of(CapabilityResource.WORKSPACE, CapabilityOperation.WRITE),
                verified_binding=ToolBinding(tool_name="update_project_instructions", decision=deny_decision),
                execution_budget=ExecutionBudget(timeout_seconds=30),
                decision=deny_decision,
            )
            deny_ctx = ToolContext(
                sessions=env.sessions,
                run_id=claimed_w.id,
                owner_id=2,
                lease_token=valid_token,
                runtime=ToolExecutionRuntime(authorized_invocation=deny_inv),
                principal=principal,
            )
            deny_out = await invoke_tool(
                upd_proj_spec.factory(deny_ctx),
                deny_ctx,
                {"mode": "replace", "content": "越权内容", "summary": "越权"},
            )
            assert "denied" in str(deny_out).lower() or "拒绝" in str(deny_out)
            async with env.sessions() as db:
                proj_after_deny = await db.get(Project, proj_id)
                assert proj_after_deny is not None and proj_after_deny.instructions == "原始指令"

            # 2b) 失权（错误 lease_token）-> 三类写工具全部回滚并抛 RunConflictError，零落库
            allow_decision = ToolAuthorizationDecision(
                outcome=ToolAuthOutcome.ALLOW,
                reason=ToolAuthReason.ALLOWED,
                source="test",
            )
            stale_inv = AuthorizedInvocation(
                invocation_id="inv-stale-1",
                principal=principal,
                capability=Capability.of(CapabilityResource.WORKSPACE, CapabilityOperation.WRITE),
                verified_binding=ToolBinding(tool_name="write_tool", decision=allow_decision),
                execution_budget=ExecutionBudget(timeout_seconds=30),
                decision=allow_decision,
            )
            stale_ctx = ToolContext(
                sessions=env.sessions,
                run_id=claimed_w.id,
                owner_id=2,
                lease_token="revoked-stale-lease-token",
                runtime=ToolExecutionRuntime(authorized_invocation=stale_inv),
                principal=principal,
            )
            with pytest.raises(RunConflictError):
                await invoke_tool(
                    upd_proj_spec.factory(stale_ctx),
                    stale_ctx,
                    {"mode": "replace", "content": "失权写入", "summary": "失权"},
                )
            with pytest.raises(RunConflictError):
                await invoke_tool(
                    save_mem_spec.factory(stale_ctx),
                    stale_ctx,
                    {
                        "kind": "preference",
                        "subject": "报告格式",
                        "content": "默认用表格",
                        "long_term": True,
                    },
                )
            with pytest.raises(RunConflictError):
                await invoke_tool(
                    create_auto_spec.factory(stale_ctx),
                    stale_ctx,
                    {
                        "name": "失权自动化",
                        "prompt": "巡检",
                        "trigger_type": "interval",
                        "trigger_config": {"every_minutes": 60},
                    },
                )
            async with env.sessions() as db:
                proj_row = await db.get(Project, proj_id)
                assert proj_row is not None and proj_row.instructions == "原始指令"
                mems = list((await db.scalars(select(MemoryItem))).all())
                assert mems == []
                autos = list((await db.scalars(select(Automation))).all())
                assert autos == []

            # 2c) 有效租约下可成功创建自动化，且 update/toggle/delete 在租约失效时同样回滚并抛 RunConflictError
            valid_inv = AuthorizedInvocation(
                invocation_id="inv-valid-1",
                principal=principal,
                capability=Capability.of(CapabilityResource.AUTOMATION, CapabilityOperation.CREATE),
                verified_binding=ToolBinding(tool_name="create_automation", decision=allow_decision),
                execution_budget=ExecutionBudget(timeout_seconds=30),
                decision=allow_decision,
            )
            valid_ctx = ToolContext(
                sessions=env.sessions,
                run_id=claimed_w.id,
                owner_id=2,
                lease_token=valid_token,
                runtime=ToolExecutionRuntime(authorized_invocation=valid_inv),
                principal=principal,
            )
            created_raw = await invoke_tool(
                create_auto_spec.factory(valid_ctx),
                valid_ctx,
                {
                    "name": "合法自动化",
                    "prompt": "巡检",
                    "trigger_type": "interval",
                    "trigger_config": {"every_minutes": 60},
                },
            )
            assert "合法自动化" in str(created_raw)
            async with env.sessions() as db:
                created_autos = list((await db.scalars(select(Automation))).all())
                assert len(created_autos) == 1
                created_auto_id = created_autos[0].id

            upd_auto_spec = next(s for s in auto_specs if s.name == "update_automation")
            tog_auto_spec = next(s for s in auto_specs if s.name == "toggle_automation")
            del_auto_spec = next(s for s in auto_specs if s.name == "delete_automation")
            assert upd_auto_spec.factory is not None
            assert tog_auto_spec.factory is not None
            assert del_auto_spec.factory is not None
            with pytest.raises(RunConflictError):
                await invoke_tool(
                    upd_auto_spec.factory(stale_ctx),
                    stale_ctx,
                    {"automation_id": created_auto_id, "name": "失权改名"},
                )
            with pytest.raises(RunConflictError):
                await invoke_tool(
                    tog_auto_spec.factory(stale_ctx),
                    stale_ctx,
                    {"automation_id": created_auto_id, "action": "pause"},
                )
            with pytest.raises(RunConflictError):
                await invoke_tool(
                    del_auto_spec.factory(stale_ctx),
                    stale_ctx,
                    {"automation_id": created_auto_id},
                )
            async with env.sessions() as db:
                auto_still = await db.get(Automation, created_auto_id)
                assert auto_still is not None and auto_still.name == "合法自动化" and auto_still.is_deleted == 0
        finally:
            if prev_mem is not None:
                configure_memory_runtime(prev_mem)
            else:
                memory_service._RUNTIME_SLOT.restore(None)


@pytest.mark.anyio
async def test_p1_5_automation_create_rbac_api_and_runtime_capability(tmp_path: Path) -> None:
    """[P1-5] 仅持有 PermissionCode.AUTOMATION_CREATE 的主体可通过 API 或工具创建自动化；纯 MEMBER 拒绝。"""
    users = (
        TestUserSpec(id=1, username="admin", role=UserRole.ADMIN),
        TestUserSpec(id=2, username="builder_u", role=UserRole.USER),
        TestUserSpec(id=3, username="member_only", role=UserRole.USER),
    )
    async with v2_test_env(
        tmp_path,
        db_name="p1-5-rbac-auto.db",
        users=users,
        seed_default_model=True,
        seed_default_agent=True,
    ) as env:
        # 将 member_only(id=3) 降权为仅持有 MEMBER 角色（移除 BUILDER）
        async with env.sessions.begin() as db:
            builder_role = await db.scalar(select(Role).where(Role.code == BuiltinRoleCode.BUILDER.value))
            assert builder_role is not None
            await db.execute(
                delete(RoleBinding).where(
                    RoleBinding.subject_id == 3,
                    RoleBinding.role_id == builder_role.id,
                )
            )

        # 1) HTTP API: member_only 创建自动化必须返回 403 PERMISSION_DENIED；builder_u 返回 201
        payload = {
            "name": "RBAC 巡检",
            "prompt": "执行巡检",
            "trigger_type": "interval",
            "trigger_config": {"every_minutes": 60},
        }
        denied_resp = await env.client.post("/api/v2/automations", headers=env.auth("member_only"), json=payload)
        assert denied_resp.status_code == 403, denied_resp.text

        ok_resp = await env.client.post("/api/v2/automations", headers=env.auth("builder_u"), json=payload)
        assert ok_resp.status_code == 201, ok_resp.text

        # 2) 运行时 Capability: member_only 的 principal_capabilities 不含 automation:create，builder_u 包含
        create_auto_def = ToolDefinition(
            name="create_automation",
            effect=ToolEffect.WRITE,
            recovery=RecoveryPolicy.MANUAL,
            action_domain=ToolActionDomain.PERSISTENT_ACTION,
            default_requires_approval=True,
        )
        async with env.sessions.begin() as db:
            run_member = await create_run(db, 3, input_text="尝试建自动化")
            run_builder = await create_run(db, 2, input_text="允许建自动化")
            facts_member = await resolve_run_policy_facts(db, run_member, settings=AppSettings(), skip_agent_access=True)
            facts_builder = await resolve_run_policy_facts(db, run_builder, settings=AppSettings(), skip_agent_access=True)

        assert not any(
            c.resource == CapabilityResource.AUTOMATION and c.operation == CapabilityOperation.CREATE for c in facts_member.principal_capabilities
        ), "纯 MEMBER 主体不应获得 automation:create 能力"
        assert any(c.resource == CapabilityResource.AUTOMATION and c.operation == CapabilityOperation.READ for c in facts_member.principal_capabilities)
        dec_member = compose_tool_authorization(create_auto_def, principal=facts_member.principal, facts=facts_member)
        assert dec_member.is_denied

        assert any(c.resource == CapabilityResource.AUTOMATION and c.operation == CapabilityOperation.CREATE for c in facts_builder.principal_capabilities)
        dec_builder = compose_tool_authorization(create_auto_def, principal=facts_builder.principal, facts=facts_builder)
        assert not dec_builder.is_denied

        # 3) [P0 空间混淆代理人回归] 空间 OWNER Bob(id=1, 有 AUTOMATION_CREATE) 入驻专职 Agent，
        #    由纯 MEMBER Alice(id=3, 无 AUTOMATION_CREATE 且非空间管理员) 触发运行：
        #    effective_principal_id == Bob(1) 但 initiator_user_id == Alice(3)，必须严格按 initiator(Alice) 校验，绝不借用 Bob 提权！
        space_id = str(uuid4())
        async with env.sessions.begin() as db:
            space = CollabSpace(
                id=space_id,
                tenant_id=1,
                title="受控协作空间",
                owner_id=1,
                automation_manage_policy=SpaceAutomationManagePolicy.ADMINS_ONLY.value,
            )
            db.add(space)
            await db.flush()
            db.add(CollabSpaceMember(tenant_id=1, space_id=space_id, user_id=1, role=SpaceMemberRole.OWNER.value))
            db.add(CollabSpaceMember(tenant_id=1, space_id=space_id, user_id=3, role=SpaceMemberRole.MEMBER.value))
            await db.flush()
            space_run = await create_run(
                db,
                1,  # owner_id = Bob
                space_id=space_id,
                triggered_by_user_id=3,  # initiator = Alice (MEMBER)
                credential_actor_id=1,  # delegated credential actor = Bob (OWNER)
                input_text="帮我在本群创建自动化",
                model_id=1,
            )
            claimed_space_run = await claim_run(db, space_run.id, worker_id="w-space-cd", lease_seconds=60)
            facts_space = await resolve_run_policy_facts(db, claimed_space_run, settings=AppSettings(), skip_agent_access=True)
            model_row = await db.get(ModelCatalog, 1)
            assert model_row is not None
            space_auto_specs = await AutomationToolSource().specs(
                db,
                claimed_space_run,
                context=ToolSourceContext(sessions=env.sessions, model=model_row, policy_facts=facts_space),
            )
            space_lease = claimed_space_run.lease_token or ""
            space_principal = facts_space.principal

        assert space_principal.effective_principal_id == 1
        assert space_principal.initiator_user_id == 3
        assert not any(c.resource == CapabilityResource.AUTOMATION and c.operation == CapabilityOperation.CREATE for c in facts_space.principal_capabilities), (
            "空间委托运行不得借用 credential_actor(Bob) 给无权发起人(Alice) 注入 automation:create"
        )
        dec_space = compose_tool_authorization(create_auto_def, principal=space_principal, facts=facts_space)
        assert dec_space.is_denied

        # 即使直接调用 AutomationToolSource.create_automation，空间桥接也必须以 initiator(Alice=3) 鉴权并被 ADMINS_ONLY 拒绝
        create_space_spec = next(s for s in space_auto_specs if s.name == "create_automation")
        allow_dec = ToolAuthorizationDecision(outcome=ToolAuthOutcome.ALLOW, reason=ToolAuthReason.ALLOWED, source="test")
        space_inv = AuthorizedInvocation(
            invocation_id="inv-space-cd",
            principal=space_principal,
            capability=Capability.of(CapabilityResource.AUTOMATION, CapabilityOperation.CREATE),
            verified_binding=ToolBinding(tool_name="create_automation", decision=allow_dec),
            execution_budget=ExecutionBudget(timeout_seconds=30),
            decision=allow_dec,
        )
        space_tool_ctx = ToolContext(
            sessions=env.sessions,
            run_id=claimed_space_run.id,
            owner_id=1,
            lease_token=space_lease,
            runtime=ToolExecutionRuntime(authorized_invocation=space_inv),
            principal=space_principal,
        )
        assert create_space_spec.factory is not None
        with pytest.raises(ModelRetry, match="群主或管理员"):
            await invoke_tool(
                create_space_spec.factory(space_tool_ctx),
                space_tool_ctx,
                {
                    "name": "越权群自动化",
                    "prompt": "巡检",
                    "trigger_type": "interval",
                    "trigger_config": {"every_minutes": 60},
                },
            )
        async with env.sessions() as db:
            space_autos = list((await db.scalars(select(Automation).where(Automation.space_id == space_id))).all())
            assert space_autos == []


@pytest.mark.anyio
async def test_p1_7_p1_8_p1_15_read_tool_result_spec_subagent_write_and_read_safe_budget(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """[P1-7, P1-8, P1-15] read_tool_result 显式 READ+SAFE 规格；子代理写工具设为 WRITE；READ+SAFE 计入根动作预算。"""
    async with v2_test_env(
        tmp_path,
        db_name="p1-7-8-15.db",
        seed_default_model=True,
        seed_default_agent=True,
        monkeypatch=monkeypatch,
        sandbox_storage=True,
    ) as env:
        settings = AppSettings()
        # 1) [P1-7] finalize_resolved_toolset 注入可写工作区 ToolOutputLimits 时注册 read_tool_result 显式 READ+SAFE ToolSpec
        async with env.sessions.begin() as db:
            ws_sess = AgentSession(
                id=str(uuid4()),
                tenant_id=1,
                owner_id=2,
                thread_id=str(uuid4()),
                title="委派规格会话",
            )
            db.add(ws_sess)
            await db.flush()
            run_ws = await create_run(
                db,
                2,
                session_id=ws_sess.id,
                thread_id=ws_sess.thread_id,
                input_text="工具规格检查",
                agent_system_prompt="",
                agent_max_output_tokens=None,
                agent_builtin_capabilities=[BuiltinCapability.SUBAGENT_DELEGATION.value],
            )
        async with env.sessions() as db:
            run_ws_row = await db.get(AgentRun, run_ws.id)
            assert run_ws_row is not None
        mgr = SandboxSessionManager(settings=settings)
        backend = SandboxWorkspaceBackend(manager=mgr, sessions=env.sessions, run=run_ws_row, settings=settings)
        ws = wrap_run_workspace(backend, readonly=False)
        ws_cap = SandboxWorkspaceCapability(ws, backend=backend)

        resolved = finalize_resolved_toolset(
            tools=[],
            interrupt_on={},
            settings=settings,
            capabilities=(ws_cap,),
        )
        assert isinstance(resolved, ResolvedToolset)
        rtr_spec = resolved.tool_specs.get("read_tool_result")
        assert rtr_spec is not None, "动态注入的 read_tool_result 缺少显式 ToolSpec"
        assert rtr_spec.effect == ToolEffect.READ
        assert rtr_spec.recovery == RecoveryPolicy.SAFE
        assert is_tracked_side_effect_tool("read_tool_result", rtr_spec, is_control=False) is False

        # 2) [P1-8] delegate_to_agent / send_message_to_subagent / cancel_subagent 为 WRITE，await_subagents 为 READ
        async with env.sessions() as db:
            model_row = await db.get(ModelCatalog, 1)
            assert model_row is not None
            del_specs = await DelegationToolSource().specs(db, run_ws_row, context=ToolSourceContext(sessions=env.sessions, model=model_row, settings=settings))
            facts_ws = await resolve_run_policy_facts(db, run_ws_row, settings=settings, skip_agent_access=True)

        by_name = {s.name: s for s in del_specs}
        assert by_name[DELEGATE_TO_AGENT_TOOL].effect == ToolEffect.WRITE
        assert by_name[SEND_MESSAGE_TO_SUBAGENT_TOOL].effect == ToolEffect.WRITE
        assert by_name[CANCEL_SUBAGENT_TOOL].effect == ToolEffect.WRITE
        assert by_name[AWAIT_SUBAGENTS_TOOL].effect == ToolEffect.READ

        # 只读档位下 delegate_to_agent / send_message_to_subagent 必须被拒绝
        ro_facts = replace(facts_ws, scope_access_tier=ToolApprovalMode.READ_ONLY.value)
        for write_name in (DELEGATE_TO_AGENT_TOOL, SEND_MESSAGE_TO_SUBAGENT_TOOL):
            dec = compose_tool_authorization(by_name[write_name].definition, principal=ro_facts.principal, facts=ro_facts)
            assert dec.is_denied, f"READ_ONLY 档位下 {write_name} 未被拒绝"

        # 3) [P1-15] READ+SAFE 且 consumes_tool_budget=True（非 control_plane）计入根动作预算，超限拦发
        async with env.sessions.begin() as db:
            run_b = await create_run(db, 2, input_text="READ+SAFE 预算计量")
            claimed_b = await claim_run(db, run_b.id, worker_id="w-budget", lease_seconds=60)
            await initialize_root_budget(db, claimed_b.id, max_total_actions=1)
            lease_b = claimed_b.lease_token or ""

        safe_hits: list[str] = []

        async def _safe_handler(args: dict[str, Any]) -> str:
            safe_hits.append(str(args.get("target")))
            return f"READ:{args.get('target')}"

        safe_spec = build_tool_spec(
            ToolDefinition(
                name="safe_lookup",
                effect=ToolEffect.READ,
                recovery=RecoveryPolicy.SAFE,
                consumes_tool_budget=True,
                action_domain=ToolActionDomain.EPHEMERAL_SANDBOX,
            ),
            factory=lambda _ctx: Tool(lambda target: target, name="safe_lookup"),
            enabled=lambda _run: True,
        )
        sem = asyncio.Semaphore(2)
        out1 = await run_governed_tool_call(
            sessions=env.sessions,
            run_id=claimed_b.id,
            owner_id=2,
            lease_token=lease_b,
            settings=settings,
            call=ToolCallPart(tool_name="safe_lookup", args={"target": "k1"}, tool_call_id="tc-safe-1"),
            args={"target": "k1"},
            handler=_safe_handler,
            spec=safe_spec,
            active_skill_allowed=None,
            managed_tool_names=frozenset(),
            session_allowed_names=frozenset(),
            approved_call_ids=set(),
            tool_call_semaphore=sem,
            tool_timeout_seconds=30,
            batch_size=1,
            action_batch_size=1,
            control_plane=False,
        )
        assert out1 == "READ:k1"
        async with env.sessions() as db:
            tr1 = await load_root_budget_tracker(db, run_id=claimed_b.id)
            assert tr1 is not None
            assert tr1.settled_actions == 1
            assert tr1.reserved_actions == 0

        # control_plane=True 不消耗根动作预算（在预算已满时仍放行）
        ctrl_out = await run_governed_tool_call(
            sessions=env.sessions,
            run_id=claimed_b.id,
            owner_id=2,
            lease_token=lease_b,
            settings=settings,
            call=ToolCallPart(tool_name="safe_lookup", args={"target": "ctrl"}, tool_call_id="tc-ctrl-1"),
            args={"target": "ctrl"},
            handler=_safe_handler,
            spec=safe_spec,
            active_skill_allowed=None,
            managed_tool_names=frozenset(),
            session_allowed_names=frozenset(),
            approved_call_ids=set(),
            tool_call_semaphore=sem,
            tool_timeout_seconds=30,
            batch_size=1,
            action_batch_size=0,
            control_plane=True,
        )
        assert ctrl_out == "READ:ctrl"

        # 第 2 次非控制面调用必须因 max_total_actions=1 耗尽被拦，handler 绝不执行
        with pytest.raises(ToolFailed, match="root_budget_exceeded"):
            await run_governed_tool_call(
                sessions=env.sessions,
                run_id=claimed_b.id,
                owner_id=2,
                lease_token=lease_b,
                settings=settings,
                call=ToolCallPart(tool_name="safe_lookup", args={"target": "k2"}, tool_call_id="tc-safe-2"),
                args={"target": "k2"},
                handler=_safe_handler,
                spec=safe_spec,
                active_skill_allowed=None,
                managed_tool_names=frozenset(),
                session_allowed_names=frozenset(),
                approved_call_ids=set(),
                tool_call_semaphore=sem,
                tool_timeout_seconds=30,
                batch_size=1,
                action_batch_size=1,
                control_plane=False,
            )
        assert safe_hits == ["k1", "ctrl"]
