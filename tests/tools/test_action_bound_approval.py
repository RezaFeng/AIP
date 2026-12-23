# -*- coding: utf-8 -*-
"""Stage 2B 验收测试：动作绑定人工审批、显式边界会话批授权、恢复前重授权与并发单次消费。"""

from __future__ import annotations

import asyncio
from dataclasses import replace
from datetime import timedelta
from pathlib import Path
from typing import Any

import pytest
from pydantic_ai.messages import ToolCallPart
from sqlalchemy import select

from app.core.enums.common import UserRole
from app.core.enums.mcp import McpTransport
from app.core.enums.run import InterruptDecision, InterruptKind, InterruptState, RunState
from app.core.enums.tool import (
    RecoveryPolicy,
    SessionApprovalMode,
    ToolActionDomain,
    ToolApprovalMode,
    ToolAuthOutcome,
    ToolAuthReason,
    ToolEffect,
)
from app.core.security import build_execution_principal_from_run
from app.core.settings import AppSettings, RunRuntimeSettings
from app.models.base import shanghai_now
from app.models.mcp import McpConnection, McpConnectionTool, RunMcpTool
from app.models.project import Project
from app.models.run import AgentRun, RunInterrupt
from app.models.session import AgentSession
from app.services.runtime.execution import execute_text_run
from app.services.mcp.tool_source import mcp_session_grant_token
from app.services.runtime.interrupts import persist_interrupt, resolve_interrupt
from app.services.runtime.attempts import claim_run
from app.services.runtime.lifecycle import (
    RunConflictError,
    attempt_from_run,
    create_run,
    request_cancel,
)
from app.services.auth.approvals import (
    ApprovedActionEvidence,
    allowed_session_tools,
    build_action_binding_payload,
    canonicalize_tool_arguments,
    verify_action_approval_evidence,
)
from app.services.auth.authorization import ToolAuthorizationDecision, ToolDefinition, restore_tool_bindings, snapshot_tool_bindings
from app.services.tools.invocation import run_governed_tool_call
from app.services.tools.bindings import build_tool_spec, resolve_run_toolset
from tests.support.models import ScriptedChatModel, ai_text, ai_tool_calls, make_test_tool, resolved_toolset
from tests.support.v2 import TestUserSpec, v2_test_env


def test_canonicalize_args_and_action_binding_tamper_detection() -> None:
    norm_a, digest_a, bytes_a = canonicalize_tool_arguments({"b": 2, "a": 1})
    norm_b, digest_b, bytes_b = canonicalize_tool_arguments({"a": 1, "b": 2})
    assert norm_a == norm_b == {"a": 1, "b": 2}
    assert digest_a == digest_b
    assert bytes_a == bytes_b

    # Large payload produces controlled ref + digest without embedding raw huge content
    huge_args = {"payload": "x" * 20_000}
    _, huge_digest, huge_bytes = canonicalize_tool_arguments(huge_args)
    assert huge_bytes > 16_384

    run = AgentRun(id="run-bind-1", tenant_id=1, owner_id=7, thread_id="th-1", state=RunState.RUNNING.value)
    principal = build_execution_principal_from_run(run)
    spec = build_tool_spec(
        ToolDefinition(
            name="mcp_5_create_order",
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
        published_version=3,
        binding_version="mcp:5:v3:abc123",
        credential_ref="mcp_conn:5:actor:7",
        decision=ToolAuthorizationDecision(
            outcome=ToolAuthOutcome.REQUIRE_APPROVAL,
            reason=ToolAuthReason.APPROVAL_REQUIRED,
            policy_version="mcp:5:v3",
        ),
    )

    frozen = snapshot_tool_bindings({spec.name: spec.binding})
    relaxed = replace(spec.binding, decision=ToolAuthorizationDecision(ToolAuthOutcome.ALLOW, ToolAuthReason.ALLOWED))
    rebound = restore_tool_bindings(frozen, {spec.name: relaxed, "new_tool": replace(relaxed, tool_name="new_tool")})
    assert rebound[spec.name].decision.requires_approval
    assert rebound["new_tool"].decision.is_denied
    changed = replace(relaxed, schema_hash="new-schema")
    assert restore_tool_bindings(frozen, {spec.name: changed})[spec.name].decision.is_denied

    binding_payload = build_action_binding_payload(spec, principal=principal, args=huge_args)
    assert binding_payload["tool_name"] == "mcp_5_create_order"
    assert binding_payload["binding_version"] == "mcp:5:v3:abc123"
    assert binding_payload["resource_type"] == "mcp_connection"
    assert binding_payload["resource_id"] == "5"
    assert binding_payload["tenant_id"] == 1
    assert binding_payload["principal_fingerprint"] == principal.fingerprint()
    assert binding_payload["credential_ref"] == "mcp_conn:5:actor:7"
    assert binding_payload["args_digest"] == huge_digest
    assert binding_payload["args_ref"] == f"sha256:{huge_digest}"

    evidence = ApprovedActionEvidence.from_binding_dict("int-1", "call-1", binding_payload)
    assert evidence is not None
    # Exact match succeeds
    changed_schema = replace(spec.binding, binding_version="mcp:5:v3:changed")
    assert not verify_action_approval_evidence(evidence, binding=changed_schema, principal=principal, args_digest=huge_digest)
    assert verify_action_approval_evidence(evidence, spec=spec, principal=principal, args_digest=huge_digest) is True
    # Tampered args fails
    assert verify_action_approval_evidence(evidence, spec=spec, principal=principal, args_digest=digest_a) is False
    # Binding version drift fails
    drifted_spec = build_tool_spec(
        spec.definition,
        factory=None,
        enabled=lambda _r: True,
        run=run,
        resource_type="mcp_connection",
        resource_id="5",
        published_version=4,
        binding_version="mcp:5:v4:xyz789",
        credential_ref="mcp_conn:5:actor:7",
        decision=spec.decision,
    )
    assert verify_action_approval_evidence(evidence, spec=drifted_spec, principal=principal, args_digest=huge_digest) is False
    # Credential rotation fails
    cred_drifted_spec = build_tool_spec(
        spec.definition,
        factory=None,
        enabled=lambda _r: True,
        run=run,
        resource_type="mcp_connection",
        resource_id="5",
        published_version=3,
        binding_version="mcp:5:v3:abc123",
        credential_ref="mcp_conn:5:actor:99",
        decision=spec.decision,
    )
    assert verify_action_approval_evidence(evidence, spec=cred_drifted_spec, principal=principal, args_digest=huge_digest) is False
    # Principal drift fails
    other_principal = build_execution_principal_from_run(AgentRun(id="run-bind-1", tenant_id=1, owner_id=8, thread_id="th-1", state=RunState.RUNNING.value))
    assert verify_action_approval_evidence(evidence, spec=spec, principal=other_principal, args_digest=huge_digest) is False


@pytest.mark.anyio
async def test_session_grant_requires_explicit_binding_and_rejects_legacy_or_alias(tmp_path: Path) -> None:
    """会话批授权必须携带工具版本/主体/资源/边界，拒绝旧缺字段证据及按展示名/别名单独放行。"""
    async with v2_test_env(
        tmp_path,
        db_name="stage2b-session-grants.db",
        users=(TestUserSpec(id=1, username="u2b", role=UserRole.USER),),
        seed_default_model=True,
        seed_default_agent=True,
    ) as env:
        async with env.sessions.begin() as db:
            sess = AgentSession(
                id="sess-2b",
                tenant_id=1,
                owner_id=1,
                title="审批边界会话",
                thread_id="th-2b",
                approval_policy_version=1,
                approval_policy={
                    "mode": SessionApprovalMode.ALLOW_TOOLS,
                    # Legacy grant missing principal_fingerprint, binding_version, boundary
                    "tools": [
                        {
                            "connection_id": 10,
                            "remote_name": "create_order",
                            "connection_tool_id": 100,
                            "connection_version": 1,
                            "name": "ERP · create_order",
                        }
                    ],
                },
                is_deleted=0,
                status=1,
            )
            db.add(sess)
            conn = McpConnection(
                id=10,
                tenant_id=1,
                owner_id=1,
                name="ERP",
                version=1,
                config={"transport": McpTransport.STREAMABLE_HTTP.value, "url": "https://mcp.example.com/mcp"},
                enabled=True,
                share_credentials=True,
                approval_mode=ToolApprovalMode.CONTROLLED_WRITE.value,
                is_deleted=0,
                status=1,
            )
            db.add(conn)
            db.add(
                McpConnectionTool(
                    id=100,
                    connection_id=10,
                    remote_name="create_order",
                    description="创建订单",
                    input_schema={"type": "object", "properties": {}},
                    input_schema_hash="hash-v1",
                    effect=ToolEffect.WRITE.value,
                    enabled=True,
                    is_deleted=0,
                    status=1,
                )
            )
            run = AgentRun(
                id="run-2b-grant",
                tenant_id=1,
                owner_id=1,
                agent_id=1,
                session_id="sess-2b",
                thread_id="th-2b",
                state=RunState.RUNNING.value,
                is_deleted=0,
                status=1,
            )
            db.add(run)
            rmt = RunMcpTool(
                run_id="run-2b-grant",
                connection_id=10,
                connection_tool_id=100,
                remote_name="create_order",
                display_name="ERP · create_order",
                description="创建订单",
                input_schema_hash="hash-v1",
                effect=ToolEffect.WRITE.value,
                requires_approval=True,
                approval_policy={"access_tier": "controlled_write", "outcome": "require_approval", "requires_approval": True},
                is_deleted=0,
                status=1,
            )
            db.add(rmt)

        async with env.sessions() as db:
            run = await db.get(AgentRun, "run-2b-grant")
            assert run is not None
            # Legacy grant lacking explicit binding fields MUST NOT match
            allowed = await allowed_session_tools(db, run, run_settings=RunRuntimeSettings())
            assert allowed == {}

            conn = await db.get(McpConnection, 10)
            rmt = await db.scalar(select(RunMcpTool).where(RunMcpTool.run_id == "run-2b-grant"))
            assert conn is not None and rmt is not None
            token = mcp_session_grant_token(run, rmt, conn, RunRuntimeSettings())
            assert token is not None
            assert token["grant_schema_version"] == 2
            assert token["tool_name"] == "mcp_10_create_order"
            assert token["principal_fingerprint"] == build_execution_principal_from_run(run).fingerprint()
            assert token["binding_version"] == "mcp:10:v1:hash-v1"
            assert token["resource_type"] == "mcp_connection"
            assert token["resource_id"] == "10"
            assert token["boundary"]["scope_kind"] == "personal"

        # Save explicit v2 grant -> now matches; bump connection version -> immediately invalidated
        async with env.sessions.begin() as db:
            sess = await db.get(AgentSession, "sess-2b")
            assert sess is not None
            sess.approval_policy = {"mode": SessionApprovalMode.ALLOW_TOOLS, "tools": [token]}
        async with env.sessions() as db:
            run = await db.get(AgentRun, "run-2b-grant")
            assert run is not None
            allowed_v2 = await allowed_session_tools(db, run, run_settings=RunRuntimeSettings())
            assert "mcp_10_create_order" in allowed_v2
            assert "ERP · create_order" not in allowed_v2  # Never match display_name

        async with env.sessions.begin() as db:
            conn = await db.get(McpConnection, 10)
            assert conn is not None
            conn.version = 2
        async with env.sessions() as db:
            run = await db.get(AgentRun, "run-2b-grant")
            assert run is not None
            assert await allowed_session_tools(db, run, run_settings=RunRuntimeSettings()) == {}


@pytest.mark.anyio
async def test_interrupt_idempotent_replay_contradiction_expiry_and_concurrent_cancel(tmp_path: Path) -> None:
    """验证重复提交同一决议幂等返回、矛盾决议先胜、过期拒绝、以及审批与取消并发单次消费。"""
    async with v2_test_env(
        tmp_path,
        db_name="stage2b-interrupt-race.db",
        users=(TestUserSpec(id=1, username="u2b_race", role=UserRole.USER),),
        seed_default_model=True,
        seed_default_agent=True,
    ) as env:
        # 1) Contradictory vs idempotent replay
        async with env.sessions.begin() as db:
            run = await create_run(db, 1, input_text="审批幂等与冲突测试")
            claimed = await claim_run(db, run.id, lease_seconds=60)
            principal = build_execution_principal_from_run(claimed)
            spec = build_tool_spec(
                ToolDefinition(
                    name="demo_write",
                    effect=ToolEffect.WRITE,
                    recovery=RecoveryPolicy.MANUAL,
                    default_requires_approval=True,
                ),
                factory=None,
                enabled=lambda _r: True,
                run=claimed,
                decision=ToolAuthorizationDecision(outcome=ToolAuthOutcome.REQUIRE_APPROVAL, reason=ToolAuthReason.APPROVAL_REQUIRED),
            )
            binding = build_action_binding_payload(spec, principal=principal, args={"x": 1})
            intr = await persist_interrupt(
                db,
                claimed.id,
                attempt_from_run(claimed),
                "cp-1",
                InterruptKind.TOOL_APPROVAL,
                {"actions": [{"name": "demo_write", "call_id": "c-1", "binding": binding}]},
                ttl_seconds=300,
            )

        # First approve wins
        async with env.sessions.begin() as db:
            r1 = await resolve_interrupt(db, run.id, 1, InterruptDecision.APPROVE.value, expected_interrupt_id=intr.id)
            assert r1.state == InterruptState.RESOLVED

        # Identical replay returns existing result idempotently
        async with env.sessions.begin() as db:
            r2 = await resolve_interrupt(db, run.id, 1, InterruptDecision.APPROVE.value, expected_interrupt_id=intr.id)
            assert r2.id == r1.id and r2.state == InterruptState.RESOLVED

        # Contradictory decision (reject after approve) raises RunConflictError
        with pytest.raises(RunConflictError):
            async with env.sessions.begin() as db:
                await resolve_interrupt(db, run.id, 1, InterruptDecision.REJECT.value, expected_interrupt_id=intr.id)

        # 2) Expired interrupt rejected
        async with env.sessions.begin() as db:
            run_exp = await create_run(db, 1, input_text="过期审批测试")
            claimed_exp = await claim_run(db, run_exp.id, lease_seconds=60)
            intr_exp = await persist_interrupt(
                db,
                claimed_exp.id,
                attempt_from_run(claimed_exp),
                "cp-exp",
                InterruptKind.TOOL_APPROVAL,
                {"actions": [{"name": "demo_write", "call_id": "c-exp", "binding": binding}]},
                ttl_seconds=60,
            )
            intr_exp.expires_at = shanghai_now(naive=True) - timedelta(seconds=5)

        with pytest.raises(RunConflictError, match="过期"):
            async with env.sessions.begin() as db:
                await resolve_interrupt(db, run_exp.id, 1, InterruptDecision.APPROVE.value, expected_interrupt_id=intr_exp.id)

        # 3) Concurrent approve vs cancel -> exactly one consumes the pending interrupt
        async with env.sessions.begin() as db:
            run_race = await create_run(db, 1, input_text="并发审批取消测试")
            claimed_race = await claim_run(db, run_race.id, lease_seconds=60)
            intr_race = await persist_interrupt(
                db,
                claimed_race.id,
                attempt_from_run(claimed_race),
                "cp-race",
                InterruptKind.TOOL_APPROVAL,
                {"actions": [{"name": "demo_write", "call_id": "c-race", "binding": binding}]},
                ttl_seconds=300,
            )

        async def _do_approve() -> str:
            try:
                async with env.sessions.begin() as db:
                    await resolve_interrupt(db, run_race.id, 1, InterruptDecision.APPROVE.value, expected_interrupt_id=intr_race.id)
                return "approved"
            except RunConflictError:
                return "approve_conflict"

        async def _do_cancel() -> str:
            try:
                async with env.sessions.begin() as db:
                    await request_cancel(db, run_race.id, 1)
                return "cancelled"
            except RunConflictError:
                return "cancel_conflict"

        res_approve, res_cancel = await asyncio.gather(_do_approve(), _do_cancel())
        # If approve won first, cancel transitions interrupted -> cancelled OR if cancel won first, approve conflicts;
        # Critically: the interrupt state and run state are strictly consistent (never both RESOLVED and CANCELLED simultaneously on same interrupt)
        async with env.sessions() as db:
            final_intr = await db.get(RunInterrupt, intr_race.id)
            final_run = await db.get(AgentRun, run_race.id)
            assert final_intr is not None and final_run is not None
            if res_approve == "approved":
                assert final_intr.state == InterruptState.RESOLVED
            else:
                assert res_cancel == "cancelled"
                assert final_intr.state == InterruptState.CANCELLED
                assert final_run.state == RunState.CANCELLED


@pytest.mark.anyio
async def test_resume_reauthorizes_and_partial_batch_executes_exact_normalized_args(tmp_path: Path) -> None:
    """验证批次部分批准、规范化参数校验与执行一致、以及等待期间撤权时恢复前重授权拦截。"""
    async with v2_test_env(
        tmp_path,
        db_name="stage2b-partial-and-reauth.db",
        users=(TestUserSpec(id=1, username="u2b_resume", role=UserRole.USER),),
        seed_default_model=True,
        seed_default_agent=True,
    ) as env:
        executed_args: list[dict[str, Any]] = []

        async def _write_op(target: str, count: int = 1) -> str:
            executed_args.append({"target": target, "count": count})
            return f"WROTE:{target}:{count}"

        write_tool = make_test_tool(
            "apply_change",
            _write_op,
            requires_approval=True,
            effect=ToolEffect.WRITE,
            recovery=RecoveryPolicy.MANUAL,
        )

        async def _resolve_tools(_db, _run: AgentRun):
            return resolved_toolset([write_tool], interrupt_on={"apply_change": True})

        async with env.sessions.begin() as db:
            run = await create_run(db, 1, input_text="批量执行两项写操作")

        pause_model = ScriptedChatModel(
            responses=[
                ai_tool_calls(
                    [
                        {"name": "apply_change", "args": {"count": 2, "target": "alpha"}, "id": "call-a"},
                        {"name": "apply_change", "args": {"target": "beta", "count": 5}, "id": "call-b"},
                    ]
                )
            ]
        )
        paused = await execute_text_run(env.sessions, run.id, pause_model, resolve_tools=_resolve_tools)
        assert paused.state == RunState.INTERRUPTED, paused.failure_code

        # Check saved interrupt carries action bindings with args_digest
        async with env.sessions() as db:
            intr = await db.scalar(select(RunInterrupt).where(RunInterrupt.run_id == run.id))
            assert intr is not None
            actions = (intr.payload or {}).get("actions") or []
            assert len(actions) == 2
            assert all(isinstance(a.get("binding"), dict) and a["binding"].get("args_digest") for a in actions)

        # Worker 重新装配后，放宽本轮写入权限仍需审批，新增工具也不能直接启用。
        async def relaxed_resolver(_db, _run: AgentRun):
            relaxed_tool = make_test_tool("apply_change", _write_op, effect=ToolEffect.WRITE, recovery=RecoveryPolicy.MANUAL)
            return resolved_toolset([relaxed_tool, make_test_tool("new_write", _write_op)])

        async with env.sessions() as db:
            restored = await resolve_run_toolset(db, env.sessions, paused, "", relaxed_resolver, resume=True, settings=AppSettings())
            assert not isinstance(restored, str)
            assert restored.tool_specs["apply_change"].decision.requires_approval
            assert restored.tool_specs["new_write"].decision.is_denied

        # Partial approval: approve call-a, reject call-b
        async with env.sessions.begin() as db:
            await resolve_interrupt(
                db,
                run.id,
                1,
                InterruptDecision.RESOLVE.value,
                decisions=[
                    {"call_id": "call-a", "decision": "approve"},
                    {"call_id": "call-b", "decision": "reject"},
                ],
            )

        resume_model = ScriptedChatModel(responses=[ai_text("已完成 alpha，跳过 beta。")])
        resumed = await execute_text_run(env.sessions, run.id, resume_model, resolve_tools=_resolve_tools, resume=True)
        assert resumed.state == RunState.COMPLETED, resumed.failure_code
        assert executed_args == [{"target": "alpha", "count": 2}]

        # Now test revocation while waiting for approval: archive project -> resume MUST fail closed!
        async with env.sessions.begin() as db:
            proj = Project(id="proj-2b-rev", tenant_id=1, owner_id=1, name="待归档项目", archived=False, is_deleted=0, status=1)
            db.add(proj)
            run_rev = await create_run(db, 1, input_text="项目内写操作", project_id="proj-2b-rev")

        paused_rev = await execute_text_run(
            env.sessions,
            run_rev.id,
            ScriptedChatModel(responses=[ai_tool_calls([{"name": "apply_change", "args": {"target": "gamma"}, "id": "call-g"}])]),
            resolve_tools=_resolve_tools,
        )
        assert paused_rev.state == RunState.INTERRUPTED

        async with env.sessions.begin() as db:
            await resolve_interrupt(db, run_rev.id, 1, InterruptDecision.APPROVE.value)
            p_row = await db.get(Project, "proj-2b-rev")
            assert p_row is not None
            p_row.archived = True

        executed_args.clear()
        resumed_rev = await execute_text_run(
            env.sessions,
            run_rev.id,
            ScriptedChatModel(responses=[ai_text("不应到达")]),
            resolve_tools=_resolve_tools,
            resume=True,
        )
        assert resumed_rev.state == RunState.FAILED
        assert executed_args == []

        # Direct call_runner check: tampered args against approved evidence fails closed
        async with env.sessions.begin() as db:
            r_live = await create_run(db, 1, input_text="参数防篡改")
            claimed_live = await claim_run(db, r_live.id, lease_seconds=60)
            live_p = build_execution_principal_from_run(claimed_live)
        live_spec = resolved_toolset([write_tool], interrupt_on={"apply_change": True}).tool_specs["apply_change"]
        good_binding = build_action_binding_payload(live_spec, principal=live_p, args={"target": "ok", "count": 1})
        ev = ApprovedActionEvidence.from_binding_dict("int-x", "call-tamper", good_binding)
        assert ev is not None
        tamper_called = False

        async def _tamper_handler(_args: dict[str, Any]) -> str:
            nonlocal tamper_called
            tamper_called = True
            return "bad"

        with pytest.raises(PermissionError, match="审批绑定"):
            await run_governed_tool_call(
                sessions=env.sessions,
                run_id=r_live.id,
                owner_id=1,
                lease_token=claimed_live.lease_token or "",
                settings=AppSettings(),
                call=ToolCallPart(tool_name="apply_change", args={"target": "TAMPERED", "count": 1}, tool_call_id="call-tamper"),
                args={"target": "TAMPERED", "count": 1},
                handler=_tamper_handler,
                spec=live_spec,
                active_skill_allowed=None,
                managed_tool_names=frozenset(),
                session_allowed_names=frozenset(),
                approved_call_ids={"call-tamper"},
                approved_evidence={"call-tamper": ev},
                tool_call_semaphore=asyncio.Semaphore(4),
                tool_timeout_seconds=30,
                batch_size=1,
                action_batch_size=1,
                control_plane=False,
            )
        assert tamper_called is False
