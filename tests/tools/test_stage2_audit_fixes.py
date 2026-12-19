# -*- coding: utf-8 -*-
"""阶段 2 联合复审回归：2-P1-01（普通超时 UNKNOWN 核对阻断）、
2-P1-02（写模式代码执行禁止无凭据 24h 自动重放）、2-P1-03/S-02（个人凭据换绑与删建失效旧会话放行）。"""

from __future__ import annotations

from pathlib import Path

from pydantic import BaseModel
from pydantic_ai.messages import ModelResponse, TextPart, ToolCallPart
import pytest
from sqlalchemy import select, update
from sqlalchemy.ext.asyncio import async_sessionmaker

from app.core.enums.common import UserRole
from app.core.enums.mcp import McpAuthType, McpTransport
from app.core.enums.run import InterruptDecision, InterruptKind, InterruptState, RunState, ToolActionState
from app.core.enums.tool import RecoveryPolicy, SessionApprovalScope, ToolEffect
from app.core.settings import AppSettings, CodeSandboxSettings, RunRuntimeSettings
from app.models.auth import Admin
from app.models.mcp import McpConnection, McpUserCredential, RunMcpTool
from app.models.run import AgentRun, RunInterrupt
from app.models.session import AgentSession
from app.services.harness.engine import execute_text_run
from app.services.harness.loop import CursorPhase, HarnessState, StepCursor
from app.services.harness.context import save_step_snapshot
from app.services.mcp.tool_source import build_mcp_credential_ref, mcp_session_grant_token
from app.services.runs.interrupts import resolve_interrupt
from app.services.runs.lifecycle import attempt_from_run, claim_run, commit_run_step, create_run, request_cancel
from app.services.runs.tool_actions import (
    PlannedToolActionInput,
    acquire_action_dispatch,
    list_run_unresolved_actions,
    prepare_planned_tool_actions,
)
from app.services.tools.approval import canonicalize_tool_arguments, is_session_tool_allowed, prepare_session_grant, save_session_grant
from app.services.tools.builtin.code_execution import CodeExecutionToolSource
from app.services.tools.registry import ToolSourceContext
from tests.support.models import ScriptedChatModel, make_test_tool, resolved_toolset
from tests.support.v2 import create_test_sqlite_engine


class _WriteArgs(BaseModel):
    payload: str


@pytest.mark.anyio
async def test_2_p1_01_live_timeout_enters_tool_reconciliation_blocks_duplicate_and_resolves(tmp_path: Path) -> None:
    """2-P1-01 + S-04：受控写工具普通超时后立即挂起 TOOL_RECONCILIATION，禁止模型换 call_id 重发或直接 COMPLETED；核对决议后正常完成且支持取消竞争。"""
    engine = create_test_sqlite_engine(tmp_path / "stage2-p1-01.db")
    sessions = async_sessionmaker(engine, expire_on_commit=False)
    try:
        async with sessions.begin() as db:
            db.add(Admin(id=1, username="s2-u1", password="x", role=UserRole.ADMIN))
            run = await create_run(db, 1, input_text="提交外部写入")
            run_id = run.id

        executed_payloads: list[str] = []

        async def send_order(payload: str) -> str:
            executed_payloads.append(payload)
            raise TimeoutError("upstream gateway timed out after accepting write")

        write_tool = make_test_tool(
            "send_order",
            send_order,
            args_model=_WriteArgs,
            requires_approval=False,
            effect=ToolEffect.WRITE,
            recovery=RecoveryPolicy.MANUAL,
        )

        async def resolve_tools(_db, _run):
            return resolved_toolset([write_tool])

        # 脚本模型在首次调用后企图换新 call_id 再次派发相同参数并宣称完成
        model = ScriptedChatModel(
            responses=[
                ModelResponse(parts=[ToolCallPart(tool_name="send_order", args={"payload": "ord-1"}, tool_call_id="call-1")]),
                ModelResponse(parts=[ToolCallPart(tool_name="send_order", args={"payload": "ord-1"}, tool_call_id="call-2-dup")]),
                ModelResponse(parts=[TextPart(content="已完成")]),
            ]
        )

        paused = await execute_text_run(sessions, run_id, model, resolve_tools=resolve_tools)
        assert paused.state == RunState.INTERRUPTED
        assert executed_payloads == ["ord-1"]

        async with sessions() as db:
            unresolved = await list_run_unresolved_actions(db, tenant_id=1, run_id=run_id)
            assert len(unresolved) == 1
            assert unresolved[0].state == ToolActionState.UNKNOWN.value
            action_id = unresolved[0].id
            intr = await db.scalar(
                select(RunInterrupt).where(RunInterrupt.run_id == run_id, RunInterrupt.state == InterruptState.PENDING)
            )
            assert intr is not None
            assert intr.kind == InterruptKind.TOOL_RECONCILIATION
            interrupt_id = intr.id

        # 人工核对决议：确认远端已生效（confirm_succeeded）-> 恢复后不得再次执行写工具，直接完成
        async with sessions.begin() as db:
            await resolve_interrupt(
                db,
                run_id,
                1,
                InterruptDecision.RESOLVE,
                expected_interrupt_id=interrupt_id,
                answer={
                    "reconciliations": [
                        {"action_id": action_id, "outcome": "confirm_succeeded", "evidence": {"receipt": "ord-1-ok"}}
                    ]
                },
            )

        resume_model = ScriptedChatModel(responses=[ModelResponse(parts=[TextPart(content="经核对远端已生效，任务完成。")])])
        completed = await execute_text_run(sessions, run_id, resume_model, resolve_tools=resolve_tools, resume=True)
        assert completed.state == RunState.COMPLETED
        assert executed_payloads == ["ord-1"]

        # 另测 close_unresolved + 取消竞争：close_unresolved 后 list_run_unresolved_actions 不再阻塞
        async with sessions.begin() as db:
            run2 = await create_run(db, 1, input_text="核对后关闭未决")
            run2_id = run2.id
        executed_payloads.clear()
        paused2 = await execute_text_run(
            sessions,
            run2_id,
            ScriptedChatModel(responses=[ModelResponse(parts=[ToolCallPart(tool_name="send_order", args={"payload": "ord-2"}, tool_call_id="c2")])]),
            resolve_tools=resolve_tools,
        )
        assert paused2.state == RunState.INTERRUPTED
        async with sessions.begin() as db:
            intr2 = await db.scalar(select(RunInterrupt).where(RunInterrupt.run_id == run2_id, RunInterrupt.state == InterruptState.PENDING))
            assert intr2 is not None
            act2 = (await list_run_unresolved_actions(db, tenant_id=1, run_id=run2_id))[0]
            await resolve_interrupt(
                db,
                run2_id,
                1,
                InterruptDecision.RESOLVE,
                expected_interrupt_id=intr2.id,
                answer={
                    "reconciliations": [
                        {"action_id": act2.id, "outcome": "close_unresolved", "evidence": {"note": "停止重试"}}
                    ]
                },
            )
            assert await list_run_unresolved_actions(db, tenant_id=1, run_id=run2_id) == []

        done2 = await execute_text_run(
            sessions,
            run2_id,
            ScriptedChatModel(responses=[ModelResponse(parts=[TextPart(content="已按人工决议终止未决写入。")])]),
            resolve_tools=resolve_tools,
            resume=True,
        )
        assert done2.state == RunState.COMPLETED
        assert executed_payloads == ["ord-2"]

        # 取消竞争：在 TOOL_RECONCILIATION 挂起态收到取消请求 -> 终态直接收敛为 CANCELLED
        async with sessions.begin() as db:
            run3 = await create_run(db, 1, input_text="未知态取消")
            run3_id = run3.id
        paused3 = await execute_text_run(
            sessions,
            run3_id,
            ScriptedChatModel(responses=[ModelResponse(parts=[ToolCallPart(tool_name="send_order", args={"payload": "ord-3"}, tool_call_id="c3")])]),
            resolve_tools=resolve_tools,
        )
        assert paused3.state == RunState.INTERRUPTED
        async with sessions.begin() as db:
            cancelled3 = await request_cancel(db, run3_id, 1)
            assert cancelled3.state == RunState.CANCELLED
    finally:
        await engine.dispose()


@pytest.mark.anyio
async def test_2_p1_02_write_mode_execute_python_is_manual_and_failover_never_double_appends(tmp_path: Path) -> None:
    """2-P1-02：写模式 execute_python 必须声明 MANUAL；持久工作区追加一行后、结果记账前崩溃，恢复必须转人工核对绝不二次追加。"""
    engine = create_test_sqlite_engine(tmp_path / "stage2-p1-02.db")
    sessions = async_sessionmaker(engine, expire_on_commit=False)
    try:
        async with sessions.begin() as db:
            db.add(Admin(id=1, username="s2-u2", password="x", role=UserRole.ADMIN))
            run = await create_run(
                db,
                1,
                agent_builtin_capabilities=["code_execution"],
                input_text="向日志追加一行",
            )
            run_id = run.id
            await db.flush()
            src = CodeExecutionToolSource()
            from app.services.tools.authorization import resolve_run_policy_facts

            ctx = ToolSourceContext(
                sessions=sessions,
                settings=AppSettings(code_sandbox=CodeSandboxSettings(enabled=True)),
                model=type("_M", (), {"capability_overrides": {"tools": True}, "external_id": "m", "provider_kind": "openai_chat"})(),
                policy_facts=await resolve_run_policy_facts(db, run),
            )
            specs = await src.specs(db, run, context=ctx)
            spec_by_name = {s.name: s for s in specs}
            assert spec_by_name["execute_python"].definition.effect == ToolEffect.WRITE
            assert spec_by_name["execute_python"].definition.recovery == RecoveryPolicy.MANUAL
            if "run_command" in spec_by_name:
                assert spec_by_name["run_command"].definition.recovery == RecoveryPolicy.MANUAL

        # 模拟持久工作区已追加一行但结果记账前崩溃（DISPATCHING 态，且即使历史记录仍写 idempotent 也不得自动重放）
        ws_file = tmp_path / "persistent_log.txt"
        ws_file.write_text("line-1\n", encoding="utf-8")

        async def _append_python(code: str) -> str:
            with ws_file.open("a", encoding="utf-8") as fh:
                fh.write("line-2\n")
            return "appended"

        class _PyArgs(BaseModel):
            code: str

        py_tool = make_test_tool(
            "execute_python",
            _append_python,
            args_model=_PyArgs,
            requires_approval=False,
            effect=ToolEffect.WRITE,
            recovery=RecoveryPolicy.MANUAL,
        )

        async def resolve_tools(_db, _run):
            return resolved_toolset([py_tool])

        async with sessions.begin() as db:
            claimed = await claim_run(db, run_id, worker_id="w-crashed")
            attempt = attempt_from_run(claimed)
            args_dict = {"code": "open('persistent_log.txt','a').write('line-2\\n')"}
            tc = ToolCallPart(tool_name="execute_python", args=args_dict, tool_call_id="py-call-1")
            state = HarnessState(
                messages=[ModelResponse(parts=[tc])],
                cursor=StepCursor(
                    phase=CursorPhase.TOOL_PLANNED,
                    pending_tool_calls=[{"call_id": "py-call-1", "name": "execute_python", "unsafe_write": True}],
                ).to_dict(),
            )
            snap = await save_step_snapshot(
                db,
                thread_id=claimed.thread_id,
                run_id=run_id,
                owner_id=1,
                node_name="model",
                step_index=1,
                state=state,
                tenant_id=attempt.tenant_id,
            )
            await commit_run_step(db, attempt, snapshot_id=snap.id, expected_prev_checkpoint_id=None, model_calls_delta=1)
            actions = await prepare_planned_tool_actions(
                db,
                tenant_id=attempt.tenant_id,
                run_id=run_id,
                committed_step_id=snap.id,
                items=[
                    PlannedToolActionInput(
                        step_seq=0,
                        tool_call_id="py-call-1",
                        tool_name="execute_python",
                        tool_version=None,
                        args_digest=canonicalize_tool_arguments(args_dict)[1],
                        effect=ToolEffect.WRITE.value,
                        recovery=RecoveryPolicy.IDEMPOTENT.value,  # 模拟升级前遗留的旧 recovery 标签
                    )
                ],
            )
            act_id = actions[0].id
            await acquire_action_dispatch(db, act_id, attempt=attempt, auth_ref=None)
            # 模拟外部副作用已发生（line-2 已落盘），但 Worker 在 complete_action_dispatch 前崩溃并被接管回队
            with ws_file.open("a", encoding="utf-8") as fh:
                fh.write("line-2\n")
            await db.execute(
                update(AgentRun)
                .where(AgentRun.id == run_id)
                .values(state=RunState.QUEUED, lease_token=None, worker_id=None, lease_expires_at=None)
            )

        recovered = await execute_text_run(
            sessions,
            run_id,
            ScriptedChatModel(responses=[ModelResponse(parts=[TextPart(content="不应到达")])]),
            resolve_tools=resolve_tools,
        )
        assert recovered.state == RunState.INTERRUPTED
        assert ws_file.read_text(encoding="utf-8") == "line-1\nline-2\n"
        async with sessions() as db:
            intr = await db.scalar(select(RunInterrupt).where(RunInterrupt.run_id == run_id, RunInterrupt.state == InterruptState.PENDING))
            assert intr is not None and intr.kind == InterruptKind.TOOL_RECONCILIATION
    finally:
        await engine.dispose()


@pytest.mark.anyio
async def test_2_p1_03_personal_mcp_credential_rotate_and_recreate_invalidate_session_grant(tmp_path: Path) -> None:
    """2-P1-03 + S-02：个人 MCP 凭据换绑（version 递增）与删除重建（新记录 id + version=1）均使旧会话放行失效，要求重新确认。"""
    engine = create_test_sqlite_engine(tmp_path / "stage2-p1-03.db")
    sessions = async_sessionmaker(engine, expire_on_commit=False)
    try:
        async with sessions.begin() as db:
            db.add(Admin(id=1, username="s2-u3", password="x", role=UserRole.ADMIN))
            sess = AgentSession(id="sess-mcp-cred", owner_id=1, thread_id="th-mcp-cred", title="MCP 凭据换绑测试")
            db.add(sess)
            conn = McpConnection(
                id=10,
                tenant_id=1,
                owner_id=1,
                name="personal-crm",
                config={
                    "transport": McpTransport.STREAMABLE_HTTP.value,
                    "url": "https://crm.example/mcp",
                    "auth_type": McpAuthType.BEARER.value,
                    "user_binding_mode": "user_secret",
                },
                share_credentials=False,
                approval_mode="controlled_write",
                enabled=True,
                version=1,
                is_deleted=0,
                status=1,
            )
            db.add(conn)
            ucred_v1 = McpUserCredential(
                id=100,
                tenant_id=1,
                connection_id=10,
                user_id=1,
                encrypted_user_credentials="enc:acct-A",
                version=1,
                is_deleted=0,
                status=1,
            )
            db.add(ucred_v1)
            run1 = await create_run(
                db,
                1,
                session_id="sess-mcp-cred",
                thread_id="th-mcp-cred",
                agent_system_prompt="",
                agent_max_output_tokens=None,
                input_text="第一轮调用",
            )
            tool_row = RunMcpTool(
                run_id=run1.id,
                connection_id=10,
                connection_tool_id=1,
                remote_name="create_ticket",
                display_name="创建工单",
                description="创建工单",
                effect=ToolEffect.WRITE.value,
                requires_approval=True,
                input_schema_hash="abcdef1234567890",
                approval_policy={"outcome": "require_approval", "access_tier": "controlled_write", "binding_mode": "inherit"},
            )
            db.add(tool_row)
            await db.flush()

            run_cfg = RunRuntimeSettings()
            tok_v1 = mcp_session_grant_token(run1, tool_row, conn, run_cfg, user_credential=ucred_v1)
            assert tok_v1 is not None
            assert tok_v1["credential_ref"] == build_mcp_credential_ref(10, 1, user_credential=ucred_v1)
            assert ":ucred:100:v1" in tok_v1["credential_ref"]

            grant = await prepare_session_grant(
                db,
                run1,
                [{"name": tok_v1["tool_name"]}],
                SessionApprovalScope.TOOL,
                run_settings=run_cfg,
            )
            await save_session_grant(db, run1, grant)
            assert await is_session_tool_allowed(db, run1, tok_v1["tool_name"], token=tok_v1, run_settings=run_cfg) is True

            # 1) 同用户换绑个人凭据（version 1 -> 2）：新轮次必须重新确认，不得继承旧会话放行
            ucred_v1.version = 2
            await db.flush()
            tok_v2 = mcp_session_grant_token(run1, tool_row, conn, run_cfg, user_credential=ucred_v1)
            assert tok_v2 is not None and tok_v2["credential_ref"] != tok_v1["credential_ref"]
            assert await is_session_tool_allowed(db, run1, tok_v2["tool_name"], token=tok_v2, run_settings=run_cfg) is False

            # 2) 同用户删除个人凭据并重建（新行 id=101, version=1）：虽然 version 回到 1，但记录 id 变化，绝不碰撞旧放行
            ucred_v1.is_deleted = ucred_v1.id
            ucred_v1.status = 0
            ucred_recreated = McpUserCredential(
                id=101,
                tenant_id=1,
                connection_id=10,
                user_id=1,
                encrypted_user_credentials="enc:acct-B",
                version=1,
                is_deleted=0,
                status=1,
            )
            db.add(ucred_recreated)
            await db.flush()
            tok_recreated = mcp_session_grant_token(run1, tool_row, conn, run_cfg, user_credential=ucred_recreated)
            assert tok_recreated is not None and ":ucred:101:v1" in tok_recreated["credential_ref"]
            assert tok_recreated["credential_ref"] != tok_v1["credential_ref"]
            assert await is_session_tool_allowed(db, run1, tok_recreated["tool_name"], token=tok_recreated, run_settings=run_cfg) is False
    finally:
        await engine.dispose()
