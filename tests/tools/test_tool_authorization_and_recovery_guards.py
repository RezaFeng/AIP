# -*- coding: utf-8 -*-
"""阶段 2 联合复审回归：2-P1-01（普通超时 UNKNOWN 核对阻断）、
2-P1-02（写模式代码执行禁止无凭据 24h 自动重放）、2-P1-03/S-02（个人凭据换绑与删建失效旧会话放行）。"""

from __future__ import annotations

import asyncio
from pathlib import Path
from types import SimpleNamespace
from typing import cast
from uuid import uuid4

from pydantic import BaseModel
from pydantic_ai.messages import ModelResponse, TextPart, ToolCallPart
import pytest
from sqlalchemy import select, text, update
from sqlalchemy.engine import make_url
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker, create_async_engine

from app.core.config import get_config
from app.core.enums.common import MessageRole, UserRole
from app.core.enums.mcp import McpAuthType, McpTransport
from app.core.enums.run import RunState, ToolActionState
from app.core.enums.tool import RecoveryPolicy, SessionApprovalScope, ToolEffect
from app.core.security import build_execution_principal_from_run
from app.core.settings import AppSettings, CodeSandboxSettings, RunRuntimeSettings
from app.core.tenant import tenant_scope
from app.models.auth import Admin
from app.models.base import Base
from app.models.mcp import McpConnection, McpUserCredential, RunMcpTool
from app.models.provider import ModelCatalog
from app.models.run import AgentRun, AgentRunMessage, RunInterrupt, RunToolAction
from app.models.session import AgentSession
from app.services.runtime.execution import execute_text_run
from app.services.runtime.interrupts import resolve_interrupt
from app.services.runtime.steps import (
    CursorPhase,
    HarnessState,
    StepCursor,
)
from app.services.runtime.steps import save_step_snapshot
from app.services.mcp.tool_source import build_mcp_credential_ref, mcp_session_grant_token
from app.services.runtime.attempts import claim_run, load_root_budget_tracker
from tests.support.v2 import initialize_root_budget
from app.services.runtime.lifecycle import (
    RunConflictError,
    attempt_from_run,
    create_run,
)
from app.services.runtime.steps import commit_run_step
from app.services.tools.invocation import (
    PlannedToolActionInput,
    acquire_action_dispatch,
    list_run_unresolved_actions,
    prepare_planned_tool_actions,
)
from app.services.auth.approvals import (
    build_action_binding_payload,
    canonicalize_tool_arguments,
    is_session_tool_allowed,
    prepare_session_grant,
    save_session_grant,
)
from app.services.tools.builtin.code_execution import CodeExecutionToolSource
from app.services.tools.bindings import ToolSourceContext
from tests.support.models import ScriptedChatModel, make_test_tool, resolved_toolset
from tests.support.v2 import create_test_sqlite_engine


class _WriteArgs(BaseModel):
    payload: str


@pytest.mark.slow
@pytest.mark.anyio
@pytest.mark.parametrize("choice", [None, "确认成功", "确认未发生", "结束为未解决"])
async def test_2_p1_01_live_timeout_enters_tool_reconciliation_blocks_duplicate_and_resolves(tmp_path: Path, choice: str | None) -> None:
    """2-P1-01 + S-04：受控写工具普通超时后立即挂起 TOOL_RECONCILIATION，禁止模型换 call_id 重发或直接 COMPLETED；核对决议后正常完成且支持取消竞争。"""
    engine = create_test_sqlite_engine(tmp_path / "stage2-p1-01.db")
    sessions = async_sessionmaker(engine, expire_on_commit=False)
    try:
        async with sessions.begin() as db:
            db.add(Admin(id=1, username="s2-u1", password="x", role=UserRole.ADMIN))
            if choice:
                db.add(AgentSession(id="verify", thread_id="verify", owner_id=1, title="核对"))
                await db.flush()
            run = await create_run(
                db,
                1,
                input_text="提交外部写入",
                agent_system_prompt="",
                agent_max_output_tokens=None,
                session_id="verify" if choice else None,
                thread_id="verify" if choice else None,
            )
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

        done = await execute_text_run(sessions, run_id, model, resolve_tools=resolve_tools)
        if choice:
            assert done.state == RunState.INTERRUPTED, done.failure_code
            async with sessions.begin() as db:
                await resolve_interrupt(db, run_id, 1, "answer", answer={"selected": [choice]})
            done = await execute_text_run(sessions, run_id, ScriptedChatModel([]), resolve_tools=resolve_tools, resume=True)
            assert done.state == RunState.COMPLETED, done.failure_code
            assert executed_payloads == ["ord-1"]
            async with sessions() as db:
                assert not await list_run_unresolved_actions(db, tenant_id=1, run_id=run_id)
                answer = (
                    await db.scalars(select(AgentRunMessage.content).where(AgentRunMessage.run_id == run_id, AgentRunMessage.role == MessageRole.ASSISTANT))
                ).one()
                if choice == "确认成功":
                    assert answer == "已完成"
                else:
                    assert "send_order" in answer and "核对前" in answer
            return
        assert done.state == RunState.COMPLETED
        assert executed_payloads == ["ord-1"]

        async with sessions() as db:
            unresolved = await list_run_unresolved_actions(db, tenant_id=1, run_id=run_id)
            assert len(unresolved) == 1
            assert unresolved[0].state == ToolActionState.UNKNOWN.value
            pending_intrs = list((await db.scalars(select(RunInterrupt).where(RunInterrupt.run_id == run_id))).all())
            assert pending_intrs == []
    finally:
        await engine.dispose()


@pytest.mark.slow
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
            from app.services.auth.authorization import resolve_run_policy_facts

            ctx = ToolSourceContext(
                sessions=sessions,
                settings=AppSettings(code_sandbox=CodeSandboxSettings(enabled=True)),
                model=cast(ModelCatalog, SimpleNamespace(capability_overrides={"tools": True}, external_id="m", provider_kind="openai_chat")),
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
                update(AgentRun).where(AgentRun.id == run_id).values(state=RunState.QUEUED, lease_token=None, worker_id=None, lease_expires_at=None)
            )

        seen_disconnected = []

        def _on_recovery_model(messages, _ms, _p):
            for msg in messages:
                for part in getattr(msg, "parts", ()):
                    meta = getattr(part, "metadata", None)
                    if isinstance(meta, dict) and meta.get("disconnected_mid_write") and meta.get("failover_recovery"):
                        seen_disconnected.append(meta)
            return ModelResponse(parts=[TextPart(content="检测到中断写入，已停止重复执行")])

        recovered = await execute_text_run(
            sessions,
            run_id,
            ScriptedChatModel(handler=_on_recovery_model),
            resolve_tools=resolve_tools,
        )
        assert recovered.state == RunState.COMPLETED
        assert ws_file.read_text(encoding="utf-8") == "line-1\nline-2\n"
        assert seen_disconnected
        async with sessions() as db:
            unresolved = await list_run_unresolved_actions(db, tenant_id=1, run_id=run_id)
            assert len(unresolved) == 1 and unresolved[0].state == ToolActionState.UNKNOWN.value
            intr = await db.scalar(select(RunInterrupt).where(RunInterrupt.run_id == run_id))
            assert intr is None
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
                [
                    {
                        "name": tok_v1["tool_name"],
                        "binding": build_action_binding_payload(
                            None,
                            principal=build_execution_principal_from_run(run1),
                            args={},
                            tool_name=tok_v1["tool_name"],
                        ),
                    }
                ],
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


def _pg_urls(db_name: str) -> tuple[str, str] | None:
    raw = get_config().database_url
    try:
        parsed = make_url(raw)
    except Exception:
        return None
    if not parsed.drivername.startswith("postgresql"):
        return None
    return (
        parsed.set(database="postgres").render_as_string(hide_password=False),
        parsed.set(database=db_name).render_as_string(hide_password=False),
    )


@pytest.mark.slow
@pytest.mark.anyio
async def test_pg16_r1_acquire_action_dispatch_blocks_concurrent_cancel_and_takeover_root_and_child() -> None:
    """R1（真实 PG16 双连接交错）：acquire_action_dispatch 必须先锁根/当前 Run 再校验租约与取消态，并发取消或接管已提交时绝不扣预算也不进入 DISPATCHING。"""
    db_name = f"loom_r1_race_{uuid4().hex[:10]}"
    urls = _pg_urls(db_name)
    if urls is None:
        pytest.skip("当前环境未配置 PostgreSQL 连接，跳过 PG16 双连接交错验证")
    admin_url, test_url = urls
    admin_engine = create_async_engine(admin_url, isolation_level="AUTOCOMMIT")
    try:
        async with admin_engine.connect() as conn:
            await conn.execute(text(f"CREATE DATABASE \"{db_name}\" TEMPLATE template0 ENCODING 'UTF8'"))
    except Exception as exc:
        await admin_engine.dispose()
        pytest.skip(f"PostgreSQL 不可达或认证失败，跳过 PG16 双连接交错验证: {exc}")
    test_engine = create_async_engine(test_url)
    sessions = async_sessionmaker(test_engine, expire_on_commit=False, class_=AsyncSession)
    try:
        async with test_engine.begin() as conn:
            await conn.execute(text("CREATE EXTENSION IF NOT EXISTS vector"))
            await conn.run_sync(Base.metadata.create_all)

        with tenant_scope(1):
            async with sessions.begin() as db:
                db.add(Admin(id=1, username="r1-pg-admin", password="x", role=UserRole.ADMIN))
                await db.flush()
                root_run = await create_run(db, 1, input_text="R1 根任务取消竞争")
                await initialize_root_budget(db, root_run.id, max_total_actions=5)
                claimed_root = await claim_run(db, root_run.id, worker_id="w-r1-root")
                root_attempt = attempt_from_run(claimed_root)
                root_acts = await prepare_planned_tool_actions(
                    db,
                    tenant_id=root_attempt.tenant_id,
                    run_id=root_run.id,
                    committed_step_id="step-r1-root",
                    items=[
                        PlannedToolActionInput(
                            step_seq=0,
                            tool_call_id="r1-call-root",
                            tool_name="send_order",
                            tool_version=None,
                            args_digest="d-root",
                            effect=ToolEffect.WRITE.value,
                            recovery=RecoveryPolicy.MANUAL.value,
                        )
                    ],
                )
                root_id, root_act_id = root_run.id, root_acts[0].id

                # 子任务 + 根任务（验证双行固定锁序无死锁且取消/接管后绝不预留根预算）
                parent_run = await create_run(db, 1, input_text="R1 父任务")
                await initialize_root_budget(db, parent_run.id, max_total_actions=5)
                child_run = await create_run(db, 1, parent_run_id=parent_run.id, input_text="R1 子任务接管竞争")
                claimed_child = await claim_run(db, child_run.id, worker_id="w-r1-child")
                child_attempt = attempt_from_run(claimed_child)
                child_acts = await prepare_planned_tool_actions(
                    db,
                    tenant_id=child_attempt.tenant_id,
                    run_id=child_run.id,
                    committed_step_id="step-r1-child",
                    items=[
                        PlannedToolActionInput(
                            step_seq=0,
                            tool_call_id="r1-call-child",
                            tool_name="send_order",
                            tool_version=None,
                            args_digest="d-child",
                            effect=ToolEffect.WRITE.value,
                            recovery=RecoveryPolicy.MANUAL.value,
                        )
                    ],
                )
                parent_id, child_id, child_act_id = parent_run.id, child_run.id, child_acts[0].id

        # 场景 A（根任务并发取消）：连接 B 先持有根 Run 行锁并提交 CANCEL_REQUESTED，连接 A 在 acquire_action_dispatch 上阻塞后唤醒必须立即拒绝
        b_locked_root = asyncio.Event()
        a_ready_root = asyncio.Event()

        async def _conn_b_cancel_root() -> None:
            with tenant_scope(1):
                async with sessions.begin() as db_b:
                    row = await db_b.scalar(select(AgentRun).where(AgentRun.id == root_id).with_for_update())
                    assert row is not None
                    b_locked_root.set()
                    await a_ready_root.wait()
                    await asyncio.sleep(0.05)
                    row.state = RunState.CANCEL_REQUESTED
                    row.version += 1

        async def _conn_a_acquire_root() -> Exception | None:
            with tenant_scope(1):
                await b_locked_root.wait()
                async with sessions.begin() as db_a:
                    # 预先把旧态加载进 identity map，验证 populate_existing=True 与行锁重读
                    stale = await db_a.get(AgentRun, root_id)
                    assert stale is not None and stale.state == RunState.RUNNING
                    a_ready_root.set()
                    try:
                        await acquire_action_dispatch(db_a, root_act_id, attempt=root_attempt, auth_ref="policy:allow")
                        return None
                    except Exception as exc:
                        return exc

        _, err_root = await asyncio.gather(_conn_b_cancel_root(), _conn_a_acquire_root())
        assert isinstance(err_root, RunConflictError)

        with tenant_scope(1):
            async with sessions() as db:
                act_after = await db.get(RunToolAction, root_act_id)
                assert act_after is not None and act_after.state == ToolActionState.PREPARED.value
                tracker_root = await load_root_budget_tracker(db, run_id=root_id)
                assert tracker_root is not None
                assert tracker_root.committed_and_reserved == 0

        # 场景 B（子任务并发租约接管）：连接 B 推进 child.lease_epoch，连接 A 在 acquire_action_dispatch 阻塞唤醒后必须拒绝且绝不扣父根预算
        b_locked_child = asyncio.Event()
        a_ready_child = asyncio.Event()

        async def _conn_b_takeover_child() -> None:
            with tenant_scope(1):
                async with sessions.begin() as db_b:
                    row = await db_b.scalar(select(AgentRun).where(AgentRun.id == child_id).with_for_update())
                    assert row is not None
                    b_locked_child.set()
                    await a_ready_child.wait()
                    await asyncio.sleep(0.05)
                    row.lease_epoch = int(row.lease_epoch or 0) + 1
                    row.lease_token = "new-worker-takeover-token"
                    row.worker_id = "w-r1-takeover"

        async def _conn_a_acquire_child() -> Exception | None:
            with tenant_scope(1):
                await b_locked_child.wait()
                async with sessions.begin() as db_a:
                    a_ready_child.set()
                    try:
                        await acquire_action_dispatch(db_a, child_act_id, attempt=child_attempt, auth_ref="policy:allow")
                        return None
                    except Exception as exc:
                        return exc

        _, err_child = await asyncio.gather(_conn_b_takeover_child(), _conn_a_acquire_child())
        assert isinstance(err_child, RunConflictError)

        with tenant_scope(1):
            async with sessions() as db:
                child_act_after = await db.get(RunToolAction, child_act_id)
                assert child_act_after is not None and child_act_after.state == ToolActionState.PREPARED.value
                tracker_parent = await load_root_budget_tracker(db, run_id=parent_id)
                assert tracker_parent is not None
                assert tracker_parent.committed_and_reserved == 0
    finally:
        await test_engine.dispose()
        async with admin_engine.connect() as conn:
            await conn.execute(
                text("SELECT pg_terminate_backend(pid) FROM pg_stat_activity WHERE datname = :db_name AND pid <> pg_backend_pid()"),
                {"db_name": db_name},
            )
            await conn.execute(text(f'DROP DATABASE IF EXISTS "{db_name}"'))
        await admin_engine.dispose()
