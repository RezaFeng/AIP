# -*- coding: utf-8 -*-
"""Review #6422520937 P1 深度修复验收回归测试：
- P1-03：恢复期工具不可用/实时撤权显式结算未发出台账 + 终态硬门禁禁止悬空非终态行完成
- P1-05：acquire_action_dispatch 锁内复核监督根（含 PG16 双连接正反 ID 顺序转交与派发交错）
- P1-08：同步委派 CallDeferred 台账 SUCCEEDED 后、等待快照落盘前崩溃恢复（零重复派发、零空回执提前续跑）
- P1-09：审批动作绑定 TTL 与中断 TTL 严格同步 + 动作过期/缺 expires_at 在写会话放行前 409 拒批
- P1-01 对接钩子 + 南枢前端 tool_reconciliation AG-UI 帧 / 刷新恢复 / 拒绝普通 approve 载荷契约
"""

from __future__ import annotations

import asyncio
from datetime import timedelta
import json
from pathlib import Path
from typing import Any
from uuid import uuid4

from ag_ui.core import EventType
import pytest
from pydantic_ai import Tool
from pydantic_ai.capabilities import AbstractCapability
from pydantic_ai.exceptions import CallDeferred
from pydantic_ai.messages import ModelRequest, ModelResponse, ToolCallPart, ToolReturnPart, UserPromptPart
from pydantic_ai.tools import RunContext
from pydantic_ai.workspaces import LocalWorkspaceBackend, Workspace
from pydantic_ai_harness import FileSystem, Shell
from sqlalchemy import select, text
from sqlalchemy.engine import make_url
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker, create_async_engine

from app.core.config import get_config
from app.core.enums.artifact import ArtifactState
from app.core.enums.common import UserRole
from app.core.enums.mcp import McpTransport
from app.core.enums.run import (
    InterruptDecision,
    InterruptKind,
    InterruptState,
    RunState,
    ToolActionState,
    ToolFailureDisposition,
)
from app.core.enums.tool import (
    RecoveryPolicy,
    SessionApprovalScope,
    ToolActionDomain,
    ToolApprovalMode,
    ToolAuthOutcome,
    ToolAuthReason,
    ToolEffect,
    ToolKind,
)
from app.core.security import build_execution_principal_from_run
from app.core.settings import AppSettings, ArtifactStorageSettings
from app.core.tenant import tenant_scope
from app.models.artifact import Artifact
from app.models.auth import Admin
from app.models.base import Base, shanghai_now
from app.models.mcp import McpConnection, McpConnectionTool, RunMcpTool
from app.models.run import AgentRun, RunInterrupt, RunToolAction
from app.models.session import AgentSession
from app.services.artifacts.blob import read_blob
from app.services.auth.approvals import (
    ApprovalPolicyConflictError,
    build_action_binding_payload,
    prepare_session_grant,
    validate_action_binding_expiry,
)
from app.services.auth.authorization import (
    ToolAuthorizationDecision,
    ToolDefinition as AuthToolDefinition,
)
from app.services.harness.decisions import LoopOutcome
from app.services.harness.state import HarnessState, RuntimeRunConfig
from app.services.runtime.attempts import (
    attempt_from_run,
    claim_run,
    load_root_budget_tracker,
    replay_ag_ui_frames,
    reserve_root_budget_action,
)
from app.services.runtime.contracts import (
    CursorPhase,
    RootBudgetExceededError,
    RunConflictError,
    StepCursor,
    get_delegation_deliveries_builder,
    register_delegation_deliveries_builder,
)
from app.services.runtime.execution import execute_text_run
from app.services.runtime.finalization import complete_run, finalize_run
from app.services.runtime.interrupts import (
    compute_approval_interrupt_expiry,
    persist_interrupt,
)
from app.services.runtime.lifecycle import create_run, request_cancel
from app.services.runtime.steps import RunExecutionContext, commit_run_step, save_step_snapshot
from app.services.runtime.streaming.ag_ui import build_ag_ui_interrupt


async def initialize_root_budget(
    db, root_run_id: str, *, max_total_actions: int | None = None,
    max_model_calls: int | None = None, max_total_tokens: int | None = None,
) -> None:
    row = await db.get(AgentRun, root_run_id)
    if row is not None:
        row.root_max_total_actions = max_total_actions
        row.root_max_model_calls = max_model_calls
        row.root_max_total_tokens = max_total_tokens
        await db.flush()
from app.services.sessions.delegation import (
    DELIVERY_INLINE_MAX_CHARS,
    build_child_deliveries,
    register_delegation_plugins,
)
from app.services.sessions.subagent_tools import defer_delegation
from app.services.tools import invocation as invocation_mod
from app.services.tools.bindings import build_tool_spec, finalize_resolved_toolset
from app.services.tools.builtin import workspace as workspace_tools
from app.services.tools.invocation import (
    PlannedToolActionInput,
    acquire_action_dispatch,
    build_reconciliation_action_item,
    complete_action_dispatch,
    list_run_non_settled_actions,
    mark_action_waiting_approval,
    mark_dispatching_action_unknown,
    prepare_planned_tool_actions,
    run_governed_tool_call,
    settle_unstarted_action,
)
from tests.support.artifacts import seed_ready_generated_artifact
from tests.support.models import ScriptedChatModel, ai_text, resolved_toolset
from tests.support.v2 import TestUserSpec, create_test_sqlite_engine, v2_test_env


class _TestWorkspaceCapability(AbstractCapability[Any]):
    def __init__(self, workspace: Workspace) -> None:
        self._workspace = workspace

    def get_workspace(self, ctx: RunContext[Any], *, ref: Any = None) -> Workspace:
        del ctx, ref
        return self._workspace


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


# ---------------------------------------------------------------------------
# Fast pure unit tests（零 DB，运行于默认快速集）
# ---------------------------------------------------------------------------


def test_build_ag_ui_interrupt_tool_reconciliation_and_stagnation_frames() -> None:
    """快速契约单测：build_ag_ui_interrupt 必须为 tool_reconciliation 发出明确 reason 与安全 actions（绝不误标为 tool_approval）。"""
    act = RunToolAction(
        id="act-rec-1",
        tenant_id=1,
        run_id="run-rec-1",
        committed_step_id="step-1",
        step_seq=0,
        tool_call_id="call-pay-1",
        tool_name="mcp_7_charge_card",
        tool_version="v2",
        args_digest="a" * 64,
        effect=ToolEffect.WRITE.value,
        recovery=RecoveryPolicy.MANUAL.value,
        state=ToolActionState.UNKNOWN.value,
        dispatch_epoch=1,
    )
    item = build_reconciliation_action_item(act)
    assert item["name"] == "mcp_7_charge_card"
    assert item["tool_name"] == "mcp_7_charge_card"
    assert item["call_id"] == "call-pay-1"
    assert item["allowed_outcomes"] == ["confirm_succeeded", "confirm_not_executed", "close_unresolved"]

    intr = RunInterrupt(
        id="intr-rec-1",
        run_id="run-rec-1",
        owner_id=1,
        checkpoint_id="cp-rec-1",
        kind=InterruptKind.TOOL_RECONCILIATION,
        payload={
            "committed_step_id": "step-1",
            "actions": [item],
            "reconciliation_options": ["confirm_succeeded", "confirm_not_executed", "close_unresolved"],
        },
        state=InterruptState.PENDING,
    )
    ag_intr = build_ag_ui_interrupt(intr)
    assert ag_intr.reason == InterruptKind.TOOL_RECONCILIATION.value
    assert ag_intr.tool_call_id == "call-pay-1"
    assert isinstance(ag_intr.metadata, dict)
    assert ag_intr.metadata["kind"] == InterruptKind.TOOL_RECONCILIATION.value
    assert ag_intr.metadata["allowed_outcomes"] == ["confirm_succeeded", "confirm_not_executed", "close_unresolved"]
    rendered_actions = ag_intr.metadata["actions"]
    assert len(rendered_actions) == 1
    assert rendered_actions[0]["name"] == "mcp_7_charge_card"
    assert rendered_actions[0]["call_id"] == "call-pay-1"
    assert rendered_actions[0]["args"]["summary"].startswith("args_sha256:")
    assert rendered_actions[0]["allowed_outcomes"] == ["confirm_succeeded", "confirm_not_executed", "close_unresolved"]

    stag_intr = RunInterrupt(
        id="intr-stag-1",
        run_id="run-stag-1",
        owner_id=1,
        checkpoint_id="cp-stag-1",
        kind=InterruptKind.STAGNATION_ALERT,
        payload={"code": "zero_progress_window", "reason": "连续 4 步无进展", "suggested_prompts": ["换条思路"]},
        state=InterruptState.PENDING,
    )
    ag_stag = build_ag_ui_interrupt(stag_intr)
    assert ag_stag.reason == InterruptKind.STAGNATION_ALERT.value
    assert isinstance(ag_stag.metadata, dict) and ag_stag.metadata["kind"] == InterruptKind.STAGNATION_ALERT.value


def test_validate_action_binding_expiry_rejects_missing_and_expired() -> None:
    """快速单测：validate_action_binding_expiry 对缺字段、空字符串、非法格式与已过期时间一律返回 False。"""
    now = shanghai_now()
    assert validate_action_binding_expiry({}, now=now) is False
    assert validate_action_binding_expiry({"expires_at": None}, now=now) is False
    assert validate_action_binding_expiry({"expires_at": ""}, now=now) is False
    assert validate_action_binding_expiry({"expires_at": "not-a-date"}, now=now) is False
    assert validate_action_binding_expiry({"expires_at": (now - timedelta(seconds=1)).isoformat()}, now=now) is False
    assert validate_action_binding_expiry({"expires_at": now.isoformat()}, now=now) is False
    assert validate_action_binding_expiry({"expires_at": (now + timedelta(seconds=60)).isoformat()}, now=now) is True


@pytest.mark.anyio
async def test_tool_reconciliation_handler_rejects_tool_approval_fallback_payloads() -> None:
    """快速单测：ToolReconciliationInterruptHandler 严格拒绝普通 tool_approval 回退载荷。"""
    handler = ToolReconciliationInterruptHandler()
    intr = RunInterrupt(
        id="intr-r-1",
        run_id="run-r-1",
        owner_id=1,
        checkpoint_id="cp-r-1",
        kind=InterruptKind.TOOL_RECONCILIATION,
        payload={"actions": [{"action_id": "act-1", "call_id": "c-1", "name": "pay", "tool_name": "pay"}]},
        state=InterruptState.PENDING,
    )
    run = AgentRun(id="run-r-1", tenant_id=1, owner_id=1, thread_id="th-1", state=RunState.INTERRUPTED)

    with pytest.raises(ValueError, match="禁止使用普通批准"):
        await handler.validate_and_resolve(
            None,  # type: ignore[arg-type]
            run,
            intr,
            InterruptDecision.APPROVE.value,
            decisions=None,
            answer=None,
            scope=SessionApprovalScope.ONCE,
            run_settings=AppSettings().run,
        )

    with pytest.raises(ValueError, match="结构化核对"):
        await handler.validate_and_resolve(
            None,  # type: ignore[arg-type]
            run,
            intr,
            InterruptDecision.RESOLVE.value,
            decisions=[{"approved": True}],
            answer=None,
            scope=SessionApprovalScope.ONCE,
            run_settings=AppSettings().run,
        )

    with pytest.raises(ValueError, match="完整核对结论"):
        await handler.validate_and_resolve(
            None,  # type: ignore[arg-type]
            run,
            intr,
            InterruptDecision.RESOLVE.value,
            decisions=None,
            answer={"decisions": [{"approved": True}]},
            scope=SessionApprovalScope.ONCE,
            run_settings=AppSettings().run,
        )


# ---------------------------------------------------------------------------
# P1-03：恢复期工具不可用/撤权显式结算 + 终态硬门禁
# ---------------------------------------------------------------------------


@pytest.mark.slow
@pytest.mark.anyio
async def test_p1_03_recovery_unavailable_mcp_tool_settles_ledger_and_blocks_dangling_completion(tmp_path: Path) -> None:
    """P1-03 验收：三工具批次恢复时 mcp_7_create_ticket 解析不到处理器，必须显式落盘 failed+not_sent（零悬空 authorized/prepared）；
    实时撤权 DENY 落盘 rejected；且 complete_run 硬门禁严格拒绝任何未结算非终态台账完成。
    """
    engine = create_test_sqlite_engine(tmp_path / "p1-03-recovery.db")
    sessions = async_sessionmaker(engine, expire_on_commit=False)
    ws_dir = tmp_path / "ws"
    ws_dir.mkdir(parents=True, exist_ok=True)
    workspace = Workspace(LocalWorkspaceBackend(ws_dir))

    try:
        with tenant_scope(1):
            async with sessions.begin() as db:
                db.add(Admin(id=1, username="p103-user", password="x", role=UserRole.ADMIN, status=1))
                run = await create_run(db, 1, input_text="恢复三工具（含不可用 MCP）")
                claimed = await claim_run(db, run.id)
                attempt = attempt_from_run(claimed)

                planned_calls = [
                    ToolCallPart(tool_name="write_file", args={"path": "ok.txt", "content": "ok-data"}, tool_call_id="c-fs"),
                    ToolCallPart(tool_name="run_command", args={"command": "echo ok-shell"}, tool_call_id="c-sh"),
                    ToolCallPart(tool_name="mcp_7_create_ticket", args={"title": "INC-99"}, tool_call_id="c-mcp"),
                    ToolCallPart(tool_name="denied_write", args={"x": 1}, tool_call_id="c-deny"),
                ]
                state = HarnessState(
                    messages=[
                        ModelRequest(parts=[UserPromptPart(content="恢复三工具")]),
                        ModelResponse(parts=planned_calls),
                    ],
                    cursor=StepCursor(
                        phase=CursorPhase.TOOL_PLANNED,
                        pending_tool_calls=[
                            {"step_seq": 0, "call_id": "c-fs", "name": "write_file", "unsafe_write": True},
                            {"step_seq": 1, "call_id": "c-sh", "name": "run_command", "unsafe_write": True},
                            {"step_seq": 2, "call_id": "c-mcp", "name": "mcp_7_create_ticket", "unsafe_write": True},
                            {"step_seq": 3, "call_id": "c-deny", "name": "denied_write", "unsafe_write": True},
                        ],
                    ).to_dict(),
                )
                snap = await save_step_snapshot(
                    db,
                    thread_id=claimed.thread_id,
                    run_id=claimed.id,
                    owner_id=1,
                    node_name="model",
                    step_index=1,
                    state=state,
                    tenant_id=int(claimed.tenant_id),
                )
                actions = await prepare_planned_tool_actions(
                    db,
                    tenant_id=int(claimed.tenant_id),
                    run_id=claimed.id,
                    committed_step_id=snap.id,
                    items=[
                        PlannedToolActionInput(0, "c-fs", "write_file", "v1", "a" * 64, ToolEffect.WRITE.value, RecoveryPolicy.MANUAL.value),
                        PlannedToolActionInput(1, "c-sh", "run_command", "v1", "b" * 64, ToolEffect.WRITE.value, RecoveryPolicy.MANUAL.value),
                        PlannedToolActionInput(2, "c-mcp", "mcp_7_create_ticket", "v1", "c" * 64, ToolEffect.WRITE.value, RecoveryPolicy.MANUAL.value),
                        PlannedToolActionInput(3, "c-deny", "denied_write", "v1", "d" * 64, ToolEffect.WRITE.value, RecoveryPolicy.MANUAL.value),
                    ],
                )
                for act in actions:
                    act.state = ToolActionState.AUTHORIZED.value
                await commit_run_step(db, attempt, snapshot_id=snap.id, expected_prev_checkpoint_id=None)

            fs_cap = FileSystem(root_dir="/", tools=("write_file", "read_file"))
            sh_cap = Shell(tools=("run_command",))
            ws_cap = _TestWorkspaceCapability(workspace)

            specs = {
                "write_file": build_tool_spec(
                    AuthToolDefinition(
                        name="write_file",
                        effect=ToolEffect.WRITE,
                        recovery=RecoveryPolicy.MANUAL,
                        action_domain=ToolActionDomain.EPHEMERAL_SANDBOX,
                    ),
                    factory=None,
                    enabled=lambda _r: True,
                    require_active_on_resolve=False,
                ),
                "run_command": build_tool_spec(
                    AuthToolDefinition(
                        name="run_command",
                        effect=ToolEffect.WRITE,
                        recovery=RecoveryPolicy.MANUAL,
                        action_domain=ToolActionDomain.EPHEMERAL_SANDBOX,
                    ),
                    factory=None,
                    enabled=lambda _r: True,
                    require_active_on_resolve=False,
                ),
                # 声明 spec 但不提供 extra_toolsets 处理器 -> 复现恢复时 invoker.resolve 返回 None
                "mcp_7_create_ticket": build_tool_spec(
                    AuthToolDefinition(
                        name="mcp_7_create_ticket",
                        effect=ToolEffect.WRITE,
                        recovery=RecoveryPolicy.MANUAL,
                        tool_kind=ToolKind.MCP,
                        action_domain=ToolActionDomain.EXTERNAL_CONNECTOR,
                    ),
                    factory=None,
                    enabled=lambda _r: True,
                    require_active_on_resolve=False,
                ),
                # 实时授权已收紧为 DENY
                "denied_write": build_tool_spec(
                    AuthToolDefinition(name="denied_write", effect=ToolEffect.WRITE, recovery=RecoveryPolicy.MANUAL),
                    factory=None,
                    enabled=lambda _r: True,
                    require_active_on_resolve=False,
                    decision=ToolAuthorizationDecision(
                        outcome=ToolAuthOutcome.DENY,
                        reason=ToolAuthReason.CAPABILITY_DENIED,
                        message="工具授权已撤销",
                    ),
                ),
            }

            async def _resolve_tools(_db: Any, _r: AgentRun) -> Any:
                built = finalize_resolved_toolset(
                    tools=[],
                    interrupt_on={},
                    settings=AppSettings(),
                    tool_specs=specs,
                    extra_toolsets=[],
                    capabilities=[ws_cap, fs_cap, sh_cap],
                )
                assert not isinstance(built, str)
                return built

            done = await execute_text_run(
                sessions,
                claimed.id,
                ScriptedChatModel(responses=[ai_text("已完成可用操作并说明不可用与被拒项。")]),
                resolve_tools=_resolve_tools,
                claimed_run=claimed,
                settings=AppSettings(),
            )
            assert done.state == RunState.COMPLETED
            assert (ws_dir / "ok.txt").read_text(encoding="utf-8") == "ok-data"

            async with sessions() as db:
                refreshed = {a.tool_name: await db.get(RunToolAction, a.id) for a in actions}
                assert refreshed["write_file"] is not None and refreshed["write_file"].state == ToolActionState.SUCCEEDED.value
                assert refreshed["run_command"] is not None and refreshed["run_command"].state == ToolActionState.SUCCEEDED.value
                mcp_act = refreshed["mcp_7_create_ticket"]
                assert mcp_act is not None
                assert mcp_act.state == ToolActionState.FAILED.value
                assert mcp_act.failure_disposition == ToolFailureDisposition.NOT_SENT.value
                assert mcp_act.finished_at is not None
                assert isinstance(mcp_act.result_ref, dict) and mcp_act.result_ref.get("error") == "tool_unavailable"
                deny_act = refreshed["denied_write"]
                assert deny_act is not None
                assert deny_act.state == ToolActionState.REJECTED.value
                assert deny_act.finished_at is not None
                # 零悬空非终态台账行
                assert await list_run_non_settled_actions(db, tenant_id=1, run_id=claimed.id) == []

            # 验证终态硬门禁：若运行下仍存在任何 AUTHORIZED / PREPARED 悬空行，complete_run 绝对禁止标记 COMPLETED
            async with sessions.begin() as db:
                run_dangling = await create_run(db, 1, input_text="悬空动作硬门禁测试")
                claimed_d = await claim_run(db, run_dangling.id)
                att_d = attempt_from_run(claimed_d)
                dangling_acts = await prepare_planned_tool_actions(
                    db,
                    tenant_id=att_d.tenant_id,
                    run_id=claimed_d.id,
                    committed_step_id="cp-dangling",
                    items=[PlannedToolActionInput(0, "c-d1", "mcp_7_create_ticket", "v1", "e" * 64, ToolEffect.WRITE.value, RecoveryPolicy.MANUAL.value)],
                )
                dangling_acts[0].state = ToolActionState.AUTHORIZED.value

            with pytest.raises(RunConflictError, match="未结算"):
                async with sessions.begin() as db:
                    await complete_run(db, claimed_d.id, att_d, final_text="不应允许完成")

            async with sessions() as db:
                still_running = await db.get(AgentRun, claimed_d.id)
                assert still_running is not None and still_running.state == RunState.RUNNING
    finally:
        await engine.dispose()


# ---------------------------------------------------------------------------
# P1-05：PG16 双连接受控屏障复现转交与派发交错（正反两种根 ID 字典序）
# ---------------------------------------------------------------------------


@pytest.mark.slow
@pytest.mark.anyio
async def test_p1_05_pg16_dual_connection_handoff_and_dispatch_rechecks_root_both_orders(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """P1-05 验收（真实隔离 PG16 127.0.0.1:15433 双连接交错）：
    验证 S < T 与 T < S 两种根 ID 字典序下，目标根 T 满额时并发转交与派发交错：
    - 派发必须在锁内复核监督根并严格拒绝（RootBudgetExceededError）；
    - 旧根 S 零误扣；动作保持 PREPARED；零死锁；
    - 当新根 T 仍有余额时，并发转交后正确扣新根 T 且旧根 S 零误扣。
    """
    db_name = f"yp_p105_handoff_{uuid4().hex[:10]}"
    urls = _pg_urls(db_name)
    if urls is None:
        pytest.skip("当前环境未配置 PostgreSQL 连接，跳过 P1-05 PG16 双连接验证")
    admin_url, test_url = urls
    admin_engine = create_async_engine(admin_url, isolation_level="AUTOCOMMIT")
    async with admin_engine.connect() as conn:
        await conn.execute(text(f'CREATE DATABASE "{db_name}" TEMPLATE template0 ENCODING \'UTF8\''))
    test_engine = create_async_engine(test_url)
    sessions = async_sessionmaker(test_engine, expire_on_commit=False, class_=AsyncSession)
    try:
        async with test_engine.begin() as conn:
            await conn.execute(text("CREATE EXTENSION IF NOT EXISTS vector"))
            await conn.run_sync(Base.metadata.create_all)

        with tenant_scope(1):
            async with sessions.begin() as db:
                db.add(Admin(id=1, username="p105-pg-admin", password="x", role=UserRole.ADMIN))

        async def _run_order_scenario(*, target_is_smaller: bool, target_has_capacity: bool) -> None:
            with tenant_scope(1):
                async with sessions.begin() as db:
                    r1 = await create_run(db, 1, input_text="P1-05 根任务 A")
                    r2 = await create_run(db, 1, input_text="P1-05 根任务 B")
                    ordered_roots = sorted((r1.id, r2.id))
                    source_root_id, target_root_id = (ordered_roots[1], ordered_roots[0]) if target_is_smaller else (ordered_roots[0], ordered_roots[1])
                    await claim_run(db, source_root_id, worker_id="w-p105-s")
                    await claim_run(db, target_root_id, worker_id="w-p105-t")
                    await initialize_root_budget(db, source_root_id, max_total_actions=5)
                    await initialize_root_budget(db, target_root_id, max_total_actions=1)
                    if not target_has_capacity:
                        ok, _ = await reserve_root_budget_action(db, run_id=target_root_id, action_id="prefill-full", units=1)
                        assert ok is True

                    child = await create_run(db, 1, parent_run_id=source_root_id, input_text="P1-05 子任务")
                    child_run_id = child.id
                    claimed_child = await claim_run(db, child_run_id, worker_id="w-p105-c")
                    child_attempt = attempt_from_run(claimed_child)
                    acts = await prepare_planned_tool_actions(
                        db,
                        tenant_id=child_attempt.tenant_id,
                        run_id=child_run_id,
                        committed_step_id=f"step-{uuid4().hex[:8]}",
                        items=[
                            PlannedToolActionInput(
                                step_seq=0,
                                tool_call_id=f"call-{uuid4().hex[:8]}",
                                tool_name="send_ticket",
                                tool_version="v1",
                                args_digest="f" * 64,
                                effect=ToolEffect.WRITE.value,
                                recovery=RecoveryPolicy.MANUAL.value,
                            )
                        ],
                    )
                    action_id = acts[0].id

            # 受控屏障：连接 A 在锁外读到旧根 S 后停在屏障，连接 B 持锁执行 handoff(child -> T) 并提交，然后释放连接 A
            orig_resolve_lineage = invocation_mod._resolve_lineage_ids
            a_read_old_root = asyncio.Event()
            b_handoff_committed = asyncio.Event()
            first_call_flag = {"done": False}

            async def _paused_lineage(db: AsyncSession, rid: str) -> list[str]:
                res = await orig_resolve_lineage(db, rid)
                if rid == child_run_id and not first_call_flag["done"]:
                    first_call_flag["done"] = True
                    assert res[-1] == source_root_id
                    a_read_old_root.set()
                    await b_handoff_committed.wait()
                return res

            monkeypatch.setattr(invocation_mod, "_resolve_lineage_ids", _paused_lineage)
            try:
                async def _conn_a_dispatch() -> Exception | None:
                    with tenant_scope(1):
                        async with sessions.begin() as db_a:
                            try:
                                await acquire_action_dispatch(db_a, action_id, attempt=child_attempt, auth_ref="policy:allow")
                                return None
                            except Exception as exc:
                                return exc

                async def _conn_b_handoff() -> None:
                    await a_read_old_root.wait()
                    with tenant_scope(1):
                        async with sessions.begin() as db_b:
                            lock_order = sorted({source_root_id, target_root_id, child_run_id})
                            locked = list(
                                (
                                    await db_b.scalars(
                                        select(AgentRun)
                                        .where(AgentRun.id.in_(lock_order))
                                        .order_by(AgentRun.id.asc())
                                        .with_for_update()
                                        .execution_options(populate_existing=True)
                                    )
                                ).all()
                            )
                            by_id = {r.id: r for r in locked}
                            by_id[child_run_id].parent_run_id = target_root_id
                            by_id[child_run_id].version += 1
                    b_handoff_committed.set()

                err_a, _ = await asyncio.gather(_conn_a_dispatch(), _conn_b_handoff())
            finally:
                monkeypatch.setattr(invocation_mod, "_resolve_lineage_ids", orig_resolve_lineage)

            with tenant_scope(1):
                async with sessions() as db:
                    s_tracker = await load_root_budget_tracker(db, run_id=source_root_id)
                    t_tracker = await load_root_budget_tracker(db, run_id=target_root_id)
                    act_row = await db.get(RunToolAction, action_id)
                    assert s_tracker is not None and t_tracker is not None and act_row is not None
                    # 无论正反 ID 顺序或新根是否满额，旧根 S 必须零误扣！
                    assert s_tracker.committed_and_reserved == 0, f"旧根 S 被误扣: {s_tracker.to_dict()}"
                    if not target_has_capacity:
                        assert isinstance(err_a, RootBudgetExceededError), f"目标根满额时必须拒绝派发，实际: {err_a!r}"
                        assert act_row.state == ToolActionState.PREPARED.value
                        assert t_tracker.committed_and_reserved == 1
                    else:
                        assert err_a is None, f"目标根有余额时应成功切到新根扣减，实际: {err_a!r}"
                        assert act_row.state == ToolActionState.DISPATCHING.value
                        assert t_tracker.committed_and_reserved == 1

        # 1) S < T 且目标根满额 -> 拒绝派发、旧根零误扣
        await _run_order_scenario(target_is_smaller=False, target_has_capacity=False)
        # 2) T < S 且目标根满额 -> 回滚 SAVEPOINT 后按新序重锁、零死锁拒绝派发、旧根零误扣
        await _run_order_scenario(target_is_smaller=True, target_has_capacity=False)
        # 3) T < S 且目标根有 1 份余额 -> 准确扣除新根 T，旧根 S 零误扣
        await _run_order_scenario(target_is_smaller=True, target_has_capacity=True)
    finally:
        await test_engine.dispose()
        async with admin_engine.connect() as conn:
            await conn.execute(
                text(
                    "SELECT pg_terminate_backend(pid) FROM pg_stat_activity "
                    "WHERE datname = :db_name AND pid <> pg_backend_pid()"
                ),
                {"db_name": db_name},
            )
            await conn.execute(text(f'DROP DATABASE IF EXISTS "{db_name}"'))
        await admin_engine.dispose()


# ---------------------------------------------------------------------------
# P1-08：同步委派 CallDeferred 台账 SUCCEEDED 后、等待快照落盘前崩溃恢复
# ---------------------------------------------------------------------------


@pytest.mark.slow
@pytest.mark.anyio
async def test_p1_08_sync_delegation_crash_before_wait_interrupt_recovers_without_duplicate_child_or_empty_return(
    tmp_path: Path,
) -> None:
    """P1-08 验收：
    1) run_governed_tool_call 捕获 CallDeferred 时将台账落 SUCCEEDED 并显式标记 requires_wait_interrupt=True；
    2) 在 RunInterrupt(DELEGATION) 落库前崩溃后，恢复入口不重复派生子任务；
    3) 子任务尚未终态时父任务恢复为 INTERRUPTED(delegation) 等待而非提前 COMPLETED；
    4) 子任务完成后父任务恢复并拿到真实子任务结果完成；
    5) 若子任务在崩溃恢复前已终态，父任务恢复直接拿到真实子任务结果而非空字符串。
    """
    engine = create_test_sqlite_engine(tmp_path / "p1-08-delegation-crash.db")
    sessions = async_sessionmaker(engine, expire_on_commit=False)
    register_delegation_plugins()
    try:
        with tenant_scope(1):
            async with sessions.begin() as db:
                db.add(Admin(id=1, username="p108-user", password="x", role=UserRole.ADMIN, status=1))
                sess = AgentSession(
                    id=str(uuid4()),
                    tenant_id=1,
                    owner_id=1,
                    title="P1-08 委派恢复会话",
                    thread_id=str(uuid4()),
                    version=1,
                )
                db.add(sess)
                await db.flush()
                parent = await create_run(
                    db,
                    1,
                    session_id=sess.id,
                    thread_id=sess.thread_id,
                    agent_system_prompt="sys",
                    agent_max_output_tokens=1024,
                    input_text="请委派子代理分析财报",
                )
                claimed_parent = await claim_run(db, parent.id, worker_id="w-p108-1")
                parent_attempt = attempt_from_run(claimed_parent)
                child = await create_run(
                    db,
                    1,
                    session_id=sess.id,
                    parent_run_id=parent.id,
                    display_name="财报分析专员",
                    input_text="分析 Q4 财报",
                )

                tc = ToolCallPart(
                    tool_name="delegate_to_agent",
                    args={"agent_id": 1, "instruction": "分析 Q4 财报", "background": False},
                    tool_call_id="call-del-1",
                )
                state = HarnessState(
                    messages=[
                        ModelRequest(parts=[UserPromptPart(content="请委派子代理分析财报")]),
                        ModelResponse(parts=[tc]),
                    ],
                    cursor=StepCursor(
                        phase=CursorPhase.TOOL_PLANNED,
                        pending_tool_calls=[{"step_seq": 0, "call_id": "call-del-1", "name": "delegate_to_agent", "unsafe_write": True}],
                    ).to_dict(),
                )
                snap = await save_step_snapshot(
                    db,
                    thread_id=claimed_parent.thread_id,
                    run_id=claimed_parent.id,
                    owner_id=1,
                    node_name="model",
                    step_index=1,
                    state=state,
                    tenant_id=int(claimed_parent.tenant_id),
                )
                acts = await prepare_planned_tool_actions(
                    db,
                    tenant_id=int(claimed_parent.tenant_id),
                    run_id=claimed_parent.id,
                    committed_step_id=snap.id,
                    items=[
                        PlannedToolActionInput(
                            step_seq=0,
                            tool_call_id="call-del-1",
                            tool_name="delegate_to_agent",
                            tool_version="v1",
                            args_digest="1" * 64,
                            effect=ToolEffect.WRITE.value,
                            recovery=RecoveryPolicy.MANUAL.value,
                        )
                    ],
                )
                del_action_id = acts[0].id
                await commit_run_step(db, parent_attempt, snapshot_id=snap.id, expected_prev_checkpoint_id=None)

            # 通过真实 run_governed_tool_call 路径触发 CallDeferred 结算（验证 requires_wait_interrupt + external_receipt 落库）
            delegation_invocations = 0

            async def _delegate_handler(_args: dict[str, Any]) -> Any:
                nonlocal delegation_invocations
                delegation_invocations += 1
                receipt = {"kind": "delegation", "child_run_ids": [child.id], "tool_name": "delegate_to_agent"}
                raise defer_delegation([child.id], "all", "call-del-1", tool_name="delegate_to_agent", side_effect_receipt=receipt)

            del_spec = build_tool_spec(
                AuthToolDefinition(
                    name="delegate_to_agent",
                    effect=ToolEffect.WRITE,
                    recovery=RecoveryPolicy.MANUAL,
                ),
                factory=None,
                enabled=lambda _r: True,
                require_active_on_resolve=False,
            )

            with pytest.raises(CallDeferred):
                await run_governed_tool_call(
                    sessions=sessions,
                    run_id=claimed_parent.id,
                    owner_id=1,
                    lease_token=parent_attempt.token,
                    settings=AppSettings(),
                    call=tc,
                    args={"agent_id": 1, "instruction": "分析 Q4 财报", "background": False},
                    handler=_delegate_handler,
                    spec=del_spec,
                    active_skill_allowed=None,
                    managed_tool_names=frozenset(),
                    session_allowed_names=frozenset(),
                    approved_call_ids=set(),
                    action_id=del_action_id,
                    tool_call_semaphore=asyncio.Semaphore(4),
                    tool_timeout_seconds=60,
                    batch_size=1,
                    action_batch_size=1,
                    control_plane=False,
                )
            assert delegation_invocations == 1

            async with sessions() as db:
                settled_act = await db.get(RunToolAction, del_action_id)
                assert settled_act is not None
                assert settled_act.state == ToolActionState.SUCCEEDED.value
                assert isinstance(settled_act.result_ref, dict)
                assert settled_act.result_ref.get("deferred") == "CallDeferred"
                assert settled_act.result_ref.get("requires_wait_interrupt") is True
                assert isinstance(settled_act.external_receipt, dict)
                assert settled_act.external_receipt.get("child_run_ids") == [child.id]

            # 注入崩溃（跳过 RunInterrupt(DELEGATION) 持久化），由新 Worker 沿 TOOL_PLANNED 恢复
            async with sessions.begin() as db:
                row = await db.get(AgentRun, claimed_parent.id)
                assert row is not None
                row.state = RunState.QUEUED
                row.worker_id = None
                row.lease_token = None
                row.lease_expires_at = None

            async def _forbid_duplicate_delegate(instruction: str = "") -> str:
                raise AssertionError(f"恢复或续跑绝不应重复调用 delegate_to_agent: {instruction}")

            async def _resolve_tools(_db: Any, _r: AgentRun) -> Any:
                built = finalize_resolved_toolset(
                    tools=[Tool(_forbid_duplicate_delegate, name="delegate_to_agent", takes_ctx=False)],
                    interrupt_on={},
                    settings=AppSettings(),
                    tool_specs={"delegate_to_agent": del_spec},
                )
                assert not isinstance(built, str)
                return built

            never_model = ScriptedChatModel(responses=[ai_text("子任务未完成时绝对不应调用模型")])
            recovered_waiting = await execute_text_run(
                sessions,
                parent.id,
                never_model,
                resolve_tools=_resolve_tools,
                settings=AppSettings(),
            )
            assert recovered_waiting.state == RunState.INTERRUPTED
            assert recovered_waiting.active_interrupt_kind == InterruptKind.DELEGATION.value
            assert never_model.seen_messages == []

            async with sessions() as db:
                all_children = list((await db.scalars(select(AgentRun).where(AgentRun.parent_run_id == parent.id))).all())
                assert len(all_children) == 1 and all_children[0].id == child.id
                intr = await db.scalar(
                    select(RunInterrupt).where(RunInterrupt.run_id == parent.id, RunInterrupt.kind == InterruptKind.DELEGATION)
                )
                assert intr is not None and intr.state == InterruptState.PENDING
                assert (intr.payload or {}).get("child_run_ids") == [child.id]

            # 子任务完成 -> 自动唤醒并解决 DELEGATION 中断 -> 父任务恢复并拿到真实子任务结论完成
            async with sessions.begin() as db:
                claimed_child = await claim_run(db, child.id, worker_id="w-child")
                await complete_run(db, claimed_child.id, attempt_from_run(claimed_child), final_text="真实子任务交付结论-42")

            async with sessions() as db:
                resolved_intr = await db.scalar(
                    select(RunInterrupt).where(RunInterrupt.run_id == parent.id, RunInterrupt.kind == InterruptKind.DELEGATION)
                )
                assert resolved_intr is not None and resolved_intr.state == InterruptState.RESOLVED

            resume_model = ScriptedChatModel(responses=[ai_text("已汇总子任务结论-42")])
            completed_parent = await execute_text_run(
                sessions,
                parent.id,
                resume_model,
                resolve_tools=_resolve_tools,
                resume=True,
                settings=AppSettings(),
            )
            assert completed_parent.state == RunState.COMPLETED, f"failure_code={completed_parent.failure_code}"
            seen_tool_returns = [
                part.content
                for req in resume_model.seen_messages[0]
                if isinstance(req, ModelRequest)
                for part in req.parts
                if isinstance(part, ToolReturnPart)
            ]
            assert any("真实子任务交付结论-42" in str(c) for c in seen_tool_returns)

            # 场景 ②：子任务在父任务崩溃恢复前就已进入终态 -> 恢复直接携带真实子任务结果而非空字符串
            async with sessions.begin() as db:
                p2 = await create_run(db, 1, input_text="预完成子任务崩溃恢复")
                cp2 = await claim_run(db, p2.id, worker_id="w-p2")
                att2 = attempt_from_run(cp2)
                c2 = await create_run(db, 1, parent_run_id=p2.id, display_name="极速子代理", input_text="快跑")
                cc2 = await claim_run(db, c2.id, worker_id="w-c2")
                await complete_run(db, cc2.id, attempt_from_run(cc2), final_text="预先完成的子任务结果-99")

                tc2 = ToolCallPart(tool_name="delegate_to_agent", args={"instruction": "快跑"}, tool_call_id="call-del-2")
                st2 = HarnessState(
                    messages=[ModelRequest(parts=[UserPromptPart(content="预完成子任务崩溃恢复")]), ModelResponse(parts=[tc2])],
                    cursor=StepCursor(phase=CursorPhase.TOOL_PLANNED).to_dict(),
                )
                snap2 = await save_step_snapshot(
                    db,
                    thread_id=cp2.thread_id,
                    run_id=cp2.id,
                    owner_id=1,
                    node_name="model",
                    step_index=1,
                    state=st2,
                    tenant_id=int(cp2.tenant_id),
                )
                acts2 = await prepare_planned_tool_actions(
                    db,
                    tenant_id=int(cp2.tenant_id),
                    run_id=cp2.id,
                    committed_step_id=snap2.id,
                    items=[PlannedToolActionInput(0, "call-del-2", "delegate_to_agent", "v1", "2" * 64, ToolEffect.WRITE.value, RecoveryPolicy.MANUAL.value)],
                )
                await acquire_action_dispatch(db, acts2[0].id, attempt=att2, auth_ref="policy:allow")
                await complete_action_dispatch(
                    db,
                    acts2[0].id,
                    attempt=att2,
                    outcome=ToolActionState.SUCCEEDED,
                    external_receipt={"kind": "delegation", "child_run_ids": [c2.id], "tool_name": "delegate_to_agent"},
                    result_ref={"deferred": "CallDeferred", "requires_wait_interrupt": True},
                )
                await commit_run_step(db, att2, snapshot_id=snap2.id, expected_prev_checkpoint_id=None)
                cp2.state = RunState.QUEUED
                cp2.worker_id = None
                cp2.lease_token = None
                cp2.lease_expires_at = None

            model2 = ScriptedChatModel(responses=[ai_text("基于预完成子任务结果-99完成")])
            done2 = await execute_text_run(
                sessions,
                p2.id,
                model2,
                resolve_tools=_resolve_tools,
                settings=AppSettings(),
            )
            assert done2.state == RunState.COMPLETED
            seen_returns_2 = [
                part.content
                for req in model2.seen_messages[0]
                if isinstance(req, ModelRequest)
                for part in req.parts
                if isinstance(part, ToolReturnPart)
            ]
            assert any("预先完成的子任务结果-99" in str(c) for c in seen_returns_2)
    finally:
        await engine.dispose()


# ---------------------------------------------------------------------------
# P1-09：审批有效期同步 + 动作过期/缺 expires_at 在写入会话授权前 409 拒绝
# ---------------------------------------------------------------------------


@pytest.mark.slow
@pytest.mark.anyio
async def test_p1_09_approval_ttl_sync_and_expired_or_missing_expiry_rejects_before_session_grant(tmp_path: Path) -> None:
    """P1-09 验收（真实 HTTP API + 会话审批策略表）：
    1) persist_interrupt 同步 RunInterrupt.expires_at 与 binding.expires_at；
    2) 动作绑定已过期时提交 approve（含 session/tool scope），API 返回 409、中断维持 PENDING、会话授权表零脏写入；
    3) 旧证据缺失 expires_at 时提交 approve（含 session/tool scope），API 返回 409、会话授权表零脏写入；
    4) prepare_session_grant 自身对过期或缺失 expires_at 的动作绑定同样抛出 ApprovalPolicyConflictError。
    """
    async with v2_test_env(
        tmp_path,
        db_name="p1-09-approval-ttl.db",
        users=(TestUserSpec(id=1, username="p109-owner", role=UserRole.ADMIN),),
        seed_default_model=True,
        seed_default_agent=True,
    ) as env:
        headers = env.auth("p109-owner")
        sess_sync = (await env.client.post("/api/v2/sessions", headers=headers, json={"title": "P1-09 同步TTL"})).json()
        sess_exp = (await env.client.post("/api/v2/sessions", headers=headers, json={"title": "P1-09 过期绑定"})).json()
        sess_leg = (await env.client.post("/api/v2/sessions", headers=headers, json={"title": "P1-09 缺过期字段"})).json()

        with tenant_scope(1):
            async with env.sessions.begin() as db:
                # 1) 验证统一 TTL 与 expires_at 同步
                ttl_s, sync_exp = compute_approval_interrupt_expiry(AppSettings().run)
                r_sync = await create_run(
                    db,
                    1,
                    session_id=sess_sync["id"],
                    thread_id=sess_sync["thread_id"],
                    agent_system_prompt="sys",
                    agent_max_output_tokens=1024,
                    input_text="同步 TTL 测试",
                )
                c_sync = await claim_run(db, r_sync.id)
                principal = build_execution_principal_from_run(c_sync)
                spec = build_tool_spec(
                    AuthToolDefinition(name="mcp_1_publish", effect=ToolEffect.WRITE, recovery=RecoveryPolicy.MANUAL, default_requires_approval=True),
                    factory=None,
                    enabled=lambda _r: True,
                    run=c_sync,
                )
                synced_binding = build_action_binding_payload(spec, principal=principal, args={"doc": "a"}, expires_at=sync_exp)
                intr_sync = await persist_interrupt(
                    db,
                    c_sync.id,
                    attempt_from_run(c_sync),
                    "cp-sync-1",
                    InterruptKind.TOOL_APPROVAL,
                    {"actions": [{"name": "mcp_1_publish", "call_id": "call-sync-1", "binding": synced_binding}]},
                    ttl_seconds=ttl_s,
                    expires_at=sync_exp,
                    run_settings=AppSettings().run,
                )
                assert intr_sync.expires_at is not None
                assert intr_sync.expires_at == sync_exp.replace(tzinfo=None)

                # 2) 动作绑定已过期，但 RunInterrupt.expires_at 仍未过期（复现原 P1-09 错位场景）
                r_exp = await create_run(
                    db,
                    1,
                    session_id=sess_exp["id"],
                    thread_id=sess_exp["thread_id"],
                    agent_system_prompt="sys",
                    agent_max_output_tokens=1024,
                    input_text="动作绑定已过期测试",
                )
                c_exp = await claim_run(db, r_exp.id)
                expired_binding = build_action_binding_payload(
                    spec,
                    principal=build_execution_principal_from_run(c_exp),
                    args={"doc": "expired"},
                    expires_at=shanghai_now() - timedelta(seconds=30),
                )
                intr_exp = await persist_interrupt(
                    db,
                    c_exp.id,
                    attempt_from_run(c_exp),
                    "cp-exp-1",
                    InterruptKind.TOOL_APPROVAL,
                    {"actions": [{"name": "mcp_1_publish", "call_id": "call-exp-1", "binding": expired_binding}]},
                    ttl_seconds=600,
                    run_settings=AppSettings().run,
                )
                run_exp_id, intr_exp_id = c_exp.id, intr_exp.id

                # 3) 旧证据缺失 expires_at
                r_legacy = await create_run(
                    db,
                    1,
                    session_id=sess_leg["id"],
                    thread_id=sess_leg["thread_id"],
                    agent_system_prompt="sys",
                    agent_max_output_tokens=1024,
                    input_text="旧证据缺失 expires_at 测试",
                )
                c_legacy = await claim_run(db, r_legacy.id)
                legacy_binding = build_action_binding_payload(
                    spec,
                    principal=build_execution_principal_from_run(c_legacy),
                    args={"doc": "legacy"},
                )
                legacy_binding.pop("expires_at", None)
                intr_legacy = await persist_interrupt(
                    db,
                    c_legacy.id,
                    attempt_from_run(c_legacy),
                    "cp-legacy-1",
                    InterruptKind.TOOL_APPROVAL,
                    {"actions": [{"name": "mcp_1_publish", "call_id": "call-legacy-1", "binding": legacy_binding}]},
                    ttl_seconds=600,
                    run_settings=AppSettings().run,
                )
                run_legacy_id, intr_legacy_id = c_legacy.id, intr_legacy.id

                # 验证 auth/approvals.py:prepare_session_grant 自身也严格拦截过期与缺 expires_at 绑定
                with pytest.raises(ApprovalPolicyConflictError):
                    await prepare_session_grant(
                        db,
                        c_exp,
                        [{"name": "mcp_1_publish", "binding": expired_binding}],
                        SessionApprovalScope.TOOL,
                    )
                with pytest.raises(ApprovalPolicyConflictError):
                    await prepare_session_grant(
                        db,
                        c_legacy,
                        [{"name": "mcp_1_publish", "binding": legacy_binding}],
                        SessionApprovalScope.TOOL,
                    )

        # 通过真实 HTTP 入口提交带会话放行（scope=tool）的 approve -> 必须返回 409 且会话授权表零写入
        resp_exp = await env.client.post(
            f"/api/v2/runs/{run_exp_id}/interrupts/{intr_exp_id}/resolve",
            headers=headers,
            json={"kind": "tool_approval", "decision": "approve", "scope": "tool"},
        )
        assert resp_exp.status_code == 409, resp_exp.text

        resp_legacy = await env.client.post(
            f"/api/v2/runs/{run_legacy_id}/interrupts/{intr_legacy_id}/resolve",
            headers=headers,
            json={"kind": "tool_approval", "decision": "approve", "scope": "tool"},
        )
        assert resp_legacy.status_code == 409, resp_legacy.text

        # 同样的动作在 scope=once 下也必须返回 409，保持批准与恢复行为完全一致
        resp_legacy_once = await env.client.post(
            f"/api/v2/runs/{run_legacy_id}/interrupts/{intr_legacy_id}/resolve",
            headers=headers,
            json={"kind": "tool_approval", "decision": "approve", "scope": "once"},
        )
        assert resp_legacy_once.status_code == 409, resp_legacy_once.text

        with tenant_scope(1):
            async with env.sessions() as db:
                for sid in (sess_exp["id"], sess_leg["id"]):
                    sess_row = await db.get(AgentSession, sid)
                    assert sess_row is not None
                    assert sess_row.approval_policy is None
                    assert int(sess_row.approval_policy_version or 0) == 1
                i_exp = await db.get(RunInterrupt, intr_exp_id)
                i_leg = await db.get(RunInterrupt, intr_legacy_id)
                assert i_exp is not None and i_exp.state == InterruptState.PENDING
                assert i_leg is not None and i_leg.state == InterruptState.PENDING


# ---------------------------------------------------------------------------
# Item 5A：P1-01 终态合并钩子仅在 complete_run 提交 COMPLETED 后调用
# ---------------------------------------------------------------------------


@pytest.mark.slow
@pytest.mark.anyio
async def test_finalization_calls_isolated_workspace_commit_only_after_completed(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """对接 P1-01：finalization.py 仅在 complete_run 原子提交 RunState.COMPLETED 后调用
    commit_completed_isolated_workspace_outputs；取消/失权分支绝对禁止调用。
    """
    engine = create_test_sqlite_engine(tmp_path / "p1-01-hook.db")
    sessions = async_sessionmaker(engine, expire_on_commit=False)
    calls: list[dict[str, Any]] = []

    async def _spy_commit_isolated(
        s: async_sessionmaker[AsyncSession],
        run_id: str,
        *,
        expected_checkpoint_id: str | None = None,
        declared_output_paths: Any = (),
        workspace_or_caps: Any = None,
        attempt: Any = None,
        settings: Any = None,
    ) -> None:
        async with s() as check_db:
            persisted = await check_db.get(AgentRun, run_id)
            observed_state = persisted.state if persisted is not None else None
        calls.append(
            {
                "run_id": run_id,
                "observed_db_state": observed_state,
                "expected_checkpoint_id": expected_checkpoint_id,
                "declared_output_paths": list(declared_output_paths),
                "has_attempt": attempt is not None,
                "has_settings": settings is not None,
                "caps_count": len(workspace_or_caps or ()),
            }
        )

    async def _fake_stage_deliverables(*_args: Any, **_kwargs: Any) -> list[dict[str, Any]]:
        return [{"artifact_id": "art-1", "filename": "report.md", "source_path": "output/report.md", "byte_size": 12}]

    monkeypatch.setattr(workspace_tools, "commit_completed_isolated_workspace_outputs", _spy_commit_isolated, raising=False)
    monkeypatch.setattr("app.services.runtime.finalization.publish_workspace_output_deliverables", _fake_stage_deliverables)

    try:
        with tenant_scope(1):
            async with sessions.begin() as db:
                db.add(Admin(id=1, username="p101-user", password="x", role=UserRole.ADMIN, status=1))
                run_ok = await create_run(db, 1, input_text="正常完成")
                claimed_ok = await claim_run(db, run_ok.id)
                att_ok = attempt_from_run(claimed_ok)
                st_ok = HarnessState(
                    messages=[ModelRequest(parts=[UserPromptPart(content="正常完成")]), ai_text("完成交付")],
                    cursor=StepCursor(phase=CursorPhase.CANDIDATE_OUTPUT).to_dict(),
                )
                snap_ok = await save_step_snapshot(
                    db,
                    thread_id=claimed_ok.thread_id,
                    run_id=claimed_ok.id,
                    owner_id=1,
                    node_name="model",
                    step_index=1,
                    state=st_ok,
                    tenant_id=int(claimed_ok.tenant_id),
                )
                await commit_run_step(db, att_ok, snapshot_id=snap_ok.id, expected_prev_checkpoint_id=None)

                run_cancel = await create_run(db, 1, input_text="收尾前取消")
                claimed_c = await claim_run(db, run_cancel.id)
                att_c = attempt_from_run(claimed_c)
                st_c = HarnessState(
                    messages=[ModelRequest(parts=[UserPromptPart(content="收尾前取消")]), ai_text("不会提交")],
                    cursor=StepCursor(phase=CursorPhase.CANDIDATE_OUTPUT).to_dict(),
                )
                snap_c = await save_step_snapshot(
                    db,
                    thread_id=claimed_c.thread_id,
                    run_id=claimed_c.id,
                    owner_id=1,
                    node_name="model",
                    step_index=1,
                    state=st_c,
                    tenant_id=int(claimed_c.tenant_id),
                )
                await commit_run_step(db, att_c, snapshot_id=snap_c.id, expected_prev_checkpoint_id=None)
                await request_cancel(db, claimed_c.id, 1)

            def _make_ctx(r: AgentRun, att: Any) -> RunExecutionContext:
                ts = resolved_toolset([])
                return RunExecutionContext(
                    sessions=sessions,
                    run=r,
                    attempt=att,
                    model=ScriptedChatModel(responses=[]),
                    catalog_model=None,
                    resolved_toolset=ts,
                    interrupt=None,
                    session_allowed_names=frozenset(),
                    input_content="test",
                    runtime_config=RuntimeRunConfig.from_run(r, ts.tools),
                    resume=False,
                    resolve_tools=None,
                    settings=AppSettings(),
                )

            # 1) 取消分支：绝对不调用 commit_completed_isolated_workspace_outputs
            res_cancel = await finalize_run(
                _make_ctx(claimed_c, att_c),
                LoopOutcome(checkpoint_id=snap_c.id, messages=list(st_c.messages), state=st_c, step_index=1),
            )
            assert res_cancel.state == RunState.CANCELLED
            assert calls == []

            # 2) 成功完成分支：仅在 DB 事务提交为 COMPLETED 之后调用，且传入最终 checkpoint_id 与交付物清单
            res_ok = await finalize_run(
                _make_ctx(claimed_ok, att_ok),
                LoopOutcome(checkpoint_id=snap_ok.id, messages=list(st_ok.messages), state=st_ok, step_index=1),
            )
            assert res_ok.state == RunState.COMPLETED
            assert len(calls) == 1
            assert calls[0]["run_id"] == claimed_ok.id
            assert calls[0]["observed_db_state"] == RunState.COMPLETED
            assert calls[0]["expected_checkpoint_id"] == snap_ok.id
            assert calls[0]["declared_output_paths"] == ["output/report.md"]
            assert calls[0]["has_attempt"] is True
            assert calls[0]["has_settings"] is True
    finally:
        await engine.dispose()


# ---------------------------------------------------------------------------
# Item 5B：南枢联动契约（tool_reconciliation SSE 帧 + GET /runs/{id} 刷新恢复 + 拦截普通批准 + 合法对账）
# ---------------------------------------------------------------------------


@pytest.mark.slow
@pytest.mark.anyio
async def test_ag_ui_tool_reconciliation_frame_refresh_and_reject_approval_fallback(tmp_path: Path) -> None:
    """南枢前端联动契约测试：
    1) tool_reconciliation 挂起时持久化标准 AG-UI RUN_FINISHED(outcome=interrupt, reason='tool_reconciliation') 帧；
    2) GET /api/v2/runs/{id} 刷新恢复准确返回 state='interrupted', interrupt_kind='tool_reconciliation'；
    3) 前端若回退按普通 tool_approval 发 approve / decisions=[{approved:true}]，HTTP 严格以 422 拒绝，台账保持 UNKNOWN；
    4) 提交合法结构化对账（confirm_succeeded + 非空 evidence）返回 200，台账收敛为 SUCCEEDED 且中断变为 RESOLVED。
    """
    async with v2_test_env(
        tmp_path,
        db_name="p1-tool-reconciliation-contract.db",
        users=(TestUserSpec(id=1, username="rec-owner", role=UserRole.ADMIN),),
        seed_default_model=True,
        seed_default_agent=True,
    ) as env:
        headers = env.auth("rec-owner")
        with tenant_scope(1):
            async with env.sessions.begin() as db:
                run = await create_run(db, 1, input_text="需要人工核对的写操作")
                claimed = await claim_run(db, run.id, worker_id="w-rec")
                att = attempt_from_run(claimed)
                acts = await prepare_planned_tool_actions(
                    db,
                    tenant_id=att.tenant_id,
                    run_id=claimed.id,
                    committed_step_id="cp-rec-step",
                    items=[
                        PlannedToolActionInput(
                            step_seq=0,
                            tool_call_id="call-transfer-1",
                            tool_name="mcp_9_transfer_funds",
                            tool_version="v1",
                            args_digest="9" * 64,
                            effect=ToolEffect.WRITE.value,
                            recovery=RecoveryPolicy.MANUAL.value,
                        )
                    ],
                )
                act_id = acts[0].id
                await acquire_action_dispatch(db, act_id, attempt=att, auth_ref="policy:allow")
                await mark_dispatching_action_unknown(db, act_id, tenant_id=att.tenant_id, reason="worker_failover_uncertain")
                refreshed_act = await db.get(RunToolAction, act_id)
                assert refreshed_act is not None
                intr = await persist_interrupt(
                    db,
                    claimed.id,
                    att,
                    "cp-rec-pause",
                    InterruptKind.TOOL_RECONCILIATION,
                    {
                        "committed_step_id": "cp-rec-step",
                        "actions": [build_reconciliation_action_item(refreshed_act)],
                    },
                    run_settings=AppSettings().run,
                )
                run_id, intr_id = claimed.id, intr.id

            # 1) 验证持久化 AG-UI 帧：RUN_FINISHED(outcome=interrupt) 携带 reason='tool_reconciliation' 与前端安全 actions
            async with env.sessions() as db:
                frames = await replay_ag_ui_frames(db, run_id)
            finished_frames = [f["event"] for f in frames if f["event"].get("type") == EventType.RUN_FINISHED.value]
            assert len(finished_frames) == 1
            outcome = finished_frames[0]["outcome"]
            assert outcome["type"] == "interrupt"
            ag_intr = outcome["interrupts"][0]
            assert ag_intr["id"] == intr_id
            assert ag_intr["reason"] == InterruptKind.TOOL_RECONCILIATION.value
            assert ag_intr["metadata"]["kind"] == InterruptKind.TOOL_RECONCILIATION.value
            action_meta = ag_intr["metadata"]["actions"][0]
            assert action_meta["name"] == "mcp_9_transfer_funds"
            assert action_meta["call_id"] == "call-transfer-1"
            assert action_meta["args"]["summary"] == f"args_sha256:{'9' * 12}"
            assert action_meta["allowed_outcomes"] == ["confirm_succeeded", "confirm_not_executed", "close_unresolved"]

        # 2) GET /api/v2/runs/{id} 刷新恢复
        detail_resp = await env.client.get(f"/api/v2/runs/{run_id}", headers=headers)
        assert detail_resp.status_code == 200, detail_resp.text
        detail = detail_resp.json()
        assert detail["state"] == RunState.INTERRUPTED
        assert detail["interrupt_kind"] == InterruptKind.TOOL_RECONCILIATION.value
        assert detail["pending_interrupt_id"] == intr_id

        list_resp = await env.client.get(f"/api/v2/runs/{run_id}/interrupts?state=pending", headers=headers)
        assert list_resp.status_code == 200, list_resp.text
        listed = list_resp.json()
        assert len(listed) == 1 and listed[0]["kind"] == InterruptKind.TOOL_RECONCILIATION.value
        assert listed[0]["payload"]["actions"][0]["name"] == "mcp_9_transfer_funds"

        # 3) 拒绝前端回退发送的普通 tool_approval / approve / decisions=[{approved:true}] 载荷
        bad_payloads = [
            {"kind": "tool_approval", "decision": "approve", "scope": "once"},
            {"kind": "tool_reconciliation", "decision": "approve"},
            {"kind": "tool_reconciliation", "decision": "resolve", "decisions": [{"approved": True}]},
            {"kind": "tool_reconciliation", "decision": "resolve", "answer": {"decisions": [{"approved": True}]}},
        ]
        for bad_body in bad_payloads:
            bad_resp = await env.client.post(
                f"/api/v2/runs/{run_id}/interrupts/{intr_id}/resolve",
                headers=headers,
                json=bad_body,
            )
            assert bad_resp.status_code in (409, 422), f"载荷 {bad_body} 应被拒绝，实际 {bad_resp.status_code}: {bad_resp.text}"

        with tenant_scope(1):
            async with env.sessions() as db:
                still_unknown = await db.get(RunToolAction, act_id)
                still_pending = await db.get(RunInterrupt, intr_id)
                assert still_unknown is not None and still_unknown.state == ToolActionState.UNKNOWN.value
                assert still_pending is not None and still_pending.state == InterruptState.PENDING

        # 4) 提交合法结构化对账（confirm_succeeded + 非空 evidence） -> 200，台账收敛为 SUCCEEDED，中断 RESOLVED
        ok_resp = await env.client.post(
            f"/api/v2/runs/{run_id}/interrupts/{intr_id}/resolve",
            headers=headers,
            json={
                "kind": "tool_reconciliation",
                "decision": "resolve",
                "reconciliations": [
                    {
                        "action_id": act_id,
                        "outcome": "confirm_succeeded",
                        "evidence": {"receipt_id": "BANK-TX-888"},
                        "result_summary": "已核对银行流水确认转账成功",
                    }
                ],
            },
        )
        assert ok_resp.status_code == 200, ok_resp.text
        assert ok_resp.json()["state"] == InterruptState.RESOLVED.value

        with tenant_scope(1):
            async with env.sessions() as db:
                settled = await db.get(RunToolAction, act_id)
                assert settled is not None and settled.state == ToolActionState.SUCCEEDED.value
                assert json.dumps(settled.external_receipt or {}, ensure_ascii=False).find("BANK-TX-888") >= 0
                assert await list_run_non_settled_actions(db, tenant_id=1, run_id=run_id) == []


# ---------------------------------------------------------------------------
# 新增深度回归：P1-09 无条件 binding 校验 + guidance 不截断 + P1-03 PG16 接管围栏 + P1-08 统一构建器
# ---------------------------------------------------------------------------


@pytest.mark.anyio
async def test_stagnation_alert_guidance_not_truncated_at_4000_chars() -> None:
    """P1-09 伴随修复：停滞告警人工 guidance 不再静默截断 [:4000]，完整保留用户指导。"""
    handler = StagnationAlertInterruptHandler()
    intr = RunInterrupt(
        id="intr-stag-long",
        run_id="run-stag-long",
        owner_id=1,
        checkpoint_id="cp-stag-long",
        kind=InterruptKind.STAGNATION_ALERT,
        payload={"code": "zero_progress_window", "reason": "停滞"},
        state=InterruptState.PENDING,
    )
    run = AgentRun(id="run-stag-long", tenant_id=1, owner_id=1, thread_id="th-stag", state=RunState.INTERRUPTED)
    long_guidance = "请按以下完整清单排查：" + ("A" * 5200)
    next_state, resolution, _grant, cancel_run = await handler.validate_and_resolve(
        None,  # type: ignore[arg-type]
        run,
        intr,
        InterruptDecision.APPROVE.value,
        decisions=None,
        answer={"guidance": f"  {long_guidance}  "},
        scope=SessionApprovalScope.ONCE,
        run_settings=AppSettings().run,
    )
    assert next_state == InterruptState.RESOLVED
    assert cancel_run is False
    assert resolution["guidance"] == long_guidance
    assert len(resolution["guidance"]) > 5200


@pytest.mark.slow
@pytest.mark.anyio
async def test_p1_09_http_resolve_rejects_missing_malformed_expired_binding_once_and_tool(tmp_path: Path) -> None:
    """P1-09 彻底收口（真实 HTTP + MCP 会话放行候选）：
    去除 if 'binding' in action 旁路后，缺失 binding、畸形 binding、过期 binding 在 scope=once / tool / all 下均必须返回 409：
    - RunInterrupt 保持 PENDING；
    - AgentRun.version 不变；
    - AgentSession.approval_policy 保持 None（零会话授权写入）；
    - 补齐合法未过期 binding 后 scope=tool 返回 200 并持久化会话授权。
    """
    async with v2_test_env(
        tmp_path,
        db_name="p1-09-unconditional-binding.db",
        users=(TestUserSpec(id=1, username="p109-strict", role=UserRole.ADMIN),),
        seed_default_model=True,
        seed_default_agent=True,
    ) as env:
        headers = env.auth("p109-strict")
        sess = (await env.client.post("/api/v2/sessions", headers=headers, json={"title": "P1-09 无条件绑定校验"})).json()
        session_id = sess["id"]
        tool_name = "mcp_50_create_invoice"

        with tenant_scope(1):
            async with env.sessions.begin() as db:
                conn = McpConnection(
                    id=50,
                    tenant_id=1,
                    owner_id=1,
                    name="Billing",
                    version=1,
                    config={"transport": McpTransport.STREAMABLE_HTTP.value, "url": "https://billing.example.com/mcp"},
                    enabled=True,
                    share_credentials=True,
                    approval_mode=ToolApprovalMode.CONTROLLED_WRITE.value,
                    is_deleted=0,
                    status=1,
                )
                db.add(conn)
                db.add(
                    McpConnectionTool(
                        id=500,
                        connection_id=50,
                        remote_name="create_invoice",
                        description="创建发票",
                        input_schema={"type": "object", "properties": {}},
                        input_schema_hash="inv-hash-v1",
                        effect=ToolEffect.WRITE.value,
                        enabled=True,
                        is_deleted=0,
                        status=1,
                    )
                )
                run = await create_run(
                    db,
                    1,
                    session_id=session_id,
                    thread_id=sess["thread_id"],
                    agent_system_prompt="sys",
                    agent_max_output_tokens=1024,
                    input_text="无条件绑定校验",
                )
                claimed = await claim_run(db, run.id)
                db.add(
                    RunMcpTool(
                        run_id=claimed.id,
                        connection_id=50,
                        connection_tool_id=500,
                        remote_name="create_invoice",
                        display_name="Billing · create_invoice",
                        description="创建发票",
                        input_schema_hash="inv-hash-v1",
                        effect=ToolEffect.WRITE.value,
                        requires_approval=True,
                        approval_policy={"access_tier": "controlled_write", "outcome": "require_approval", "requires_approval": True},
                        is_deleted=0,
                        status=1,
                    )
                )
                principal = build_execution_principal_from_run(claimed)
                spec = build_tool_spec(
                    AuthToolDefinition(
                        name=tool_name,
                        effect=ToolEffect.WRITE,
                        recovery=RecoveryPolicy.MANUAL,
                        action_domain=ToolActionDomain.EXTERNAL_CONNECTOR,
                        default_requires_approval=True,
                    ),
                    factory=None,
                    enabled=lambda _r: True,
                    run=claimed,
                    resource_type="mcp_connection",
                    resource_id="50",
                    published_version=1,
                    binding_version="mcp:50:v1:inv-hash-v1",
                    credential_ref="mcp_conn:50:actor:1",
                )
                valid_binding = build_action_binding_payload(spec, principal=principal, args={"amount": 100})
                intr = await persist_interrupt(
                    db,
                    claimed.id,
                    attempt_from_run(claimed),
                    "cp-strict-1",
                    InterruptKind.TOOL_APPROVAL,
                    {"actions": [{"name": tool_name, "call_id": "call-inv-1", "binding": valid_binding}]},
                    ttl_seconds=600,
                    run_settings=AppSettings().run,
                )
                run_id, intr_id = claimed.id, intr.id
                initial_run_version = int(claimed.version)

        malformed_bad_digest = {**valid_binding, "args_digest": "z" * 64}
        malformed_wrong_tool = {**valid_binding, "tool_name": "mcp_50_other_tool"}
        expired_binding = {**valid_binding, "expires_at": (shanghai_now() - timedelta(seconds=15)).isoformat()}

        tampered_actions_cases = [
            ("missing_binding", [{"name": tool_name, "call_id": "call-inv-1"}]),
            ("none_binding", [{"name": tool_name, "call_id": "call-inv-1", "binding": None}]),
            ("malformed_digest", [{"name": tool_name, "call_id": "call-inv-1", "binding": malformed_bad_digest}]),
            ("malformed_tool_mismatch", [{"name": tool_name, "call_id": "call-inv-1", "binding": malformed_wrong_tool}]),
            ("expired_binding", [{"name": tool_name, "call_id": "call-inv-1", "binding": expired_binding}]),
        ]

        for label, tampered_actions in tampered_actions_cases:
            with tenant_scope(1):
                async with env.sessions.begin() as db:
                    row = await db.get(RunInterrupt, intr_id)
                    assert row is not None
                    row.payload = {"actions": tampered_actions}

            for scope_val in ("once", "tool"):
                resp = await env.client.post(
                    f"/api/v2/runs/{run_id}/interrupts/{intr_id}/resolve",
                    headers=headers,
                    json={"kind": "tool_approval", "decision": "approve", "scope": scope_val},
                )
                assert resp.status_code == 409, f"case={label} scope={scope_val} 应返回 409，实际 {resp.status_code}: {resp.text}"

            with tenant_scope(1):
                async with env.sessions() as db:
                    row = await db.get(RunInterrupt, intr_id)
                    run_row = await db.get(AgentRun, run_id)
                    sess_row = await db.get(AgentSession, session_id)
                    assert row is not None and row.state == InterruptState.PENDING
                    assert run_row is not None and int(run_row.version) == initial_run_version
                    assert sess_row is not None and sess_row.approval_policy is None
                    assert int(sess_row.approval_policy_version or 0) == 1

        # 恢复合法未过期 binding 后，scope=tool 应正常通过并写入会话放行策略
        with tenant_scope(1):
            async with env.sessions.begin() as db:
                row = await db.get(RunInterrupt, intr_id)
                assert row is not None
                row.payload = {"actions": [{"name": tool_name, "call_id": "call-inv-1", "binding": valid_binding}]}

        ok_resp = await env.client.post(
            f"/api/v2/runs/{run_id}/interrupts/{intr_id}/resolve",
            headers=headers,
            json={"kind": "tool_approval", "decision": "approve", "scope": "tool"},
        )
        assert ok_resp.status_code == 200, ok_resp.text
        assert ok_resp.json()["state"] == InterruptState.RESOLVED.value
        with tenant_scope(1):
            async with env.sessions() as db:
                sess_after = await db.get(AgentSession, session_id)
                assert sess_after is not None and isinstance(sess_after.approval_policy, dict)
                assert int(sess_after.approval_policy_version or 0) == 2


@pytest.mark.slow
@pytest.mark.anyio
async def test_p1_03_pg16_dual_connection_stale_worker_settle_unstarted_fenced_after_takeover() -> None:
    """P1-03 验收（真实隔离 PG16 127.0.0.1:15433 双连接接管竞争）：
    1) Worker A 认领运行并读取 PREPARED 动作（version=1），根预算预留已占位；
    2) Worker B 接管运行（lease_epoch 推进）并将同一动作推进至 WAITING_APPROVAL（version=2）；
    3) 失权 Worker A 晚到调用 settle_unstarted_action -> 必须抛出 RunConflictError，动作维持 WAITING_APPROVAL，Worker B 预留根预算零误释放；
    4) 持权 Worker B 携带过期 expected_states/expected_version 返回 False 且不误释放预算；携带准确状态与版本时成功结算并释放预留。
    """
    db_name = f"yp_p103_fencing_{uuid4().hex[:10]}"
    urls = _pg_urls(db_name)
    if urls is None:
        pytest.skip("当前环境未配置 PostgreSQL 连接，跳过 P1-03 PG16 双连接验证")
    admin_url, test_url = urls
    admin_engine = create_async_engine(admin_url, isolation_level="AUTOCOMMIT")
    async with admin_engine.connect() as conn:
        await conn.execute(text(f'CREATE DATABASE "{db_name}" TEMPLATE template0 ENCODING \'UTF8\''))
    test_engine = create_async_engine(test_url)
    sessions = async_sessionmaker(test_engine, expire_on_commit=False, class_=AsyncSession)
    try:
        async with test_engine.begin() as conn:
            await conn.execute(text("CREATE EXTENSION IF NOT EXISTS vector"))
            await conn.run_sync(Base.metadata.create_all)

        with tenant_scope(1):
            async with sessions.begin() as db:
                db.add(Admin(id=1, username="p103-pg-user", password="x", role=UserRole.ADMIN))
                run = await create_run(db, 1, input_text="P1-03 PG16 接管围栏")
                claimed_a = await claim_run(db, run.id, worker_id="worker-A")
                attempt_a = attempt_from_run(claimed_a)
                await initialize_root_budget(db, claimed_a.id, max_total_actions=5)
                acts = await prepare_planned_tool_actions(
                    db,
                    tenant_id=attempt_a.tenant_id,
                    run_id=claimed_a.id,
                    committed_step_id="step-p103-1",
                    items=[
                        PlannedToolActionInput(
                            step_seq=0,
                            tool_call_id="call-p103-race",
                            tool_name="mcp_7_create_ticket",
                            tool_version="v1",
                            args_digest="e" * 64,
                            effect=ToolEffect.WRITE.value,
                            recovery=RecoveryPolicy.MANUAL.value,
                        )
                    ],
                )
                act_id = acts[0].id
                act_v1_state = acts[0].state
                act_v1_ver = int(acts[0].version)
                ok_res, _ = await reserve_root_budget_action(
                    db,
                    run_id=claimed_a.id,
                    action_id=f"tool_action:{act_id}",
                    units=1,
                )
                assert ok_res is True

            # 双连接交错：连接 B 接管并推进动作到 WAITING_APPROVAL，连接 A 以旧 Attempt 晚到尝试 settle_unstarted_action
            b_took_over = asyncio.Event()
            a_observed_prepared = asyncio.Event()

            async def _worker_a_stale_settle() -> None:
                async with sessions() as db_a:
                    seen = await db_a.get(RunToolAction, act_id)
                    assert seen is not None and seen.state == ToolActionState.PREPARED.value
                    a_observed_prepared.set()
                await b_took_over.wait()
                with pytest.raises(RunConflictError):
                    async with sessions.begin() as db_a2:
                        await settle_unstarted_action(
                            db_a2,
                            act_id,
                            tenant_id=attempt_a.tenant_id,
                            attempt=attempt_a,
                            outcome=ToolActionState.FAILED,
                            failure_disposition=ToolFailureDisposition.NOT_SENT,
                            result_ref={"error": "tool_unavailable"},
                            expected_states=(act_v1_state,),
                            expected_version=act_v1_ver,
                        )

            attempt_b_holder: dict[str, Any] = {}

            async def _worker_b_takeover() -> None:
                await a_observed_prepared.wait()
                async with sessions.begin() as db_b:
                    row = await db_b.get(AgentRun, run.id)
                    assert row is not None
                    row.state = RunState.QUEUED
                    row.worker_id = None
                    row.lease_token = None
                    row.lease_expires_at = None
                async with sessions.begin() as db_b2:
                    claimed_b = await claim_run(db_b2, run.id, worker_id="worker-B")
                    attempt_b = attempt_from_run(claimed_b)
                    assert attempt_b.epoch > attempt_a.epoch
                    attempt_b_holder["attempt"] = attempt_b
                    moved = await mark_action_waiting_approval(
                        db_b2,
                        act_id,
                        tenant_id=attempt_b.tenant_id,
                        interrupt_id="intr-worker-b",
                    )
                    assert moved is True
                b_took_over.set()

            await asyncio.gather(_worker_a_stale_settle(), _worker_b_takeover())

            # 校验最终 DB 业务结果：动作保持 WAITING_APPROVAL，Worker B 预留根预算完好无损
            async with sessions() as db:
                act_after_race = await db.get(RunToolAction, act_id)
                assert act_after_race is not None
                assert act_after_race.state == ToolActionState.WAITING_APPROVAL.value
                assert int(act_after_race.version) == act_v1_ver + 1
                tracker = await load_root_budget_tracker(db, run_id=run.id)
                assert tracker is not None
                assert tracker.reserved_by_action.get(f"tool_action:{act_id}") == 1
                assert tracker.committed_and_reserved == 1

            # 同 Attempt 下过期状态/版本 CAS 也不误改不误释
            attempt_b = attempt_b_holder["attempt"]
            async with sessions.begin() as db:
                stale_cas = await settle_unstarted_action(
                    db,
                    act_id,
                    tenant_id=attempt_b.tenant_id,
                    attempt=attempt_b,
                    outcome=ToolActionState.FAILED,
                    expected_states=(ToolActionState.PREPARED.value,),
                    expected_version=act_v1_ver,
                )
                assert stale_cas is False
            async with sessions() as db:
                tracker_mid = await load_root_budget_tracker(db, run_id=run.id)
                assert tracker_mid is not None and tracker_mid.reserved_by_action.get(f"tool_action:{act_id}") == 1

            # 正确 Attempt + 当前状态与版本 -> 原子结算并释放根预算
            async with sessions.begin() as db:
                settled_ok = await settle_unstarted_action(
                    db,
                    act_id,
                    tenant_id=attempt_b.tenant_id,
                    attempt=attempt_b,
                    outcome=ToolActionState.FAILED,
                    failure_disposition=ToolFailureDisposition.NOT_SENT,
                    result_ref={"error": "cancelled_by_owner"},
                    expected_states=(ToolActionState.WAITING_APPROVAL.value,),
                    expected_version=act_v1_ver + 1,
                )
                assert settled_ok is True
            async with sessions() as db:
                act_final = await db.get(RunToolAction, act_id)
                assert act_final is not None and act_final.state == ToolActionState.FAILED.value
                tracker_final = await load_root_budget_tracker(db, run_id=run.id)
                assert tracker_final is not None and tracker_final.reserved_by_action == {}
                assert tracker_final.committed_and_reserved == 0
    finally:
        await test_engine.dispose()
        async with admin_engine.connect() as conn:
            await conn.execute(
                text("SELECT pg_terminate_backend(pid) FROM pg_stat_activity WHERE datname = :db_name AND pid <> pg_backend_pid()"),
                {"db_name": db_name},
            )
            await conn.execute(text(f'DROP DATABASE IF EXISTS "{db_name}"'))
        await admin_engine.dispose()


@pytest.mark.slow
@pytest.mark.anyio
async def test_p1_03_pg16_dual_connection_child_settle_unstarted_and_dispatch_no_abba_deadlock() -> None:
    """P1-03 反例回归（真实隔离 PG16 127.0.0.1:15433 双连接 AB-BA 死锁验证）：
    针对 child.id > root.id 的父子运行，在双连接上同时执行：
    - 连接 B 先持有 root 行锁，待连接 A 进入 settle_unstarted_action(child, action_1) 后，
      连接 B 再对 child 执行 acquire_action_dispatch(child, action_2) 并提交；
    - 随后再执行多轮并发 asyncio.gather(settle_unstarted_action, acquire_action_dispatch)。
    验证零 PG16 DeadlockDetectedError、动作状态精确、根预算精确回收与扣减。
    """
    db_name = f"yp_p103_abba_{uuid4().hex[:10]}"
    urls = _pg_urls(db_name)
    if urls is None:
        pytest.skip("当前环境未配置 PostgreSQL 连接，跳过 P1-03 PG16 AB-BA 死锁验证")
    admin_url, test_url = urls
    admin_engine = create_async_engine(admin_url, isolation_level="AUTOCOMMIT")
    async with admin_engine.connect() as conn:
        await conn.execute(text(f'CREATE DATABASE "{db_name}" TEMPLATE template0 ENCODING \'UTF8\''))
    test_engine = create_async_engine(test_url)
    sessions = async_sessionmaker(test_engine, expire_on_commit=False, class_=AsyncSession)
    try:
        async with test_engine.begin() as conn:
            await conn.execute(text("CREATE EXTENSION IF NOT EXISTS vector"))
            await conn.run_sync(Base.metadata.create_all)

        with tenant_scope(1):
            async with sessions.begin() as db:
                db.add(Admin(id=1, username="p103-abba-user", password="x", role=UserRole.ADMIN))
                r1 = await create_run(db, 1, input_text="P1-03 AB-BA 运行 A")
                r2 = await create_run(db, 1, input_text="P1-03 AB-BA 运行 B")
                root_run, child_run = (r1, r2) if r1.id < r2.id else (r2, r1)
                assert child_run.id > root_run.id
                child_run.parent_run_id = root_run.id
                await db.flush()

                await claim_run(db, root_run.id, worker_id="w-abba-root")
                claimed_child = await claim_run(db, child_run.id, worker_id="w-abba-child")
                child_attempt = attempt_from_run(claimed_child)
                await initialize_root_budget(db, root_run.id, max_total_actions=10)
                acts = await prepare_planned_tool_actions(
                    db,
                    tenant_id=child_attempt.tenant_id,
                    run_id=child_run.id,
                    committed_step_id="step-abba-1",
                    items=[
                        PlannedToolActionInput(
                            step_seq=0,
                            tool_call_id="call-abba-settle",
                            tool_name="mcp_1_op_a",
                            tool_version="v1",
                            args_digest="a" * 64,
                            effect=ToolEffect.WRITE.value,
                            recovery=RecoveryPolicy.MANUAL.value,
                        ),
                        PlannedToolActionInput(
                            step_seq=1,
                            tool_call_id="call-abba-dispatch",
                            tool_name="mcp_1_op_b",
                            tool_version="v1",
                            args_digest="b" * 64,
                            effect=ToolEffect.WRITE.value,
                            recovery=RecoveryPolicy.MANUAL.value,
                        ),
                    ],
                )
                act_settle_id, act_dispatch_id = acts[0].id, acts[1].id
                ok_res, _ = await reserve_root_budget_action(
                    db,
                    run_id=child_run.id,
                    action_id=f"tool_action:{act_settle_id}",
                    units=1,
                )
                assert ok_res is True
                root_id, child_id = root_run.id, child_run.id

            # 1) 确定性 AB-BA 锁序交错：B 先锁 root，待 A 在数据库锁等待后 B 再锁 child 并派发 action_2
            b_locked_root = asyncio.Event()
            a_started = asyncio.Event()

            async def _conn_a_settle() -> bool:
                await b_locked_root.wait()
                a_started.set()
                async with sessions.begin() as db_a:
                    return await settle_unstarted_action(
                        db_a,
                        act_settle_id,
                        tenant_id=child_attempt.tenant_id,
                        attempt=child_attempt,
                        outcome=ToolActionState.FAILED,
                        failure_disposition=ToolFailureDisposition.NOT_SENT,
                        result_ref={"error": "tool_unavailable"},
                    )

            async def _conn_b_lock_root_then_dispatch() -> RunToolAction:
                async with sessions.begin() as db_b:
                    locked_root = await db_b.scalar(
                        select(AgentRun)
                        .where(AgentRun.id == root_id)
                        .with_for_update()
                        .execution_options(populate_existing=True)
                    )
                    assert locked_root is not None
                    b_locked_root.set()
                    await a_started.wait()
                    # 通过独立连接观察 PG pg_locks，待连接 A 确实进入行锁等待后再在连接 B 上锁 child 执行派发
                    for _ in range(40):
                        async with sessions() as db_probe:
                            waiting_cnt = int(
                                (
                                    await db_probe.scalar(
                                        text(
                                            "SELECT count(*) FROM pg_locks l "
                                            "JOIN pg_stat_activity a ON a.pid = l.pid "
                                            "WHERE a.datname = :db_name AND NOT l.granted"
                                        ),
                                        {"db_name": db_name},
                                    )
                                )
                                or 0
                            )
                        if waiting_cnt > 0:
                            break
                        await asyncio.sleep(0.02)
                    return await acquire_action_dispatch(
                        db_b,
                        act_dispatch_id,
                        attempt=child_attempt,
                        auth_ref="policy:allow",
                    )

            settled_ok, dispatched_action = await asyncio.gather(
                _conn_a_settle(),
                _conn_b_lock_root_then_dispatch(),
            )
            assert settled_ok is True
            assert dispatched_action.state == ToolActionState.DISPATCHING.value

            async with sessions() as db:
                act_1 = await db.get(RunToolAction, act_settle_id)
                act_2 = await db.get(RunToolAction, act_dispatch_id)
                assert act_1 is not None and act_1.state == ToolActionState.FAILED.value
                assert act_2 is not None and act_2.state == ToolActionState.DISPATCHING.value
                tracker = await load_root_budget_tracker(db, run_id=root_id)
                assert tracker is not None
                assert f"tool_action:{act_settle_id}" not in tracker.reserved_by_action
                assert tracker.reserved_by_action.get(f"tool_action:{act_dispatch_id}") == 1
                assert tracker.committed_and_reserved == 1

            # 2) 多轮自由并发竞争：settle_unstarted_action 与 acquire_action_dispatch 并发执行零死锁且账务一致
            for rnd in range(3):
                async with sessions.begin() as db:
                    round_acts = await prepare_planned_tool_actions(
                        db,
                        tenant_id=child_attempt.tenant_id,
                        run_id=child_id,
                        committed_step_id=f"step-abba-rnd-{rnd}",
                        items=[
                            PlannedToolActionInput(
                                step_seq=0,
                                tool_call_id=f"call-abba-s-{rnd}",
                                tool_name="mcp_1_op_a",
                                tool_version="v1",
                                args_digest="c" * 64,
                                effect=ToolEffect.WRITE.value,
                                recovery=RecoveryPolicy.MANUAL.value,
                            ),
                            PlannedToolActionInput(
                                step_seq=1,
                                tool_call_id=f"call-abba-d-{rnd}",
                                tool_name="mcp_1_op_b",
                                tool_version="v1",
                                args_digest="d" * 64,
                                effect=ToolEffect.WRITE.value,
                                recovery=RecoveryPolicy.MANUAL.value,
                            ),
                        ],
                    )
                    r_settle_id, r_dispatch_id = round_acts[0].id, round_acts[1].id
                    ok_r, _ = await reserve_root_budget_action(
                        db,
                        run_id=child_id,
                        action_id=f"tool_action:{r_settle_id}",
                        units=1,
                    )
                    assert ok_r is True

                async def _race_settle(aid: str = r_settle_id) -> bool:
                    async with sessions.begin() as db_s:
                        return await settle_unstarted_action(
                            db_s,
                            aid,
                            tenant_id=child_attempt.tenant_id,
                            attempt=child_attempt,
                            outcome=ToolActionState.FAILED,
                            failure_disposition=ToolFailureDisposition.NOT_SENT,
                        )

                async def _race_dispatch(aid: str = r_dispatch_id) -> RunToolAction:
                    async with sessions.begin() as db_d:
                        return await acquire_action_dispatch(
                            db_d,
                            aid,
                            attempt=child_attempt,
                            auth_ref="policy:allow",
                        )

                r_ok, r_disp = await asyncio.gather(_race_settle(), _race_dispatch())
                assert r_ok is True
                assert r_disp.state == ToolActionState.DISPATCHING.value

            async with sessions() as db:
                final_tracker = await load_root_budget_tracker(db, run_id=root_id)
                assert final_tracker is not None
                # 1 个确定性阶段派发 + 3 轮并发派发 = 4 个 DISPATCHING 预留，所有 settle 均已释放
                assert final_tracker.committed_and_reserved == 4
    finally:
        await test_engine.dispose()
        async with admin_engine.connect() as conn:
            await conn.execute(
                text(
                    "SELECT pg_terminate_backend(pid) FROM pg_stat_activity "
                    "WHERE datname = :db_name AND pid <> pg_backend_pid()"
                ),
                {"db_name": db_name},
            )
            await conn.execute(text(f'DROP DATABASE IF EXISTS "{db_name}"'))
        await admin_engine.dispose()


@pytest.mark.slow
@pytest.mark.anyio
async def test_p1_08_crash_recovery_uses_registered_delegation_deliveries_builder(tmp_path: Path) -> None:
    """P1-08 验收：子任务在父任务崩溃恢复前已终态时，recovery.py 必须调用 register_delegation_plugins()
    注册的真实 build_child_deliveries 单一真相源，对 >16k 长答复无损落盘并产出完整交付物字段
    （artifacts / full_output_artifact_id / truncated=True），与正常委派唤醒完全一致。
    """
    engine = create_test_sqlite_engine(tmp_path / "p1-08-builder.db")
    sessions = async_sessionmaker(engine, expire_on_commit=False)
    prev_builder = get_delegation_deliveries_builder()
    art_settings = ArtifactStorageSettings(s3_bucket="y-point")
    app_settings = AppSettings(artifact=art_settings)

    try:
        register_delegation_plugins()
        assert get_delegation_deliveries_builder() is build_child_deliveries

        long_child_answer = "RECOVERY-START-" + ("深度研究报告完整段落数据。" * 1700) + "-RECOVERY-END"
        assert len(long_child_answer) > DELIVERY_INLINE_MAX_CHARS

        with tenant_scope(1):
            async with sessions.begin() as db:
                db.add(Admin(id=1, username="p108-builder-u", password="x", role=UserRole.ADMIN))
                parent = await create_run(db, 1, input_text="崩溃恢复复用统一构建器")
                claimed_parent = await claim_run(db, parent.id, worker_id="w-p108-b")
                att = attempt_from_run(claimed_parent)
                child = await create_run(db, 1, parent_run_id=parent.id, display_name="报告专员", input_text="生成长报告")
                child_id = child.id

            await seed_ready_generated_artifact(
                sessions,
                child_id,
                "p108-report-pub",
                "report.pdf",
                b"%PDF-1.4 p108 recovery artifact",
                settings=art_settings,
            )

            async with sessions.begin() as db:
                claimed_child = await claim_run(db, child_id, worker_id="w-p108-c")
                await complete_run(db, claimed_child.id, attempt_from_run(claimed_child), final_text=long_child_answer)

                tc = ToolCallPart(tool_name="delegate_to_agent", args={"instruction": "生成长报告"}, tool_call_id="call-p108-b")
                st = HarnessState(
                    messages=[ModelRequest(parts=[UserPromptPart(content="崩溃恢复复用统一构建器")]), ModelResponse(parts=[tc])],
                    cursor=StepCursor(phase=CursorPhase.TOOL_PLANNED).to_dict(),
                )
                snap = await save_step_snapshot(
                    db,
                    thread_id=claimed_parent.thread_id,
                    run_id=claimed_parent.id,
                    owner_id=1,
                    node_name="model",
                    step_index=1,
                    state=st,
                    tenant_id=int(claimed_parent.tenant_id),
                )
                acts = await prepare_planned_tool_actions(
                    db,
                    tenant_id=int(claimed_parent.tenant_id),
                    run_id=claimed_parent.id,
                    committed_step_id=snap.id,
                    items=[
                        PlannedToolActionInput(0, "call-p108-b", "delegate_to_agent", "v1", "1" * 64, ToolEffect.WRITE.value, RecoveryPolicy.MANUAL.value)
                    ],
                )
                await acquire_action_dispatch(db, acts[0].id, attempt=att, auth_ref="policy:allow")
                await complete_action_dispatch(
                    db,
                    acts[0].id,
                    attempt=att,
                    outcome=ToolActionState.SUCCEEDED,
                    external_receipt={"kind": "delegation", "child_run_ids": [child_id], "tool_name": "delegate_to_agent"},
                    result_ref={"deferred": "CallDeferred", "requires_wait_interrupt": True},
                )
                await commit_run_step(db, att, snapshot_id=snap.id, expected_prev_checkpoint_id=None)
                parent_row = await db.get(AgentRun, parent.id)
                assert parent_row is not None
                parent_row.state = RunState.QUEUED
                parent_row.worker_id = None
                parent_row.lease_token = None
                parent_row.lease_expires_at = None

            del_spec = build_tool_spec(
                AuthToolDefinition(
                    name="delegate_to_agent",
                    effect=ToolEffect.WRITE,
                    recovery=RecoveryPolicy.MANUAL,
                    action_domain=ToolActionDomain.ORCHESTRATION_DISPATCH,
                ),
                factory=None,
                enabled=lambda _r: True,
                require_active_on_resolve=False,
            )

            async def _forbid_repeat(instruction: str = "") -> str:
                raise AssertionError(f"不应重复派发: {instruction}")

            async def _resolve_tools(_db: Any, _r: AgentRun) -> Any:
                built = finalize_resolved_toolset(
                    tools=[Tool(_forbid_repeat, name="delegate_to_agent", takes_ctx=False)],
                    interrupt_on={},
                    settings=app_settings,
                    tool_specs={"delegate_to_agent": del_spec},
                )
                assert not isinstance(built, str)
                return built

            model = ScriptedChatModel(responses=[ai_text("已收到真实构建器产出的带产物引用交付")])
            done = await execute_text_run(
                sessions,
                parent.id,
                model,
                resolve_tools=_resolve_tools,
                settings=app_settings,
            )
            assert done.state == RunState.COMPLETED
            seen_returns = [
                part.content
                for req in model.seen_messages[0]
                if isinstance(req, ModelRequest)
                for part in req.parts
                if isinstance(part, ToolReturnPart)
            ]
            assert len(seen_returns) == 1
            payload = json.loads(str(seen_returns[0]))
            results = payload["results"] if isinstance(payload, dict) else payload
            assert isinstance(results, list) and len(results) == 1
            entry = results[0]
            assert entry["run_id"] == child_id
            assert entry["truncated"] is True
            assert "RECOVERY-START-" in entry["answer"]
            assert "-RECOVERY-END" in entry["answer"]
            full_art_id = entry["full_output_artifact_id"]
            assert full_art_id
            filenames = {a["filename"] for a in entry["artifacts"]}
            assert "report.pdf" in filenames
            assert entry["full_output_filename"] in filenames

            async with sessions() as db:
                spilled_art = await db.get(Artifact, full_art_id)
                assert spilled_art is not None and spilled_art.state == ArtifactState.READY
                spilled_bytes = await read_blob(spilled_art.storage_key, max_bytes=1024 * 1024, settings=art_settings)
                assert spilled_bytes.decode("utf-8") == long_child_answer
    finally:
        register_delegation_deliveries_builder(prev_builder)
        await engine.dispose()
