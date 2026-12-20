# -*- coding: utf-8 -*-
"""回归验证 Issue #49：取消根任务树默认 200 次动作硬上限、显式配额并发守卫、耗尽停机防空转与存量来源核对。"""

import asyncio
from pathlib import Path
from uuid import uuid4

import pytest
from pydantic import ValidationError
from pydantic_ai.messages import ModelResponse, TextPart, ToolReturnPart
from sqlalchemy import select
from sqlalchemy.ext.asyncio import async_sessionmaker

from app.core.concurrency import (
    ACTION_LIMIT_SOURCE_EXPLICIT,
    ACTION_LIMIT_SOURCE_LEGACY_UNKNOWN,
    ACTION_LIMIT_SOURCE_UNLIMITED,
    RootUsageBudgetTracker,
)
from app.core.config import BaseConfig
from app.core.enums.common import UserRole
from app.core.enums.run import RunExecutionMode, RunRuntimeFailureReason, RunState, RunTriggerSource, ToolActionState
from app.core.execution import RootBudgetExceededError
from app.core.settings import AppSettings, RunRuntimeSettings
from app.core.tenant import tenant_scope
from app.models.agent import AgentConfig
from app.models.auth import Admin, AuditEvent
from app.models.base import shanghai_now
from app.models.run import AgentRun
from app.models.session import AgentSession
from app.services.harness.decisions import (
    DecisionPolicy,
    LoopOutcome,
    extract_root_budget_rejection_status,
)
from app.services.harness.state import HarnessState, RuntimeRunConfig
from app.services.runtime.attempts import (
    ROOT_BUDGET_ACTION_LIMIT_RECONCILED_ACTION,
    claim_run,
    initialize_root_budget,
    inspect_root_budget_ledger_migration_status,
    load_root_budget_tracker,
    reconcile_legacy_action_budget_limit,
    release_root_budget_action,
    reserve_root_budget_action,
    settle_root_budget_action,
    transfer_root_budget_reservations,
)
from app.services.runtime.finalization import EXECUTION_EXCEPTION_POLICIES, finalize_run
from app.services.runtime.lifecycle import attempt_from_run, create_run
from app.services.runtime.queries import load_run_ops_diagnostics
from app.services.runtime.steps import RunExecutionContext, commit_run_step, save_step_snapshot
from app.services.sessions.delegation import build_child_deliveries
from tests.support.models import ScriptedChatModel, resolved_toolset
from tests.support.v2 import create_test_sqlite_engine


def test_issue49_config_priority_and_fail_closed_validation() -> None:
    """验证缺省不限、优先级（create_run > RUN_ROOT > RUN_DEFAULT > None）及非法配置 fail-closed 拒止。"""
    default_cfg = BaseConfig(
        RUN_DEFAULT_ROOT_MAX_TOTAL_ACTIONS="",
        RUN_ROOT_MAX_TOTAL_ACTIONS="",
    )
    assert default_cfg.RUN_DEFAULT_ROOT_MAX_TOTAL_ACTIONS is None
    assert default_cfg.RUN_ROOT_MAX_TOTAL_ACTIONS is None
    rs_default = default_cfg.to_run_runtime_settings()
    assert rs_default.default_root_max_total_actions is None
    assert rs_default.root_max_total_actions is None

    # 仅设 legacy RUN_DEFAULT 时生效；同时设 RUN_ROOT 时 RUN_ROOT 优先
    cfg_legacy = BaseConfig(RUN_DEFAULT_ROOT_MAX_TOTAL_ACTIONS=150, RUN_ROOT_MAX_TOTAL_ACTIONS=None)
    assert cfg_legacy.to_run_runtime_settings().default_root_max_total_actions == 150
    cfg_both = BaseConfig(RUN_DEFAULT_ROOT_MAX_TOTAL_ACTIONS=150, RUN_ROOT_MAX_TOTAL_ACTIONS=300)
    assert cfg_both.to_run_runtime_settings().root_max_total_actions == 300

    # 无效配置必须报错，绝不静默放宽为不限
    for bad in (0, -1, 100_001, "abc"):
        with pytest.raises((ValidationError, ValueError)):
            BaseConfig(RUN_ROOT_MAX_TOTAL_ACTIONS=bad)
    for bad_rs in (0, -5, True, 100_001):
        with pytest.raises(ValueError):
            RunRuntimeSettings(root_max_total_actions=bad_rs)  # type: ignore[arg-type]

    # 反序列化缺失或矛盾 max_total_actions 时 fail-closed
    with pytest.raises(ValueError):
        RootUsageBudgetTracker.from_dict({"v": 4, "settled_actions": 10})
    with pytest.raises(ValueError):
        RootUsageBudgetTracker.from_dict({"v": 4, "max_total_actions": 0})
    with pytest.raises(ValueError):
        RootUsageBudgetTracker.from_dict({"v": 4, "max_total_actions": False})
    with pytest.raises(ValueError):
        RootUsageBudgetTracker.from_dict(
            {"v": 4, "max_total_actions": None, "max_total_actions_source": ACTION_LIMIT_SOURCE_EXPLICIT}
        )


@pytest.mark.anyio
async def test_issue49_default_unlimited_11_subagents_exceed_200_actions_with_full_accounting(
    tmp_path: Path,
) -> None:
    """复现 11 个子 Agent 累计超过 200 次动作：默认不设限可持续预留/结算/去重，诊断区分 None 与 0。"""
    engine = create_test_sqlite_engine(tmp_path / "issue49_unlimited.db")
    sessions = async_sessionmaker(engine, expire_on_commit=False)
    try:
        async with sessions.begin() as db:
            with tenant_scope(1):
                db.add(Admin(id=1, username="u", password="x", role=UserRole.ADMIN))
                db.add(AgentConfig(id=1, owner_id=1, name="agent", default_model_id=1))
                db.add(AgentSession(id="s-49", owner_id=1, agent_id=1, thread_id="t-49", title="49"))
                root = await create_run(
                    db,
                    1,
                    session_id="s-49",
                    thread_id="t-49",
                    model_id=1,
                    input_text="11 subagents long task",
                    request_key=f"r49-{uuid4().hex}",
                    agent_system_prompt="",
                    agent_max_output_tokens=None,
                )
                assert root.root_budget_state is not None
                assert root.root_budget_state["max_total_actions"] is None
                assert root.root_budget_state["max_total_actions_source"] == ACTION_LIMIT_SOURCE_UNLIMITED
                children = []
                for idx in range(11):
                    c = await create_run(
                        db,
                        1,
                        session_id="s-49",
                        parent_run_id=root.id,
                        model_id=1,
                        input_text=f"child-{idx}",
                        request_key=f"c49-{idx}-{uuid4().hex}",
                        trigger_source=RunTriggerSource.DELEGATION.value,
                        execution_mode=RunExecutionMode.BACKGROUND.value,
                    )
                    children.append(c)

        # 11 次子代理派生 + 205 次工具动作 = 216 次已结算动作（严格超过旧 200 硬上限）
        async with sessions.begin() as db:
            with tenant_scope(1):
                for c in children:
                    ok, _ = await reserve_root_budget_action(db, run_id=root.id, action_id=f"subagent:{c.id}", units=1)
                    assert ok is True
                    await settle_root_budget_action(db, run_id=root.id, action_id=f"subagent:{c.id}", actual_units=1)
                for seq in range(1, 206):
                    cid = children[seq % len(children)].id
                    aid = f"tool_action:act-{seq}"
                    ok, tr = await reserve_root_budget_action(db, run_id=cid, action_id=aid, units=1)
                    assert ok is True
                    assert tr.action_budget_status == "unlimited"
                    await settle_root_budget_action(db, run_id=cid, action_id=aid, actual_units=1)
                # 重复结算第 1 个动作严格幂等，不重复计量
                await settle_root_budget_action(db, run_id=children[0].id, action_id="tool_action:act-1", actual_units=1)
                # 预留后释放不计入已结算
                ok_rel, _ = await reserve_root_budget_action(db, run_id=children[-1].id, action_id="tool_action:tmp", units=1)
                assert ok_rel is True
                await release_root_budget_action(db, run_id=children[-1].id, action_id="tool_action:tmp")

        async with sessions() as db:
            with tenant_scope(1):
                tr = await load_root_budget_tracker(db, run_id=children[-1].id)
                assert tr is not None
                assert tr.max_total_actions is None
                assert tr.remaining is None
                assert tr.max_total_actions_source == ACTION_LIMIT_SOURCE_UNLIMITED
                assert tr.settled_subagent_spawns == 11
                assert tr.settled_tool_actions == 205
                assert tr.settled_actions == 216
                assert tr.committed_and_reserved == 216

                ops = await load_run_ops_diagnostics(db, root.id)
                assert ops["remaining_budget"]["max_total_actions"] is None
                assert ops["remaining_budget"]["remaining_actions"] is None
                assert ops["remaining_budget"]["max_total_actions_source"] == ACTION_LIMIT_SOURCE_UNLIMITED
                assert ops["remaining_budget"]["action_budget_status"] == "unlimited"
    finally:
        await engine.dispose()


@pytest.mark.anyio
async def test_issue49_explicit_200_limit_concurrency_temp_vs_exhausted_and_legacy_reconciliation(
    tmp_path: Path,
) -> None:
    """验证显式 200 限额、并发争用最后 1 名额、temporarily_reserved vs exhausted、重放去重与存量核对。"""
    engine = create_test_sqlite_engine(tmp_path / "issue49_explicit.db")
    sessions = async_sessionmaker(engine, expire_on_commit=False)
    try:
        async with sessions.begin() as db:
            with tenant_scope(1):
                db.add(Admin(id=1, username="admin", password="x", role=UserRole.ADMIN))
                db.add(AgentConfig(id=1, owner_id=1, name="agent", default_model_id=1))
                db.add(AgentSession(id="s-ex", owner_id=1, agent_id=1, thread_id="t-ex", title="ex"))
                db.add(AgentSession(id="s-lg", owner_id=1, agent_id=1, thread_id="t-lg", title="lg"))
                db.add(AgentSession(id="s-tg", owner_id=1, agent_id=1, thread_id="t-tg", title="tg"))
                explicit_root = await create_run(
                    db,
                    1,
                    session_id="s-ex",
                    thread_id="t-ex",
                    model_id=1,
                    input_text="explicit 200",
                    request_key=f"ex-{uuid4().hex}",
                    agent_system_prompt="",
                    agent_max_output_tokens=None,
                    root_max_total_actions=200,
                )
                legacy_root = await create_run(
                    db,
                    1,
                    session_id="s-lg",
                    thread_id="t-lg",
                    model_id=1,
                    input_text="legacy 200",
                    request_key=f"lg-{uuid4().hex}",
                    agent_system_prompt="",
                    agent_max_output_tokens=None,
                )
                legacy_root.root_budget_state = {
                    "v": 4,
                    "max_total_actions": 200,
                    "settled_actions": 5,
                    "reserved_by_action": {},
                    "unknown_pending_by_action": {},
                    "settled_model_calls": 0,
                    "settled_total_tokens": 0,
                    "settled_steps": 0,
                    "settled_stream_watermarks": {},
                    "recent_settled_ops": [],
                }
                transfer_target = await create_run(
                    db,
                    1,
                    session_id="s-tg",
                    thread_id="t-tg",
                    model_id=1,
                    input_text="target 1",
                    request_key=f"tg-{uuid4().hex}",
                    agent_system_prompt="",
                    agent_max_output_tokens=None,
                    root_max_total_actions=1,
                )

        # 显式 200 消耗 199 笔 settled，再并发争用最后 1 个名额 -> 严格 1 成 1 败
        async with sessions.begin() as db:
            with tenant_scope(1):
                for seq in range(1, 200):
                    ok, _ = await reserve_root_budget_action(db, run_id=explicit_root.id, action_id=f"tool_action:e-{seq}", units=1)
                    assert ok is True
                    await settle_root_budget_action(db, run_id=explicit_root.id, action_id=f"tool_action:e-{seq}", actual_units=1)

        async def _try_claim_last(idx: int) -> bool:
            async with sessions.begin() as db:
                with tenant_scope(1):
                    ok, _ = await reserve_root_budget_action(
                        db, run_id=explicit_root.id, action_id=f"tool_action:last-{idx}", units=1
                    )
                    return ok

        results = await asyncio.gather(_try_claim_last(1), _try_claim_last(2))
        assert sorted(results) == [False, True]
        winner_idx = 1 if results[0] else 2
        loser_idx = 2 if winner_idx == 1 else 1

        # 第 200 个名额处于 reserved 时必须识别为 temporarily_reserved（retryable=True）
        async with sessions() as db:
            with tenant_scope(1):
                tr_tmp = await load_root_budget_tracker(db, run_id=explicit_root.id)
                assert tr_tmp is not None
                assert tr_tmp.action_budget_status == "temporarily_reserved"
                assert tr_tmp.remaining == 0
                rej_tmp = tr_tmp.format_action_budget_rejection("工具操作")
                assert rej_tmp["budget_status"] == "temporarily_reserved"
                assert rej_tmp["retryable"] is True

        # 结算最后 1 笔后转为 exhausted（retryable=False）；第 201 笔拒止；重放已结算动作幂等不重复扣费
        async with sessions.begin() as db:
            with tenant_scope(1):
                await settle_root_budget_action(
                    db, run_id=explicit_root.id, action_id=f"tool_action:last-{winner_idx}", actual_units=1
                )
                ok_201, tr_ex = await reserve_root_budget_action(
                    db, run_id=explicit_root.id, action_id=f"tool_action:last-{loser_idx}", units=1
                )
                assert ok_201 is False
                assert tr_ex.action_budget_status == "exhausted"
                rej_ex = tr_ex.format_action_budget_rejection("工具操作")
                assert rej_ex["budget_status"] == "exhausted"
                assert rej_ex["retryable"] is False
                # 已结算重放仍返回 True 且不增 settled_actions
                ok_replay, tr_replay = await reserve_root_budget_action(
                    db, run_id=explicit_root.id, action_id="tool_action:e-1", units=1
                )
                assert ok_replay is True
                assert tr_replay.settled_actions == 200

        # 存量未标来源的 200 账本必须保留原限额并标为 legacy_unknown；核实为旧默认解除上限后保留历史用量
        async with sessions() as db:
            with tenant_scope(1):
                leg_tr = await load_root_budget_tracker(db, run_id=legacy_root.id)
                assert leg_tr is not None
                assert leg_tr.max_total_actions == 200
                assert leg_tr.max_total_actions_source == ACTION_LIMIT_SOURCE_LEGACY_UNKNOWN
                status = await inspect_root_budget_ledger_migration_status(db, tenant_id=1)
                assert status["legacy_action_limit_unknown_count"] == 1
                assert legacy_root.id in status["legacy_action_limit_unknown_run_ids"]

        async with sessions.begin() as db:
            with tenant_scope(1):
                reconciled = await reconcile_legacy_action_budget_limit(
                    db,
                    root_run_id=legacy_root.id,
                    classification="confirmed_legacy_default",
                    reason="核实为历史未配置部署的旧默认 200",
                    actor_id=1,
                    tenant_id=1,
                )
                assert reconciled.max_total_actions is None
                assert reconciled.max_total_actions_source == ACTION_LIMIT_SOURCE_UNLIMITED
                assert reconciled.settled_actions == 5
                audits = list(
                    (
                        await db.scalars(
                            select(AuditEvent).where(
                                AuditEvent.action == ROOT_BUDGET_ACTION_LIMIT_RECONCILED_ACTION,
                                AuditEvent.resource_id == legacy_root.id,
                            )
                        )
                    ).all()
                )
                assert len(audits) == 1

        # 显式限额 1 的目标根不得通过转交绕过
        async with sessions.begin() as db:
            with tenant_scope(1):
                await initialize_root_budget(db, transfer_target.id, max_total_actions=1)
                await reserve_root_budget_action(db, run_id=transfer_target.id, action_id="tool_action:tg-1", units=1)
                await settle_root_budget_action(db, run_id=transfer_target.id, action_id="tool_action:tg-1", actual_units=1)
                # 显式小额度同样拒绝超额预留与超额转入
                ok_over, _ = await reserve_root_budget_action(
                    db, run_id=transfer_target.id, action_id="tool_action:tg-2", units=1
                )
                assert ok_over is False
                child_from_leg = await create_run(
                    db,
                    1,
                    session_id="s-ex",
                    parent_run_id=legacy_root.id,
                    model_id=1,
                    input_text="transfer child",
                    request_key=f"tc-{uuid4().hex}",
                )
                await reserve_root_budget_action(
                    db, run_id=child_from_leg.id, action_id="tool_action:mv-1", units=1
                )
                with pytest.raises(RootBudgetExceededError):
                    await transfer_root_budget_reservations(
                        db,
                        old_root_id=legacy_root.id,
                        new_root_id=transfer_target.id,
                        transferred_run_ids=[child_from_leg.id],
                    )
    finally:
        await engine.dispose()


@pytest.mark.anyio
async def test_issue49_delivery_budget_blocked_flag_and_rejection_parser_and_stagnation_policy(
    tmp_path: Path,
) -> None:
    """验证预算拒绝载荷解析、异常终态策略映射、父任务可见 budget_blocked 提示以及停滞检测保持有效。"""
    assert any(
        p.exc_type is RootBudgetExceededError and p.failure_code == RunRuntimeFailureReason.ROOT_ACTION_BUDGET_EXHAUSTED
        for p in EXECUTION_EXCEPTION_POLICIES
    )
    assert (
        extract_root_budget_rejection_status(
            ToolReturnPart(
                tool_name="read_file",
                tool_call_id="c1",
                content='{"error":"root_budget_exceeded","budget_status":"exhausted","retryable":false}',
            )
        )
        == "exhausted"
    )
    assert (
        extract_root_budget_rejection_status(
            ToolReturnPart(
                tool_name="read_file",
                tool_call_id="c2",
                content='{"error":"root_budget_exceeded","budget_status":"temporarily_reserved","retryable":true}',
            )
        )
        == "temporarily_reserved"
    )
    assert extract_root_budget_rejection_status(ToolReturnPart(tool_name="read_file", tool_call_id="c3", content="ok")) is None

    # 无进展重复错误仍会被 Harness DecisionPolicy 触发停滞干预，而有进展步骤不触发
    policy = DecisionPolicy()
    reason_prog, _ = policy.evaluate_stagnation_trigger(
        strikes=0,
        consecutive_error_count=0,
        consecutive_error_sig=None,
        oscillating_target=None,
        oscillation_hits=0,
        no_progress_steps=0,
        window_tokens=0,
    )
    assert reason_prog is None
    reason_loop, _ = policy.evaluate_stagnation_trigger(
        strikes=0,
        consecutive_error_count=3,
        consecutive_error_sig="shell:abc",
        oscillating_target=None,
        oscillation_hits=0,
        no_progress_steps=3,
        window_tokens=500,
    )
    assert reason_loop == "repeated_error_collision"

    engine = create_test_sqlite_engine(tmp_path / "issue49_delivery.db")
    sessions = async_sessionmaker(engine, expire_on_commit=False)
    try:
        async with sessions.begin() as db:
            with tenant_scope(1):
                db.add(Admin(id=1, username="u", password="x", role=UserRole.ADMIN))
                db.add(AgentConfig(id=1, owner_id=1, name="agent", default_model_id=1))
                db.add(AgentSession(id="s-del", owner_id=1, agent_id=1, thread_id="t-del", title="del"))
                parent = await create_run(
                    db,
                    1,
                    session_id="s-del",
                    thread_id="t-del",
                    model_id=1,
                    input_text="parent",
                    request_key=f"p-{uuid4().hex}",
                    agent_system_prompt="",
                    agent_max_output_tokens=None,
                )
                child = await create_run(
                    db,
                    1,
                    session_id="s-del",
                    parent_run_id=parent.id,
                    model_id=1,
                    input_text="blocked child",
                    request_key=f"bc-{uuid4().hex}",
                    trigger_source=RunTriggerSource.DELEGATION.value,
                    execution_mode=RunExecutionMode.SYNC.value,
                )
                child = await claim_run(db, child.id, worker_id="w1")
                child.state = RunState.FAILED
                child.failure_code = RunRuntimeFailureReason.ROOT_ACTION_BUDGET_EXHAUSTED.value
                child.finished_at = shanghai_now(naive=True)

        async with sessions() as db:
            with tenant_scope(1):
                c_row = await db.get(AgentRun, child.id)
                assert c_row is not None
                deliveries = await build_child_deliveries(db, [c_row])
                assert len(deliveries) == 1
                assert deliveries[0]["state"] == RunState.FAILED
                assert deliveries[0]["failure_code"] == RunRuntimeFailureReason.ROOT_ACTION_BUDGET_EXHAUSTED.value
                assert deliveries[0]["budget_blocked"] is True
                assert "配额已耗尽" in deliveries[0]["hint"]
                assert ToolActionState.FAILED.value == "failed"
    finally:
        await engine.dispose()


@pytest.mark.anyio
async def test_issue49_finalize_run_all_rejected_fails_partial_keeps_results_pure_text_completes(
    tmp_path: Path,
) -> None:
    """真实 finalize_run 路径验证：
    1) 纯文本零工具任务 -> 正常 COMPLETED；
    2) 全部工具被 root_budget_exceeded 拒绝且无 READY 交付物 -> FAILED(failure_code=root_budget_exceeded)，绝不误判 COMPLETED；
    3) 部分工具成功 + 后续被 root_budget_exceeded 拒绝 -> 保留 COMPLETED 并在正文附带部分交付警示。
    """
    engine = create_test_sqlite_engine(tmp_path / "issue49_finalize.db")
    sessions = async_sessionmaker(engine, expire_on_commit=False)
    try:
        async with sessions.begin() as db:
            with tenant_scope(1):
                db.add(Admin(id=1, username="u", password="x", role=UserRole.ADMIN))
                db.add(AgentConfig(id=1, owner_id=1, name="agent", default_model_id=1))
                for sid in ("s-txt", "s-rej", "s-par"):
                    db.add(AgentSession(id=sid, owner_id=1, agent_id=1, thread_id=f"t-{sid}", title=sid))

        async def _run_case(sid: str, answer: str, liveness: dict[str, object]) -> AgentRun:
            with tenant_scope(1):
                async with sessions.begin() as db:
                    r = await create_run(
                        db,
                        1,
                        session_id=sid,
                        thread_id=f"t-{sid}",
                        model_id=1,
                        input_text=f"case {sid}",
                        request_key=f"{sid}-{uuid4().hex}",
                        agent_system_prompt="",
                        agent_max_output_tokens=None,
                    )
                    claimed = await claim_run(db, r.id, worker_id="w-fin")
                    att = attempt_from_run(claimed)
                    st = HarnessState(
                        messages=[ModelResponse(parts=[TextPart(content=answer)])],
                        liveness_state=dict(liveness),
                    )
                    snap = await save_step_snapshot(
                        db,
                        thread_id=claimed.thread_id,
                        run_id=claimed.id,
                        owner_id=1,
                        node_name="model",
                        step_index=1,
                        state=st,
                        tenant_id=int(claimed.tenant_id),
                    )
                    await commit_run_step(db, att, snapshot_id=snap.id, expected_prev_checkpoint_id=None)
            ts = resolved_toolset([])
            ctx = RunExecutionContext(
                sessions=sessions,
                run=claimed,
                attempt=att,
                model=ScriptedChatModel(responses=[]),
                catalog_model=None,
                resolved_toolset=ts,
                interrupt=None,
                session_allowed_names=frozenset(),
                input_content="test",
                runtime_config=RuntimeRunConfig.from_run(claimed, ts.tools),
                resume=False,
                resolve_tools=None,
                settings=AppSettings(),
            )
            return await finalize_run(
                ctx,
                LoopOutcome(checkpoint_id=snap.id, messages=list(st.messages), state=st, step_index=1),
            )

        res_txt = await _run_case("s-txt", "纯文本直接答复完成。", {})
        assert res_txt.state == RunState.COMPLETED

        res_rej = await _run_case(
            "s-rej",
            "试图宣称已完成。",
            {"budget_exhausted_rejections": 4, "succeeded_tool_returns": 0, "root_action_budget_halted": True},
        )
        assert res_rej.state == RunState.FAILED
        assert res_rej.failure_code == RunRuntimeFailureReason.ROOT_ACTION_BUDGET_EXHAUSTED.value

        res_par = await _run_case(
            "s-par",
            "已完成前两步分析，第三步被拒。",
            {"budget_exhausted_rejections": 2, "succeeded_tool_returns": 2, "root_action_budget_halted": True},
        )
        assert res_par.state == RunState.COMPLETED
        with tenant_scope(1):
            async with sessions() as db:
                ops = await load_run_ops_diagnostics(db, res_par.id)
                assert ops["current_objective"]["state"] == RunState.COMPLETED.value
    finally:
        await engine.dispose()
