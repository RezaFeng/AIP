# -*- coding: utf-8 -*-
"""阶段 4 联合复审回归：4-P1-01/S-04（RootUsageBudgetTracker 生产持久化与跨 Worker 配额）、
4-P1-02（真实出站边界强制窗口门禁）、4-P1-03（转交后监督树归属目标会话）。"""

from __future__ import annotations

import asyncio
from pathlib import Path
from typing import Any

from pydantic_ai.messages import ModelMessage, ModelResponse, TextPart
from pydantic_ai.usage import RequestUsage
import pytest
from sqlalchemy import select
from sqlalchemy.ext.asyncio import async_sessionmaker

from app.core.concurrency import RootBudgetSnapshot
from app.core.enums.artifact import ArtifactOrigin, ArtifactState, ArtifactVisibility
from app.core.enums.common import UserRole
from app.core.enums.run import RunExecutionMode, RunState, ToolActionState
from app.core.enums.tool import RecoveryPolicy, ToolEffect
from app.models.artifact import Artifact
from app.models.auth import Admin
from app.models.provider import ModelCatalog
from app.models.run import AgentRun
from app.models.session import AgentSession, SessionInboxEvent
from app.services.runtime.execution import execute_text_run
from app.services.runtime.attempts import (
    claim_run,
    load_root_budget_tracker,
    reserve_root_budget_action,
)


from app.services.runtime.finalization import complete_run
from app.services.runtime.lifecycle import (
    RootBudgetExceededError,
    attempt_from_run,
    create_run,
)
from app.services.tools.invocation import (
    PlannedToolActionInput,
    acquire_action_dispatch,
    complete_action_dispatch,
    prepare_planned_tool_actions,
    reconcile_unknown_action,
)
from app.services.sessions.delegation import register_delegation_plugins, transfer_pending_delivery_targets
from app.services.sessions.inbox import INBOX_SOURCE_SUBAGENT_TERMINAL
from app.services.sessions.service import cancel_session_supervision_tree
from tests.support.models import ScriptedChatModel
from tests.support.v2 import create_test_sqlite_engine


async def initialize_root_budget(
    db,
    root_run_id: str,
    *,
    max_total_actions: int | None = None,
    max_model_calls: int | None = None,
    max_total_tokens: int | None = None,
) -> None:
    row = await db.get(AgentRun, root_run_id)
    if row is not None:
        row.root_max_total_actions = max_total_actions
        row.root_max_model_calls = max_model_calls
        row.root_max_total_tokens = max_total_tokens
        await db.flush()


def test_r9_root_budget_snapshot_model_calls_tokens_and_rejection() -> None:
    """R9 纯函数单测：RootBudgetSnapshot 同时核算动作、模型调用次数与 Token 四桶余量。"""
    snap = RootBudgetSnapshot(
        max_total_actions=5,
        max_model_calls=2,
        max_total_tokens=1000,
        settled_model_calls=1,
        settled_total_tokens=600,
        reserved_model_calls=1,
        reserved_tokens=300,
    )
    assert snap.remaining_model_calls == 0
    assert snap.remaining_tokens == 100
    assert snap.committed_and_reserved_model_calls == 2
    assert snap.committed_and_reserved_tokens == 900
    assert snap.budget_buckets["settled"] == {"calls": 1, "tokens": 600}
    assert snap.budget_buckets["in_flight_reserved"] == {"calls": 1, "tokens": 300}


@pytest.mark.slow
@pytest.mark.anyio
async def test_4_p1_01_root_usage_budget_persisted_cas_takeover_idempotent_and_unknown_hold(tmp_path: Path) -> None:
    """4-P1-01 + S-04：RootUsageBudgetTracker 接入真实工具派发/结算/核对路径，支持并发争抢最后 1 份配额、接管保留用量、幂等结算与 UNKNOWN 占额。"""
    engine = create_test_sqlite_engine(tmp_path / "stage4-p1-01.db")
    sessions = async_sessionmaker(engine, expire_on_commit=False)
    try:
        async with sessions.begin() as db:
            db.add(Admin(id=1, username="s4-u1", password="x", role=UserRole.ADMIN))
            root = await create_run(
                db,
                1,
                agent_system_prompt="",
                agent_max_output_tokens=None,
                input_text="根任务配额测试",
            )
            root_id = root.id
            await initialize_root_budget(db, root_id, max_total_actions=2)
            # 先在根任务上消费 1 份并转入 UNKNOWN（模拟超时未确认）
            claimed_root = await claim_run(db, root_id, worker_id="w-root")
            root_attempt = attempt_from_run(claimed_root)
            acts = await prepare_planned_tool_actions(
                db,
                tenant_id=root_attempt.tenant_id,
                run_id=root_id,
                committed_step_id="step-u1",
                items=[
                    PlannedToolActionInput(
                        step_seq=0,
                        tool_call_id="c-unk",
                        tool_name="charge",
                        tool_version=None,
                        args_digest="d1",
                        effect=ToolEffect.WRITE.value,
                        recovery=RecoveryPolicy.MANUAL.value,
                    )
                ],
            )
            unk_action_id = acts[0].id
            await acquire_action_dispatch(db, unk_action_id, attempt=root_attempt, auth_ref="policy:allow")
            await complete_action_dispatch(
                db,
                unk_action_id,
                attempt=root_attempt,
                outcome=ToolActionState.UNKNOWN,
            )

            # 创建两个并行子任务，争抢仅剩的最后 1 份配额（因为 UNKNOWN 牢牢占着 1/2！）
            child1 = await create_run(
                db,
                1,
                parent_run_id=root_id,
                agent_system_prompt="",
                agent_max_output_tokens=None,
                input_text="子任务1",
            )
            child2 = await create_run(
                db,
                1,
                parent_run_id=root_id,
                agent_system_prompt="",
                agent_max_output_tokens=None,
                input_text="子任务2",
            )
            c1_id, c2_id = child1.id, child2.id

        # 1) 两个 Worker 通过真实 RunToolAction 并发争抢最后 1 份配额：严格只有 1 个获批，绝不双双放行
        async with sessions.begin() as db:
            c1_claimed = await claim_run(db, c1_id, worker_id="w-c1")
            c2_claimed = await claim_run(db, c2_id, worker_id="w-c2")
            c1_att, c2_att = attempt_from_run(c1_claimed), attempt_from_run(c2_claimed)
            c1_act = (
                await prepare_planned_tool_actions(
                    db,
                    tenant_id=c1_att.tenant_id,
                    run_id=c1_id,
                    committed_step_id="step-c1",
                    items=[
                        PlannedToolActionInput(
                            step_seq=0,
                            tool_call_id="c1-call",
                            tool_name="read_a",
                            tool_version=None,
                            args_digest="cd1",
                            effect=ToolEffect.READ.value,
                            recovery=RecoveryPolicy.SAFE.value,
                        )
                    ],
                )
            )[0]
            c2_act = (
                await prepare_planned_tool_actions(
                    db,
                    tenant_id=c2_att.tenant_id,
                    run_id=c2_id,
                    committed_step_id="step-c2",
                    items=[
                        PlannedToolActionInput(
                            step_seq=0,
                            tool_call_id="c2-call",
                            tool_name="read_b",
                            tool_version=None,
                            args_digest="cd2",
                            effect=ToolEffect.READ.value,
                            recovery=RecoveryPolicy.SAFE.value,
                        )
                    ],
                )
            )[0]
            c1_act_id, c2_act_id = c1_act.id, c2_act.id

        async def _try_dispatch(act_id: str, att) -> bool:
            async with sessions.begin() as db:
                try:
                    await acquire_action_dispatch(db, act_id, attempt=att, auth_ref="policy:allow")
                    return True
                except RootBudgetExceededError:
                    return False

        r1, r2 = await asyncio.gather(
            _try_dispatch(c1_act_id, c1_att),
            _try_dispatch(c2_act_id, c2_att),
        )
        assert sorted([r1, r2]) == [False, True]
        winner_act_id, winner_att = (c1_act_id, c1_att) if r1 else (c2_act_id, c2_att)
        loser_run = c2_id if r1 else c1_id

        # 2) UNKNOWN 占额在核对前不可被新动作吞掉（此时 1 unknown + 1 reserved = 2/2）
        async with sessions.begin() as db:
            ok_blocked, tracker_mid = await reserve_root_budget_action(db, run_id=loser_run, action_id="sub:act-3", units=1)
            assert ok_blocked is False
            assert tracker_mid.remaining == 0
            assert len(tracker_mid.unknown_pending_by_action) == 1

        # 3) 同一真实动作重复结算必须严格幂等（CAS 拒绝第二次结算，不重复扣减）
        async with sessions.begin() as db:
            _, committed_first = await complete_action_dispatch(db, winner_act_id, attempt=winner_att, outcome=ToolActionState.SUCCEEDED)
            _, committed_second = await complete_action_dispatch(db, winner_act_id, attempt=winner_att, outcome=ToolActionState.SUCCEEDED)
            assert committed_first is True
            assert committed_second is False
            t_after_settle = await load_root_budget_tracker(db, run_id=root_id)
            assert t_after_settle is not None
            assert t_after_settle.settled_actions == 1
            assert t_after_settle.committed_and_reserved == 2
            assert t_after_settle.remaining == 0

        # 4) 人工核对 UNKNOWN 为 confirm_not_executed -> 释放占额，新子动作可重新通过工具派发门禁
        async with sessions.begin() as db:
            await reconcile_unknown_action(
                db,
                unk_action_id,
                tenant_id=1,
                outcome="confirm_not_executed",
                reconciled_by=1,
                evidence={"note": "远端未入账"},
            )
            t_released = await load_root_budget_tracker(db, run_id=root_id)
            assert t_released is not None
            assert t_released.unknown_pending_by_action == {}
            assert t_released.settled_actions == 1
            assert t_released.remaining == 1

            # 通过真实 acquire_action_dispatch 消费这最后 1 份配额后，再多 1 个动作必须报 RootBudgetExceededError
            loser_attempt = c2_att if r1 else c1_att
            two_acts = await prepare_planned_tool_actions(
                db,
                tenant_id=loser_attempt.tenant_id,
                run_id=loser_run,
                committed_step_id="step-l1",
                items=[
                    PlannedToolActionInput(
                        step_seq=0,
                        tool_call_id="lc-1",
                        tool_name="read_x",
                        tool_version=None,
                        args_digest="ld1",
                        effect=ToolEffect.READ.value,
                        recovery=RecoveryPolicy.SAFE.value,
                    ),
                    PlannedToolActionInput(
                        step_seq=1,
                        tool_call_id="lc-2",
                        tool_name="read_y",
                        tool_version=None,
                        args_digest="ld2",
                        effect=ToolEffect.READ.value,
                        recovery=RecoveryPolicy.SAFE.value,
                    ),
                ],
            )
            await acquire_action_dispatch(db, two_acts[0].id, attempt=loser_attempt, auth_ref="policy:allow")
            with pytest.raises(RootBudgetExceededError):
                await acquire_action_dispatch(db, two_acts[1].id, attempt=loser_attempt, auth_ref="policy:allow")
    finally:
        await engine.dispose()


@pytest.mark.slow
@pytest.mark.anyio
async def test_4_p1_02_real_model_request_never_exceeds_small_context_window(tmp_path: Path) -> None:
    """4-P1-02：经真实 execute_text_run / ContextAndSteeringCapability 出站边界，1024 窗口绝不把 ~9152 Token 超窗请求放行给模型。"""
    engine = create_test_sqlite_engine(tmp_path / "stage4-p1-02.db")
    sessions = async_sessionmaker(engine, expire_on_commit=False)
    try:
        async with sessions.begin() as db:
            db.add(Admin(id=1, username="s4-u2", password="x", role=UserRole.ADMIN))
            catalog_model = ModelCatalog(
                id=99,
                tenant_id=1,
                provider_id=1,
                creator_id=1,
                external_id="tiny-1k-model",
                display_name="Tiny 1K",
                context_window=1024,
                max_output_tokens=256,
                is_deleted=0,
                status=1,
            )
            db.add(catalog_model)
            # 约 9,000+ Token 的超窗用户输入（~30,000 字符，远超 1024 窗口）
            huge_input = "overwindow-payload " * 1500
            run = await create_run(
                db,
                1,
                model_id=99,
                agent_system_prompt="You are a concise assistant.",
                agent_max_output_tokens=256,
                input_text=huge_input,
            )
            run_id = run.id

        received_requests: list[list[ModelMessage]] = []

        class _CapturingModel(ScriptedChatModel):
            async def request(self, messages: list[ModelMessage], model_settings: Any, model_request_parameters: Any) -> ModelResponse:
                received_requests.append(list(messages))
                return await super().request(messages, model_settings, model_request_parameters)

        model = _CapturingModel(responses=[ModelResponse(parts=[TextPart(content="不应该收到超窗请求")])])
        result = await execute_text_run(sessions, run_id, model)
        # 必须显式按上下文窗口超限失败，且绝无超窗请求发往底层模型
        assert result.state == RunState.FAILED
        assert len(received_requests) == 0
    finally:
        await engine.dispose()


@pytest.mark.slow
@pytest.mark.anyio
async def test_4_p1_03_handoff_transfers_supervision_tree_to_target_session(tmp_path: Path) -> None:
    """4-P1-03：受控转交后取消源会话不得误杀已转交子代理，取消目标会话必须正确联级取消已转交子代理（含多级后代）。"""
    engine = create_test_sqlite_engine(tmp_path / "stage4-p1-03.db")
    sessions = async_sessionmaker(engine, expire_on_commit=False)
    try:
        async with sessions.begin() as db:
            db.add(Admin(id=1, username="s4-u3", password="x", role=UserRole.ADMIN))
            sess_a = AgentSession(id="sess-src-A", owner_id=1, thread_id="th-src-A", title="源会话 A", cancel_epoch=1)
            sess_b = AgentSession(id="sess-dst-B", owner_id=1, thread_id="th-dst-B", title="目标会话 B", cancel_epoch=3)
            db.add_all([sess_a, sess_b])
            await db.flush()

            src_run = await create_run(
                db,
                1,
                session_id=sess_a.id,
                thread_id=sess_a.thread_id,
                agent_system_prompt="",
                agent_max_output_tokens=None,
                input_text="源会话主运行",
                cancel_epoch=1,
            )
            child_run = await create_run(
                db,
                1,
                session_id=sess_a.id,
                parent_run_id=src_run.id,
                execution_mode=RunExecutionMode.BACKGROUND.value,
                agent_system_prompt="",
                agent_max_output_tokens=None,
                input_text="后台子代理",
                cancel_epoch=1,
            )
            grandchild_run = await create_run(
                db,
                1,
                session_id=sess_a.id,
                parent_run_id=child_run.id,
                execution_mode=RunExecutionMode.BACKGROUND.value,
                agent_system_prompt="",
                agent_max_output_tokens=None,
                input_text="二级后代子代理",
                cancel_epoch=1,
            )
            src_id, child_id, gc_id = src_run.id, child_run.id, grandchild_run.id

            moved = await transfer_pending_delivery_targets(
                db,
                source_run_id=src_id,
                target_session_id=sess_b.id,
                target_thread_id=sess_b.thread_id,
            )
            assert moved == 2

        # 1) 取消旧源会话 A：源运行取消，但已转交给 B 的子代理与孙代理绝不可被误杀
        async with sessions.begin() as db:
            loaded_a = await db.get(AgentSession, "sess-src-A")
            assert loaded_a is not None
            res_a = await cancel_session_supervision_tree(db, loaded_a, actor_id=1)
            assert src_id in res_a.cancelled_main_run_ids
            assert child_id not in res_a.cancelled_subagent_run_ids
            assert gc_id not in res_a.cancelled_subagent_run_ids

        async with sessions() as db:
            c_after_a = await db.get(AgentRun, child_id)
            gc_after_a = await db.get(AgentRun, gc_id)
            assert c_after_a is not None and c_after_a.state == RunState.QUEUED
            assert c_after_a.session_id == "sess-dst-B"
            assert c_after_a.delivery_target_session_id == "sess-dst-B"
            assert c_after_a.cancel_epoch == 3
            assert gc_after_a is not None and gc_after_a.state == RunState.QUEUED
            assert gc_after_a.session_id == "sess-dst-B"

        # 2) 取消新目标会话 B：已转交的子代理与孙代理必须被目标会话监督树准确取消
        async with sessions.begin() as db:
            loaded_b = await db.get(AgentSession, "sess-dst-B")
            assert loaded_b is not None
            res_b = await cancel_session_supervision_tree(db, loaded_b, actor_id=1)
            assert child_id in res_b.cancelled_subagent_run_ids
            assert gc_id in res_b.cancelled_subagent_run_ids

        async with sessions() as db:
            c_after_b = await db.get(AgentRun, child_id)
            gc_after_b = await db.get(AgentRun, gc_id)
            assert c_after_b is not None and c_after_b.state == RunState.CANCELLED
            assert gc_after_b is not None and gc_after_b.state == RunState.CANCELLED
    finally:
        await engine.dispose()


@pytest.mark.slow
@pytest.mark.anyio
async def test_r9_child_subagents_rollup_model_calls_and_tokens_into_root_budget(tmp_path: Path) -> None:
    """R9：多个子任务跨 Attempt 消耗的模型调用次数与 Token 必须汇总计入根任务持久化预算并在超限时阻断发包。"""
    engine = create_test_sqlite_engine(tmp_path / "stage4-r9-budget.db")
    sessions = async_sessionmaker(engine, expire_on_commit=False)
    try:
        async with sessions.begin() as db:
            db.add(Admin(id=1, username="s4-r9", password="x", role=UserRole.ADMIN))
            root = await create_run(db, 1, agent_system_prompt="", agent_max_output_tokens=None, input_text="根任务")
            await initialize_root_budget(db, root.id, max_total_actions=10, max_model_calls=2, max_total_tokens=10_000)
            c1 = await create_run(db, 1, parent_run_id=root.id, agent_system_prompt="", agent_max_output_tokens=None, input_text="子任务1")
            c2 = await create_run(db, 1, parent_run_id=root.id, agent_system_prompt="", agent_max_output_tokens=None, input_text="子任务2")
            c3 = await create_run(db, 1, parent_run_id=root.id, agent_system_prompt="", agent_max_output_tokens=None, input_text="子任务3")
            root_id, c1_id, c2_id, c3_id = root.id, c1.id, c2.id, c3.id

        calls_seen: list[str] = []

        class _MeteredModel(ScriptedChatModel):
            def __init__(self, label: str, usage: RequestUsage) -> None:
                super().__init__(responses=[ModelResponse(parts=[TextPart(content=f"done-{label}")], usage=usage)])
                self._label = label

            async def request(self, messages: list[ModelMessage], model_settings: Any, model_request_parameters: Any) -> ModelResponse:
                calls_seen.append(self._label)
                return await super().request(messages, model_settings, model_request_parameters)

        res1 = await execute_text_run(sessions, c1_id, _MeteredModel("c1", RequestUsage(input_tokens=400, output_tokens=200)))
        assert res1.state == RunState.COMPLETED
        res2 = await execute_text_run(sessions, c2_id, _MeteredModel("c2", RequestUsage(input_tokens=450, output_tokens=150)))
        assert res2.state == RunState.COMPLETED

        async with sessions() as db:
            tracker = await load_root_budget_tracker(db, run_id=root_id)
            assert tracker is not None
            assert tracker.settled_model_calls == 2
            assert tracker.settled_total_tokens == 1200

        # 子任务 3 尝试第 3 次模型调用 -> 必须在发包前被根任务 max_model_calls=2 阻断，底层模型 0 次收到请求
        calls_seen.clear()
        res3 = await execute_text_run(sessions, c3_id, _MeteredModel("c3", RequestUsage(input_tokens=100, output_tokens=50)))
        assert res3.state == RunState.FAILED
        assert calls_seen == []

        # 另验证 Token 上限阻断：新根 max_model_calls=10, max_total_tokens=3000；子 A 消耗 3100 后，子 B 立即被阻断
        async with sessions.begin() as db:
            root_tok = await create_run(db, 1, agent_system_prompt="", agent_max_output_tokens=None, input_text="Token上限根")
            await initialize_root_budget(db, root_tok.id, max_total_actions=10, max_model_calls=10, max_total_tokens=3000)
            ct1 = await create_run(db, 1, parent_run_id=root_tok.id, agent_system_prompt="", agent_max_output_tokens=None, input_text="大Token子1")
            ct2 = await create_run(db, 1, parent_run_id=root_tok.id, agent_system_prompt="", agent_max_output_tokens=None, input_text="大Token子2")
            ct1_id, ct2_id = ct1.id, ct2.id

        r_ct1 = await execute_text_run(sessions, ct1_id, _MeteredModel("ct1", RequestUsage(input_tokens=2800, output_tokens=300)))
        assert r_ct1.state == RunState.COMPLETED
        calls_seen.clear()
        r_ct2 = await execute_text_run(sessions, ct2_id, _MeteredModel("ct2", RequestUsage(input_tokens=10, output_tokens=10)))
        assert r_ct2.state == RunState.FAILED
        assert calls_seen == []
    finally:
        await engine.dispose()


@pytest.mark.slow
@pytest.mark.anyio
async def test_r10_handoff_transfers_parent_run_id_deliverables_and_root_budget(tmp_path: Path) -> None:
    """R10：受控转交必须同步迁移 parent_run_id 与根预算归属，子任务完成后交付物、收件箱与根预算全部归属目标会话/运行，旧父不再收到结果或预算扣减。"""
    register_delegation_plugins()
    engine = create_test_sqlite_engine(tmp_path / "stage4-r10-handoff.db")
    sessions = async_sessionmaker(engine, expire_on_commit=False)
    try:
        async with sessions.begin() as db:
            db.add(Admin(id=1, username="s4-r10", password="x", role=UserRole.ADMIN))
            sess_a = AgentSession(id="sess-r10-A", owner_id=1, thread_id="th-r10-A", title="旧会话 A", cancel_epoch=1)
            sess_b = AgentSession(id="sess-r10-B", owner_id=1, thread_id="th-r10-B", title="新会话 B", cancel_epoch=2)
            db.add_all([sess_a, sess_b])
            await db.flush()

            src_run = await create_run(
                db,
                1,
                session_id=sess_a.id,
                thread_id=sess_a.thread_id,
                agent_system_prompt="",
                agent_max_output_tokens=None,
                input_text="旧父任务",
                cancel_epoch=1,
            )
            await initialize_root_budget(db, src_run.id, max_total_actions=5)
            child_run = await create_run(
                db,
                1,
                session_id=sess_a.id,
                parent_run_id=src_run.id,
                execution_mode=RunExecutionMode.BACKGROUND.value,
                agent_system_prompt="",
                agent_max_output_tokens=None,
                input_text="在途子任务",
                cancel_epoch=1,
            )
            await reserve_root_budget_action(db, run_id=src_run.id, action_id=f"subagent:{child_run.id}", units=1)

            # 创建转交接棒的目标运行（挂在 sess_b）
            target_run = await create_run(
                db,
                1,
                session_id=sess_b.id,
                thread_id=sess_b.thread_id,
                agent_system_prompt="",
                agent_max_output_tokens=None,
                input_text="接棒目标主任务",
                cancel_epoch=2,
            )
            await initialize_root_budget(db, target_run.id, max_total_actions=5)
            src_id, child_id, target_id = src_run.id, child_run.id, target_run.id

            moved = await transfer_pending_delivery_targets(
                db,
                source_run_id=src_id,
                target_session_id=sess_b.id,
                target_thread_id=sess_b.thread_id,
                target_run_id=target_id,
            )
            assert moved == 1

        # 校验 parent_run_id、session_id、delivery_target_session_id 与根预算归属均已原子迁移至 target_run
        async with sessions() as db:
            moved_child = await db.get(AgentRun, child_id)
            assert moved_child is not None
            assert moved_child.parent_run_id == target_id
            assert moved_child.session_id == sess_b.id
            assert moved_child.delivery_target_session_id == sess_b.id
            assert moved_child.cancel_epoch == 2

            old_tracker = await load_root_budget_tracker(db, run_id=src_id)
            new_tracker = await load_root_budget_tracker(db, run_id=target_id)
            assert old_tracker is not None and old_tracker.committed_and_reserved == 0
            assert new_tracker is not None and f"subagent:{child_id}" in new_tracker.reserved_by_action

        # 子任务产出交付物并完成 -> 结果、收件箱与根预算结算只能落在 target_run / sess_b，旧父零污染
        async with sessions.begin() as db:
            db.add(
                Artifact(
                    id="art-r10-deliv",
                    tenant_id=1,
                    owner_id=1,
                    run_id=child_id,
                    filename="report.md",
                    media_type="text/markdown",
                    byte_size=128,
                    sha256="f" * 64,
                    storage_key="k-r10",
                    source=ArtifactOrigin.GENERATED,
                    state=ArtifactState.READY,
                    visibility=ArtifactVisibility.DELIVERABLE.value,
                )
            )
            claimed_child = await claim_run(db, child_id, worker_id="w-r10")
            assert claimed_child is not None
            await complete_run(db, child_id, attempt_from_run(claimed_child), final_text="子任务完成")

        async with sessions() as db:
            inbox_b = list(
                (
                    await db.scalars(
                        select(SessionInboxEvent).where(
                            SessionInboxEvent.session_id == sess_b.id,
                            SessionInboxEvent.source_run_id == child_id,
                            SessionInboxEvent.source_kind == INBOX_SOURCE_SUBAGENT_TERMINAL,
                        )
                    )
                ).all()
            )
            inbox_a = list(
                (
                    await db.scalars(
                        select(SessionInboxEvent).where(
                            SessionInboxEvent.session_id == sess_a.id,
                            SessionInboxEvent.source_run_id == child_id,
                        )
                    )
                ).all()
            )
            assert len(inbox_b) == 1
            assert inbox_b[0].payload.get("parent_run_id") == target_id
            assert inbox_a == []

            old_tracker_final = await load_root_budget_tracker(db, run_id=src_id)
            new_tracker_final = await load_root_budget_tracker(db, run_id=target_id)
            assert old_tracker_final is not None and old_tracker_final.settled_actions == 0
            assert new_tracker_final is not None and new_tracker_final.settled_actions == 1
    finally:
        await engine.dispose()
