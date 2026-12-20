# -*- coding: utf-8 -*-
"""Issue #47 验收与回归测试：实际认领结果公平调度、规划与记账分离、持续积压指标与 PG16 双 Worker 同步屏障。"""

from __future__ import annotations

import asyncio
from collections import Counter
from contextlib import suppress
from datetime import datetime, timedelta
import math
from pathlib import Path
from types import SimpleNamespace
from typing import Any
from unittest.mock import MagicMock
from uuid import uuid4

from loguru import logger
import pytest
from sqlalchemy import func, select, text
from sqlalchemy.engine import make_url
from sqlalchemy.exc import OperationalError
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker, create_async_engine

from app.core.config import get_config
from app.core.enums.common import UserRole
from app.core.enums.run import InterruptKind, InterruptState, RunExecutionMode, RunState, RunTriggerSource
from app.core.tenant import tenant_scope
from app.models.auth import Admin
from app.models.base import Base, shanghai_now
from app.models.run import AgentRun, RunInterrupt
from app.models.session import AgentSession
from app.models.tenant import Tenant, TenantMember
from app.services.runtime.attempts import claim_run, requeue_run_for_drain
from app.services.runtime.contracts import register_run_claim_guard, unregister_run_claim_guard
from app.services.runtime.finalization import complete_run
from app.services.runtime.lifecycle import (
    RunConflictError,
    attempt_from_run,
    create_run,
    request_cancel_by_system,
)
from app.services.sessions.delegation import (
    get_max_parallel_subagents,
    register_delegation_plugins,
    set_max_parallel_subagents,
)
from app.services.worker.admission import (
    DatabaseRunQueue,
    FairSchedulingMetricsSnapshot,
    FairSchedulingPolicy,
    RunningLoadSnapshot,
    _LiveFairScheduler,
)
from tests.support.v2 import create_test_sqlite_engine


def _make_synthetic_run(
    run_id: str,
    *,
    tenant_id: int,
    owner_id: int,
    create_time: datetime,
    update_time: datetime | None = None,
    state: str = RunState.QUEUED,
    parent_run_id: str | None = None,
    session_id: str | None = None,
    space_id: str | None = None,
    handoff_from_run_id: str | None = None,
    execution_mode: str = RunExecutionMode.SYNC.value,
    trigger_source: str = RunTriggerSource.USER.value,
    automation_id: str | None = None,
) -> SimpleNamespace:
    return SimpleNamespace(
        id=run_id,
        tenant_id=tenant_id,
        owner_id=owner_id,
        state=state,
        create_time=create_time,
        update_time=update_time or create_time,
        session_id=session_id,
        space_id=space_id,
        parent_run_id=parent_run_id,
        handoff_from_run_id=handoff_from_run_id,
        execution_mode=execution_mode,
        trigger_source=trigger_source,
        automation_id=automation_id,
    )


def _percentile(values: list[float], p: float) -> float:
    if not values:
        return 0.0
    ordered = sorted(values)
    idx = min(len(ordered) - 1, max(0, math.ceil(len(ordered) * p) - 1))
    return ordered[idx]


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


def test_issue47_live_scheduler_and_scoring_are_pure_without_test_only_wrappers() -> None:
    """验证 Phase 1 评分与 Phase 2 局部调度器 100% 无副作用，且已移除仅供测试调用的包装方法。"""
    base = shanghai_now(naive=True)
    policy = FairSchedulingPolicy(aging_step_seconds=180.0, background_min_share_interval=8)
    queue = DatabaseRunQueue(MagicMock(), max_parallel_subagents=4, policy=policy)

    assert not hasattr(queue, "_fair_select_candidates")
    assert not hasattr(queue, "record_committed_claims")

    pool = [
        _make_synthetic_run(f"p0-{i}", tenant_id=1, owner_id=101, create_time=base + timedelta(seconds=i))
        for i in range(10)
    ] + [
        _make_synthetic_run(
            f"bg-{i}",
            tenant_id=2,
            owner_id=201,
            create_time=base + timedelta(seconds=i),
            execution_mode=RunExecutionMode.BACKGROUND.value,
            trigger_source=RunTriggerSource.DELEGATION.value,
            parent_run_id="parent-b",
        )
        for i in range(3)
    ]

    before_streak = dict(queue._tier_wait_streak)
    before_tenant_vs = dict(queue._tenant_vservice)
    before_owner_vs = dict(queue._owner_vservice)
    before_snap = queue.metrics_snapshot()

    def _simulate_batch(limit: int) -> list[str]:
        scored = queue._score_candidates(pool, running_load=RunningLoadSnapshot(), now_dt=base + timedelta(seconds=15))
        scheduler = _LiveFairScheduler(
            scored,
            running_load=RunningLoadSnapshot(),
            tier_wait_streak=queue._tier_wait_streak,
            tenant_vservice=queue._tenant_vservice,
            owner_vservice=queue._owner_vservice,
            max_parallel_subagents=4,
            policy=policy,
        )
        picked_ids: list[str] = []
        while len(picked_ids) < limit:
            target = scheduler.next_target_tier()
            if target is None:
                break
            tier, _ = target
            cands = scheduler.rank_tier_candidates(tier)
            assert cands
            chosen = cands[0]
            scheduler.remove_candidate(chosen)
            scheduler.record_claimed(chosen)
            picked_ids.append(str(chosen.row.id))
        return picked_ids

    # 连续模拟 20 次（含多槽 limit=10 触发批内动态第 8 槽保底递推），队列实例状态必须纹丝不动
    first_batch = _simulate_batch(10)
    assert len(first_batch) == 10
    assert any(rid.startswith("bg-") for rid in first_batch), "批内多槽动态调度仍须在第 8 槽选中低优保底"
    for _ in range(20):
        assert _simulate_batch(10) == first_batch

    assert queue._tier_wait_streak == before_streak
    assert queue._tenant_vservice == before_tenant_vs
    assert queue._owner_vservice == before_owner_vs
    assert queue.metrics_snapshot() == before_snap


@pytest.mark.anyio
@pytest.mark.parametrize("interference", ["stolen_by_other_worker", "cancelled"])
async def test_issue47_8th_slot_low_prio_conflict_delivers_to_second_bg_without_phantom_service(
    tmp_path: Path,
    interference: str,
) -> None:
    """核心验收 ①-A/B：7 次高优 P0 成功后，第 8 槽低优候选 BG-1 被另一 Worker 抢走或取消，
    同批内 SAVEPOINT 优先顺延认领 BG-2，绝不被 P0-8 抢占，且零虚假服务记账。
    """
    engine = create_test_sqlite_engine(tmp_path / f"issue47-repro-{interference}.db")
    sessions = async_sessionmaker(engine, expire_on_commit=False)
    try:
        base = shanghai_now(naive=True)
        now_box = [base]
        policy = FairSchedulingPolicy(aging_step_seconds=180.0, background_min_share_interval=8)
        queue = DatabaseRunQueue(sessions, max_parallel_subagents=4, policy=policy, clock=lambda: now_box[0])

        with tenant_scope(2):
            async with sessions.begin() as db:
                bg_parent = await create_run(db, owner_id=200, input_text="bg-parent")
                bg_parent.state = RunState.INTERRUPTED
                bg1 = await create_run(
                    db,
                    owner_id=201,
                    parent_run_id=bg_parent.id,
                    execution_mode=RunExecutionMode.BACKGROUND.value,
                    trigger_source=RunTriggerSource.DELEGATION.value,
                    input_text="bg-1",
                )
                bg1.create_time = base + timedelta(seconds=1)
                bg2 = await create_run(
                    db,
                    owner_id=201,
                    parent_run_id=bg_parent.id,
                    execution_mode=RunExecutionMode.BACKGROUND.value,
                    trigger_source=RunTriggerSource.DELEGATION.value,
                    input_text="bg-2",
                )
                bg2.create_time = base + timedelta(seconds=2)

        # 前 7 轮：租户 1 连续 7 个 P0 交互任务全部成功认领并完成
        for idx in range(7):
            now_box[0] = base + timedelta(seconds=10 + idx)
            with tenant_scope(1):
                async with sessions.begin() as db:
                    p0 = await create_run(db, owner_id=101, input_text=f"p0-{idx}")
                    p0.create_time = now_box[0]
            batch = await queue.claim_batch(1, include_approved=False, worker_id="w-primary")
            assert len(batch) == 1
            assert batch[0].run.tenant_id == 1
            with tenant_scope(1):
                async with sessions.begin() as db:
                    await complete_run(db, batch[0].run.id, attempt_from_run(batch[0].run), final_text="ok")

        assert queue._tier_wait_streak[3] == 7
        t1_vservice_before_8th = queue._tenant_vservice.get(1, 0)
        assert t1_vservice_before_8th == 7

        # 第 8 轮前再入队租户 1 的 P0-8，与 BG-1、BG-2 同池竞争
        now_box[0] = base + timedelta(seconds=20)
        with tenant_scope(1):
            async with sessions.begin() as db:
                p0_8 = await create_run(db, owner_id=101, input_text="p0-8")
                p0_8.create_time = now_box[0]

        # 在 Phase 1 读取在途负载后、Phase 2 提交前，由外部事务真实抢占/取消 BG-1
        original_load = queue._load_running_load
        injected = False

        async def _load_with_race(db: Any) -> Any:
            nonlocal injected
            snap = await original_load(db)
            if not injected:
                injected = True
                with tenant_scope(2):
                    async with sessions.begin() as ext_db:
                        if interference == "stolen_by_other_worker":
                            await claim_run(ext_db, bg1.id, worker_id="w-rival")
                        else:
                            await request_cancel_by_system(ext_db, bg1.id)
            return snap

        queue._load_running_load = _load_with_race  # type: ignore[method-assign]
        try:
            batch_8 = await queue.claim_batch(1, include_approved=False, worker_id="w-primary")
        finally:
            queue._load_running_load = original_load  # type: ignore[method-assign]

        # 同批内即应顺延成功认领 BG-2，绝不空转也不被 P0-8 抢走
        assert len(batch_8) == 1
        assert batch_8[0].run.id == bg2.id, (
            f"BG-1 发生 {interference} 后，第 8 批必须直接顺延认领 BG-2，实际={batch_8[0].run.id} (p0_8={p0_8.id})"
        )
        # 零虚假服务验证：BG-1 冲突只计入 conflict_skips_total，租户 2 仅记 1 次实际服务，租户 1 差值 7 -> 6
        assert queue._tenant_vservice.get(1, 0) == t1_vservice_before_8th - 1
        assert queue._tenant_vservice.get(2, 0) == 0
        assert queue._tier_wait_streak[3] == 0
        snap = queue.metrics_snapshot()
        assert isinstance(snap, FairSchedulingMetricsSnapshot)
        assert snap.claimed_total == 8
        assert snap.conflict_skips_total == 1
        assert snap.tx_rollbacks_total == 0
        assert snap.claimed_by_tenant == {1: 7, 2: 1}
        assert snap.claimed_by_base_tier[1] == 7
        assert snap.claimed_by_base_tier[3] == 1
    finally:
        await engine.dispose()


@pytest.mark.anyio
async def test_issue47_phase2_tx_rollback_and_multislot_partial_success_preserve_low_prio_guarantee(
    tmp_path: Path,
) -> None:
    """核心验收 ①-C/D：
    1) Phase 2 外层事务回滚时，绝不消耗低优保底连续计数、绝不记租户虚假服务，仅递增 tx_rollbacks_total；
    2) 多槽（limit=4）部分成功：前 3 槽 P0 成功、第 4 槽保底 BG-1 失败且本批无 BG-2 时，
       P0-4 不得抢占该保底槽，streak 保持 >=7；随后 BG-2 入队时下一个实际成功认领立即兑现给 BG-2；
    3) 多槽同批内存在 BG-2 时，BG-1 冲突立即在同批内顺延认领 BG-2。
    """
    engine = create_test_sqlite_engine(tmp_path / "issue47-rollback-partial.db")
    sessions = async_sessionmaker(engine, expire_on_commit=False)
    try:
        base = shanghai_now(naive=True)
        now_box = [base]
        policy = FairSchedulingPolicy(aging_step_seconds=180.0, background_min_share_interval=8)
        queue = DatabaseRunQueue(sessions, max_parallel_subagents=4, policy=policy, clock=lambda: now_box[0])

        # --- 子场景 A：7 次高优成功后 Phase 2 事务回滚 ---
        with tenant_scope(2):
            async with sessions.begin() as db:
                p_bg = await create_run(db, owner_id=200, input_text="p-bg")
                p_bg.state = RunState.INTERRUPTED
                bg_a1 = await create_run(
                    db,
                    owner_id=201,
                    parent_run_id=p_bg.id,
                    execution_mode=RunExecutionMode.BACKGROUND.value,
                    trigger_source=RunTriggerSource.DELEGATION.value,
                    input_text="bg-a1",
                )
                bg_a1.create_time = base + timedelta(seconds=1)

        for idx in range(7):
            now_box[0] = base + timedelta(seconds=10 + idx)
            with tenant_scope(1):
                async with sessions.begin() as db:
                    r = await create_run(db, owner_id=101, input_text=f"rb-p0-{idx}")
                    r.create_time = now_box[0]
            b = await queue.claim_batch(1, include_approved=False, worker_id="w-rb")
            assert len(b) == 1
            with tenant_scope(1):
                async with sessions.begin() as db:
                    await complete_run(db, b[0].run.id, attempt_from_run(b[0].run), final_text="ok")

        now_box[0] = base + timedelta(seconds=20)
        with tenant_scope(1):
            async with sessions.begin() as db:
                p0_after_rb = await create_run(db, owner_id=101, input_text="rb-p0-8")
                p0_after_rb.create_time = now_box[0]

        # 包装 sessions.begin 使第 8 轮 Phase 2 在提交前抛出 OperationalError 触发真实数据库事务回滚
        class _FailingBeginSessionMaker:
            def __init__(self, inner: Any) -> None:
                self._inner = inner
                self.fail_next_begin = True

            def __call__(self, *args: Any, **kwargs: Any) -> Any:
                return self._inner(*args, **kwargs)

            def begin(self, *args: Any, **kwargs: Any) -> Any:
                if not self.fail_next_begin:
                    return self._inner.begin(*args, **kwargs)
                self.fail_next_begin = False
                inner_cm = self._inner.begin(*args, **kwargs)

                class _RollbackCM:
                    async def __aenter__(self) -> AsyncSession:
                        self._db = await inner_cm.__aenter__()
                        return self._db

                    async def __aexit__(self, exc_type: Any, exc: Any, tb: Any) -> Any:
                        # 模拟提交阶段 DB 故障，强制回滚已执行但未提交的 claim_run
                        await self._db.rollback()
                        await inner_cm.__aexit__(
                            OperationalError,
                            OperationalError("COMMIT", {}, Exception("simulated commit failure")),
                            None,
                        )
                        raise OperationalError("COMMIT", {}, Exception("simulated commit failure"))

                return _RollbackCM()

        orig_sessions = queue._sessions
        queue._sessions = _FailingBeginSessionMaker(orig_sessions)  # type: ignore[assignment]
        try:
            with pytest.raises(OperationalError):
                await queue.claim_batch(1, include_approved=False, worker_id="w-rb")
        finally:
            queue._sessions = orig_sessions

        # 回滚后必须保持零副作用：streak 仍是 7、vservice 仍是 {1: 7}、bg_a1 仍是 QUEUED、tx_rollbacks_total == 1
        assert queue._tier_wait_streak[3] == 7
        assert queue._tenant_vservice.get(1, 0) == 7
        assert queue._tenant_vservice.get(2, 0) == 0
        snap_after_rb = queue.metrics_snapshot()
        assert snap_after_rb.tx_rollbacks_total == 1
        assert snap_after_rb.claimed_total == 7

        # 紧接着取消 bg_a1 并入队 bg_a2，下一次认领必须严格给 bg_a2 而非 p0_after_rb
        with tenant_scope(2):
            async with sessions.begin() as db:
                await request_cancel_by_system(db, bg_a1.id)
                bg_a2 = await create_run(
                    db,
                    owner_id=201,
                    parent_run_id=p_bg.id,
                    execution_mode=RunExecutionMode.BACKGROUND.value,
                    trigger_source=RunTriggerSource.DELEGATION.value,
                    input_text="bg-a2",
                )
                bg_a2.create_time = now_box[0]

        after_rb_claim = await queue.claim_batch(1, include_approved=False, worker_id="w-rb")
        assert [c.run.id for c in after_rb_claim] == [bg_a2.id]
        with tenant_scope(2):
            async with sessions.begin() as db:
                await complete_run(db, bg_a2.id, attempt_from_run(after_rb_claim[0].run), final_text="ok")

        # 清掉残留的 p0_after_rb，准备子场景 B
        drain_p0 = await queue.claim_batch(1, include_approved=False, worker_id="w-rb")
        assert [c.run.id for c in drain_p0] == [p0_after_rb.id]
        with tenant_scope(1):
            async with sessions.begin() as db:
                await complete_run(db, p0_after_rb.id, attempt_from_run(drain_p0[0].run), final_text="ok")

        # --- 子场景 B：多槽 limit=4 部分成功（前 3 槽 P0 成功，第 4 槽保底 BG 失败且快照内无其他 BG）---
        queue_multi = DatabaseRunQueue(sessions, max_parallel_subagents=4, policy=policy, clock=lambda: now_box[0])
        queue_multi._tier_wait_streak[3] = 4  # 再成功 3 个 P0 后第 4 槽触发保底低优
        now_box[0] = base + timedelta(seconds=40)
        p0_multi_ids: list[str] = []
        with tenant_scope(1):
            async with sessions.begin() as db:
                for idx in range(5):
                    r = await create_run(db, owner_id=101, input_text=f"multi-p0-{idx}")
                    r.create_time = now_box[0] + timedelta(seconds=idx)
                    p0_multi_ids.append(r.id)
        with tenant_scope(2):
            async with sessions.begin() as db:
                bg_m1 = await create_run(
                    db,
                    owner_id=201,
                    parent_run_id=p_bg.id,
                    execution_mode=RunExecutionMode.BACKGROUND.value,
                    trigger_source=RunTriggerSource.DELEGATION.value,
                    input_text="bg-m1",
                )
                bg_m1.create_time = now_box[0]

        orig_load_m = queue_multi._load_running_load
        raced_m = False

        async def _cancel_bg_m1_mid_claim(db: Any) -> Any:
            nonlocal raced_m
            snap = await orig_load_m(db)
            if not raced_m:
                raced_m = True
                with tenant_scope(2):
                    async with sessions.begin() as ext_db:
                        await request_cancel_by_system(ext_db, bg_m1.id)
            return snap

        queue_multi._load_running_load = _cancel_bg_m1_mid_claim  # type: ignore[method-assign]
        try:
            partial_batch = await queue_multi.claim_batch(4, include_approved=False, worker_id="w-multi")
        finally:
            queue_multi._load_running_load = orig_load_m  # type: ignore[method-assign]

        # 关键断言：前 3 槽 P0 成功提交，第 4 个保底低优槽绝不被 P0-4 抢走，streak 保持 7（未清零），租户 2 零虚假服务
        assert len(partial_batch) == 3
        assert [c.run.id for c in partial_batch] == p0_multi_ids[:3]
        assert queue_multi._tier_wait_streak[3] == 7
        assert queue_multi._tenant_vservice.get(2, 0) == 0
        assert queue_multi.metrics_snapshot().claimed_by_tenant.get(2, 0) == 0
        assert queue_multi.metrics_snapshot().conflict_skips_total == 1

        # 随后第二个合格后台任务 bg_m2 入队，下一个实际成功认领必须严格给 bg_m2（尽管还有 2 条 P0 排队！）
        with tenant_scope(2):
            async with sessions.begin() as db:
                bg_m2 = await create_run(
                    db,
                    owner_id=201,
                    parent_run_id=p_bg.id,
                    execution_mode=RunExecutionMode.BACKGROUND.value,
                    trigger_source=RunTriggerSource.DELEGATION.value,
                    input_text="bg-m2",
                )
                bg_m2.create_time = now_box[0] + timedelta(seconds=6)

        next_after_partial = await queue_multi.claim_batch(1, include_approved=False, worker_id="w-multi")
        assert [c.run.id for c in next_after_partial] == [bg_m2.id]
    finally:
        await engine.dispose()


@pytest.mark.anyio
async def test_issue47_same_container_subagent_cancelled_falls_back_to_sibling_respecting_cap(tmp_path: Path) -> None:
    """验证 max_parallel_subagents=1 时，若同容器主选子代理在 Phase 2 被取消，同批自动顺延认领同容器第二个子代理；
    若主选成功，则同批严守容量上限不超额认领第二个子代理。
    """
    engine = create_test_sqlite_engine(tmp_path / "issue47-subagent-fallback.db")
    sessions = async_sessionmaker(engine, expire_on_commit=False)
    try:
        base = shanghai_now(naive=True)
        queue = DatabaseRunQueue(sessions, max_parallel_subagents=1, clock=lambda: base + timedelta(seconds=10))
        with tenant_scope(1):
            async with sessions.begin() as db:
                parent = await create_run(db, owner_id=101, input_text="sub-parent")
                parent.state = RunState.INTERRUPTED
                sub1 = await create_run(
                    db,
                    owner_id=101,
                    parent_run_id=parent.id,
                    execution_mode=RunExecutionMode.SYNC.value,
                    trigger_source=RunTriggerSource.DELEGATION.value,
                    input_text="sub-1",
                )
                sub1.create_time = base + timedelta(seconds=1)
                sub2 = await create_run(
                    db,
                    owner_id=101,
                    parent_run_id=parent.id,
                    execution_mode=RunExecutionMode.SYNC.value,
                    trigger_source=RunTriggerSource.DELEGATION.value,
                    input_text="sub-2",
                )
                sub2.create_time = base + timedelta(seconds=2)
                sub3 = await create_run(
                    db,
                    owner_id=101,
                    parent_run_id=parent.id,
                    execution_mode=RunExecutionMode.SYNC.value,
                    trigger_source=RunTriggerSource.DELEGATION.value,
                    input_text="sub-3",
                )
                sub3.create_time = base + timedelta(seconds=3)

        orig_load = queue._load_running_load
        cancelled = False

        async def _cancel_sub1(db: Any) -> Any:
            nonlocal cancelled
            snap = await orig_load(db)
            if not cancelled:
                cancelled = True
                with tenant_scope(1):
                    async with sessions.begin() as ext_db:
                        await request_cancel_by_system(ext_db, sub1.id)
            return snap

        queue._load_running_load = _cancel_sub1  # type: ignore[method-assign]
        try:
            claimed = await queue.claim_batch(2, include_approved=False, worker_id="w-sub")
        finally:
            queue._load_running_load = orig_load  # type: ignore[method-assign]

        # sub1 被取消后顺延认领 sub2，且受 max_parallel_subagents=1 约束不会再同时认领 sub3
        assert [c.run.id for c in claimed] == [sub2.id]
        assert queue.metrics_snapshot().conflict_skips_total == 1
        assert queue.metrics_snapshot().claimed_total == 1
    finally:
        await engine.dispose()


@pytest.mark.anyio
@pytest.mark.parametrize("slot_limit", [1, 4])
async def test_issue47_sustained_backlog_metrics_1_slot_and_4_slot_fresh_vs_aged(
    tmp_path: Path,
    slot_limit: int,
) -> None:
    """核心验收 ②：1 槽与 4 槽在持续补充双租户高低优请求（非排空后！）期间的滑动窗口份额、
    最长等待、P95/P99 延迟、吞吐及刚入队 vs 老化任务区分验证。
    """
    engine = create_test_sqlite_engine(tmp_path / f"issue47-sustained-{slot_limit}.db")
    sessions = async_sessionmaker(engine, expire_on_commit=False)
    try:
        base = shanghai_now(naive=True)
        now_box = [base]
        policy = FairSchedulingPolicy(aging_step_seconds=180.0, background_min_share_interval=8)
        queue = DatabaseRunQueue(sessions, max_parallel_subagents=8, policy=policy, clock=lambda: now_box[0])

        with tenant_scope(2):
            async with sessions.begin() as db:
                t2_parent = await create_run(db, owner_id=200, input_text="t2-bg-parent")
                t2_parent.state = RunState.INTERRUPTED
                t2_parent_id = t2_parent.id

        pending_p0_ids: set[str] = set()
        pending_fresh_bg_ids: set[str] = set()
        pending_aged_bg_ids: set[str] = set()
        enqueued_at: dict[str, datetime] = {}
        category_of: dict[str, str] = {}

        # 预注入持续竞争积压：保证整个测量窗口内双租户高低优队列始终处于“持续非空积压”状态（绝非排空后统计！）
        async def _replenish_queues(tick_idx: int, current_now: datetime) -> None:
            # 维持租户 1 始终至少有 slot_limit + 4 条新鲜 P0 交互积压
            need_p0 = max(0, (slot_limit + 4) - len(pending_p0_ids))
            if need_p0 > 0:
                with tenant_scope(1):
                    async with sessions.begin() as db:
                        for j in range(need_p0):
                            r = await create_run(db, owner_id=101 + (j % 2), input_text=f"p0-t{tick_idx}-{j}")
                            r.create_time = current_now
                            pending_p0_ids.add(r.id)
                            enqueued_at[r.id] = current_now
                            category_of[r.id] = "p0_interactive"

            # 维持租户 2 始终至少有 slot_limit + 2 条“刚入队新鲜 P2”积压（create_time 始终 < 180s）
            need_fresh_bg = max(0, (slot_limit + 2) - len(pending_fresh_bg_ids))
            if need_fresh_bg > 0:
                with tenant_scope(2):
                    async with sessions.begin() as db:
                        for j in range(need_fresh_bg):
                            r = await create_run(
                                db,
                                owner_id=201,
                                parent_run_id=t2_parent_id,
                                execution_mode=RunExecutionMode.BACKGROUND.value,
                                trigger_source=RunTriggerSource.DELEGATION.value,
                                input_text=f"fresh-bg-t{tick_idx}-{j}",
                            )
                            r.create_time = current_now
                            pending_fresh_bg_ids.add(r.id)
                            enqueued_at[r.id] = current_now
                            category_of[r.id] = "p2_fresh"

            # 每隔固定轮次注入 1 条已等待 600s（>= 540s 晋升 Tier 0）的老化 P2 任务，验证与刚入队 P2 的统计区分
            if tick_idx in (6, 12, 18) and len(pending_aged_bg_ids) == 0:
                aged_ts = current_now - timedelta(seconds=600)
                with tenant_scope(2):
                    async with sessions.begin() as db:
                        r = await create_run(
                            db,
                            owner_id=202,
                            automation_id=f"auto-aged-{tick_idx}",
                            input_text=f"aged-bg-t{tick_idx}",
                        )
                        r.create_time = aged_ts
                        pending_aged_bg_ids.add(r.id)
                        enqueued_at[r.id] = aged_ts
                        category_of[r.id] = "p2_aged"

        # 1 槽跑 64 轮（64 槽）、4 槽跑 24 轮（96 槽）；每轮时钟推进 1s（总时长 <= 64s < 180s，
        # 确保 p2_fresh 全程从未触发 180s 老化，纯靠 8 槽保底配额兑现；p2_aged 则靠等待老化晋升）
        total_ticks = 64 if slot_limit == 1 else 24
        claimed_sequence: list[tuple[int, str, float]] = []  # (tenant_id, category, wait_seconds)
        waits_by_cat: dict[str, list[float]] = {"p0_interactive": [], "p2_fresh": [], "p2_aged": []}
        slots_by_cat: Counter[str] = Counter()

        for tick in range(total_ticks):
            now_box[0] = base + timedelta(seconds=tick)
            await _replenish_queues(tick, now_box[0])

            # 验证本轮认领前双租户高低优队列均为非空积压
            assert len(pending_p0_ids) >= slot_limit
            assert len(pending_fresh_bg_ids) >= slot_limit

            batch = await queue.claim_batch(slot_limit, include_approved=False, worker_id=f"w-sus-{slot_limit}")
            assert len(batch) == slot_limit, f"持续积压期间应满额吞吐 {slot_limit} 槽，实际={len(batch)}"

            for item in batch:
                rid = item.run.id
                cat = category_of[rid]
                wait_s = max(0.0, (now_box[0] - enqueued_at[rid]).total_seconds())
                claimed_sequence.append((item.run.tenant_id, cat, wait_s))
                waits_by_cat[cat].append(wait_s)
                slots_by_cat[cat] += 1
                pending_p0_ids.discard(rid)
                pending_fresh_bg_ids.discard(rid)
                pending_aged_bg_ids.discard(rid)
                with tenant_scope(item.run.tenant_id):
                    async with sessions.begin() as db:
                        await complete_run(db, rid, attempt_from_run(item.run), final_text="ok")

        # 确认测量结束时队列依然处于积压状态（严格证明统计采自持续竞争期间，而非排空之后！）
        assert len(pending_p0_ids) > 0 and len(pending_fresh_bg_ids) > 0

        total_claimed = len(claimed_sequence)
        assert total_claimed == total_ticks * slot_limit

        # 滑动窗口份额统计（窗口大小 = 16 个连续实际认领槽位）
        window_size = 16
        window_t2_shares: list[float] = []
        window_fresh_bg_shares: list[float] = []
        for start in range(0, total_claimed - window_size + 1):
            win = claimed_sequence[start : start + window_size]
            t2_cnt = sum(1 for tid, _, _ in win if tid == 2)
            fresh_bg_cnt = sum(1 for _, cat, _ in win if cat == "p2_fresh")
            window_t2_shares.append(t2_cnt / window_size)
            window_fresh_bg_shares.append(fresh_bg_cnt / window_size)

        # 每个 16 槽滑动窗口内，低优/租户 2 至少应获 >= 1/16（按 8 槽保底，16 槽窗口至少 2 槽 = 12.5%，
        # 扣除 aged 插入导致连续计数的边界扰动也严格 >= 1/16 且全局新鲜 P2 份额 >= 10%）
        assert min(window_t2_shares) >= 2 / window_size, f"16槽滑动窗口租户2最低份额不足: {min(window_t2_shares):.3f}"
        assert slots_by_cat["p2_fresh"] >= (total_claimed - slots_by_cat["p2_aged"]) // policy.background_min_share_interval - 1
        assert slots_by_cat["p2_aged"] == 3, f"3 条老化 600s 任务必须在持续积压期间全部立即获认领，实际={slots_by_cat['p2_aged']}"
        assert slots_by_cat["p0_interactive"] / total_claimed >= 0.75

        # 核对 DatabaseRunQueue 可观测快照精确区分“基础层级 P2”与“老化晋升后有效层级 Tier 0”
        snap = queue.metrics_snapshot()
        assert snap.claimed_total == total_claimed
        assert snap.conflict_skips_total == 0
        assert snap.tx_rollbacks_total == 0
        assert snap.claimed_by_base_tier[3] == slots_by_cat["p2_fresh"] + slots_by_cat["p2_aged"]
        assert snap.claimed_by_effective_tier[3] == slots_by_cat["p2_fresh"]
        assert snap.claimed_by_effective_tier[0] == slots_by_cat["p2_aged"]
        assert snap.claimed_by_tenant == {1: slots_by_cat["p0_interactive"], 2: slots_by_cat["p2_fresh"] + slots_by_cat["p2_aged"]}

        logger.info(
            "[Issue47-Sustained-Slot={}] total_claimed={} throughput_per_tick={} "
            "p0={} ({:.1%}) fresh_bg={} ({:.1%}) aged_bg={} "
            "win16_t2_share(min/avg/max)=({:.1%}/{:.1%}/{:.1%}) "
            "p0_wait_s(max/p95/p99)=({:.1f}/{:.1f}/{:.1f}) "
            "fresh_bg_wait_s(max/p95/p99)=({:.1f}/{:.1f}/{:.1f}) "
            "metrics_effective_tiers={} metrics_base_tiers={}",
            slot_limit,
            total_claimed,
            slot_limit,
            slots_by_cat["p0_interactive"],
            slots_by_cat["p0_interactive"] / total_claimed,
            slots_by_cat["p2_fresh"],
            slots_by_cat["p2_fresh"] / total_claimed,
            slots_by_cat["p2_aged"],
            min(window_t2_shares),
            sum(window_t2_shares) / len(window_t2_shares),
            max(window_t2_shares),
            max(waits_by_cat["p0_interactive"]),
            _percentile(waits_by_cat["p0_interactive"], 0.95),
            _percentile(waits_by_cat["p0_interactive"], 0.99),
            max(waits_by_cat["p2_fresh"]),
            _percentile(waits_by_cat["p2_fresh"], 0.95),
            _percentile(waits_by_cat["p2_fresh"], 0.99),
            snap.claimed_by_effective_tier,
            snap.claimed_by_base_tier,
        )
    finally:
        await engine.dispose()


@pytest.mark.anyio
async def test_issue47_worker_restart_cold_start_and_over_capacity_eviction_regression(tmp_path: Path) -> None:
    """核心验收 ④：
    1) Worker 重启冷启动（新建 DatabaseRunQueue 实例，内存状态全空）：
       - 数据库权威等待老化（>=540s）在重启后首轮立即生效；
       - 数据库权威 RUNNING 在途负载快照在重启后首轮立即优先服务低在途租户；
       - 新鲜低优任务在重启后至多 8 槽内重新建立保底配额；
    2) 超追踪容量淘汰：max_tracked_tenants=4 / max_tracked_owners=6 / max_service_credit=8 下
       多租户轮番竞争时状态字典严格有界、高欠账重度租户不被低欠账非活跃租户误挤出、且淘汰计数可观测。
    """
    engine = create_test_sqlite_engine(tmp_path / "issue47-restart-eviction.db")
    sessions = async_sessionmaker(engine, expire_on_commit=False)
    try:
        base = shanghai_now(naive=True)
        now_box = [base]
        policy = FairSchedulingPolicy(aging_step_seconds=180.0, background_min_share_interval=8)

        # 旧 Worker 跑完 5 个租户 1 P0 后模拟重启
        old_queue = DatabaseRunQueue(sessions, max_parallel_subagents=4, policy=policy, clock=lambda: now_box[0])
        with tenant_scope(1):
            async with sessions.begin() as db:
                # 留 2 条租户 1 活跃 RUNNING 任务在数据库中，模拟跨重启在途负载
                for idx in range(2):
                    running_r = await create_run(db, owner_id=101, input_text=f"inflight-t1-{idx}")
                    await claim_run(db, running_r.id, worker_id="w-alive-peer")
                p0_old = await create_run(db, owner_id=101, input_text="old-p0")
                p0_old.create_time = base
        await old_queue.claim_batch(1, include_approved=False, worker_id="w-before-restart")

        # 模拟重启：构造全新 DatabaseRunQueue（内存 _tier_wait_streak / _tenant_vservice 归零）
        now_box[0] = base + timedelta(seconds=10)
        restarted_queue = DatabaseRunQueue(sessions, max_parallel_subagents=4, policy=policy, clock=lambda: now_box[0])
        assert restarted_queue.metrics_snapshot().claimed_total == 0
        assert restarted_queue._tenant_vservice == {}

        with tenant_scope(1):
            async with sessions.begin() as db:
                t1_p0_q = await create_run(db, owner_id=101, input_text="t1-p0-after-restart")
                t1_p0_q.create_time = now_box[0] - timedelta(seconds=5)
        with tenant_scope(2):
            async with sessions.begin() as db:
                t2_aged_bg = await create_run(db, owner_id=201, automation_id="auto-aged-restart", input_text="t2-aged-1h")
                t2_aged_bg.create_time = now_box[0] - timedelta(hours=1)
                t2_p0_q = await create_run(db, owner_id=202, input_text="t2-p0-after-restart")
                t2_p0_q.create_time = now_box[0]

        # 重启后首轮：等待 1 小时的 P2 靠 DB 权威时间戳晋升 Tier 0 立即胜出
        b1 = await restarted_queue.claim_batch(1, include_approved=False, worker_id="w-restarted")
        assert [c.run.id for c in b1] == [t2_aged_bg.id]
        with tenant_scope(2):
            async with sessions.begin() as db:
                await complete_run(db, t2_aged_bg.id, attempt_from_run(b1[0].run), final_text="ok")

        # 重启后第二轮：租户 1 有 2 条 RUNNING 在途，租户 2 有 0 条 RUNNING -> 靠 DB 在途负载快照立即优先服务租户 2
        b2 = await restarted_queue.claim_batch(1, include_approved=False, worker_id="w-restarted")
        assert [c.run.id for c in b2] == [t2_p0_q.id]
        with tenant_scope(2):
            async with sessions.begin() as db:
                await complete_run(db, t2_p0_q.id, attempt_from_run(b2[0].run), final_text="ok")

        # 重启后第三轮：连续新鲜 P0 洪峰下，新鲜 P2 在 <= 8 槽内重建保底配额
        fresh_queue = DatabaseRunQueue(sessions, max_parallel_subagents=4, policy=policy, clock=lambda: now_box[0])
        with tenant_scope(3):
            async with sessions.begin() as db:
                t3_fresh_bg = await create_run(db, owner_id=301, automation_id="auto-fresh-restart", input_text="t3-fresh")
                t3_fresh_bg.create_time = now_box[0]
        got_t3_slot: int | None = None
        for step in range(1, 9):
            now_box[0] = base + timedelta(seconds=20 + step)
            with tenant_scope(1):
                async with sessions.begin() as db:
                    r = await create_run(db, owner_id=101, input_text=f"cold-p0-{step}")
                    r.create_time = now_box[0]
            b = await fresh_queue.claim_batch(1, include_approved=False, worker_id="w-cold")
            assert len(b) == 1
            if b[0].run.id == t3_fresh_bg.id:
                got_t3_slot = step
            with tenant_scope(b[0].run.tenant_id):
                async with sessions.begin() as db:
                    await complete_run(db, b[0].run.id, attempt_from_run(b[0].run), final_text="ok")
            if got_t3_slot is not None:
                break
        assert got_t3_slot is not None and got_t3_slot <= policy.background_min_share_interval

        # --- 超追踪容量淘汰回归（走真实生产 claim_batch 入口）---
        evict_engine = create_test_sqlite_engine(tmp_path / "issue47-eviction-bounded.db")
        evict_sessions = async_sessionmaker(evict_engine, expire_on_commit=False)
        try:
            tight_policy = FairSchedulingPolicy(
                aging_step_seconds=180.0,
                background_min_share_interval=8,
                max_service_credit=8,
                max_tracked_tenants=4,
                max_tracked_owners=6,
            )
            evict_q = DatabaseRunQueue(evict_sessions, policy=tight_policy, clock=lambda: base)

            # 先让重度租户 1（P0）在租户 2（P2 排队竞争）在场时连续认领 6 槽，累计 6 点虚拟服务欠账
            with tenant_scope(2):
                async with evict_sessions.begin() as db:
                    r_peer_bg = await create_run(db, owner_id=20, automation_id="peer-bg", input_text="peer-2-bg")
                    r_peer_bg.create_time = base
            for idx in range(6):
                with tenant_scope(1):
                    async with evict_sessions.begin() as db:
                        r_heavy = await create_run(db, owner_id=10, input_text=f"heavy-1-{idx}")
                        r_heavy.create_time = base + timedelta(seconds=idx)
                batch_h = await evict_q.claim_batch(1, include_approved=False, worker_id="w-evict")
                assert len(batch_h) == 1 and batch_h[0].run.tenant_id == 1
                with tenant_scope(1):
                    async with evict_sessions.begin() as db:
                        await complete_run(db, batch_h[0].run.id, attempt_from_run(batch_h[0].run), final_text="ok")
            assert evict_q._tenant_vservice.get(1, 0) == 6

            # 撤销租户 2 的陪跑任务，让 12 组轻度租户轮番竞争（每租户仅 1 点服务），触发超 max_tracked_tenants=4 淘汰
            with tenant_scope(2):
                async with evict_sessions.begin() as db:
                    await request_cancel_by_system(db, r_peer_bg.id)

            for tid in range(3, 15):
                with tenant_scope(tid):
                    async with evict_sessions.begin() as db:
                        r_cur = await create_run(db, owner_id=tid * 10 + 1, input_text=f"light-{tid}-a")
                        r_cur.create_time = base
                        r_cur2 = await create_run(db, owner_id=tid * 10 + 2, input_text=f"light-{tid}-b")
                        r_cur2.create_time = base + timedelta(seconds=1)
                with tenant_scope(tid + 100):
                    async with evict_sessions.begin() as db:
                        r_other = await create_run(db, owner_id=(tid + 100) * 10, input_text=f"light-other-{tid}")
                        r_other.create_time = base + timedelta(seconds=2)
                batch_l = await evict_q.claim_batch(1, include_approved=False, worker_id="w-evict")
                assert len(batch_l) == 1 and batch_l[0].run.tenant_id == tid
                with tenant_scope(tid):
                    async with evict_sessions.begin() as db:
                        await complete_run(db, batch_l[0].run.id, attempt_from_run(batch_l[0].run), final_text="ok")
                        await request_cancel_by_system(db, r_cur2.id)
                with tenant_scope(tid + 100):
                    async with evict_sessions.begin() as db:
                        await request_cancel_by_system(db, r_other.id)
                snap_e = evict_q.metrics_snapshot()
                assert len(snap_e.tracked_tenant_vservice) <= tight_policy.max_tracked_tenants
                assert snap_e.tracked_owner_vservice_count <= tight_policy.max_tracked_owners
                assert len(snap_e.claimed_by_tenant) <= tight_policy.max_tracked_tenants
                assert all(v <= tight_policy.max_service_credit for v in snap_e.tracked_tenant_vservice.values())

            final_snap = evict_q.metrics_snapshot()
            assert final_snap.vservice_tenant_evictions_total > 0
            assert final_snap.vservice_owner_evictions_total > 0
            # 优先淘汰低欠账非活跃租户，重度租户 1 的高欠账记录仍被保留
            assert final_snap.tracked_tenant_vservice.get(1, 0) == 6
        finally:
            await evict_engine.dispose()
    finally:
        await engine.dispose()


@pytest.mark.slow
@pytest.mark.anyio
async def test_pg16_issue47_dual_worker_barrier_competition_zero_double_claim_and_zero_phantom_service() -> None:
    """核心验收 ③（真实隔离 PG16 127.0.0.1:15433）：
    双 Worker 同步屏障竞争，混入：
    - 7 高优后第 8 槽低优候选被对端 Worker 抢走 -> 顺延至第二个合格低优任务，零虚假服务；
    - 审批恢复（INTERRUPTED + RESOLVED）；
    - 队列过期任务（queue_expires_at <= now）；
    - 租户并发上限（PG 建议锁 + run_claim_guard 拦截超限，触发同批跨租户顺延）；
    - Worker 优雅排空退回重排（requeue_run_for_drain）与子代理容器槽位并发上限。
    严格验证零双重认领、零虚假服务、零连接泄漏，finally 中 dispose + DROP DATABASE。
    """
    db_name = f"yp_issue47_{uuid4().hex[:10]}"
    urls = _pg_urls(db_name)
    if urls is None:
        pytest.skip("当前环境未配置 PostgreSQL 连接，跳过 PG16 双 Worker 同步屏障验证")
    admin_url, test_url = urls
    admin_engine = create_async_engine(admin_url, isolation_level="AUTOCOMMIT")
    try:
        async with admin_engine.connect() as conn:
            await conn.execute(text(f'CREATE DATABASE "{db_name}" TEMPLATE template0 ENCODING \'UTF8\''))
    except Exception as exc:
        await admin_engine.dispose()
        pytest.skip(f"PostgreSQL 不可用，跳过 PG16 双 Worker 同步屏障验证: {exc}")

    prev_max_parallel_subagents = get_max_parallel_subagents()
    test_engine = create_async_engine(test_url, pool_size=12, max_overflow=4)
    sessions = async_sessionmaker(test_engine, expire_on_commit=False)
    tenant_cap_guard_name = f"issue47_pg_tenant_cap_{uuid4().hex[:8]}"
    tenant_cap_limit: dict[int, int] = {}

    async def _tenant_concurrency_cap_guard(db: AsyncSession, run: AgentRun) -> None:
        cap = tenant_cap_limit.get(int(run.tenant_id))
        if cap is None:
            return
        await db.execute(
            text("SELECT pg_advisory_xact_lock(hashtext(:k))"),
            {"k": f"issue47_tenant_cap:{int(run.tenant_id)}"},
        )
        running_cnt = int(
            await db.scalar(
                select(func.count(AgentRun.id)).where(
                    AgentRun.tenant_id == int(run.tenant_id),
                    AgentRun.is_deleted == 0,
                    AgentRun.id != run.id,
                    AgentRun.state == RunState.RUNNING,
                )
            )
            or 0
        )
        if running_cnt >= cap:
            raise RunConflictError(f"租户 {run.tenant_id} 并发运行已达上限 {cap}")

    try:
        register_delegation_plugins()
        set_max_parallel_subagents(2)
        async with test_engine.begin() as conn:
            await conn.execute(text("CREATE EXTENSION IF NOT EXISTS vector"))
            await conn.execute(text("CREATE EXTENSION IF NOT EXISTS pg_trgm"))
            await conn.run_sync(Base.metadata.create_all)

        sess_t1 = str(uuid4())
        thread_t1 = str(uuid4())
        sess_t2 = str(uuid4())
        thread_t2 = str(uuid4())

        async with sessions.begin() as db:
            db.add_all(
                [
                    Tenant(id=1, slug="t1-i47", name="租户1", status=1, is_deleted=0),
                    Tenant(id=2, slug="t2-i47", name="租户2", status=1, is_deleted=0),
                    Admin(id=1, username="u1_i47", password="x", role=UserRole.USER, status=1, is_deleted=0),
                    Admin(id=2, username="u2_i47", password="x", role=UserRole.USER, status=1, is_deleted=0),
                ]
            )
            await db.flush()
            with tenant_scope(1):
                db.add_all(
                    [
                        TenantMember(tenant_id=1, user_id=1, status=1, is_deleted=0),
                        AgentSession(id=sess_t1, tenant_id=1, owner_id=1, thread_id=thread_t1, title="T1会话", archived=False, version=1),
                    ]
                )
                await db.flush()
            with tenant_scope(2):
                db.add_all(
                    [
                        TenantMember(tenant_id=2, user_id=2, status=1, is_deleted=0),
                        AgentSession(id=sess_t2, tenant_id=2, owner_id=2, thread_id=thread_t2, title="T2会话", archived=False, version=1),
                    ]
                )
                await db.flush()

        base = shanghai_now(naive=True)
        policy = FairSchedulingPolicy(aging_step_seconds=180.0, background_min_share_interval=8)
        w1_queue = DatabaseRunQueue(sessions, max_parallel_subagents=2, policy=policy)
        w2_queue = DatabaseRunQueue(sessions, max_parallel_subagents=2, policy=policy)

        # --- 阶段 1：Worker 1 连续成功认领 7 条租户 1 P0 交互任务，使低优保底连续计数达到 7 ---
        with tenant_scope(2):
            async with sessions.begin() as db:
                t2_parent = await create_run(db, owner_id=2, input_text="pg-t2-parent")
                t2_parent.state = RunState.INTERRUPTED
                t2_parent_id = t2_parent.id
                bg1 = await create_run(
                    db,
                    owner_id=2,
                    parent_run_id=t2_parent_id,
                    execution_mode=RunExecutionMode.BACKGROUND.value,
                    trigger_source=RunTriggerSource.DELEGATION.value,
                    input_text="pg-bg-1",
                )
                bg1.create_time = base - timedelta(seconds=10)
                bg2 = await create_run(
                    db,
                    owner_id=2,
                    parent_run_id=t2_parent_id,
                    execution_mode=RunExecutionMode.BACKGROUND.value,
                    trigger_source=RunTriggerSource.DELEGATION.value,
                    input_text="pg-bg-2",
                )
                bg2.create_time = base - timedelta(seconds=9)
                bg1_id, bg2_id = bg1.id, bg2.id

        for idx in range(7):
            with tenant_scope(1):
                async with sessions.begin() as db:
                    r = await create_run(db, owner_id=1, input_text=f"pg-p0-{idx}")
                    r.create_time = base + timedelta(seconds=idx)
            claimed = await w1_queue.claim_batch(1, include_approved=False, worker_id="pg-w1")
            assert len(claimed) == 1 and claimed[0].run.tenant_id == 1
            with tenant_scope(1):
                async with sessions.begin() as db:
                    await complete_run(db, claimed[0].run.id, attempt_from_run(claimed[0].run), final_text="ok")

        assert w1_queue._tier_wait_streak[3] == 7
        assert w1_queue._tenant_vservice.get(1, 0) == 7

        # 入队租户 1 的 P0-8，然后让 Worker 1（streak=7 目标 BG-1）与 Worker 2（直接抢占 BG-1）在 PG16 同步屏障并发碰撞
        with tenant_scope(1):
            async with sessions.begin() as db:
                p0_8 = await create_run(db, owner_id=1, input_text="pg-p0-8")
                p0_8.create_time = base + timedelta(seconds=10)
                p0_8_id = p0_8.id

        race_barrier = asyncio.Barrier(2)

        async def _w1_claim_8th() -> list[str]:
            # 在 Phase 1 扫描完成后、Phase 2 开始前同步等待 Worker 2，确保真实 PG16 并发碰撞 BG-1
            orig_load = w1_queue._load_running_load
            waited = False

            async def _load_with_barrier(db: AsyncSession) -> RunningLoadSnapshot:
                nonlocal waited
                snap = await orig_load(db)
                if not waited:
                    waited = True
                    await race_barrier.wait()
                return snap

            w1_queue._load_running_load = _load_with_barrier  # type: ignore[method-assign]
            try:
                res = await w1_queue.claim_batch(1, include_approved=False, worker_id="pg-w1")
                return [item.run.id for item in res]
            finally:
                w1_queue._load_running_load = orig_load  # type: ignore[method-assign]

        async def _w2_steal_bg1() -> str | None:
            await race_barrier.wait()
            with tenant_scope(2):
                try:
                    async with sessions.begin() as db:
                        stolen = await claim_run(db, bg1_id, worker_id="pg-w2-steal")
                        return stolen.id
                except RunConflictError:
                    return None

        w1_8th_ids, w2_stolen_id = await asyncio.gather(_w1_claim_8th(), _w2_steal_bg1())
        assert len(w1_8th_ids) == 1
        assert w1_8th_ids[0] in (bg1_id, bg2_id), f"第 8 槽必须兑现给后台任务 BG-1/BG-2，实际={w1_8th_ids} (p0_8={p0_8_id})"
        if w2_stolen_id == bg1_id:
            # Worker 2 成功抢走 BG-1 -> Worker 1 必须在同批内顺延认领 BG-2，零双重认领且零虚假服务！
            assert w1_8th_ids == [bg2_id]
            assert w1_queue.metrics_snapshot().conflict_skips_total >= 1
        else:
            # Worker 1 先拿到 BG-1 -> Worker 2 抢占失败，零双重认领
            assert w1_8th_ids == [bg1_id]
            assert w2_stolen_id is None
        assert w1_queue.metrics_snapshot().claimed_total == 8
        assert w1_queue.metrics_snapshot().claimed_by_tenant == {1: 7, 2: 1}
        assert w1_queue._tenant_vservice.get(1, 0) == 6
        assert w1_queue._tenant_vservice.get(2, 0) == 0

        # 清理阶段 1 活跃运行
        async with sessions() as db:
            active_rows = (
                await db.scalars(select(AgentRun).where(AgentRun.id.in_([bg1_id, bg2_id]), AgentRun.state == RunState.RUNNING))
            ).all()
        for r in active_rows:
            with tenant_scope(r.tenant_id):
                async with sessions.begin() as db:
                    await complete_run(db, r.id, attempt_from_run(r), final_text="done-s1")

        # --- 阶段 2：混入审批恢复、过期任务、租户并发上限、Worker 排空退回的双 Worker 同步屏障竞争 ---
        register_run_claim_guard(tenant_cap_guard_name, _tenant_concurrency_cap_guard)
        tenant_cap_limit[1] = 2  # 租户 1 最多同时 2 条 RUNNING

        approved_id: str
        expired_id: str
        drain_target_id: str
        t1_burst_ids: list[str] = []
        t2_normal_ids: list[str] = []

        with tenant_scope(1):
            async with sessions.begin() as db:
                # 1) 4 条租户 1 P0 任务（含 1 条将在 Phase 2 前触发过期的任务 + 3 条受租户并发上限=2 约束的任务）
                for idx in range(3):
                    r = await create_run(db, owner_id=1, input_text=f"pg-cap-t1-{idx}")
                    r.create_time = base + timedelta(seconds=20 + idx)
                    t1_burst_ids.append(r.id)
                exp_run = await create_run(db, owner_id=1, input_text="pg-expired-run", max_queue_wait_seconds=10)
                exp_run.create_time = base + timedelta(seconds=19)
                # 设置为已过期，验证 Phase 1 过滤 + 再造 1 条 Phase 2 临门过期
                exp_run.queue_expires_at = shanghai_now(naive=True) - timedelta(seconds=5)
                expired_id = exp_run.id

                # 2) 1 条待排空退回任务（先被 w1 认领，再 drain 退回 QUEUED，再被双 Worker 争抢）
                dr = await create_run(db, owner_id=1, input_text="pg-drain-run")
                dr_claimed = await claim_run(db, dr.id, worker_id="pg-w-draining")
                dr_requeued = await requeue_run_for_drain(
                    db,
                    dr.id,
                    attempt_from_run(dr_claimed),
                    checkpoint_id="ckpt-pg-drain",
                )
                assert dr_requeued is not None and dr_requeued.state == RunState.QUEUED
                drain_target_id = dr.id

        with tenant_scope(2):
            async with sessions.begin() as db:
                # 3) 1 条已审批通过待恢复的 INTERRUPTED 任务（老化 10 分钟晋升 Tier 0）
                app_r = await create_run(db, owner_id=2, input_text="pg-approved-resume")
                app_c = await claim_run(db, app_r.id, worker_id="pg-w-init")
                app_c.state = RunState.INTERRUPTED
                app_c.checkpoint_id = "ckpt-pg-app-1"
                app_c.worker_id = None
                app_c.lease_token = None
                app_c.lease_expires_at = None
                app_c.create_time = base - timedelta(hours=1)
                app_c.update_time = base - timedelta(seconds=600)
                db.add(
                    RunInterrupt(
                        id=f"intr-{uuid4().hex[:10]}",
                        tenant_id=2,
                        run_id=app_c.id,
                        owner_id=2,
                        checkpoint_id="ckpt-pg-app-1",
                        kind=InterruptKind.TOOL_APPROVAL,
                        state=InterruptState.RESOLVED,
                        payload={},
                        resolution={"approved": True},
                    )
                )
                approved_id = app_c.id

                # 4) 3 条租户 2 常规任务（验证租户 1 触顶并发上限=2 时同批顺延至租户 2，绝不饥饿也不记虚假服务）
                for idx in range(3):
                    r = await create_run(db, owner_id=2, input_text=f"pg-t2-normal-{idx}")
                    r.create_time = base + timedelta(seconds=25 + idx)
                    t2_normal_ids.append(r.id)

        # 双 Worker 同步屏障并发认领（每 Worker limit=4）
        mix_barrier = asyncio.Barrier(2)
        w1_before = w1_queue.metrics_snapshot().claimed_total
        w2_before = w2_queue.metrics_snapshot().claimed_total

        async def _barrier_claim(q: DatabaseRunQueue, wid: str) -> list[tuple[str, int, bool]]:
            await mix_barrier.wait()
            batch = await q.claim_batch(4, include_approved=True, worker_id=wid)
            return [(item.run.id, int(item.run.tenant_id), item.resumed) for item in batch]

        w1_mix, w2_mix = await asyncio.gather(
            _barrier_claim(w1_queue, "pg-w1"),
            _barrier_claim(w2_queue, "pg-w2"),
        )
        all_mix_ids = [rid for rid, _, _ in (*w1_mix, *w2_mix)]
        # 1) 严格零双重认领
        assert len(all_mix_ids) == len(set(all_mix_ids)), f"检测到双重认领: w1={w1_mix}, w2={w2_mix}"
        # 2) 已过期任务绝不被认领
        assert expired_id not in all_mix_ids
        # 3) 老化已审批恢复任务必须成功恢复（resumed=True）
        approved_hits = [item for item in (*w1_mix, *w2_mix) if item[0] == approved_id]
        assert len(approved_hits) == 1 and approved_hits[0][2] is True
        # 4) 租户 1 严格遵守并发上限=2（至多 2 条同时 RUNNING），且租户 2 任务不被租户 1 触顶阻断
        t1_claimed_now = [rid for rid, tid, _ in (*w1_mix, *w2_mix) if tid == 1]
        t2_claimed_now = [rid for rid, tid, _ in (*w1_mix, *w2_mix) if tid == 2]
        assert len(t1_claimed_now) <= 2, f"租户 1 超出并发上限 2: {t1_claimed_now}"
        assert len(t2_claimed_now) >= 2, f"租户 1 触顶时租户 2 应正常获得槽位: {t2_claimed_now}"

        # 5) 严格零虚假服务：每个 Worker 的 claimed_total 增量严格等于实际成功提交的条数
        w1_snap = w1_queue.metrics_snapshot()
        w2_snap = w2_queue.metrics_snapshot()
        assert w1_snap.claimed_total - w1_before == len(w1_mix)
        assert w2_snap.claimed_total - w2_before == len(w2_mix)
        assert sum(w1_snap.claimed_by_base_tier.values()) == w1_snap.claimed_total
        assert sum(w2_snap.claimed_by_base_tier.values()) == w2_snap.claimed_total
        assert (w1_snap.conflict_skips_total + w2_snap.conflict_skips_total) >= 1

        # 6) 释放本轮运行后继续排空剩余（含 drain_target_id、p0_8_id 与其余排队任务），确认全部可完成且零卡死
        for rid, tid, _ in (*w1_mix, *w2_mix):
            with tenant_scope(tid):
                async with sessions.begin() as db:
                    row = await db.get(AgentRun, rid)
                    assert row is not None and row.state == RunState.RUNNING
                    await complete_run(db, row.id, attempt_from_run(row), final_text="done-mix-1")

        # 解除上限前再跑一轮确认 drain_target_id 与剩余任务均能被正常认领（且 drain_target lease_epoch 递增）
        remaining_claimed: dict[str, AgentRun] = {}
        for _ in range(4):
            b_a = await w1_queue.claim_batch(2, include_approved=True, worker_id="pg-w1")
            b_b = await w2_queue.claim_batch(2, include_approved=True, worker_id="pg-w2")
            both = [*b_a, *b_b]
            if not both:
                break
            for item in both:
                assert item.run.id not in remaining_claimed
                remaining_claimed[item.run.id] = item.run
                with tenant_scope(item.run.tenant_id):
                    async with sessions.begin() as db:
                        await complete_run(db, item.run.id, attempt_from_run(item.run), final_text="done-mix-rest")

        all_completed_ids = set(all_mix_ids) | set(remaining_claimed.keys())
        assert drain_target_id in all_completed_ids
        assert p0_8_id in all_completed_ids
        assert set(t1_burst_ids).issubset(all_completed_ids)
        assert set(t2_normal_ids).issubset(all_completed_ids)
        assert expired_id not in all_completed_ids

        # 核验数据库内 drain_target_id 已完成且世代递增（>= 2）
        async with sessions() as db:
            final_drain = await db.get(AgentRun, drain_target_id)
            assert final_drain is not None
            assert final_drain.state == RunState.COMPLETED
            assert int(final_drain.lease_epoch or 0) >= 2

        logger.info(
            "[Issue47-PG16-DualWorker] w1_snap={} w2_snap={} mix_w1={} mix_w2={}",
            w1_queue.metrics_snapshot(),
            w2_queue.metrics_snapshot(),
            len(w1_mix),
            len(w2_mix),
        )
    finally:
        with suppress(Exception):
            set_max_parallel_subagents(prev_max_parallel_subagents)
        with suppress(Exception):
            unregister_run_claim_guard(tenant_cap_guard_name)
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


@pytest.mark.anyio
@pytest.mark.parametrize("conflict_count", [12, 16])
async def test_issue47_probe7_multislot_partial_conflict_17bg_claims_bg17_as_8th_actual_claim(
    tmp_path: Path,
    conflict_count: int,
) -> None:
    """回归 Probe 7：7 次连续 P0 后（streak=7），池内存在 20 条更早 P0 + 17 条 BG（bg1..bg17），
    4 槽 claim_batch 中 bg1..bg{conflict_count}（覆盖 12 冲突与超越旧 16 上限的 16 冲突）全部冲突、
    仅 bg17（及未冲突后缀）可认领时，第 8 个实际成功认领必须为 BG（当 bg1..bg16 均冲突时严格为 bg17），
    随后同批其余 3 槽再公平认领 P0，绝不允许预规划的 Slot 2..4 P0 抢占第 8 槽！
    """
    engine = create_test_sqlite_engine(tmp_path / f"issue47-probe7-c{conflict_count}.db")
    sessions = async_sessionmaker(engine, expire_on_commit=False)
    try:
        base = shanghai_now(naive=True)
        now_box = [base]
        policy = FairSchedulingPolicy(aging_step_seconds=180.0, background_min_share_interval=8)
        queue = DatabaseRunQueue(sessions, max_parallel_subagents=8, policy=policy, clock=lambda: now_box[0])

        # 预置 17 条 BG（bg1..bg17），时间戳刻意晚于即将入队的 P0 洪峰，同时验证饥饿层补扫窗口不受首轮 P0 遮蔽
        bg_ids: list[str] = []
        with tenant_scope(2):
            async with sessions.begin() as db:
                for idx in range(1, 18):
                    r = await create_run(
                        db,
                        owner_id=201,
                        automation_id=f"auto-probe7-{idx}",
                        input_text=f"bg-{idx}",
                    )
                    r.create_time = base + timedelta(seconds=60 + idx)
                    bg_ids.append(r.id)

        # 前 7 轮：连续 7 次成功认领 P0（streak[3] 严格达到 7）
        for idx in range(7):
            now_box[0] = base + timedelta(seconds=idx)
            with tenant_scope(1):
                async with sessions.begin() as db:
                    p0 = await create_run(db, owner_id=101, input_text=f"probe7-p0-warmup-{idx}")
                    p0.create_time = now_box[0]
            batch = await queue.claim_batch(1, include_approved=False, worker_id="w-probe7")
            assert len(batch) == 1 and batch[0].run.tenant_id == 1
            with tenant_scope(1):
                async with sessions.begin() as db:
                    await complete_run(db, batch[0].run.id, attempt_from_run(batch[0].run), final_text="ok")

        assert queue._tier_wait_streak[3] == 7

        # 入队 20 条更早的 P0 交互任务，使首轮 primary_rows(32) 仅装得下 20 P0 + bg1..bg12，验证饥饿层补扫把 bg13..bg17 带入池中
        now_box[0] = base + timedelta(seconds=90)
        p0_flood_ids: list[str] = []
        with tenant_scope(1):
            async with sessions.begin() as db:
                for idx in range(20):
                    p0 = await create_run(db, owner_id=101, input_text=f"probe7-p0-flood-{idx}")
                    p0.create_time = base + timedelta(seconds=20 + idx)
                    p0_flood_ids.append(p0.id)

        # Phase 1 读取在途负载后、Phase 2 尝试认领前，让前 conflict_count 条 BG 全部发生真实冲突；
        # 若 conflict_count==12，再取消 bg13..bg16 以确保唯一可认领的低优任务正是第 17 条 bg17
        conflict_targets = bg_ids[:16] if conflict_count == 16 else [*bg_ids[:12], *bg_ids[12:16]]
        bg17_id = bg_ids[16]
        orig_load = queue._load_running_load
        injected = False

        async def _inject_bg_conflicts(db: Any) -> Any:
            nonlocal injected
            snap = await orig_load(db)
            if not injected:
                injected = True
                with tenant_scope(2):
                    async with sessions.begin() as ext_db:
                        for idx_c, target_id in enumerate(conflict_targets):
                            if idx_c < conflict_count:
                                await claim_run(ext_db, target_id, worker_id="w-rival-probe7")
                            else:
                                await request_cancel_by_system(ext_db, target_id)
            return snap

        queue._load_running_load = _inject_bg_conflicts  # type: ignore[method-assign]
        try:
            batch_4 = await queue.claim_batch(4, include_approved=False, worker_id="w-probe7")
        finally:
            queue._load_running_load = orig_load  # type: ignore[method-assign]

        # 核心断言：第 8 个实际认领（batch_4[0]）必须是 bg17，随后 3 槽才是 P0，绝不允许 P0 抢占第 8 槽！
        assert len(batch_4) == 4
        assert batch_4[0].run.id == bg17_id, (
            f"第 8 个实际认领必须是 bg17 ({bg17_id})，实际={batch_4[0].run.id} (batch={[c.run.id for c in batch_4]})"
        )
        assert all(c.run.id in p0_flood_ids for c in batch_4[1:])
        snap = queue.metrics_snapshot()
        assert snap.claimed_total == 11
        assert snap.conflict_skips_total == len(conflict_targets)
        assert snap.claimed_by_tenant == {1: 10, 2: 1}
        assert snap.claimed_by_base_tier[3] == 1
        assert queue._tier_wait_streak[3] == 0
    finally:
        await engine.dispose()


@pytest.mark.anyio
async def test_issue47_all_scanned_bg_conflict_when_starving_claims_zero_p0_runs(tmp_path: Path) -> None:
    """回归 Probe 7 全冲突边界：streak=7 时 4 槽 claim_batch 中全部已扫描 BG 候选均冲突时，
    本批必须返回 0 条（绝不让任何 P0 抢占第 8 槽），streak 保持 7；随后新鲜 BG 入队后下一批立即兑现给该 BG。
    """
    engine = create_test_sqlite_engine(tmp_path / "issue47-all-bg-conflict.db")
    sessions = async_sessionmaker(engine, expire_on_commit=False)
    try:
        base = shanghai_now(naive=True)
        now_box = [base]
        policy = FairSchedulingPolicy(aging_step_seconds=180.0, background_min_share_interval=8)
        queue = DatabaseRunQueue(sessions, max_parallel_subagents=8, policy=policy, clock=lambda: now_box[0])

        bg_ids: list[str] = []
        with tenant_scope(2):
            async with sessions.begin() as db:
                for idx in range(1, 18):
                    r = await create_run(
                        db,
                        owner_id=201,
                        automation_id=f"auto-all-conflict-{idx}",
                        input_text=f"all-conflict-bg-{idx}",
                    )
                    r.create_time = base + timedelta(seconds=60 + idx)
                    bg_ids.append(r.id)

        for idx in range(7):
            now_box[0] = base + timedelta(seconds=idx)
            with tenant_scope(1):
                async with sessions.begin() as db:
                    p0 = await create_run(db, owner_id=101, input_text=f"ac-p0-warmup-{idx}")
                    p0.create_time = now_box[0]
            b = await queue.claim_batch(1, include_approved=False, worker_id="w-ac")
            assert len(b) == 1 and b[0].run.tenant_id == 1
            with tenant_scope(1):
                async with sessions.begin() as db:
                    await complete_run(db, b[0].run.id, attempt_from_run(b[0].run), final_text="ok")

        assert queue._tier_wait_streak[3] == 7

        now_box[0] = base + timedelta(seconds=90)
        p0_ids: list[str] = []
        with tenant_scope(1):
            async with sessions.begin() as db:
                for idx in range(5):
                    p0 = await create_run(db, owner_id=101, input_text=f"ac-p0-ready-{idx}")
                    p0.create_time = base + timedelta(seconds=20 + idx)
                    p0_ids.append(p0.id)

        orig_load = queue._load_running_load
        injected = False

        async def _steal_all_bgs(db: Any) -> Any:
            nonlocal injected
            snap = await orig_load(db)
            if not injected:
                injected = True
                with tenant_scope(2):
                    async with sessions.begin() as ext_db:
                        for target_id in bg_ids:
                            await claim_run(ext_db, target_id, worker_id="w-rival-all")
            return snap

        queue._load_running_load = _steal_all_bgs  # type: ignore[method-assign]
        try:
            empty_batch = await queue.claim_batch(4, include_approved=False, worker_id="w-ac")
        finally:
            queue._load_running_load = orig_load  # type: ignore[method-assign]

        # 关键断言：0 条 P0 被抢占认领，streak 严格保持 7，且全部 17 次冲突记入 conflict_skips_total
        assert empty_batch == [], f"全部扫描 BG 冲突时严禁任何 P0 抢占第 8 槽，实际={[c.run.id for c in empty_batch]}"
        assert queue._tier_wait_streak[3] == 7
        snap_mid = queue.metrics_snapshot()
        assert snap_mid.claimed_total == 7
        assert snap_mid.conflict_skips_total == 17
        assert snap_mid.claimed_by_tenant == {1: 7}

        # 新鲜 BG-18 入队后，下一批 4 槽认领必须立刻在第 1 槽（总第 8 槽）兑现给 BG-18，再继续认领 3 条 P0
        with tenant_scope(2):
            async with sessions.begin() as db:
                bg18 = await create_run(db, owner_id=201, automation_id="auto-all-conflict-18", input_text="bg-18-fresh")
                bg18.create_time = now_box[0]

        next_batch = await queue.claim_batch(4, include_approved=False, worker_id="w-ac")
        assert len(next_batch) == 4
        assert next_batch[0].run.id == bg18.id
        assert all(c.run.id in p0_ids for c in next_batch[1:])
        assert queue.metrics_snapshot().claimed_by_tenant == {1: 10, 2: 1}
    finally:
        await engine.dispose()
