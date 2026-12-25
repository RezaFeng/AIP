# -*- coding: utf-8 -*-
"""A5 多租户防饥饿公平调度、等待老化与保底服务份额验证（Issue #39 / Review #6424779920）。"""

from collections import deque
from datetime import datetime, timedelta
import math
from pathlib import Path
from types import SimpleNamespace

import pytest
from sqlalchemy import select
from sqlalchemy.ext.asyncio import async_sessionmaker

from app.core.concurrency import QoSLane, qos_lane_for_run
from app.core.enums.run import InterruptKind, InterruptState, RunExecutionMode, RunState, RunTriggerSource
from app.core.tenant import tenant_scope
from app.models.base import shanghai_now
from app.models.run import AgentRunEvent, RunInterrupt
from app.services.runtime.attempts import append_running_event, attempt_from_run, claim_run
from app.services.runtime.lifecycle import create_run
from app.services.worker.admission import (
    DatabaseRunQueue,
    FairSchedulingPolicy,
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


def _baseline_priority_tier(row: object) -> int:
    if getattr(row, "handoff_from_run_id", None) is not None:
        return 0
    if str(getattr(row, "trigger_source", "") or "").strip().lower() == RunTriggerSource.HANDOFF.value:
        return 0
    lane = qos_lane_for_run(row)
    if lane == QoSLane.P0_INTERACTIVE:
        return 1
    if lane == QoSLane.P1_SYNC_SUBAGENT:
        return 2
    return 3


def _strict_tier_select_baseline(rows: list[SimpleNamespace], limit: int) -> list[SimpleNamespace]:
    """旧版严格 `for tier in (0, 1, 2, 3)` 选择基线，用于复现 Issue #39 的 0/100 饿死现象。"""
    tiers: dict[int, list[SimpleNamespace]] = {0: [], 1: [], 2: [], 3: []}
    for row in rows:
        tiers[_baseline_priority_tier(row)].append(row)
    tenant_load: dict[int, int] = {}
    selected: list[SimpleNamespace] = []
    for tier in (0, 1, 2, 3):
        if len(selected) >= limit:
            break
        group = sorted(tiers[tier], key=lambda r: (r.create_time, r.id))
        by_tenant: dict[int, deque[SimpleNamespace]] = {}
        for row in group:
            by_tenant.setdefault(int(row.tenant_id), deque()).append(row)
        while len(selected) < limit and by_tenant:
            best_tid = min(by_tenant, key=lambda tid: (tenant_load.get(tid, 0), by_tenant[tid][0].create_time, by_tenant[tid][0].id))
            picked = by_tenant[best_tid].popleft()
            if not by_tenant[best_tid]:
                del by_tenant[best_tid]
            selected.append(picked)
            tenant_load[best_tid] = tenant_load.get(best_tid, 0) + 1
    return selected


def _percentile(values: list[float], p: float) -> float:
    if not values:
        return 0.0
    ordered = sorted(values)
    idx = min(len(ordered) - 1, max(0, math.ceil(len(ordered) * p) - 1))
    return ordered[idx]


def test_fair_scheduling_policy_defaults_and_validation() -> None:
    """验证精简后的 FairSchedulingPolicy 默认参数与扫描窗口计算。"""
    default_policy = FairSchedulingPolicy()
    assert default_policy.max_in_flight_per_tenant is None
    assert default_policy.max_in_flight_per_owner is None
    assert default_policy.scan_multiplier == 4
    assert default_policy.min_scan_window == 32
    assert default_policy.max_scan_window == 256
    assert default_policy.resolve_scan_limit(1) == 32
    assert default_policy.resolve_scan_limit(4) == 32
    assert default_policy.resolve_scan_limit(16) == 64
    assert default_policy.resolve_scan_limit(100) == 256


@pytest.mark.anyio
async def test_unified_cross_tier_tenant_owner_load_and_concurrency_caps(tmp_path: Path) -> None:
    """验证跨层统一在途负载均衡、每租户/每用户在途并发上限拦截、以及跨层子代理容器限额。"""
    base_now = shanghai_now(naive=True)
    policy = FairSchedulingPolicy()

    # 场景 1：租户 1 有 3 条 RUNNING 在途且达 max_in_flight_per_tenant=2 时，排队任务被拦截，租户 2 正常获槽
    engine1 = create_test_sqlite_engine(tmp_path / "a5-unified-s1.db")
    sessions1 = async_sessionmaker(engine1, expire_on_commit=False)
    try:
        cap_policy = FairSchedulingPolicy(max_in_flight_per_tenant=2, max_in_flight_per_owner=1)
        queue = DatabaseRunQueue(sessions1, max_parallel_subagents=2, policy=cap_policy, clock=lambda: base_now)
        with tenant_scope(1):
            async with sessions1.begin() as db:
                t1_u1_a = await create_run(db, owner_id=11, input_text="t1-u1-a")
                t1_u1_b = await create_run(db, owner_id=11, input_text="t1-u1-b")
                t1_u2_a = await create_run(db, owner_id=12, input_text="t1-u2-a")
                t1_u3_a = await create_run(db, owner_id=13, input_text="t1-u3-a")
                for idx, r in enumerate((t1_u1_a, t1_u1_b, t1_u2_a, t1_u3_a)):
                    r.create_time = base_now + timedelta(seconds=idx)
        with tenant_scope(2):
            async with sessions1.begin() as db:
                t2_u1_a = await create_run(db, owner_id=21, input_text="t2-u1-a")
                t2_u1_a.create_time = base_now + timedelta(seconds=10)

        picked = await queue.claim_batch(5, include_approved=False)
        picked_ids = {c.run.id for c in picked}
        # 租户 1 至多 2 条且用户 11 至多 1 条，租户 2 正常获得 1 条
        assert len(picked) == 3
        assert t1_u1_a.id in picked_ids and t1_u1_b.id not in picked_ids
        assert sum(1 for c in picked if c.run.tenant_id == 1) == 2
        assert t2_u1_a.id in picked_ids
    finally:
        await engine1.dispose()

    # 场景 2：多槽（limit=4）下，租户 1 有 2 条 RUNNING 在途 + 2 条 P0 排队，租户 2 有 2 条老化晋升至 Tier 1 的 P2 排队
    # 统一 tenant_load 应优先给在途负载为 0 的租户 2，直到与租户 1 持平
    engine2 = create_test_sqlite_engine(tmp_path / "a5-unified-s2.db")
    sessions2 = async_sessionmaker(engine2, expire_on_commit=False)
    try:
        queue_multi = DatabaseRunQueue(sessions2, max_parallel_subagents=4, policy=policy, clock=lambda: base_now)
        with tenant_scope(1):
            async with sessions2.begin() as db:
                for idx in range(2):
                    inflight = await create_run(db, owner_id=11, input_text=f"inflight-{idx}")
                    await claim_run(db, inflight.id, lease_seconds=60)
                m_t1_1 = await create_run(db, owner_id=11, input_text="m-t1-p0-1")
                m_t1_1.create_time = base_now - timedelta(seconds=5)
                m_t1_2 = await create_run(db, owner_id=11, input_text="m-t1-p0-2")
                m_t1_2.create_time = base_now - timedelta(seconds=4)
        with tenant_scope(2):
            async with sessions2.begin() as db:
                m_t2_1 = await create_run(db, owner_id=21, automation_id="a-b1", input_text="m-t2-p2-aged-1")
                m_t2_1.create_time = base_now - timedelta(seconds=370)
                m_t2_2 = await create_run(db, owner_id=21, automation_id="a-b2", input_text="m-t2-p2-aged-2")
                m_t2_2.create_time = base_now - timedelta(seconds=365)
        batch4 = await queue_multi.claim_batch(4, include_approved=False)
        assert [c.run.id for c in batch4[:2]] == [m_t2_1.id, m_t2_2.id]
        assert {c.run.id for c in batch4[2:]} == {m_t1_1.id, m_t1_2.id}
    finally:
        await engine2.dispose()

    # 场景 3：跨有效层级容器限额剪枝（同一容器 max_parallel_subagents=1：P1 占满后同容器 QUEUED P2 被剪枝，但 INTERRUPTED 审批恢复不受 QUEUED 上限拦截）
    engine3 = create_test_sqlite_engine(tmp_path / "a5-unified-s3.db")
    sessions3 = async_sessionmaker(engine3, expire_on_commit=False)
    try:
        queue_cap = DatabaseRunQueue(sessions3, max_parallel_subagents=1, policy=policy, clock=lambda: base_now)
        with tenant_scope(5):
            async with sessions3.begin() as db:
                parent_cap = await create_run(db, owner_id=51, input_text="parent-cap")
                parent_cap.state = RunState.INTERRUPTED
                c_p1 = await create_run(
                    db,
                    owner_id=51,
                    parent_run_id=parent_cap.id,
                    execution_mode=RunExecutionMode.SYNC.value,
                    trigger_source=RunTriggerSource.DELEGATION.value,
                    input_text="cap-p1-queued",
                )
                c_p1.create_time = base_now
                c_p2_queued = await create_run(
                    db,
                    owner_id=51,
                    parent_run_id=parent_cap.id,
                    execution_mode=RunExecutionMode.BACKGROUND.value,
                    trigger_source=RunTriggerSource.DELEGATION.value,
                    input_text="cap-p2-queued",
                )
                c_p2_queued.create_time = base_now - timedelta(seconds=10)
                c_p2_raw = await create_run(
                    db,
                    owner_id=51,
                    parent_run_id=parent_cap.id,
                    execution_mode=RunExecutionMode.BACKGROUND.value,
                    trigger_source=RunTriggerSource.DELEGATION.value,
                    input_text="cap-p2-resume",
                )
                c_p2_resume = await claim_run(db, c_p2_raw.id, lease_seconds=60)
                c_p2_resume.state = RunState.INTERRUPTED
                c_p2_resume.checkpoint_id = "cp-cap-resume"
                c_p2_resume.lease_token = None
                c_p2_resume.lease_expires_at = None
                c_p2_resume.create_time = base_now - timedelta(seconds=5)
                c_p2_resume.update_time = base_now - timedelta(seconds=5)
                db.add(
                    RunInterrupt(
                        id="intr-cap-resume",
                        tenant_id=5,
                        run_id=c_p2_resume.id,
                        owner_id=51,
                        checkpoint_id="cp-cap-resume",
                        kind=InterruptKind.TOOL_APPROVAL,
                        state=InterruptState.RESOLVED,
                        payload={},
                        resolution={"approved": True},
                    )
                )
        picked_cap = await queue_cap.claim_batch(3, include_approved=True)
        picked_cap_ids = [c.run.id for c in picked_cap]
        assert c_p1.id in picked_cap_ids
        assert c_p2_resume.id in picked_cap_ids
        assert c_p2_queued.id not in picked_cap_ids, "同容器已达 max_parallel_subagents 上限时不得超额认领跨层 QUEUED 子代理"

        # 回归校验：system_cross_tenant_scope 认领非默认租户（tenant_id=5）运行后，所有 AgentRunEvent 均须归属 tenant_id=5，
        # 否则在 PG16+RLS 下 sequence=2 不可见并引发唯一约束冲突。
        claimed_p1 = next(c.run for c in picked_cap if c.run.id == c_p1.id)
        with tenant_scope(5):
            async with sessions3.begin() as db:
                ev3 = await append_running_event(db, claimed_p1.id, attempt_from_run(claimed_p1), "RUN_STARTED")
                assert ev3.sequence == 3
                assert int(ev3.tenant_id) == 5
                rows = (
                    await db.execute(
                        select(AgentRunEvent.sequence, AgentRunEvent.tenant_id)
                        .where(AgentRunEvent.run_id == claimed_p1.id)
                        .order_by(AgentRunEvent.sequence.asc())
                    )
                ).all()
                assert [(int(seq), int(tid)) for seq, tid in rows] == [(1, 5), (2, 5), (3, 5)]
    finally:
        await engine3.dispose()
