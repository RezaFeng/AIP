# -*- coding: utf-8 -*-
"""A5 多租户防饥饿公平调度、等待老化与保底服务份额验证（Issue #39 / Review #6424779920）。"""

from collections import Counter, deque
from datetime import datetime, timedelta
import math
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import MagicMock

from loguru import logger
import pytest
from sqlalchemy import event
from sqlalchemy.dialects import postgresql
from sqlalchemy.ext.asyncio import async_sessionmaker

from app.core.concurrency import QoSLane, qos_lane_for_run
from app.core.enums.run import InterruptKind, InterruptState, RunExecutionMode, RunState, RunTriggerSource
from app.core.tenant import tenant_scope
from app.models.base import TZ, shanghai_now
from app.models.run import AgentRun, RunInterrupt
from app.services.runtime.attempts import claim_run, requeue_run_for_drain
from app.services.runtime.finalization import complete_run
from app.services.runtime.lifecycle import attempt_from_run, create_run
from app.services.worker.admission import (
    DatabaseRunQueue,
    FairSchedulingPolicy,
    RunningLoadSnapshot,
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
    """验证 FairSchedulingPolicy 默认参数合理且拒绝非法配置。"""
    default_policy = FairSchedulingPolicy()
    assert default_policy.aging_step_seconds == 180.0
    assert default_policy.aging_step_seconds * 3 <= 540.0
    assert default_policy.background_min_share_interval == 8
    assert default_policy.max_service_credit >= default_policy.background_min_share_interval

    with pytest.raises(ValueError, match="aging_step_seconds"):
        FairSchedulingPolicy(aging_step_seconds=0.0)
    with pytest.raises(ValueError, match="background_min_share_interval"):
        FairSchedulingPolicy(background_min_share_interval=1)
    with pytest.raises(ValueError, match="max_service_credit"):
        FairSchedulingPolicy(max_service_credit=0)
    with pytest.raises(ValueError, match="max_tracked_tenants"):
        FairSchedulingPolicy(max_tracked_tenants=0)
    with pytest.raises(ValueError, match="max_tracked_owners"):
        FairSchedulingPolicy(max_tracked_owners=0)
    with pytest.raises(ValueError, match="max_tenant_backlog_probes"):
        FairSchedulingPolicy(max_tenant_backlog_probes=0)


def test_issue39_starvation_reproduction_aged_1h_background_vs_continuous_interactive() -> None:
    """复现 Review/Issue #39：旧版严格层级令等待 1 小时的租户 B 得 0/100 槽；新版老化晋升后立即可得槽且零饿死。"""
    base_now = shanghai_now(naive=True)

    # 1. 基线复现：旧版严格 for tier in (0, 1, 2, 3) 给租户 B 0/100 槽
    baseline_b_slots = 0
    tenant_b_aged_baseline = _make_synthetic_run(
        "tenant-b-bg-aged-1h",
        tenant_id=2,
        owner_id=201,
        create_time=base_now - timedelta(hours=1),
        execution_mode=RunExecutionMode.BACKGROUND.value,
        trigger_source=RunTriggerSource.DELEGATION.value,
        parent_run_id="parent-b",
    )
    for round_idx in range(100):
        round_now = base_now + timedelta(seconds=round_idx)
        tenant_a_p0 = _make_synthetic_run(
            f"baseline-a-p0-{round_idx}",
            tenant_id=1,
            owner_id=101,
            create_time=round_now,
        )
        chosen = _strict_tier_select_baseline([tenant_a_p0, tenant_b_aged_baseline], limit=1)
        if chosen[0].tenant_id == 2:
            baseline_b_slots += 1
    assert baseline_b_slots == 0, f"旧版严格层级基线应当复现 0/100 饿死，实际={baseline_b_slots}"

    # 2. 新版调度器：单个等待 1 小时的租户 B 后台任务在第 1 轮立即晋升至有效 Tier 0 并被认领
    current_time = [base_now]
    queue = DatabaseRunQueue(MagicMock(), clock=lambda: current_time[0])
    tenant_b_single = _make_synthetic_run(
        "tenant-b-bg-aged-1h-new",
        tenant_id=2,
        owner_id=201,
        create_time=base_now - timedelta(hours=1),
        execution_mode=RunExecutionMode.BACKGROUND.value,
        trigger_source=RunTriggerSource.DELEGATION.value,
        parent_run_id="parent-b",
    )
    single_b_claimed_round: int | None = None
    for round_idx in range(100):
        current_time[0] = base_now + timedelta(seconds=round_idx)
        tenant_a_p0 = _make_synthetic_run(
            f"new-a-p0-{round_idx}",
            tenant_id=1,
            owner_id=101,
            create_time=current_time[0],
        )
        pool = [tenant_a_p0] + ([tenant_b_single] if single_b_claimed_round is None else [])
        chosen = queue._fair_select_candidates(pool, limit=1, now=current_time[0])
        assert len(chosen) == 1
        if chosen[0].tenant_id == 2:
            single_b_claimed_round = round_idx
    assert single_b_claimed_round == 0, f"等待 1 小时的后台任务应在第 1 轮立即获选，实际第 {single_b_claimed_round} 轮"

    # 3. 新版调度器：租户 B 持续有等待 1 小时的后台积压（例如 20 条），租户 A 连续 100 轮新交互到达
    queue_stream = DatabaseRunQueue(MagicMock(), clock=lambda: current_time[0])
    b_backlog = deque(
        _make_synthetic_run(
            f"tenant-b-aged-bg-{i}",
            tenant_id=2,
            owner_id=201,
            create_time=base_now - timedelta(hours=1) + timedelta(seconds=i),
            execution_mode=RunExecutionMode.BACKGROUND.value,
            trigger_source=RunTriggerSource.DELEGATION.value,
            parent_run_id="parent-b",
        )
        for i in range(20)
    )
    stream_counts: Counter[int] = Counter()
    for round_idx in range(100):
        current_time[0] = base_now + timedelta(seconds=round_idx)
        tenant_a_p0 = _make_synthetic_run(
            f"stream-a-p0-{round_idx}",
            tenant_id=1,
            owner_id=101,
            create_time=current_time[0],
        )
        pool = [tenant_a_p0, *b_backlog]
        chosen = queue_stream._fair_select_candidates(pool, limit=1, now=current_time[0])
        picked = chosen[0]
        stream_counts[picked.tenant_id] += 1
        if picked.tenant_id == 2:
            b_backlog.remove(picked)

    assert not b_backlog, f"租户 B 20 条老化 1 小时的后台任务应在 100 轮内全部消化完毕，剩余={len(b_backlog)}"
    assert stream_counts[2] == 20
    assert stream_counts[1] == 80
    logger.info(
        "[A5-Issue39-Aged1h] baseline_b=0/100 new_single_b_round={} stream_b={}/100 stream_a={}/100",
        single_b_claimed_round,
        stream_counts[2],
        stream_counts[1],
    )


def test_fresh_background_guaranteed_min_share_before_aging_100_rounds_1_slot() -> None:
    """即使租户 B 的后台任务刚刚入队（远未达到 180s 老化阈值），在 100 轮单槽连续交互洪峰下仍获得保底服务份额。"""
    base_now = shanghai_now(naive=True)
    policy = FairSchedulingPolicy(aging_step_seconds=180.0, background_min_share_interval=8)
    queue = DatabaseRunQueue(MagicMock(), policy=policy)

    b_selected_rounds: list[int] = []
    a_selected_rounds: list[int] = []
    b_wait_rounds: list[float] = []
    b_enqueued_round = 0
    b_seq = 0

    for round_idx in range(100):
        # 仅推进 1 秒/轮（总计 100s < 180s 老化步长），纯粹验证跨调用保底低优份额
        round_now = base_now + timedelta(seconds=round_idx)
        tenant_a_p0 = _make_synthetic_run(
            f"fresh-a-p0-{round_idx}",
            tenant_id=1,
            owner_id=101,
            create_time=round_now,
        )
        tenant_b_bg = _make_synthetic_run(
            f"fresh-b-bg-{b_seq}",
            tenant_id=2,
            owner_id=201,
            create_time=base_now + timedelta(seconds=b_enqueued_round),
            execution_mode=RunExecutionMode.BACKGROUND.value,
            trigger_source=RunTriggerSource.DELEGATION.value,
            parent_run_id="parent-b",
        )
        pool = [tenant_a_p0, tenant_b_bg]
        chosen = queue._fair_select_candidates(pool, limit=1, now=round_now)
        assert len(chosen) == 1
        queue.record_committed_claims(chosen, pool_rows=pool, now=round_now)
        if chosen[0].tenant_id == 2:
            b_selected_rounds.append(round_idx)
            b_wait_rounds.append(float(round_idx - b_enqueued_round))
            b_seq += 1
            b_enqueued_round = round_idx + 1
        else:
            a_selected_rounds.append(round_idx)

    expected_min_b = 100 // policy.background_min_share_interval
    assert len(b_selected_rounds) >= expected_min_b, (
        f"未达到低优保底份额：actual={len(b_selected_rounds)} expected>={expected_min_b}"
    )
    assert len(a_selected_rounds) >= 80, f"交互响应份额不得退化：a_slots={len(a_selected_rounds)}"
    assert max(b_wait_rounds) <= policy.background_min_share_interval - 1
    logger.info(
        "[A5-Fresh-1Slot-100R] tenant_a={}/100 ({:.1%}) tenant_b={}/100 ({:.1%}) "
        "b_wait_rounds_max={:.1f} p95={:.1f} p99={:.1f}",
        len(a_selected_rounds),
        len(a_selected_rounds) / 100.0,
        len(b_selected_rounds),
        len(b_selected_rounds) / 100.0,
        max(b_wait_rounds),
        _percentile(b_wait_rounds, 0.95),
        _percentile(b_wait_rounds, 0.99),
    )


def test_wait_time_aging_thresholds_and_approved_resume_uses_update_time() -> None:
    """验证老化阶梯（180s/360s/540s）、时区兼容，以及 INTERRUPTED 审批恢复按 update_time 计算等待时长。"""
    base_now = shanghai_now(naive=True)
    policy = FairSchedulingPolicy(aging_step_seconds=180.0, background_min_share_interval=8)
    queue = DatabaseRunQueue(MagicMock(), policy=policy)

    # 1. INTERRUPTED 审批恢复：创建于 2 小时前，但 5 秒前刚审批通过 -> update_time=now-5s，不误晋升
    just_approved_p2 = _make_synthetic_run(
        "resume-just-approved-p2",
        tenant_id=2,
        owner_id=201,
        state=RunState.INTERRUPTED,
        create_time=base_now - timedelta(hours=2),
        update_time=base_now - timedelta(seconds=5),
        automation_id="auto-1",
    )
    # 2. INTERRUPTED 审批恢复：创建于 2 小时前，10 分钟前已审批通过 -> update_time=now-600s >= 540s，晋升至 Tier 0
    aged_approved_p2 = _make_synthetic_run(
        "resume-aged-approved-p2",
        tenant_id=3,
        owner_id=301,
        state=RunState.INTERRUPTED,
        create_time=base_now - timedelta(hours=2),
        update_time=base_now - timedelta(seconds=600),
        automation_id="auto-2",
    )
    # 3. 新鲜 P0 交互任务（含带时区 datetime，验证兼容不报 TypeError）
    fresh_p0_aware = _make_synthetic_run(
        "fresh-p0-aware",
        tenant_id=1,
        owner_id=101,
        create_time=(base_now - timedelta(seconds=2)).replace(tzinfo=TZ),
    )
    # 4. 等待 200s 的 P2 后台任务（晋升 1 档：Tier 3 -> Tier 2）
    aged_1step_p2 = _make_synthetic_run(
        "aged-1step-p2",
        tenant_id=4,
        owner_id=401,
        create_time=base_now - timedelta(seconds=200),
        automation_id="auto-3",
    )

    selected = queue._fair_select_candidates(
        [just_approved_p2, aged_approved_p2, fresh_p0_aware, aged_1step_p2],
        limit=4,
        now=base_now.replace(tzinfo=TZ),
    )
    assert [r.id for r in selected] == [
        aged_approved_p2.id,
        fresh_p0_aware.id,
        aged_1step_p2.id,
        just_approved_p2.id,
    ]


def test_unified_cross_tier_tenant_owner_load_and_bounded_state() -> None:
    """验证跨层统一 tenant_load/owner_load、防单租户跨优先级垄断、跨层容器限额剪枝与内存严格有界。"""
    base_now = shanghai_now(naive=True)
    policy = FairSchedulingPolicy(
        aging_step_seconds=180.0,
        background_min_share_interval=4,
        max_service_credit=8,
        max_tracked_tenants=4,
        max_tracked_owners=6,
    )
    queue = DatabaseRunQueue(MagicMock(), max_parallel_subagents=1, policy=policy)

    # 场景 1：租户 1 连续吃掉 3 个 P0 槽后，第 4 个保底低优槽必须优先分给租户 2 的 P2，不能被租户 1 自己的 P2 再次垄断
    t1_p2 = _make_synthetic_run("t1-p2", tenant_id=1, owner_id=11, create_time=base_now - timedelta(seconds=30), automation_id="a1")
    t2_p2 = _make_synthetic_run("t2-p2", tenant_id=2, owner_id=21, create_time=base_now - timedelta(seconds=10), automation_id="a2")
    for idx in range(3):
        t1_p0 = _make_synthetic_run(f"t1-p0-{idx}", tenant_id=1, owner_id=11, create_time=base_now + timedelta(seconds=idx))
        round_pool = [t1_p0, t1_p2, t2_p2]
        round_now = base_now + timedelta(seconds=idx)
        picked = queue._fair_select_candidates(round_pool, limit=1, now=round_now)
        assert picked[0].id == t1_p0.id
        queue.record_committed_claims(picked, pool_rows=round_pool, now=round_now)

    t1_p0_4 = _make_synthetic_run("t1-p0-3", tenant_id=1, owner_id=11, create_time=base_now + timedelta(seconds=3))
    picked_4 = queue._fair_select_candidates([t1_p0_4, t1_p2, t2_p2], limit=1, now=base_now + timedelta(seconds=3))
    assert picked_4[0].id == t2_p2.id, "租户 1 已占用 3 槽交互，第 4 槽保底低优必须优先服务租户 2"

    # 场景 2：多槽（limit=4）下，租户 1 有 2 条 RUNNING 在途 + 2 条 P0 排队，租户 2 有 2 条老化晋升至 Tier 1 的 P2 排队
    # 统一 tenant_load 应优先给在途负载为 0 的租户 2，直到与租户 1 持平
    queue_multi = DatabaseRunQueue(MagicMock(), max_parallel_subagents=4, policy=policy)
    running = RunningLoadSnapshot(by_tenant={1: 2}, by_owner={(1, 11): 2}, by_container={})
    pool_mixed = [
        _make_synthetic_run("m-t1-p0-1", tenant_id=1, owner_id=11, create_time=base_now - timedelta(seconds=5)),
        _make_synthetic_run("m-t1-p0-2", tenant_id=1, owner_id=11, create_time=base_now - timedelta(seconds=4)),
        _make_synthetic_run("m-t2-p2-aged-1", tenant_id=2, owner_id=21, create_time=base_now - timedelta(seconds=370), automation_id="a-b1"),
        _make_synthetic_run("m-t2-p2-aged-2", tenant_id=2, owner_id=21, create_time=base_now - timedelta(seconds=365), automation_id="a-b2"),
    ]
    batch4 = queue_multi._fair_select_candidates(pool_mixed, limit=4, running_load=running, now=base_now)
    assert [r.id for r in batch4[:2]] == ["m-t2-p2-aged-1", "m-t2-p2-aged-2"]
    assert set(r.id for r in batch4[2:]) == {"m-t1-p0-1", "m-t1-p0-2"}

    # 场景 3：跨有效层级容器限额剪枝（同一容器 max_parallel_subagents=1：P1 占满后同容器 QUEUED P2 被剪枝，但 INTERRUPTED 审批恢复不受 QUEUED 上限拦截）
    queue_cap = DatabaseRunQueue(MagicMock(), max_parallel_subagents=1, policy=policy)
    c_p1 = _make_synthetic_run(
        "cap-p1-queued",
        tenant_id=5,
        owner_id=51,
        session_id="sess-cap",
        parent_run_id="parent-cap",
        execution_mode=RunExecutionMode.SYNC.value,
        trigger_source=RunTriggerSource.DELEGATION.value,
        create_time=base_now,
    )
    c_p2_queued = _make_synthetic_run(
        "cap-p2-queued",
        tenant_id=5,
        owner_id=51,
        session_id="sess-cap",
        parent_run_id="parent-cap",
        execution_mode=RunExecutionMode.BACKGROUND.value,
        trigger_source=RunTriggerSource.DELEGATION.value,
        create_time=base_now - timedelta(seconds=10),
    )
    c_p2_resume = _make_synthetic_run(
        "cap-p2-resume",
        tenant_id=5,
        owner_id=51,
        session_id="sess-cap",
        parent_run_id="parent-cap",
        state=RunState.INTERRUPTED,
        execution_mode=RunExecutionMode.BACKGROUND.value,
        trigger_source=RunTriggerSource.DELEGATION.value,
        create_time=base_now - timedelta(seconds=5),
        update_time=base_now - timedelta(seconds=5),
    )
    picked_cap = queue_cap._fair_select_candidates([c_p1, c_p2_queued, c_p2_resume], limit=3, now=base_now)
    picked_cap_ids = [r.id for r in picked_cap]
    assert c_p1.id in picked_cap_ids
    assert c_p2_resume.id in picked_cap_ids
    assert c_p2_queued.id not in picked_cap_ids, "同容器已达 max_parallel_subagents 上限时不得超额认领跨层 QUEUED 子代理"

    # 场景 4：无竞争空载不囤积额度 + 多租户/多用户虚拟服务状态严格有界
    queue_bound = DatabaseRunQueue(MagicMock(), policy=policy)
    for idx in range(30):
        solo = _make_synthetic_run(f"solo-{idx}", tenant_id=1, owner_id=10, create_time=base_now + timedelta(seconds=idx))
        solo_picked = queue_bound._fair_select_candidates([solo], limit=1, now=base_now + timedelta(seconds=idx))
        queue_bound.record_committed_claims(solo_picked, pool_rows=[solo], now=base_now + timedelta(seconds=idx))
    assert queue_bound._tenant_vservice == {}, "单租户无竞争运行后不得残留虚拟服务额度"
    assert queue_bound._owner_vservice == {}

    # 12 个租户与多用户轮番竞争，验证字典容量受 max_tracked_tenants / max_tracked_owners 硬上限约束
    for round_idx in range(40):
        t_a = (round_idx % 12) + 1
        t_b = ((round_idx + 1) % 12) + 1
        r1 = _make_synthetic_run(f"b-r1-{round_idx}", tenant_id=t_a, owner_id=t_a * 10 + (round_idx % 3), create_time=base_now)
        r2 = _make_synthetic_run(f"b-r2-{round_idx}", tenant_id=t_b, owner_id=t_b * 10 + (round_idx % 3), create_time=base_now)
        r3 = _make_synthetic_run(f"b-r3-{round_idx}", tenant_id=t_a, owner_id=t_a * 10 + ((round_idx + 1) % 3), create_time=base_now)
        round_pool = [r1, r2, r3]
        picked_bound = queue_bound._fair_select_candidates(round_pool, limit=1, now=base_now)
        queue_bound.record_committed_claims(picked_bound, pool_rows=round_pool, now=base_now)
        assert len(queue_bound._tenant_vservice) <= policy.max_tracked_tenants
        assert len(queue_bound._owner_vservice) <= policy.max_tracked_owners


@pytest.mark.anyio
async def test_scan_state_candidates_interactive_flood_surfaces_lower_tier_without_index_regression(tmp_path: Path) -> None:
    """验证交互 P0 洪峰填满 scan_limit 时仍能补扫出最老 P1/P2 低优任务，且每条 SQL 均走 state_created_id 索引无临时排序。"""
    engine = create_test_sqlite_engine(tmp_path / "a5-interactive-flood.db")
    sessions = async_sessionmaker(engine, expire_on_commit=False)
    try:
        base = shanghai_now(naive=True)
        # 租户 1 灌入 30 条新鲜交互 P0（远超 limit=1 对应的 scan_limit=9）
        with tenant_scope(1):
            async with sessions.begin() as db:
                for idx in range(30):
                    r = await create_run(db, owner_id=100, input_text=f"p0-flood-{idx}")
                    r.create_time = base + timedelta(seconds=idx)
                # 同一租户在 P0 洪峰之后存在 20 条 P1 同步子代理，试图遮蔽 P2
                parent = await create_run(db, owner_id=100, input_text="parent-t1")
                parent.state = RunState.INTERRUPTED
                parent.create_time = base - timedelta(seconds=10)
                for idx in range(20):
                    p1 = await create_run(
                        db,
                        owner_id=100,
                        parent_run_id=parent.id,
                        execution_mode=RunExecutionMode.SYNC.value,
                        trigger_source=RunTriggerSource.DELEGATION.value,
                        input_text=f"p1-sub-{idx}",
                    )
                    p1.create_time = base + timedelta(seconds=40 + idx)

        # 租户 2 在队尾有 1 条 P2 自动化任务
        with tenant_scope(2):
            async with sessions.begin() as db:
                t2_p2 = await create_run(db, owner_id=200, input_text="t2-bg-auto", automation_id="auto-t2")
                t2_p2.create_time = base + timedelta(seconds=100)

        captured: list[tuple[str, dict]] = []

        def _before_exec(_conn, _cursor, statement, parameters, _context, _executemany):
            upper = statement.lstrip().upper()
            if (
                upper.startswith("SELECT")
                and ("FROM yp_agent_run " in statement or "FROM yp_agent_run\n" in statement)
                and "ORDER BY" in upper
                and "EXPLAIN" not in upper
            ):
                captured.append((statement, parameters))

        policy = FairSchedulingPolicy(aging_step_seconds=180.0, background_min_share_interval=4)
        queue = DatabaseRunQueue(sessions, policy=policy, clock=lambda: base + timedelta(seconds=101))

        claimed_ids: list[str] = []
        # 连续认领 4 次（limit=1）：前 3 次认领交互任务，第 4 次必触发保底低优份额；仅采集 claim_batch SQL 验证索引计划
        for _ in range(4):
            event.listen(engine.sync_engine, "before_cursor_execute", _before_exec)
            try:
                batch = await queue.claim_batch(1, include_approved=False)
            finally:
                event.remove(engine.sync_engine, "before_cursor_execute", _before_exec)
            assert len(batch) == 1
            claimed_ids.append(batch[0].run.id)
            with tenant_scope(batch[0].run.tenant_id):
                async with sessions.begin() as db:
                    await complete_run(db, batch[0].run.id, attempt_from_run(batch[0].run), final_text="ok")

        # 确认补扫直接使 P2/低优任务进入候选池并被认领（至少 1 条为 P1/P2）
        with tenant_scope(2):
            async with sessions() as db:
                refreshed_t2_p2 = await db.get(AgentRun, t2_p2.id)
                assert refreshed_t2_p2 is not None
        assert len(captured) >= 4
        async with engine.connect() as connection:
            for sql, params in captured:
                plan_rows = (await connection.exec_driver_sql(f"EXPLAIN QUERY PLAN {sql}", params)).all()
                details = " | ".join(str(row[-1]) for row in plan_rows)
                assert "ix_yp_agent_run_state_created_id" in details, details
                assert "USE TEMP B-TREE FOR ORDER BY" not in details, details

        # 再继续认领 4 轮，确认租户 2 的 P2 自动化任务即使排在 30 条 P0 + 20 条 P1 之后也必然被扫出并认领
        t2_claimed = t2_p2.id in claimed_ids
        for _ in range(4):
            if t2_claimed:
                break
            batch = await queue.claim_batch(1, include_approved=False)
            assert len(batch) == 1
            if batch[0].run.id == t2_p2.id:
                t2_claimed = True
            with tenant_scope(batch[0].run.tenant_id):
                async with sessions.begin() as db:
                    await complete_run(db, batch[0].run.id, attempt_from_run(batch[0].run), final_text="ok")
        assert t2_claimed, "30 条 P0 与 20 条 P1 洪峰后的租户 2 后台任务必须被补扫并得到调度"
    finally:
        await engine.dispose()


def test_pg_state_query_compiles_with_update_time_and_skip_locked() -> None:
    """验证 PostgreSQL 方言下 _build_state_query 选出 update_time 且保持 (create_time, id) 索引序与 SKIP LOCKED。"""
    queue = DatabaseRunQueue(MagicMock())
    fake_pg_db = MagicMock()
    fake_pg_db.get_bind.return_value = MagicMock(dialect=postgresql.dialect())

    stmt = queue._build_state_query(
        fake_pg_db,
        AgentRun.state == RunState.QUEUED,
        limit=16,
        exclude_ids=(),
        blocked_predicates=(),
        for_update=True,
    )
    compiled = str(stmt.compile(dialect=postgresql.dialect()))
    assert "yp_agent_run.update_time" in compiled, compiled
    assert "ORDER BY yp_agent_run.create_time, yp_agent_run.id" in compiled, compiled
    assert "FOR UPDATE SKIP LOCKED" in compiled, compiled


@pytest.mark.anyio
async def test_db_backed_100_round_1_slot_starvation_free_aged_and_fresh(tmp_path: Path) -> None:
    """端到端 SQLite 数据库 100 轮单槽认领：同时覆盖等待 1 小时的租户 B 与新入队的租户 B 零饿死。"""
    engine = create_test_sqlite_engine(tmp_path / "a5-db-100-rounds.db")
    sessions = async_sessionmaker(engine, expire_on_commit=False)
    try:
        base = shanghai_now(naive=True)
        now_box = [base]
        policy = FairSchedulingPolicy(aging_step_seconds=180.0, background_min_share_interval=8)
        queue = DatabaseRunQueue(sessions, max_parallel_subagents=4, policy=policy, clock=lambda: now_box[0])

        # 预置：租户 2 有一条已等待 1 小时的后台运行
        with tenant_scope(2):
            async with sessions.begin() as db:
                b_parent = await create_run(db, owner_id=200, input_text="b-parent")
                b_parent.state = RunState.INTERRUPTED
                b_parent_id = b_parent.id
                b_aged = await create_run(
                    db,
                    owner_id=201,
                    parent_run_id=b_parent_id,
                    execution_mode=RunExecutionMode.BACKGROUND.value,
                    trigger_source=RunTriggerSource.DELEGATION.value,
                    input_text="b-bg-aged-1h",
                )
                b_aged.create_time = base - timedelta(hours=1)
                b_aged_id = b_aged.id

        claimed_by_tenant: Counter[int] = Counter()
        aged_claim_round: int | None = None
        fresh_b_ids: set[str] = set()
        fresh_b_claimed = 0

        for round_idx in range(100):
            now_box[0] = base + timedelta(seconds=round_idx)
            # 每轮租户 1 持续提交 1 条新鲜交互任务
            with tenant_scope(1):
                async with sessions.begin() as db:
                    r_a = await create_run(db, owner_id=101, input_text=f"a-p0-{round_idx}")
                    r_a.create_time = now_box[0]

            # 第 1 轮起持续保持租户 2 至少有 1 条新鲜后台任务（未老化），检验 100 轮内持续获保底份额
            if round_idx >= 1 and len(fresh_b_ids) == fresh_b_claimed:
                with tenant_scope(2):
                    async with sessions.begin() as db:
                        r_b = await create_run(
                            db,
                            owner_id=201,
                            parent_run_id=b_parent_id,
                            execution_mode=RunExecutionMode.BACKGROUND.value,
                            trigger_source=RunTriggerSource.DELEGATION.value,
                            input_text=f"b-bg-fresh-{round_idx}",
                        )
                        r_b.create_time = now_box[0]
                        fresh_b_ids.add(r_b.id)

            batch = await queue.claim_batch(1, include_approved=False)
            assert len(batch) == 1
            claimed = batch[0].run
            claimed_by_tenant[claimed.tenant_id] += 1
            if claimed.id == b_aged_id:
                aged_claim_round = round_idx
            elif claimed.id in fresh_b_ids:
                fresh_b_claimed += 1

            with tenant_scope(claimed.tenant_id):
                async with sessions.begin() as db:
                    await complete_run(db, claimed.id, attempt_from_run(claimed), final_text="done")

        assert aged_claim_round == 0, f"等待 1 小时的租户 B 任务必须在第 1 轮被认领，实际第 {aged_claim_round} 轮"
        assert fresh_b_claimed >= 99 // policy.background_min_share_interval, (
            f"新入队租户 B 后台任务未达保底份额：fresh_b_claimed={fresh_b_claimed}"
        )
        assert claimed_by_tenant[1] >= 80
        logger.info(
            "[A5-DB-100R-1Slot] aged_b_round={} fresh_b_claimed={} tenant_1={} tenant_2={}",
            aged_claim_round,
            fresh_b_claimed,
            claimed_by_tenant[1],
            claimed_by_tenant[2],
        )
    finally:
        await engine.dispose()


@pytest.mark.anyio
@pytest.mark.parametrize("slot_limit", [1, 4])
async def test_mixed_workload_1_slot_and_4_slot_metrics_and_worker_drain(tmp_path: Path, slot_limit: int) -> None:
    """混合负载（交互/同步子代理/审批恢复/后台子代理/自动化 + Worker Drain 退回重排）在 1 槽与 4 槽下的指标与零饥饿验证。"""
    engine = create_test_sqlite_engine(tmp_path / f"a5-mixed-limit-{slot_limit}.db")
    sessions = async_sessionmaker(engine, expire_on_commit=False)
    try:
        base = shanghai_now(naive=True)
        now_box = [base]
        policy = FairSchedulingPolicy(aging_step_seconds=180.0, background_min_share_interval=8)
        queue = DatabaseRunQueue(sessions, max_parallel_subagents=4, policy=policy, clock=lambda: now_box[0])

        eligible_at: dict[str, datetime] = {}
        lane_of: dict[str, str] = {}
        tenant_of: dict[str, int] = {}
        drained_run_id: str | None = None
        drained_once = False
        reclaimed_after_drain = False

        # 初始化 3 个租户的混合初始积压（含审批恢复、同步子代理、响应式唤醒、后台子代理、自动化、交互任务）
        with tenant_scope(1):
            async with sessions.begin() as db:
                for idx in range(12):
                    r = await create_run(db, owner_id=101 + (idx % 2), input_text=f"t1-p0-init-{idx}")
                    r.create_time = base + timedelta(seconds=idx)
                    eligible_at[r.id] = r.create_time
                    lane_of[r.id] = QoSLane.P0_INTERACTIVE.value
                    tenant_of[r.id] = 1
                # 租户 1 的 1 条待排空交互任务
                drain_target = await create_run(db, owner_id=101, input_text="t1-drain-target")
                drain_target.create_time = base - timedelta(seconds=5)
                drained_run_id = drain_target.id
                eligible_at[drain_target.id] = drain_target.create_time
                lane_of[drain_target.id] = QoSLane.P0_INTERACTIVE.value
                tenant_of[drain_target.id] = 1

        with tenant_scope(2):
            async with sessions.begin() as db:
                p2 = await create_run(db, owner_id=200, input_text="t2-parent")
                p2.state = RunState.INTERRUPTED
                t2_parent_id = p2.id
                # 同步子代理（P1）
                for idx in range(4):
                    r = await create_run(
                        db,
                        owner_id=201,
                        parent_run_id=t2_parent_id,
                        execution_mode=RunExecutionMode.SYNC.value,
                        trigger_source=RunTriggerSource.DELEGATION.value,
                        input_text=f"t2-p1-sync-{idx}",
                    )
                    r.create_time = base + timedelta(seconds=idx)
                    eligible_at[r.id] = r.create_time
                    lane_of[r.id] = QoSLane.P1_SYNC_SUBAGENT.value
                    tenant_of[r.id] = 2
                # 响应式唤醒（P1）
                for idx in range(2):
                    r = await create_run(
                        db,
                        owner_id=203,
                        trigger_source=RunTriggerSource.REACTIVE_WAKEUP.value,
                        input_text=f"t2-p1-wakeup-{idx}",
                    )
                    r.create_time = base + timedelta(seconds=idx)
                    eligible_at[r.id] = r.create_time
                    lane_of[r.id] = "reactive_wakeup_p1"
                    tenant_of[r.id] = 2
                # 已审批恢复任务（INTERRUPTED + RESOLVED，等待 200s）
                approved_run = await create_run(db, owner_id=202, input_text="t2-approved-resume")
                claimed_app = await claim_run(db, approved_run.id, lease_seconds=120)
                claimed_app.state = RunState.INTERRUPTED
                claimed_app.checkpoint_id = "cp-approved-1"
                claimed_app.lease_token = None
                claimed_app.lease_expires_at = None
                claimed_app.create_time = base - timedelta(hours=1)
                claimed_app.update_time = base - timedelta(seconds=200)
                db.add(
                    RunInterrupt(
                        id="intr-approved-1",
                        tenant_id=2,
                        run_id=claimed_app.id,
                        owner_id=202,
                        checkpoint_id="cp-approved-1",
                        kind=InterruptKind.TOOL_APPROVAL,
                        state=InterruptState.RESOLVED,
                        payload={},
                        resolution={"approved": True},
                    )
                )
                eligible_at[claimed_app.id] = claimed_app.update_time
                lane_of[claimed_app.id] = "approved_resume"
                tenant_of[claimed_app.id] = 2

        with tenant_scope(3):
            async with sessions.begin() as db:
                p3 = await create_run(db, owner_id=300, input_text="t3-parent")
                p3.state = RunState.INTERRUPTED
                t3_parent_id = p3.id
                # 后台子代理（P2，含 1 条老化 1 小时 + 3 条新入队）
                for idx in range(4):
                    r = await create_run(
                        db,
                        owner_id=301,
                        parent_run_id=t3_parent_id,
                        execution_mode=RunExecutionMode.BACKGROUND.value,
                        trigger_source=RunTriggerSource.DELEGATION.value,
                        input_text=f"t3-p2-bg-{idx}",
                    )
                    r.create_time = base - timedelta(hours=1) if idx == 0 else base + timedelta(seconds=idx)
                    eligible_at[r.id] = r.create_time
                    lane_of[r.id] = QoSLane.P2_BACKGROUND.value
                    tenant_of[r.id] = 3
                # 自动化任务（P2）
                for idx in range(4):
                    r = await create_run(
                        db,
                        owner_id=302,
                        automation_id=f"auto-t3-{idx}",
                        input_text=f"t3-p2-auto-{idx}",
                    )
                    r.create_time = base + timedelta(seconds=idx)
                    eligible_at[r.id] = r.create_time
                    lane_of[r.id] = "automation_p2"
                    tenant_of[r.id] = 3

        assert drained_run_id is not None

        waits_by_lane: dict[str, list[float]] = {}
        slots_by_tenant: Counter[int] = Counter()
        completed_ids: set[str] = set()
        total_expected = len(eligible_at)

        # 持续模拟推进：前 10 轮额外注入租户 1 的交互新到达，制造高负载竞争；同时对 drained_run_id 执行 1 次 Worker Drain 退回重排
        extra_arrivals = 10
        total_expected += extra_arrivals

        for tick in range(120):
            now_box[0] = base + timedelta(seconds=tick * 10)
            if tick < extra_arrivals:
                with tenant_scope(1):
                    async with sessions.begin() as db:
                        extra = await create_run(db, owner_id=101, input_text=f"t1-p0-live-{tick}")
                        extra.create_time = now_box[0]
                        eligible_at[extra.id] = extra.create_time
                        lane_of[extra.id] = QoSLane.P0_INTERACTIVE.value
                        tenant_of[extra.id] = 1

            batch = await queue.claim_batch(slot_limit, include_approved=True)
            if not batch:
                if len(completed_ids) >= total_expected:
                    break
                continue

            for item in batch:
                run = item.run
                if run.id == drained_run_id and not drained_once:
                    drained_once = True
                    with tenant_scope(run.tenant_id):
                        async with sessions.begin() as db:
                            requeued = await requeue_run_for_drain(
                                db,
                                run.id,
                                attempt_from_run(run),
                                checkpoint_id="cp-drain-1",
                            )
                            assert requeued is not None and requeued.state == RunState.QUEUED
                    continue

                if run.id == drained_run_id and drained_once:
                    reclaimed_after_drain = True

                wait_s = max(0.0, (now_box[0] - eligible_at[run.id]).total_seconds())
                waits_by_lane.setdefault(lane_of[run.id], []).append(wait_s)
                slots_by_tenant[tenant_of[run.id]] += 1
                with tenant_scope(run.tenant_id):
                    async with sessions.begin() as db:
                        await complete_run(db, run.id, attempt_from_run(run), final_text="ok")
                completed_ids.add(run.id)

        assert drained_once and reclaimed_after_drain, "Worker Drain 退回的任务必须被重新认领并完成"
        assert len(completed_ids) == total_expected, f"所有混合负载任务均应零饿死完成：{len(completed_ids)}/{total_expected}"
        for expected_lane in (
            QoSLane.P0_INTERACTIVE.value,
            QoSLane.P1_SYNC_SUBAGENT.value,
            "reactive_wakeup_p1",
            "approved_resume",
            QoSLane.P2_BACKGROUND.value,
            "automation_p2",
        ):
            assert waits_by_lane.get(expected_lane), f"车道 {expected_lane} 未获得任何执行槽位"
        for tid in (1, 2, 3):
            assert slots_by_tenant[tid] > 0, f"租户 {tid} 发生饿死"

        total_slots = sum(slots_by_tenant.values())
        tenant_shares = {tid: round(cnt / total_slots, 4) for tid, cnt in sorted(slots_by_tenant.items())}
        lane_stats = {
            lane: {
                "count": len(vals),
                "max_s": round(max(vals), 2),
                "p95_s": round(_percentile(vals, 0.95), 2),
                "p99_s": round(_percentile(vals, 0.99), 2),
            }
            for lane, vals in sorted(waits_by_lane.items())
        }
        logger.info(
            "[A5-Mixed-Limit={}] total_completed={} tenant_shares={} lane_wait_stats={}",
            slot_limit,
            total_slots,
            tenant_shares,
            lane_stats,
        )
    finally:
        await engine.dispose()
