# -*- coding: utf-8 -*-
"""Stage 4D 验收测试：统一容量槽位 SSOT、自顶向下锁序、自动化串行准入与 PG 16 双 Worker 屏障并发验证。"""

from __future__ import annotations

import asyncio
from datetime import timedelta
import json
from uuid import uuid4

import pytest
from sqlalchemy import func, select, text, update
from sqlalchemy.engine import make_url
from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine

from app.core.concurrency import (
    CAPACITY_LOCK_ORDER_SPEC,
    SUBAGENT_SLOT_ACTIVE_STATES as CORE_SLOT_STATES,
    CapacityLockKey,
    CapacityScopeLevel,
    RootUsageBudgetTracker,
    sort_capacity_lock_keys,
    subagent_capacity_lock_key,
    subagent_slot_scope_key,
)
from app.core.config import get_config
from app.core.custom_exception import CustomException
from app.core.enums.automation import (
    AutomationSessionMode,
    AutomationState,
    AutomationTriggerType,
    WebhookAuthMode,
)
from app.core.enums.common import UserRole
from app.core.enums.run import InterruptKind, RunState
from app.core.settings import AppSettings, AutomationSettings
from app.core.tenant import tenant_scope
from app.models.agent import AgentConfig
from app.models.auth import Admin
from app.models.automation import Automation, AutomationDispatch
from app.models.base import Base, shanghai_now
from app.models.provider import ModelCatalog, ProviderConnection
from app.models.run import AgentRun
from app.models.session import AgentSession
from app.models.tenant import Tenant, TenantMember
from app.services.automations.dispatcher import (
    _dispatch_one_due_automation,
    trigger_automation_manual,
    trigger_automation_webhook,
)
from app.services.automations.spec import hash_webhook_secret
from app.services.runtime.interrupts import persist_interrupt
from app.services.runtime.attempts import claim_run
from app.services.runtime.finalization import complete_run
from app.services.runtime.lifecycle import (
    RunConflictError,
    attempt_from_run,
    create_run,
)
from app.services.runtime.recovery import recover_orphaned_run
from app.services.sessions.delegation import (
    SUBAGENT_SLOT_ACTIVE_STATES as DELEGATION_SLOT_STATES,
    register_delegation_plugins,
    set_max_parallel_subagents,
    subagent_slot_key,
)
from app.services.worker.admission import BatchLeaseManager
from app.services.worker.admission import (
    SUBAGENT_SLOT_ACTIVE_STATES as WORKER_SLOT_STATES,
    DatabaseRunQueue,
    subagent_slot_container_key,
)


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


def test_stage4d_ssot_slot_scope_states_lock_order_and_root_budget_tracker() -> None:
    """验证 worker/queue 与 sessions/delegation 共享同一槽位 SSOT、严格自顶向下锁序与根任务配额核算。"""
    # 1) 槽位状态集合与作用域键完全收口为同一 SSOT
    assert WORKER_SLOT_STATES is CORE_SLOT_STATES
    assert DELEGATION_SLOT_STATES is CORE_SLOT_STATES
    assert subagent_slot_container_key is subagent_slot_scope_key
    assert subagent_slot_key("s1", "sp1", "p1") == f"subagent_slot:{subagent_slot_scope_key('s1', 'sp1', 'p1')}"
    assert subagent_slot_key(None, "sp1", "p1") == f"subagent_slot:{subagent_slot_scope_key(None, 'sp1', 'p1')}"
    assert subagent_slot_key(None, None, "p1") == f"subagent_slot:{subagent_slot_scope_key(None, None, 'p1')}"

    # 2) 自顶向下锁序（SPACE < SESSION < DELEGATION < RUN，同层按稳定 ID 排序）
    unordered = [
        CapacityLockKey(CapacityScopeLevel.RUN, "run:z"),
        subagent_capacity_lock_key("parent:p2"),
        subagent_capacity_lock_key("session:s2"),
        subagent_capacity_lock_key("space:sp1"),
        subagent_capacity_lock_key("session:s1"),
        subagent_capacity_lock_key("session:s1"),  # duplicate
    ]
    ordered = sort_capacity_lock_keys(unordered)
    assert [(k.level, k.stable_id) for k in ordered] == [
        (CapacityScopeLevel.SPACE, "subagent_slot:space:sp1"),
        (CapacityScopeLevel.SESSION, "subagent_slot:session:s1"),
        (CapacityScopeLevel.SESSION, "subagent_slot:session:s2"),
        (CapacityScopeLevel.DELEGATION, "subagent_slot:parent:p2"),
        (CapacityScopeLevel.RUN, "run:z"),
    ]
    assert {"subagent_claim_slot", "delegation_wakeup", "automation_dispatch_admission"} <= set(CAPACITY_LOCK_ORDER_SPEC)

    # 3) 根任务累计用量核算：并行预留按 action_id 结算，UNKNOWN 保留待核对额度直至核对结束
    tracker = RootUsageBudgetTracker(max_total_actions=3)
    assert tracker.reserve("act-1", 1) is True
    assert tracker.reserve("act-1", 1) is True  # 幂等
    assert tracker.reserve("act-2", 1) is True
    assert tracker.reserve("act-3", 1) is True
    assert tracker.reserve("act-4", 1) is False  # 超限拒绝
    tracker.settle("act-1", actual_units=1, unknown=False)
    tracker.settle("act-2", actual_units=1, unknown=True)  # UNKNOWN 保留额度
    assert tracker.remaining == 0
    assert "act-2" in tracker.unknown_pending_by_action
    tracker.settle("act-2", actual_units=1, unknown=False)  # 核对结清
    assert "act-2" not in tracker.unknown_pending_by_action
    assert tracker.settled_actions == 2


@pytest.mark.anyio
async def test_stage4d_batch_lease_manager_post_close_callbacks_blocked() -> None:
    """Worker 停机关闭 BatchLeaseManager 后，任何延迟 register/cancel/tick 回调均直接拒写返回空。"""
    mgr = BatchLeaseManager(sessions=None, cancel_poll_seconds=0.1)  # type: ignore[arg-type]
    await mgr.stop()
    assert mgr.is_closed is True
    dummy_task = asyncio.create_task(asyncio.sleep(0))
    await dummy_task
    mgr.register(run_id="r-closed", lease_token="tok", owner_id=1, model_id=1, agent_id=None, task=dummy_task)
    assert mgr.active_count == 0
    assert mgr.cancel_run("r-closed") is False
    alive, cancelled = await mgr.tick()
    assert alive == set() and cancelled == set()


@pytest.mark.slow
@pytest.mark.anyio
async def test_pg16_stage4d_barriers_last_slot_webhook_admission_cross_tenant_and_shutdown_fencing() -> None:
    """PG 16 屏障并发验证：2 Worker 抢最后 1 子代理槽、跨租户不互阻、父等释放解锁子、Webhook 并发串行准入与同键重送、停机接管旧写拒绝。"""
    register_delegation_plugins()
    set_max_parallel_subagents(2)
    db_name = f"yp_stage4d_{uuid4().hex[:10]}"
    urls = _pg_urls(db_name)
    if urls is None:
        pytest.skip("当前环境未配置 PostgreSQL 连接，跳过 PG 16 屏障并发验证")
    admin_url, test_url = urls
    admin_engine = create_async_engine(admin_url, isolation_level="AUTOCOMMIT")
    try:
        async with admin_engine.connect() as conn:
            await conn.execute(text(f'CREATE DATABASE "{db_name}" TEMPLATE template0 ENCODING \'UTF8\''))
    except Exception as exc:
        await admin_engine.dispose()
        pytest.skip(f"PostgreSQL 不可用，跳过 PG 16 屏障并发验证: {exc}")

    test_engine = create_async_engine(test_url, pool_size=12, max_overflow=4)
    sessions = async_sessionmaker(test_engine, expire_on_commit=False)
    try:
        async with test_engine.begin() as conn:
            await conn.execute(text("CREATE EXTENSION IF NOT EXISTS vector"))
            await conn.execute(text("CREATE EXTENSION IF NOT EXISTS pg_trgm"))
            await conn.run_sync(Base.metadata.create_all)

        sess_t1 = str(uuid4())
        thread_t1 = str(uuid4())
        sess_t2 = str(uuid4())
        thread_t2 = str(uuid4())
        auto_id = str(uuid4())
        webhook_key = f"whk_{uuid4().hex[:16]}"
        webhook_secret = "stage4d-super-secret-token"

        async with sessions.begin() as db:
            db.add_all(
                [
                    Tenant(id=1, slug="t1-4d", name="租户1", status=1, is_deleted=0),
                    Tenant(id=2, slug="t2-4d", name="租户2", status=1, is_deleted=0),
                    Admin(id=1, username="u1_4d", password="x", role=UserRole.USER, status=1, is_deleted=0),
                    Admin(id=2, username="u2_4d", password="x", role=UserRole.USER, status=1, is_deleted=0),
                ]
            )
            await db.flush()
            with tenant_scope(1):
                db.add_all(
                    [
                        TenantMember(tenant_id=1, user_id=1, status=1, is_deleted=0),
                        ProviderConnection(
                            id=1,
                            tenant_id=1,
                            name="p4d",
                            name_key="p4d",
                            kind="openai_chat",
                            base_url="http://localhost:8000/v1",
                            creator_id=1,
                            status=1,
                            is_deleted=0,
                        ),
                        ModelCatalog(
                            id=1,
                            tenant_id=1,
                            provider_id=1,
                            external_id="m4d",
                            display_name="M4D",
                            capability_overrides={"text": True, "tools": True},
                            context_window=32768,
                            creator_id=1,
                            published_version=1,
                            status=1,
                            is_deleted=0,
                        ),
                        AgentConfig(
                            id=1,
                            tenant_id=1,
                            owner_id=1,
                            name="AutoAgent4D",
                            system_prompt="测试",
                            default_model_id=1,
                            enabled=True,
                            version=1,
                            status=1,
                            is_deleted=0,
                        ),
                        AgentSession(id=sess_t1, tenant_id=1, owner_id=1, thread_id=thread_t1, title="T1主会话", archived=False, version=1),
                        Automation(
                            id=auto_id,
                            tenant_id=1,
                            owner_id=1,
                            name="PG4D Webhook并发测试",
                            agent_id=1,
                            model_id=1,
                            prompt="执行自动化任务",
                            trigger_type=AutomationTriggerType.WEBHOOK.value,
                            trigger_config={"auth_mode": WebhookAuthMode.BEARER_TOKEN.value},
                            timezone="Asia/Shanghai",
                            session_mode=AutomationSessionMode.FRESH.value,
                            state=AutomationState.ACTIVE.value,
                            webhook_key=webhook_key,
                            webhook_secret_hash=hash_webhook_secret(webhook_secret),
                            version=1,
                            status=1,
                            is_deleted=0,
                        ),
                    ]
                )
                await db.flush()
            with tenant_scope(2):
                db.add_all(
                    [
                        TenantMember(tenant_id=2, user_id=2, status=1, is_deleted=0),
                        AgentSession(id=sess_t2, tenant_id=2, owner_id=2, thread_id=thread_t2, title="T2主会话", archived=False, version=1),
                    ]
                )
                await db.flush()

            # 场景 1：2 Worker 屏障同步争夺容器最后 1 个子代理执行槽（上限 2，已有 1 个 RUNNING，2 个 QUEUED 子代理竞争）
            with tenant_scope(1):
                p1 = await create_run(
                    db,
                    1,
                    session_id=sess_t1,
                    model_id=1,
                    thread_id=thread_t1,
                    input_text="父1",
                    agent_system_prompt="",
                    agent_max_output_tokens=1024,
                )
                p1_c = await claim_run(db, p1.id, worker_id="w-parent")
                # 父等待释放主执行槽后，子代理可运行
                await persist_interrupt(
                    db,
                    p1.id,
                    attempt_from_run(p1_c),
                    "ckpt-p1",
                    InterruptKind.DELEGATION,
                    {"child_run_ids": ["placeholder"], "wait_mode": "all"},
                )
                busy_child = await create_run(db, 1, session_id=sess_t1, model_id=1, parent_run_id=p1.id, input_text="占位子1")
                busy_child_c = await claim_run(db, busy_child.id, worker_id="w-busy")
                busy_child_id, busy_att = busy_child_c.id, attempt_from_run(busy_child_c)

                q_c1 = await create_run(db, 1, session_id=sess_t1, model_id=1, parent_run_id=p1.id, input_text="竞争子A")
                q_c2 = await create_run(db, 1, session_id=sess_t1, model_id=1, parent_run_id=p1.id, input_text="竞争子B")
                q_c1_id, q_c2_id = q_c1.id, q_c2.id

            # 跨租户（Tenant 2）同时有一个排队主运行，验证绝不被 Tenant 1 满槽阻塞
            with tenant_scope(2):
                t2_run = await create_run(
                    db,
                    2,
                    session_id=sess_t2,
                    model_id=1,
                    thread_id=thread_t2,
                    input_text="租户2独立任务",
                    agent_system_prompt="",
                    agent_max_output_tokens=1024,
                )
                t2_run_id = t2_run.id

        # 先让 Tenant 2 独立认领不受 Tenant 1 影响，同时 2 个 Worker 屏障争夺 Tenant 1 的最后 1 个子代理槽
        slot_barrier = asyncio.Barrier(2)

        async def _worker_claim(wid: str) -> list[str]:
            q = DatabaseRunQueue(sessions, max_parallel_subagents=2)
            await slot_barrier.wait()
            claimed = await q.claim_batch(2, include_approved=False, worker_id=wid)
            return [item.run.id for item in claimed]

        w1_ids, w2_ids = await asyncio.gather(_worker_claim("w-slot-1"), _worker_claim("w-slot-2"))
        all_claimed = [*w1_ids, *w2_ids]
        t1_children_claimed = [rid for rid in all_claimed if rid in (q_c1_id, q_c2_id)]
        assert len(t1_children_claimed) == 1, f"剩 1 槽时至多成功 1 个子代理，实际: {t1_children_claimed}"
        assert t2_run_id in all_claimed, "跨租户任务不得被租户 1 槽位饱和阻塞"

        # 释放 busy_child 进入终态后，剩余那个子代理立即解除阻塞可被认领
        with tenant_scope(1):
            async with sessions.begin() as db:
                await complete_run(db, busy_child_id, busy_att, final_text="slot freed")
        after_free = await DatabaseRunQueue(sessions, max_parallel_subagents=2).claim_batch(2, include_approved=False, worker_id="w-slot-3")
        remaining_child = q_c2_id if t1_children_claimed[0] == q_c1_id else q_c1_id
        assert [item.run.id for item in after_free] == [remaining_child]

        # 场景 2：2 个不同幂等键的并发 Webhook 竞争最后 1 个 max_concurrent_runs=1 槽位 -> 至多 1 个成功，另一个 429
        auto_settings = AppSettings(automation=AutomationSettings(max_concurrent_runs=1, webhook_max_per_minute=20))
        wh_barrier = asyncio.Barrier(2)

        async def _fire_webhook(idem_key: str) -> tuple[str, object]:
            await wh_barrier.wait()
            async with sessions() as db:
                try:
                    res = await trigger_automation_webhook(
                        db,
                        webhook_key,
                        json.dumps({"event": idem_key}).encode("utf-8"),
                        {"Authorization": f"Bearer {webhook_secret}", "Idempotency-Key": idem_key},
                        settings=auto_settings,
                    )
                    return ("ok", res)
                except CustomException as exc:
                    return ("err", exc.status_code)

        r_a, r_b = await asyncio.gather(_fire_webhook("wh-key-1"), _fire_webhook("wh-key-2"))
        outcomes = sorted([r_a[0], r_b[0]])
        assert outcomes == ["err", "ok"], f"并发争夺最后 1 个自动化并发槽应 1 成功 1 拒绝，实际: {(r_a, r_b)}"
        err_status = r_a[1] if r_a[0] == "err" else r_b[1]
        assert err_status == 429
        winner_key = "wh-key-1" if r_a[0] == "ok" else "wh-key-2"
        winner_out = r_a[1] if r_a[0] == "ok" else r_b[1]

        # 场景 3：相同幂等键重送返回原派发（deduplicated=True），且不新增 Run 或 Dispatch
        async with sessions() as db:
            replayed = await trigger_automation_webhook(
                db,
                webhook_key,
                json.dumps({"event": winner_key}).encode("utf-8"),
                {"Authorization": f"Bearer {webhook_secret}", "Idempotency-Key": winner_key},
                settings=auto_settings,
            )
            assert replayed.deduplicated is True
            assert replayed.dispatch_id == winner_out.dispatch_id  # type: ignore[attr-defined]
            assert replayed.run_id == winner_out.run_id  # type: ignore[attr-defined]
            total_dispatches = int(
                await db.scalar(select(func.count(AutomationDispatch.id)).where(AutomationDispatch.automation_id == auto_id)) or 0
            )
            assert total_dispatches == 1

        # 场景 4：Worker 停机租约过期后被接管，旧 Worker 持有旧 AttemptRef 的延迟写入被 1B/1D 围栏严格拒绝
        with tenant_scope(1):
            async with sessions.begin() as db:
                winner_run_id = str(winner_out.run_id)  # type: ignore[attr-defined]
                w_old = await claim_run(db, winner_run_id, worker_id="w-dying")
                old_attempt = attempt_from_run(w_old)
                await db.execute(
                    update(AgentRun)
                    .where(AgentRun.id == winner_run_id)
                    .values(lease_expires_at=shanghai_now(naive=True) - timedelta(seconds=120))
                )
                await recover_orphaned_run(db, winner_run_id)
                w_new = await claim_run(db, winner_run_id, worker_id="w-takeover")
                assert int(w_new.lease_epoch or 0) > old_attempt.epoch
                with pytest.raises(RunConflictError):
                    await complete_run(db, winner_run_id, old_attempt, final_text="旧 worker 迟到写")
                settled = await complete_run(db, winner_run_id, attempt_from_run(w_new), final_text="新 worker 合法提交")
                assert settled.state == RunState.COMPLETED

        # 场景 5：同一自动化定时到期派发与手动试跑在 PG 16 下屏障并发竞争 -> 严格遵循 advisory -> yp_automation 锁序，零 AB-BA 死锁且至多 1 个活跃运行
        auto_cron_id = uuid4().hex
        with tenant_scope(1):
            async with sessions.begin() as db:
                due_at = shanghai_now(naive=True) - timedelta(seconds=5)
                db.add(
                    Automation(
                        id=auto_cron_id,
                        tenant_id=1,
                        owner_id=1,
                        name="PG4D 定时与手动并发无死锁测试",
                        agent_id=1,
                        model_id=1,
                        prompt="定时与手动竞争测试",
                        trigger_type=AutomationTriggerType.ONCE.value,
                        trigger_config={"run_at": due_at.isoformat(timespec="seconds")},
                        timezone="Asia/Shanghai",
                        next_run_at=due_at,
                        session_mode=AutomationSessionMode.REUSE.value,
                        state=AutomationState.ACTIVE.value,
                        version=1,
                        status=1,
                        is_deleted=0,
                    )
                )

        cron_manual_barrier = asyncio.Barrier(2)

        async def _run_cron_due() -> int:
            await cron_manual_barrier.wait()
            dispatched_cnt, _ = await _dispatch_one_due_automation(
                sessions,
                auto_cron_id,
                1,
                active_settings=auto_settings,
                auto_cfg=auto_settings.automation,
            )
            return dispatched_cnt

        async def _run_manual() -> tuple[str, object]:
            await cron_manual_barrier.wait()
            with tenant_scope(1):
                async with sessions() as db:
                    actor = await db.get(Admin, 1)
                    assert actor is not None
                    try:
                        out = await trigger_automation_manual(
                            db,
                            auto_cron_id,
                            actor,
                            idempotency_key="manual-vs-cron-1",
                            settings=auto_settings,
                        )
                        return ("ok", out.run_id)
                    except CustomException as exc:
                        return ("err", exc.status_code)

        cron_dispatched, manual_res = await asyncio.gather(_run_cron_due(), _run_manual())
        # 无论哪一方先拿锁：要么定时成功(1)+手动被 REUSE 拒绝(409)，要么手动成功+定时重叠跳过(0)
        if cron_dispatched == 1:
            assert manual_res == ("err", 409), f"定时先入后手动应返回 409，实际: {manual_res}"
        else:
            assert cron_dispatched == 0
            assert manual_res[0] == "ok", f"手动先入后应成功且定时跳过，实际: {(cron_dispatched, manual_res)}"
        with tenant_scope(1):
            async with sessions() as db:
                active_cron_runs = int(
                    await db.scalar(
                        select(func.count(AgentRun.id)).where(
                            AgentRun.automation_id == auto_cron_id,
                            AgentRun.state.in_((RunState.QUEUED, RunState.RUNNING, RunState.INTERRUPTED)),
                            AgentRun.is_deleted == 0,
                        )
                    )
                    or 0
                )
                assert active_cron_runs == 1
    finally:
        set_max_parallel_subagents(4)
        await test_engine.dispose()
        async with admin_engine.connect() as conn:
            await conn.execute(
                text("SELECT pg_terminate_backend(pid) FROM pg_stat_activity WHERE datname = :db AND pid <> pg_backend_pid()"),
                {"db": db_name},
            )
            await conn.execute(text(f'DROP DATABASE IF EXISTS "{db_name}"'))
        await admin_engine.dispose()
