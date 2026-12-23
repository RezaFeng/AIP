# -*- coding: utf-8 -*-
"""阶段 1B 验收测试：AttemptRef 不可变执行权、commit_run_step 原子 CAS 回滚、取消/完成/暂停/恢复竞争与 PG 双会话接管屏障。"""

from __future__ import annotations

import asyncio
from dataclasses import FrozenInstanceError
from datetime import timedelta
from pathlib import Path
from uuid import uuid4

import pytest
from sqlalchemy import select, text, update
from sqlalchemy.engine import make_url
from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine

from app.core.config import get_config
from app.core.enums.run import InterruptKind, RunEventType, RunExecutionPhase, RunState
from app.core.security import build_execution_principal_from_run
from app.core.tenant import system_cross_tenant_scope
from app.models.base import Base
from app.models.run import AgentRun, AgentRunEvent, RunStepSnapshot, RunWorkerHeartbeat
from app.services.auth.approvals import build_action_binding_payload
from app.services.runtime import attempts as runs_events
from app.services.runtime.attempts import RunningEventDraft, append_running_events
from app.services.runtime.interrupts import persist_interrupt, resolve_interrupt
from app.services.runtime.attempts import (
    build_orphaned_run_candidates_query,
    claim_run,
    requeue_orphaned_run_for_failover,
    requeue_run_for_drain,
)
from app.services.runtime.finalization import complete_run, fail_run
from app.services.runtime.lifecycle import (
    AttemptRef,
    RunConflictError,
    attempt_from_run,
    create_run,
    db_shanghai_now,
    enqueue_run_steering,
    pause_for_interrupt,
    request_cancel,
    resume_interrupted_run,
)
from app.services.runtime.recovery import recover_orphaned_run
from app.services.runtime.steps import (
    commit_run_step,
    record_run_usage,
    set_run_execution_phase,
)
from app.services.worker.monitor import register_worker, touch_worker
from tests.support.v2 import create_test_sqlite_engine


def _pg_urls(db_name: str) -> tuple[str, str] | None:
    url = make_url(get_config().database_url)
    if not url.drivername.startswith("postgresql"):
        return None
    admin_url = url.set(drivername="postgresql+asyncpg", database="postgres").render_as_string(hide_password=False)
    test_url = url.set(drivername="postgresql+asyncpg", database=db_name).render_as_string(hide_password=False)
    return admin_url, test_url


@pytest.mark.anyio
async def test_attempt_ref_cas_commit_step_and_rollback(tmp_path: Path) -> None:
    """AttemptRef 不可变；commit_run_step 匹配租户/ID/世代/令牌/前驱指针，失配时整事务回滚快照、用量与引导确认。"""
    engine = create_test_sqlite_engine(tmp_path / "attempt-cas.db")
    sessions = async_sessionmaker(engine, expire_on_commit=False)
    try:
        async with sessions.begin() as db:
            run = await create_run(db, 1, input_text="cas-test")
            claimed = await claim_run(db, run.id, worker_id="w-1")
            attempt = attempt_from_run(claimed)

        with pytest.raises(FrozenInstanceError):
            attempt.epoch = 999  # ty: ignore[invalid-assignment]

        async with sessions.begin() as db:
            _, s1 = await enqueue_run_steering(db, run.id, 1, "steer-1")
            _, s2 = await enqueue_run_steering(db, run.id, 1, "steer-2")

        # 1) 合法 AttemptRef + expected_prev_checkpoint_id=None 原子提交 step 1，同时仅确认 s1 保留 s2
        snap1_id = str(uuid4())
        async with sessions.begin() as db:
            db.add(
                RunStepSnapshot(
                    id=snap1_id,
                    tenant_id=attempt.tenant_id,
                    thread_id=run.thread_id,
                    run_id=run.id,
                    owner_id=1,
                    node_name="model",
                    step_index=1,
                    message_refs_json=[],
                    state_json={},
                )
            )
            acked = await commit_run_step(
                db,
                attempt,
                snapshot_id=snap1_id,
                expected_prev_checkpoint_id=None,
                ack_steer_ids=[str(s1["id"])],
                model_calls_delta=1,
                total_tokens_delta=120,
            )
            assert acked == 1

        async with sessions() as db:
            cur = await db.get(AgentRun, run.id)
            assert cur is not None
            assert cur.checkpoint_id == snap1_id
            assert cur.model_call_count == 1
            assert cur.reported_total_tokens == 120
            assert [item["id"] for item in (cur.pending_steering_messages or ())] == [s2["id"]]

        # 2) 前驱 checkpoint_id 不匹配 / 世代错误 / 租户错误 均抛出 RunConflictError 并回滚同事务快照、用量与引导确认
        bad_cases = [
            (attempt, "wrong-prev-cp"),
            (AttemptRef(attempt.tenant_id, attempt.run_id, attempt.worker_id, attempt.epoch + 1, attempt.token), snap1_id),
            (AttemptRef(attempt.tenant_id + 1, attempt.run_id, attempt.worker_id, attempt.epoch, attempt.token), snap1_id),
            (AttemptRef(attempt.tenant_id, attempt.run_id, attempt.worker_id, attempt.epoch, "1:stale-token"), snap1_id),
        ]
        for bad_attempt, prev_cp in bad_cases:
            bad_snap_id = str(uuid4())
            with pytest.raises(RunConflictError):
                async with sessions.begin() as db:
                    db.add(
                        RunStepSnapshot(
                            id=bad_snap_id,
                            tenant_id=attempt.tenant_id,
                            thread_id=run.thread_id,
                            run_id=run.id,
                            owner_id=1,
                            node_name="model",
                            step_index=2,
                            message_refs_json=[],
                            state_json={},
                        )
                    )
                    await commit_run_step(
                        db,
                        bad_attempt,
                        snapshot_id=bad_snap_id,
                        expected_prev_checkpoint_id=prev_cp,
                        ack_steer_ids=[str(s2["id"])],
                        model_calls_delta=1,
                        total_tokens_delta=50,
                    )
            async with sessions() as db:
                assert await db.get(RunStepSnapshot, bad_snap_id) is None
                cur = await db.get(AgentRun, run.id)
                assert cur is not None
                assert cur.checkpoint_id == snap1_id
                assert cur.model_call_count == 1
                assert cur.reported_total_tokens == 120
                assert [item["id"] for item in (cur.pending_steering_messages or ())] == [s2["id"]]
    finally:
        await engine.dispose()


@pytest.mark.anyio
async def test_cancel_wins_over_suspend_complete_and_drain(tmp_path: Path) -> None:
    """取消中只允许清理收口，禁止新挂起中断、正常完成或排空回队；中断恢复与取消竞争只产生唯一合法结果。"""
    engine = create_test_sqlite_engine(tmp_path / "attempt-races.db")
    sessions = async_sessionmaker(engine, expire_on_commit=False)
    try:
        # 1) CANCEL_REQUESTED 禁止 suspend / complete / drain
        async with sessions.begin() as db:
            run = await create_run(db, 1, input_text="cancel-wins")
            claimed = await claim_run(db, run.id, worker_id="w-1")
            attempt = attempt_from_run(claimed)
            await request_cancel(db, run.id, 1)

        with pytest.raises(RunConflictError):
            async with sessions.begin() as db:
                await pause_for_interrupt(db, run.id, attempt, "cp-int", interrupt_kind=InterruptKind.TOOL_APPROVAL)
        with pytest.raises(RunConflictError):
            async with sessions.begin() as db:
                await complete_run(db, run.id, attempt, final_text="不应完成")
        with pytest.raises(RunConflictError):
            async with sessions.begin() as db:
                await requeue_run_for_drain(db, run.id, attempt, checkpoint_id="cp-drain")

        # 2) INTERRUPTED 状态下已决议后若先取消，resume_interrupted_run 必须拒绝
        async with sessions.begin() as db:
            run2 = await create_run(db, 1, input_text="resume-vs-cancel")
            claimed2 = await claim_run(db, run2.id, worker_id="w-2")
            attempt2 = attempt_from_run(claimed2)
            await persist_interrupt(
                db,
                run2.id,
                attempt2,
                "cp-int-2",
                InterruptKind.TOOL_APPROVAL,
                {
                    "actions": [
                        {
                            "name": "shell",
                            "call_id": "c1",
                            "binding": build_action_binding_payload(
                                None,
                                principal=build_execution_principal_from_run(claimed2),
                                args={},
                                tool_name="shell",
                            ),
                        }
                    ]
                },
            )
            await resolve_interrupt(db, run2.id, 1, "approve")
            cancelled = await request_cancel(db, run2.id, 1)
            assert cancelled.state == RunState.CANCELLED

        with pytest.raises(RunConflictError):
            async with sessions.begin() as db:
                await resume_interrupted_run(db, run2.id, worker_id="w-2")
    finally:
        await engine.dispose()


@pytest.mark.slow
@pytest.mark.anyio
async def test_pg_dual_session_takeover_recheck_and_stale_worker_fencing() -> None:
    """PG 双会话验证：1) 扫描失联 -> 心跳恢复 -> 接管必须拒绝；2) 接管提交 -> 旧 Worker 晚到写入影响零行。"""
    db_name = f"loom_stage1b_{uuid4().hex[:10]}"
    urls = _pg_urls(db_name)
    if urls is None:
        pytest.skip("当前环境未配置 PostgreSQL 连接，跳过双会话竞争验证")
    admin_url, test_url = urls
    admin_engine = create_async_engine(admin_url, isolation_level="AUTOCOMMIT")
    try:
        async with admin_engine.connect() as conn:
            await conn.execute(text(f"CREATE DATABASE \"{db_name}\" TEMPLATE template0 ENCODING 'UTF8'"))
    except Exception as exc:
        await admin_engine.dispose()
        pytest.skip(f"PostgreSQL 不可用，跳过双会话竞争验证: {exc}")

    test_engine = create_async_engine(test_url, pool_size=6, max_overflow=4)
    sessions = async_sessionmaker(test_engine, expire_on_commit=False)
    try:
        async with test_engine.begin() as conn:
            await conn.execute(text("CREATE EXTENSION IF NOT EXISTS vector"))
            await conn.run_sync(Base.metadata.create_all)

        # 场景 A：扫描看到失联 -> 心跳恢复提交 -> 短事务复核接管必须拒绝
        worker_a = f"worker-a-{uuid4().hex[:8]}"
        async with sessions.begin() as db:
            await register_worker(db, worker_a, max_concurrency=2)
            run_a = await create_run(db, 1, input_text="scenario-a")
            claimed_a = await claim_run(db, run_a.id, worker_id=worker_a)
            attempt_a = attempt_from_run(claimed_a)
            now = await db_shanghai_now(db)
            await db.execute(update(RunWorkerHeartbeat).where(RunWorkerHeartbeat.id == worker_a).values(last_seen_at=now - timedelta(seconds=120)))

        with system_cross_tenant_scope("test_stage1b_pg"):
            # 会话 1 只读扫描命中候选
            async with sessions() as scan_db:
                scan_now = await db_shanghai_now(scan_db)
                cand_ids = [r.id for r in (await scan_db.scalars(build_orphaned_run_candidates_query(now=scan_now, stale_seconds=30, limit=10))).all()]
                assert run_a.id in cand_ids

            # 会话 2 心跳恢复并提交
            async with sessions.begin() as hb_db:
                await touch_worker(hb_db, worker_a, active_runs=1)

            # 会话 1 发起最终短事务接管 -> 必须拒绝
            async with sessions.begin() as takeover_db:
                did_takeover = await recover_orphaned_run(takeover_db, run_a.id, stale_seconds=30)
                assert did_takeover is False

            async with sessions() as check_db:
                cur_a = await check_db.get(AgentRun, run_a.id)
                assert cur_a is not None
                assert cur_a.state == RunState.RUNNING
                assert cur_a.worker_id == worker_a
                assert int(cur_a.lease_epoch or 0) == attempt_a.epoch
                assert cur_a.lease_token == attempt_a.token

        # 场景 B：接管提交后，旧 Worker 晚到的所有写入均影响 0 行并回滚
        worker_b1 = f"worker-b1-{uuid4().hex[:8]}"
        worker_b2 = f"worker-b2-{uuid4().hex[:8]}"
        async with sessions.begin() as db:
            await register_worker(db, worker_b1, max_concurrency=2)
            await register_worker(db, worker_b2, max_concurrency=2)
            run_b = await create_run(db, 1, input_text="scenario-b")
            claimed_b1 = await claim_run(db, run_b.id, worker_id=worker_b1)
            old_attempt = attempt_from_run(claimed_b1)
            _, steer_item = await enqueue_run_steering(db, run_b.id, 1, "keep-me")
            now = await db_shanghai_now(db)
            await db.execute(update(RunWorkerHeartbeat).where(RunWorkerHeartbeat.id == worker_b1).values(last_seen_at=now - timedelta(seconds=120)))

        with system_cross_tenant_scope("test_stage1b_pg"):
            async with sessions.begin() as takeover_db:
                assert await recover_orphaned_run(takeover_db, run_b.id, stale_seconds=30) is True
            async with sessions.begin() as w2_db:
                claimed_b2 = await claim_run(w2_db, run_b.id, worker_id=worker_b2)
                new_attempt = attempt_from_run(claimed_b2)
                assert new_attempt.epoch > old_attempt.epoch
                assert new_attempt.token != old_attempt.token

        # 旧 Worker 持冻结 old_attempt 晚到写入：全部拒绝 / 影响 0 行
        late_snap_id = str(uuid4())
        with pytest.raises(RunConflictError):
            async with sessions.begin() as late_db:
                late_db.add(
                    RunStepSnapshot(
                        id=late_snap_id,
                        tenant_id=old_attempt.tenant_id,
                        thread_id=run_b.thread_id,
                        run_id=run_b.id,
                        owner_id=1,
                        node_name="model",
                        step_index=1,
                        message_refs_json=[],
                        state_json={},
                    )
                )
                await commit_run_step(
                    late_db,
                    old_attempt,
                    snapshot_id=late_snap_id,
                    expected_prev_checkpoint_id=None,
                    ack_steer_ids=[str(steer_item["id"])],
                    model_calls_delta=1,
                    total_tokens_delta=999,
                )

        async with sessions.begin() as late_db:
            with pytest.raises(RunConflictError):
                await record_run_usage(late_db, old_attempt, model_calls_delta=5, total_tokens_delta=500)
            assert await set_run_execution_phase(late_db, run_b.id, old_attempt, RunExecutionPhase.THINKING) is False

        for op in (
            lambda db: complete_run(db, run_b.id, old_attempt, final_text="stale-final"),
            lambda db: fail_run(db, run_b.id, old_attempt, "runtime_error"),
            lambda db: pause_for_interrupt(db, run_b.id, old_attempt, "cp-late", interrupt_kind=InterruptKind.TOOL_APPROVAL),
        ):
            with pytest.raises(RunConflictError):
                async with sessions.begin() as late_db:
                    await op(late_db)

        async with sessions() as verify_db:
            assert await verify_db.get(RunStepSnapshot, late_snap_id) is None
            cur_b = await verify_db.get(AgentRun, run_b.id)
            assert cur_b is not None
            assert cur_b.state == RunState.RUNNING
            assert cur_b.worker_id == worker_b2
            assert int(cur_b.lease_epoch or 0) == new_attempt.epoch
            assert cur_b.lease_token == new_attempt.token
            assert cur_b.checkpoint_id is None
            assert int(cur_b.model_call_count or 0) == 0
            assert int(cur_b.reported_total_tokens or 0) == 0
            assert [item["id"] for item in (cur_b.pending_steering_messages or ())] == [steer_item["id"]]
    finally:
        await test_engine.dispose()
        async with admin_engine.connect() as conn:
            await conn.execute(
                text("SELECT pg_terminate_backend(pid) FROM pg_stat_activity WHERE datname = :db AND pid <> pg_backend_pid()"),
                {"db": db_name},
            )
            await conn.execute(text(f'DROP DATABASE IF EXISTS "{db_name}"'))
        await admin_engine.dispose()


@pytest.mark.slow
@pytest.mark.anyio
async def test_pg_p1_02_p1_03_p1_06_interleaved_takeover_events_and_stale_candidate(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """PG 16 双会话交错验证 P1-02（接管不回退新提交指针）、P1-03（接管后旧世代不能追加事件/消耗序号）、P1-06（同 Attempt 旧候选不得完成 Run）。"""
    db_name = f"loom_stage1b_races_{uuid4().hex[:10]}"
    urls = _pg_urls(db_name)
    if urls is None:
        pytest.skip("当前环境未配置 PostgreSQL 连接")
    admin_url, test_url = urls
    admin_engine = create_async_engine(admin_url, isolation_level="AUTOCOMMIT")
    try:
        async with admin_engine.connect() as conn:
            await conn.execute(text(f"CREATE DATABASE \"{db_name}\" TEMPLATE template0 ENCODING 'UTF8'"))
    except Exception as exc:
        await admin_engine.dispose()
        pytest.skip(f"PostgreSQL 不可用: {exc}")

    test_engine = create_async_engine(test_url, pool_size=8, max_overflow=4)
    sessions = async_sessionmaker(test_engine, expire_on_commit=False)
    try:
        async with test_engine.begin() as conn:
            await conn.execute(text("CREATE EXTENSION IF NOT EXISTS vector"))
            await conn.run_sync(Base.metadata.create_all)

        # ── P1-02：会话一读取 A 后在调用 requeue 前暂停，会话二提交 B（model_call_count=2），恢复会话一不得将指针回退至 A ──
        w2 = f"w-p102-{uuid4().hex[:8]}"
        snap_a, snap_b = str(uuid4()), str(uuid4())
        async with sessions.begin() as db:
            await register_worker(db, w2, max_concurrency=2)
            r2 = await create_run(db, 1, input_text="p1-02")
            c2 = await claim_run(db, r2.id, worker_id=w2)
            att2 = attempt_from_run(c2)
            db.add(
                RunStepSnapshot(
                    id=snap_a,
                    tenant_id=att2.tenant_id,
                    thread_id=r2.thread_id,
                    run_id=r2.id,
                    owner_id=1,
                    node_name="model",
                    step_index=1,
                    message_refs_json=[],
                    state_json={},
                )
            )
            await commit_run_step(db, att2, snapshot_id=snap_a, expected_prev_checkpoint_id=None, model_calls_delta=1)
            now = await db_shanghai_now(db)
            await db.execute(update(RunWorkerHeartbeat).where(RunWorkerHeartbeat.id == w2).values(last_seen_at=now - timedelta(seconds=120)))

        with system_cross_tenant_scope("test_p1_02"):
            async with sessions.begin() as s1:
                stale_run = await s1.get(AgentRun, r2.id)
                assert stale_run is not None and stale_run.checkpoint_id == snap_a
                async with sessions.begin() as s2:
                    s2.add(
                        RunStepSnapshot(
                            id=snap_b,
                            tenant_id=att2.tenant_id,
                            thread_id=r2.thread_id,
                            run_id=r2.id,
                            owner_id=1,
                            node_name="model",
                            step_index=2,
                            message_refs_json=[],
                            state_json={},
                        )
                    )
                    await commit_run_step(db=s2, attempt=att2, snapshot_id=snap_b, expected_prev_checkpoint_id=snap_a, model_calls_delta=1)
                with pytest.raises(RunConflictError):
                    await requeue_orphaned_run_for_failover(s1, stale_run, checkpoint_id=snap_a, stale_seconds=30)

            async with sessions.begin() as s3:
                assert await recover_orphaned_run(s3, r2.id, stale_seconds=30) is True
            async with sessions() as chk:
                cur2 = await chk.get(AgentRun, r2.id)
                assert cur2 is not None
                assert cur2.state == RunState.QUEUED
                assert cur2.checkpoint_id == snap_b
                assert int(cur2.model_call_count or 0) == 2

        # ── P1-03：append_running_events 与失联接管真正交错，接管后旧世代不得写入事件或消耗序号 ──
        w3 = f"w-p103-{uuid4().hex[:8]}"
        async with sessions.begin() as db:
            await register_worker(db, w3, max_concurrency=2)
            r3 = await create_run(db, 1, input_text="p1-03")
            c3 = await claim_run(db, r3.id, worker_id=w3)
            att3 = attempt_from_run(c3)
            now = await db_shanghai_now(db)
            await db.execute(update(RunWorkerHeartbeat).where(RunWorkerHeartbeat.id == w3).values(last_seen_at=now - timedelta(seconds=120)))

        entered_alloc = asyncio.Event()
        release_alloc = asyncio.Event()
        orig_alloc = runs_events.allocate_event_sequences

        async def _gated_alloc(db, run_id: str, count: int = 1) -> int:
            if run_id == r3.id and not entered_alloc.is_set():
                entered_alloc.set()
                await release_alloc.wait()
            return await orig_alloc(db, run_id, count)

        monkeypatch.setattr(runs_events, "allocate_event_sequences", _gated_alloc)
        try:

            async def _writer_task() -> bool:
                try:
                    async with sessions.begin() as db1:
                        await append_running_events(
                            db1,
                            r3.id,
                            att3,
                            [RunningEventDraft(event_type=RunEventType.TEXT_DELTA, content="stale_attempt")],
                        )
                    return True
                except RunConflictError:
                    return False

            async def _takeover_task() -> bool:
                await entered_alloc.wait()
                with system_cross_tenant_scope("test_p1_03_takeover"):
                    async with sessions.begin() as db2:
                        return await recover_orphaned_run(db2, r3.id, stale_seconds=30)

            t_write = asyncio.create_task(_writer_task())
            t_take = asyncio.create_task(_takeover_task())
            await entered_alloc.wait()
            await asyncio.sleep(0.15)
            release_alloc.set()
            _wrote_ok, took_ok = await asyncio.gather(t_write, t_take)
            assert took_ok is True
        finally:
            monkeypatch.setattr(runs_events, "allocate_event_sequences", orig_alloc)

        async with sessions() as chk:
            evs = list((await chk.scalars(select(AgentRunEvent).where(AgentRunEvent.run_id == r3.id).order_by(AgentRunEvent.sequence.asc()))).all())
            assert evs[-1].sequence >= len(evs)
            queued_indices = [i for i, e in enumerate(evs) if e.event_type == RunEventType.STATE and e.state == RunState.QUEUED]
            last_queued_idx = queued_indices[-1]
            after_takeover = evs[last_queued_idx + 1 :]
            assert not any(e.content == "stale_attempt" for e in after_takeover), f"接管后出现旧世代事件: {[(e.sequence, e.state, e.content) for e in evs]}"

        # ── P1-06：同一有效 Attempt 提交 A 后再提交 B，用旧候选 A 调用 complete_run 必须拒绝 ──
        w6 = f"w-p106-{uuid4().hex[:8]}"
        cp_a, cp_b = str(uuid4()), str(uuid4())
        async with sessions.begin() as db:
            await register_worker(db, w6, max_concurrency=2)
            r6 = await create_run(db, 1, input_text="p1-06")
            c6 = await claim_run(db, r6.id, worker_id=w6)
            att6 = attempt_from_run(c6)
            db.add(
                RunStepSnapshot(
                    id=cp_a,
                    tenant_id=att6.tenant_id,
                    thread_id=r6.thread_id,
                    run_id=r6.id,
                    owner_id=1,
                    node_name="model",
                    step_index=1,
                    message_refs_json=[],
                    state_json={},
                )
            )
            await commit_run_step(db, att6, snapshot_id=cp_a, expected_prev_checkpoint_id=None, model_calls_delta=1)
        async with sessions.begin() as db:
            db.add(
                RunStepSnapshot(
                    id=cp_b,
                    tenant_id=att6.tenant_id,
                    thread_id=r6.thread_id,
                    run_id=r6.id,
                    owner_id=1,
                    node_name="model",
                    step_index=2,
                    message_refs_json=[],
                    state_json={},
                )
            )
            await commit_run_step(db, att6, snapshot_id=cp_b, expected_prev_checkpoint_id=cp_a, model_calls_delta=1)

        with pytest.raises(RunConflictError):
            async with sessions.begin() as db:
                await complete_run(db, r6.id, att6, checkpoint_id=cp_a, final_text="old answer")

        async with sessions() as chk:
            cur6 = await chk.get(AgentRun, r6.id)
            assert cur6 is not None
            assert cur6.state == RunState.RUNNING
            assert cur6.checkpoint_id == cp_b
            assert int(cur6.model_call_count or 0) == 2
    finally:
        await test_engine.dispose()
        async with admin_engine.connect() as conn:
            await conn.execute(
                text("SELECT pg_terminate_backend(pid) FROM pg_stat_activity WHERE datname = :db AND pid <> pg_backend_pid()"),
                {"db": db_name},
            )
            await conn.execute(text(f'DROP DATABASE IF EXISTS "{db_name}"'))
        await admin_engine.dispose()
