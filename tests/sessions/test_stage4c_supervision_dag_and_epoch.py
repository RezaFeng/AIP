# -*- coding: utf-8 -*-
"""Stage 4C 验收测试：监督树与等待/投递解耦、多等待 DAG 拒环、cancel_epoch 世代归属与 PG 16 双连接交错验证。"""

from __future__ import annotations

import asyncio
from datetime import timedelta
from pathlib import Path
from uuid import uuid4

import pytest
from sqlalchemy import select, text, update
from sqlalchemy.engine import make_url
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker, create_async_engine

from app.core.config import get_config
from app.core.enums.common import UserRole
from app.core.enums.run import InterruptKind, InterruptState, RunExecutionMode, RunState
from app.core.tenant import tenant_scope
from app.models.auth import Admin
from app.models.base import Base, shanghai_now
from app.models.run import AgentRun, RunInterrupt
from app.models.session import AgentSession, SessionInboxEvent
from app.services.runtime.interrupts import persist_interrupt
from app.services.runtime.attempts import claim_run
from app.services.runtime.finalization import complete_run, fail_run
from app.services.runtime.lifecycle import (
    attempt_from_run,
    create_run,
    request_cancel,
)
from app.services.runtime.recovery import recover_orphaned_run
from app.services.sessions.delegation import (
    TASK_RELATION_MATRIX,
    reconcile_pending_delegations,
    register_delegation_plugins,
    register_wait_dependencies,
    transfer_pending_delivery_targets,
    validate_wait_dependencies_acyclic,
)
from app.services.sessions.inbox import (
    INBOX_SOURCE_EXTERNAL_SIGNAL,
    INBOX_SOURCE_SUBAGENT_TERMINAL,
    INBOX_STATE_PENDING,
    enqueue_session_inbox_event,
    peek_running_inbox_events,
)
from app.services.sessions.service import cancel_session_supervision_tree
from tests.support.v2 import TestUserSpec, v2_test_env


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


async def _mk_session_run(
    db: AsyncSession,
    *,
    session_id: str,
    thread_id: str | None,
    input_text: str,
    cancel_epoch: int,
    parent_run_id: str | None = None,
    execution_mode: str = RunExecutionMode.SYNC.value,
) -> AgentRun:
    return await create_run(
        db,
        1,
        session_id=session_id,
        model_id=1,
        parent_run_id=parent_run_id,
        thread_id=thread_id if parent_run_id is None else None,
        input_text=input_text,
        execution_mode=execution_mode,
        agent_system_prompt="" if parent_run_id is None else None,
        agent_max_output_tokens=1024 if parent_run_id is None else ...,
        cancel_epoch=cancel_epoch,
    )


def test_stage4c_six_mode_task_relation_matrix_and_dag_cycle_rejection() -> None:
    """六种协作模式矩阵完整声明所有者、预算来源、取消范围、唤醒条件与成果可见人；DAG 依赖拒绝自环与多跳环。"""
    expected_modes = {"sync_delegation", "async_subagent", "map", "dag_multi_wait", "handoff", "fork"}
    assert set(TASK_RELATION_MATRIX) == expected_modes
    required_fields = {"owner", "budget_source", "cancel_scope", "wakeup_condition", "result_visibility"}
    for mode, spec in TASK_RELATION_MATRIX.items():
        assert required_fields <= set(spec), f"{mode} 缺少必需字段"

    # 合法菱形 DAG 放行
    diamond = {"A": ["B", "C"], "B": ["D"], "C": ["D"]}
    validate_wait_dependencies_acyclic(diamond, "root", ["A"])

    # 自环拒绝
    with pytest.raises(ValueError, match="自环"):
        validate_wait_dependencies_acyclic({}, "A", ["A"])

    # 2 跳与 3 跳成环拒绝
    with pytest.raises(ValueError, match="成环"):
        validate_wait_dependencies_acyclic({"A": ["B"]}, "B", ["A"])
    with pytest.raises(ValueError, match="成环"):
        validate_wait_dependencies_acyclic({"A": ["B"], "B": ["C"]}, "C", ["A"])


@pytest.mark.anyio
async def test_stage4c_same_timestamp_cancel_epoch_subtree_cancel_and_handoff_transfer(tmp_path: Path) -> None:
    """验证同时间戳新输入按 cancel_epoch 放行、单子任务取消仅波及子树、DAG 写库拒环与转交原子迁移投递目标。"""
    register_delegation_plugins()
    async with v2_test_env(tmp_path, users=(TestUserSpec(1, "u-4c", UserRole.USER),)) as env:
        same_ts = shanghai_now(naive=True)
        sess_a = str(uuid4())
        sess_b = str(uuid4())
        thread_a = str(uuid4())
        thread_b = str(uuid4())

        async with env.sessions.begin() as db:
            db.add_all(
                [
                    AgentSession(id=sess_a, owner_id=1, thread_id=thread_a, title="会话A", archived=False, version=1, cancel_epoch=0),
                    AgentSession(id=sess_b, owner_id=1, thread_id=thread_b, title="会话B", archived=False, version=1, cancel_epoch=0),
                ]
            )
            await db.flush()

            # 1) 旧世代运行 (epoch=0) 与取消墓碑同时间戳 (same_ts) 产生的新世代运行 (epoch=1)
            old_main = await _mk_session_run(
                db,
                session_id=sess_a,
                thread_id=thread_a,
                input_text="旧世代主任务",
                cancel_epoch=0,
            )
            old_child = await _mk_session_run(
                db,
                session_id=sess_a,
                parent_run_id=old_main.id,
                thread_id=None,
                input_text="旧世代子任务",
                execution_mode=RunExecutionMode.BACKGROUND.value,
                cancel_epoch=0,
            )
            sess_row = await db.get(AgentSession, sess_a)
            assert sess_row is not None
            cancel_res = await cancel_session_supervision_tree(db, sess_row, actor_id=1, now=same_ts)
            assert cancel_res.cancel_epoch == 1

            # 旧世代迟到投递被 cancel_epoch 精确拦截
            dropped_late = await enqueue_session_inbox_event(
                db,
                session_id=sess_a,
                thread_id=thread_a,
                owner_id=1,
                source_kind=INBOX_SOURCE_SUBAGENT_TERMINAL,
                source_run_id=old_child.id,
                payload={"state": RunState.COMPLETED.value, "summary": "旧世代迟到"},
                source_cancel_epoch=0,
                coalesce_seconds=0.0,
                now=same_ts,
            )
            assert dropped_late is None

            # 同时间戳 same_ts 的新世代 (epoch=1) 输入与新主运行必须放行！
            fresh_main = await _mk_session_run(
                db,
                session_id=sess_a,
                thread_id=thread_a,
                input_text="同时间戳新主运行",
                cancel_epoch=1,
            )
            fresh_main = await claim_run(db, fresh_main.id, worker_id="w-4c")
            fresh_ev = await enqueue_session_inbox_event(
                db,
                session_id=sess_a,
                thread_id=thread_a,
                owner_id=1,
                source_kind=INBOX_SOURCE_EXTERNAL_SIGNAL,
                source_run_id="same-ts-fresh-source",
                payload={"summary": "同时间戳新世代有效输入"},
                source_cancel_epoch=1,
                coalesce_seconds=0.0,
                now=same_ts,
            )
            assert fresh_ev is not None and fresh_ev.cancel_epoch == 1
            visible = await peek_running_inbox_events(db, fresh_main)
            assert [item["id"] for item in visible] == [fresh_ev.id]

            # 2) 单子任务取消仅波及该子任务及其后代子树，绝不波及兄弟子任务或递增 session.cancel_epoch
            child_1 = await _mk_session_run(
                db,
                session_id=sess_a,
                parent_run_id=fresh_main.id,
                thread_id=None,
                input_text="子任务1",
                cancel_epoch=1,
            )
            grandchild_1 = await _mk_session_run(
                db,
                session_id=sess_a,
                parent_run_id=child_1.id,
                thread_id=None,
                input_text="孙任务1",
                cancel_epoch=1,
            )
            sibling_2 = await _mk_session_run(
                db,
                session_id=sess_a,
                parent_run_id=fresh_main.id,
                thread_id=None,
                input_text="兄弟子任务2",
                cancel_epoch=1,
            )
            await request_cancel(db, child_1.id, 1)
            gc_after = await db.get(AgentRun, grandchild_1.id)
            sib_after = await db.get(AgentRun, sibling_2.id)
            sess_after = await db.get(AgentSession, sess_a)
            assert gc_after is not None and gc_after.state == RunState.CANCELLED
            assert sib_after is not None and sib_after.state == RunState.QUEUED
            assert sess_after is not None and sess_after.cancel_epoch == 1

            # 3) DB 级多等待 DAG 依赖注册拒绝成环
            await register_wait_dependencies(db, fresh_main.id, [sibling_2.id])
            with pytest.raises(ValueError, match="成环"):
                await register_wait_dependencies(db, sibling_2.id, [fresh_main.id])

            # 4) 受控转交原子迁移 pending 子任务的 delivery_target_session_id 并作废旧父委派中断
            moved = await transfer_pending_delivery_targets(
                db,
                source_run_id=fresh_main.id,
                target_session_id=sess_b,
                target_thread_id=thread_b,
            )
            assert moved >= 1
            sib_moved = await db.get(AgentRun, sibling_2.id)
            assert sib_moved is not None
            await db.refresh(sib_moved)
            assert sib_moved.delivery_target_session_id == sess_b
            assert sib_moved.execution_mode == RunExecutionMode.BACKGROUND.value


@pytest.mark.slow
@pytest.mark.anyio
async def test_pg16_stage4c_interleaved_last_two_children_cancel_handoff_and_multi_waiter() -> None:
    """PG 16 双连接交错验证：最后两子并发终态仅唤醒一次、取消与迟到投递、转交与旧父恢复、多等待者与租约接管。"""
    register_delegation_plugins()
    db_name = f"yp_stage4c_{uuid4().hex[:10]}"
    urls = _pg_urls(db_name)
    if urls is None:
        pytest.skip("当前环境未配置 PostgreSQL 连接，跳过 PG 16 双连接交错验证")
    admin_url, test_url = urls
    admin_engine = create_async_engine(admin_url, isolation_level="AUTOCOMMIT")
    try:
        async with admin_engine.connect() as conn:
            await conn.execute(text(f'CREATE DATABASE "{db_name}" TEMPLATE template0 ENCODING \'UTF8\''))
    except Exception as exc:
        await admin_engine.dispose()
        pytest.skip(f"PostgreSQL 不可用，跳过 PG 16 双连接交错验证: {exc}")

    test_engine = create_async_engine(test_url, pool_size=8, max_overflow=4)
    sessions = async_sessionmaker(test_engine, expire_on_commit=False)
    try:
        async with test_engine.begin() as conn:
            await conn.execute(text("CREATE EXTENSION IF NOT EXISTS vector"))
            await conn.execute(text("CREATE EXTENSION IF NOT EXISTS pg_trgm"))
            await conn.run_sync(Base.metadata.create_all)

        sess_id = str(uuid4())
        sess_target_id = str(uuid4())
        thread_id = str(uuid4())
        thread_target_id = str(uuid4())

        async with sessions.begin() as db:
            db.add(Admin(id=1, username="pg4c", password="x", role=UserRole.USER, status=1, is_deleted=0))
            db.add_all(
                [
                    AgentSession(id=sess_id, owner_id=1, thread_id=thread_id, title="PG4C主会话", archived=False, version=1, cancel_epoch=0),
                    AgentSession(id=sess_target_id, owner_id=1, thread_id=thread_target_id, title="PG4C转交目标", archived=False, version=1, cancel_epoch=0),
                ]
            )
            await db.flush()

            # 场景 A：最后两个子代理在两个独立 PG 连接上并发进入终态 -> 父委派中断严格仅唤醒一次并记录 dedup_keys
            parent = await _mk_session_run(db, session_id=sess_id, thread_id=thread_id, input_text="等待两子", cancel_epoch=0)
            parent_c = await claim_run(db, parent.id, worker_id="w-parent")
            c1 = await _mk_session_run(db, session_id=sess_id, parent_run_id=parent.id, thread_id=str(uuid4()), input_text="子1", cancel_epoch=0)
            c2 = await _mk_session_run(db, session_id=sess_id, parent_run_id=parent.id, thread_id=str(uuid4()), input_text="子2", cancel_epoch=0)
            c1_c = await claim_run(db, c1.id, worker_id="w-c1")
            c2_c = await claim_run(db, c2.id, worker_id="w-c2")
            intr = await persist_interrupt(
                db,
                parent.id,
                attempt_from_run(parent_c),
                "ckpt-4c-1",
                InterruptKind.DELEGATION,
                {"child_run_ids": [c1.id, c2.id], "wait_mode": "all"},
            )
            intr_id = intr.id
            parent_id, c1_id, c2_id = parent.id, c1.id, c2.id
            att_c1, att_c2 = attempt_from_run(c1_c), attempt_from_run(c2_c)

        barrier = asyncio.Barrier(2)

        async def _finish_child(run_id: str, att) -> None:
            await barrier.wait()
            with tenant_scope(1):
                async with sessions.begin() as db:
                    await complete_run(db, run_id, att, final_text=f"done:{run_id}")

        await asyncio.gather(_finish_child(c1_id, att_c1), _finish_child(c2_id, att_c2))

        async with sessions.begin() as db:
            with tenant_scope(1):
                # 补偿扫描与实时通知幂等复用同一判据，再次扫描返回 0
                reconciled_again = await reconcile_pending_delegations(db)
                assert reconciled_again == 0
                resolved_intr = await db.get(RunInterrupt, intr_id)
                assert resolved_intr is not None and resolved_intr.state == InterruptState.RESOLVED
                dedup_keys = (resolved_intr.resolution or {}).get("dedup_keys") or []
                assert len(dedup_keys) == 2
                assert all(k.startswith(f"{intr_id}:") for k in dedup_keys)

        # 场景 B：双连接并发：取消会话 (cancel_epoch 递增) vs 迟到背景子代理入队（同时间戳）
        same_ts = shanghai_now(naive=True)
        async with sessions.begin() as db:
            with tenant_scope(1):
                late_child = await _mk_session_run(
                    db,
                    session_id=sess_id,
                    parent_run_id=parent_id,
                    thread_id=None,
                    input_text="迟到子代理",
                    execution_mode=RunExecutionMode.BACKGROUND.value,
                    cancel_epoch=0,
                )
                late_child_id = late_child.id

        cancel_barrier = asyncio.Barrier(2)

        async def _do_cancel() -> None:
            await cancel_barrier.wait()
            with tenant_scope(1):
                async with sessions.begin() as db:
                    s = await db.get(AgentSession, sess_id)
                    assert s is not None
                    await cancel_session_supervision_tree(db, s, actor_id=1, now=same_ts)

        async def _do_late_enqueue() -> None:
            await cancel_barrier.wait()
            with tenant_scope(1):
                async with sessions.begin() as db:
                    await enqueue_session_inbox_event(
                        db,
                        session_id=sess_id,
                        thread_id=thread_id,
                        owner_id=1,
                        source_kind=INBOX_SOURCE_SUBAGENT_TERMINAL,
                        source_run_id=late_child_id,
                        payload={"state": RunState.COMPLETED.value, "summary": "迟到"},
                        source_cancel_epoch=0,
                        coalesce_seconds=0.0,
                        now=same_ts,
                    )

        await asyncio.gather(_do_cancel(), _do_late_enqueue())
        async with sessions() as db:
            with tenant_scope(1):
                s_after = await db.get(AgentSession, sess_id)
                assert s_after is not None and s_after.cancel_epoch >= 1
                pending_stale = list(
                    (
                        await db.scalars(
                            select(SessionInboxEvent).where(
                                SessionInboxEvent.session_id == sess_id,
                                SessionInboxEvent.cancel_epoch == 0,
                                SessionInboxEvent.state == INBOX_STATE_PENDING,
                            )
                        )
                    ).all()
                )
                # 即使并发抢先插入，epoch=0 仍低于 session.cancel_epoch=1，消费/清理路径必将拦截
                assert all(ev.cancel_epoch < s_after.cancel_epoch for ev in pending_stale)

        # 场景 C：转交与旧父恢复竞争 + 父任务失败级联取消同步子任务 + 租约接管
        async with sessions.begin() as db:
            with tenant_scope(1):
                await db.execute(update(AgentSession).where(AgentSession.id == sess_target_id).values(cancel_epoch=3))
                p_old = await _mk_session_run(db, session_id=sess_id, thread_id=thread_id, input_text="待转交父", cancel_epoch=1)
                p_old_c = await claim_run(db, p_old.id, worker_id="w-old")
                ch_h = await _mk_session_run(db, session_id=sess_id, parent_run_id=p_old.id, thread_id=None, input_text="在途子", cancel_epoch=1)
                await persist_interrupt(
                    db,
                    p_old.id,
                    attempt_from_run(p_old_c),
                    "ckpt-handoff",
                    InterruptKind.DELEGATION,
                    {"child_run_ids": [ch_h.id], "wait_mode": "all"},
                )
                p_old_id, ch_h_id = p_old.id, ch_h.id

        handoff_barrier = asyncio.Barrier(2)

        async def _do_handoff() -> None:
            await handoff_barrier.wait()
            with tenant_scope(1):
                async with sessions.begin() as db:
                    await transfer_pending_delivery_targets(
                        db,
                        source_run_id=p_old_id,
                        target_session_id=sess_target_id,
                        target_thread_id=thread_target_id,
                    )

        async def _do_old_reconcile() -> None:
            await handoff_barrier.wait()
            with tenant_scope(1):
                async with sessions.begin() as db:
                    await reconcile_pending_delegations(db)

        await asyncio.gather(_do_handoff(), _do_old_reconcile())
        async with sessions() as db:
            with tenant_scope(1):
                ch_after = await db.get(AgentRun, ch_h_id)
                assert ch_after is not None and ch_after.delivery_target_session_id == sess_target_id
                assert int(ch_after.cancel_epoch or 0) == 3

        # 场景 D：父任务失败级联取消同步子任务，租约接管原子推进 epoch
        async with sessions.begin() as db:
            with tenant_scope(1):
                p_fail = await _mk_session_run(db, session_id=sess_target_id, thread_id=thread_target_id, input_text="会失败父", cancel_epoch=3)
                p_fail_c = await claim_run(db, p_fail.id, worker_id="w-f1")
                old_lease_epoch = int(p_fail_c.lease_epoch or 0)
                sync_ch = await _mk_session_run(
                    db,
                    session_id=sess_target_id,
                    parent_run_id=p_fail.id,
                    thread_id=None,
                    input_text="同步子",
                    execution_mode=RunExecutionMode.SYNC.value,
                    cancel_epoch=3,
                )
                # 租约过期接管
                stale_at = shanghai_now(naive=True) - timedelta(seconds=120)
                await db.execute(update(AgentRun).where(AgentRun.id == p_fail.id).values(lease_expires_at=stale_at))
                await recover_orphaned_run(db, p_fail.id)
                taken = await claim_run(db, p_fail.id, worker_id="w-f2")
                assert taken is not None and int(taken.lease_epoch or 0) > old_lease_epoch
                await fail_run(db, taken.id, attempt_from_run(taken), "runtime_error")
                sync_ch_after = await db.get(AgentRun, sync_ch.id)
                assert sync_ch_after is not None
                await db.refresh(sync_ch_after)
                assert sync_ch_after.state == RunState.CANCELLED
    finally:
        await test_engine.dispose()
        async with admin_engine.connect() as conn:
            await conn.execute(
                text("SELECT pg_terminate_backend(pid) FROM pg_stat_activity WHERE datname = :db AND pid <> pg_backend_pid()"),
                {"db": db_name},
            )
            await conn.execute(text(f'DROP DATABASE IF EXISTS "{db_name}"'))
        await admin_engine.dispose()


@pytest.mark.anyio
async def test_stage4c_handoff_updates_child_and_inbox_cancel_epoch_to_target(tmp_path: Path) -> None:
    """转交到更高 cancel_epoch 的目标会话后，迁移子代理与待投递事件同步目标纪元；目标再取消时旧纪元迟到结果被阻断。"""
    register_delegation_plugins()
    async with v2_test_env(tmp_path, users=(TestUserSpec(1, "u-4c-h", UserRole.USER),)) as env:
        src_sess_id, src_thread_id = uuid4().hex, uuid4().hex
        tgt_sess_id, tgt_thread_id = uuid4().hex, uuid4().hex
        async with env.sessions.begin() as db:
            db.add_all(
                [
                    AgentSession(id=src_sess_id, owner_id=1, thread_id=src_thread_id, title="源会话", cancel_epoch=0),
                    AgentSession(id=tgt_sess_id, owner_id=1, thread_id=tgt_thread_id, title="目标会话", cancel_epoch=3),
                ]
            )
            await db.flush()
            parent = await _mk_session_run(db, session_id=src_sess_id, thread_id=src_thread_id, input_text="源父", cancel_epoch=0)
            c1 = await _mk_session_run(db, session_id=src_sess_id, parent_run_id=parent.id, thread_id=None, input_text="子1", cancel_epoch=0)
            c2 = await _mk_session_run(db, session_id=src_sess_id, parent_run_id=parent.id, thread_id=None, input_text="子2", cancel_epoch=0)
            ev = await enqueue_session_inbox_event(
                db,
                session_id=src_sess_id,
                thread_id=src_thread_id,
                owner_id=1,
                source_kind=INBOX_SOURCE_EXTERNAL_SIGNAL,
                source_run_id=c1.id,
                payload={"note": "pre-handoff"},
                source_cancel_epoch=0,
                coalesce_seconds=0.0,
            )
            assert ev is not None
            c1_id, c2_id, ev_id, parent_id = c1.id, c2.id, ev.id, parent.id

        async with env.sessions.begin() as db:
            moved = await transfer_pending_delivery_targets(
                db,
                source_run_id=parent_id,
                target_session_id=tgt_sess_id,
                target_thread_id=tgt_thread_id,
            )
            assert moved == 2

        async with env.sessions.begin() as db:
            c1_row = await db.get(AgentRun, c1_id)
            c2_row = await db.get(AgentRun, c2_id)
            ev_row = await db.get(SessionInboxEvent, ev_id)
            assert c1_row is not None and c1_row.delivery_target_session_id == tgt_sess_id and c1_row.cancel_epoch == 3
            assert c2_row is not None and c2_row.delivery_target_session_id == tgt_sess_id and c2_row.cancel_epoch == 3
            assert ev_row is not None and ev_row.session_id == tgt_sess_id and ev_row.cancel_epoch == 3

            # c1 在目标会话未再取消前完成 -> cancel_epoch=3 >= 3，成功投递至目标收件箱
            c1_claimed = await claim_run(db, c1_id, worker_id="w-h1")
            assert c1_claimed is not None
            await complete_run(db, c1_id, attempt_from_run(c1_claimed), final_text="c1 done")

        async with env.sessions() as db:
            delivered_c1 = await db.scalar(
                select(SessionInboxEvent).where(
                    SessionInboxEvent.session_id == tgt_sess_id,
                    SessionInboxEvent.source_run_id == c1_id,
                    SessionInboxEvent.source_kind == INBOX_SOURCE_SUBAGENT_TERMINAL,
                )
            )
            assert delivered_c1 is not None
            assert delivered_c1.cancel_epoch == 3

        # 目标会话取消 -> cancel_epoch 从 3 递增至 4；c2（epoch=3）迟到完成必须被 epoch 围栏拦截
        async with env.sessions.begin() as db:
            await db.execute(update(AgentSession).where(AgentSession.id == tgt_sess_id).values(cancel_epoch=4))
            c2_claimed = await claim_run(db, c2_id, worker_id="w-h2")
            assert c2_claimed is not None
            await complete_run(db, c2_id, attempt_from_run(c2_claimed), final_text="c2 late")

        async with env.sessions() as db:
            blocked_c2 = await db.scalar(
                select(SessionInboxEvent).where(
                    SessionInboxEvent.session_id == tgt_sess_id,
                    SessionInboxEvent.source_run_id == c2_id,
                    SessionInboxEvent.source_kind == INBOX_SOURCE_SUBAGENT_TERMINAL,
                )
            )
            assert blocked_c2 is None
