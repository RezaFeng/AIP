# -*- coding: utf-8 -*-
"""验证运行 started_at 落盘、统一耗时计算 SSOT 及主对话/运行详情/子代理/协作群时间字段透出。"""

import asyncio
from collections.abc import AsyncGenerator
from contextlib import asynccontextmanager
from datetime import datetime, timedelta, timezone
from uuid import uuid4

from sqlalchemy import update
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker, create_async_engine

from app.core.enums.common import MessageRole
from app.core.enums.run import InterruptKind, RunExecutionMode, RunState, RunTriggerSource
from app.core.enums.space import SpaceMemberRole
from app.models.auth import Admin
from app.models.base import Base
from app.models.run import AgentRun, AgentRunMessage
from app.models.session import AgentSession
from app.models.space import CollabSpace, CollabSpaceMember
from app.schemas.run import RunOut, compute_run_elapsed_ms
from app.services.runtime.attempts import claim_run
from app.services.runtime.finalization import complete_run
from app.services.runtime.lifecycle import (
    attempt_from_run,
    create_run,
    transition_run_state,
)
from app.services.sessions.protocol import (
    load_session_messages_page,
    load_subagent_thread_detail,
)
from app.services.spaces.timeline import list_space_runs


@asynccontextmanager
async def _memory_db() -> AsyncGenerator[AsyncSession, None]:
    engine = create_async_engine("sqlite+aiosqlite:///:memory:")
    async with engine.begin() as conn:
        await conn.run_sync(Base.metadata.create_all)
    factory = async_sessionmaker(engine, expire_on_commit=False)
    try:
        async with factory() as session:
            yield session
    finally:
        await engine.dispose()


def test_compute_run_elapsed_ms_contract() -> None:
    t0 = datetime(2026, 12, 16, 20, 0, 0)
    t_start = t0 + timedelta(seconds=15)  # 排队 15 秒
    t_end = t_start + timedelta(seconds=84, milliseconds=400)

    # 进行中（无 finished_at）返回 None
    assert compute_run_elapsed_ms(create_time=t0, started_at=t_start, finished_at=None) is None

    # 正常执行：排除排队时长，按 finished_at - started_at 计算
    assert compute_run_elapsed_ms(create_time=t0, started_at=t_start, finished_at=t_end) == 84_400

    # 历史数据无 started_at：回退 finished_at - create_time
    assert compute_run_elapsed_ms(create_time=t0, started_at=None, finished_at=t_end) == 99_400

    # 时钟回拨保护：钳位为 0
    assert compute_run_elapsed_ms(create_time=t0, started_at=t_end, finished_at=t_start) == 0

    # 起点均缺失返回 None
    assert compute_run_elapsed_ms(create_time=None, started_at=None, finished_at=t_end) is None

    # naive 上海时间与 aware UTC 时间混用不报错（2026-12-16 20:00:15+08:00 == 12:00:15Z）
    t_end_utc = datetime(2026, 12, 16, 12, 1, 39, tzinfo=timezone.utc)
    assert compute_run_elapsed_ms(create_time=t0, started_at=t_start, finished_at=t_end_utc) == 84_000


def test_lifecycle_records_first_started_at_and_preserves_across_resume() -> None:
    async def _run() -> None:
        async with _memory_db() as db_session:
            run = await create_run(db_session, owner_id=1, model_id=1, input_text="分析任务")
            assert run.state == RunState.QUEUED
            assert run.started_at is None
            assert run.finished_at is None

            queued_out = RunOut.from_run(run, event_seq=1)
            assert queued_out.started_at is None
            assert queued_out.finished_at is None
            assert queued_out.elapsed_ms is None
            assert queued_out.server_now is not None
            assert queued_out.server_now.tzinfo is not None

            # 首次进入 running 写入 started_at
            claimed = await claim_run(db_session, run.id, lease_seconds=60)
            assert claimed.started_at is not None
            first_started_at = claimed.started_at
            running_out = RunOut.from_run(claimed, event_seq=2)
            assert running_out.started_at == first_started_at
            assert running_out.finished_at is None
            assert running_out.elapsed_ms is None
            assert running_out.server_now is not None
            assert running_out.server_now.tzinfo is not None

            # 模拟中断后恢复：再次进入 running 不应覆盖首次 started_at
            interrupted = await transition_run_state(
                db_session,
                claimed,
                RunState.INTERRUPTED,
                now=first_started_at + timedelta(seconds=5),
                checkpoint_id="ckpt-timing-1",
                lease_token=claimed.lease_token,
                require_lease=True,
                active_interrupt_kind=InterruptKind.TOOL_APPROVAL.value,
            )
            assert interrupted.started_at == first_started_at

            resumed = await transition_run_state(
                db_session,
                interrupted,
                RunState.RUNNING,
                now=first_started_at + timedelta(seconds=12),
                lease_token=str(uuid4()),
                lease_seconds=60,
            )
            assert resumed.state == RunState.RUNNING
            assert resumed.started_at == first_started_at

            # 进入终态后 RunOut 透出 started_at / finished_at / elapsed_ms
            completed = await complete_run(
                db_session,
                resumed.id,
                attempt=attempt_from_run(resumed),
                final_text="完成",
            )
            assert completed.started_at == first_started_at
            assert completed.finished_at is not None
            done_out = RunOut.from_run(completed, event_seq=5)
            assert done_out.started_at == first_started_at
            assert done_out.finished_at == completed.finished_at
            assert done_out.server_now is not None
            assert done_out.server_now.tzinfo is not None
            assert done_out.elapsed_ms == compute_run_elapsed_ms(
                create_time=completed.create_time,
                started_at=completed.started_at,
                finished_at=completed.finished_at,
            )

    asyncio.run(_run())


def test_session_messages_and_subagents_expose_run_timing_fields() -> None:
    async def _run() -> None:
        async with _memory_db() as db_session:
            session_id = str(uuid4())
            session = AgentSession(id=session_id, owner_id=1, thread_id=str(uuid4()), title="耗时透出验证")
            db_session.add(session)
            await db_session.flush()

            t_base = datetime(2026, 12, 16, 20, 0, 0)

            # 1. 正常完成轮次（排队 20s，执行 45s）
            run_ok_id = str(uuid4())
            run_ok = AgentRun(
                id=run_ok_id,
                owner_id=1,
                session_id=session_id,
                thread_id=str(uuid4()),
                state=RunState.COMPLETED,
                create_time=t_base,
                update_time=t_base + timedelta(seconds=65),
                started_at=t_base + timedelta(seconds=20),
                finished_at=t_base + timedelta(seconds=65),
            )
            # 2. 失败且无 assistant 消息的轮次（排队 5s，执行 12s）
            run_fail_id = str(uuid4())
            run_fail = AgentRun(
                id=run_fail_id,
                owner_id=1,
                session_id=session_id,
                thread_id=str(uuid4()),
                state=RunState.FAILED,
                failure_code="model_error",
                create_time=t_base + timedelta(minutes=2),
                update_time=t_base + timedelta(minutes=2, seconds=17),
                started_at=t_base + timedelta(minutes=2, seconds=5),
                finished_at=t_base + timedelta(minutes=2, seconds=17),
            )
            # 3. 历史无 started_at 轮次（回退 finished_at - create_time = 30s）
            run_legacy_id = str(uuid4())
            run_legacy = AgentRun(
                id=run_legacy_id,
                owner_id=1,
                session_id=session_id,
                thread_id=str(uuid4()),
                state=RunState.COMPLETED,
                create_time=t_base + timedelta(minutes=4),
                update_time=t_base + timedelta(minutes=4, seconds=30),
                started_at=None,
                finished_at=t_base + timedelta(minutes=4, seconds=30),
            )
            # 4. 进行中轮次（有 started_at，无 finished_at / elapsed_ms）
            run_active_id = str(uuid4())
            run_active = AgentRun(
                id=run_active_id,
                owner_id=1,
                session_id=session_id,
                thread_id=str(uuid4()),
                state=RunState.RUNNING,
                create_time=t_base + timedelta(minutes=6),
                update_time=t_base + timedelta(minutes=6, seconds=10),
                started_at=t_base + timedelta(minutes=6, seconds=3),
                finished_at=None,
            )
            # 5. 委派给 run_ok 的子代理运行（排队 2s，执行 18s）
            sub_thread_id = str(uuid4())
            sub_run_id = str(uuid4())
            sub_run = AgentRun(
                id=sub_run_id,
                owner_id=1,
                session_id=session_id,
                parent_run_id=run_ok_id,
                thread_id=sub_thread_id,
                display_name="核查子代理",
                trigger_source=RunTriggerSource.DELEGATION,
                execution_mode=RunExecutionMode.SYNC,
                state=RunState.COMPLETED,
                create_time=t_base + timedelta(seconds=25),
                update_time=t_base + timedelta(seconds=45),
                started_at=t_base + timedelta(seconds=27),
                finished_at=t_base + timedelta(seconds=45),
            )
            db_session.add_all([run_ok, run_fail, run_legacy, run_active, sub_run])
            await db_session.flush()
            # 确保 create_time 不被默认触发器覆盖
            for run_obj, created in (
                (run_ok, t_base),
                (run_fail, t_base + timedelta(minutes=2)),
                (run_legacy, t_base + timedelta(minutes=4)),
                (run_active, t_base + timedelta(minutes=6)),
                (sub_run, t_base + timedelta(seconds=25)),
            ):
                await db_session.execute(update(AgentRun).where(AgentRun.id == run_obj.id).values(create_time=created))

            db_session.add_all(
                [
                    AgentRunMessage(owner_id=1, run_id=run_ok_id, role=MessageRole.USER, content="问题1"),
                    AgentRunMessage(owner_id=1, run_id=run_ok_id, role=MessageRole.ASSISTANT, content="回答1"),
                    AgentRunMessage(owner_id=1, run_id=run_fail_id, role=MessageRole.USER, content="失败问题"),
                    AgentRunMessage(owner_id=1, run_id=run_legacy_id, role=MessageRole.USER, content="历史问题"),
                    AgentRunMessage(owner_id=1, run_id=run_legacy_id, role=MessageRole.ASSISTANT, content="历史回答"),
                    AgentRunMessage(owner_id=1, run_id=run_active_id, role=MessageRole.USER, content="进行中问题"),
                    AgentRunMessage(owner_id=1, run_id=sub_run_id, role=MessageRole.USER, content="子任务"),
                    AgentRunMessage(owner_id=1, run_id=sub_run_id, role=MessageRole.ASSISTANT, content="子任务结果"),
                ]
            )
            await db_session.commit()

            page = await load_session_messages_page(db_session, session, owner_id=1)
            by_run_role = {(item.run_id, item.role): item for item in page.items}

            # 正常完成轮次：user 与 assistant 同步透出且排除排队时间
            ok_user = by_run_role[(run_ok_id, MessageRole.USER)]
            ok_asst = by_run_role[(run_ok_id, MessageRole.ASSISTANT)]
            assert ok_user.elapsed_ms == 45_000
            assert ok_asst.elapsed_ms == 45_000
            assert ok_user.run_started_at is not None
            assert ok_user.run_finished_at is not None
            assert ok_user.run_started_at == ok_asst.run_started_at
            assert ok_user.run_finished_at == ok_asst.run_finished_at

            # 子代理摘要同步透出 started_at 与 elapsed_ms
            assert len(ok_asst.subagents) == 1
            assert ok_asst.subagents[0].started_at is not None
            assert ok_asst.subagents[0].finished_at is not None
            assert ok_asst.subagents[0].elapsed_ms == 18_000

            # 失败无 assistant 消息轮次：user 消息可拿到 elapsed_ms
            fail_user = by_run_role[(run_fail_id, MessageRole.USER)]
            assert (run_fail_id, MessageRole.ASSISTANT) not in by_run_role
            assert fail_user.run_started_at is not None
            assert fail_user.run_finished_at is not None
            assert fail_user.elapsed_ms == 12_000

            # 历史无 started_at 轮次：自动回退 finished_at - create_time
            legacy_asst = by_run_role[(run_legacy_id, MessageRole.ASSISTANT)]
            assert legacy_asst.run_started_at is None
            assert legacy_asst.run_finished_at is not None
            assert legacy_asst.elapsed_ms == 30_000

            # 进行中轮次：透出 run_started_at，run_finished_at 与 elapsed_ms 为空
            active_user = by_run_role[(run_active_id, MessageRole.USER)]
            assert active_user.run_started_at is not None
            assert active_user.run_finished_at is None
            assert active_user.elapsed_ms is None

            # 子代理线程详情轮次同步透出 started_at 与 elapsed_ms
            detail = await load_subagent_thread_detail(db_session, session, sub_thread_id, owner_id=1)
            assert len(detail.turns) == 1
            assert detail.turns[0].started_at is not None
            assert detail.turns[0].finished_at is not None
            assert detail.turns[0].elapsed_ms == 18_000

    asyncio.run(_run())


def test_space_run_summary_exposes_timing_fields() -> None:
    async def _run() -> None:
        async with _memory_db() as db_session:
            admin = Admin(id=1, username="owner", nickname="负责人", password="x", role="admin")
            space_id = str(uuid4())
            space = CollabSpace(id=space_id, owner_id=1, title="测试群")
            member = CollabSpaceMember(space_id=space_id, user_id=1, role=SpaceMemberRole.OWNER)
            db_session.add_all([admin, space, member])
            await db_session.flush()

            t_base = datetime(2026, 12, 16, 20, 10, 0)
            done_run = AgentRun(
                id=str(uuid4()),
                owner_id=1,
                space_id=space_id,
                triggered_by_user_id=1,
                thread_id=str(uuid4()),
                state=RunState.COMPLETED,
                create_time=t_base,
                update_time=t_base + timedelta(seconds=95),
                started_at=t_base + timedelta(seconds=11),
                finished_at=t_base + timedelta(seconds=95),
            )
            active_run = AgentRun(
                id=str(uuid4()),
                owner_id=1,
                space_id=space_id,
                triggered_by_user_id=1,
                thread_id=str(uuid4()),
                state=RunState.RUNNING,
                create_time=t_base + timedelta(minutes=2),
                update_time=t_base + timedelta(minutes=2, seconds=5),
                started_at=t_base + timedelta(minutes=2, seconds=4),
                finished_at=None,
            )
            db_session.add_all([done_run, active_run])
            await db_session.commit()

            summaries = await list_space_runs(db_session, space.id, actor_id=admin.id)
            by_id = {item.run_id: item for item in summaries}

            done_item = by_id[done_run.id]
            assert done_item.started_at is not None
            assert done_item.finished_at is not None
            assert done_item.elapsed_ms == 84_000

            active_item = by_id[active_run.id]
            assert active_item.started_at is not None
            assert active_item.finished_at is None
            assert active_item.elapsed_ms is None

    asyncio.run(_run())
