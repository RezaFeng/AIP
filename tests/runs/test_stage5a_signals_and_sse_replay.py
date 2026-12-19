"""Stage 5A：事务提交与后置信号分离、纯函数 SSE 回放状态转换与并发/故障边界验证。"""

import asyncio
import json
from pathlib import Path
import time
from types import SimpleNamespace
from typing import Any

import pytest
from sqlalchemy import update

from app.core.enums.run import InterruptKind, RunExecutionMode, RunState
from app.core.security import utc_now
from app.core.tenant import tenant_scope
from app.models.auth import Admin, AuthSession
from app.services.runtime.attempts import append_system_ag_ui_events
from app.services.runtime.attempts import claim_run
from app.services.runtime.finalization import complete_run
from app.services.runtime.lifecycle import (
    attempt_from_run,
    create_run,
    drain_run_notifications,
    pop_post_commit_signals,
    queue_blackboard_revision,
    queue_run_cancel_signal,
    queue_run_notification,
    queue_worker_wakeup,
)
from app.services.runtime.streaming import bus as bus_module
from app.services.runtime.streaming import sse as sse_module
from app.services.runtime.streaming.sse import (
    ReplaySourceCursor,
    ReplaySourceSnapshot,
    ReplayState,
    ReplayTransitionInput,
    advance_run_replay_state,
)
from tests.support.v2 import v2_test_env


def _ev_started(run_id: str, thread_id: str = "t-1") -> dict[str, Any]:
    return {
        "type": "RUN_STARTED",
        "threadId": thread_id,
        "runId": run_id,
        "timestamp": 1000,
        "protocolVersion": "1.0",
    }


def _ev_text_start(msg_id: str) -> dict[str, Any]:
    return {"type": "TEXT_MESSAGE_START", "messageId": msg_id, "role": "assistant", "timestamp": 1001}


def _ev_text_delta(msg_id: str, delta: str) -> dict[str, Any]:
    return {"type": "TEXT_MESSAGE_CONTENT", "messageId": msg_id, "delta": delta, "timestamp": 1002}


def _ev_text_end(msg_id: str) -> dict[str, Any]:
    return {"type": "TEXT_MESSAGE_END", "messageId": msg_id, "timestamp": 1003}


def _ev_finished(run_id: str, thread_id: str = "t-1") -> dict[str, Any]:
    return {
        "type": "RUN_FINISHED",
        "threadId": thread_id,
        "runId": run_id,
        "timestamp": 1004,
        "outcome": {"type": "success"},
    }


def _ev_delegation_interrupt(run_id: str, thread_id: str = "t-1") -> dict[str, Any]:
    return {
        "type": "RUN_FINISHED",
        "threadId": thread_id,
        "runId": run_id,
        "timestamp": 1004,
        "outcome": {
            "type": "interrupt",
            "interrupts": [
                {
                    "id": "intr-1",
                    "reason": InterruptKind.DELEGATION.value,
                    "message": "waiting",
                }
            ],
        },
    }


def _parse_protocol_ids(chunks: list[str]) -> list[tuple[str, int, str]]:
    """从 SSE 文本块中提取 (run_id, sequence, event_type)。"""
    out: list[tuple[str, int, str]] = []
    for chunk in chunks:
        if not chunk.startswith("id: "):
            continue
        lines = [line for line in chunk.splitlines() if line]
        id_val = lines[0].removeprefix("id: ").strip()
        rid, _sep, seq_str = id_val.rpartition(":")
        data_line = next((line for line in lines if line.startswith("data: ")), "")
        payload = json.loads(data_line.removeprefix("data: ")) if data_line else {}
        out.append((rid, int(seq_str), str(payload.get("type") or "")))
    return out


def _make_fake_request(
    session_id: str,
    *,
    expires_at: float | None = None,
    disconnected_flag: dict[str, bool] | None = None,
    tenant_id: int = 1,
) -> SimpleNamespace:
    state = SimpleNamespace(
        auth_session_id=session_id,
        auth_token_version=0,
        auth_token_expires_at=expires_at if expires_at is not None else (time.time() + 300.0),
        tenant_id=tenant_id,
    )

    async def _is_disconnected() -> bool:
        return bool(disconnected_flag and disconnected_flag.get("disconnected"))

    return SimpleNamespace(state=state, is_disconnected=_is_disconnected)


# ---------------------------------------------------------------------------
# 1. 纯函数回放状态转换测试（零 DB / 零网络）
# ---------------------------------------------------------------------------


def test_pure_replay_dedup_overlap_gap_and_no_duplicate_terminal() -> None:
    """追赶与实时帧重叠、重复广播、重复终态帧及断层追赶必须零丢帧、零重复终态。"""
    state = ReplayState(parent=ReplaySourceCursor(run_id="r-1", cursor=0))

    # 追赶给出 1..2，实时重叠给出 2 与新帧 3，外加重复广播 3 与断层帧 5(prev=4)
    res1 = advance_run_replay_state(
        state,
        ReplayTransitionInput(
            parent=ReplaySourceSnapshot(
                run_id="r-1",
                is_child=False,
                state=RunState.RUNNING,
                catchup_frames=(
                    {"sequence": 1, "event": _ev_started("r-1")},
                    {"sequence": 2, "event": _ev_text_start("m1")},
                ),
                live_frames=(
                    {"sequence": 2, "prev_seq": 1, "event": _ev_text_start("m1")},
                    {"sequence": 3, "prev_seq": 2, "event": _ev_text_delta("m1", "hi")},
                    {"sequence": 3, "prev_seq": 2, "event": _ev_text_delta("m1", "hi")},
                    {"sequence": 5, "prev_seq": 4, "event": _ev_finished("r-1")},
                ),
                catchup_performed=True,
            ),
        ),
    )
    seqs1 = [d["sequence"] for name, d in res1.outgoing if name == "protocol"]
    assert seqs1 == [1, 2, 3]
    assert res1.next_state.parent.cursor == 3
    assert res1.need_catchup is True
    assert res1.should_close is False

    # PG 追赶补齐 4、5，同时实时广播再次推送终态帧 5 和误重复终态帧 6 -> 仅发射一次终态帧
    res2 = advance_run_replay_state(
        res1.next_state,
        ReplayTransitionInput(
            parent=ReplaySourceSnapshot(
                run_id="r-1",
                is_child=False,
                state=RunState.COMPLETED,
                catchup_frames=(
                    {"sequence": 4, "event": _ev_text_end("m1")},
                    {"sequence": 5, "event": _ev_finished("r-1")},
                    {"sequence": 6, "event": _ev_finished("r-1")},
                ),
                live_frames=(
                    {"sequence": 5, "prev_seq": 4, "event": _ev_finished("r-1")},
                ),
                latest_ag_ui_seq=6,
                latest_resource_seq=0,
                catchup_performed=True,
            ),
        ),
    )
    emitted2 = [(d["sequence"], d["event"]["type"]) for name, d in res2.outgoing if name == "protocol"]
    assert emitted2 == [(4, "TEXT_MESSAGE_END"), (5, "RUN_FINISHED")]
    assert res2.next_state.parent.terminal_frame_emitted is True
    assert res2.next_state.parent.terminal_drained is True
    assert res2.should_close is True
    assert res2.close_reason == "terminal"


def test_pure_replay_independent_parent_child_cursors_and_parent_finishes_first() -> None:
    """父子游标完全独立；父先结束时同步子流继续保持打开直到排空，后台子流立即退订。"""
    state = ReplayState(parent=ReplaySourceCursor(run_id="p-1", cursor=0))

    # 父完成，同步子运行 c-sync 仍在运行，后台子运行 c-bg 仍在运行
    res1 = advance_run_replay_state(
        state,
        ReplayTransitionInput(
            parent=ReplaySourceSnapshot(
                run_id="p-1",
                is_child=False,
                state=RunState.COMPLETED,
                catchup_frames=(
                    {"sequence": 1, "event": _ev_started("p-1")},
                    {"sequence": 2, "event": _ev_finished("p-1")},
                ),
                latest_ag_ui_seq=2,
                latest_resource_seq=0,
                catchup_performed=True,
            ),
            children=(
                ReplaySourceSnapshot(
                    run_id="c-sync",
                    is_child=True,
                    state=RunState.RUNNING,
                    execution_mode=RunExecutionMode.SYNC.value,
                    catchup_frames=({"sequence": 1, "event": _ev_started("c-sync")},),
                    latest_ag_ui_seq=1,
                    catchup_performed=True,
                ),
                ReplaySourceSnapshot(
                    run_id="c-bg",
                    is_child=True,
                    state=RunState.RUNNING,
                    execution_mode=RunExecutionMode.BACKGROUND.value,
                    catchup_frames=({"sequence": 1, "event": _ev_started("c-bg")},),
                    latest_ag_ui_seq=1,
                    catchup_performed=True,
                ),
            ),
            multiplex_children=True,
        ),
    )
    assert res1.next_state.parent.cursor == 2
    assert res1.next_state.parent.terminal_drained is True
    assert "c-bg" in res1.retire_child_ids
    assert "c-bg" in res1.next_state.completed_child_ids
    assert "c-sync" in res1.next_state.children
    assert res1.next_state.children["c-sync"].cursor == 1
    assert res1.should_close is False  # 同步子运行尚未结束

    # 同步子运行追赶终态并排空 -> 关闭
    res2 = advance_run_replay_state(
        res1.next_state,
        ReplayTransitionInput(
            parent=ReplaySourceSnapshot(
                run_id="p-1",
                is_child=False,
                state=RunState.COMPLETED,
                latest_ag_ui_seq=2,
                catchup_performed=True,
            ),
            children=(
                ReplaySourceSnapshot(
                    run_id="c-sync",
                    is_child=True,
                    state=RunState.COMPLETED,
                    execution_mode=RunExecutionMode.SYNC.value,
                    catchup_frames=({"sequence": 2, "event": _ev_finished("c-sync")},),
                    latest_ag_ui_seq=2,
                    catchup_performed=True,
                ),
            ),
            multiplex_children=True,
        ),
    )
    assert "c-sync" in res2.retire_child_ids
    assert not res2.next_state.children
    assert res2.should_close is True
    assert res2.close_reason == "terminal"


def test_pure_replay_slow_consumer_bound_and_stop_at_interrupt_preserves_trailing() -> None:
    """慢消费者超限时保留既有游标安全关闭以允许重连；stop_at_interrupt 不丢弃同批次尾随产物。"""
    state = ReplayState(parent=ReplaySourceCursor(run_id="r-slow", cursor=3))

    # 1. 超过 max_live_buffer=2 -> 以 slow_consumer 关闭且游标停留在安全值 3
    overflow = advance_run_replay_state(
        state,
        ReplayTransitionInput(
            parent=ReplaySourceSnapshot(
                run_id="r-slow",
                is_child=False,
                state=RunState.RUNNING,
                live_frames=(
                    {"sequence": 4, "prev_seq": 3, "event": _ev_text_delta("m1", "a")},
                    {"sequence": 5, "prev_seq": 4, "event": _ev_text_delta("m1", "b")},
                    {"sequence": 6, "prev_seq": 5, "event": _ev_text_delta("m1", "c")},
                ),
            ),
            max_live_buffer=2,
        ),
    )
    assert overflow.should_close is True
    assert overflow.close_reason == "slow_consumer"
    assert overflow.next_state.parent.cursor == 3
    assert overflow.outgoing == ()

    # 2. stop_at_interrupt=True 同批次有 RUN_FINISHED + 尾随 artifact + blackboard -> 全部发射后再关闭
    res_stop = advance_run_replay_state(
        state,
        ReplayTransitionInput(
            parent=ReplaySourceSnapshot(
                run_id="r-slow",
                is_child=False,
                state=RunState.COMPLETED,
                catchup_frames=({"sequence": 4, "event": _ev_finished("r-slow")},),
                published_artifact_ids=("art-99",),
                latest_ag_ui_seq=4,
                catchup_performed=True,
            ),
            blackboard_snapshot={"fingerprint": "fp-final"},
            stop_at_interrupt=True,
        ),
    )
    event_names = [name for name, _ in res_stop.outgoing]
    assert event_names == ["protocol", "y-point.resource", "y-point.blackboard"]
    assert res_stop.should_close is True
    assert res_stop.close_reason == "stop_at_interrupt"

    # 3. multiplex_children=True 时委派中断不提前关闭
    res_deleg = advance_run_replay_state(
        state,
        ReplayTransitionInput(
            parent=ReplaySourceSnapshot(
                run_id="r-slow",
                is_child=False,
                state=RunState.INTERRUPTED,
                catchup_frames=({"sequence": 4, "event": _ev_delegation_interrupt("r-slow")},),
                latest_ag_ui_seq=4,
                catchup_performed=True,
            ),
            stop_at_interrupt=True,
            multiplex_children=True,
        ),
    )
    assert res_deleg.should_close is False


# ---------------------------------------------------------------------------
# 2. 事务提交前回滚 & Savepoint 回滚信号清空验证
# ---------------------------------------------------------------------------


@pytest.mark.anyio
async def test_post_commit_signals_clear_on_rollback_and_savepoint_rollback(tmp_path: Path) -> None:
    """事务回滚必须彻底清空待发通知、唤醒、取消与黑板修订号；Savepoint 回滚仅丢弃内层信号。"""
    async with v2_test_env(tmp_path, db_name="stage5a_rollback.db", seed_default_model=True, seed_default_agent=True) as env:
        scope_sid = "sess-rollback-5a"
        rev_before = await sse_module.get_blackboard_revision(session_id=scope_sid, redis_enabled=False)

        # 1. 根事务回滚：全部信号清零，drain 不推送且黑板修订号不变
        async with env.sessions() as db:
            async with db.begin():
                queue_run_notification(db, "run-ghost", terminal=True)
                queue_worker_wakeup(db, "ghost_wakeup")
                queue_run_cancel_signal(db, "run-ghost")
                queue_blackboard_revision(db, session_id=scope_sid)
                await db.rollback()
            assert not pop_post_commit_signals(db)
            await drain_run_notifications(db, redis_enabled=False)
        assert await sse_module.get_blackboard_revision(session_id=scope_sid, redis_enabled=False) == rev_before
        assert bus_module.run_stream_key("run-ghost") not in bus_module._LOCAL_STREAMS

        # 2. Savepoint 回滚：丢弃内层信号，保留外层已提交信号并在提交后刷出
        async with env.sessions() as db:
            async with db.begin():
                queue_run_notification(db, "run-outer", terminal=False)
                queue_blackboard_revision(db, session_id=scope_sid)
                try:
                    async with db.begin_nested():
                        queue_run_notification(db, "run-inner-aborted", terminal=True)
                        queue_worker_wakeup(db, "inner_aborted")
                        queue_blackboard_revision(db, session_id="sess-inner-aborted")
                        raise RuntimeError("abort savepoint")
                except RuntimeError:
                    pass
            signals = pop_post_commit_signals(db)
            assert list(signals.notifications.keys()) == ["run-outer"]
            assert signals.wakeups == ()
            assert signals.blackboard_scopes == ((scope_sid, None),)

        # 3. 完整提交 + drain_run_notifications：黑板修订号提交后才递增
        async with env.sessions() as db:
            async with db.begin():
                queue_blackboard_revision(db, session_id=scope_sid)
            assert await sse_module.get_blackboard_revision(session_id=scope_sid, redis_enabled=False) == rev_before
            await drain_run_notifications(db, redis_enabled=False)
        assert await sse_module.get_blackboard_revision(session_id=scope_sid, redis_enabled=False) == rev_before + 1


# ---------------------------------------------------------------------------
# 3. 端到端 SSE 故障边界：丢通知追赶、订阅交错、断线重连、父先结束、撤权清理
# ---------------------------------------------------------------------------


@pytest.mark.anyio
async def test_sse_dropped_notification_recovers_from_pg_with_zero_drops(tmp_path: Path) -> None:
    """提交后通知完全丢失时，SSE 通过 PG 追赶完整投递全部帧并正常关闭，无漏帧与重复终态。"""
    async with v2_test_env(tmp_path, db_name="stage5a_dropped_notify.db", seed_default_model=True, seed_default_agent=True) as env:
        admin_session = await env.sessions().__aenter__()
        try:
            auth_sess = await admin_session.scalar(
                update(AuthSession).where(AuthSession.admin_id == 1).values(revoked_at=None).returning(AuthSession)
            )
            if auth_sess is None:
                # 使用登录夹具触发 AuthSession
                await env.client.get("/api/v2/agents", headers=env.auth("admin"))
            await admin_session.commit()
        finally:
            await admin_session.close()

        async with env.sessions() as db:
            sid_row = await db.scalar(
                update(AuthSession).where(AuthSession.admin_id == 1).values(active_tenant_id=1).returning(AuthSession.id)
            )
            await db.commit()
            assert sid_row is not None

        async with env.sessions.begin() as db:
            with tenant_scope(1):
                run = await create_run(
                    db,
                    1,
                    agent_id=1,
                    agent_config_version=1,
                    agent_system_prompt="",
                    agent_temperature=0.3,
                    agent_max_output_tokens=512,
                    model_id=1,
                    input_text="dropped-notify",
                    request_key="stage5a-drop-1",
                )
                claimed = await claim_run(db, run.id)
                run_id = claimed.id
                attempt = attempt_from_run(claimed)
                await append_system_ag_ui_events(db, claimed, [_ev_started(run_id, claimed.thread_id)])

        async def _commit_without_notify() -> None:
            await asyncio.sleep(0.08)
            async with env.sessions.begin() as db:
                with tenant_scope(1):
                    # 故意不调用 notify_run_event / flush_post_commit_signals 模拟通知丢失
                    await complete_run(db, run_id, attempt, final_text="已落库但通知丢失")
                    pop_post_commit_signals(db)

        driver = asyncio.create_task(_commit_without_notify())
        chunks: list[str] = []
        try:
            async with env.sessions() as db:
                actor = await db.get(Admin, 1)
                assert actor is not None
                resp = await sse_module.build_run_stream(
                    run_id,
                    _make_fake_request(sid_row),  # type: ignore[arg-type]
                    actor,
                    db,
                    redis_enabled=False,
                    pg_poll_interval_seconds=0.05,
                )
                async for part in resp.body_iterator:
                    chunks.append(part if isinstance(part, str) else part.decode("utf-8"))
        finally:
            await driver

        proto = _parse_protocol_ids(chunks)
        seqs = [seq for _rid, seq, _t in proto]
        types = [t for _rid, _seq, t in proto]
        assert seqs == list(range(1, len(seqs) + 1))
        assert types[0] == "RUN_STARTED"
        assert types.count("RUN_FINISHED") == 1
        assert types[-1] == "RUN_FINISHED"
        # 确认本地流订阅已清理
        bucket = bus_module._LOCAL_STREAMS.get(bus_module.run_stream_key(run_id))
        assert bucket is None or not bucket.waiters


@pytest.mark.anyio
async def test_sse_interleave_duplicate_broadcast_disconnect_resume_and_bounded_catchup(tmp_path: Path) -> None:
    """覆盖读/订阅交错、重复广播、慢消费者/主动断线后按 Last-Event-ID 续传以及有界追赶批次。"""
    async with v2_test_env(tmp_path, db_name="stage5a_resume.db", seed_default_model=True, seed_default_agent=True) as env:
        await env.client.get("/api/v2/agents", headers=env.auth("admin"))
        async with env.sessions() as db:
            auth_sid = await db.scalar(
                update(AuthSession).where(AuthSession.admin_id == 1).values(active_tenant_id=1).returning(AuthSession.id)
            )
            await db.commit()
            assert auth_sid is not None

        async with env.sessions.begin() as db:
            with tenant_scope(1):
                run = await create_run(
                    db,
                    1,
                    agent_id=1,
                    agent_config_version=1,
                    agent_system_prompt="",
                    agent_temperature=0.3,
                    agent_max_output_tokens=512,
                    model_id=1,
                    input_text="resume-and-dedup",
                    request_key="stage5a-resume-1",
                )
                claimed = await claim_run(db, run.id)
                run_id = claimed.id
                thread_id = claimed.thread_id
                attempt = attempt_from_run(claimed)
                events = [
                    _ev_started(run_id, thread_id),
                    _ev_text_start("m1"),
                    *(_ev_text_delta("m1", f"tok-{i} ") for i in range(1, 9)),
                    _ev_text_end("m1"),
                ]
                await append_system_ag_ui_events(db, claimed, events)

        # 同时向流缓冲重复广播部分帧，制造 PG 与实时缓冲重叠 + 重复广播
        await bus_module.publish_ag_ui_frame(run_id, 1, 0, _ev_started(run_id, thread_id), redis_enabled=False)
        await bus_module.publish_ag_ui_frame(run_id, 2, 1, _ev_text_start("m1"), redis_enabled=False)
        await bus_module.publish_ag_ui_frame(run_id, 2, 1, _ev_text_start("m1"), redis_enabled=False)

        # 第一段连接：有界批次 max_catchup_batch=3，收到前 4 帧后客户端主动断开
        disconnected = {"disconnected": False}
        part1_chunks: list[str] = []
        async with env.sessions() as db:
            actor = await db.get(Admin, 1)
            assert actor is not None
            resp1 = await sse_module.build_run_stream(
                run_id,
                _make_fake_request(auth_sid, disconnected_flag=disconnected),  # type: ignore[arg-type]
                actor,
                db,
                redis_enabled=False,
                max_catchup_batch=3,
            )
            async for chunk in resp1.body_iterator:
                text = chunk if isinstance(chunk, str) else chunk.decode("utf-8")
                part1_chunks.append(text)
                if len(_parse_protocol_ids(part1_chunks)) >= 4:
                    disconnected["disconnected"] = True

        part1_proto = _parse_protocol_ids(part1_chunks)
        assert [seq for _, seq, _ in part1_proto] == [1, 2, 3, 4]
        last_event_id = f"{run_id}:{part1_proto[-1][1]}"
        # 断开后必须清理 waiter
        bucket = bus_module._LOCAL_STREAMS.get(bus_module.run_stream_key(run_id))
        assert bucket is None or not bucket.waiters

        # 完成运行并再写一条重复广播
        async with env.sessions.begin() as db:
            with tenant_scope(1):
                await complete_run(db, run_id, attempt, final_text="".join(f"tok-{i} " for i in range(1, 9)))

        # 第二段连接：携带 Last-Event-ID 续传，有界批次 max_catchup_batch=3
        part2_chunks: list[str] = []
        async with env.sessions() as db:
            actor = await db.get(Admin, 1)
            assert actor is not None
            resp2 = await sse_module.build_run_stream(
                run_id,
                _make_fake_request(auth_sid),  # type: ignore[arg-type]
                actor,
                db,
                last_event_id=last_event_id,
                redis_enabled=False,
                max_catchup_batch=3,
            )
            async for chunk in resp2.body_iterator:
                part2_chunks.append(chunk if isinstance(chunk, str) else chunk.decode("utf-8"))

        part2_proto = _parse_protocol_ids(part2_chunks)
        combined = part1_proto + part2_proto
        combined_seqs = [seq for _, seq, _ in combined]
        combined_types = [t for _, _, t in combined]
        assert combined_seqs == list(range(1, len(combined_seqs) + 1))
        assert combined_types.count("RUN_FINISHED") == 1
        assert combined_types[-1] == "RUN_FINISHED"


@pytest.mark.anyio
async def test_sse_parent_finishes_first_and_auth_revocation_cleans_subscriptions(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """父先结束时同步子流继续投递直至完结；租户/会话撤权立即中止流并清理所有订阅 waiter。"""
    async with v2_test_env(tmp_path, db_name="stage5a_parent_auth.db", seed_default_model=True, seed_default_agent=True) as env:
        await env.client.get("/api/v2/agents", headers=env.auth("admin"))
        async with env.sessions() as db:
            auth_sid = await db.scalar(
                update(AuthSession).where(AuthSession.admin_id == 1).values(active_tenant_id=1).returning(AuthSession.id)
            )
            await db.commit()
            assert auth_sid is not None

        # A. 父先结束，同步子运行稍后结束 -> 父子帧完整送达且零残留订阅
        async with env.sessions.begin() as db:
            with tenant_scope(1):
                parent = await create_run(
                    db,
                    1,
                    agent_id=1,
                    agent_config_version=1,
                    agent_system_prompt="",
                    agent_temperature=0.3,
                    agent_max_output_tokens=512,
                    model_id=1,
                    input_text="parent-first",
                    request_key="stage5a-pf-parent",
                )
                parent_claimed = await claim_run(db, parent.id)
                parent_id = parent_claimed.id
                parent_attempt = attempt_from_run(parent_claimed)

                child = await create_run(
                    db,
                    1,
                    agent_id=1,
                    agent_config_version=1,
                    agent_system_prompt="",
                    agent_temperature=0.3,
                    agent_max_output_tokens=512,
                    model_id=1,
                    input_text="sync-child",
                    request_key="stage5a-pf-child",
                    parent_run_id=parent_id,
                    execution_mode=RunExecutionMode.SYNC.value,
                )
                child_claimed = await claim_run(db, child.id)
                child_id = child_claimed.id
                child_attempt = attempt_from_run(child_claimed)
                await append_system_ag_ui_events(db, child_claimed, [_ev_started(child_id, child_claimed.thread_id)])
                # 父先完成
                await complete_run(db, parent_id, parent_attempt, final_text="parent-done")

        async def _finish_child_later() -> None:
            await asyncio.sleep(0.12)
            async with env.sessions.begin() as db:
                with tenant_scope(1):
                    await complete_run(db, child_id, child_attempt, final_text="child-done")
            await bus_module.notify_run_event(child_id, 2, terminal=True, redis_enabled=False)

        driver = asyncio.create_task(_finish_child_later())
        chunks: list[str] = []
        try:
            async with env.sessions() as db:
                actor = await db.get(Admin, 1)
                assert actor is not None
                resp = await sse_module.build_run_stream(
                    parent_id,
                    _make_fake_request(auth_sid),  # type: ignore[arg-type]
                    actor,
                    db,
                    include_children=True,
                    redis_enabled=False,
                    pg_poll_interval_seconds=0.05,
                )
                async for part in resp.body_iterator:
                    chunks.append(part if isinstance(part, str) else part.decode("utf-8"))
        finally:
            await driver

        sub_frames = [
            json.loads(c.split("data: ", 1)[1].strip())
            for c in chunks
            if c.startswith("event: y-point.subagent-frame\n")
        ]
        sub_types = [f["event"]["type"] for f in sub_frames if f["runId"] == child_id]
        assert "RUN_STARTED" in sub_types
        assert sub_types.count("RUN_FINISHED") == 1
        for key in (bus_module.run_stream_key(parent_id), bus_module.run_stream_key(child_id)):
            bucket = bus_module._LOCAL_STREAMS.get(key)
            assert bucket is None or not bucket.waiters

        # B. 租户/会话撤权 -> 立即断流并清理订阅
        monkeypatch.setattr(sse_module, "SSE_AUTH_RECHECK_SECONDS", 0.05)
        async with env.sessions.begin() as db:
            with tenant_scope(1):
                run2 = await create_run(
                    db,
                    1,
                    agent_id=1,
                    agent_config_version=1,
                    agent_system_prompt="",
                    agent_temperature=0.3,
                    agent_max_output_tokens=512,
                    model_id=1,
                    input_text="auth-revoke",
                    request_key="stage5a-revoke-1",
                )
                claimed2 = await claim_run(db, run2.id)
                run2_id = claimed2.id

        async def _revoke_session() -> None:
            await asyncio.sleep(0.08)
            async with env.sessions.begin() as db:
                await db.execute(
                    update(AuthSession).where(AuthSession.id == auth_sid).values(revoked_at=utc_now())
                )
            await bus_module.notify_run_event(run2_id, 0, redis_enabled=False)

        revoker = asyncio.create_task(_revoke_session())
        revoked_chunks: list[str] = []
        try:
            async with env.sessions() as db:
                actor = await db.get(Admin, 1)
                assert actor is not None
                resp_rev = await sse_module.build_run_stream(
                    run2_id,
                    _make_fake_request(auth_sid),  # type: ignore[arg-type]
                    actor,
                    db,
                    redis_enabled=False,
                    pg_poll_interval_seconds=0.05,
                )
                async for part in resp_rev.body_iterator:
                    revoked_chunks.append(part if isinstance(part, str) else part.decode("utf-8"))
        finally:
            await revoker

        assert any("event: y-point.run-state" in c for c in revoked_chunks)
        bucket2 = bus_module._LOCAL_STREAMS.get(bus_module.run_stream_key(run2_id))
        assert bucket2 is None or not bucket2.waiters
