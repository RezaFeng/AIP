# -*- coding: utf-8 -*-
"""支柱四与隐形拼图 D 验证：会话级监督树取消墓碑、收件箱 Barrier Drain、tenant_scope 信号刷新与 SSE 终态收口。"""

from __future__ import annotations

import asyncio
from datetime import timedelta
import json
from pathlib import Path
from uuid import uuid4

import pytest
from sqlalchemy import update

from app.core.custom_exception import CustomException
from app.core.enums.common import UserRole
from app.core.enums.run import (
    InterruptKind,
    InterruptState,
    RunExecutionMode,
    RunState,
    RunTriggerSource,
)
from app.core.enums.space import SpaceMemberRole, SpaceSenderType
from app.core.tenant import TenantScopeMode, get_tenant_scope, tenant_scope, unset_tenant_scope
from app.models.base import shanghai_now
from app.models.run import AgentRun, RunInterrupt
from app.models.session import AgentSession, SessionInboxEvent
from app.models.space import CollabMessage, CollabSpace, CollabSpaceMember
from app.services.runtime.attempts import append_ag_ui_events
from app.services.runtime.attempts import claim_run
from app.services.runtime.finalization import complete_run
from app.services.runtime.lifecycle import (
    attempt_from_run,
    create_run,
    pop_post_commit_signals,
    transition_run_state,
)
from app.services.sessions.inbox import (
    INBOX_CLAIM_LEASE_SECONDS,
    INBOX_SOURCE_EXTERNAL_SIGNAL,
    INBOX_SOURCE_SUBAGENT_BLOCKED,
    INBOX_SOURCE_SUBAGENT_TERMINAL,
    INBOX_STATE_CLAIMED,
    INBOX_STATE_CONSUMED,
    INBOX_STATE_EXPIRED,
    INBOX_STATE_PENDING,
    claim_due_session_inbox_batch,
    ack_running_inbox_events,
    peek_running_inbox_events,
    enqueue_session_inbox_event,
    execute_session_inbox_wakeup,
)
from app.services.sessions.service import (
    cancel_agent_session_runs,
    cancel_session_supervision_tree_by_id,
    create_space_topic_session,
)
from app.services.spaces.router import (
    SPACE_ROUTING_LEASE_SECONDS,
    SPACE_ROUTING_MODE_EXPLICIT,
    SPACE_ROUTING_STATE_PENDING,
    claim_due_space_routing_job,
)
from tests.sessions._helpers import session_test_env
from tests.support.v2 import TestUserSpec

_USERS = (
    TestUserSpec(id=1, username="sup-admin", role=UserRole.ADMIN),
    TestUserSpec(id=2, username="sup-owner", role=UserRole.USER),
    TestUserSpec(id=3, username="sup-other", role=UserRole.USER),
)


def _parse_sse_blocks(raw_text: str) -> list[dict[str, object]]:
    events: list[dict[str, object]] = []
    for block in raw_text.split("\n\n"):
        lines = [line for line in block.splitlines() if line and not line.startswith(":")]
        if not lines:
            continue
        event_name = "message"
        data_lines: list[str] = []
        for line in lines:
            if line.startswith("event:"):
                event_name = line[6:].strip()
            elif line.startswith("data:"):
                data_lines.append(line[5:].strip())
        if not data_lines:
            continue
        events.append({"event": event_name, "data": json.loads("\n".join(data_lines))})
    return events


async def _create_main_run(
    db,
    *,
    owner_id: int = 2,
    session_id: str,
    thread_id: str,
    input_text: str,
    request_key: str,
    allow_thread_queue: bool = False,
) -> AgentRun:
    return await create_run(
        db,
        owner_id,
        session_id=session_id,
        thread_id=thread_id,
        model_id=1,
        input_text=input_text,
        request_key=request_key,
        agent_system_prompt="",
        agent_max_output_tokens=None,
        allow_thread_queue=allow_thread_queue,
    )


@pytest.mark.anyio
async def test_session_cancel_endpoint_cancels_full_supervision_tree_and_expires_inbox(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """验证 POST /api/v2/sessions/{id}/cancel 免 If-Match 单事务取消主运行+全部子代理+中断+收件箱，且可幂等重按。"""
    cancel_signals: list[str] = []

    async def _capture_cancel(run_id: str) -> None:
        cancel_signals.append(run_id)

    monkeypatch.setattr("app.services.runtime.attempts.notify_run_cancel", _capture_cancel)

    async with session_test_env(tmp_path, _USERS) as env:
        owner_headers = env.auth("sup-owner")
        other_headers = env.auth("sup-other")

        created = await env.client.post("/api/v2/sessions", headers=owner_headers, json={"title": "监督树总停止测试"})
        assert created.status_code == 201
        session_id = created.json()["id"]
        thread_id = created.json()["thread_id"]

        now = shanghai_now(naive=True)
        async with env.sessions.begin() as db:
            with tenant_scope(1):
                # 1. 已完成的旧主运行（不应被重复计入取消列表）
                done_main = await _create_main_run(
                    db,
                    session_id=session_id,
                    thread_id=thread_id,
                    input_text="历史已完成轮次",
                    request_key=f"done-main-{uuid4().hex}",
                )
                done_main = await claim_run(db, done_main.id)
                assert done_main.lease_token is not None
                await complete_run(db, done_main.id, attempt_from_run(done_main), final_text="已完成")

                # 2. 运行中的主运行 + 一个排队中的后续主运行
                running_main = await _create_main_run(
                    db,
                    session_id=session_id,
                    thread_id=thread_id,
                    input_text="正在执行的主轮次",
                    request_key=f"running-main-{uuid4().hex}",
                )
                running_main = await claim_run(db, running_main.id)

                queued_main = await _create_main_run(
                    db,
                    session_id=session_id,
                    thread_id=thread_id,
                    input_text="排队的追问",
                    request_key=f"queued-main-{uuid4().hex}",
                    allow_thread_queue=True,
                )

                # 3. 覆盖全状态与全编排模式的子代理
                sync_queued = await create_run(
                    db,
                    2,
                    session_id=session_id,
                    parent_run_id=running_main.id,
                    model_id=1,
                    input_text="同步排队子代理",
                    request_key=f"sub-sync-q-{uuid4().hex}",
                    trigger_source=RunTriggerSource.DELEGATION.value,
                    execution_mode=RunExecutionMode.SYNC.value,
                )
                bg_running = await create_run(
                    db,
                    2,
                    session_id=session_id,
                    parent_run_id=done_main.id,
                    model_id=1,
                    input_text="历史轮次残留后台运行中子代理",
                    request_key=f"sub-bg-r-{uuid4().hex}",
                    trigger_source=RunTriggerSource.DELEGATION.value,
                    execution_mode=RunExecutionMode.BACKGROUND.value,
                )
                bg_running = await claim_run(db, bg_running.id)

                bg_queued = await create_run(
                    db,
                    2,
                    session_id=session_id,
                    parent_run_id=done_main.id,
                    model_id=1,
                    input_text="历史轮次残留后台排队子代理",
                    request_key=f"sub-bg-q-{uuid4().hex}",
                    trigger_source=RunTriggerSource.DELEGATION.value,
                    execution_mode=RunExecutionMode.BACKGROUND.value,
                )

                direct_interrupted = await create_run(
                    db,
                    2,
                    session_id=session_id,
                    parent_run_id=running_main.id,
                    model_id=1,
                    input_text="等待人工审批的子代理",
                    request_key=f"sub-direct-i-{uuid4().hex}",
                    trigger_source=RunTriggerSource.USER_DIRECT.value,
                    execution_mode=RunExecutionMode.SYNC.value,
                )
                direct_interrupted = await claim_run(db, direct_interrupted.id)
                direct_interrupted = await transition_run_state(
                    db,
                    direct_interrupted,
                    RunState.INTERRUPTED,
                    now=now,
                    active_interrupt_kind=InterruptKind.TOOL_APPROVAL,
                )
                pending_intr = RunInterrupt(
                    id=str(uuid4()),
                    run_id=direct_interrupted.id,
                    owner_id=2,
                    checkpoint_id=f"ckpt-{uuid4().hex[:8]}",
                    kind=InterruptKind.TOOL_APPROVAL,
                    payload={"tool": "demo"},
                    state=InterruptState.PENDING,
                )
                db.add(pending_intr)

                already_cancelling = await create_run(
                    db,
                    2,
                    session_id=session_id,
                    parent_run_id=done_main.id,
                    model_id=1,
                    input_text="已在 cancel_requested 的子代理",
                    request_key=f"sub-cr-{uuid4().hex}",
                    trigger_source=RunTriggerSource.DELEGATION.value,
                    execution_mode=RunExecutionMode.BACKGROUND.value,
                )
                already_cancelling = await claim_run(db, already_cancelling.id)
                already_cancelling = await transition_run_state(db, already_cancelling, RunState.CANCEL_REQUESTED, now=now)

                # 4. 收件箱事件：pending + claimed 应被批量作废，consumed 保持不变
                ev_pending = SessionInboxEvent(
                    id=str(uuid4()),
                    session_id=session_id,
                    thread_id=thread_id,
                    owner_id=2,
                    source_kind=INBOX_SOURCE_SUBAGENT_TERMINAL,
                    source_run_id="src-p",
                    payload={"state": "completed"},
                    state=INBOX_STATE_PENDING,
                    due_at=now,
                )
                ev_claimed = SessionInboxEvent(
                    id=str(uuid4()),
                    session_id=session_id,
                    thread_id=thread_id,
                    owner_id=2,
                    source_kind=INBOX_SOURCE_SUBAGENT_TERMINAL,
                    source_run_id="src-c",
                    payload={"state": "completed"},
                    state=INBOX_STATE_CLAIMED,
                    due_at=now,
                    lease_token="worker-x:1234567890abcdef",
                    lease_expires_at=now + timedelta(seconds=60),
                )
                ev_consumed = SessionInboxEvent(
                    id=str(uuid4()),
                    session_id=session_id,
                    thread_id=thread_id,
                    owner_id=2,
                    source_kind=INBOX_SOURCE_SUBAGENT_TERMINAL,
                    source_run_id="src-done",
                    payload={"state": "completed"},
                    state=INBOX_STATE_CONSUMED,
                    due_at=now,
                    consumed_by_run_id=done_main.id,
                )
                db.add_all([ev_pending, ev_claimed, ev_consumed])

        # 非所有者调用返回 404
        denied = await env.client.post(f"/api/v2/sessions/{session_id}/cancel", headers=other_headers)
        assert denied.status_code == 404

        # 所有者调用（不带 If-Match 头）
        resp = await env.client.post(f"/api/v2/sessions/{session_id}/cancel", headers=owner_headers)
        assert resp.status_code == 200
        body = resp.json()
        assert body["session_id"] == session_id
        assert body["cancel_epoch"] == 1
        assert body["cancelled_at"].endswith("Z")
        assert body["cancelled_main_run_ids"] == [running_main.id, queued_main.id]
        assert set(body["cancelled_subagent_run_ids"]) == {
            sync_queued.id,
            bg_running.id,
            bg_queued.id,
            direct_interrupted.id,
            already_cancelling.id,
        }
        assert body["expired_inbox_count"] == 2
        assert body["active_cancelling_count"] == 3  # running_main + bg_running + already_cancelling
        assert set(cancel_signals) == {running_main.id, bg_running.id, already_cancelling.id}

        async with env.sessions() as db:
            with tenant_scope(1):
                sess = await db.get(AgentSession, session_id)
                assert sess is not None
                assert sess.cancel_epoch == 1
                assert sess.cancelled_at is not None

                for immediate_id in (queued_main.id, sync_queued.id, bg_queued.id, direct_interrupted.id):
                    row = await db.get(AgentRun, immediate_id)
                    assert row is not None
                    assert row.state == RunState.CANCELLED
                    assert row.failure_code == "user_cancelled"

                for graceful_id in (running_main.id, bg_running.id, already_cancelling.id):
                    row = await db.get(AgentRun, graceful_id)
                    assert row is not None
                    assert row.state == RunState.CANCEL_REQUESTED

                intr_after = await db.get(RunInterrupt, pending_intr.id)
                assert intr_after is not None
                assert intr_after.state == InterruptState.CANCELLED

                p_after = await db.get(SessionInboxEvent, ev_pending.id)
                c_after = await db.get(SessionInboxEvent, ev_claimed.id)
                d_after = await db.get(SessionInboxEvent, ev_consumed.id)
                assert p_after is not None and p_after.state == INBOX_STATE_EXPIRED
                assert c_after is not None and c_after.state == INBOX_STATE_EXPIRED and c_after.lease_token is None
                assert d_after is not None and d_after.state == INBOX_STATE_CONSUMED

        # 二次重按停止：幂等推进 cancel_epoch，并对仍处于 CANCEL_REQUESTED 的运行重发取消信号
        cancel_signals.clear()
        resp2 = await env.client.post(f"/api/v2/sessions/{session_id}/cancel", headers=owner_headers)
        assert resp2.status_code == 200
        body2 = resp2.json()
        assert body2["cancel_epoch"] == 2
        assert body2["expired_inbox_count"] == 0
        assert body2["active_cancelling_count"] == 3
        assert set(cancel_signals) == {running_main.id, bg_running.id, already_cancelling.id}


@pytest.mark.anyio
async def test_cancel_session_supervision_tree_by_id_and_space_topic_permissions(tmp_path: Path) -> None:
    """验证 cancel_session_supervision_tree_by_id 即使主 Run 已终态仍清理孤儿后台子代理，并验证真实空间话题权限策略。"""
    async with session_test_env(tmp_path, _USERS) as env:
        owner_headers = env.auth("sup-owner")
        created = await env.client.post("/api/v2/sessions", headers=owner_headers, json={"title": "终态主运行级联止血"})
        session_id = created.json()["id"]
        thread_id = created.json()["thread_id"]

        now = shanghai_now(naive=True)
        async with env.sessions.begin() as db:
            with tenant_scope(1):
                failed_main = await _create_main_run(
                    db,
                    session_id=session_id,
                    thread_id=thread_id,
                    input_text="已失败的旧主运行",
                    request_key=f"failed-main-{uuid4().hex}",
                )
                failed_main = await claim_run(db, failed_main.id)
                failed_main = await transition_run_state(db, failed_main, RunState.FAILED, now=now, failure_code="lease_expired")

                orphan_bg = await create_run(
                    db,
                    2,
                    session_id=session_id,
                    parent_run_id=failed_main.id,
                    model_id=1,
                    input_text="孤儿后台子代理",
                    request_key=f"orphan-bg-{uuid4().hex}",
                    trigger_source=RunTriggerSource.DELEGATION.value,
                    execution_mode=RunExecutionMode.BACKGROUND.value,
                )

                # 模拟 Stage 2 request_cancel 对已终态主 Run 回调 cancel_session_supervision_tree_by_id
                await cancel_session_supervision_tree_by_id(
                    db,
                    session_id,
                    actor_id=2,
                    trigger_run_id=failed_main.id,
                )
                queued_signals = pop_post_commit_signals(db)
                assert orphan_bg.id in queued_signals.notifications

        async with env.sessions() as db:
            with tenant_scope(1):
                sess = await db.get(AgentSession, session_id)
                child = await db.get(AgentRun, orphan_bg.id)
                assert sess is not None and sess.cancel_epoch == 1 and sess.cancelled_at is not None
                assert child is not None and child.state == RunState.CANCELLED and child.failure_code == "user_cancelled"

        # 协作空间话题会话取消权限校验（走真实注册的 _space_run_access_policy）：
        # user 1 = 群主/任务发起人(可取消), user 2 = 普通成员(可读但不可取消 -> 403), user 3 = 非成员(不可读 -> 404)
        space_id = str(uuid4())
        async with env.sessions.begin() as db:
            with tenant_scope(1):
                db.add(
                    CollabSpace(
                        id=space_id,
                        owner_id=1,
                        title="监督树权限测试空间",
                        context_prompt="测试空间",
                    )
                )
                db.add_all(
                    [
                        CollabSpaceMember(space_id=space_id, user_id=1, role=SpaceMemberRole.OWNER.value),
                        CollabSpaceMember(space_id=space_id, user_id=2, role=SpaceMemberRole.MEMBER.value),
                    ]
                )
                topic_summary = await create_space_topic_session(
                    db,
                    space_id=space_id,
                    creator_id=1,
                    agent_id=None,
                    model_id=1,
                    title="协作空间话题",
                )
                topic_sid = topic_summary.id

        async with env.sessions() as db:
            with tenant_scope(1):
                with pytest.raises(CustomException) as exc_404:
                    await cancel_agent_session_runs(db, topic_sid, actor_id=3)
                assert exc_404.value.status_code == 404

                with pytest.raises(CustomException) as exc_403:
                    await cancel_agent_session_runs(db, topic_sid, actor_id=2)
                assert exc_403.value.status_code == 403

                ok = await cancel_agent_session_runs(db, topic_sid, actor_id=1)
                assert ok.session_id == topic_sid
                assert ok.cancel_epoch == 1


@pytest.mark.anyio
async def test_inbox_execute_wakeup_within_tenant_scope_and_120s_worker_lease(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """验证 inbox.py 在 tenant_scope 内调用 flush_post_commit_signals 零 TenantScopeRequiredError，且租约 120s 并含 worker_id。"""
    assert INBOX_CLAIM_LEASE_SECONDS == 120
    observed_scopes: list[tuple[TenantScopeMode, int | None]] = []

    async def _spy_notify_run_event(run_id: str, seq: int, *, terminal: bool = False) -> None:
        del run_id, seq, terminal
        scope = get_tenant_scope()
        observed_scopes.append((scope.mode, scope.tenant_id))

    monkeypatch.setattr("app.services.runtime.attempts.notify_run_event", _spy_notify_run_event)

    async with session_test_env(tmp_path, _USERS) as env:
        owner_headers = env.auth("sup-owner")
        created = await env.client.post("/api/v2/sessions", headers=owner_headers, json={"title": "收件箱租户上下文测试"})
        session_id = created.json()["id"]
        thread_id = created.json()["thread_id"]

        now = shanghai_now(naive=True)
        async with env.sessions.begin() as db:
            with tenant_scope(1):
                ev = await enqueue_session_inbox_event(
                    db,
                    session_id=session_id,
                    thread_id=thread_id,
                    owner_id=2,
                    source_kind=INBOX_SOURCE_EXTERNAL_SIGNAL,
                    source_run_id="ext-signal-1",
                    payload={"name": "外部信号", "summary": "行情到达"},
                    coalesce_seconds=0.0,
                    now=now - timedelta(seconds=1),
                )
                assert ev is not None

        with unset_tenant_scope():
            assert get_tenant_scope().mode == TenantScopeMode.UNSET
            worker_name = "worker-alpha-1234567890-long"
            batch = await claim_due_session_inbox_batch(worker_name, sessions=env.sessions, now=now)
            assert batch is not None
            assert batch.lease_token.startswith(f"{worker_name[:18]}:")
            assert len(batch.lease_token) <= 36

            async with env.sessions() as db:
                with tenant_scope(1):
                    claimed_row = await db.get(SessionInboxEvent, batch.event_ids[0])
                    assert claimed_row is not None
                    assert claimed_row.lease_expires_at == now + timedelta(seconds=120)

            # 在 UNSET 租户上下文下调用 execute_session_inbox_wakeup：flush_post_commit_signals 位于 tenant_scope(1) 内部，绝不抛错
            wakeup_run = await execute_session_inbox_wakeup(batch, worker_name, sessions=env.sessions)
            assert wakeup_run is not None
            assert wakeup_run.trigger_source == RunTriggerSource.REACTIVE_WAKEUP.value
            assert observed_scopes == [(TenantScopeMode.TENANT, 1)]


@pytest.mark.anyio
async def test_inbox_barrier_drain_holds_until_all_background_subagents_finish_or_block(tmp_path: Path) -> None:
    """验证 Barrier Drain：在途后台子代理未全量排空前不碎片化唤醒，遇人工阻塞立即旁路唤醒，全量排空后仅合并唤醒 1 次。"""
    async with session_test_env(tmp_path, _USERS) as env:
        owner_headers = env.auth("sup-owner")
        created = await env.client.post("/api/v2/sessions", headers=owner_headers, json={"title": "Barrier Drain 测试"})
        session_id = created.json()["id"]
        thread_id = created.json()["thread_id"]

        now = shanghai_now(naive=True)
        async with env.sessions.begin() as db:
            with tenant_scope(1):
                main_run = await _create_main_run(
                    db,
                    session_id=session_id,
                    thread_id=thread_id,
                    input_text="写书任务",
                    request_key=f"bd-main-{uuid4().hex}",
                )
                main_run = await claim_run(db, main_run.id)
                assert main_run.lease_token is not None
                await complete_run(db, main_run.id, attempt_from_run(main_run), final_text="已派发后台章节任务")

                bg1 = await create_run(
                    db,
                    2,
                    session_id=session_id,
                    parent_run_id=main_run.id,
                    model_id=1,
                    input_text="写第 1 章",
                    request_key=f"bd-bg1-{uuid4().hex}",
                    trigger_source=RunTriggerSource.DELEGATION.value,
                    execution_mode=RunExecutionMode.BACKGROUND.value,
                )
                bg2 = await create_run(
                    db,
                    2,
                    session_id=session_id,
                    parent_run_id=main_run.id,
                    model_id=1,
                    input_text="写第 2 章",
                    request_key=f"bd-bg2-{uuid4().hex}",
                    trigger_source=RunTriggerSource.DELEGATION.value,
                    execution_mode=RunExecutionMode.BACKGROUND.value,
                )
                bg3 = await create_run(
                    db,
                    2,
                    session_id=session_id,
                    parent_run_id=main_run.id,
                    model_id=1,
                    input_text="写第 3 章",
                    request_key=f"bd-bg3-{uuid4().hex}",
                    trigger_source=RunTriggerSource.DELEGATION.value,
                    execution_mode=RunExecutionMode.BACKGROUND.value,
                )

                # bg1 完成并写入收件箱，但 bg2(RUNNING) 与 bg3(QUEUED) 仍在途
                bg1 = await claim_run(db, bg1.id)
                assert bg1.lease_token is not None
                await complete_run(db, bg1.id, attempt_from_run(bg1), final_text="第 1 章完成")
                bg2 = await claim_run(db, bg2.id)
                await enqueue_session_inbox_event(
                    db,
                    session_id=session_id,
                    thread_id=thread_id,
                    owner_id=2,
                    source_kind=INBOX_SOURCE_SUBAGENT_TERMINAL,
                    source_run_id=bg1.id,
                    payload={"name": "第1章", "state": "completed", "answer_preview": "第 1 章完成"},
                    coalesce_seconds=0.0,
                    now=now,
                )

        # 超过防抖窗 10 秒仍不认领（因 bg2/bg3 仍在途）
        assert await claim_due_session_inbox_batch("worker-bd", sessions=env.sessions, now=now + timedelta(seconds=10)) is None

        # bg2 完成写入第 2 条终态事件，但 bg3 仍在 QUEUED -> 依旧静默汇聚
        async with env.sessions.begin() as db:
            with tenant_scope(1):
                assert bg2.lease_token is not None
                await complete_run(db, bg2.id, attempt_from_run(bg2), final_text="第 2 章完成")
                await enqueue_session_inbox_event(
                    db,
                    session_id=session_id,
                    thread_id=thread_id,
                    owner_id=2,
                    source_kind=INBOX_SOURCE_SUBAGENT_TERMINAL,
                    source_run_id=bg2.id,
                    payload={"name": "第2章", "state": "completed", "answer_preview": "第 2 章完成"},
                    coalesce_seconds=0.0,
                    now=now + timedelta(seconds=15),
                )
        assert await claim_due_session_inbox_batch("worker-bd", sessions=env.sessions, now=now + timedelta(seconds=30)) is None

        # bg3 最终完成写入第 3 条终态事件 -> 全部后台子代理排空，一次合并认领 3 条事件
        async with env.sessions.begin() as db:
            with tenant_scope(1):
                bg3 = await claim_run(db, bg3.id)
                assert bg3.lease_token is not None
                await complete_run(db, bg3.id, attempt_from_run(bg3), final_text="第 3 章完成")
                await enqueue_session_inbox_event(
                    db,
                    session_id=session_id,
                    thread_id=thread_id,
                    owner_id=2,
                    source_kind=INBOX_SOURCE_SUBAGENT_TERMINAL,
                    source_run_id=bg3.id,
                    payload={"name": "第3章", "state": "completed", "answer_preview": "第 3 章完成"},
                    coalesce_seconds=0.0,
                    now=now + timedelta(seconds=35),
                )

        merged_batch = await claim_due_session_inbox_batch("worker-bd", sessions=env.sessions, now=now + timedelta(seconds=40))
        assert merged_batch is not None
        assert len(merged_batch.event_ids) == 3

        wakeup = await execute_session_inbox_wakeup(merged_batch, "worker-bd", sessions=env.sessions)
        assert wakeup is not None

        # 旁路场景：即使有在途后台子代理，一旦出现 subagent_blocked 需人工介入，立即突破 Barrier Drain 唤醒
        async with env.sessions.begin() as db:
            with tenant_scope(1):
                wakeup_claimed = await claim_run(db, wakeup.id)
                assert wakeup_claimed.lease_token is not None
                await complete_run(db, wakeup_claimed.id, attempt_from_run(wakeup_claimed), final_text="第一轮汇报完成")

                bg_still_queued = await create_run(
                    db,
                    2,
                    session_id=session_id,
                    parent_run_id=wakeup.id,
                    model_id=1,
                    input_text="仍在排队的后台任务",
                    request_key=f"bd-bg4-{uuid4().hex}",
                    trigger_source=RunTriggerSource.DELEGATION.value,
                    execution_mode=RunExecutionMode.BACKGROUND.value,
                )
                assert bg_still_queued.state == RunState.QUEUED

                await enqueue_session_inbox_event(
                    db,
                    session_id=session_id,
                    thread_id=thread_id,
                    owner_id=2,
                    source_kind=INBOX_SOURCE_SUBAGENT_BLOCKED,
                    source_run_id="blocked-sub-1",
                    payload={"name": "审批任务", "interrupt_kind": "tool_approval", "interrupt_id": "intr-1"},
                    coalesce_seconds=0.0,
                    now=now + timedelta(seconds=50),
                )

        urgent_batch = await claim_due_session_inbox_batch("worker-bd", sessions=env.sessions, now=now + timedelta(seconds=55))
        assert urgent_batch is not None
        assert len(urgent_batch.event_ids) == 1


@pytest.mark.anyio
async def test_cancelled_subagent_and_tombstone_silenced_and_new_user_turn_clears_stale_inbox(tmp_path: Path) -> None:
    """验证 CANCELLED 子代理禁入收件箱、墓碑前残余事件在唤醒与运行态直投均被静默作废、用户新轮次安全清理墓碑前事件。"""
    async with session_test_env(tmp_path, _USERS) as env:
        owner_headers = env.auth("sup-owner")
        created = await env.client.post("/api/v2/sessions", headers=owner_headers, json={"title": "墓碑静默一致性测试"})
        session_id = created.json()["id"]
        thread_id = created.json()["thread_id"]

        t0 = shanghai_now(naive=True) - timedelta(seconds=30)
        t_cancel = t0 + timedelta(seconds=10)
        t_after = t0 + timedelta(seconds=20)

        # 1. CANCELLED 终态子代理禁止写入收件箱
        async with env.sessions.begin() as db:
            with tenant_scope(1):
                dropped = await enqueue_session_inbox_event(
                    db,
                    session_id=session_id,
                    thread_id=thread_id,
                    owner_id=2,
                    source_kind=INBOX_SOURCE_SUBAGENT_TERMINAL,
                    source_run_id="cancelled-sub-1",
                    payload={"name": "被取消子代理", "state": RunState.CANCELLED.value},
                    coalesce_seconds=0.0,
                    now=t0,
                )
                assert dropped is None

                # 设置会话取消墓碑 cancelled_at = t_cancel，并插入一条早于墓碑的残余事件
                await db.execute(
                    update(AgentSession)
                    .where(AgentSession.id == session_id)
                    .values(cancel_epoch=1, cancelled_at=t_cancel)
                )
                stale_ev = SessionInboxEvent(
                    id=str(uuid4()),
                    session_id=session_id,
                    thread_id=thread_id,
                    owner_id=2,
                    source_kind=INBOX_SOURCE_EXTERNAL_SIGNAL,
                    source_run_id="stale-pre-cancel",
                    payload={"summary": "墓碑前旧信号"},
                    state=INBOX_STATE_PENDING,
                    due_at=t0,
                    create_time=t0,
                )
                db.add(stale_ev)

        # 2. execute_session_inbox_wakeup 过滤墓碑前残余事件 -> 标为 expired 且不派生 reactive_wakeup
        batch = await claim_due_session_inbox_batch("worker-tomb", sessions=env.sessions, now=t_after)
        assert batch is not None
        wakeup = await execute_session_inbox_wakeup(batch, "worker-tomb", sessions=env.sessions)
        assert wakeup is None

        async with env.sessions() as db:
            with tenant_scope(1):
                ev_after = await db.get(SessionInboxEvent, stale_ev.id)
                assert ev_after is not None and ev_after.state == INBOX_STATE_EXPIRED

        # 3. 插入墓碑前残余事件 + 墓碑后新事件，验证用户发起新 trigger_source="user" 轮次时仅清理墓碑前事件
        async with env.sessions.begin() as db:
            with tenant_scope(1):
                stale_ev2 = SessionInboxEvent(
                    id=str(uuid4()),
                    session_id=session_id,
                    thread_id=thread_id,
                    owner_id=2,
                    source_kind=INBOX_SOURCE_EXTERNAL_SIGNAL,
                    source_run_id="stale-pre-cancel-2",
                    payload={"summary": "另一条墓碑前残余事件"},
                    state=INBOX_STATE_PENDING,
                    due_at=t0,
                    create_time=t0,
                )
                fresh_ev = SessionInboxEvent(
                    id=str(uuid4()),
                    session_id=session_id,
                    thread_id=thread_id,
                    owner_id=2,
                    source_kind=INBOX_SOURCE_EXTERNAL_SIGNAL,
                    source_run_id="fresh-post-cancel",
                    payload={"summary": "墓碑后的有效事件"},
                    state=INBOX_STATE_PENDING,
                    due_at=t_after,
                    create_time=t_after,
                    cancel_epoch=1,
                )
                db.add_all([stale_ev2, fresh_ev])

        submitted = await env.client.post(
            f"/api/v2/sessions/{session_id}/runs",
            headers={**owner_headers, "Idempotency-Key": str(uuid4())},
            json={"input_text": "重新开始新对话"},
        )
        assert submitted.status_code == 201
        new_run_id = submitted.json()["id"]

        async with env.sessions.begin() as db:
            with tenant_scope(1):
                s2 = await db.get(SessionInboxEvent, stale_ev2.id)
                f1 = await db.get(SessionInboxEvent, fresh_ev.id)
                assert s2 is not None and s2.state == INBOX_STATE_EXPIRED
                assert f1 is not None and f1.state == INBOX_STATE_PENDING

                # 4. 运行态直投消费也过滤墓碑前事件，仅投递墓碑后事件
                stale_ev3 = SessionInboxEvent(
                    id=str(uuid4()),
                    session_id=session_id,
                    thread_id=thread_id,
                    owner_id=2,
                    source_kind=INBOX_SOURCE_EXTERNAL_SIGNAL,
                    source_run_id="stale-pre-cancel-3",
                    payload={"summary": "运行态直投不应看到的墓碑前事件"},
                    state=INBOX_STATE_PENDING,
                    due_at=t0,
                    create_time=t0,
                )
                db.add(stale_ev3)
                await db.flush()

                claimed_new = await claim_run(db, new_run_id)
                delivered = await peek_running_inbox_events(db, claimed_new)
                await ack_running_inbox_events(db, claimed_new, [str(i["id"]) for i in delivered])
                assert [item["source_run_id"] for item in delivered] == ["fresh-post-cancel"]
                await db.refresh(stale_ev3)
                assert stale_ev3.state == INBOX_STATE_EXPIRED


@pytest.mark.anyio
async def test_sse_parent_terminal_closes_immediately_with_detached_background_subagent(tmp_path: Path) -> None:
    """验证父运行到达终态并排空后，SSE 流不再被仍在运行中的 background 子代理拖死 60 秒，而是立刻干净闭合。"""
    async with session_test_env(tmp_path, _USERS) as env:
        owner_headers = env.auth("sup-owner")
        created = await env.client.post("/api/v2/sessions", headers=owner_headers, json={"title": "SSE 终态收口测试"})
        session_id = created.json()["id"]
        thread_id = created.json()["thread_id"]

        async with env.sessions.begin() as db:
            with tenant_scope(1):
                parent = await _create_main_run(
                    db,
                    session_id=session_id,
                    thread_id=thread_id,
                    input_text="主任务",
                    request_key=f"sse-parent-{uuid4().hex}",
                )
                parent = await claim_run(db, parent.id)
                assert parent.lease_token is not None
                await append_ag_ui_events(
                    db,
                    parent.id,
                    attempt_from_run(parent),
                    [{"type": "RUN_STARTED", "threadId": thread_id, "runId": parent.id}],
                )
                await complete_run(db, parent.id, attempt_from_run(parent), final_text="主任务已完成，后台任务继续。")

                bg_child = await create_run(
                    db,
                    2,
                    session_id=session_id,
                    parent_run_id=parent.id,
                    model_id=1,
                    input_text="仍在运行的后台子代理",
                    request_key=f"sse-bg-{uuid4().hex}",
                    trigger_source=RunTriggerSource.DELEGATION.value,
                    execution_mode=RunExecutionMode.BACKGROUND.value,
                )
                bg_child = await claim_run(db, bg_child.id)
                assert bg_child.state == RunState.RUNNING

        # 若 sse.py 未释放脱钩后台子代理 tracker，此请求将挂满 60s 触发 TimeoutError
        resp = await asyncio.wait_for(
            env.client.get(f"/api/v2/runs/{parent.id}/stream?include_children=true", headers=owner_headers),
            timeout=5.0,
        )
        assert resp.status_code == 200
        blocks = _parse_sse_blocks(resp.text)
        run_states = [b["data"] for b in blocks if b["event"] == "y-point.run-state"]
        sub_states = [b["data"] for b in blocks if b["event"] == "y-point.subagent-state"]
        assert any(isinstance(item, dict) and item.get("state") == RunState.COMPLETED.value for item in run_states)
        assert any(
            isinstance(item, dict)
            and item.get("id") == bg_child.id
            and item.get("execution_mode") == RunExecutionMode.BACKGROUND.value
            for item in sub_states
        )


@pytest.mark.anyio
async def test_space_routing_claim_uses_120s_lease_and_worker_id_token_prefix(tmp_path: Path) -> None:
    """验证隐形拼图 D：空间异步路由认领默认租约收敛至 120s，并在 routing_lease_token 中保留 worker_id 归属前缀。"""
    assert SPACE_ROUTING_LEASE_SECONDS == 120

    async with session_test_env(tmp_path, _USERS) as env:
        now = shanghai_now(naive=True)
        space_id = str(uuid4())
        msg_id = str(uuid4())
        async with env.sessions.begin() as db:
            with tenant_scope(1):
                db.add(
                    CollabSpace(
                        id=space_id,
                        owner_id=2,
                        title="路由租约测试空间",
                        context_prompt="测试空间",
                    )
                )
                db.add(
                    CollabMessage(
                        id=msg_id,
                        space_id=space_id,
                        seq=1,
                        sender_type=SpaceSenderType.USER.value,
                        sender_user_id=2,
                        content="@助手 请分析",
                        mentions=[],
                        artifact_ids=[],
                        routing_state=SPACE_ROUTING_STATE_PENDING,
                        routing_mode=SPACE_ROUTING_MODE_EXPLICIT,
                        routing_payload={"target_agent_ids": []},
                        routing_due_at=now - timedelta(seconds=1),
                    )
                )

        worker_id = "worker-router-abcdef123456"
        claim = await claim_due_space_routing_job(worker_id, sessions=env.sessions, now=now)
        assert claim is not None
        assert claim.message_id == msg_id
        assert claim.lease_token.startswith(f"{worker_id[:18]}:")
        assert len(claim.lease_token) <= 36

        async with env.sessions() as db:
            with tenant_scope(1):
                row = await db.get(CollabMessage, msg_id)
                assert row is not None
                assert row.routing_lease_token == claim.lease_token
                assert row.routing_lease_expires_at == now + timedelta(seconds=120)


@pytest.mark.anyio
async def test_cancel_run_route_triggers_supervision_hook_even_when_terminal(tmp_path: Path) -> None:
    """端到端集成验证：顶层主 Run（含已终态）调 /runs/{id}/cancel 触发会话监督树止血，子代理取消不波及同会话。"""
    async with session_test_env(tmp_path, _USERS) as env:
        owner_headers = env.auth("sup-owner")
        created = await env.client.post("/api/v2/sessions", headers=owner_headers, json={"title": "Runs路由级联监督树止血"})
        assert created.status_code == 201
        session_id = created.json()["id"]
        thread_id = created.json()["thread_id"]

        now = shanghai_now(naive=True)
        async with env.sessions.begin() as db:
            with tenant_scope(1):
                failed_main = await _create_main_run(
                    db,
                    session_id=session_id,
                    thread_id=thread_id,
                    input_text="已终态失败的顶层主运行",
                    request_key=f"e2e-failed-main-{uuid4().hex}",
                )
                failed_main = await claim_run(db, failed_main.id, worker_id="worker-e2e-1")
                failed_main = await transition_run_state(
                    db,
                    failed_main,
                    RunState.FAILED,
                    now=now,
                    failure_code="lease_expired",
                )

                bg_running = await create_run(
                    db,
                    2,
                    session_id=session_id,
                    parent_run_id=failed_main.id,
                    model_id=1,
                    input_text="孤儿后台运行中子代理",
                    request_key=f"e2e-bg-running-{uuid4().hex}",
                    trigger_source=RunTriggerSource.DELEGATION.value,
                    execution_mode=RunExecutionMode.BACKGROUND.value,
                )
                bg_running = await claim_run(db, bg_running.id, worker_id="worker-e2e-1")

                bg_queued = await create_run(
                    db,
                    2,
                    session_id=session_id,
                    parent_run_id=failed_main.id,
                    model_id=1,
                    input_text="孤儿后台排队子代理",
                    request_key=f"e2e-bg-queued-{uuid4().hex}",
                    trigger_source=RunTriggerSource.DELEGATION.value,
                    execution_mode=RunExecutionMode.BACKGROUND.value,
                )

                bg_single = await create_run(
                    db,
                    2,
                    session_id=session_id,
                    parent_run_id=failed_main.id,
                    model_id=1,
                    input_text="单独取消目标子代理",
                    request_key=f"e2e-bg-single-{uuid4().hex}",
                    trigger_source=RunTriggerSource.DELEGATION.value,
                    execution_mode=RunExecutionMode.BACKGROUND.value,
                )

                pending_ev = SessionInboxEvent(
                    id=str(uuid4()),
                    session_id=session_id,
                    thread_id=thread_id,
                    owner_id=2,
                    source_kind=INBOX_SOURCE_SUBAGENT_TERMINAL,
                    source_run_id="src-orphan-e2e",
                    payload={"state": "completed"},
                    state=INBOX_STATE_PENDING,
                    due_at=now,
                )
                db.add(pending_ev)

        # 1. 先单独取消一个子代理：仅该子代理取消，不递增会话 cancel_epoch，不波及兄弟子代理与收件箱
        single_resp = await env.client.post(f"/api/v2/runs/{bg_single.id}/cancel", headers=owner_headers)
        assert single_resp.status_code == 200
        assert single_resp.json()["state"] == RunState.CANCELLED.value

        async with env.sessions() as db:
            with tenant_scope(1):
                sess = await db.get(AgentSession, session_id)
                sibling = await db.get(AgentRun, bg_queued.id)
                ev = await db.get(SessionInboxEvent, pending_ev.id)
                assert sess is not None and sess.cancel_epoch == 0 and sess.cancelled_at is None
                assert sibling is not None and sibling.state == RunState.QUEUED
                assert ev is not None and ev.state == INBOX_STATE_PENDING

        # 2. 对已处于 FAILED 终态的顶层主 Run 调用 POST /api/v2/runs/{id}/cancel：
        #    经由已挂载的 SessionSupervisionCancelHook 原子取消全部残余后台子代理并作废待消费收件箱
        main_resp = await env.client.post(f"/api/v2/runs/{failed_main.id}/cancel", headers=owner_headers)
        assert main_resp.status_code == 200
        assert main_resp.json()["id"] == failed_main.id
        assert main_resp.json()["state"] == RunState.FAILED.value

        async with env.sessions() as db:
            with tenant_scope(1):
                sess = await db.get(AgentSession, session_id)
                running_child = await db.get(AgentRun, bg_running.id)
                queued_child = await db.get(AgentRun, bg_queued.id)
                ev = await db.get(SessionInboxEvent, pending_ev.id)
                assert sess is not None and sess.cancel_epoch == 1 and sess.cancelled_at is not None
                assert running_child is not None
                assert running_child.state == RunState.CANCEL_REQUESTED
                assert running_child.cancel_deadline_at is not None
                assert queued_child is not None
                assert queued_child.state == RunState.CANCELLED
                assert queued_child.failure_code == "user_cancelled"
                assert ev is not None and ev.state == INBOX_STATE_EXPIRED


@pytest.mark.anyio
async def test_cancel_queued_top_level_run_only_cancels_self_without_session_cascade(tmp_path: Path) -> None:
    """回归验证：单条取消未启动的排队顶层运行不得误触发整会话级联取消、不递增 cancel_epoch、不清空收件箱与任务账本。"""
    async with session_test_env(tmp_path, _USERS) as env:
        owner_headers = env.auth("sup-owner")
        created = await env.client.post("/api/v2/sessions", headers=owner_headers, json={"title": "单条排队取消隔离"})
        assert created.status_code == 201
        session_id = created.json()["id"]
        thread_id = created.json()["thread_id"]

        now = shanghai_now(naive=True)
        async with env.sessions.begin() as db:
            with tenant_scope(1):
                sess_row = await db.get(AgentSession, session_id)
                assert sess_row is not None
                sess_row.task_ledger_json = {
                    "version": 1,
                    "active_task_id": "task-active-1",
                    "tasks": {
                        "task-active-1": {
                            "task_id": "task-active-1",
                            "status": "active",
                            "goal": "进行中主任务",
                        }
                    },
                }

                running_main = await _create_main_run(
                    db,
                    session_id=session_id,
                    thread_id=thread_id,
                    input_text="正在生成的主运行 A",
                    request_key=f"q-iso-main-{uuid4().hex}",
                )
                running_main = await claim_run(db, running_main.id, worker_id="worker-q-1")

                running_sub = await create_run(
                    db,
                    2,
                    session_id=session_id,
                    parent_run_id=running_main.id,
                    model_id=1,
                    input_text="运行 A 的后台子代理",
                    request_key=f"q-iso-sub-{uuid4().hex}",
                    trigger_source=RunTriggerSource.DELEGATION.value,
                    execution_mode=RunExecutionMode.BACKGROUND.value,
                )
                running_sub = await claim_run(db, running_sub.id, worker_id="worker-q-1")

                queued_b = await create_run(
                    db,
                    2,
                    session_id=session_id,
                    thread_id=thread_id,
                    model_id=1,
                    input_text="排队追问 B（待单独取消）",
                    request_key=f"q-iso-b-{uuid4().hex}",
                    agent_system_prompt="",
                    agent_max_output_tokens=None,
                    allow_thread_queue=True,
                )
                queued_c = await create_run(
                    db,
                    2,
                    session_id=session_id,
                    thread_id=thread_id,
                    model_id=1,
                    input_text="排队追问 C（应保留排队）",
                    request_key=f"q-iso-c-{uuid4().hex}",
                    agent_system_prompt="",
                    agent_max_output_tokens=None,
                    allow_thread_queue=True,
                )
                pending_ev = SessionInboxEvent(
                    id=str(uuid4()),
                    session_id=session_id,
                    thread_id=thread_id,
                    owner_id=2,
                    source_kind=INBOX_SOURCE_SUBAGENT_TERMINAL,
                    source_run_id="src-active-sub",
                    payload={"state": "completed"},
                    state=INBOX_STATE_PENDING,
                    due_at=now,
                )
                db.add(pending_ev)

        resp = await env.client.post(f"/api/v2/runs/{queued_b.id}/cancel", headers=owner_headers)
        assert resp.status_code == 200
        assert resp.json()["id"] == queued_b.id
        assert resp.json()["state"] == RunState.CANCELLED.value
        assert resp.json()["failure_code"] == "user_cancelled"

        async with env.sessions() as db:
            with tenant_scope(1):
                sess = await db.get(AgentSession, session_id)
                main_after = await db.get(AgentRun, running_main.id)
                sub_after = await db.get(AgentRun, running_sub.id)
                b_after = await db.get(AgentRun, queued_b.id)
                c_after = await db.get(AgentRun, queued_c.id)
                ev_after = await db.get(SessionInboxEvent, pending_ev.id)
                assert sess is not None
                assert sess.cancel_epoch == 0
                assert sess.cancelled_at is None
                assert isinstance(sess.task_ledger_json, dict)
                assert sess.task_ledger_json.get("active_task_id") == "task-active-1"
                assert main_after is not None and main_after.state == RunState.RUNNING
                assert sub_after is not None and sub_after.state == RunState.RUNNING
                assert b_after is not None and b_after.state == RunState.CANCELLED
                assert c_after is not None and c_after.state == RunState.QUEUED
                assert ev_after is not None and ev_after.state == INBOX_STATE_PENDING


@pytest.mark.anyio
async def test_cancel_requeued_started_run_cascades_and_rejects_queued_edit_while_old_terminal_does_not_kill_new_main(
    tmp_path: Path,
) -> None:
    """回归验证：
    1) 排空/接管重排暂回 QUEUED 的已启动主运行（started_at/checkpoint_id/lease_epoch 非零）调 /update-queued 应返回 409，
       调 /runs/{id}/cancel 仍应正确触发会话监督树级联取消；
    2) 对已终态旧主运行调 /runs/{old_id}/cancel 时，若会话已有更新的在途主运行，绝不越代连坐取消新主运行或递增 cancel_epoch。
    """
    async with session_test_env(tmp_path, _USERS) as env:
        owner_headers = env.auth("sup-owner")
        created1 = await env.client.post("/api/v2/sessions", headers=owner_headers, json={"title": "重排主运行取消与改单守卫"})
        assert created1.status_code == 201
        sid1 = created1.json()["id"]
        tid1 = created1.json()["thread_id"]

        now = shanghai_now(naive=True)
        async with env.sessions.begin() as db:
            with tenant_scope(1):
                requeued_main = await _create_main_run(
                    db,
                    session_id=sid1,
                    thread_id=tid1,
                    input_text="已启动后排空重排的主运行",
                    request_key=f"rq-main-{uuid4().hex}",
                )
                requeued_main = await claim_run(db, requeued_main.id, worker_id="worker-rq-1")
                requeued_main = await transition_run_state(
                    db,
                    requeued_main,
                    RunState.QUEUED,
                    now=now,
                    checkpoint_id="ckpt-drain-1",
                )
                bg_child = await create_run(
                    db,
                    2,
                    session_id=sid1,
                    parent_run_id=requeued_main.id,
                    model_id=1,
                    input_text="排空主运行的后台子代理",
                    request_key=f"rq-sub-{uuid4().hex}",
                    trigger_source=RunTriggerSource.DELEGATION.value,
                    execution_mode=RunExecutionMode.BACKGROUND.value,
                )
                bg_child = await claim_run(db, bg_child.id, worker_id="worker-rq-1")

        edit_resp = await env.client.post(
            f"/api/v2/runs/{requeued_main.id}/update-queued",
            headers={**owner_headers, "If-Match": str(requeued_main.version)},
            json={"input_text": "企图篡改已启动重排运行的指令"},
        )
        assert edit_resp.status_code == 409

        cancel_rq_resp = await env.client.post(f"/api/v2/runs/{requeued_main.id}/cancel", headers=owner_headers)
        assert cancel_rq_resp.status_code == 200
        assert cancel_rq_resp.json()["state"] == RunState.CANCELLED.value

        async with env.sessions() as db:
            with tenant_scope(1):
                sess1 = await db.get(AgentSession, sid1)
                child1 = await db.get(AgentRun, bg_child.id)
                assert sess1 is not None and sess1.cancel_epoch == 1
                assert child1 is not None and child1.state == RunState.CANCEL_REQUESTED

        # 场景 2：旧终态主运行取消不误杀同会话更新的在途主运行
        created2 = await env.client.post("/api/v2/sessions", headers=owner_headers, json={"title": "跨代终态取消保护"})
        assert created2.status_code == 201
        sid2 = created2.json()["id"]
        tid2 = created2.json()["thread_id"]

        async with env.sessions.begin() as db:
            with tenant_scope(1):
                old_failed = await _create_main_run(
                    db,
                    session_id=sid2,
                    thread_id=tid2,
                    input_text="旧失败主运行",
                    request_key=f"old-main-{uuid4().hex}",
                )
                old_failed = await claim_run(db, old_failed.id, worker_id="worker-old-1")
                old_failed = await transition_run_state(
                    db,
                    old_failed,
                    RunState.FAILED,
                    now=now,
                    failure_code="lease_expired",
                )
                old_orphan_sub = await create_run(
                    db,
                    2,
                    session_id=sid2,
                    parent_run_id=old_failed.id,
                    model_id=1,
                    input_text="旧主运行的孤儿子代理",
                    request_key=f"old-sub-{uuid4().hex}",
                    trigger_source=RunTriggerSource.DELEGATION.value,
                    execution_mode=RunExecutionMode.BACKGROUND.value,
                )
                new_running = await _create_main_run(
                    db,
                    session_id=sid2,
                    thread_id=tid2,
                    input_text="新轮次运行中主运行",
                    request_key=f"new-main-{uuid4().hex}",
                )
                new_running = await claim_run(db, new_running.id, worker_id="worker-new-1")

        old_cancel_resp = await env.client.post(f"/api/v2/runs/{old_failed.id}/cancel", headers=owner_headers)
        assert old_cancel_resp.status_code == 200
        assert old_cancel_resp.json()["state"] == RunState.FAILED.value

        async with env.sessions() as db:
            with tenant_scope(1):
                sess2 = await db.get(AgentSession, sid2)
                new_after = await db.get(AgentRun, new_running.id)
                orphan_after = await db.get(AgentRun, old_orphan_sub.id)
                assert sess2 is not None and sess2.cancel_epoch == 0
                assert new_after is not None and new_after.state == RunState.RUNNING
                assert orphan_after is not None and orphan_after.state == RunState.CANCELLED
