# -*- coding: utf-8 -*-
"""统一同线程 FIFO 排队、排队改单 API、1 跳转交血缘与跨用户子运行/展示查询测试。"""

from datetime import timedelta
from pathlib import Path

from ag_ui.core import EventType
import pytest
from sqlalchemy import select

from app.core.enums.common import MessageRole, UserRole
from app.core.enums.run import RunState, RunTriggerSource
from app.core.enums.space import SpaceMemberRole
from app.models.base import shanghai_now
from app.models.run import AgentRun, AgentRunEvent, AgentRunMessage
from app.models.space import CollabSpace, CollabSpaceMember
from app.services.runtime.contracts import (
    register_queued_run_updated_listener,
    unregister_queued_run_updated_listener,
)
from app.services.runtime.finalization import complete_run
from app.services.runtime.lifecycle import (
    RunConflictError,
    attempt_from_run,
    create_run,
    pop_post_commit_signals,
    transition_run_state,
)
from app.services.runtime.supervision import list_child_runs
from app.services.runtime.queries import list_run_children_with_interrupts, load_run_presentation
from app.services.worker.admission import DatabaseRunQueue
from tests.support.v2 import TestUserSpec, v2_test_env

_USERS = (
    TestUserSpec(id=1, username="user1", role=UserRole.ADMIN),
    TestUserSpec(id=2, username="user2", role=UserRole.USER),
    TestUserSpec(id=3, username="user3", role=UserRole.USER),
)


@pytest.mark.anyio
async def test_global_same_thread_fifo_dispatch_and_terminal_wakeup(tmp_path: Path):
    """非空间个人线程同样受全局同线程 FIFO 排队门控约束，前序终态自动触发 thread_next_ready 唤醒。"""
    async with v2_test_env(tmp_path, db_name="fifo.db", users=_USERS, login_users=False) as env:
        async with env.sessions.begin() as db:
            r1 = await create_run(db, owner_id=1, input_text="第一条任务")
            thread_id = r1.thread_id
            r2 = await create_run(
                db,
                owner_id=1,
                input_text="第二条排队任务",
                thread_id=thread_id,
                allow_thread_queue=True,
            )
            r3 = await create_run(
                db,
                owner_id=1,
                input_text="第三条排队任务",
                thread_id=thread_id,
                allow_thread_queue=True,
            )
            base_time = shanghai_now(naive=True)
            r1.create_time = base_time
            r2.create_time = base_time + timedelta(seconds=1)
            r3.create_time = base_time + timedelta(seconds=2)

        queue = DatabaseRunQueue(env.sessions)

        # 仅能认领 r1，r2/r3 均被 thread_queue_dispatch_filter 阻塞
        batch1 = await queue.claim_batch(10, include_approved=False)
        assert [item.run.id for item in batch1] == [r1.id]
        r1_attempt = attempt_from_run(batch1[0].run)

        # r1 运行期间继续认领，r2/r3 仍不得抢跑
        assert await queue.claim_batch(10, include_approved=False) == []

        # r1 进入终态 COMPLETED，自动产生 thread_next_ready 唤醒信号
        async with env.sessions.begin() as db:
            await complete_run(db, r1.id, r1_attempt, final_text="第一条已完成")
            signals = pop_post_commit_signals(db)
            assert "thread_next_ready" in signals.wakeups

        # 下一批严格按 FIFO 仅认领 r2，r3 仍阻塞
        batch2 = await queue.claim_batch(10, include_approved=False)
        assert [item.run.id for item in batch2] == [r2.id]

        # r2 进入 FAILED 终态，同样触发 thread_next_ready 唤醒，随后认领 r3
        async with env.sessions.begin() as db:
            r2_row = await db.get(AgentRun, r2.id)
            assert r2_row is not None
            await transition_run_state(
                db,
                r2_row,
                RunState.FAILED,
                now=shanghai_now(naive=True),
                lease_token=batch2[0].run.lease_token,
                failure_code="runtime_error",
                require_lease=True,
            )
            signals2 = pop_post_commit_signals(db)
            assert "thread_next_ready" in signals2.wakeups

        batch3 = await queue.claim_batch(10, include_approved=False)
        assert [item.run.id for item in batch3] == [r3.id]


@pytest.mark.anyio
async def test_update_queued_run_api_if_match_listener_and_permissions(tmp_path: Path):
    """验证 POST /api/v2/runs/{run_id}/update-queued 的 ETag/If-Match、监听器回调与 404/403/409 映射。"""
    listener_hits: list[str] = []
    listener_name = "test_queued_update_listener"

    async def _on_queued_updated(db, run: AgentRun) -> None:
        del db
        listener_hits.append(f"{run.id}:v{run.version}")

    register_queued_run_updated_listener(listener_name, _on_queued_updated)
    try:
        async with v2_test_env(tmp_path, db_name="update-queued.db", users=_USERS) as env:
            async with env.sessions.begin() as db:
                db.add(CollabSpace(id="sp-queued", owner_id=1, title="排队测试空间"))
                db.add_all(
                    [
                        CollabSpaceMember(space_id="sp-queued", user_id=1, role=SpaceMemberRole.OWNER.value),
                        CollabSpaceMember(space_id="sp-queued", user_id=2, role=SpaceMemberRole.MEMBER.value),
                        CollabSpaceMember(space_id="sp-queued", user_id=3, role=SpaceMemberRole.ADMIN.value),
                    ]
                )
                personal_run = await create_run(db, owner_id=1, input_text="初始个人任务")
                space_run = await create_run(
                    db,
                    owner_id=1,
                    space_id="sp-queued",
                    triggered_by_user_id=1,
                    input_text="初始空间任务",
                    allow_thread_queue=True,
                )

            # 1. 携带初始 If-Match: "v0" 修改排队输入 -> 200 且 ETag 升为 "v1"，触发监听器
            ok1 = await env.client.post(
                f"/api/v2/runs/{personal_run.id}/update-queued",
                headers={**env.auth("user1"), "If-Match": '"v0"'},
                json={"input_text": "修改后的个人任务"},
            )
            assert ok1.status_code == 200, ok1.text
            assert ok1.headers["etag"] == '"v1"'
            assert ok1.json()["version"] == 1
            assert listener_hits == [f"{personal_run.id}:v1"]

            async with env.sessions() as db:
                saved_msg = await db.scalar(
                    select(AgentRunMessage.content).where(
                        AgentRunMessage.run_id == personal_run.id,
                        AgentRunMessage.role == MessageRole.USER,
                    )
                )
                assert saved_msg == "修改后的个人任务"

            # 2. 过期 If-Match: "v0" -> 409 RUN_NOT_QUEUED
            stale = await env.client.post(
                f"/api/v2/runs/{personal_run.id}/update-queued",
                headers={**env.auth("user1"), "If-Match": '"v0"'},
                json={"input_text": "过期版本改单"},
            )
            assert stale.status_code == 409
            assert stale.json()["code"] == "RUN_NOT_QUEUED"

            # 3. 省略 If-Match 仍可改单 -> 200 且 ETag 升为 "v2"
            ok2 = await env.client.post(
                f"/api/v2/runs/{personal_run.id}/update-queued",
                headers=env.auth("user1"),
                json={"input_text": "二次修改后的个人任务"},
            )
            assert ok2.status_code == 200, ok2.text
            assert ok2.headers["etag"] == '"v2"'
            assert ok2.json()["version"] == 2

            # 4. 其他用户访问个人运行 -> 404
            other_user = await env.client.post(
                f"/api/v2/runs/{personal_run.id}/update-queued",
                headers=env.auth("user2"),
                json={"input_text": "越权改单"},
            )
            assert other_user.status_code == 404

            # 5. 空间可读但无 can_cancel 权限 -> 403；具备 can_cancel 权限 -> 200
            denied = await env.client.post(
                f"/api/v2/runs/{space_run.id}/update-queued",
                headers=env.auth("user2"),
                json={"input_text": "无权改单"},
            )
            assert denied.status_code == 403

            allowed = await env.client.post(
                f"/api/v2/runs/{space_run.id}/update-queued",
                headers=env.auth("user3"),
                json={"input_text": "管理员改单成功"},
            )
            assert allowed.status_code == 200, allowed.text
            assert allowed.headers["etag"] == '"v1"'

            # 6. 运行被认领（非 QUEUED）后再改单 -> 409 RUN_NOT_QUEUED
            queue = DatabaseRunQueue(env.sessions)
            claimed = await queue.claim_batch(10, include_approved=False)
            assert personal_run.id in {item.run.id for item in claimed}

            not_queued = await env.client.post(
                f"/api/v2/runs/{personal_run.id}/update-queued",
                headers=env.auth("user1"),
                json={"input_text": "运行中不可改单"},
            )
            assert not_queued.status_code == 409
            assert not_queued.json()["code"] == "RUN_NOT_QUEUED"

            # 7. extra="forbid" 拒绝未知字段 -> 422
            bad_body = await env.client.post(
                f"/api/v2/runs/{space_run.id}/update-queued",
                headers=env.auth("user3"),
                json={"input_text": "ok", "unexpected": True},
            )
            assert bad_body.status_code == 422
    finally:
        unregister_queued_run_updated_listener(listener_name)


@pytest.mark.anyio
async def test_handoff_lineage_inheritance_idempotency_and_api_display(tmp_path: Path):
    """验证 RunTriggerSource.HANDOFF、1 跳转交血缘字段继承、幂等校验与 RunOut 来源展示名填充。"""
    async with v2_test_env(tmp_path, db_name="handoff.db", users=_USERS) as env:
        async with env.sessions.begin() as db:
            source = await create_run(
                db,
                owner_id=1,
                display_name="财务分析专员",
                project_id="proj-fin-1",
                project_instructions="统一采用合并口径财务报表",
                input_text="请核查合同违约金条款",
            )
            handoff = await create_run(
                db,
                owner_id=1,
                display_name="法务合规专员",
                trigger_source=RunTriggerSource.HANDOFF.value,
                handoff_from_run_id=source.id,
                handoff_reason="需要法务专员复核合同违约条款",
                request_key="handoff-req-1",
                input_text="请复核违约条款",
            )
            assert handoff.trace_id == source.trace_id
            assert handoff.project_id == "proj-fin-1"
            assert handoff.project_instructions == "统一采用合并口径财务报表"

            # 相同 request_key + 相同转交参数幂等重放成功
            replayed = await create_run(
                db,
                owner_id=1,
                display_name="法务合规专员",
                trigger_source=RunTriggerSource.HANDOFF.value,
                handoff_from_run_id=source.id,
                handoff_reason="需要法务专员复核合同违约条款",
                request_key="handoff-req-1",
                input_text="请复核违约条款",
            )
            assert replayed.id == handoff.id

            # 相同 request_key 但 handoff_reason 不同 -> 抛 RunConflictError
            with pytest.raises(RunConflictError):
                await create_run(
                    db,
                    owner_id=1,
                    display_name="法务合规专员",
                    trigger_source=RunTriggerSource.HANDOFF.value,
                    handoff_from_run_id=source.id,
                    handoff_reason="被篡改的转交原因",
                    request_key="handoff-req-1",
                    input_text="请复核违约条款",
                )

        # GET /api/v2/runs/{id} 填充 handoff_from_agent_name
        detail = await env.client.get(f"/api/v2/runs/{handoff.id}", headers=env.auth("user1"))
        assert detail.status_code == 200, detail.text
        body = detail.json()
        assert body["trigger_source"] == "handoff"
        assert body["handoff_from_run_id"] == source.id
        assert body["handoff_from_agent_name"] == "财务分析专员"
        assert body["handoff_reason"] == "需要法务专员复核合同违约条款"

        # GET /api/v2/runs 列表同样填充 handoff_from_agent_name
        listed = await env.client.get("/api/v2/runs", headers=env.auth("user1"))
        assert listed.status_code == 200, listed.text
        by_id = {item["id"]: item for item in listed.json()["items"]}
        assert by_id[handoff.id]["handoff_from_agent_name"] == "财务分析专员"
        assert by_id[handoff.id]["handoff_from_run_id"] == source.id
        assert by_id[source.id]["handoff_from_agent_name"] is None

        # POST /api/v2/runs/{id}/cancel 同样通过 read_run_detail 填充 handoff_from_agent_name
        cancelled = await env.client.post(f"/api/v2/runs/{handoff.id}/cancel", headers=env.auth("user1"))
        assert cancelled.status_code == 200, cancelled.text
        cancel_body = cancelled.json()
        assert cancel_body["state"] == RunState.CANCELLED
        assert cancel_body["handoff_from_run_id"] == source.id
        assert cancel_body["handoff_from_agent_name"] == "财务分析专员"


@pytest.mark.anyio
async def test_handoff_continuation_priority_over_normal_queued_run(tmp_path: Path):
    """同线程下受控转交（handoff）续接任务优先于先入队的普通排队任务，且仍须等待当前在途运行结束。"""
    async with v2_test_env(tmp_path, db_name="handoff-priority.db", users=_USERS, login_users=False) as env:
        async with env.sessions.begin() as db:
            r1 = await create_run(db, owner_id=1, display_name="初始专员", input_text="首轮任务")
            thread_id = r1.thread_id
            r_normal = await create_run(
                db,
                owner_id=1,
                display_name="初始专员",
                input_text="用户在途期间提前排队的普通追问",
                thread_id=thread_id,
                allow_thread_queue=True,
            )
            r_handoff = await create_run(
                db,
                owner_id=1,
                display_name="接棒专员",
                trigger_source=RunTriggerSource.HANDOFF.value,
                handoff_from_run_id=r1.id,
                handoff_reason="需交由专职智能体续接",
                input_text="受控转交续接任务",
                thread_id=thread_id,
                allow_thread_queue=True,
            )
            base_time = shanghai_now(naive=True)
            r1.create_time = base_time
            r_normal.create_time = base_time + timedelta(seconds=1)
            r_handoff.create_time = base_time + timedelta(seconds=2)

        queue = DatabaseRunQueue(env.sessions)

        # 首先仅认领 r1；r1 在途期间 r_handoff 与 r_normal 均不得抢跑
        batch1 = await queue.claim_batch(10, include_approved=False)
        assert [item.run.id for item in batch1] == [r1.id]
        r1_attempt = attempt_from_run(batch1[0].run)
        assert await queue.claim_batch(10, include_approved=False) == []

        # r1 完成后，即使 r_normal 创建更早，也应优先认领 r_handoff
        async with env.sessions.begin() as db:
            await complete_run(db, r1.id, r1_attempt, final_text="已发起受控转交")

        batch2 = await queue.claim_batch(10, include_approved=False)
        assert [item.run.id for item in batch2] == [r_handoff.id]
        handoff_attempt = attempt_from_run(batch2[0].run)

        # r_handoff 完成后，再认领普通排队任务 r_normal
        async with env.sessions.begin() as db:
            await complete_run(db, r_handoff.id, handoff_attempt, final_text="接棒完成")

        batch3 = await queue.claim_batch(10, include_approved=False)
        assert [item.run.id for item in batch3] == [r_normal.id]


@pytest.mark.anyio
async def test_cross_user_space_child_runs_and_presentation_access(tmp_path: Path):
    """解除子运行与展示查询对单一 owner_id 硬编码：空间可读成员可读取跨用户子运行与展示内容，个人运行仍严格隔离。"""
    async with v2_test_env(tmp_path, db_name="cross-user.db", users=_USERS) as env:
        async with env.sessions.begin() as db:
            db.add(CollabSpace(id="sp-collab", owner_id=1, title="跨用户协作空间"))
            db.add_all(
                [
                    CollabSpaceMember(space_id="sp-collab", user_id=1, role=SpaceMemberRole.OWNER.value),
                    CollabSpaceMember(space_id="sp-collab", user_id=2, role=SpaceMemberRole.MEMBER.value),
                ]
            )
            parent = await create_run(db, owner_id=1, space_id="sp-collab", display_name="主控专员", input_text="分析全局")
            child = await create_run(
                db,
                owner_id=2,
                space_id="sp-collab",
                parent_run_id=parent.id,
                display_name="协作者子代理",
                input_text="核对明细",
            )
            personal = await create_run(db, owner_id=1, display_name="个人助手", input_text="私密任务")
            db.add(
                AgentRunEvent(
                    run_id=child.id,
                    sequence=2,
                    protocol_version=1,
                    event_type=EventType.REASONING_MESSAGE_CONTENT.value,
                    state=RunState.RUNNING,
                    content="空间子运行思考过程",
                )
            )
            db.add(
                AgentRunEvent(
                    run_id=personal.id,
                    sequence=2,
                    protocol_version=1,
                    event_type=EventType.REASONING_MESSAGE_CONTENT.value,
                    state=RunState.RUNNING,
                    content="个人私密思考过程",
                )
            )

        async with env.sessions() as db:
            # list_child_runs 直接返回父运行的全部未删除子运行，访问过滤交由调用方统一做权限裁剪
            assert [c.id for c in await list_child_runs(db, parent.id)] == [child.id]

            # list_run_children_with_interrupts 对空间可读成员 u1/u2 放行，对非成员 u3 过滤
            parent_row = await db.get(AgentRun, parent.id)
            assert parent_row is not None
            assert [c.id for c in await list_run_children_with_interrupts(db, parent_row, owner_id=1)] == [child.id]
            assert [c.id for c in await list_run_children_with_interrupts(db, parent_row, owner_id=2)] == [child.id]
            assert await list_run_children_with_interrupts(db, parent_row, owner_id=3) == []

            # load_run_presentation：u2 可读空间 child，不可读 u1 的个人 personal
            pres_u2 = await load_run_presentation(db, 2, [child.id, personal.id])
            assert set(pres_u2) == {child.id}
            assert pres_u2[child.id]["reasoning_content"] == "空间子运行思考过程"

            # u3 不可读空间 child，也不可读 personal
            pres_u3 = await load_run_presentation(db, 3, [child.id, personal.id])
            assert pres_u3 == {}

            # u1 可读空间 child 及自己的 personal
            pres_u1 = await load_run_presentation(db, 1, [child.id, personal.id])
            assert set(pres_u1) == {child.id, personal.id}

        # HTTP GET /api/v2/runs/{parent.id}/children 也对 u1/u2 返回跨用户子运行，对 u3 返回 404
        r_u1 = await env.client.get(f"/api/v2/runs/{parent.id}/children", headers=env.auth("user1"))
        assert r_u1.status_code == 200, r_u1.text
        assert [item["id"] for item in r_u1.json()] == [child.id]

        r_u2 = await env.client.get(f"/api/v2/runs/{parent.id}/children", headers=env.auth("user2"))
        assert r_u2.status_code == 200, r_u2.text
        assert [item["id"] for item in r_u2.json()] == [child.id]

        r_u3 = await env.client.get(f"/api/v2/runs/{parent.id}/children", headers=env.auth("user3"))
        assert r_u3.status_code == 404


@pytest.mark.anyio
async def test_load_run_presentation_preserves_partial_content_across_empty_text_starts(tmp_path: Path):
    """AG-UI 工具调用前的空 TEXT_MESSAGE_START 不得清空取消/失败运行此前已输出的非空正文。"""
    async with v2_test_env(tmp_path, db_name="partial-content.db", users=_USERS) as env:
        async with env.sessions.begin() as db:
            cancelled_multi = await create_run(db, owner_id=1, input_text="多步后取消")
            cancelled_multi.state = RunState.CANCELLED
            failed_mid = await create_run(db, owner_id=1, input_text="流式中断")
            failed_mid.state = RunState.FAILED
            cancelled_empty = await create_run(db, owner_id=1, input_text="无正文取消")
            cancelled_empty.state = RunState.CANCELLED

            def _ev(run_id: str, seq: int, ev_type: EventType, content: str | None = None) -> AgentRunEvent:
                return AgentRunEvent(
                    run_id=run_id,
                    sequence=seq,
                    protocol_version=1,
                    event_type=ev_type.value,
                    state=RunState.RUNNING,
                    content=content,
                )

            db.add_all(
                [
                    # 多步工具调用：两段非空正文，尾部紧跟空 TEXT_MESSAGE_START（工具调用包裹帧）
                    _ev(cancelled_multi.id, 2, EventType.TEXT_MESSAGE_START),
                    _ev(cancelled_multi.id, 3, EventType.TEXT_MESSAGE_CONTENT, "第一段说明"),
                    _ev(cancelled_multi.id, 4, EventType.TEXT_MESSAGE_START),
                    _ev(cancelled_multi.id, 5, EventType.TEXT_MESSAGE_START),
                    _ev(cancelled_multi.id, 6, EventType.TEXT_MESSAGE_CONTENT, "第二段A"),
                    _ev(cancelled_multi.id, 7, EventType.TEXT_MESSAGE_CONTENT, "第二段B"),
                    _ev(cancelled_multi.id, 8, EventType.TEXT_MESSAGE_START),
                    # 流式半段失败：新消息已有非空正文，应取当前流式正文
                    _ev(failed_mid.id, 2, EventType.TEXT_MESSAGE_START),
                    _ev(failed_mid.id, 3, EventType.TEXT_MESSAGE_CONTENT, "半段输出"),
                    # 全程仅有空 TEXT_MESSAGE_START：应返回空串
                    _ev(cancelled_empty.id, 2, EventType.TEXT_MESSAGE_START),
                ]
            )

        async with env.sessions() as db:
            pres = await load_run_presentation(db, 1, [cancelled_multi.id, failed_mid.id, cancelled_empty.id])
            assert pres[cancelled_multi.id]["partial_content"] == "第二段A第二段B"
            assert pres[failed_mid.id]["partial_content"] == "半段输出"
            assert pres[cancelled_empty.id]["partial_content"] == ""
