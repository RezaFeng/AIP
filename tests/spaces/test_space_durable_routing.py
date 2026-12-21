# -*- coding: utf-8 -*-
"""协作空间持久化异步路由（Worker BackgroundJobPool 唯一真源、租约 CAS、防抖覆盖与成员行锁）测试。"""

from __future__ import annotations

import asyncio
from datetime import timedelta
import json
from pathlib import Path
from uuid import uuid4

from pydantic_ai.messages import ModelResponse, TextPart, ToolCallPart
from pydantic_ai.models.function import AgentInfo, FunctionModel
import pytest
from sqlalchemy import select
from sqlalchemy.dialects import postgresql

from app.core.enums.common import UserRole
from app.core.enums.space import SpaceMemberRole
from app.core.tenant import system_cross_tenant_scope, tenant_scope
from app.models.base import shanghai_now
from app.models.run import AgentRun
from app.models.space import CollabMessage, CollabSpace, CollabSpaceMember
from app.schemas.space import SpaceMemberUpdateIn
from app.services.runtime.streaming.bus import WorkerWakeupSubscription
from app.services.sessions.service import create_space_topic_session
from app.services.spaces import router as space_router
from app.services.spaces.router import (
    AMBIENT_DEFAULT_DEBOUNCE_SECONDS,
    SPACE_ROUTING_LEASE_SECONDS,
    SPACE_ROUTING_MODE_AMBIENT,
    SPACE_ROUTING_MODE_EXPLICIT,
    SPACE_ROUTING_STATE_CLAIMED,
    SPACE_ROUTING_STATE_DONE,
    SPACE_ROUTING_STATE_PENDING,
    SPACE_ROUTING_STATE_SKIPPED,
    SPACE_ROUTING_WAKEUP_REASON,
    claim_due_space_routing_job,
    flush_pending_space_routing_tasks,
)
from app.services.spaces.service import (
    get_active_space_and_member,
    remove_space_member,
    update_space_member_role,
)
from app.services.spaces.routing_executor import execute_space_routing_job
from app.services.worker.scheduler import BackgroundJobPool, JobSpec
from tests.support.v2 import TestUserSpec, v2_test_env

pytestmark = [pytest.mark.anyio]

_USERS = (
    TestUserSpec(id=1, username="alice", role=UserRole.ADMIN, nickname="Alice"),
    TestUserSpec(id=2, username="bob", role=UserRole.USER, nickname="Bob"),
)


def _json_function_model(payload_fn):
    def _handler(messages, info: AgentInfo) -> ModelResponse:
        payload = payload_fn(messages, info)
        if info.output_tools:
            return ModelResponse(parts=[ToolCallPart(tool_name=info.output_tools[0].name, args=payload)])
        return ModelResponse(parts=[TextPart(content=json.dumps(payload, ensure_ascii=False))])

    return FunctionModel(_handler)


async def test_ambient_debounce_supersedes_only_ambient_and_preserves_explicit(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """验证新 ambient 发言同事务跳过旧 pending ambient，绝不误伤 pending explicit，且经真实 BackgroundJobPool 消费。"""
    async with v2_test_env(
        tmp_path,
        db_name="durable-routing-ambient-vs-explicit.db",
        users=_USERS,
        seed_default_model=True,
        seed_default_agent=True,
    ) as env:
        alice_h = env.auth("alice")
        space_id = (
            await env.client.post(
                "/api/v2/spaces",
                headers=alice_h,
                json={
                    "title": "持久化路由防抖测试群",
                    "default_model_id": 1,
                    "auto_respond_mode": "smart_assist",
                    "router_model_id": 1,
                    "member_user_ids": [2],
                },
            )
        ).json()["id"]

        # 为群助手预置 1 个空闲话题，使显式 @ 进入持久化 explicit 路由队列
        async with env.sessions() as db:
            idle_sess = await create_space_topic_session(
                db, space_id=space_id, creator_id=1, agent_id=None, model_id=1, title="历史话题"
            )
            await db.commit()

        # 1) 显式 @ 入队 pending explicit（due_at = now）
        exp_resp = await env.client.post(
            f"/api/v2/spaces/{space_id}/messages",
            headers={**alice_h, "Idempotency-Key": str(uuid4())},
            json={"content": "@群助手 续接历史话题检查一下", "mention_space_assistant": True},
        )
        assert exp_resp.status_code == 201, exp_resp.text
        exp_msg_id = exp_resp.json()["message"]["id"]
        exp_seq = exp_resp.json()["message"]["seq"]
        assert exp_resp.json()["runs"] == []

        # 2) 第一条 ambient 入队 pending ambient（due_at = now + 1.5s）
        amb1_resp = await env.client.post(
            f"/api/v2/spaces/{space_id}/messages",
            headers={**alice_h, "Idempotency-Key": str(uuid4())},
            json={"content": "大家看下今天的业务波动情况"},
        )
        assert amb1_resp.status_code == 201, amb1_resp.text
        amb1_id = amb1_resp.json()["message"]["id"]

        # 3) 第二条 ambient 入队：旧 ambient 立即变 skipped，但 pending explicit 必须保持 pending！
        amb2_resp = await env.client.post(
            f"/api/v2/spaces/{space_id}/messages",
            headers={**alice_h, "Idempotency-Key": str(uuid4())},
            json={"content": "重点分析一下华东大区原因"},
        )
        assert amb2_resp.status_code == 201, amb2_resp.text
        amb2_id = amb2_resp.json()["message"]["id"]
        amb2_seq = amb2_resp.json()["message"]["seq"]

        async with env.sessions() as db:
            exp_row = await db.get(CollabMessage, exp_msg_id)
            amb1_row = await db.get(CollabMessage, amb1_id)
            amb2_row = await db.get(CollabMessage, amb2_id)
            assert exp_row is not None and amb1_row is not None and amb2_row is not None
            assert exp_row.routing_state == SPACE_ROUTING_STATE_PENDING
            assert exp_row.routing_mode == SPACE_ROUTING_MODE_EXPLICIT
            assert amb1_row.routing_state == SPACE_ROUTING_STATE_SKIPPED
            assert amb2_row.routing_state == SPACE_ROUTING_STATE_PENDING
            assert amb2_row.routing_mode == SPACE_ROUTING_MODE_AMBIENT
            assert amb2_row.routing_due_at is not None
            assert (amb2_row.routing_due_at - amb2_row.create_time).total_seconds() >= AMBIENT_DEFAULT_DEBOUNCE_SECONDS - 0.2

        # 4) 挂载真实 BackgroundJobPool 消费：先处理到期 explicit，再调前 amb2 due_at 消费 ambient
        def _router_payload(messages, _info):
            text = "\n".join(
                pt.content
                for msg in messages
                for pt in getattr(msg, "parts", ())
                if hasattr(pt, "content") and isinstance(pt.content, str)
            )
            if "现有空闲话题" in text:
                return {
                    "match_reason": "延续历史话题",
                    "action": "continue",
                    "session_id": idle_sess.id,
                    "topic_title": "",
                }
            return {
                "scene_analysis": "用户提出华东大区原因分析需求",
                "intent_kind": "task_for_ai",
                "should_respond": True,
                "target_ref": "space_assistant",
                "session_action": "new",
                "session_id": None,
                "topic_title": "华东大区原因分析",
            }

        monkeypatch.setattr(space_router, "build_chat_model", lambda *a, **kw: _json_function_model(_router_payload))

        spec = JobSpec(
            name="space_routing",
            claim=lambda wid: claim_due_space_routing_job(wid, sessions=env.sessions),
            execute=lambda claim, wid: execute_space_routing_job(claim, wid, sessions=env.sessions),
            concurrency=2,
            wakeup_reasons=frozenset({SPACE_ROUTING_WAKEUP_REASON}),
            poll_seconds=0.05,
        )
        async with WorkerWakeupSubscription() as wakeup:
            pool = BackgroundJobPool(spec, worker_id="worker-a", channel=wakeup.channel(reasons=spec.wakeup_reasons))
            pool.start()
            try:
                for _ in range(100):
                    async with env.sessions() as db:
                        r = await db.get(CollabMessage, exp_msg_id)
                        if r is not None and r.routing_state == SPACE_ROUTING_STATE_DONE:
                            break
                    await asyncio.sleep(0.02)
                else:
                    pytest.fail("explicit 作业未完成")

                # 将 amb2 的 due_at 拨回过去，让 BackgroundJobPool 立即认领
                async with env.sessions.begin() as db:
                    amb2_db = await db.get(CollabMessage, amb2_id)
                    assert amb2_db is not None
                    amb2_db.routing_due_at = shanghai_now(naive=True) - timedelta(seconds=1)

                for _ in range(100):
                    async with env.sessions() as db:
                        r = await db.get(CollabMessage, amb2_id)
                        if r is not None and r.routing_state == SPACE_ROUTING_STATE_DONE:
                            break
                    await asyncio.sleep(0.02)
                else:
                    pytest.fail("ambient 作业未完成")
            finally:
                await pool.force_stop()

        async with env.sessions() as db:
            runs = list(
                (
                    await db.scalars(
                        select(AgentRun).where(AgentRun.space_id == space_id, AgentRun.is_deleted == 0)
                    )
                ).all()
            )
            by_seq = {r.trigger_message_seq: r for r in runs}
            assert set(by_seq) == {exp_seq, amb2_seq}
            assert by_seq[exp_seq].request_key == f"space_route:{space_id}:{exp_seq}:assistant"
            assert by_seq[exp_seq].session_id == idle_sess.id
            assert by_seq[amb2_seq].request_key == f"space_route:{space_id}:{amb2_seq}:assistant"


async def test_claim_concurrency_lease_expiry_idempotency_transient_retry_and_zero_dangling_leases(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """验证并发认领互斥、租约过期重领幂等、瞬时异常退避重试与 3 次上限转 skipped、全部早返回均零悬挂租约。"""
    async with v2_test_env(
        tmp_path,
        db_name="durable-routing-lease-and-settle.db",
        users=_USERS,
        seed_default_model=True,
        seed_default_agent=True,
    ) as env:
        alice_h = env.auth("alice")
        space_resp = await env.client.post(
            "/api/v2/spaces",
            headers=alice_h,
            json={
                "title": "租约与幂等测试群",
                "default_model_id": 1,
                "auto_respond_mode": "smart_assist",
                "router_model_id": 1,
                "member_user_ids": [2],
            },
        )
        assert space_resp.status_code == 201, space_resp.text
        space_id = space_resp.json()["id"]
        space_etag = space_resp.headers["etag"]

        # 1) 并发认领互斥：多个 worker 同时认领同一到期消息，仅 1 个成功拿到租约
        m1 = await env.client.post(
            f"/api/v2/spaces/{space_id}/messages",
            headers={**alice_h, "Idempotency-Key": str(uuid4())},
            json={"content": "请帮我评估下月指标"},
        )
        m1_id = m1.json()["message"]["id"]
        m1_seq = m1.json()["message"]["seq"]
        future_due = shanghai_now(naive=True) + timedelta(seconds=5)

        claims = await asyncio.gather(
            *(
                claim_due_space_routing_job(f"w-{i}", sessions=env.sessions, now=future_due)
                for i in range(5)
            )
        )
        winners = [c for c in claims if c is not None]
        assert len(winners) == 1
        first_claim = winners[0]
        assert first_claim.message_id == m1_id
        assert first_claim.attempts == 1

        # 2) 瞬时模型异常：回退 pending 并延后 2s 重试，不留 claimed 悬挂租约
        def _boom(*_a, **_kw):
            raise RuntimeError("transient gateway 503")

        monkeypatch.setattr(space_router, "build_chat_model", lambda *a, **kw: FunctionModel(_boom))
        await execute_space_routing_job(first_claim, "w-0", sessions=env.sessions)

        async with env.sessions() as db:
            row1 = await db.get(CollabMessage, m1_id)
            assert row1 is not None
            assert row1.routing_state == SPACE_ROUTING_STATE_PENDING
            assert row1.routing_lease_token is None
            assert row1.routing_lease_expires_at is None
            assert row1.routing_attempts == 1
            assert row1.routing_due_at is not None
            assert row1.routing_due_at > shanghai_now(naive=True)

        # 3) 第 2 次成功执行后，人为模拟租约过期重领 -> 确定性 request_key 防止重复建 Run 并立即 settle 为 done
        monkeypatch.setattr(
            space_router,
            "build_chat_model",
            lambda *a, **kw: _json_function_model(
                lambda _m, _i: {
                    "scene_analysis": "明确需求",
                    "intent_kind": "task_for_ai",
                    "should_respond": True,
                    "target_ref": "space_assistant",
                    "session_action": "new",
                    "session_id": None,
                    "topic_title": "下月指标评估",
                }
            ),
        )
        second_claim = await claim_due_space_routing_job(
            "w-retry",
            sessions=env.sessions,
            now=shanghai_now(naive=True) + timedelta(seconds=10),
        )
        assert second_claim is not None
        assert second_claim.attempts == 2
        runs_2 = await execute_space_routing_job(second_claim, "w-retry", sessions=env.sessions)
        assert len(runs_2) == 1
        assert runs_2[0].request_key == f"space_route:{space_id}:{m1_seq}:assistant"

        # 模拟租约过期重领同一消息：即使再次进入 execute，已存在 Run 跳过且立即 settle 为 done，总 Run 数仍为 1
        async with env.sessions.begin() as db:
            row1 = await db.get(CollabMessage, m1_id)
            assert row1 is not None
            row1.routing_state = SPACE_ROUTING_STATE_CLAIMED
            row1.routing_lease_token = "expired-tok"
            row1.routing_lease_expires_at = shanghai_now(naive=True) - timedelta(seconds=1)
            row1.routing_attempts = 2

        reclaim = await claim_due_space_routing_job("w-takeover", sessions=env.sessions)
        assert reclaim is not None
        assert reclaim.attempts == 3
        dup_runs = await execute_space_routing_job(reclaim, "w-takeover", sessions=env.sessions)
        assert dup_runs == []

        async with env.sessions() as db:
            row1 = await db.get(CollabMessage, m1_id)
            assert row1 is not None
            assert row1.routing_state == SPACE_ROUTING_STATE_DONE
            assert row1.routing_lease_token is None
            all_m1_runs = list(
                (
                    await db.scalars(
                        select(AgentRun).where(
                            AgentRun.space_id == space_id,
                            AgentRun.trigger_message_seq == m1_seq,
                            AgentRun.is_deleted == 0,
                        )
                    )
                ).all()
            )
            assert len(all_m1_runs) == 1

        # 4) attempts >= 3 的到期/过期租约行由 claim 直接转为 skipped
        m_exhaust = await env.client.post(
            f"/api/v2/spaces/{space_id}/messages",
            headers={**alice_h, "Idempotency-Key": str(uuid4())},
            json={"content": "超限重试测试消息"},
        )
        m_exhaust_id = m_exhaust.json()["message"]["id"]
        async with env.sessions.begin() as db:
            ex_row = await db.get(CollabMessage, m_exhaust_id)
            assert ex_row is not None
            ex_row.routing_state = SPACE_ROUTING_STATE_CLAIMED
            ex_row.routing_lease_token = "stale-3"
            ex_row.routing_lease_expires_at = shanghai_now(naive=True) - timedelta(seconds=SPACE_ROUTING_LEASE_SECONDS + 1)
            ex_row.routing_attempts = 3

        assert await claim_due_space_routing_job("w-clean", sessions=env.sessions) is None
        async with env.sessions() as db:
            ex_row = await db.get(CollabMessage, m_exhaust_id)
            assert ex_row is not None
            assert ex_row.routing_state == SPACE_ROUTING_STATE_SKIPPED
            assert ex_row.routing_lease_token is None

        # 5) 无目标命中早返回 -> 必须原子 CAS settle 为 skipped（零悬挂租约）
        m_no_target = await env.client.post(
            f"/api/v2/spaces/{space_id}/messages",
            headers={**alice_h, "Idempotency-Key": str(uuid4())},
            json={"content": "今天天气真不错啊"},
        )
        m_no_target_id = m_no_target.json()["message"]["id"]
        monkeypatch.setattr(
            space_router,
            "build_chat_model",
            lambda *a, **kw: _json_function_model(
                lambda _m, _i: {
                    "scene_analysis": "闲聊",
                    "intent_kind": "chatter_or_status",
                    "should_respond": False,
                    "target_ref": "none",
                    "session_action": "none",
                    "session_id": None,
                    "topic_title": "",
                }
            ),
        )
        no_target_claim = await claim_due_space_routing_job(
            "w-noop",
            sessions=env.sessions,
            now=shanghai_now(naive=True) + timedelta(seconds=5),
        )
        assert no_target_claim is not None and no_target_claim.message_id == m_no_target_id
        assert await execute_space_routing_job(no_target_claim, "w-noop", sessions=env.sessions) == []
        async with env.sessions() as db:
            nt_row = await db.get(CollabMessage, m_no_target_id)
            assert nt_row is not None
            assert nt_row.routing_state == SPACE_ROUTING_STATE_SKIPPED
            assert nt_row.routing_lease_token is None
            assert nt_row.routing_lease_expires_at is None

        # 6) 撤回待处理消息 -> 同事务直接置为 skipped
        m_wd = await env.client.post(
            f"/api/v2/spaces/{space_id}/messages",
            headers={**alice_h, "Idempotency-Key": str(uuid4())},
            json={"content": "准备撤回的智能感知消息"},
        )
        m_wd_id = m_wd.json()["message"]["id"]
        wd_resp = await env.client.post(f"/api/v2/spaces/{space_id}/messages/{m_wd_id}/withdraw", headers=alice_h)
        assert wd_resp.status_code == 200, wd_resp.text
        async with env.sessions() as db:
            wd_row = await db.get(CollabMessage, m_wd_id)
            assert wd_row is not None
            assert wd_row.routing_state == SPACE_ROUTING_STATE_SKIPPED
            assert wd_row.routing_lease_token is None

        # 7) 空间已归档早返回 -> 认领后执行必须立即原子 CAS settle 为 skipped（零悬挂租约）
        m_arch = await env.client.post(
            f"/api/v2/spaces/{space_id}/messages",
            headers={**alice_h, "Idempotency-Key": str(uuid4())},
            json={"content": "归档前最后一条消息"},
        )
        m_arch_id = m_arch.json()["message"]["id"]
        arch_claim = await claim_due_space_routing_job(
            "w-arch",
            sessions=env.sessions,
            now=shanghai_now(naive=True) + timedelta(seconds=5),
        )
        assert arch_claim is not None and arch_claim.message_id == m_arch_id

        upd_arch = await env.client.post(
            f"/api/v2/spaces/{space_id}/update",
            headers={**alice_h, "If-Match": space_etag},
            json={"archived": True},
        )
        assert upd_arch.status_code == 200, upd_arch.text

        assert await execute_space_routing_job(arch_claim, "w-arch", sessions=env.sessions) == []
        async with env.sessions() as db:
            arch_row = await db.get(CollabMessage, m_arch_id)
            assert arch_row is not None
            assert arch_row.routing_state == SPACE_ROUTING_STATE_SKIPPED
            assert arch_row.routing_lease_token is None
            assert arch_row.routing_lease_expires_at is None


async def test_member_for_update_lock_and_flush_drain(tmp_path: Path) -> None:
    """验证成员行 for_update 参数、PG FOR UPDATE 语句编译以及 flush_pending_space_routing_tasks 同步排空。"""
    # 验证 PG 方言下 with_for_update(of=CollabSpaceMember) 准确生成 FOR UPDATE OF yp_collab_space_member
    pg_stmt = (
        select(CollabSpace, CollabSpaceMember)
        .join(CollabSpaceMember, CollabSpaceMember.space_id == CollabSpace.id)
        .where(CollabSpace.id == "s-1", CollabSpaceMember.user_id == 1)
        .limit(1)
        .with_for_update(of=CollabSpaceMember)
    )
    compiled = str(pg_stmt.compile(dialect=postgresql.dialect()))
    assert "FOR UPDATE OF yp_collab_space_member" in compiled

    async with v2_test_env(
        tmp_path,
        db_name="durable-routing-member-lock.db",
        users=_USERS,
        seed_default_model=True,
        seed_default_agent=True,
    ) as env:
        alice_h = env.auth("alice")
        space_id = (
            await env.client.post(
                "/api/v2/spaces",
                headers=alice_h,
                json={
                    "title": "成员行锁与排空测试群",
                    "default_model_id": 1,
                    "member_user_ids": [2],
                },
            )
        ).json()["id"]

        # 验证 get_active_space_and_member(for_update=True) 与 update_space_member_role / remove_space_member 正常工作
        with tenant_scope(1):
            async with env.sessions() as db:
                space, member = await get_active_space_and_member(db, space_id, 2, for_update=True)
                assert space.id == space_id
                assert member.role == SpaceMemberRole.MEMBER.value

                promoted = await update_space_member_role(
                    db,
                    space_id,
                    2,
                    1,
                    SpaceMemberUpdateIn(role=SpaceMemberRole.ADMIN),
                )
                assert promoted.role == SpaceMemberRole.ADMIN

                await remove_space_member(db, space_id, 2, 1)

        # 验证 flush_pending_space_routing_tasks 同步排空 DB 中的到期路由作业
        async with env.sessions() as db:
            await create_space_topic_session(
                db, space_id=space_id, creator_id=1, agent_id=None, model_id=1, title="已有话题"
            )
            await db.commit()

        post_resp = await env.client.post(
            f"/api/v2/spaces/{space_id}/messages",
            headers={**alice_h, "Idempotency-Key": str(uuid4())},
            json={"content": "@群助手 帮我总结下", "mention_space_assistant": True},
        )
        assert post_resp.status_code == 201, post_resp.text
        msg_id = post_resp.json()["message"]["id"]

        drained = await flush_pending_space_routing_tasks(sessions=env.sessions)
        assert drained == 1
        with system_cross_tenant_scope("verify_flush_done"):
            async with env.sessions() as db:
                row = await db.get(CollabMessage, msg_id)
                assert row is not None
                assert row.routing_state == SPACE_ROUTING_STATE_DONE
                assert row.routing_lease_token is None
