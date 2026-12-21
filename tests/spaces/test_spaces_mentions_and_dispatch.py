# -*- coding: utf-8 -*-
"""协作空间引用回复边界、多目标显式 @ 并发路由与智能感知派发（附件复水/TOCTOU）测试。"""

from __future__ import annotations

import asyncio
import json
from pathlib import Path
from uuid import uuid4

from pydantic_ai.messages import ModelResponse, TextPart, ToolCallPart
from pydantic_ai.models.function import AgentInfo, FunctionModel
from pydantic_ai.models.test import TestModel
import pytest
from sqlalchemy import select, update

from app.core.enums.common import UserRole
from app.core.enums.run import RunState, RunTriggerSource
from app.core.enums.space import SpaceSenderType
from app.models.base import shanghai_now
from app.models.run import AgentMessageAttachment, AgentRun, AgentRunMessage
from app.models.space import CollabMessage, CollabSpace, CollabSpaceAgent
from app.services.runtime.execution import execute_text_run
from app.services.runtime.streaming.bus import (
    LiveStreamSubscription,
    WorkerWakeupSubscription,
    current_stream_tail,
)
from app.services.sessions.service import create_space_topic_session
from app.services.spaces import router as space_router
from app.services.spaces.hooks import _space_run_context_provider
from app.services.spaces.router import (
    SPACE_ROUTING_WAKEUP_REASON,
    claim_due_space_routing_job,
    prepare_ambient_space_routing_context,
    invoke_ambient_routing_model,
    resolve_ambient_routing_decision,
)
from app.services.spaces.routing_executor import execute_space_routing_job
from app.services.spaces.service import allocate_space_seq
from app.services.spaces.streaming import space_stream_key
from app.services.worker.scheduler import BackgroundJobPool, JobSpec
from tests.spaces._helpers import publish_to_tenant
from tests.support.artifacts import presigned_upload_file
from tests.support.models import ScriptedChatModel, ai_text
from tests.support.v2 import TestUserSpec, v2_test_env

_USERS = (
    TestUserSpec(id=1, username="alice", role=UserRole.ADMIN, nickname="Alice"),
    TestUserSpec(id=2, username="bob", role=UserRole.USER, nickname="Bob"),
)


@pytest.mark.slow
@pytest.mark.anyio
async def test_quote_reply_to_agent_continues_session_and_post_agent_ack_reaches_router(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
):
    """验证引用回复 AI 消息自动续接原话题（带 @真人 时不劫持），且 AI 发言后的“好的”不被预筛误杀。"""
    async with v2_test_env(
        tmp_path,
        db_name="spaces-quote-and-ack.db",
        users=_USERS,
        seed_default_model=True,
        seed_default_agent=True,
    ) as env:
        client = env.client
        alice_h = env.auth("alice")

        spec_id = (
            await client.post(
                "/api/v2/agents",
                headers=alice_h,
                json={"name": "产品经理", "system_prompt": "擅长产品设计", "default_model_id": 1},
            )
        ).json()["id"]
        await publish_to_tenant(client, alice_h, "agent", spec_id)

        created = await client.post(
            "/api/v2/spaces",
            headers=alice_h,
            json={
                "title": "引用续接与邻接确认测试群",
                "default_model_id": 1,
                "auto_respond_mode": "smart_assist",
                "router_model_id": 1,
                "member_user_ids": [2],
                "agents": [{"agent_id": spec_id}],
            },
        )
        assert created.status_code == 201, created.text
        space_id = created.json()["id"]

        # 构造一条产品经理在已有话题会话中的历史回复消息
        async with env.sessions() as db:
            pm_session = await create_space_topic_session(
                db,
                space_id=space_id,
                creator_id=1,
                agent_id=spec_id,
                model_id=1,
                title="Todolist 产品设计",
            )
            ai_seq = await allocate_space_seq(db, space_id, 1)
            db.add(
                CollabMessage(
                    id=str(uuid4()),
                    space_id=space_id,
                    seq=ai_seq,
                    sender_type=SpaceSenderType.AGENT.value,
                    sender_agent_id=spec_id,
                    session_id=pm_session.id,
                    thread_id=pm_session.thread_id,
                    content="要现在开始输出初版 PRD 吗？告诉我一句即可。",
                    mentions=[],
                    artifact_ids=[],
                    payload={},
                    is_deleted=0,
                    status=1,
                )
            )
            await db.commit()

        # 1) 不带 @、仅引用回复产品经理消息 -> 确定性直接唤醒产品经理并续接原 session_id
        reply_ai = await client.post(
            f"/api/v2/spaces/{space_id}/messages",
            headers={**alice_h, "Idempotency-Key": str(uuid4())},
            json={"content": "好的，按这个开始吧", "reply_to_seq": ai_seq},
        )
        assert reply_ai.status_code == 201, reply_ai.text
        reply_data = reply_ai.json()
        assert len(reply_data["runs"]) == 1
        assert reply_data["runs"][0]["agent_id"] == spec_id
        assert reply_data["runs"][0]["session_id"] == pm_session.id
        async with env.sessions() as db:
            reply_row = await db.get(CollabMessage, reply_data["message"]["id"])
            assert reply_row is not None
            assert reply_row.routing_state == "none"

        # 2) 引用 AI 消息但显式 @ 真人同事 -> 不唤醒 AI，也不走智能感知抢话
        reply_to_human = await client.post(
            f"/api/v2/spaces/{space_id}/messages",
            headers={**alice_h, "Idempotency-Key": str(uuid4())},
            json={"content": "@Bob 这版方案你审核一下", "reply_to_seq": ai_seq, "mention_user_ids": [2]},
        )
        assert reply_to_human.status_code == 201, reply_to_human.text
        assert reply_to_human.json()["runs"] == []
        async with env.sessions() as db:
            human_row = await db.get(CollabMessage, reply_to_human.json()["message"]["id"])
            assert human_row is not None
            assert human_row.routing_state == "none"

        # 3) 再补一条 AI 提问后，用户不带 @ 也不引用直接回“好的” -> 不被预筛误杀，触发智能感知并把带发言人身份的上下文送给路由器
        async with env.sessions() as db:
            ai_seq2 = await allocate_space_seq(db, space_id, 1)
            db.add(
                CollabMessage(
                    id=str(uuid4()),
                    space_id=space_id,
                    seq=ai_seq2,
                    sender_type=SpaceSenderType.AGENT.value,
                    sender_agent_id=None,
                    content="要现在开始生成需求清单吗？",
                    mentions=[],
                    artifact_ids=[],
                    payload={},
                    is_deleted=0,
                    status=1,
                )
            )
            await db.commit()

        ack_after_ai = await client.post(
            f"/api/v2/spaces/{space_id}/messages",
            headers={**alice_h, "Idempotency-Key": str(uuid4())},
            json={"content": "好的"},
        )
        assert ack_after_ai.status_code == 201, ack_after_ai.text
        ack_seq = ack_after_ai.json()["message"]["seq"]
        async with env.sessions() as db:
            ack_row = await db.get(CollabMessage, ack_after_ai.json()["message"]["id"])
            assert ack_row is not None
            assert ack_row.routing_state == "pending"
            assert ack_row.routing_mode == "ambient"

        # 验证 evaluate_ambient_space_routing 不拦截该条“好的”并成功派发
        ack_payload = {
            "scene_analysis": "用户确认了群助手上一轮的提议",
            "intent_kind": "reply_to_ai",
            "should_respond": True,
            "target_ref": "space_assistant",
            "session_action": "new",
            "session_id": None,
            "topic_title": "生成需求清单",
        }
        monkeypatch.setattr(
            space_router,
            "build_chat_model",
            lambda *a, **kw: TestModel(
                custom_output_args=ack_payload,
            ),
        )
        async with env.sessions() as db:
            ctx = await prepare_ambient_space_routing_context(db, space_id, ack_seq)
            assert ctx is not None
            decision = await invoke_ambient_routing_model(ctx)
            assert decision is not None
            msg_row = await db.get(CollabMessage, ack_after_ai.json()["message"]["id"])
            assert msg_row is not None
            resolved = await resolve_ambient_routing_decision(db, space_id, msg_row, decision, runnable_agent_ids=ctx.runnable_agent_ids)
        assert resolved is not None and resolved.kind == "space_assistant"


@pytest.mark.slow
@pytest.mark.anyio
async def test_explicit_mentions_return_201_immediately_and_route_concurrently_in_background(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
):
    """验证多目标显式 @ 存在空闲话题时：消息 201 毫秒级先行返回、后台 0 防抖并发路由且不受后续人类发言取消、撤回消息时安全中止。"""
    async with v2_test_env(
        tmp_path,
        db_name="spaces-explicit-async-router.db",
        users=_USERS,
        seed_default_model=True,
        seed_default_agent=True,
    ) as env:
        client = env.client
        alice_h = env.auth("alice")
        bob_h = env.auth("bob")

        spec_id = (
            await client.post(
                "/api/v2/agents",
                headers=alice_h,
                json={"name": "财务专家", "system_prompt": "你是财务专家", "default_model_id": 1},
            )
        ).json()["id"]
        await publish_to_tenant(client, alice_h, "agent", spec_id)

        space_id = (
            await client.post(
                "/api/v2/spaces",
                headers=alice_h,
                json={
                    "title": "显式并发路由测试群",
                    "default_model_id": 1,
                    "auto_respond_mode": "mention_only",
                    "router_model_id": 1,
                    "member_user_ids": [2],
                    "agents": [{"agent_id": spec_id}],
                },
            )
        ).json()["id"]

        # 为群助手与财务专家各自预置 1 个空闲开放话题，确保后续显式 @ 命中外部话题路由分支
        async with env.sessions() as db:
            asst_idle = await create_space_topic_session(
                db, space_id=space_id, creator_id=1, agent_id=None, model_id=1, title="Q4 预算核对"
            )
            spec_idle = await create_space_topic_session(
                db, space_id=space_id, creator_id=1, agent_id=spec_id, model_id=1, title="差旅报销规范"
            )
            await db.commit()

        gate = asyncio.Event()
        entered_count = 0
        both_entered = asyncio.Event()

        async def _gated_router(messages, info: AgentInfo) -> ModelResponse:
            nonlocal entered_count
            prompt_text = "\n".join(
                pt.content
                for msg in messages
                for pt in getattr(msg, "parts", ())
                if hasattr(pt, "content") and isinstance(pt.content, str)
            )
            entered_count += 1
            if entered_count >= 2:
                both_entered.set()
            await gate.wait()
            if "目标智能体：财务专家" in prompt_text:
                payload = {
                    "match_reason": "属于全新独立税务任务",
                    "action": "new",
                    "session_id": None,
                    "topic_title": "年度税务筹划",
                }
            else:
                payload = {
                    "match_reason": "延续 Q4 预算核对话题",
                    "action": "continue",
                    "session_id": asst_idle.id,
                    "topic_title": "",
                }
            if info.output_tools:
                return ModelResponse(parts=[ToolCallPart(tool_name=info.output_tools[0].name, args=payload)])
            return ModelResponse(parts=[TextPart(content=json.dumps(payload, ensure_ascii=False))])

        monkeypatch.setattr(space_router, "build_chat_model", lambda *a, **kw: FunctionModel(_gated_router))

        spec = JobSpec(
            name="space_routing",
            claim=lambda wid: claim_due_space_routing_job(wid, sessions=env.sessions),
            execute=lambda claim, wid: execute_space_routing_job(
                claim,
                wid,
                sessions=env.sessions,
            ),
            concurrency=4,
            wakeup_reasons=frozenset({SPACE_ROUTING_WAKEUP_REASON}),
            poll_seconds=0.05,
        )

        async with WorkerWakeupSubscription() as wakeup:
            pool = BackgroundJobPool(
                spec,
                worker_id="test-routing-worker",
                channel=wakeup.channel(reasons=spec.wakeup_reasons),
            )
            pool.start()
            try:
                stream_key = space_stream_key(space_id)
                tail = await current_stream_tail(stream_key)
                async with LiveStreamSubscription({stream_key: tail}) as sub:
                    # 1) 发送同时 @群助手 与 @财务专家 的消息：在路由器 gate 仍阻塞时，HTTP 201 必须立即返回且仅推送 message.created
                    resp = await client.post(
                        f"/api/v2/spaces/{space_id}/messages",
                        headers={**alice_h, "Idempotency-Key": str(uuid4())},
                        json={
                            "content": "@群助手 顺便补充 Q4 预算差异，@财务专家 另开一个年度税务筹划",
                            "mention_space_assistant": True,
                            "mention_agent_ids": [spec_id],
                        },
                    )
                    assert resp.status_code == 201, resp.text
                    assert not gate.is_set()
                    body = resp.json()
                    assert body["runs"] == []
                    trigger_msg_id = body["message"]["id"]
                    trigger_seq = body["message"]["seq"]

                    # 两个目标的路由模型调用必须由真实 BackgroundJobPool 真正并发进入（而非串行卡在第一个上）
                    await asyncio.wait_for(both_entered.wait(), timeout=3.0)

                    # 2) 在后台路由尚未结束时，Bob 发一条新人类消息（newer_human_seq）-> 绝不可取消 Alice 的显式 @ 任务
                    bob_msg = await client.post(
                        f"/api/v2/spaces/{space_id}/messages",
                        headers={**bob_h, "Idempotency-Key": str(uuid4())},
                        json={"content": "收到，我也在看"},
                    )
                    assert bob_msg.status_code == 201, bob_msg.text

                    # 放行路由器并等待后台路由行落为 done
                    gate.set()
                    for _ in range(100):
                        async with env.sessions() as db:
                            row = await db.get(CollabMessage, trigger_msg_id)
                            if row is not None and row.routing_state == "done":
                                break
                        await asyncio.sleep(0.02)
                    else:
                        pytest.fail("BackgroundJobPool 未在超时内完成显式路由任务")

                    # 校验数据库中的 2 个 AgentRun：群助手续接 asst_idle，财务专家新开“年度税务筹划”
                    async with env.sessions() as db:
                        runs = list(
                            (
                                await db.scalars(
                                    select(AgentRun)
                                    .where(
                                        AgentRun.space_id == space_id,
                                        AgentRun.trigger_message_seq == trigger_seq,
                                        AgentRun.is_deleted == 0,
                                    )
                                    .order_by(AgentRun.create_time.asc())
                                )
                            ).all()
                        )
                    assert len(runs) == 2
                    by_aid = {r.agent_id: r for r in runs}
                    assert by_aid[None].session_id == asst_idle.id
                    assert by_aid[spec_id].session_id != spec_idle.id

                    # 校验 SSE 推送了 message.created 以及 2 条 run.state 事件
                    seen_types: list[str] = []
                    seen_run_ids: set[str] = set()
                    for _ in range(10):
                        frames = await sub.read(timeout=0.5)
                        if not frames:
                            break
                        for _k, entry in frames:
                            seen_types.append(entry.get("event_type"))
                            if entry.get("event_type") == "run.state" and (entry.get("payload") or {}).get("trigger_message_seq") == trigger_seq:
                                seen_run_ids.add(entry["payload"]["run_id"])
                        if len(seen_run_ids) >= 2:
                            break
                    assert "message.created" in seen_types
                    assert seen_run_ids == {r.id for r in runs}

                # 3) 撤回竞态保护：消息落库后、路由模型返回前用户撤回消息 -> 后台安静中止，零 Run 落库且状态为 skipped
                # 为群助手补建一个空闲话题（前一条已把 asst_idle 置为排队占用），确保本轮再次进入后台路由模型分支
                async with env.sessions() as db:
                    await create_space_topic_session(
                        db, space_id=space_id, creator_id=1, agent_id=None, model_id=1, title="空闲待命话题"
                    )
                    await db.commit()

                gate2 = asyncio.Event()
                entered2 = asyncio.Event()

                async def _gated_router_2(messages, info: AgentInfo) -> ModelResponse:
                    entered2.set()
                    await gate2.wait()
                    payload = {"match_reason": "test", "action": "new", "session_id": None, "topic_title": "不应创建"}
                    if info.output_tools:
                        return ModelResponse(parts=[ToolCallPart(tool_name=info.output_tools[0].name, args=payload)])
                    return ModelResponse(parts=[TextPart(content=json.dumps(payload, ensure_ascii=False))])

                monkeypatch.setattr(space_router, "build_chat_model", lambda *a, **kw: FunctionModel(_gated_router_2))
                resp_withdraw = await client.post(
                    f"/api/v2/spaces/{space_id}/messages",
                    headers={**alice_h, "Idempotency-Key": str(uuid4())},
                    json={"content": "@群助手 发错了马上撤回", "mention_space_assistant": True},
                )
                assert resp_withdraw.status_code == 201, resp_withdraw.text
                withdraw_msg_id = resp_withdraw.json()["message"]["id"]
                withdraw_seq = resp_withdraw.json()["message"]["seq"]
                await asyncio.wait_for(entered2.wait(), timeout=3.0)

                wd = await client.post(f"/api/v2/spaces/{space_id}/messages/{withdraw_msg_id}/withdraw", headers=alice_h)
                assert wd.status_code == 200, wd.text

                gate2.set()
                await pool.wait_drained(timeout=3.0)
            finally:
                await pool.force_stop()

        async with env.sessions() as db:
            wd_msg = await db.get(CollabMessage, withdraw_msg_id)
            assert wd_msg is not None
            assert wd_msg.routing_state == "skipped"
            assert wd_msg.routing_lease_token is None
            wd_runs = list(
                (
                    await db.scalars(
                        select(AgentRun).where(
                            AgentRun.space_id == space_id,
                            AgentRun.trigger_message_seq == withdraw_seq,
                            AgentRun.is_deleted == 0,
                        )
                    )
                ).all()
            )
        assert wd_runs == []


@pytest.mark.anyio
async def test_quote_reply_mention_only_smart_assist_automation_and_disabled_specialist(tmp_path: Path):
    """验证 mention_only 引用静默、smart_assist 引用 AGENT 续接、不自动续接 AUTOMATION 及停用专职 suppress_ambient。"""
    async with v2_test_env(
        tmp_path,
        db_name="spaces-quote-reply-boundary.db",
        users=_USERS,
        seed_default_model=True,
        seed_default_agent=True,
    ) as env:
        client = env.client
        alice_h = env.auth("alice")

        spec_id = (
            await client.post(
                "/api/v2/agents",
                headers=alice_h,
                json={"name": "法务专家", "system_prompt": "你是法务专家", "default_model_id": 1},
            )
        ).json()["id"]
        await publish_to_tenant(client, alice_h, "agent", spec_id)
        space_id = (
            await client.post(
                "/api/v2/spaces",
                headers=alice_h,
                json={
                    "title": "引用回复边界测试群",
                    "default_model_id": 1,
                    "auto_respond_mode": "mention_only",
                    "member_user_ids": [2],
                    "agents": [{"agent_id": spec_id}],
                },
            )
        ).json()["id"]

        # 1) 先让群助手与法务专家各产出一条真实 AGENT 回复
        m_assist = await client.post(
            f"/api/v2/spaces/{space_id}/messages",
            headers={**alice_h, "Idempotency-Key": str(uuid4())},
            json={"content": "群助手先总结一下", "mention_space_assistant": True},
        )
        assert m_assist.status_code == 201
        r_assist = m_assist.json()["runs"][0]
        done_assist = await execute_text_run(env.sessions, r_assist["run_id"], ScriptedChatModel(responses=[ai_text("群助手回复内容")]))
        assert done_assist.state == RunState.COMPLETED

        m_spec = await client.post(
            f"/api/v2/spaces/{space_id}/messages",
            headers={**alice_h, "Idempotency-Key": str(uuid4())},
            json={"content": "法务专家看下条款", "mention_agent_ids": [spec_id]},
        )
        assert m_spec.status_code == 201
        r_spec = m_spec.json()["runs"][0]
        done_spec = await execute_text_run(env.sessions, r_spec["run_id"], ScriptedChatModel(responses=[ai_text("法务专家审核意见")]))
        assert done_spec.state == RunState.COMPLETED

        msgs = (await client.get(f"/api/v2/spaces/{space_id}/messages", headers=alice_h)).json()["items"]
        assist_reply = next(m for m in msgs if m["sender_type"] == "agent" and m["sender_agent_id"] is None)
        spec_reply = next(m for m in msgs if m["sender_type"] == "agent" and m["sender_agent_id"] == spec_id)

        # 2) mention_only 模式下，未 @ 直接引用 AI 消息 -> 严格静默（0 runs）
        q_silent = await client.post(
            f"/api/v2/spaces/{space_id}/messages",
            headers={**alice_h, "Idempotency-Key": str(uuid4())},
            json={"content": "再展开说说", "reply_to_seq": assist_reply["seq"]},
        )
        assert q_silent.status_code == 201
        assert q_silent.json()["runs"] == []

        # 3) 切换为 smart_assist 模式：未 @ 引用 AGENT 消息 -> 确定性续接原话题会话
        async with env.sessions() as db:
            await db.execute(update(CollabSpace).where(CollabSpace.id == space_id).values(auto_respond_mode="smart_assist"))
            await db.commit()

        q_continue = await client.post(
            f"/api/v2/spaces/{space_id}/messages",
            headers={**alice_h, "Idempotency-Key": str(uuid4())},
            json={"content": "补充第二点风险", "reply_to_seq": assist_reply["seq"]},
        )
        assert q_continue.status_code == 201
        assert len(q_continue.json()["runs"]) == 1
        assert q_continue.json()["runs"][0]["session_id"] == r_assist["session_id"]
        assert q_continue.json()["runs"][0]["agent_id"] is None

        # 4) 写入一条 AUTOMATION 卡片消息：smart_assist 下引用 AUTOMATION 卡片不会确定性自动续接（runs == []）
        async with env.sessions() as db:
            space = await db.get(CollabSpace, space_id)
            assert space is not None
            auto_seq = int(space.last_seq) + 1
            space.last_seq = auto_seq
            db.add(
                CollabMessage(
                    id=str(uuid4()),
                    space_id=space_id,
                    seq=auto_seq,
                    sender_type=SpaceSenderType.AUTOMATION.value,
                    sender_agent_id=None,
                    content="[自动任务完成] 每日巡检已完成",
                    mentions=[],
                    artifact_ids=[],
                    payload={"kind": "automation_dispatch", "automation_name": "每日巡检"},
                    is_deleted=0,
                    status=1,
                )
            )
            await db.commit()

        q_auto = await client.post(
            f"/api/v2/spaces/{space_id}/messages",
            headers={**alice_h, "Idempotency-Key": str(uuid4())},
            json={"content": "这个巡检结果不错", "reply_to_seq": auto_seq},
        )
        assert q_auto.status_code == 201
        assert q_auto.json()["runs"] == []

        # 5) 停用法务专家后，在 smart_assist 下引用法务专家消息 -> 0 runs 且 suppress_ambient=True，拦截后台误路由
        async with env.sessions() as db:
            await db.execute(
                update(CollabSpaceAgent)
                .where(CollabSpaceAgent.space_id == space_id, CollabSpaceAgent.agent_id == spec_id)
                .values(enabled=False)
            )
            await db.commit()

        q_disabled = await client.post(
            f"/api/v2/spaces/{space_id}/messages",
            headers={**alice_h, "Idempotency-Key": str(uuid4())},
            json={"content": "法务专家能再确认下违约金吗", "reply_to_seq": spec_reply["seq"]},
        )
        assert q_disabled.status_code == 201
        assert q_disabled.json()["runs"] == []
        q_disabled_msg_id = q_disabled.json()["message"]["id"]

        async with env.sessions() as db:
            space = await db.get(CollabSpace, space_id)
            msg_row = await db.get(CollabMessage, q_disabled_msg_id)
            assert space is not None and msg_row is not None
            assert (msg_row.payload or {}).get("suppress_ambient") is True
            assert await prepare_ambient_space_routing_context(db, space_id, int(msg_row.seq)) is None


@pytest.mark.anyio
async def test_dispatch_ambient_preserves_artifacts_speaker_context_and_toctou_abort(tmp_path: Path, monkeypatch: pytest.MonkeyPatch):
    """验证 dispatch_ambient_space_targets 复水附件、写入 ambient 触发源与低打扰上下文，且在更新人类发言时 TOCTOU 中止。"""
    async with v2_test_env(
        tmp_path,
        db_name="spaces-ambient-attachments-toctou.db",
        users=_USERS,
        seed_default_model=True,
        seed_default_agent=True,
    ) as env:
        client = env.client
        alice_h = env.auth("alice")

        space_id = (
            await client.post(
                "/api/v2/spaces",
                headers=alice_h,
                json={
                    "title": "智能感知附件与TOCTOU测试群",
                    "default_model_id": 1,
                    "auto_respond_mode": "smart_assist",
                    "member_user_ids": [2],
                    "agents": [],
                },
            )
        ).json()["id"]

        # 上传一份文本文件并归档至群文件库获取 artifact_id
        notes_art = await presigned_upload_file(client, alice_h, "notes.md", b"# Meeting Notes\nAction items here")
        up = await client.post(
            f"/api/v2/spaces/{space_id}/files",
            headers=alice_h,
            json={"artifact_ids": [notes_art["id"]]},
        )
        assert up.status_code == 201, up.text
        artifact_id = up.json()[0]["artifact_id"]

        # 为避免后台调度抢先派发，先在 mention_only 下发送，再切换回 smart_assist 测试 dispatch_ambient_space_targets
        async with env.sessions() as db:
            await db.execute(update(CollabSpace).where(CollabSpace.id == space_id).values(auto_respond_mode="mention_only"))
            await db.commit()
        m_art = await client.post(
            f"/api/v2/spaces/{space_id}/messages",
            headers={**alice_h, "Idempotency-Key": str(uuid4())},
            json={
                "content": "大家看看这份会议纪要里有哪些待办",
                "artifact_ids": [artifact_id],
                "context_artifact_ids": [artifact_id],
            },
        )
        assert m_art.status_code == 201, m_art.text
        msg_art_id = m_art.json()["message"]["id"]
        async with env.sessions() as db:
            await db.execute(update(CollabSpace).where(CollabSpace.id == space_id).values(auto_respond_mode="smart_assist"))
            await db.commit()

        async with env.sessions() as db:
            space = await db.get(CollabSpace, space_id)
            trigger_msg = await db.get(CollabMessage, msg_art_id)
            assert space is not None and trigger_msg is not None
            trigger_msg.routing_state = "pending"
            trigger_msg.routing_mode = "ambient"
            trigger_msg.routing_due_at = shanghai_now(naive=True)
            trigger_msg.routing_attempts = 0
            trigger_msg.routing_payload = {"actor_id": 1}
            await db.commit()

        monkeypatch.setattr(
            space_router,
            "build_chat_model",
            lambda *a, **kw: TestModel(
                custom_output_args={
                    "scene_analysis": "用户希望整理会议纪要待办",
                    "intent_kind": "task_for_ai",
                    "should_respond": True,
                    "target_ref": "space_assistant",
                    "session_action": "new",
                    "session_id": None,
                    "topic_title": "会议纪要待办",
                }
            ),
        )
        claim = await claim_due_space_routing_job("amb-art-worker", sessions=env.sessions, include_not_due=True)
        assert claim is not None
        spawned = await execute_space_routing_job(claim, "amb-art-worker", sessions=env.sessions)
        assert len(spawned) == 1
        amb_run = spawned[0]
        assert amb_run.trigger_source == RunTriggerSource.AMBIENT.value
        async with env.sessions() as db:

            # 验证 AgentMessageAttachment 已落库
            att = await db.scalar(
                select(AgentMessageAttachment)
                .join(AgentRunMessage, AgentRunMessage.id == AgentMessageAttachment.message_id)
                .where(AgentRunMessage.run_id == amb_run.id)
            )
            assert att is not None
            assert att.artifact_id == artifact_id

            # 验证 _space_run_context_provider 注入低打扰 AMBIENT 发言人提示（区分群助手与专职智能体）
            contribs = await _space_run_context_provider(db, amb_run, catalog_model=None, resume=False)
            assert contribs
            speaker_doc = next(d for d in contribs[0].documents if d.source == "collab_trigger_speaker")
            assert "未显式 @" in speaker_doc.content
            assert "低打扰" in speaker_doc.content
            assert "write_plan" in speaker_doc.content

            # 验证专职智能体在 AMBIENT 模式下不被压制规划能力，明确要求多步任务调用 write_plan
            spec_amb_run = AgentRun(
                id=amb_run.id,
                owner_id=amb_run.owner_id,
                agent_id=999,
                thread_id=amb_run.thread_id,
                space_id=amb_run.space_id,
                triggered_by_user_id=amb_run.triggered_by_user_id,
                trigger_message_seq=amb_run.trigger_message_seq,
                trigger_source=RunTriggerSource.AMBIENT.value,
            )
            spec_contribs = await _space_run_context_provider(db, spec_amb_run, catalog_model=None, resume=False)
            assert spec_contribs
            spec_doc = next(d for d in spec_contribs[0].documents if d.source == "collab_trigger_speaker")
            assert "未显式 @" in spec_doc.content
            assert "低打扰" in spec_doc.content
            assert "write_plan" in spec_doc.content

            # 验证 SpaceRunSummaryOut 透出 task_list 快照
            await db.execute(
                update(AgentRun)
                .where(AgentRun.id == amb_run.id)
                .values(
                    task_list={
                        "revision": 2,
                        "items": [
                            {"id": "step-1", "title": "整理会议纪要", "status": "completed"},
                            {"id": "step-2", "title": "提炼待办清单", "status": "in_progress"},
                        ],
                    }
                )
            )
            await db.commit()

        runs_resp = await client.get(f"/api/v2/spaces/{space_id}/runs", headers=alice_h)
        assert runs_resp.status_code == 200, runs_resp.text
        matched_run = next(item for item in runs_resp.json() if item["run_id"] == amb_run.id)
        assert matched_run["task_list"] is not None
        assert matched_run["task_list"]["revision"] == 2
        assert [i["status"] for i in matched_run["task_list"]["items"]] == ["completed", "in_progress"]

        # Post-LLM TOCTOU 检查：若在派发前已有更新的人类发言，dispatch_ambient_space_targets 必须中止返回 []
        async with env.sessions() as db:
            await db.execute(update(CollabSpace).where(CollabSpace.id == space_id).values(auto_respond_mode="mention_only"))
            await db.commit()
        m_old = await client.post(
            f"/api/v2/spaces/{space_id}/messages",
            headers={**alice_h, "Idempotency-Key": str(uuid4())},
            json={"content": "旧问题：先帮我看下方案A"},
        )
        m_new = await client.post(
            f"/api/v2/spaces/{space_id}/messages",
            headers={**alice_h, "Idempotency-Key": str(uuid4())},
            json={"content": "等下，改成方案B再看"},
        )
        assert m_old.status_code == 201 and m_new.status_code == 201
        async with env.sessions() as db:
            await db.execute(update(CollabSpace).where(CollabSpace.id == space_id).values(auto_respond_mode="smart_assist"))
            await db.commit()

        async with env.sessions() as db:
            old_msg = await db.get(CollabMessage, m_old.json()["message"]["id"])
            assert old_msg is not None
            assert await prepare_ambient_space_routing_context(db, space_id, int(old_msg.seq)) is None
