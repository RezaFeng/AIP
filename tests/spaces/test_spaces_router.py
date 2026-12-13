# -*- coding: utf-8 -*-
"""协作空间千问式智能感知自动响应路由（0-token 闲聊预过滤、结构化路由与无锁防抖）测试。"""

from __future__ import annotations

from pathlib import Path
from uuid import uuid4

import pytest

from app.core.enums.common import UserRole
from app.services.spaces import router as space_router
from app.services.spaces.router import (
    AmbientRouteOut,
    AmbientTargetDecision,
    evaluate_ambient_space_routing,
    should_skip_ambient_prefilter,
)
from tests.support.v2 import TestUserSpec, v2_test_env

_USERS = (
    TestUserSpec(id=1, username="alice", role=UserRole.ADMIN, nickname="Alice"),
    TestUserSpec(id=2, username="bob", role=UserRole.USER, nickname="Bob"),
)


def test_ambient_prefilter_zero_token_chatter_skip():
    """验证基于协议结构与话轮邻接状态的 0-Token 预过滤：不依赖字数/动词表，不误杀 AI 提问后的短确认与附件消息。"""
    # 1) 真人间背靠背确认与纯表情/标点 -> 跳过
    for chatter in ("收到", "好的！", "+1", "👍", "？？？", "ok", "辛苦了", "哈哈哈", "嗯嗯"):
        assert should_skip_ambient_prefilter(chatter, prev_sender_type="user") is True

    # 2) 纯表情/标点即便上一条是 AI 发言也直接跳过
    assert should_skip_ambient_prefilter("👍", prev_sender_type="agent") is True
    assert should_skip_ambient_prefilter("？？？", prev_sender_type="agent") is True

    # 3) 上一条是 AI 发言时，短确认词（好的/可以/1）放行交由上下文路由器判断续接
    for confirm in ("好的", "可以", "行", "1", "ok"):
        assert should_skip_ambient_prefilter(confirm, prev_sender_type="agent") is False

    # 4) 携带附件时（未显式 @ 真人）绝不跳过
    assert should_skip_ambient_prefilter("好的", has_artifacts=True, prev_sender_type="user") is False

    # 5) 显式仅 @ 真人同事 -> 确定性锁定真人受话人，AI 不抢话（无论是否含问号或长短）
    assert should_skip_ambient_prefilter("@Bob 午饭去哪吃", mention_user_ids=[2]) is True
    assert should_skip_ambient_prefilter("@Bob 你今天下午为什么没来参加三楼周会？", mention_user_ids=[2]) is True

    # 6) 正常自然语言发言（无需命中任何固定动词白名单）放行
    for actionable in (
        "出个初版方案",
        "帮我总结一下刚才的华东负荷讨论",
        "这个告警怎么排查？",
        "请生成今天的保电日报",
        "对比一下两份预算表差异",
    ):
        assert should_skip_ambient_prefilter(actionable) is False


@pytest.mark.anyio
async def test_ambient_router_config_structured_dispatch_and_debounce(tmp_path: Path, monkeypatch: pytest.MonkeyPatch):
    """验证 auto_respond_mode / router_prompt / router_model_id 配置、结构化路由决策与 1.5s 防抖合并。"""
    async with v2_test_env(
        tmp_path,
        db_name="spaces-ambient-router.db",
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
                json={"name": "负荷分析专家", "system_prompt": "你是负荷专家", "default_model_id": 1, "visibility": "public"},
            )
        ).json()["id"]

        created = await client.post(
            "/api/v2/spaces",
            headers=alice_h,
            json={
                "title": "智能感知路由测试群",
                "default_model_id": 1,
                "auto_respond_mode": "smart_assist",
                "router_prompt": "涉及负荷预测时优先路由给负荷分析专家",
                "router_model_id": 1,
                "member_user_ids": [2],
                "agents": [{"agent_id": spec_id}],
            },
        )
        assert created.status_code == 201, created.text
        space_data = created.json()
        space_id = space_data["id"]
        assert space_data["auto_respond_mode"] == "smart_assist"
        assert space_data["router_prompt"] == "涉及负荷预测时优先路由给负荷分析专家"
        assert space_data["router_model_id"] == 1

        # 禁用后台自动任务调度以避免测试内产生悬空后台任务，改为显式调用 evaluate_ambient_space_routing
        monkeypatch.setattr(space_router, "schedule_ambient_space_routing", lambda *a, **kw: None)

        msg_resp = await client.post(
            f"/api/v2/spaces/{space_id}/messages",
            headers={**alice_h, "Idempotency-Key": str(uuid4())},
            json={"content": "大家看下明天的华东负荷预测需要怎么调整？"},
        )
        assert msg_resp.status_code == 201, msg_resp.text
        msg_seq = msg_resp.json()["message"]["seq"]

        # 1) 高置信度结构化决策路由给负荷分析专家 -> 调用 dispatch_fn 派发
        dispatched_calls: list[tuple[int | None, str | None]] = []

        async def _fake_dispatch(db, space, trigger_msg, targets):
            for decision in targets:
                dispatched_calls.append((decision.agent_id, decision.topic_title))
            return []

        async with env.sessions() as db:
            await evaluate_ambient_space_routing(
                db,
                space_id,
                trigger_seq=msg_seq,
                dispatch_fn=_fake_dispatch,
                decision_override=AmbientRouteOut(
                    should_respond=True,
                    confidence=0.92,
                    reason="明确涉及负荷预测分析",
                    targets=[
                        AmbientTargetDecision(
                            kind="specialist",
                            agent_id=spec_id,
                            topic_title="华东负荷预测调整",
                        )
                    ],
                ),
            )
        assert dispatched_calls == [(spec_id, "华东负荷预测调整")]

        # 2) 低置信度决策 (< 0.75) -> 自动抑制不介入
        dispatched_calls.clear()
        async with env.sessions() as db:
            await evaluate_ambient_space_routing(
                db,
                space_id,
                trigger_seq=msg_seq,
                dispatch_fn=_fake_dispatch,
                decision_override=AmbientRouteOut(
                    should_respond=True,
                    confidence=0.4,
                    reason="置信度不足",
                    targets=[AmbientTargetDecision(kind="space_assistant")],
                ),
            )
        assert dispatched_calls == []

        # 3) 验证无锁防抖语义：发送更新的人类消息 msg2 后，旧 seq 评估自动安静退出，仅最新 seq 触发派发
        msg2 = await client.post(
            f"/api/v2/spaces/{space_id}/messages",
            headers={**alice_h, "Idempotency-Key": str(uuid4())},
            json={"content": "顺便补充一下晚高峰预测"},
        )
        assert msg2.status_code == 201, msg2.text
        msg2_seq = msg2.json()["message"]["seq"]
        dispatched_calls.clear()
        async with env.sessions() as db:
            stale = await evaluate_ambient_space_routing(
                db,
                space_id,
                trigger_seq=msg_seq,
                dispatch_fn=_fake_dispatch,
                decision_override=AmbientRouteOut(
                    should_respond=True,
                    confidence=0.95,
                    reason="stale",
                    targets=[AmbientTargetDecision(kind="space_assistant", topic_title="旧消息")],
                ),
            )
            fresh = await evaluate_ambient_space_routing(
                db,
                space_id,
                trigger_seq=msg2_seq,
                dispatch_fn=_fake_dispatch,
                decision_override=AmbientRouteOut(
                    should_respond=True,
                    confidence=0.95,
                    reason="fresh",
                    targets=[AmbientTargetDecision(kind="space_assistant", topic_title="最新消息")],
                ),
            )
        assert stale == []
        assert fresh == []
        assert dispatched_calls == [(None, "最新消息")]

        # 4) 切换为 mention_only 后 -> 立即跳过，不派发
        dispatched_calls.clear()
        upd = await client.post(
            f"/api/v2/spaces/{space_id}/update",
            headers={**alice_h, "If-Match": created.headers["etag"]},
            json={"auto_respond_mode": "mention_only"},
        )
        assert upd.status_code == 200, upd.text
        assert upd.json()["auto_respond_mode"] == "mention_only"
        async with env.sessions() as db:
            runs_skipped = await evaluate_ambient_space_routing(
                db,
                space_id,
                trigger_seq=msg2_seq,
                dispatch_fn=_fake_dispatch,
                decision_override=AmbientRouteOut(
                    should_respond=True,
                    confidence=0.99,
                    reason="test",
                    targets=[AmbientTargetDecision(kind="space_assistant")],
                ),
            )
        assert runs_skipped == []
        assert dispatched_calls == []


@pytest.mark.anyio
async def test_router_uses_disabled_thinking_mode_and_per_turn_thinking_override(tmp_path: Path, monkeypatch: pytest.MonkeyPatch):
    """验证路由器真实路径以 ModelThinkingMode.DISABLED 调用，且群聊/个人会话支持单轮 thinking_mode 覆盖而默认保持 auto。"""
    from pydantic_ai.models.test import TestModel
    from sqlalchemy import select

    from app.core.enums.model import ModelThinkingMode
    from app.models.run import AgentRun

    async with v2_test_env(
        tmp_path,
        db_name="spaces-router-thinking.db",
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
                json={"name": "产品经理", "system_prompt": "擅长产品设计", "default_model_id": 1, "visibility": "public"},
            )
        ).json()["id"]

        created = await client.post(
            "/api/v2/spaces",
            headers=alice_h,
            json={
                "title": "思考模式验证群",
                "default_model_id": 1,
                "auto_respond_mode": "smart_assist",
                "router_model_id": 1,
                "member_user_ids": [2],
                "agents": [{"agent_id": spec_id}],
            },
        )
        assert created.status_code == 201, created.text
        space_id = created.json()["id"]
        assert created.json()["router_thinking_mode"] == "disabled"

        monkeypatch.setattr(space_router, "schedule_ambient_space_routing", lambda *a, **kw: None)

        # 1) 验证 evaluate_ambient_space_routing 不传 decision_override 时，真实经过 build_chat_model 且使用 ModelThinkingMode.DISABLED
        captured_thinking_modes: list[object] = []

        def _fake_build_chat_model(*args, **kwargs):
            captured_thinking_modes.append(kwargs.get("thinking_mode"))
            return TestModel(
                custom_output_args={
                    "should_respond": True,
                    "confidence": 0.88,
                    "reason": "命中产品设计需求",
                    "targets": [
                        {
                            "kind": "specialist",
                            "agent_id": spec_id,
                            "session_action": "new",
                            "session_id": None,
                            "topic_title": "产品设计咨询",
                        }
                    ],
                }
            )

        monkeypatch.setattr(space_router, "build_chat_model", _fake_build_chat_model)

        msg_unmentioned = await client.post(
            f"/api/v2/spaces/{space_id}/messages",
            headers={**alice_h, "Idempotency-Key": str(uuid4())},
            json={"content": "谁会设计产品的？"},
        )
        assert msg_unmentioned.status_code == 201, msg_unmentioned.text
        unmentioned_seq = msg_unmentioned.json()["message"]["seq"]

        dispatched: list[int | None] = []

        async def _capture_dispatch(db, space, trigger_msg, targets):
            dispatched.extend(t.agent_id for t in targets)
            return []

        async with env.sessions() as db:
            await evaluate_ambient_space_routing(
                db,
                space_id,
                trigger_seq=unmentioned_seq,
                dispatch_fn=_capture_dispatch,
            )
        assert captured_thinking_modes == [ModelThinkingMode.DISABLED]
        assert dispatched == [spec_id]

        # 1b) 更新空间 router_thinking_mode 为 low 后，路由器使用新强度档位
        upd_router = await client.post(
            f"/api/v2/spaces/{space_id}/update",
            headers={**alice_h, "If-Match": created.headers["etag"]},
            json={"router_thinking_mode": "low"},
        )
        assert upd_router.status_code == 200, upd_router.text
        assert upd_router.json()["router_thinking_mode"] == "low"

        msg_unmentioned_2 = await client.post(
            f"/api/v2/spaces/{space_id}/messages",
            headers={**alice_h, "Idempotency-Key": str(uuid4())},
            json={"content": "再帮我评估一下产品路线图"},
        )
        assert msg_unmentioned_2.status_code == 201, msg_unmentioned_2.text
        async with env.sessions() as db:
            await evaluate_ambient_space_routing(
                db,
                space_id,
                trigger_seq=msg_unmentioned_2.json()["message"]["seq"],
                dispatch_fn=_capture_dispatch,
            )
        assert captured_thinking_modes[-1] == ModelThinkingMode.LOW

        # 2) 群聊显式 @：省略 thinking_mode 保持 auto；显式传 high 时覆盖该次 Run
        msg_default = await client.post(
            f"/api/v2/spaces/{space_id}/messages",
            headers={**alice_h, "Idempotency-Key": str(uuid4())},
            json={"content": "@群助手 你会啥", "mention_space_assistant": True},
        )
        assert msg_default.status_code == 201, msg_default.text
        run_default_id = msg_default.json()["runs"][0]["run_id"]

        msg_high = await client.post(
            f"/api/v2/spaces/{space_id}/messages",
            headers={**alice_h, "Idempotency-Key": str(uuid4())},
            json={"content": "@产品经理 详细评估竞品", "mention_agent_ids": [spec_id], "thinking_mode": "high"},
        )
        assert msg_high.status_code == 201, msg_high.text
        run_high_id = msg_high.json()["runs"][0]["run_id"]

        # 3) 个人对话提交：支持单轮 thinking_mode 覆盖，省略时默认跟随 Agent（auto）
        sess_resp = await client.post("/api/v2/sessions", headers=alice_h, json={"title": "单聊思考测试"})
        assert sess_resp.status_code == 201, sess_resp.text
        sess_id = sess_resp.json()["id"]

        run_low_resp = await client.post(
            f"/api/v2/sessions/{sess_id}/runs",
            headers={**alice_h, "Idempotency-Key": str(uuid4())},
            json={"input_text": "简要总结", "thinking_mode": "low"},
        )
        assert run_low_resp.status_code == 201, run_low_resp.text
        run_low_id = run_low_resp.json()["id"]

        async with env.sessions() as db:
            runs = {
                r.id: r.agent_thinking_mode
                for r in (await db.scalars(select(AgentRun).where(AgentRun.id.in_([run_default_id, run_high_id, run_low_id])))).all()
            }
        assert runs[run_default_id] == ModelThinkingMode.AUTO.value
        assert runs[run_high_id] == ModelThinkingMode.HIGH.value
        assert runs[run_low_id] == ModelThinkingMode.LOW.value


@pytest.mark.anyio
async def test_quote_reply_to_agent_continues_session_and_post_agent_ack_reaches_router(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
):
    """验证引用回复 AI 消息自动续接原话题（带 @真人 时不劫持），且 AI 发言后的“好的”不被预筛误杀。"""
    from pydantic_ai.models.test import TestModel

    from app.core.enums.space import SpaceSenderType
    from app.models.space import CollabMessage
    from app.services.sessions.service import create_space_topic_session
    from app.services.spaces.service import allocate_space_seq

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
                json={"name": "产品经理", "system_prompt": "擅长产品设计", "default_model_id": 1, "visibility": "public"},
            )
        ).json()["id"]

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

        from app.services.spaces import timeline as space_timeline

        scheduled_seqs: list[int] = []
        monkeypatch.setattr(
            space_router,
            "schedule_ambient_space_routing",
            lambda _sid, seq, **kw: scheduled_seqs.append(seq),
        )
        monkeypatch.setattr(
            space_timeline,
            "schedule_ambient_space_routing",
            lambda _sid, seq, **kw: scheduled_seqs.append(seq),
        )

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
        assert scheduled_seqs == []

        # 2) 引用 AI 消息但显式 @ 真人同事 -> 不唤醒 AI，也不走智能感知抢话
        reply_to_human = await client.post(
            f"/api/v2/spaces/{space_id}/messages",
            headers={**alice_h, "Idempotency-Key": str(uuid4())},
            json={"content": "@Bob 这版方案你审核一下", "reply_to_seq": ai_seq, "mention_user_ids": [2]},
        )
        assert reply_to_human.status_code == 201, reply_to_human.text
        assert reply_to_human.json()["runs"] == []
        assert scheduled_seqs == []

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
        assert scheduled_seqs == [ack_seq]

        # 验证 evaluate_ambient_space_routing 不拦截该条“好的”并成功派发
        monkeypatch.setattr(
            space_router,
            "build_chat_model",
            lambda *a, **kw: TestModel(
                custom_output_args={
                    "should_respond": True,
                    "confidence": 0.91,
                    "reason": "用户确认了群助手上一轮的提议",
                    "targets": [
                        {
                            "kind": "space_assistant",
                            "agent_id": None,
                            "session_action": "new",
                            "session_id": None,
                            "topic_title": "生成需求清单",
                        }
                    ],
                }
            ),
        )
        dispatched_targets: list[str] = []

        async def _capture(db, space, trigger_msg, targets):
            dispatched_targets.extend(t.kind for t in targets)
            return []

        async with env.sessions() as db:
            await evaluate_ambient_space_routing(
                db,
                space_id,
                trigger_seq=ack_seq,
                dispatch_fn=_capture,
            )
        assert dispatched_targets == ["space_assistant"]


@pytest.mark.anyio
async def test_space_blackboard_snapshot_exposes_delegation_cards_inflight_progress_files_and_peer_context(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
):
    """验证单一真相源派生共享黑板：委派名片、在途任务进度、共享成果文件、路由提示注入与同伴运行上下文感知。"""
    from pydantic_ai.messages import ModelResponse, ToolCallPart
    from pydantic_ai.models.function import AgentInfo, FunctionModel

    from app.core.enums.space import SpaceFileSource
    from app.models.run import AgentRun
    from app.services.runs.hooks import iter_run_context_providers
    from app.services.spaces.files import archive_artifact_to_space
    from app.services.spaces.router import build_space_blackboard_snapshot, derive_space_topic_title
    from app.services.spaces.timeline import dispatch_ambient_space_targets
    from app.services.worker.queue import DatabaseRunQueue

    assert derive_space_topic_title("@产品经理 帮我设计一个todolist", "产品经理") == "帮我设计一个todolist"

    async with v2_test_env(
        tmp_path,
        db_name="spaces-blackboard.db",
        users=_USERS,
        seed_default_model=True,
        seed_default_agent=True,
    ) as env:
        client = env.client
        alice_h = env.auth("alice")

        spec_resp = await client.post(
            "/api/v2/agents",
            headers=alice_h,
            json={
                "name": "产品经理",
                "description": "负责需求分析与产品原型",
                "system_prompt": "擅长产品设计",
                "default_model_id": 1,
                "visibility": "public",
                "delegation_card": {
                    "delegation_mode": "auto_routable",
                    "when_to_use": "PRD撰写、产品功能设计",
                    "non_goals": "后端数据库运维",
                    "output_contract": "输出结构化PRD文档",
                },
            },
        )
        assert spec_resp.status_code == 201, spec_resp.text
        spec_id = spec_resp.json()["id"]

        created = await client.post(
            "/api/v2/spaces",
            headers=alice_h,
            json={
                "title": "黑板感知测试群",
                "default_model_id": 1,
                "auto_respond_mode": "smart_assist",
                "router_model_id": 1,
                "member_user_ids": [2],
                "agents": [{"agent_id": spec_id}],
            },
        )
        assert created.status_code == 201, created.text
        space_id = created.json()["id"]

        from app.services.spaces import timeline as space_timeline

        monkeypatch.setattr(space_router, "schedule_ambient_space_routing", lambda *a, **kw: None)
        monkeypatch.setattr(space_timeline, "schedule_ambient_space_routing", lambda *a, **kw: None)

        # 1) 写入共享成果文件，并启动一个正在运行的「产品经理」任务（带 task_list 进度）
        async with env.sessions() as db:
            await archive_artifact_to_space(
                db,
                space_id=space_id,
                artifact_id=str(uuid4()),
                filename="roadmap_v1.md",
                media_type="text/markdown",
                byte_size=1024,
                source_type=SpaceFileSource.AGENT_GENERATED,
                producer_agent_id=spec_id,
            )
            await db.commit()

        send_pm = await client.post(
            f"/api/v2/spaces/{space_id}/messages",
            headers={**alice_h, "Idempotency-Key": str(uuid4())},
            json={"content": "@产品经理 撰写Todolist产品PRD", "mention_agent_ids": [spec_id]},
        )
        assert send_pm.status_code == 201, send_pm.text
        pm_run_info = send_pm.json()["runs"][0]
        pm_run_id = pm_run_info["run_id"]
        pm_session_id = pm_run_info["session_id"]

        queue = DatabaseRunQueue(env.sessions)
        claimed = await queue.claim_batch(4, include_approved=True)
        assert [c.run.id for c in claimed] == [pm_run_id]

        async with env.sessions() as db:
            r1 = await db.get(AgentRun, pm_run_id)
            assert r1 is not None
            r1.task_list = {
                "version": 1,
                "revision": 1,
                "items": [
                    {"id": "1", "title": "梳理用户画像", "status": "completed"},
                    {"id": "2", "title": "撰写核心PRD", "status": "in_progress"},
                ],
            }
            await db.commit()

        # 2) 验证 build_space_blackboard_snapshot 完整投影委派卡、在途进度与桌面成果文件
        async with env.sessions() as db:
            snap = await build_space_blackboard_snapshot(db, space_id)
        roster_text = "\n".join(snap.roster_lines)
        topic_text = "\n".join(snap.topic_lines)
        file_text = "\n".join(snap.deliverable_lines)
        assert "适用场景=PRD撰写、产品功能设计" in roster_text
        assert "非职责=后端数据库运维" in roster_text
        assert "list_space_tasks" in roster_text
        assert pm_session_id in topic_text
        assert "running" in topic_text
        assert "进度 1/2（当前：撰写核心PRD）" in topic_text
        assert "roadmap_v1.md (v1, 来源=产品经理)" in file_text

        # 3) 验证 evaluate_ambient_space_routing 将四大黑板段送给路由器，并支持补充在途话题排队续接而非撞车新开
        supp_msg = await client.post(
            f"/api/v2/spaces/{space_id}/messages",
            headers={**alice_h, "Idempotency-Key": str(uuid4())},
            json={"content": "顺便把子任务功能也写进这份PRD里"},
        )
        assert supp_msg.status_code == 201, supp_msg.text
        supp_seq = supp_msg.json()["message"]["seq"]

        captured_prompts: list[str] = []

        def _router_fn(messages, info: AgentInfo) -> ModelResponse:
            for msg in messages:
                for pt in getattr(msg, "parts", ()):
                    if hasattr(pt, "content") and isinstance(pt.content, str):
                        captured_prompts.append(pt.content)
            out_tool = info.output_tools[0].name if info.output_tools else "final_result"
            return ModelResponse(
                parts=[
                    ToolCallPart(
                        tool_name=out_tool,
                        args={
                            "should_respond": True,
                            "confidence": 0.92,
                            "reason": "补充正在进行的 PRD 话题要求，排队续接同一会话",
                            "targets": [
                                {
                                    "kind": "specialist",
                                    "agent_id": spec_id,
                                    "session_action": "continue",
                                    "session_id": pm_session_id,
                                    "topic_title": "",
                                }
                            ],
                        },
                    )
                ]
            )

        monkeypatch.setattr(space_router, "build_chat_model", lambda *a, **kw: FunctionModel(_router_fn))

        async with env.sessions() as db:
            spawned = await evaluate_ambient_space_routing(
                db,
                space_id,
                trigger_seq=supp_seq,
                dispatch_fn=dispatch_ambient_space_targets,
            )
        assert len(spawned) == 1
        assert spawned[0].session_id == pm_session_id
        joined_prompt = "\n".join(captured_prompts)
        assert "【共享黑板 · 入驻智能体与职责卡】" in joined_prompt
        assert "【共享黑板 · 开放话题与在途任务实时看板】" in joined_prompt
        assert "【共享黑板 · 桌面最新共享文件成果】" in joined_prompt
        assert "进度 1/2（当前：撰写核心PRD）" in joined_prompt

        # 4) 验证同伴运行（群助手）被唤醒时，_space_run_context_provider 自动注入空间其他在途任务看板（不含自身）
        ask_assistant = await client.post(
            f"/api/v2/spaces/{space_id}/messages",
            headers={**alice_h, "Idempotency-Key": str(uuid4())},
            json={"content": "@群助手 现在产品经理做到哪了", "mention_space_assistant": True},
        )
        assert ask_assistant.status_code == 201, ask_assistant.text
        assistant_run_id = ask_assistant.json()["runs"][0]["run_id"]

        async with env.sessions() as db:
            run_2 = await db.get(AgentRun, assistant_run_id)
            assert run_2 is not None
            contribs = []
            for provider in iter_run_context_providers():
                contribs.extend(await provider(db, run_2, catalog_model=None, resume=False))
            all_docs = [doc for c in contribs for doc in c.documents]
            bb_doc = next(d for d in all_docs if d.source == "collab_space_blackboard_tasks")
            assert pm_run_id in bb_doc.content
            assert "进度 1/2（当前：撰写核心PRD）" in bb_doc.content
            assert assistant_run_id not in bb_doc.content
