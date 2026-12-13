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
    """验证常见短闲聊、纯确认语与无任务意图的 @真人 零 Token 直接跳过，含任务意图的发言放行。"""
    for chatter in ("收到", "好的！", "+1", "👍", "ok", "辛苦了", "哈哈哈", "嗯嗯"):
        assert should_skip_ambient_prefilter(chatter) is True
    assert should_skip_ambient_prefilter("@Bob 午饭去哪吃", mention_user_ids=[2]) is True

    for actionable in (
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
