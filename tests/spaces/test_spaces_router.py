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
