# -*- coding: utf-8 -*-
"""子代理全过程透视、工具脱敏预览、运行中引导投影与子代理线程只读/交互接口测试。"""

from datetime import timedelta
import json
from pathlib import Path
from uuid import uuid4

from langchain_core.messages import AIMessage
import pytest

from app.core.enums.artifact import ArtifactOrigin, ArtifactState
from app.core.enums.common import UserRole
from app.core.enums.run import InterruptKind, RunCallKind, RunEventType, RunState, RunTriggerSource
from app.models.artifact import Artifact
from app.models.base import shanghai_now
from app.models.provider import ModelCatalog
from app.models.run import AgentRun, AgentRunEvent
from app.services.harness.engine import execute_text_run
from app.services.runs.events import append_reasoning_delta, append_text_delta, append_tool_event
from app.services.runs.lifecycle import claim_run, complete_run, create_run, enqueue_run_steering
from app.services.runs.streaming.ag_ui import RunProjection
from app.services.sessions.delegation import (
    make_read_delivery_tool,
    make_send_message_to_subagent_tool,
    provide_session_subagent_context,
)
from app.services.tools.execution import (
    build_tool_event_preview,
    extract_stored_result_artifact_id,
    summarize_tool_call_activity,
)
from app.services.tools.registry import ToolContext
from tests.support.ag_ui import validate_frames
from tests.support.models import ResilientScriptedChatModel, seed_model
from tests.support.v2 import TestUserSpec, v2_test_env

_USERS = (
    TestUserSpec(id=1, username="sub-admin", role=UserRole.ADMIN),
    TestUserSpec(id=2, username="sub-owner", role=UserRole.USER),
    TestUserSpec(id=3, username="sub-other", role=UserRole.USER),
)


def _seed_model(db) -> None:
    seed_model(
        db,
        model_id=1,
        provider_id=1,
        provider_name="openai-local",
        external_id="qwen3:8b",
        display_name="Primary Chat",
        creator_id=1,
    )


def _env(tmp_path: Path):
    return v2_test_env(
        tmp_path,
        db_name="subagent-threads.db",
        users=_USERS,
        seed=_seed_model,
        seed_default_agent=True,
    )


def test_tool_preview_redaction_truncation_and_human_summary() -> None:
    preview, truncated = build_tool_event_preview(
        {"path": "/workspace/report.md", "api_key": "sk-secret-123", "Authorization": "Bearer abc.def"},
    )
    assert preview is not None and not truncated
    assert "sk-secret-123" not in preview
    assert "abc.def" not in preview
    assert "[已脱敏]" in preview

    long_preview, long_truncated = build_tool_event_preview("x" * 6000, max_chars=200)
    assert long_preview is not None and len(long_preview) == 200 and long_truncated is True

    aid = str(uuid4())
    assert extract_stored_result_artifact_id(f'{{"delivery":"stored","artifact_id":"{aid}"}}') == aid
    assert extract_stored_result_artifact_id('{"delivery":"inline","text":"ok"}') is None

    assert summarize_tool_call_activity("read_workspace_file", "读取文件", {"path": "/workspace/q4.xlsx"}) == "读取文件 q4.xlsx"
    assert summarize_tool_call_activity("execute_bash", "运行命令", {"command": "pytest -q\necho done"}) == "执行命令「pytest -q」"
    assert summarize_tool_call_activity(
        "delegate_to_agent",
        "委派子代理",
        {"tasks": [{"task": "核查违约金"}, {"task": "整理风险表"}]},
    ) == "委派 2 个子代理：核查违约金、整理风险表"


def test_ag_ui_projection_tool_previews_and_steering_across_interrupt() -> None:
    base = shanghai_now(naive=True)
    run = AgentRun(id=str(uuid4()), owner_id=1, session_id="s-1", thread_id="t-1", state=RunState.RUNNING)
    proj = RunProjection(run)
    call_id = str(uuid4())
    art_id = str(uuid4())
    frames: list[dict] = []

    events = [
        AgentRunEvent(run_id=run.id, sequence=1, event_type=RunEventType.STATE, state=RunState.RUNNING, create_time=base),
        AgentRunEvent(
            run_id=run.id,
            sequence=2,
            event_type=RunEventType.TOOL_STARTED,
            state=RunState.RUNNING,
            tool_call_id=call_id,
            tool_name="read_workspace_file",
            details={
                "version": 1,
                "call_kind": RunCallKind.TOOL.value,
                "display_name": "读取工作区文件",
                "action_summary": "读取文件 contract.md",
                "input_preview": '{"path": "/workspace/contract.md"}',
            },
            create_time=base + timedelta(seconds=1),
        ),
        AgentRunEvent(
            run_id=run.id,
            sequence=3,
            event_type=RunEventType.TOOL_COMPLETED,
            state=RunState.RUNNING,
            tool_call_id=call_id,
            tool_name="read_workspace_file",
            details={
                "version": 1,
                "call_kind": RunCallKind.TOOL.value,
                "display_name": "读取工作区文件",
                "action_summary": "读取文件 contract.md",
                "output_preview": "第 8 条 违约金上限 20%",
                "output_truncated": True,
                "result_artifact_id": art_id,
            },
            create_time=base + timedelta(seconds=2),
        ),
        AgentRunEvent(
            run_id=run.id,
            sequence=4,
            event_type=RunEventType.USER_STEERING,
            state=RunState.RUNNING,
            content="请同时核对第 12 条管辖法院",
            details={"version": 1, "steering_id": "steer-live-1", "created_at": "2026-12-11T21:00:00+08:00"},
            create_time=base + timedelta(seconds=3),
        ),
        AgentRunEvent(
            run_id=run.id,
            sequence=5,
            event_type=RunEventType.STATE,
            state=RunState.INTERRUPTED,
            details={"kind": InterruptKind.USER_QUESTION.value, "interrupt_id": "int-1", "question": {"question": "确认范围"}},
            create_time=base + timedelta(seconds=4),
        ),
        # 中断态收到的 steering 必须延后到下一次 RUN_STARTED 后再发出，确保 AG-UI 协议帧合法
        AgentRunEvent(
            run_id=run.id,
            sequence=6,
            event_type=RunEventType.USER_STEERING,
            state=RunState.INTERRUPTED,
            content="顺便检查签署日期",
            details={"version": 1, "steering_id": "steer-paused-2", "created_at": "2026-12-11T21:01:00+08:00"},
            create_time=base + timedelta(seconds=5),
        ),
        AgentRunEvent(
            run_id=run.id,
            sequence=7,
            event_type=RunEventType.STATE,
            state=RunState.RUNNING,
            create_time=base + timedelta(seconds=6),
        ),
    ]
    for ev in events:
        frames.extend(proj.feed(ev))

    validated = validate_frames(frames)
    call_snaps = [e["content"] for e in validated if e["type"] == "ACTIVITY_SNAPSHOT" and e.get("activityType") == "y-point.call"]
    assert len(call_snaps) == 2
    assert call_snaps[-1]["actionSummary"] == "读取文件 contract.md"
    assert call_snaps[-1]["inputPreview"] == '{"path": "/workspace/contract.md"}'
    assert call_snaps[-1]["outputPreview"] == "第 8 条 违约金上限 20%"
    assert call_snaps[-1]["outputTruncated"] is True
    assert call_snaps[-1]["resultArtifactId"] == art_id

    steering_snaps = [e["content"] for e in validated if e["type"] == "ACTIVITY_SNAPSHOT" and e.get("activityType") == "y-point.steering"]
    assert [s["steeringId"] for s in steering_snaps] == ["steer-live-1", "steer-paused-2"]
    assert steering_snaps[0]["content"] == "请同时核对第 12 条管辖法院"
    assert steering_snaps[1]["content"] == "顺便检查签署日期"


@pytest.mark.anyio
async def test_subagent_threads_read_apis_and_steering_projection(tmp_path: Path) -> None:
    async with _env(tmp_path) as env:
        client = env.client
        owner_headers = env.auth("sub-owner")
        other_headers = env.auth("sub-other")

        created = await client.post("/api/v2/sessions", headers=owner_headers, json={"title": "多代理透视会话"})
        assert created.status_code == 201
        session_id = created.json()["id"]

        run_resp = await client.post(
            f"/api/v2/sessions/{session_id}/runs",
            headers={**owner_headers, "Idempotency-Key": str(uuid4())},
            json={"input_text": "请帮我审合同"},
        )
        assert run_resp.status_code == 201
        parent_run_id = run_resp.json()["id"]

        call_id = str(uuid4())
        async with env.sessions.begin() as db:
            child1 = await create_run(
                db,
                2,
                session_id=session_id,
                parent_run_id=parent_run_id,
                thread_id=None,
                display_name="合同条款核查",
                model_id=1,
                input_text="核查违约条款",
                request_key=f"sub-c1-{uuid4().hex[:8]}",
            )
            shared_thread_id = child1.thread_id
            child1 = await claim_run(db, child1.id)
            assert child1.lease_token is not None
            await append_reasoning_delta(db, child1.id, child1.lease_token, "先核对违约金上限比例。")
            await append_tool_event(
                db,
                child1.id,
                child1.lease_token,
                RunEventType.TOOL_STARTED,
                call_id,
                "read_workspace_file",
                call_kind=RunCallKind.TOOL,
                display_name="读取工作区文件",
                action_summary="读取文件 contract.md",
                input_preview='{"path": "/workspace/contract.md"}',
            )
            await append_tool_event(
                db,
                child1.id,
                child1.lease_token,
                RunEventType.TOOL_COMPLETED,
                call_id,
                "read_workspace_file",
                call_kind=RunCallKind.TOOL,
                display_name="读取工作区文件",
                action_summary="读取文件 contract.md",
                output_preview="违约金上限 20%",
            )
            await enqueue_run_steering(db, child1.id, 2, "补充核查争议解决条款")
            await append_text_delta(db, child1.id, child1.lease_token, "已核查违约金与争议解决条款。")
            await complete_run(db, child1.id, child1.lease_token, final_text="已核查违约金与争议解决条款。")

            child2 = await create_run(
                db,
                2,
                session_id=session_id,
                parent_run_id=parent_run_id,
                thread_id=shared_thread_id,
                trigger_source=RunTriggerSource.USER_DIRECT.value,
                display_name="合同条款核查",
                model_id=1,
                input_text="再看下不可抗力条款",
                request_key=f"sub-c2-{uuid4().hex[:8]}",
            )
            child2 = await claim_run(db, child2.id)
            assert child2.lease_token is not None
            await complete_run(db, child2.id, child2.lease_token, final_text="不可抗力条款合规。")

        # 1. 列表按 thread_id 聚合
        list_resp = await client.get(f"/api/v2/sessions/{session_id}/subagents", headers=owner_headers)
        assert list_resp.status_code == 200, list_resp.text
        threads = list_resp.json()
        assert len(threads) == 1
        assert threads[0]["thread_id"] == shared_thread_id
        assert threads[0]["turn_count"] == 2
        assert threads[0]["user_turn_count"] == 1
        assert threads[0]["latest_answer"] == "不可抗力条款合规。"

        # 2. 详情返回完整多轮历史与 AG-UI 事件帧（含思考、工具预览、实时补充）
        detail_resp = await client.get(f"/api/v2/sessions/{session_id}/subagents/{shared_thread_id}", headers=owner_headers)
        assert detail_resp.status_code == 200, detail_resp.text
        detail = detail_resp.json()
        assert detail["thread_id"] == shared_thread_id
        assert detail["main_run_active"] is True
        assert detail["can_send_message"] is False
        assert len(detail["turns"]) == 2
        t1 = detail["turns"][0]
        assert t1["trigger_source"] == "delegation"
        assert "违约金上限比例" in t1["reasoning_content"]
        t1_events = [frame["event"] for frame in t1["frames"]]
        assert any(e["type"] == "REASONING_MESSAGE_CONTENT" and "违约金上限比例" in e["delta"] for e in t1_events)
        assert any(
            e["type"] == "ACTIVITY_SNAPSHOT"
            and e.get("activityType") == "y-point.call"
            and e["content"].get("actionSummary") == "读取文件 contract.md"
            and e["content"].get("outputPreview") == "违约金上限 20%"
            for e in t1_events
        )
        assert any(
            e["type"] == "ACTIVITY_SNAPSHOT"
            and e.get("activityType") == "y-point.steering"
            and e["content"].get("content") == "补充核查争议解决条款"
            for e in t1_events
        )
        assert detail["turns"][1]["trigger_source"] == "user_direct"

        # 2.5 主对话消息列表按 thread_id 折叠子代理卡片，自动呈现最新结论而不重复展示多张卡片
        msgs_resp = await client.get(f"/api/v2/sessions/{session_id}/messages", headers=owner_headers)
        assert msgs_resp.status_code == 200, msgs_resp.text
        parent_assistant_msgs = [m for m in msgs_resp.json()["items"] if m["run_id"] == parent_run_id and m["role"] == "assistant"]
        if parent_assistant_msgs:
            folded_subs = parent_assistant_msgs[0]["subagents"]
            assert len(folded_subs) == 1
            assert folded_subs[0]["thread_id"] == shared_thread_id
            assert folded_subs[0]["answer"] == "不可抗力条款合规。"

        # 3. 非所有者隔离 404
        forbidden_list = await client.get(f"/api/v2/sessions/{session_id}/subagents", headers=other_headers)
        assert forbidden_list.status_code == 404
        forbidden_detail = await client.get(f"/api/v2/sessions/{session_id}/subagents/{shared_thread_id}", headers=other_headers)
        assert forbidden_detail.status_code == 404


@pytest.mark.anyio
async def test_user_direct_subagent_run_validation_idempotency_and_checkpoint_memory(tmp_path: Path) -> None:
    checkpoint = tmp_path / "checkpoints.db"
    async with _env(tmp_path) as env:
        client = env.client
        owner_headers = env.auth("sub-owner")

        created = await client.post("/api/v2/sessions", headers=owner_headers, json={"title": "子代理直连续聊"})
        assert created.status_code == 201
        session_id = created.json()["id"]

        main1_resp = await client.post(
            f"/api/v2/sessions/{session_id}/runs",
            headers={**owner_headers, "Idempotency-Key": str(uuid4())},
            json={"input_text": "请帮我审合同"},
        )
        assert main1_resp.status_code == 201
        main1_id = main1_resp.json()["id"]

        async with env.sessions.begin() as db:
            main1 = await claim_run(db, main1_id)
            assert main1.lease_token is not None
            child1 = await create_run(
                db,
                2,
                session_id=session_id,
                parent_run_id=main1_id,
                thread_id=None,
                display_name="合同条款核查",
                model_id=1,
                input_text="核查违约条款",
                request_key=f"sub-direct-c1-{uuid4().hex[:8]}",
            )
            shared_thread_id = child1.thread_id
            child1_id = child1.id

        # 先真实执行子代理第 1 轮，写入 LangGraph checkpoint 记忆
        turn1_model = ResilientScriptedChatModel(
            responses=[AIMessage(content="已核查违约金上限 20%。")],
            seen_messages=[],
        )
        ran1 = await execute_text_run(env.sessions, child1_id, turn1_model, checkpoint)
        assert ran1.state == RunState.COMPLETED, ran1.failure_code

        # 主控运行未结束时直接向子代理发消息应返回 409 BUSY
        busy_main = await client.post(
            f"/api/v2/sessions/{session_id}/subagents/{shared_thread_id}/runs",
            headers={**owner_headers, "Idempotency-Key": str(uuid4())},
            json={"input_text": "主控未结束时的追问"},
        )
        assert busy_main.status_code == 409

        # 结束主控第 1 轮
        async with env.sessions.begin() as db:
            await complete_run(db, main1_id, main1.lease_token, final_text="首轮汇总完成。")

        # 主控空闲后，用户直接向子代理发第 2 轮（校验幂等重放、幂等冲突与并发忙碌拦截）
        idem_key = str(uuid4())
        direct_resp = await client.post(
            f"/api/v2/sessions/{session_id}/subagents/{shared_thread_id}/runs",
            headers={**owner_headers, "Idempotency-Key": idem_key},
            json={"input_text": "再核对一下第 12 条管辖仲裁条款"},
        )
        assert direct_resp.status_code == 201, direct_resp.text
        direct_run = direct_resp.json()
        assert direct_run["thread_id"] == shared_thread_id
        assert direct_run["trigger_source"] == RunTriggerSource.USER_DIRECT.value

        replay = await client.post(
            f"/api/v2/sessions/{session_id}/subagents/{shared_thread_id}/runs",
            headers={**owner_headers, "Idempotency-Key": idem_key},
            json={"input_text": "再核对一下第 12 条管辖仲裁条款"},
        )
        assert replay.status_code == 201
        assert replay.json()["id"] == direct_run["id"]

        mismatch = await client.post(
            f"/api/v2/sessions/{session_id}/subagents/{shared_thread_id}/runs",
            headers={**owner_headers, "Idempotency-Key": idem_key},
            json={"input_text": "不同的请求内容"},
        )
        assert mismatch.status_code == 409

        busy_sub = await client.post(
            f"/api/v2/sessions/{session_id}/subagents/{shared_thread_id}/runs",
            headers={**owner_headers, "Idempotency-Key": str(uuid4())},
            json={"input_text": "重复并发追问"},
        )
        assert busy_sub.status_code == 409

        # 真实执行子代理第 2 轮，确认完整继承第 1 轮对话记忆
        turn2_model = ResilientScriptedChatModel(
            responses=[AIMessage(content="第 12 条约定了上海国际经济贸易仲裁委员会。")],
            seen_messages=[],
        )
        ran2 = await execute_text_run(env.sessions, direct_run["id"], turn2_model, checkpoint)
        assert ran2.state == RunState.COMPLETED, ran2.failure_code
        assert len(turn2_model.seen_messages) == 1
        seen_text = "\n".join(str(msg.content) for msg in turn2_model.seen_messages[0])
        assert "核查违约条款" in seen_text
        assert "已核查违约金上限 20%。" in seen_text
        assert "再核对一下第 12 条管辖仲裁条款" in seen_text


@pytest.mark.anyio
async def test_cross_turn_lead_send_message_and_read_delivery(tmp_path: Path) -> None:
    async with _env(tmp_path) as env:
        client = env.client
        owner_headers = env.auth("sub-owner")

        created = await client.post("/api/v2/sessions", headers=owner_headers, json={"title": "跨轮子代理复用"})
        assert created.status_code == 201
        session_id = created.json()["id"]

        main1_resp = await client.post(
            f"/api/v2/sessions/{session_id}/runs",
            headers={**owner_headers, "Idempotency-Key": str(uuid4())},
            json={"input_text": "第 1 轮审计"},
        )
        assert main1_resp.status_code == 201
        main1_id = main1_resp.json()["id"]

        async with env.sessions.begin() as db:
            main1 = await claim_run(db, main1_id)
            assert main1.lease_token is not None
            child1 = await create_run(
                db,
                2,
                session_id=session_id,
                parent_run_id=main1_id,
                thread_id=None,
                display_name="财务核查员",
                model_id=1,
                input_text="核查凭证",
                request_key=f"cross-c1-{uuid4().hex[:8]}",
            )
            child1_id = child1.id
            shared_thread_id = child1.thread_id
            child1 = await claim_run(db, child1_id)
            assert child1.lease_token is not None
            await complete_run(db, child1_id, child1.lease_token, final_text="初版审计结论：发现 2 处异常。")
            await complete_run(db, main1_id, main1.lease_token, final_text="首轮汇总完毕。")

        # 开启主控第 2 轮，验证跨父轮 read_delivery 与 send_message_to_subagent(thread_id=...)
        main2_resp = await client.post(
            f"/api/v2/sessions/{session_id}/runs",
            headers={**owner_headers, "Idempotency-Key": str(uuid4())},
            json={"input_text": "第 2 轮复核"},
        )
        assert main2_resp.status_code == 201
        main2_id = main2_resp.json()["id"]

        async with env.sessions.begin() as db:
            main2 = await claim_run(db, main2_id)
            assert main2.lease_token is not None
            main2_lease = main2.lease_token

        tool_ctx = ToolContext(
            sessions=env.sessions,
            run_id=main2_id,
            owner_id=2,
            lease_token=main2_lease,
        )
        read_delivery = make_read_delivery_tool(tool_ctx)
        send_message = make_send_message_to_subagent_tool(tool_ctx)

        delivered = await read_delivery.ainvoke({"run_id": child1_id})
        assert "初版审计结论：发现 2 处异常。" in delivered

        follow_up_raw = await send_message.ainvoke(
            {"thread_id": shared_thread_id, "message": "请进一步核查第 2 处异常的凭证", "wait": False}
        )
        follow_up = json.loads(follow_up_raw)
        assert follow_up["wait"] is False
        assert follow_up["state"] == RunState.QUEUED.value
        assert follow_up["thread_id"] == shared_thread_id
        assert follow_up["previous_run_id"] == child1_id

        async with env.sessions.begin() as db:
            from sqlalchemy import select
            from app.core.enums.common import MessageRole
            from app.models.run import AgentRunMessage

            rows = (
                await db.scalars(
                    select(AgentRun)
                    .where(AgentRun.session_id == session_id, AgentRun.thread_id == shared_thread_id)
                    .order_by(AgentRun.create_time.asc(), AgentRun.id.asc())
                )
            ).all()
            assert len(rows) == 2
            assert rows[1].parent_run_id == main2_id
            follow_msg = await db.scalar(
                select(AgentRunMessage.content).where(
                    AgentRunMessage.run_id == rows[1].id,
                    AgentRunMessage.role == MessageRole.USER,
                )
            )
            assert follow_msg == "请进一步核查第 2 处异常的凭证"


@pytest.mark.anyio
async def test_lead_run_auto_receives_session_subagent_context(tmp_path: Path) -> None:
    checkpoint = tmp_path / "checkpoints-context.db"
    async with _env(tmp_path) as env:
        client = env.client
        owner_headers = env.auth("sub-owner")

        created = await client.post("/api/v2/sessions", headers=owner_headers, json={"title": "主控自动感知子代理上下文"})
        assert created.status_code == 201
        session_id = created.json()["id"]

        main1_resp = await client.post(
            f"/api/v2/sessions/{session_id}/runs",
            headers={**owner_headers, "Idempotency-Key": str(uuid4())},
            json={"input_text": "请审核合同"},
        )
        assert main1_resp.status_code == 201
        main1_id = main1_resp.json()["id"]

        async with env.sessions.begin() as db:
            main1 = await claim_run(db, main1_id)
            assert main1.lease_token is not None
            child1 = await create_run(
                db,
                2,
                session_id=session_id,
                parent_run_id=main1_id,
                thread_id=None,
                display_name="法务专员",
                model_id=1,
                input_text="核查违约金",
                request_key=f"ctx-c1-{uuid4().hex[:8]}",
            )
            shared_thread_id = child1.thread_id
            child1 = await claim_run(db, child1.id)
            assert child1.lease_token is not None
            await complete_run(db, child1.id, child1.lease_token, final_text="违约金上限 20%。")

            child2 = await create_run(
                db,
                2,
                session_id=session_id,
                parent_run_id=main1_id,
                thread_id=shared_thread_id,
                trigger_source=RunTriggerSource.USER_DIRECT.value,
                display_name="法务专员",
                model_id=1,
                input_text="补充核查滞纳金",
                request_key=f"ctx-c2-{uuid4().hex[:8]}",
            )
            child2 = await claim_run(db, child2.id)
            assert child2.lease_token is not None
            await complete_run(db, child2.id, child2.lease_token, final_text="已确认滞纳金条款：按日万分之三计算。")

            long_middle = "详细条款逐条核对说明。" * 180
            child3_answer = f"综合核对背景。\n{long_middle}\n最终修订结论：违约金上限下调至 15%，滞纳金按日万分之三计算。"
            assert len(child3_answer) > 1800
            child3 = await create_run(
                db,
                2,
                session_id=session_id,
                parent_run_id=main1_id,
                thread_id=shared_thread_id,
                trigger_source=RunTriggerSource.USER_DIRECT.value,
                display_name="法务专员",
                model_id=1,
                input_text="把违约金上限下调到 15% 并输出修订稿",
                request_key=f"ctx-c3-{uuid4().hex[:8]}",
            )
            child3 = await claim_run(db, child3.id)
            assert child3.lease_token is not None
            await complete_run(db, child3.id, child3.lease_token, final_text=child3_answer)
            deliverable_id = str(uuid4())
            db.add(
                Artifact(
                    id=deliverable_id,
                    owner_id=2,
                    run_id=child3.id,
                    source=ArtifactOrigin.GENERATED,
                    state=ArtifactState.READY,
                    filename="revised_contract_review.md",
                    media_type="text/markdown",
                    byte_size=2048,
                    sha256="a" * 64,
                    storage_key=f"test/{deliverable_id}/revised_contract_review.md",
                    status=1,
                    is_deleted=0,
                )
            )
            await complete_run(db, main1_id, main1.lease_token, final_text="第 1 轮汇总完成。")

        main2_resp = await client.post(
            f"/api/v2/sessions/{session_id}/runs",
            headers={**owner_headers, "Idempotency-Key": str(uuid4())},
            json={"input_text": "继续整理最终合同评审结论。"},
        )
        assert main2_resp.status_code == 201
        main2_id = main2_resp.json()["id"]

        lead_model = ResilientScriptedChatModel(
            responses=[AIMessage(content="已结合法务专员最新修订结论完成汇总。")],
            seen_messages=[],
        )
        ran_main2 = await execute_text_run(env.sessions, main2_id, lead_model, checkpoint)
        assert ran_main2.state == RunState.COMPLETED, ran_main2.failure_code
        assert len(lead_model.seen_messages) == 1
        seen_text = "\n".join(str(msg.content) for msg in lead_model.seen_messages[0])
        assert "法务专员" in seen_text
        assert "新增用户直聊轮次=2" in seen_text
        assert "补充核查滞纳金" in seen_text
        assert "把违约金上限下调到 15% 并输出修订稿" in seen_text
        assert "最终修订结论：违约金上限下调至 15%，滞纳金按日万分之三计算。" in seen_text
        assert "revised_contract_review.md | text/markdown | 2.0 KB" in seen_text
        assert deliverable_id in seen_text

        # 主控第 3 轮前没有任何新增子代理直聊 -> 严格增量，返回空，杜绝重复注入污染主线程 checkpoint
        main3_resp = await client.post(
            f"/api/v2/sessions/{session_id}/runs",
            headers={**owner_headers, "Idempotency-Key": str(uuid4())},
            json={"input_text": "帮我把标题改得更正式一点"},
        )
        assert main3_resp.status_code == 201
        main3_id = main3_resp.json()["id"]
        async with env.sessions() as db:
            main3_row = await db.get(AgentRun, main3_id)
            assert main3_row is not None
            model_row = await db.get(ModelCatalog, 1)
            no_delta = await provide_session_subagent_context(db, main3_row, catalog_model=model_row, resume=False)
            assert no_delta == []


@pytest.mark.anyio
async def test_subagent_delta_context_folds_head_and_tail_when_over_budget(tmp_path: Path) -> None:
    async with _env(tmp_path) as env:
        client = env.client
        owner_headers = env.auth("sub-owner")

        created = await client.post("/api/v2/sessions", headers=owner_headers, json={"title": "超预算首尾折叠"})
        assert created.status_code == 201
        session_id = created.json()["id"]

        main1_resp = await client.post(
            f"/api/v2/sessions/{session_id}/runs",
            headers={**owner_headers, "Idempotency-Key": str(uuid4())},
            json={"input_text": "首轮分析"},
        )
        assert main1_resp.status_code == 201
        main1_id = main1_resp.json()["id"]

        async with env.sessions.begin() as db:
            main1 = await claim_run(db, main1_id)
            assert main1.lease_token is not None
            child1 = await create_run(
                db,
                2,
                session_id=session_id,
                parent_run_id=main1_id,
                thread_id=None,
                display_name="架构师",
                model_id=1,
                input_text="分析架构",
                request_key=f"fold-c1-{uuid4().hex[:8]}",
            )
            shared_thread_id = child1.thread_id
            child1 = await claim_run(db, child1.id)
            assert child1.lease_token is not None
            await complete_run(db, child1.id, child1.lease_token, final_text="初版架构分析。")

            huge_body = "中间详尽分析段落与数据明细。\n" * 1600
            oversized_answer = f"开头核心概述：系统需按事件驱动解耦。\n\n{huge_body}\n\n结尾最终拍板结论：优先落地三阶段灰度方案。"
            child2 = await create_run(
                db,
                2,
                session_id=session_id,
                parent_run_id=main1_id,
                thread_id=shared_thread_id,
                trigger_source=RunTriggerSource.USER_DIRECT.value,
                display_name="架构师",
                model_id=1,
                input_text="输出详尽架构评审报告",
                request_key=f"fold-c2-{uuid4().hex[:8]}",
            )
            child2_id = child2.id
            child2 = await claim_run(db, child2_id)
            assert child2.lease_token is not None
            await complete_run(db, child2_id, child2.lease_token, final_text=oversized_answer)
            await complete_run(db, main1_id, main1.lease_token, final_text="首轮完成。")

        main2_resp = await client.post(
            f"/api/v2/sessions/{session_id}/runs",
            headers={**owner_headers, "Idempotency-Key": str(uuid4())},
            json={"input_text": "基于架构师最新报告做决策"},
        )
        assert main2_resp.status_code == 201
        main2_id = main2_resp.json()["id"]

        async with env.sessions() as db:
            main2_row = await db.get(AgentRun, main2_id)
            assert main2_row is not None
            small_window_model = ModelCatalog(id=99, provider_id=1, external_id="small", display_name="Small", context_window=8192)
            contributions = await provide_session_subagent_context(
                db,
                main2_row,
                catalog_model=small_window_model,
                resume=False,
            )
            assert len(contributions) == 1
            doc = contributions[0].documents[0]
            assert doc.metadata["truncated"] is True
            assert "开头核心概述：系统需按事件驱动解耦。" in doc.content
            assert "结尾最终拍板结论：优先落地三阶段灰度方案。" in doc.content
            assert f'read_delivery(run_id="{child2_id}"' in doc.content
