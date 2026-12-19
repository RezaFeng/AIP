# -*- coding: utf-8 -*-
"""子代理全过程透视、工具脱敏预览、标准 AG-UI 1.0 帧、直聊续接与 >16k 无损增量上下文测试。"""

import json
from pathlib import Path
from uuid import uuid4

from ag_ui.core import EventType
import pytest
from sqlalchemy import select

from app.core.enums.agent import AgentWorkspaceMode
from app.core.enums.artifact import ArtifactOrigin, ArtifactState, ArtifactVisibility
from app.core.enums.common import MessageRole, UserRole
from app.core.enums.run import RunState, RunTriggerSource
from app.core.settings import ArtifactStorageSettings
from app.models.artifact import Artifact
from app.models.provider import ModelCatalog
from app.models.run import AgentRun, AgentRunMessage
from app.services.artifacts.blob import read_blob
from app.services.runtime.execution import execute_text_run
from app.services.runtime.attempts import append_ag_ui_events
from app.services.runtime.attempts import claim_run
from app.services.runtime.finalization import complete_run
from app.services.runtime.lifecycle import (
    create_run,
    enqueue_run_steering,
    attempt_from_run,
)
from app.services.sessions.delegation import (
    DELIVERY_INLINE_MAX_CHARS,
    make_send_message_to_subagent_tool,
    provide_session_subagent_context,
    set_delegation_artifact_settings,
)
from app.services.tools.definitions import build_tool_event_preview, summarize_tool_call_activity
from app.services.tools.bindings import ToolContext
from tests.support.ag_ui import validate_frames
from tests.support.models import ScriptedChatModel, ai_text, extract_all_text, invoke_tool
from tests.sessions._helpers import session_test_env
from tests.support.v2 import TestUserSpec

_USERS = (
    TestUserSpec(id=1, username="sub-admin", role=UserRole.ADMIN),
    TestUserSpec(id=2, username="sub-owner", role=UserRole.USER),
    TestUserSpec(id=3, username="sub-other", role=UserRole.USER),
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

    assert summarize_tool_call_activity("read_file", "读取文件", {"path": "/workspace/q4.xlsx"}) == "读取文件 q4.xlsx"
    assert summarize_tool_call_activity("run_command", "运行命令", {"command": "pytest -q\necho done"}) == "执行命令「pytest -q」"
    assert summarize_tool_call_activity(
        "delegate_to_agent",
        "委派子代理",
        {"tasks": [{"task": "核查违约金"}, {"task": "整理风险表"}]},
    ) == "委派 2 个子代理：核查违约金、整理风险表"


@pytest.mark.anyio
async def test_subagent_threads_read_apis_and_ag_ui_1_0_frames(tmp_path: Path) -> None:
    async with session_test_env(tmp_path, _USERS) as env:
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

        call_id = f"call-{uuid4().hex[:8]}"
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
            await append_ag_ui_events(
                db,
                child1.id,
                attempt_from_run(child1),
                [
                    {"type": EventType.RUN_STARTED.value, "threadId": session_id, "runId": child1.id},
                    {"type": EventType.REASONING_START.value, "messageId": "r-1"},
                    {"type": EventType.REASONING_MESSAGE_START.value, "messageId": "r-1", "role": "reasoning"},
                    {"type": EventType.REASONING_MESSAGE_CONTENT.value, "messageId": "r-1", "delta": "先核对违约金上限比例。"},
                    {"type": EventType.REASONING_MESSAGE_END.value, "messageId": "r-1"},
                    {"type": EventType.REASONING_END.value, "messageId": "r-1"},
                    {"type": EventType.TOOL_CALL_START.value, "toolCallId": call_id, "toolCallName": "read_file"},
                    {"type": EventType.TOOL_CALL_ARGS.value, "toolCallId": call_id, "delta": '{"path": "/workspace/contract.md"}'},
                    {"type": EventType.TOOL_CALL_END.value, "toolCallId": call_id},
                    {"type": EventType.TOOL_CALL_RESULT.value, "messageId": "tr-1", "toolCallId": call_id, "content": "违约金上限 20%", "role": "tool"},
                    {"type": EventType.TEXT_MESSAGE_START.value, "messageId": "m-1", "role": "assistant"},
                    {"type": EventType.TEXT_MESSAGE_CONTENT.value, "messageId": "m-1", "delta": "已核查违约金与争议解决条款。"},
                    {"type": EventType.TEXT_MESSAGE_END.value, "messageId": "m-1"},
                ],
            )
            await enqueue_run_steering(db, child1.id, 2, "补充核查争议解决条款")
            await complete_run(db, child1.id, attempt_from_run(child1), final_text="已核查违约金与争议解决条款。")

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
            await complete_run(db, child2.id, attempt_from_run(child2), final_text="不可抗力条款合规。")

        # 1. 列表按 thread_id 聚合
        list_resp = await client.get(f"/api/v2/sessions/{session_id}/subagents", headers=owner_headers)
        assert list_resp.status_code == 200, list_resp.text
        threads = list_resp.json()
        assert len(threads) == 1
        assert threads[0]["thread_id"] == shared_thread_id
        assert threads[0]["turn_count"] == 2
        assert threads[0]["user_turn_count"] == 1
        assert threads[0]["latest_answer"] == "不可抗力条款合规。"

        # 2. 详情返回完整多轮历史与标准 AG-UI 1.0 事件帧（全部通过官方 Schema 校验）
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
        t1_events = validate_frames(t1["frames"])
        assert any(e["type"] == "REASONING_MESSAGE_CONTENT" and "违约金上限比例" in e["delta"] for e in t1_events)
        assert any(e["type"] == "TOOL_CALL_START" and e["toolCallName"] == "read_file" for e in t1_events)
        assert any(e["type"] == "TOOL_CALL_RESULT" and "违约金上限 20%" in e["content"] for e in t1_events)
        assert t1_events[-1]["type"] == "RUN_FINISHED"
        assert detail["turns"][1]["trigger_source"] == "user_direct"

        # 3. 非所有者隔离 404
        forbidden_list = await client.get(f"/api/v2/sessions/{session_id}/subagents", headers=other_headers)
        assert forbidden_list.status_code == 404
        forbidden_detail = await client.get(f"/api/v2/sessions/{session_id}/subagents/{shared_thread_id}", headers=other_headers)
        assert forbidden_detail.status_code == 404


@pytest.mark.anyio
async def test_user_direct_subagent_run_validation_idempotency_and_checkpoint_memory(tmp_path: Path) -> None:
    async with session_test_env(tmp_path, _USERS) as env:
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

        # 先真实执行子代理第 1 轮，写入单库步骤快照记忆
        turn1_model = ScriptedChatModel(
            responses=[ai_text("已核查违约金上限 20%。")],
        )
        ran1 = await execute_text_run(env.sessions, child1_id, turn1_model)
        assert ran1.state == RunState.COMPLETED, ran1.failure_code

        # 主控运行未结束时直接向 shared 子代理发消息应返回 409 BUSY
        busy_main = await client.post(
            f"/api/v2/sessions/{session_id}/subagents/{shared_thread_id}/runs",
            headers={**owner_headers, "Idempotency-Key": str(uuid4())},
            json={"input_text": "主控未结束时的追问"},
        )
        assert busy_main.status_code == 409

        # 结束主控第 1 轮
        async with env.sessions.begin() as db:
            await complete_run(db, main1_id, attempt_from_run(main1), final_text="首轮汇总完成。")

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
        turn2_model = ScriptedChatModel(
            responses=[ai_text("第 12 条约定了上海国际经济贸易仲裁委员会。")],
        )
        ran2 = await execute_text_run(env.sessions, direct_run["id"], turn2_model)
        assert ran2.state == RunState.COMPLETED, ran2.failure_code
        assert len(turn2_model.seen_messages) == 1
        seen_text = extract_all_text(turn2_model.seen_messages[0])
        assert "核查违约条款" in seen_text
        assert "已核查违约金上限 20%。" in seen_text
        assert "再核对一下第 12 条管辖仲裁条款" in seen_text


@pytest.mark.anyio
async def test_cross_turn_lead_send_message_to_subagent_reuses_thread(tmp_path: Path) -> None:
    async with session_test_env(tmp_path, _USERS) as env:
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
            child_iso = await create_run(
                db,
                2,
                session_id=session_id,
                parent_run_id=main1_id,
                thread_id=None,
                display_name="财务核查员",
                workspace_mode=AgentWorkspaceMode.ISOLATED.value,
                model_id=1,
                input_text="核查凭证",
                request_key=f"cross-c1-{uuid4().hex[:8]}",
            )
            child_shared = await create_run(
                db,
                2,
                session_id=session_id,
                parent_run_id=main1_id,
                thread_id=None,
                display_name="共享区助手",
                workspace_mode=AgentWorkspaceMode.SHARED.value,
                model_id=1,
                input_text="整理共享区",
                request_key=f"cross-c2-{uuid4().hex[:8]}",
            )
            child1_id = child_iso.id
            shared_thread_id = child_iso.thread_id
            shared_ws_thread = child_shared.thread_id
            child_iso = await claim_run(db, child1_id)
            child_shared = await claim_run(db, child_shared.id)
            assert child_iso.lease_token and child_shared.lease_token
            await complete_run(db, child1_id, attempt_from_run(child_iso), final_text="初版审计结论：发现 2 处异常。")
            await complete_run(db, child_shared.id, attempt_from_run(child_shared), final_text="共享区整理完毕。")
            await complete_run(db, main1_id, attempt_from_run(main1), final_text="首轮汇总完毕。")

        # 开启主控第 2 轮，验证跨父轮 send_message_to_subagent(thread_id=..., background=True)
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
        send_message = make_send_message_to_subagent_tool(tool_ctx)

        # shared 子代理在个人会话中同样支持 background=True 后台续接
        shared_follow_up = json.loads(
            await invoke_tool(
                send_message,
                tool_ctx,
                {"thread_id": shared_ws_thread, "message": "继续处理", "background": True},
            )
        )
        assert shared_follow_up["background"] is True
        assert shared_follow_up["workspace_mode"] == AgentWorkspaceMode.SHARED.value

        follow_up_raw = await invoke_tool(
            send_message,
            tool_ctx,
            {"thread_id": shared_thread_id, "message": "请进一步核查第 2 处异常的凭证", "background": True},
        )
        follow_up = json.loads(follow_up_raw)
        assert follow_up["background"] is True
        assert follow_up["state"] == RunState.QUEUED.value
        assert follow_up["thread_id"] == shared_thread_id
        assert follow_up["previous_run_id"] == child1_id

        async with env.sessions.begin() as db:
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
    async with session_test_env(tmp_path, _USERS) as env:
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
            await complete_run(db, child1.id, attempt_from_run(child1), final_text="违约金上限 20%。")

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
            await complete_run(db, child2.id, attempt_from_run(child2), final_text="已确认滞纳金条款：按日万分之三计算。")

            long_middle = "详细条款逐条核对说明。" * 180
            child3_answer = f"综合核对背景。\n{long_middle}\n最终修订结论：违约金上限下调至 15%，滞纳金按日万分之三计算。"
            assert len(child3_answer) < DELIVERY_INLINE_MAX_CHARS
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
            await complete_run(db, child3.id, attempt_from_run(child3), final_text=child3_answer)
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
            await complete_run(db, main1_id, attempt_from_run(main1), final_text="第 1 轮汇总完成。")

        main2_resp = await client.post(
            f"/api/v2/sessions/{session_id}/runs",
            headers={**owner_headers, "Idempotency-Key": str(uuid4())},
            json={"input_text": "继续整理最终合同评审结论。"},
        )
        assert main2_resp.status_code == 201
        main2_id = main2_resp.json()["id"]

        lead_model = ScriptedChatModel(
            responses=[ai_text("已结合法务专员最新修订结论完成汇总。")],
        )
        ran_main2 = await execute_text_run(env.sessions, main2_id, lead_model)
        assert ran_main2.state == RunState.COMPLETED, ran_main2.failure_code
        assert len(lead_model.seen_messages) == 1
        seen_text = extract_all_text(lead_model.seen_messages[0])
        assert "法务专员" in seen_text
        assert "未读轮次=2" in seen_text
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
async def test_subagent_delta_context_persists_lossless_deliverable_when_over_16k(tmp_path: Path) -> None:
    """超 16,000 字符的子代理异步输出自动无损落盘为 READY 交付物，主控上下文内联首尾节选并附带 artifact_id。"""
    art_settings = ArtifactStorageSettings()
    set_delegation_artifact_settings(art_settings)
    try:
        async with session_test_env(tmp_path, _USERS) as env:
            client = env.client
            owner_headers = env.auth("sub-owner")

            created = await client.post("/api/v2/sessions", headers=owner_headers, json={"title": "超 16k 无损持久化"})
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
                await complete_run(db, child1.id, attempt_from_run(child1), final_text="初版架构分析。")

                huge_body = "中间详尽分析段落与数据明细。\n" * 1600
                oversized_answer = f"开头核心概述：系统需按事件驱动解耦。\n\n{huge_body}\n\n结尾最终拍板结论：优先落地三阶段灰度方案。"
                assert len(oversized_answer) > DELIVERY_INLINE_MAX_CHARS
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
                await complete_run(db, child2_id, attempt_from_run(child2), final_text=oversized_answer)
                await complete_run(db, main1_id, attempt_from_run(main1), final_text="首轮完成。")

            main2_resp = await client.post(
                f"/api/v2/sessions/{session_id}/runs",
                headers={**owner_headers, "Idempotency-Key": str(uuid4())},
                json={"input_text": "基于架构师最新报告做决策"},
            )
            assert main2_resp.status_code == 201
            main2_id = main2_resp.json()["id"]

            async with env.sessions.begin() as db:
                main2_row = await db.get(AgentRun, main2_id)
                assert main2_row is not None
                contributions = await provide_session_subagent_context(
                    db,
                    main2_row,
                    catalog_model=None,
                    resume=False,
                )
                assert len(contributions) == 1
                doc = contributions[0].documents[0]
                assert doc.metadata["truncated"] is True
                assert "开头核心概述：系统需按事件驱动解耦。" in doc.content
                assert "结尾最终拍板结论：优先落地三阶段灰度方案。" in doc.content
                expected_name = f"subagent-output-{child2_id[:8]}.md"
                assert expected_name in doc.content

                art = await db.scalar(
                    select(Artifact).where(Artifact.run_id == child2_id, Artifact.filename == expected_name)
                )
                assert art is not None
                assert art.state == ArtifactState.READY
                assert art.visibility == ArtifactVisibility.DELIVERABLE.value
                assert art.id in doc.content
                raw_out = await read_blob(art.storage_key, max_bytes=10 * 1024 * 1024, settings=art_settings)
                assert raw_out.decode("utf-8") == oversized_answer
    finally:
        set_delegation_artifact_settings(None)


@pytest.mark.anyio
async def test_subagent_submission_thinking_mode_conflict_and_post_rollback_scalar_safety(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """调用链 5：子代理直聊同幂等键不同 thinking_mode 显式返回 409；并发 IntegrityError 回滚后不触碰已过期 ORM 关系安全重试或返回 409。"""
    from sqlalchemy.exc import IntegrityError

    from app.core.enums.model import ModelThinkingMode
    from app.core.enums.run import SessionSubmissionReason
    from app.services.sessions import delegation as delegation_mod

    async with session_test_env(tmp_path, _USERS) as env:
        client = env.client
        owner_headers = env.auth("sub-owner")

        created = await client.post("/api/v2/sessions", headers=owner_headers, json={"title": "子代理冲突与回滚测试"})
        assert created.status_code == 201
        session_id = created.json()["id"]
        main_resp = await client.post(
            f"/api/v2/sessions/{session_id}/runs",
            headers={**owner_headers, "Idempotency-Key": str(uuid4())},
            json={"input_text": "主轮"},
        )
        assert main_resp.status_code == 201
        main_id = main_resp.json()["id"]

        async with env.sessions.begin() as db:
            m = await claim_run(db, main_id)
            child = await create_run(
                db,
                2,
                session_id=session_id,
                parent_run_id=main_id,
                display_name="研究员",
                model_id=1,
                input_text="首轮子任务",
                request_key=f"sub-init-{uuid4().hex[:8]}",
            )
            sub_thread_id = child.thread_id
            c = await claim_run(db, child.id)
            await complete_run(db, c.id, attempt_from_run(c), final_text="首轮子任务完成")
            await complete_run(db, m.id, attempt_from_run(m), final_text="主轮完成")

        # 1) 同一 Idempotency-Key 同 thinking_mode 幂等重放，不同 thinking_mode 显式 409 REQUEST_CONFLICT
        idem_key = f"sub-think-{uuid4().hex[:8]}"
        r1 = await client.post(
            f"/api/v2/sessions/{session_id}/subagents/{sub_thread_id}/runs",
            headers={**owner_headers, "Idempotency-Key": idem_key},
            json={"input_text": "继续深挖", "thinking_mode": ModelThinkingMode.AUTO.value},
        )
        assert r1.status_code == 201, r1.text
        first_run_id = r1.json()["id"]

        r_replay = await client.post(
            f"/api/v2/sessions/{session_id}/subagents/{sub_thread_id}/runs",
            headers={**owner_headers, "Idempotency-Key": idem_key},
            json={"input_text": "继续深挖", "thinking_mode": ModelThinkingMode.AUTO.value},
        )
        assert r_replay.status_code == 201, r_replay.text
        assert r_replay.json()["id"] == first_run_id

        r_conflict = await client.post(
            f"/api/v2/sessions/{session_id}/subagents/{sub_thread_id}/runs",
            headers={**owner_headers, "Idempotency-Key": idem_key},
            json={"input_text": "继续深挖", "thinking_mode": ModelThinkingMode.DISABLED.value},
        )
        assert r_conflict.status_code == 409, r_conflict.text
        assert r_conflict.json()["data"]["reason"] == SessionSubmissionReason.REQUEST_CONFLICT

        # 2) 模拟 _spawn_child_run 并发触发 IntegrityError -> rollback 后使用缓存标量重试查询，不抛 MissingGreenlet，返回 409 SUBMISSION_CONFLICT
        async with env.sessions.begin() as db:
            first_c = await claim_run(db, first_run_id)
            await complete_run(db, first_c.id, attempt_from_run(first_c), final_text="结束")

        async def _boom_integrity(*_args, **_kwargs):
            raise IntegrityError("INSERT", {}, Exception("unique constraint"))

        monkeypatch.setattr(delegation_mod, "_spawn_child_run", _boom_integrity)
        r_race = await client.post(
            f"/api/v2/sessions/{session_id}/subagents/{sub_thread_id}/runs",
            headers={**owner_headers, "Idempotency-Key": f"sub-race-{uuid4().hex[:8]}"},
            json={"input_text": "并发提交", "thinking_mode": ModelThinkingMode.AUTO.value},
        )
        assert r_race.status_code == 409, r_race.text
        assert r_race.json()["data"]["reason"] == SessionSubmissionReason.SUBMISSION_CONFLICT
