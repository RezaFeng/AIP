# -*- coding: utf-8 -*-
"""API v2 可观测性集成测试：追踪列表、轨迹回放、脱敏导出、步骤分叉、评测提取与隐私红线。"""

import asyncio
import json
from pathlib import Path
from uuid import uuid4

from langchain_core.messages import AIMessage, HumanMessage
import pytest

from app.core.config import get_config
from app.core.enums.common import MessageRole, UserRole
from app.core.enums.observability import SpanKind, SpanStatus
from app.core.enums.run import InterruptKind, InterruptState, RunEventType, RunState
from app.models.agent import AgentConfig
from app.models.base import shanghai_now
from app.models.observability import AgentRunSpan
from app.models.run import AgentRun, AgentRunEvent, AgentRunEventSequence, AgentRunMessage, RunInterrupt
from app.models.session import AgentSession
from app.services.harness.graph import build_readonly_checkpoint_graph, open_async_checkpointer
from app.services.observability.spec import REDACTED_PLACEHOLDER
from tests.support.v2 import TestUserSpec, v2_test_env


async def _seed_observability_fixture(
    sessions,
    *,
    cp_path: Path,
    run_settings,
) -> dict[str, object]:
    """写入 user(id=2) 与 admin(id=1) 的运行、子代理、Span、事件、中断与可分叉检查点。"""
    now = shanghai_now(naive=True)
    now_ms = int(shanghai_now().timestamp() * 1000)

    user_secret_agent_name = "AliceSecretPrivateAgent_XYZ"
    user_secret_prompt = "请分析保密项目 ProjectOrion，使用 Bearer supersecrettoken12345 和 sk-1234567890abcdef1234"
    user_secret_answer = "ProjectOrion 本季度营收增长 28%，核心结论已汇总。"
    user_system_prompt = "内部系统提示词：请调用接口时使用 api_key=sk-abcdef1234567890abcd"

    user_session_id = str(uuid4())
    user_thread_id = str(uuid4())
    user_run_id = str(uuid4())
    user_sub_run_id = str(uuid4())
    user_trace_id = uuid4().hex

    admin_session_id = str(uuid4())
    admin_thread_id = str(uuid4())
    admin_run_id = str(uuid4())
    admin_trace_id = uuid4().hex

    # 先写入真实 LangGraph 检查点，确保步骤分叉端到端可克隆
    async with open_async_checkpointer(cp_path, settings=run_settings) as saver:
        graph = build_readonly_checkpoint_graph(saver)
        updated = await graph.aupdate_state(
            {"configurable": {"thread_id": user_thread_id}, "metadata": {"run_id": user_run_id}},
            {
                "messages": [
                    HumanMessage(content=user_secret_prompt),
                    AIMessage(content="步骤一中间分析结论"),
                ],
                "summary": "",
                "active_skill_state": {},
                "deferred_tool_selection": {},
            },
            as_node="action",
        )
        forkable_cp_id = updated["configurable"]["checkpoint_id"]

    forkable_span_id = str(uuid4())
    non_forkable_span_id = str(uuid4())

    async with sessions.begin() as db:
        user_agent = AgentConfig(
            name=user_secret_agent_name,
            description="用户私有财务分析智能体",
            system_prompt=user_system_prompt,
            default_model_id=1,
            owner_id=2,
            enabled=True,
            version=1,
            status=1,
            is_deleted=0,
        )
        db.add(user_agent)
        await db.flush()
        user_agent_id = user_agent.id

        user_session = AgentSession(
            id=user_session_id,
            owner_id=2,
            agent_id=user_agent_id,
            thread_id=user_thread_id,
            model_id=1,
            title="AlicePrivateSession_999",
            archived=False,
            version=1,
            status=1,
            is_deleted=0,
        )
        admin_session = AgentSession(
            id=admin_session_id,
            owner_id=1,
            agent_id=None,
            thread_id=admin_thread_id,
            model_id=1,
            title="AdminOwnSession",
            archived=False,
            version=1,
            status=1,
            is_deleted=0,
        )
        db.add_all([user_session, admin_session])
        await db.flush()

        user_run = AgentRun(
            id=user_run_id,
            owner_id=2,
            agent_id=user_agent_id,
            session_id=user_session_id,
            trace_id=user_trace_id,
            trigger_source="user",
            agent_config_version=1,
            agent_system_prompt=user_system_prompt,
            prompt_version=1,
            agent_max_output_tokens=2048,
            model_id=1,
            model_call_count=2,
            tool_call_count=2,
            reported_total_tokens=900,
            thread_id=user_thread_id,
            state=RunState.COMPLETED.value,
            checkpoint_id=forkable_cp_id,
            finished_at=now,
            create_time=now,
            status=1,
            is_deleted=0,
        )
        user_sub_run = AgentRun(
            id=user_sub_run_id,
            owner_id=2,
            agent_id=user_agent_id,
            session_id=user_session_id,
            parent_run_id=user_run_id,
            trace_id=user_trace_id,
            trigger_source="delegation",
            display_name="财务核验子代理",
            agent_config_version=1,
            model_id=1,
            model_call_count=1,
            tool_call_count=0,
            reported_total_tokens=300,
            thread_id=str(uuid4()),
            state=RunState.COMPLETED.value,
            finished_at=now,
            create_time=now,
            status=1,
            is_deleted=0,
        )
        admin_run = AgentRun(
            id=admin_run_id,
            owner_id=1,
            agent_id=None,
            session_id=admin_session_id,
            trace_id=admin_trace_id,
            trigger_source="user",
            model_id=1,
            model_call_count=1,
            tool_call_count=1,
            reported_total_tokens=400,
            thread_id=admin_thread_id,
            state=RunState.FAILED.value,
            failure_code="model_timeout",
            finished_at=now,
            create_time=now,
            status=1,
            is_deleted=0,
        )
        db.add_all([user_run, user_sub_run, admin_run])

        db.add_all(
            [
                AgentRunMessage(
                    run_id=user_run_id,
                    owner_id=2,
                    role=MessageRole.USER.value,
                    content=user_secret_prompt,
                    status=1,
                    is_deleted=0,
                ),
                AgentRunMessage(
                    run_id=user_run_id,
                    owner_id=2,
                    role=MessageRole.ASSISTANT.value,
                    content=user_secret_answer,
                    status=1,
                    is_deleted=0,
                ),
                AgentRunMessage(
                    run_id=admin_run_id,
                    owner_id=1,
                    role=MessageRole.USER.value,
                    content="管理员自己的排查问题",
                    status=1,
                    is_deleted=0,
                ),
            ]
        )

        # AG-UI 运行事件用于轨迹帧投影
        db.add_all(
            [
                AgentRunEventSequence(run_id=user_run_id, latest_seq=3),
                AgentRunEvent(
                    run_id=user_run_id,
                    sequence=1,
                    event_type=RunEventType.STATE.value,
                    state=RunState.RUNNING.value,
                    details={"protocol_run_id": user_run_id},
                    create_time=now,
                ),
                AgentRunEvent(
                    run_id=user_run_id,
                    sequence=2,
                    event_type=RunEventType.TEXT_DELTA.value,
                    state=RunState.RUNNING.value,
                    content=user_secret_answer,
                    details={"message_key": "msg-1"},
                    create_time=now,
                ),
                AgentRunEvent(
                    run_id=user_run_id,
                    sequence=3,
                    event_type=RunEventType.DELIVERY_COMPLETED.value,
                    state=RunState.COMPLETED.value,
                    details={"final_text": user_secret_answer},
                    create_time=now,
                ),
                AgentRunEventSequence(run_id=user_sub_run_id, latest_seq=2),
                AgentRunEvent(
                    run_id=user_sub_run_id,
                    sequence=1,
                    event_type=RunEventType.STATE.value,
                    state=RunState.RUNNING.value,
                    details={"protocol_run_id": user_sub_run_id},
                    create_time=now,
                ),
                AgentRunEvent(
                    run_id=user_sub_run_id,
                    sequence=2,
                    event_type=RunEventType.DELIVERY_COMPLETED.value,
                    state=RunState.COMPLETED.value,
                    details={"final_text": "子代理核验通过"},
                    create_time=now,
                ),
            ]
        )

        # 人工中断记录
        db.add(
            RunInterrupt(
                id=str(uuid4()),
                run_id=user_run_id,
                owner_id=2,
                checkpoint_id=forkable_cp_id,
                kind=InterruptKind.TOOL_APPROVAL.value,
                payload={"actions": [{"name": "export_report", "api_key": "sk-interruptsecret999999"}]},
                resolution={"decision": "approve"},
                state=InterruptState.RESOLVED.value,
                resolved_by=2,
                resolved_at=now,
                create_time=now,
            )
        )

        # Span 树：user 主运行 + 模型（可分叉）+ 工具（不可分叉 + 1 失败）+ 压缩 + 死循环护栏 + subagent + admin 失败运行
        db.add_all(
            [
                AgentRunSpan(
                    id=str(uuid4()),
                    trace_id=user_trace_id,
                    span_id="1111111111111111",
                    parent_span_id=None,
                    run_id=user_run_id,
                    session_id=user_session_id,
                    owner_id=2,
                    agent_id=user_agent_id,
                    span_kind=SpanKind.RUN.value,
                    name="run.main",
                    step_index=0,
                    status=SpanStatus.OK.value,
                    started_at_ms=now_ms - 5000,
                    ended_at_ms=now_ms,
                    duration_ms=5000,
                    model_id=1,
                    model_name="Qwen3",
                ),
                AgentRunSpan(
                    id=forkable_span_id,
                    trace_id=user_trace_id,
                    span_id="2222222222222222",
                    parent_span_id="1111111111111111",
                    run_id=user_run_id,
                    session_id=user_session_id,
                    owner_id=2,
                    agent_id=user_agent_id,
                    span_kind=SpanKind.MODEL.value,
                    name="model.step.1",
                    step_index=1,
                    status=SpanStatus.OK.value,
                    started_at_ms=now_ms - 4500,
                    ended_at_ms=now_ms - 3000,
                    duration_ms=1500,
                    ttft_ms=350,
                    model_id=1,
                    provider_id=1,
                    model_name="Qwen3",
                    input_tokens=600,
                    output_tokens=300,
                    cached_input_tokens=200,
                    reasoning_tokens=50,
                    total_tokens=900,
                    checkpoint_id=forkable_cp_id,
                    forkable=True,
                    attributes={"authorization": "Bearer leaked_in_span_attr_123456"},
                ),
                AgentRunSpan(
                    id=non_forkable_span_id,
                    trace_id=user_trace_id,
                    span_id="3333333333333333",
                    parent_span_id="1111111111111111",
                    run_id=user_run_id,
                    session_id=user_session_id,
                    owner_id=2,
                    agent_id=user_agent_id,
                    span_kind=SpanKind.TOOL.value,
                    name="mcp__corp_secret_crm__export",
                    step_index=2,
                    status=SpanStatus.ERROR.value,
                    failure_code="tool_error",
                    started_at_ms=now_ms - 2800,
                    ended_at_ms=now_ms - 2000,
                    duration_ms=800,
                    tool_call_id="call_tool_1",
                    call_kind="mcp",
                    checkpoint_id=None,
                    forkable=False,
                ),
                AgentRunSpan(
                    id=str(uuid4()),
                    trace_id=user_trace_id,
                    span_id="4444444444444444",
                    parent_span_id="1111111111111111",
                    run_id=user_run_id,
                    session_id=user_session_id,
                    owner_id=2,
                    agent_id=user_agent_id,
                    span_kind=SpanKind.COMPACTION.value,
                    name="context.compact",
                    step_index=3,
                    status=SpanStatus.OK.value,
                    started_at_ms=now_ms - 1800,
                    ended_at_ms=now_ms - 1700,
                    duration_ms=100,
                ),
                AgentRunSpan(
                    id=str(uuid4()),
                    trace_id=user_trace_id,
                    span_id="5555555555555555",
                    parent_span_id="1111111111111111",
                    run_id=user_run_id,
                    session_id=user_session_id,
                    owner_id=2,
                    agent_id=user_agent_id,
                    span_kind=SpanKind.GUARD.value,
                    name="guard.doom_loop",
                    step_index=4,
                    status=SpanStatus.ERROR.value,
                    failure_code="doom_loop_detected",
                    started_at_ms=now_ms - 1500,
                    ended_at_ms=now_ms - 1400,
                    duration_ms=100,
                ),
                AgentRunSpan(
                    id=str(uuid4()),
                    trace_id=user_trace_id,
                    span_id="6666666666666666",
                    parent_span_id="1111111111111111",
                    run_id=user_sub_run_id,
                    parent_run_id=user_run_id,
                    session_id=user_session_id,
                    owner_id=2,
                    agent_id=user_agent_id,
                    span_kind=SpanKind.SUBAGENT.value,
                    name="subagent.finance",
                    step_index=0,
                    status=SpanStatus.OK.value,
                    started_at_ms=now_ms - 1200,
                    ended_at_ms=now_ms - 400,
                    duration_ms=800,
                ),
                AgentRunSpan(
                    id=str(uuid4()),
                    trace_id=admin_trace_id,
                    span_id="7777777777777777",
                    parent_span_id=None,
                    run_id=admin_run_id,
                    session_id=admin_session_id,
                    owner_id=1,
                    span_kind=SpanKind.RUN.value,
                    name="run.admin",
                    step_index=0,
                    status=SpanStatus.ERROR.value,
                    failure_code="model_timeout",
                    started_at_ms=now_ms - 3000,
                    ended_at_ms=now_ms - 1000,
                    duration_ms=2000,
                    model_id=1,
                    model_name="Qwen3",
                ),
                AgentRunSpan(
                    id=str(uuid4()),
                    trace_id=admin_trace_id,
                    span_id="8888888888888888",
                    parent_span_id="7777777777777777",
                    run_id=admin_run_id,
                    session_id=admin_session_id,
                    owner_id=1,
                    span_kind=SpanKind.MODEL.value,
                    name="model.admin.1",
                    step_index=1,
                    status=SpanStatus.ERROR.value,
                    failure_code="model_timeout",
                    started_at_ms=now_ms - 2900,
                    ended_at_ms=now_ms - 1100,
                    duration_ms=1800,
                    ttft_ms=600,
                    model_id=1,
                    provider_id=1,
                    model_name="Qwen3",
                    input_tokens=300,
                    output_tokens=100,
                    cached_input_tokens=100,
                    total_tokens=400,
                ),
            ]
        )

    return {
        "user_agent_id": user_agent_id,
        "user_agent_name": user_secret_agent_name,
        "user_session_id": user_session_id,
        "user_run_id": user_run_id,
        "user_sub_run_id": user_sub_run_id,
        "admin_run_id": admin_run_id,
        "forkable_span_id": forkable_span_id,
        "non_forkable_span_id": non_forkable_span_id,
        "user_secret_prompt": user_secret_prompt,
        "user_secret_answer": user_secret_answer,
    }


def test_observability_owner_workflow_and_step_fork(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """所有者可检索追踪、回放主子轨迹、导出脱敏 JSONL、提取评测样本及幂等分叉步骤检查点。"""
    cp_path = tmp_path / "checkpoints.sqlite"
    cfg = get_config()
    monkeypatch.setattr(cfg, "CHECKPOINT_BACKEND", "sqlite")
    monkeypatch.setattr(cfg, "CHECKPOINT_SQLITE_PATH", cp_path)
    run_settings = cfg.to_run_runtime_settings()

    async def scenario() -> None:
        async with v2_test_env(
            tmp_path,
            users=(
                TestUserSpec(id=1, username="admin", role=UserRole.ADMIN),
                TestUserSpec(id=2, username="alice", role=UserRole.USER),
            ),
            seed_default_model=True,
        ) as env:
            seeded = await _seed_observability_fixture(env.sessions, cp_path=cp_path, run_settings=run_settings)
            alice_headers = env.auth("alice")
            run_id = str(seeded["user_run_id"])
            sub_run_id = str(seeded["user_sub_run_id"])
            forkable_span_id = str(seeded["forkable_span_id"])
            non_forkable_span_id = str(seeded["non_forkable_span_id"])

            # 1. 列出当前用户的追踪（默认不含子代理，且不包含 admin 的运行）
            traces_resp = await env.client.get("/api/v2/observability/traces", headers=alice_headers)
            assert traces_resp.status_code == 200, traces_resp.text
            traces_data = traces_resp.json()
            assert traces_data["total"] == 1
            assert len(traces_data["items"]) == 1
            item = traces_data["items"][0]
            assert item["run_id"] == run_id
            assert item["session_title"] == "AlicePrivateSession_999"
            assert item["agent_name"] == seeded["user_agent_name"]
            assert item["model_name"] == "Qwen3"
            assert item["duration_ms"] == 5000
            assert item["ttft_ms"] == 350
            assert item["subagent_count"] == 1
            assert item["input_tokens"] == 600
            assert item["output_tokens"] == 300
            assert item["cached_input_tokens"] == 200
            assert item["reasoning_tokens"] == 50
            assert item["total_tokens"] == 900
            assert item["has_interrupts"] is True

            # 按会话标题搜索与 is_automation 筛选
            search_resp = await env.client.get(
                "/api/v2/observability/traces?search=AlicePrivateSession_999&is_automation=false",
                headers=alice_headers,
            )
            assert search_resp.status_code == 200, search_resp.text
            assert search_resp.json()["total"] == 1
            auto_resp = await env.client.get(
                "/api/v2/observability/traces?is_automation=true",
                headers=alice_headers,
            )
            assert auto_resp.status_code == 200
            assert auto_resp.json()["total"] == 0

            # 2. 获取完整轨迹（含主/子代理、Span、AG-UI 帧与脱敏系统提示词预览）
            traj_resp = await env.client.get(
                f"/api/v2/observability/runs/{run_id}/trajectory?include_subagents=true",
                headers=alice_headers,
            )
            assert traj_resp.status_code == 200, traj_resp.text
            traj = traj_resp.json()
            assert traj["run"]["run_id"] == run_id
            assert traj["input_text"] == seeded["user_secret_prompt"]
            assert REDACTED_PLACEHOLDER in (traj["system_prompt_preview"] or "")
            assert "sk-abcdef1234567890abcd" not in (traj["system_prompt_preview"] or "")
            assert traj["context_window"] is not None
            assert traj["can_fork_run"] is True
            assert traj["timeline_end_ms"] >= traj["timeline_start_ms"] > 0
            assert len(traj["spans"]) == 6
            assert len(traj["frames"]) > 0
            assert all(frame["ts_ms"] > 0 for frame in traj["frames"])
            assert len(traj["subagents"]) == 1
            assert traj["subagents"][0]["run"]["run_id"] == sub_run_id
            assert len(traj["interrupts"]) == 1
            assert "sk-interruptsecret999999" not in json.dumps(traj["interrupts"], ensure_ascii=False)

            # 3. 导出脱敏 JSONL，校验头信息、NDJSON 结构与凭据彻底脱敏
            export_resp = await env.client.get(
                f"/api/v2/observability/runs/{run_id}/trajectory/export",
                headers=alice_headers,
            )
            assert export_resp.status_code == 200, export_resp.text
            assert "application/x-ndjson" in export_resp.headers["content-type"]
            assert f'yp-trajectory-{run_id[:8]}.jsonl' in export_resp.headers["content-disposition"]
            raw_ndjson = export_resp.text
            assert "supersecrettoken12345" not in raw_ndjson
            assert "sk-1234567890abcdef1234" not in raw_ndjson
            assert "sk-abcdef1234567890abcd" not in raw_ndjson
            assert "leaked_in_span_attr_123456" not in raw_ndjson
            assert "sk-interruptsecret999999" not in raw_ndjson
            lines = [json.loads(line) for line in raw_ndjson.strip().splitlines()]
            assert lines[0]["record_type"] == "trajectory_header"
            assert any(line["record_type"] == "span" for line in lines)
            assert any(line["record_type"] == "frame" for line in lines)

            # 4. 提取提示词评测样本（已脱敏，不得泄露明文密钥）
            sample_resp = await env.client.post(
                f"/api/v2/observability/runs/{run_id}/to-evaluation-sample",
                headers=alice_headers,
            )
            assert sample_resp.status_code == 200, sample_resp.text
            sample = sample_resp.json()
            assert sample["agent_id"] == seeded["user_agent_id"]
            assert sample["source_run_id"] == run_id
            assert "ProjectOrion" in sample["question"]
            assert "supersecrettoken12345" not in sample["question"]
            assert "sk-1234567890abcdef1234" not in sample["question"]
            assert sample["reference_answer"] == seeded["user_secret_answer"]
            assert sample["expected_contains"]

            # 5. 非可分叉 Span 返回 409
            bad_fork = await env.client.post(
                f"/api/v2/observability/runs/{run_id}/steps/{non_forkable_span_id}/fork",
                headers={**alice_headers, "Idempotency-Key": "idem-non-forkable"},
            )
            assert bad_fork.status_code == 409, bad_fork.text

            # 6. 可分叉步骤检查点首次返回 201，同幂等键重放返回 200 且会话 ID 一致
            fork_headers = {**alice_headers, "Idempotency-Key": "idem-fork-step-1"}
            fork_resp_1 = await env.client.post(
                f"/api/v2/observability/runs/{run_id}/steps/{forkable_span_id}/fork",
                headers=fork_headers,
            )
            assert fork_resp_1.status_code == 201, fork_resp_1.text
            assert "etag" in fork_resp_1.headers
            forked_session = fork_resp_1.json()
            assert forked_session["source_run_id"] == run_id

            fork_resp_2 = await env.client.post(
                f"/api/v2/observability/runs/{run_id}/steps/{forkable_span_id}/fork",
                headers=fork_headers,
            )
            assert fork_resp_2.status_code == 200, fork_resp_2.text
            assert fork_resp_2.json()["id"] == forked_session["id"]

    asyncio.run(scenario())


def test_observability_privacy_redline_and_overview_rbac(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """隐私红线：管理员不得读取他人轨迹/导出/分叉/评测；全局概览仅管理员可见且严格匿名化。"""
    cp_path = tmp_path / "checkpoints_privacy.sqlite"
    cfg = get_config()
    monkeypatch.setattr(cfg, "CHECKPOINT_BACKEND", "sqlite")
    monkeypatch.setattr(cfg, "CHECKPOINT_SQLITE_PATH", cp_path)
    monkeypatch.setattr(cfg, "OBSERVABILITY_OTLP_ENDPOINT", "")
    run_settings = cfg.to_run_runtime_settings()

    async def scenario() -> None:
        async with v2_test_env(
            tmp_path,
            users=(
                TestUserSpec(id=1, username="admin", role=UserRole.ADMIN),
                TestUserSpec(id=2, username="alice", role=UserRole.USER),
            ),
            seed_default_model=True,
        ) as env:
            seeded = await _seed_observability_fixture(env.sessions, cp_path=cp_path, run_settings=run_settings)
            admin_headers = env.auth("admin")
            alice_headers = env.auth("alice")
            alice_run_id = str(seeded["user_run_id"])
            admin_run_id = str(seeded["admin_run_id"])
            forkable_span_id = str(seeded["forkable_span_id"])

            # 1. Admin 的 /traces 只能看到 Admin 自己的运行
            admin_traces = await env.client.get("/api/v2/observability/traces", headers=admin_headers)
            assert admin_traces.status_code == 200, admin_traces.text
            admin_items = admin_traces.json()["items"]
            assert [item["run_id"] for item in admin_items] == [admin_run_id]

            # 2. Admin 访问 alice 的轨迹、导出、步骤分叉、评测提取全部返回 404
            assert (
                await env.client.get(f"/api/v2/observability/runs/{alice_run_id}/trajectory", headers=admin_headers)
            ).status_code == 404
            assert (
                await env.client.get(f"/api/v2/observability/runs/{alice_run_id}/trajectory/export", headers=admin_headers)
            ).status_code == 404
            assert (
                await env.client.post(
                    f"/api/v2/observability/runs/{alice_run_id}/steps/{forkable_span_id}/fork",
                    headers={**admin_headers, "Idempotency-Key": "admin-try-fork"},
                )
            ).status_code == 404
            assert (
                await env.client.post(
                    f"/api/v2/observability/runs/{alice_run_id}/to-evaluation-sample",
                    headers=admin_headers,
                )
            ).status_code == 404

            # 3. 普通用户请求 scope=global 返回 403
            forbidden_overview = await env.client.get(
                "/api/v2/observability/overview?scope=global&window_days=7",
                headers=alice_headers,
            )
            assert forbidden_overview.status_code == 403, forbidden_overview.text

            # 4. 普通用户请求 scope=personal 仅聚合本人运行
            personal_resp = await env.client.get(
                "/api/v2/observability/overview?scope=personal&window_days=7",
                headers=alice_headers,
            )
            assert personal_resp.status_code == 200, personal_resp.text
            personal = personal_resp.json()
            assert personal["scope"] == "personal"
            assert personal["total_runs"] == 1
            assert personal["completed_runs"] == 1
            assert personal["failed_runs"] == 0
            assert personal["total_tokens"] == 900
            assert personal["total_tool_calls"] == 1
            assert personal["failed_tool_calls"] == 1
            assert personal["compaction_count"] == 1
            assert personal["doom_loop_count"] == 1
            assert personal["interrupt_count"] == 1
            assert personal["otlp_enabled"] is False

            # 5. 管理员请求 scope=global（即便传入私有 agent_id 也会忽略），返回跨用户匿名聚合且不含任何私有信息
            global_resp = await env.client.get(
                f"/api/v2/observability/overview?scope=global&window_days=7&agent_id={seeded['user_agent_id']}",
                headers=admin_headers,
            )
            assert global_resp.status_code == 200, global_resp.text
            global_data = global_resp.json()
            assert global_data["scope"] == "global"
            assert global_data["total_runs"] == 2
            assert global_data["completed_runs"] == 1
            assert global_data["failed_runs"] == 1
            assert global_data["total_tokens"] == 1300
            assert global_data["compaction_count"] == 1
            assert global_data["doom_loop_count"] == 1
            assert len(global_data["daily_series"]) == 7
            assert len(global_data["by_model"]) == 1
            assert global_data["by_model"][0]["model_name"] == "Qwen3"
            assert global_data["by_model"][0]["input_tokens"] == 900
            assert len(global_data["top_failing_tools"]) == 1
            # 管理员全局视图对私域 MCP 工具名进行匿名化分类，禁止暴露私域工具名称
            assert global_data["top_failing_tools"][0]["tool_name"] == "mcp_tool"
            assert global_data["failure_breakdown"] == [{"failure_code": "model_timeout", "count": 1}]

            # 严格校验全局响应 JSON 中零私有泄露
            raw_global_json = json.dumps(global_data, ensure_ascii=False)
            for forbidden_token in (
                "alice",
                "AliceSecretPrivateAgent_XYZ",
                "AlicePrivateSession_999",
                "ProjectOrion",
                "corp_secret_crm",
                alice_run_id,
                admin_run_id,
                str(seeded["user_session_id"]),
                "owner_id",
                "username",
                "session_id",
                "agent_name",
            ):
                assert forbidden_token not in raw_global_json, f"全局概览响应泄露了敏感标识: {forbidden_token}"

    asyncio.run(scenario())
