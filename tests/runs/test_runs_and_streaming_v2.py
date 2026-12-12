# -*- coding: utf-8 -*-
"""运行与流式域 v2 测试：Run 查询/取消、SSE 线契约（含子代理复用与产物通知）、步骤快照分叉、评测样本提取与中断解决。"""

import json
from pathlib import Path
from uuid import uuid4

import pytest
from sqlalchemy import select

from app.core.enums.artifact import ArtifactVisibility
from app.core.enums.common import UserRole
from app.core.enums.run import InterruptKind, InterruptState, RunState
from app.models.run import AgentRun, RunInterrupt, RunStepSnapshot
from app.services.artifacts.store import stage_generated_artifact
from app.services.harness.engine import execute_text_run
from app.services.runs.interrupts import persist_interrupt
from app.services.runs.lifecycle import claim_run, complete_run, create_run
from tests.support.ag_ui import VALIDATOR
from tests.support.models import ScriptedChatModel, ai_text, ai_tool_calls, extract_all_text, make_test_tool, resolved_toolset
from tests.support.v2 import TestUserSpec, v2_test_env

_RUNS_USERS = (
    TestUserSpec(id=1, username="r-admin", role=UserRole.ADMIN),
    TestUserSpec(id=2, username="r-user", role=UserRole.USER),
    TestUserSpec(id=3, username="r-other", role=UserRole.USER),
)


def _parse_sse_blocks(raw: str) -> list[dict]:
    """解析完整 SSE 响应块，保留 id、event 与 JSON data。"""
    blocks: list[dict] = []
    current: dict = {}
    data_lines: list[str] = []
    for line in raw.splitlines():
        if not line:
            if current or data_lines:
                if data_lines:
                    current["data"] = json.loads("\n".join(data_lines))
                blocks.append(current)
                current = {}
                data_lines = []
            continue
        if line.startswith(":"):
            continue
        if line.startswith("id: "):
            current["id"] = line[4:]
        elif line.startswith("event: "):
            current["event"] = line[7:]
        elif line.startswith("data: "):
            data_lines.append(line[6:])
    if current or data_lines:
        if data_lines:
            current["data"] = json.loads("\n".join(data_lines))
        blocks.append(current)
    return blocks


@pytest.mark.anyio
async def test_runs_queries_and_cancel(tmp_path: Path):
    async with v2_test_env(
        tmp_path,
        db_name="runs-v2.db",
        users=_RUNS_USERS,
        seed_default_model=True,
        seed_default_agent=True,
    ) as env:
        sessions = env.sessions
        client = env.client
        user_h = env.auth("r-user")
        sid = (await client.post("/api/v2/sessions", headers=user_h, json={"title": "Run 查询"})).json()["id"]
        run_id = (
            await client.post(
                f"/api/v2/sessions/{sid}/runs",
                headers={**user_h, "Idempotency-Key": str(uuid4())},
                json={"input_text": "执行一轮文本回复"},
            )
        ).json()["id"]

        run = await execute_text_run(
            sessions,
            run_id,
            ScriptedChatModel(responses=[ai_text("执行完成。")]),
        )
        assert run.state == RunState.COMPLETED, f"failure_code={run.failure_code}"

        # Run 列表、详情、产物、子运行
        listed = await client.get(f"/api/v2/runs?session_id={sid}&page=1&page_size=10", headers=user_h)
        assert listed.status_code == 200 and listed.json()["total"] == 1

        detail = await client.get(f"/api/v2/runs/{run_id}", headers=user_h)
        assert detail.status_code == 200
        assert detail.json()["state"] == "completed"
        assert "etag" in detail.headers

        artifacts = await client.get(f"/api/v2/runs/{run_id}/artifacts", headers=user_h)
        assert artifacts.status_code == 200 and artifacts.json() == []

        children = await client.get(f"/api/v2/runs/{run_id}/children", headers=user_h)
        assert children.status_code == 200 and children.json() == []

        # 取消排队中的 Run
        run2_id = (
            await client.post(
                f"/api/v2/sessions/{sid}/runs",
                headers={**user_h, "Idempotency-Key": str(uuid4())},
                json={"input_text": "待取消"},
            )
        ).json()["id"]
        cancelled = await client.post(f"/api/v2/runs/{run2_id}/cancel", headers=user_h)
        assert cancelled.status_code == 200
        assert cancelled.json()["state"] == "cancelled"


@pytest.mark.anyio
async def test_user_question_interrupt_list_get_and_resolve(tmp_path: Path):
    async with v2_test_env(
        tmp_path,
        db_name="runs-v2.db",
        users=_RUNS_USERS,
        seed_default_model=True,
        seed_default_agent=True,
    ) as env:
        sessions = env.sessions
        client = env.client
        user_h = env.auth("r-user")
        sid = (await client.post("/api/v2/sessions", headers=user_h, json={"title": "AskUser 中断"})).json()["id"]
        run_id = (
            await client.post(
                f"/api/v2/sessions/{sid}/runs",
                headers={**user_h, "Idempotency-Key": str(uuid4())},
                json={"input_text": "帮我选择方案"},
            )
        ).json()["id"]

        async with sessions.begin() as db:
            lease = await claim_run(db, run_id)
            assert lease is not None and lease.lease_token is not None
            interrupt = await persist_interrupt(
                db,
                run_id,
                lease.lease_token,
                "cp-1",
                InterruptKind.USER_QUESTION,
                {"question": "请选择部署环境", "options": [{"label": "生产"}, {"label": "测试"}]},
            )
            interrupt_id = interrupt.id

        # 列出与查看中断
        items = (await client.get(f"/api/v2/runs/{run_id}/interrupts?state=pending", headers=user_h)).json()
        assert len(items) == 1 and items[0]["id"] == interrupt_id

        one = await client.get(f"/api/v2/runs/{run_id}/interrupts/{interrupt_id}", headers=user_h)
        assert one.status_code == 200 and one.json()["kind"] == "user_question"

        # 使用 Discriminated Union (kind="user_question") 回答中断恢复运行
        resolved = await client.post(
            f"/api/v2/runs/{run_id}/interrupts/{interrupt_id}/resolve",
            headers=user_h,
            json={"kind": "user_question", "decision": "answer", "answer": {"selected": ["生产"]}},
        )
        assert resolved.status_code == 200, resolved.text
        assert resolved.json()["state"] == "resolved"

        async with sessions() as db:
            row = await db.get(AgentRun, run_id)
            assert row is not None and row.state == RunState.INTERRUPTED
            persisted = await db.get(RunInterrupt, interrupt_id)
            assert persisted is not None
            assert persisted.state == InterruptState.RESOLVED
            assert persisted.resolution is not None
            assert persisted.resolution.get("answer", {}).get("selected") == ["生产"]


@pytest.mark.anyio
async def test_sse_wire_contract_multiplexes_parent_child_frames_and_resources(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
):
    """验证 GET /api/v2/runs/{id}/stream?include_children=true 输出完整 nashu-aip SSE 线契约与 Last-Event-ID 续传。"""
    async with v2_test_env(
        tmp_path,
        db_name="runs-sse.db",
        users=_RUNS_USERS,
        seed_default_model=True,
        seed_default_agent=True,
        monkeypatch=monkeypatch,
        local_artifacts=True,
    ) as env:
        sessions = env.sessions
        client = env.client
        user_h = env.auth("r-user")
        sid = (await client.post("/api/v2/sessions", headers=user_h, json={"title": "SSE 线契约"})).json()["id"]
        parent_id = (
            await client.post(
                f"/api/v2/sessions/{sid}/runs",
                headers={**user_h, "Idempotency-Key": str(uuid4())},
                json={"input_text": "生成主报告与子报告"},
            )
        ).json()["id"]

        blob_root = tmp_path / "artifacts-store"
        async with sessions.begin() as db:
            parent = await claim_run(db, parent_id)
            assert parent.lease_token is not None
            parent_lease = parent.lease_token
            child = await create_run(
                db,
                2,
                session_id=sid,
                parent_run_id=parent_id,
                display_name="图表分析员",
                model_id=1,
                input_text="产出图表交付物",
                request_key=f"sse-child-{uuid4().hex[:8]}",
            )
            child_id = child.id
            child_claimed = await claim_run(db, child_id)
            assert child_claimed.lease_token is not None
            child_lease = child_claimed.lease_token

        child_art = await stage_generated_artifact(
            sessions,
            child_id,
            2,
            child_lease,
            "chart.md",
            b"# Chart Analysis",
            blob_root,
            publish_ready=True,
            visibility=ArtifactVisibility.DELIVERABLE,
        )
        parent_art = await stage_generated_artifact(
            sessions,
            parent_id,
            2,
            parent_lease,
            "summary.md",
            b"# Summary Report",
            blob_root,
            publish_ready=True,
            visibility=ArtifactVisibility.DELIVERABLE,
        )

        async with sessions.begin() as db:
            await complete_run(db, child_id, child_lease, final_text="子代理分析完成。")
            await complete_run(db, parent_id, parent_lease, final_text="主控汇总完成。")

        resp = await client.get(f"/api/v2/runs/{parent_id}/stream?include_children=true", headers=user_h)
        assert resp.status_code == 200, resp.text
        assert resp.headers["content-type"].startswith("text/event-stream")
        blocks = _parse_sse_blocks(resp.text)

        # 1. 标准 @ag-ui/core 1.0 协议帧（带 id: {run_id}:{seq}）全部通过官方 JSON Schema 校验
        proto_blocks = [b for b in blocks if "event" not in b and "id" in b]
        assert proto_blocks, blocks
        for b in proto_blocks:
            assert b["id"].startswith(f"{parent_id}:")
            VALIDATOR.validate(b["data"])
        assert proto_blocks[-1]["data"]["type"] == "RUN_FINISHED"
        assert proto_blocks[-1]["data"]["outcome"] == {"type": "success"}

        # 2. 五类 Y-Point 命名自定义事件全部按线契约到达
        by_event: dict[str, list[dict]] = {}
        for b in blocks:
            if "event" in b:
                by_event.setdefault(b["event"], []).append(b["data"])

        assert "y-point.run-state" in by_event
        assert by_event["y-point.run-state"][-1]["id"] == parent_id
        assert by_event["y-point.run-state"][-1]["state"] == "completed"

        assert "y-point.resource" in by_event
        assert {"artifactId": parent_art.id} in by_event["y-point.resource"]

        assert "y-point.subagent-state" in by_event
        assert by_event["y-point.subagent-state"][-1]["id"] == child_id
        assert by_event["y-point.subagent-state"][-1]["state"] == "completed"

        assert "y-point.subagent-frame" in by_event
        child_frames = by_event["y-point.subagent-frame"]
        assert all(frame["runId"] == child_id for frame in child_frames)
        for frame in child_frames:
            VALIDATOR.validate(frame["event"])
        assert child_frames[-1]["event"]["type"] == "RUN_FINISHED"

        assert "y-point.subagent-resource" in by_event
        assert {"runId": child_id, "artifactId": child_art.id} in by_event["y-point.subagent-resource"]

        # 3. Last-Event-ID 增量续传与非法游标校验
        last_proto_id = proto_blocks[-1]["id"]
        resumed = await client.get(
            f"/api/v2/runs/{parent_id}/stream",
            headers={**user_h, "Last-Event-ID": last_proto_id},
        )
        assert resumed.status_code == 200
        resumed_protos = [b for b in _parse_sse_blocks(resumed.text) if "event" not in b and "id" in b]
        assert resumed_protos == []

        bad_cursor = await client.get(
            f"/api/v2/runs/{parent_id}/stream",
            headers={**user_h, "Last-Event-ID": "wrong-run:1"},
        )
        assert bad_cursor.status_code == 400


@pytest.mark.anyio
async def test_run_steps_step_fork_and_unredacted_evaluation_sample(tmp_path: Path):
    """验证 3 个新增薄回放/评测端点：GET /runs/{id}/steps、POST /runs/{id}/steps/{step_id}/fork、POST /runs/{id}/to-evaluation-sample。"""
    async with v2_test_env(
        tmp_path,
        db_name="runs-replay.db",
        users=_RUNS_USERS,
        seed_default_model=True,
        seed_default_agent=True,
    ) as env:
        sessions = env.sessions
        client = env.client
        user_h = env.auth("r-user")
        other_h = env.auth("r-other")

        sid = (await client.post("/api/v2/sessions", headers=user_h, json={"title": "步骤回放与评测"})).json()["id"]

        # 包含敏感样式文本（邮箱/手机号），验证 to-evaluation-sample 零脱敏原样提取
        raw_question = "客户 alice@example.com（手机 13800138000）咨询季度方案，请调用工具核对。"
        raw_answer = "已核对客户 alice@example.com（13800138000）的方案：执行工具返回 Q4-OK。"
        run_id = (
            await client.post(
                f"/api/v2/sessions/{sid}/runs",
                headers={**user_h, "Idempotency-Key": str(uuid4())},
                json={"input_text": raw_question},
            )
        ).json()["id"]

        async def lookup_status() -> str:
            return "Q4-OK"

        lookup_tool = make_test_tool("lookup_status", lookup_status)

        async def resolve_tools(_db, _run):
            return resolved_toolset([lookup_tool])

        model = ScriptedChatModel(
            responses=[
                ai_tool_calls([{"id": "call-step-1", "name": "lookup_status", "args": {}}]),
                ai_text(raw_answer),
            ]
        )
        ran = await execute_text_run(sessions, run_id, model, resolve_tools=resolve_tools)
        assert ran.state == RunState.COMPLETED, f"failure_code={ran.failure_code}"

        # 1. GET /runs/{id}/steps：返回多步快照且所有非中断步骤均可分叉；非所有者 404
        steps_resp = await client.get(f"/api/v2/runs/{run_id}/steps", headers=user_h)
        assert steps_resp.status_code == 200, steps_resp.text
        steps_body = steps_resp.json()
        assert steps_body["run_id"] == run_id
        steps = steps_body["steps"]
        assert len(steps) >= 2
        assert [s["step_index"] for s in steps] == sorted(s["step_index"] for s in steps)
        assert all(s["forkable"] is True and s["has_pending_interrupt"] is False for s in steps)
        assert (await client.get(f"/api/v2/runs/{run_id}/steps", headers=other_h)).status_code == 404

        # 2. POST /runs/{id}/steps/{step_id}/fork：从终态步骤快照幂等分叉出新会话并可继续多轮执行
        final_step_id = steps[-1]["id"]
        fork_key = str(uuid4())
        fork1 = await client.post(
            f"/api/v2/runs/{run_id}/steps/{final_step_id}/fork",
            headers={**user_h, "Idempotency-Key": fork_key},
        )
        assert fork1.status_code == 201, fork1.text
        forked_session = fork1.json()
        assert forked_session["source_session_id"] == sid
        assert forked_session["source_run_id"] == run_id
        assert forked_session["source_checkpoint_id"] == final_step_id
        assert "etag" in fork1.headers

        # 同 Idempotency-Key 重放返回 200 且会话 ID 一致
        fork2 = await client.post(
            f"/api/v2/runs/{run_id}/steps/{final_step_id}/fork",
            headers={**user_h, "Idempotency-Key": fork_key},
        )
        assert fork2.status_code == 200
        assert fork2.json()["id"] == forked_session["id"]

        # 分叉后的新会话继承历史并可执行新轮次
        branch_msgs = (await client.get(f"/api/v2/sessions/{forked_session['id']}/messages", headers=user_h)).json()
        assert branch_msgs["inherited_message_count"] == 2
        assert [m["content"] for m in branch_msgs["items"]] == [raw_question, raw_answer]

        branch_run_id = (
            await client.post(
                f"/api/v2/sessions/{forked_session['id']}/runs",
                headers={**user_h, "Idempotency-Key": str(uuid4())},
                json={"input_text": "基于分支继续补充"},
            )
        ).json()["id"]
        branch_model = ScriptedChatModel(responses=[ai_text("分支补充完成。")])
        branch_ran = await execute_text_run(sessions, branch_run_id, branch_model)
        assert branch_ran.state == RunState.COMPLETED, branch_ran.failure_code
        assert "Q4-OK" in extract_all_text(branch_model.seen_messages[0])

        # 含未决中断的步骤不可分叉（409），不存在的步骤 404，非所有者 404
        assert (
            await client.post(
                f"/api/v2/runs/{run_id}/steps/non-existent-step/fork",
                headers={**user_h, "Idempotency-Key": str(uuid4())},
            )
        ).status_code == 404
        assert (
            await client.post(
                f"/api/v2/runs/{run_id}/steps/{final_step_id}/fork",
                headers={**other_h, "Idempotency-Key": str(uuid4())},
            )
        ).status_code == 404

        async with sessions.begin() as db:
            snap = await db.scalar(select(RunStepSnapshot).where(RunStepSnapshot.id == steps[0]["id"]))
            assert snap is not None
            snap.pending_interrupt_json = {"kind": "tool_approval"}
        blocked_fork = await client.post(
            f"/api/v2/runs/{run_id}/steps/{steps[0]['id']}/fork",
            headers={**user_h, "Idempotency-Key": str(uuid4())},
        )
        assert blocked_fork.status_code == 409

        # 3. POST /runs/{id}/to-evaluation-sample：零脱敏原样返回 USER + ASSISTANT 与期望片段；非所有者 404
        sample_resp = await client.post(f"/api/v2/runs/{run_id}/to-evaluation-sample", headers=user_h)
        assert sample_resp.status_code == 200, sample_resp.text
        sample = sample_resp.json()
        assert sample["source_run_id"] == run_id
        assert sample["question"] == raw_question
        assert sample["reference_answer"] == raw_answer
        assert "alice@example.com" in sample["question"]
        assert "13800138000" in sample["reference_answer"]
        assert sample["expected_contains"] == raw_answer[:80]
        assert (await client.post(f"/api/v2/runs/{run_id}/to-evaluation-sample", headers=other_h)).status_code == 404


@pytest.mark.anyio
async def test_complete_run_refusal_summary_reports_real_tool_call_count_and_purged_enums(tmp_path: Path):
    """[Audit P2] 验证拒绝审批后的终态摘要真实报告 run.tool_call_count，且旧预算失败码与已删枚举彻底移除。"""
    import app.core.enums.tool as tool_enums
    from app.core.enums.run import InterruptKind, RunCallFailure, RunEventType
    from app.models.run import AgentRunMessage
    from app.services.runs.interrupts import persist_interrupt, resolve_interrupt
    from app.services.runs.lifecycle import claim_run, complete_run, create_run, fail_run, record_run_usage

    # 已删除的死枚举与脚本枚举不得存在
    assert not hasattr(tool_enums, "ScriptLanguage")
    assert not hasattr(tool_enums.ToolKind, "SCRIPT")
    assert not hasattr(RunEventType, "TOOL_COMPLETED")
    assert not hasattr(RunCallFailure, "RESULT_UNKNOWN")

    async with v2_test_env(
        tmp_path,
        db_name="refusal-summary.db",
        users=(TestUserSpec(id=1, username="refusal-user", role=UserRole.USER),),
    ) as env:
        async with env.sessions.begin() as db:
            run = await create_run(db, 1, input_text="先查后删")
            claimed = await claim_run(db, run.id)
            assert claimed.lease_token is not None

            # 累计真实工具调用次数为 3
            await record_run_usage(
                db,
                run.id,
                claimed.lease_token,
                model_calls_delta=2,
                tool_calls_delta=3,
                total_tokens_delta=120,
            )
            await persist_interrupt(
                db,
                run.id,
                claimed.lease_token,
                "cp-refuse-1",
                InterruptKind.TOOL_APPROVAL,
                {"actions": [{"name": "mcp_delete_row", "call_id": "call-del-1"}]},
            )
            await resolve_interrupt(
                db,
                run.id,
                1,
                "resolve",
                decisions=[{"call_id": "call-del-1", "decision": "reject"}],
            )

        async with env.sessions.begin() as db:
            reclaimed = await claim_run(db, run.id)
            assert reclaimed.lease_token is not None
            await complete_run(db, run.id, reclaimed.lease_token, final_text="已根据你的决定跳过删除操作。")

        async with env.sessions() as db:
            msgs = (
                await db.scalars(
                    select(AgentRunMessage)
                    .where(AgentRunMessage.run_id == run.id, AgentRunMessage.role == "assistant")
                    .order_by(AgentRunMessage.id)
                )
            ).all()
            assert msgs
            final_text = msgs[-1].content
            assert "3 次工具调用已完成；1 项操作已拒绝且未执行。" in final_text
            assert "外部操作结果未知" not in final_text

        # 已清理的旧预算超限失败码必须被 fail_run 拒绝
        async with env.sessions.begin() as db:
            r2 = await create_run(db, 1, input_text="budget-code-check")
            c2 = await claim_run(db, r2.id)
            assert c2.lease_token is not None
            for removed_code in (
                "model_call_budget_exceeded",
                "tool_call_budget_exceeded",
                "token_budget_exceeded",
            ):
                with pytest.raises(ValueError, match="不允许的运行故障类别"):
                    await fail_run(db, r2.id, c2.lease_token, removed_code)
