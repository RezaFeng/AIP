# -*- coding: utf-8 -*-
"""运行与流式域 v2 测试：Run 查询/取消、SSE 线契约（含子代理复用与产物通知）、步骤快照分叉、评测样本提取与中断解决。"""

import asyncio
from datetime import timedelta
import json
from pathlib import Path
import time
from types import SimpleNamespace
from uuid import uuid4

import pytest
from redis.exceptions import RedisError
from sqlalchemy import select

from app.core.enums.artifact import ArtifactVisibility
from app.core.enums.common import UserRole
from app.core.enums.run import InterruptKind, InterruptState, RunState
from app.core.security import utc_now
from app.models.auth import Admin, AuthSession
from app.models.run import AgentRun, RunInterrupt, RunStepSnapshot
from app.services.artifacts.store import stage_generated_artifact
from app.services.harness.engine import execute_text_run
from app.services.runs.interrupts import persist_interrupt
from app.services.runs.lifecycle import claim_run, complete_run, create_run
import app.services.runs.streaming.bus as bus_module
import app.services.runs.streaming.sse as sse_module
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
):
    """验证 GET /api/v2/runs/{id}/stream?include_children=true 输出完整 nashu-aip SSE 线契约与 Last-Event-ID 续传。"""
    async with v2_test_env(
        tmp_path,
        db_name="runs-sse.db",
        users=_RUNS_USERS,
        seed_default_model=True,
        seed_default_agent=True,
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

        # 1. 标准 @ag-ui/core 1.0 协议帧（带 id: {run_id}:{seq}）严格 1-based 连续递增且全部通过官方 JSON Schema 校验
        proto_blocks = [b for b in blocks if "event" not in b and "id" in b]
        assert proto_blocks, blocks
        parent_seqs = [int(b["id"].split(":", 1)[1]) for b in proto_blocks]
        assert parent_seqs == list(range(1, len(proto_blocks) + 1))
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
        child_seqs = [int(frame["sequence"]) for frame in child_frames]
        assert child_seqs == list(range(1, len(child_frames) + 1))
        for frame in child_frames:
            VALIDATOR.validate(frame["event"])
        assert child_frames[-1]["event"]["type"] == "RUN_FINISHED"

        assert "y-point.subagent-resource" in by_event
        assert {"runId": child_id, "artifactId": child_art.id} in by_event["y-point.subagent-resource"]

        # 3. Last-Event-ID 增量续传（中间续传 + 末尾续传）与非法游标校验
        mid_resumed = await client.get(
            f"/api/v2/runs/{parent_id}/stream",
            headers={**user_h, "Last-Event-ID": f"{parent_id}:1"},
        )
        assert mid_resumed.status_code == 200
        mid_protos = [b for b in _parse_sse_blocks(mid_resumed.text) if "event" not in b and "id" in b]
        assert [int(b["id"].split(":", 1)[1]) for b in mid_protos] == list(range(2, len(proto_blocks) + 1))

        last_proto_id = proto_blocks[-1]["id"]
        resumed = await client.get(
            f"/api/v2/runs/{parent_id}/stream",
            headers={**user_h, "Last-Event-ID": last_proto_id},
        )
        assert resumed.status_code == 200
        resumed_protos = [b for b in _parse_sse_blocks(resumed.text) if "event" not in b and "id" in b]
        assert resumed_protos == []

        overflow_cursor = await client.get(
            f"/api/v2/runs/{parent_id}/stream?after={len(proto_blocks) + 1}",
            headers=user_h,
        )
        assert overflow_cursor.status_code == 400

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


class _FakePubSub:
    """内存伪造 Redis Pub/Sub，验证单通道复用与断连重连。"""

    def __init__(self, redis: "_FakeRedis") -> None:
        self._redis = redis
        self.channels: set[str] = set()
        self.queue: asyncio.Queue[dict] = asyncio.Queue()
        self.closed = False
        self.fail_next_get = False

    async def subscribe(self, *channels: str) -> None:
        self.channels.update(channels)
        self._redis.active_pubsubs.add(self)
        self._redis.subscribed_event.set()

    async def unsubscribe(self, *channels: str) -> None:
        for ch in channels:
            self.channels.discard(ch)
        if not self.channels:
            self._redis.active_pubsubs.discard(self)

    async def get_message(self, *, ignore_subscribe_messages: bool = False, timeout: float = 0.0) -> dict | None:
        if self.fail_next_get:
            self.fail_next_get = False
            raise RedisError("simulated pubsub disconnect")
        try:
            return await asyncio.wait_for(self.queue.get(), timeout=max(0.01, timeout))
        except TimeoutError:
            return None

    async def aclose(self) -> None:
        self.closed = True
        self._redis.active_pubsubs.discard(self)


class _FakePipeline:
    """内存伪造 Redis Pipeline，验证单 RTT 批量 xadd + expire + publish。"""

    def __init__(self, redis: "_FakeRedis", *, transaction: bool = True) -> None:
        self._redis = redis
        self.transaction = transaction
        self._ops: list[tuple] = []

    async def __aenter__(self) -> "_FakePipeline":
        return self

    async def __aexit__(self, exc_type, exc, tb) -> None:
        return None

    def xadd(self, stream_key: str, fields: dict, *, maxlen: int | None = None, approximate: bool = True) -> "_FakePipeline":
        self._ops.append(("xadd", stream_key, fields))
        return self

    def expire(self, stream_key: str, ttl: int) -> "_FakePipeline":
        self._ops.append(("expire", stream_key, ttl))
        return self

    def publish(self, channel: str, message: str) -> "_FakePipeline":
        self._ops.append(("publish", channel, message))
        return self

    async def execute(self) -> list:
        self._redis.pipeline_execute_calls += 1
        out: list = []
        for op in self._ops:
            kind = op[0]
            if kind == "xadd":
                _, stream_key, fields = op
                seq = self._redis.seq_by_stream.get(stream_key, 0) + 1
                self._redis.seq_by_stream[stream_key] = seq
                eid = f"{seq}-0".encode("ascii")
                raw_fields = {
                    (k.encode("ascii") if isinstance(k, str) else k): (v.encode("utf-8") if isinstance(v, str) else v)
                    for k, v in fields.items()
                }
                self._redis.streams.setdefault(stream_key, []).append((eid, raw_fields))
                out.append(eid)
            elif kind == "expire":
                _, stream_key, ttl = op
                self._redis.ttls[stream_key] = ttl
                out.append(True)
            elif kind == "publish":
                _, channel, message = op
                delivered = 0
                for ps in list(self._redis.active_pubsubs):
                    if channel in ps.channels:
                        ps.queue.put_nowait(
                            {
                                "type": "message",
                                "channel": channel.encode("utf-8"),
                                "data": message.encode("utf-8"),
                            }
                        )
                        delivered += 1
                out.append(delivered)
        self._ops.clear()
        return out


class _FakeRedis:
    """内存伪造异步 Redis：断言从不调用阻塞 XREAD 并追踪共享 Pub/Sub 连接数。"""

    def __init__(self) -> None:
        self.streams: dict[str, list[tuple[bytes, dict[bytes, bytes]]]] = {}
        self.seq_by_stream: dict[str, int] = {}
        self.ttls: dict[str, int] = {}
        self.active_pubsubs: set[_FakePubSub] = set()
        self.pubsub_created_count = 0
        self.pipeline_execute_calls = 0
        self.xread_calls: list[dict] = []
        self.subscribed_event = asyncio.Event()

    def pubsub(self) -> _FakePubSub:
        self.pubsub_created_count += 1
        return _FakePubSub(self)

    def pipeline(self, *, transaction: bool = True) -> _FakePipeline:
        return _FakePipeline(self, transaction=transaction)

    async def xread(self, streams: dict[str, str], count: int | None = None, block: int | None = None) -> list:
        self.xread_calls.append({"streams": dict(streams), "count": count, "block": block})
        assert block is None, f"禁止阻塞式 XREAD，收到 block={block}"
        response: list = []
        for key, cursor in streams.items():
            after_seq = int(cursor.split("-", 1)[0]) if cursor and cursor[0].isdigit() else 0
            matched = [
                (eid, fields)
                for eid, fields in self.streams.get(key, ())
                if int(eid.decode("ascii").split("-", 1)[0]) > after_seq
            ]
            if count is not None:
                matched = matched[:count]
            if matched:
                response.append((key.encode("utf-8"), matched))
        return response


@pytest.mark.anyio
async def test_redis_stream_hub_multiplexes_subscriptions_without_blocking_xread(monkeypatch: pytest.MonkeyPatch):
    """验证多并发 SSE 订阅共享 1 条 Pub/Sub 通道、零阻塞 XREAD、即时唤醒、断连恢复且无订阅泄露。"""
    fake_redis = _FakeRedis()

    async def _fake_pool():
        return fake_redis

    bus_module.reset_stream_hub()
    monkeypatch.setattr(bus_module, "get_redis_pool", _fake_pool)
    monkeypatch.setattr(bus_module, "_HUB_RECONNECT_BACKOFF_SECONDS", 0.02)

    key_a = bus_module.run_stream_key(f"hub-a-{uuid4().hex[:8]}")
    key_b = bus_module.run_stream_key(f"hub-b-{uuid4().hex[:8]}")
    key_c = bus_module.run_stream_key(f"hub-c-{uuid4().hex[:8]}")

    try:
        async with (
            bus_module.LiveStreamSubscription({key_a: "0-0"}, redis_enabled=True) as sub_a1,
            bus_module.LiveStreamSubscription({key_a: "0-0"}, redis_enabled=True) as sub_a2,
            bus_module.LiveStreamSubscription({key_b: "0-0"}, redis_enabled=True) as sub_b,
        ):
            await asyncio.wait_for(fake_redis.subscribed_event.wait(), timeout=1.0)
            assert fake_redis.pubsub_created_count == 1
            active_ps = next(iter(fake_redis.active_pubsubs))
            assert active_ps.channels == {bus_module._STREAM_NOTIFY_CHANNEL}

            t_a1 = asyncio.create_task(sub_a1.read(timeout=5.0))
            t_a2 = asyncio.create_task(sub_a2.read(timeout=5.0))
            t_b = asyncio.create_task(sub_b.read(timeout=5.0))
            await asyncio.sleep(0.02)

            payload_a = {"kind": "ag_ui", "sequence": 1, "prev_seq": 0, "event": {"type": "RUN_STARTED"}}
            t0 = time.monotonic()
            eid_a = await bus_module.publish_stream_entry(key_a, payload_a, redis_enabled=True)
            res_a1, res_a2 = await asyncio.wait_for(asyncio.gather(t_a1, t_a2), timeout=1.0)
            assert eid_a == "1-0"
            assert time.monotonic() - t0 < 0.5
            assert res_a1 == [(key_a, payload_a)]
            assert res_a2 == [(key_a, payload_a)]
            assert not t_b.done()
            assert fake_redis.pipeline_execute_calls == 1

            payload_b = {"kind": "pg", "sequence": 2, "terminal": True}
            await bus_module.publish_stream_entry(key_b, payload_b, redis_enabled=True, terminal=True)
            res_b = await asyncio.wait_for(t_b, timeout=1.0)
            assert res_b == [(key_b, payload_b)]
            assert fake_redis.ttls[key_b] == bus_module._REDIS_STREAM_TERMINAL_TTL
            assert fake_redis.pipeline_execute_calls == 2

            # 动态增删流与 Pub/Sub 断连自动重连
            await sub_b.add_stream(key_c, last_id="0-0")
            t_c = asyncio.create_task(sub_b.read(timeout=5.0))
            await asyncio.sleep(0.02)
            payload_c = {"kind": "ag_ui", "sequence": 1, "prev_seq": 0, "event": {"type": "RUN_FINISHED"}}
            await bus_module.publish_stream_entry(key_c, payload_c, redis_enabled=True)
            assert await asyncio.wait_for(t_c, timeout=1.0) == [(key_c, payload_c)]
            sub_b.remove_stream(key_c)

            hub = bus_module._STREAM_HUBS[asyncio.get_running_loop()]
            assert key_c not in hub._subscribers

            fake_redis.subscribed_event.clear()
            active_ps.fail_next_get = True
            active_ps.queue.put_nowait({"type": "noop"})
            await asyncio.wait_for(fake_redis.subscribed_event.wait(), timeout=1.0)
            assert fake_redis.pubsub_created_count == 2

            t_reconn = asyncio.create_task(sub_a1.read(timeout=5.0))
            await asyncio.sleep(0.02)
            payload_a2 = {"kind": "ag_ui", "sequence": 2, "prev_seq": 1, "event": {"type": "RUN_FINISHED"}}
            await bus_module.publish_stream_entry(key_a, payload_a2, redis_enabled=True)
            assert await asyncio.wait_for(t_reconn, timeout=1.0) == [(key_a, payload_a2)]

        # 退出所有订阅后，复用中心不残留任何 key 或 Event
        hub = bus_module._STREAM_HUBS[asyncio.get_running_loop()]
        assert hub._subscribers == {}
        assert fake_redis.xread_calls
        assert all(call["block"] is None for call in fake_redis.xread_calls)
    finally:
        await bus_module.close_stream_hub()


@pytest.mark.anyio
async def test_local_stream_bus_delivers_ordered_frames_without_redis(monkeypatch: pytest.MonkeyPatch):
    """验证单机模式（redis_enabled=False）零 Redis 依赖、即时唤醒并严格按序交付帧。"""

    async def _fail_if_called():
        raise AssertionError("redis_enabled=False 不得访问 Redis 连接池")

    monkeypatch.setattr(bus_module, "get_redis_pool", _fail_if_called)

    key = bus_module.run_stream_key(f"local-{uuid4().hex[:8]}")
    try:
        async with bus_module.LiveStreamSubscription({key: "0-0"}, redis_enabled=False) as sub:
            reader = asyncio.create_task(sub.read(timeout=5.0))
            await asyncio.sleep(0.02)

            t0 = time.monotonic()
            for seq in (1, 2, 3):
                await bus_module.publish_stream_entry(
                    key,
                    {"kind": "ag_ui", "sequence": seq, "prev_seq": seq - 1, "event": {"seq": seq}},
                    redis_enabled=False,
                    terminal=(seq == 3),
                )

            received = list(await asyncio.wait_for(reader, timeout=1.0))
            assert time.monotonic() - t0 < 0.5
            while len(received) < 3:
                more = await asyncio.wait_for(sub.read(timeout=1.0), timeout=1.0)
                assert more
                received.extend(more)

            assert [entry["sequence"] for _, entry in received] == [1, 2, 3]
            assert all(stream_k == key for stream_k, _ in received)

        bucket = bus_module._LOCAL_STREAMS.get(key)
        assert bucket is not None and not bucket.waiters
    finally:
        bus_module._LOCAL_STREAMS.pop(key, None)


@pytest.mark.anyio
async def test_sse_auth_recheck_interval_and_immediate_in_memory_expiry(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
):
    """验证 SSE 鉴权 DB 轮询遵循 SSE_AUTH_RECHECK_SECONDS（30s），且过期 JWT 零 DB 立即断流。"""
    assert sse_module.SSE_AUTH_RECHECK_SECONDS == 30.0

    async with v2_test_env(
        tmp_path,
        db_name="sse-auth-recheck.db",
        users=_RUNS_USERS,
    ) as env:
        session_id = str(uuid4())
        async with env.sessions.begin() as db:
            actor = await db.get(Admin, 2)
            assert actor is not None
            db.add(
                AuthSession(
                    id=session_id,
                    admin_id=actor.id,
                    refresh_hash="h" * 64,
                    expires_at=utc_now() + timedelta(hours=1),
                )
            )
            run = await create_run(db, actor.id, input_text="验证 SSE 鉴权频次")
            claimed = await claim_run(db, run.id)
            assert claimed.lease_token is not None
            run_id = run.id
            lease_token = claimed.lease_token

        auth_calls: list[float] = []
        orig_verify = sse_module.verify_auth_session

        async def _spied_verify(*args, **kwargs) -> bool:
            auth_calls.append(time.monotonic())
            return await orig_verify(*args, **kwargs)

        monkeypatch.setattr(sse_module, "verify_auth_session", _spied_verify)

        def _make_request(expires_at: float) -> SimpleNamespace:
            state = SimpleNamespace(
                auth_session_id=session_id,
                auth_token_version=0,
                auth_token_expires_at=expires_at,
            )

            async def _is_disconnected() -> bool:
                return False

            return SimpleNamespace(state=state, is_disconnected=_is_disconnected)

        # 1. 正常流式推送多帧 + 触发 PG 同步时，在 30s 窗口内仅执行初始 1 次 DB 鉴权；缩短阈值后按新阈值复检
        async with env.sessions() as db:
            actor = await db.get(Admin, 2)
            assert actor is not None
            resp = await sse_module.build_run_stream(
                run_id,
                _make_request(time.time() + 300.0),  # type: ignore[arg-type]
                actor,
                db,
                redis_enabled=False,
            )
            iterator = resp.body_iterator.__aiter__()
            first_chunk = await asyncio.wait_for(iterator.__anext__(), timeout=2.0)
            assert "event: y-point.run-state" in first_chunk
            assert len(auth_calls) == 1

            # 推送实时帧与 PG 通知（触发 need_pg_sync），不得再次查询 DB 鉴权
            await bus_module.publish_ag_ui_frame(
                run_id,
                1,
                0,
                {
                    "type": "RUN_STARTED",
                    "threadId": f"thread-{run_id}",
                    "runId": run_id,
                    "timestamp": int(time.time() * 1000),
                    "protocolVersion": "1.0",
                },
                redis_enabled=False,
            )
            frame_chunk = await asyncio.wait_for(iterator.__anext__(), timeout=2.0)
            assert f"id: {run_id}:1" in frame_chunk
            assert len(auth_calls) == 1

            await bus_module.notify_run_event(run_id, sequence=1, redis_enabled=False)
            await asyncio.sleep(0.05)
            assert len(auth_calls) == 1

            # 调整模块常量 SSE_AUTH_RECHECK_SECONDS 后，超时即触发第 2 次 DB 鉴权
            monkeypatch.setattr(sse_module, "SSE_AUTH_RECHECK_SECONDS", 0.05)
            await asyncio.sleep(0.07)
            await bus_module.publish_ag_ui_frame(
                run_id,
                2,
                1,
                {
                    "type": "STEP_STARTED",
                    "stepName": "recheck",
                    "timestamp": int(time.time() * 1000),
                },
                redis_enabled=False,
            )
            second_chunk = await asyncio.wait_for(iterator.__anext__(), timeout=2.0)
            assert f"id: {run_id}:2" in second_chunk
            assert len(auth_calls) == 2

            await iterator.aclose()

        # 2. 恢复 30s 间隔：JWT 在 80ms 后过期，内存即时断流且 0 次额外 DB 鉴权
        monkeypatch.setattr(sse_module, "SSE_AUTH_RECHECK_SECONDS", 30.0)
        auth_calls.clear()
        async with env.sessions() as db:
            actor = await db.get(Admin, 2)
            assert actor is not None
            resp_exp = await sse_module.build_run_stream(
                run_id,
                _make_request(time.time() + 0.08),  # type: ignore[arg-type]
                actor,
                db,
                redis_enabled=False,
            )
            t0 = time.monotonic()
            chunks = [chunk async for chunk in resp_exp.body_iterator]
            elapsed = time.monotonic() - t0
            assert chunks and "event: y-point.run-state" in chunks[0]
            assert elapsed < 0.8
            assert len(auth_calls) == 1

        # 3. 令牌在进入流时即已过期：0 次 DB 鉴权，直接空结束
        auth_calls.clear()
        async with env.sessions() as db:
            actor = await db.get(Admin, 2)
            assert actor is not None
            resp_already_exp = await sse_module.build_run_stream(
                run_id,
                _make_request(time.time() - 1.0),  # type: ignore[arg-type]
                actor,
                db,
                redis_enabled=False,
            )
            chunks_exp = [chunk async for chunk in resp_already_exp.body_iterator]
            assert chunks_exp == []
            assert len(auth_calls) == 0

        async with env.sessions.begin() as db:
            await complete_run(db, run_id, lease_token, final_text="完成")
