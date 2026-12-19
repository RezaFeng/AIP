# -*- coding: utf-8 -*-
"""阶段 0B 对外契约基线：覆盖提交、审批中断、成功交付、SSE 游标严格校验与断线重连及确定性步骤取消。"""

from __future__ import annotations

import asyncio
import json
from pathlib import Path
from uuid import uuid4

from pydantic import BaseModel
import pytest
from sqlalchemy import select

from app.core.config import get_config
from app.core.enums.artifact import ArtifactState, ArtifactVisibility
from app.core.enums.common import UserRole
from app.core.enums.run import InterruptKind, InterruptState, RunState
from app.core.enums.tool import RecoveryPolicy, ToolEffect
from app.models.artifact import Artifact
from app.models.run import AgentRun, AgentRunMessage, RunInterrupt
from app.services.artifacts.store import save_deliverable_text
from app.services.runtime.execution import execute_text_run
from app.services.worker.admission import make_single_run_cancel_watcher
from tests.support.ag_ui import VALIDATOR, extract_protocol_frames, parse_sse_frames
from tests.support.models import (
    ScriptedChatModel,
    StepBarrier,
    ai_text,
    ai_tool_calls,
    extract_tool_returns,
    make_test_tool,
    resolved_toolset,
)
from tests.support.s3 import InMemoryS3Client
from tests.support.v2 import TestUserSpec, seed_model, v2_test_env

pytestmark = pytest.mark.slow

_CONTRACT_USERS = (TestUserSpec(id=1, username="contract-user", role=UserRole.USER),)


def _seed_contract_model(db) -> None:
    seed_model(
        db,
        model_id=1,
        provider_id=1,
        provider_name="contract-provider",
        external_id="scripted-v2",
        display_name="Contract Model",
        creator_id=1,
    )


def _assert_subsequence(event_types: list[str], expected_order: tuple[str, ...]) -> None:
    cursor = 0
    for expected in expected_order:
        try:
            idx = event_types.index(expected, cursor)
        except ValueError as exc:
            raise AssertionError(f"事件顺序不满足 {expected_order!r}，实际序列: {event_types!r}") from exc
        cursor = idx + 1


class _ReportArgs(BaseModel):
    title: str


@pytest.mark.anyio
async def test_v2_submit_approval_deliverable_sse_reconnect_and_db_facts(tmp_path: Path, fake_s3: InMemoryS3Client) -> None:
    """固化会话提交、写工具审批中断与放行、交付物落盘、SSE 游标严格校验与断线重连及最终 DB 事实契约。"""
    async with v2_test_env(
        tmp_path,
        db_name="stage0b-lifecycle.db",
        users=_CONTRACT_USERS,
        seed=_seed_contract_model,
        seed_default_agent=True,
    ) as env:
        client = env.client
        headers = env.auth("contract-user")

        created_sess = await client.post("/api/v2/sessions", headers=headers, json={"title": "0B 契约会话"})
        assert created_sess.status_code == 201, created_sess.text
        session_id = created_sess.json()["id"]

        idem_key = str(uuid4())
        sub1 = await client.post(
            f"/api/v2/sessions/{session_id}/runs",
            headers={**headers, "Idempotency-Key": idem_key},
            json={"input_text": "生成并交付核对报告"},
        )
        assert sub1.status_code == 201, sub1.text
        assert sub1.json()["state"] == RunState.QUEUED.value
        run_id = sub1.json()["id"]

        # 相同 Idempotency-Key 重放返回同一 run_id
        sub2 = await client.post(
            f"/api/v2/sessions/{session_id}/runs",
            headers={**headers, "Idempotency-Key": idem_key},
            json={"input_text": "生成并交付核对报告"},
        )
        assert sub2.status_code == 201
        assert sub2.json()["id"] == run_id

        published_artifact_id: dict[str, str] = {}

        async def publish_report(title: str) -> str:
            async with env.sessions.begin() as db:
                info = await save_deliverable_text(
                    db,
                    run_id=run_id,
                    owner_id=1,
                    filename="report.md",
                    text=f"# {title}\n\n核对通过。",
                )
            published_artifact_id["id"] = info["artifact_id"]
            return json.dumps(info, ensure_ascii=False)

        write_tool = make_test_tool(
            "publish_report",
            publish_report,
            args_model=_ReportArgs,
            requires_approval=True,
            effect=ToolEffect.WRITE,
            recovery=RecoveryPolicy.MANUAL,
        )

        async def resolve_tools(_db, _run):
            return resolved_toolset([write_tool])

        def on_model(messages, _settings, _params):
            if not extract_tool_returns(messages):
                return ai_tool_calls([{"id": "call-approve-1", "name": "publish_report", "args": {"title": "阶段0B基线"}}])
            return ai_text("报告已审批并正式交付。")

        # 1) 首次运行在需审批写工具处停在 INTERRUPTED，并验证审批中断 SSE 终结帧 outcome.type == "interrupt"
        paused = await execute_text_run(env.sessions, run_id, ScriptedChatModel(handler=on_model), resolve_tools=resolve_tools)
        assert paused.state == RunState.INTERRUPTED

        interrupts_resp = await client.get(f"/api/v2/runs/{run_id}/interrupts", headers=headers)
        assert interrupts_resp.status_code == 200, interrupts_resp.text
        items = interrupts_resp.json()
        assert len(items) == 1
        interrupt_id = items[0]["id"]
        assert items[0]["kind"] == InterruptKind.TOOL_APPROVAL.value
        assert items[0]["state"] == InterruptState.PENDING.value

        intr_sse = await client.get(f"/api/v2/runs/{run_id}/stream?after=0&stop_at_interrupt=true", headers=headers)
        assert intr_sse.status_code == 200
        intr_protocol = extract_protocol_frames(parse_sse_frames(intr_sse.text), run_id)
        assert intr_protocol
        for _, data in intr_protocol:
            VALIDATOR.validate(data)
        intr_finish = intr_protocol[-1][1]
        assert intr_finish["type"] == "RUN_FINISHED"
        assert intr_finish["outcome"]["type"] == "interrupt"
        assert len(intr_finish["outcome"]["interrupts"]) == 1
        assert intr_finish["outcome"]["interrupts"][0]["id"] == interrupt_id
        assert intr_finish["outcome"]["interrupts"][0]["reason"] == InterruptKind.TOOL_APPROVAL.value

        # 2) 通过公开 API 放行审批并恢复执行直至完成
        resolved = await client.post(
            f"/api/v2/runs/{run_id}/interrupts/{interrupt_id}/resolve",
            headers=headers,
            json={"kind": InterruptKind.TOOL_APPROVAL.value, "decision": "approve"},
        )
        assert resolved.status_code == 200, resolved.text
        assert resolved.json()["state"] == InterruptState.RESOLVED.value

        finished = await execute_text_run(
            env.sessions,
            run_id,
            ScriptedChatModel(handler=on_model),
            resolve_tools=resolve_tools,
            resume=True,
        )
        assert finished.state == RunState.COMPLETED, finished.failure_code
        artifact_id = published_artifact_id["id"]

        # 3) SSE 全量回放与中间游标断线重连：严格校验每帧游标 ID、AG-UI 1.0 Schema、中断与成功 outcome 及重连完整载荷
        full_sse = await client.get(f"/api/v2/runs/{run_id}/stream?after=0", headers=headers)
        assert full_sse.status_code == 200
        assert full_sse.headers["content-type"].startswith("text/event-stream")
        protocol_frames = extract_protocol_frames(parse_sse_frames(full_sse.text), run_id)
        assert len(protocol_frames) >= 2
        frame_seqs = [seq for seq, _ in protocol_frames]
        assert frame_seqs == sorted(frame_seqs) and len(set(frame_seqs)) == len(frame_seqs)
        for _, data in protocol_frames:
            VALIDATOR.validate(data)
        event_types = [str(data["type"]) for _, data in protocol_frames]
        _assert_subsequence(
            event_types,
            ("RUN_STARTED", "TOOL_CALL_START", "TOOL_CALL_END", "RUN_FINISHED", "TOOL_CALL_RESULT", "TEXT_MESSAGE_CONTENT", "RUN_FINISHED"),
        )
        assert event_types[-1] == "RUN_FINISHED"
        assert protocol_frames[-1][1]["outcome"]["type"] == "success"
        finish_outcomes = [data["outcome"]["type"] for _, data in protocol_frames if data["type"] == "RUN_FINISHED"]
        assert finish_outcomes == ["interrupt", "success"]

        # 验证解析器对错误/缺失游标 ID 严格拒绝（绝不静默跳过）
        with pytest.raises(AssertionError):
            extract_protocol_frames([("wrong-run:1", None, protocol_frames[0][1])], run_id)
        with pytest.raises(AssertionError):
            extract_protocol_frames([(None, None, protocol_frames[0][1])], run_id)

        # 验证服务端同样拒绝错误 run_id 的 Last-Event-ID
        bad_cursor = await client.get(
            f"/api/v2/runs/{run_id}/stream",
            headers={**headers, "Last-Event-ID": "other-run:1"},
        )
        assert bad_cursor.status_code == 400

        mid_cursor = frame_seqs[len(frame_seqs) // 2]
        expected_tail = [(seq, data) for seq, data in protocol_frames if seq > mid_cursor]
        assert expected_tail

        resumed_by_query = await client.get(f"/api/v2/runs/{run_id}/stream?after={mid_cursor}", headers=headers)
        assert resumed_by_query.status_code == 200
        assert extract_protocol_frames(parse_sse_frames(resumed_by_query.text), run_id) == expected_tail

        resumed_by_header = await client.get(
            f"/api/v2/runs/{run_id}/stream",
            headers={**headers, "Last-Event-ID": f"{run_id}:{mid_cursor}"},
        )
        assert resumed_by_header.status_code == 200
        assert extract_protocol_frames(parse_sse_frames(resumed_by_header.text), run_id) == expected_tail

        # 4) 交付物下载、离线 S3 字节存储与最终 DB 事实校验
        dl = await client.get(f"/api/v2/artifacts/{artifact_id}/content", headers=headers)
        assert dl.status_code == 200
        assert "阶段0B基线" in dl.text

        async with env.sessions() as db:
            run_row = await db.get(AgentRun, run_id)
            assert run_row is not None and run_row.state == RunState.COMPLETED
            intr_row = await db.get(RunInterrupt, interrupt_id)
            assert intr_row is not None and intr_row.state == InterruptState.RESOLVED
            art_row = await db.get(Artifact, artifact_id)
            assert art_row is not None and art_row.state == ArtifactState.READY
            assert art_row.visibility == ArtifactVisibility.DELIVERABLE.value
            bucket = get_config().ARTIFACT_S3_BUCKET or "y-point"
            listed = fake_s3.list_objects_v2(Bucket=bucket).get("Contents", [])
            matched_keys = [item["Key"] for item in listed if item["Key"].endswith(art_row.storage_key)]
            assert len(matched_keys) == 1
            s3_obj = fake_s3.get_object(Bucket=bucket, Key=matched_keys[0])
            assert "阶段0B基线" in s3_obj["Body"].read().decode("utf-8")
            msgs = list((await db.scalars(select(AgentRunMessage).where(AgentRunMessage.run_id == run_id))).all())
            roles = {m.role for m in msgs}
            assert {"user", "assistant"} <= roles


@pytest.mark.anyio
async def test_v2_deterministic_mid_step_cancel_via_barrier(tmp_path: Path) -> None:
    """使用 StepBarrier 确定性暂停工具步骤并触发 HTTP 取消，零 sleep 碰撞验证终态收敛与 cancelled 协议结果。"""
    async with v2_test_env(
        tmp_path,
        db_name="stage0b-cancel.db",
        users=_CONTRACT_USERS,
        seed=_seed_contract_model,
        seed_default_agent=True,
    ) as env:
        client = env.client
        headers = env.auth("contract-user")

        sess = await client.post("/api/v2/sessions", headers=headers, json={"title": "0B 取消契约"})
        assert sess.status_code == 201
        session_id = sess.json()["id"]

        sub = await client.post(
            f"/api/v2/sessions/{session_id}/runs",
            headers={**headers, "Idempotency-Key": str(uuid4())},
            json={"input_text": "运行可中断步骤"},
        )
        assert sub.status_code == 201
        run_id = sub.json()["id"]

        barrier = StepBarrier()

        async def slow_step() -> str:
            await barrier.pause()
            return "never-reached"

        step_tool = make_test_tool("slow_step", slow_step)

        async def resolve_tools(_db, _run):
            return resolved_toolset([step_tool])

        model = ScriptedChatModel(
            responses=[
                ai_tool_calls([{"id": "call-cancel-1", "name": "slow_step", "args": {}}]),
                ai_text("不应该到达"),
            ]
        )

        exec_task = asyncio.create_task(
            execute_text_run(
                env.sessions,
                run_id,
                model,
                resolve_tools=resolve_tools,
                cancel_poll_seconds=0.05,
                cancel_watcher=make_single_run_cancel_watcher,
            )
        )
        try:
            await barrier.wait_reached(timeout=5.0)
            cancel_resp = await client.post(f"/api/v2/runs/{run_id}/cancel", headers=headers)
            assert cancel_resp.status_code == 200, cancel_resp.text
            assert cancel_resp.json()["state"] in (RunState.CANCEL_REQUESTED.value, RunState.CANCELLED.value)
            final_run = await asyncio.wait_for(exec_task, timeout=5.0)
        finally:
            barrier.release()
            if not exec_task.done():
                exec_task.cancel()

        assert final_run.state == RunState.CANCELLED
        run_get = await client.get(f"/api/v2/runs/{run_id}", headers=headers)
        assert run_get.status_code == 200
        assert run_get.json()["state"] == RunState.CANCELLED.value

        sse = await client.get(f"/api/v2/runs/{run_id}/stream?after=0", headers=headers)
        assert sse.status_code == 200
        cancel_protocol = extract_protocol_frames(parse_sse_frames(sse.text), run_id)
        assert cancel_protocol
        for _, data in cancel_protocol:
            VALIDATOR.validate(data)
        cancel_events = [data for _, data in cancel_protocol]
        cancel_types = [str(data["type"]) for data in cancel_events]
        _assert_subsequence(cancel_types, ("RUN_STARTED", "TOOL_CALL_START", "RUN_FINISHED"))
        assert cancel_events[-1]["type"] == "RUN_FINISHED"
        assert cancel_events[-1]["outcome"]["type"] == "cancelled"
