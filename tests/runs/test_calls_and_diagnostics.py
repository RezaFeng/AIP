# -*- coding: utf-8 -*-
"""验证工具调用摘要过滤与运行诊断证据窗口汇总。"""

import asyncio
import httpx
import os
from datetime import datetime, timedelta
from pathlib import Path
from sqlalchemy import update
from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine
from uuid import uuid4
from app.core.enums.run import (
    InterruptKind,
    RunCallKind,
    RunCallStatus,
    RunDiagnosticPhase as Phase,
    RunDiagnosticReason as Reason,
    RunEventType,
    RunEventType as Event,
    RunState,
)
from app.core.security import get_current_admin
from app.db.session import get_db_session
from app.main import app
from app.models.agent import AgentConfig, AgentShare
from app.models.auth import Admin
from app.models.base import Base, shanghai_datetime, shanghai_now
from app.models.run import AgentRun, AgentRunEvent
from app.models.session import AgentSession
from app.services.runs.events import append_model_attempt, append_tool_event
from app.services.runs.interrupts import persist_interrupt, resolve_interrupt
from app.services.runs.lifecycle import (
    acknowledge_cancel,
    allocate_event_sequences,
    claim_run,
    complete_run,
    create_run,
    expire_queued_runs,
    get_event_seq,
    request_cancel,
    resume_interrupted_run,
)
from app.services.runs.queries import ACTIVE_EVENT_LIMIT, load_run_calls, read_run_diagnostics
from app.services.worker.monitor import inspect_worker_status, register_worker
from tests.support.ag_ui import read_thread_messages


# ── test_run_calls ──

async def add_event(
    db,
    run,
    call_id: str,
    name: str,
    event_type: RunEventType,
    *,
    call_kind: RunCallKind | None = None,
    display_name: str | None = None,
) -> None:
    sequence = await allocate_event_sequences(db, run.id, 1)
    details = (
        {
            "version": 1,
            "call_kind": call_kind,
            "display_name": display_name,
        }
        if call_kind is not None or display_name is not None
        else None
    )
    db.add(
        AgentRunEvent(
            run_id=run.id,
            sequence=sequence,
            protocol_version=1,
            event_type=event_type,
            state=RunState.RUNNING,
            tool_call_id=call_id,
            tool_name=name,
            content="不应公开的参数和正文",
            details=details,
        ),
    )


def test_call_summary_status_names_and_permissions(tmp_path: Path) -> None:
    """实际调用才展示，保留重复调用结果。"""

    async def exercise() -> None:
        """使用隔离数据库检查历史调用摘要与权限隔离。"""
        engine = create_async_engine(f"sqlite+aiosqlite:///{tmp_path / 'calls.db'}")
        sessions = async_sessionmaker(engine, expire_on_commit=False)
        try:
            async with engine.begin() as connection:
                await connection.run_sync(Base.metadata.create_all)
            async with sessions.begin() as db:
                db.add_all(
                    [
                        Admin(id=1, username="caller", password="unused-test-hash", status=1, is_deleted=0),
                        Admin(id=2, username="other", password="unused-test-hash", status=1, is_deleted=0),
                    ],
                )
                run = await create_run(db, 1)
                untouched = await create_run(db, 1)
                active = await create_run(db, 1)
                foreign = await create_run(db, 2)
                run.state = RunState.FAILED
                active.state = RunState.RUNNING
                for name, result, call_kind, display_name in [
                    ("load_skill", RunEventType.TOOL_COMPLETED, RunCallKind.SKILL, "travel-policy@v2"),
                    ("user_tool_8_calculate_cost", RunEventType.TOOL_FAILED, RunCallKind.TOOL, "calculate_cost"),
                    ("user_tool_8_calculate_cost", RunEventType.TOOL_COMPLETED, RunCallKind.TOOL, "calculate_cost"),
                    ("list_session_files", None, RunCallKind.TOOL, "list_session_files"),
                ]:
                    call_id = str(uuid4())
                    await add_event(db, run, call_id, name, RunEventType.TOOL_STARTED, call_kind=call_kind, display_name=display_name)
                    if result:
                        await add_event(db, run, call_id, name, result, call_kind=call_kind, display_name=display_name)
                await add_event(db, active, str(uuid4()), "load_skill", RunEventType.TOOL_STARTED, call_kind=RunCallKind.SKILL, display_name="live@v1")
                await add_event(db, foreign, str(uuid4()), "private-tool", RunEventType.TOOL_FAILED)
            async with sessions() as db:
                calls = await load_run_calls(db, 1, [run.id, untouched.id, active.id, foreign.id])
                rows = calls[run.id]
                assert [row.name for row in rows] == [
                    "travel-policy@v2",
                    "calculate_cost",
                    "calculate_cost",
                    "list_session_files",
                ]
                assert [row.status for row in rows] == [
                    RunCallStatus.SUCCEEDED,
                    RunCallStatus.FAILED,
                    RunCallStatus.SUCCEEDED,
                    RunCallStatus.INTERRUPTED,
                ]
                assert [row.kind for row in rows] == ["skill", "tool", "tool", "tool"]
                assert len({row.call_id for row in rows}) == 4
                assert [row.sequence for row in rows] == sorted(row.sequence for row in rows)
                assert untouched.id not in calls
                assert foreign.id not in calls
                assert calls[active.id][0].status == RunCallStatus.RUNNING
                assert "不应公开" not in str([row.model_dump() for row in rows])
                assert await load_run_calls(db, 1, []) == {}
        finally:
            await engine.dispose()

    asyncio.run(exercise())


def test_call_api_and_session_history_authorization(tmp_path: Path, monkeypatch) -> None:
    """正式路由隔离运行所有者，消息批量携带调用，Agent 撤权立即拒绝。"""

    async def exercise() -> None:
        """通过真实 HTTP 路由检查摘要及无最终回答轮次的恢复数据。"""
        engine = create_async_engine(f"sqlite+aiosqlite:///{tmp_path / 'call-api.db'}")
        sessions = async_sessionmaker(engine, expire_on_commit=False)
        actor_id = 1
        try:
            async with engine.begin() as connection:
                await connection.run_sync(Base.metadata.create_all)
            async with sessions.begin() as db:
                db.add_all(
                    [
                        Admin(id=1, username="caller", password="unused-test-hash", status=1, is_deleted=0),
                        Admin(id=2, username="other", password="unused-test-hash", status=1, is_deleted=0),
                    ],
                )
                db.add(AgentConfig(id=1, owner_id=2, name="共享助手", default_model_id=1))
                share = AgentShare(agent_id=1, user_id=1)
                db.add(share)
                session = AgentSession(id=str(uuid4()), owner_id=1, agent_id=1, thread_id=str(uuid4()), title="调用历史")
                db.add(session)
                run = await create_run(db, 1, input_text="请检索")
                run.agent_id = 1
                run.session_id = session.id
                claimed = await claim_run(db, run.id)
                call_id = str(uuid4())
                await add_event(db, run, call_id, "load_skill", RunEventType.TOOL_STARTED, call_kind=RunCallKind.SKILL, display_name="policy@v1")
                await add_event(db, run, call_id, "load_skill", RunEventType.TOOL_COMPLETED, call_kind=RunCallKind.SKILL, display_name="policy@v1")
                run.reported_total_tokens = 1250
                reasoning_seq = await allocate_event_sequences(db, run.id, 1)
                db.add(
                    AgentRunEvent(
                        run_id=run.id,
                        sequence=reasoning_seq,
                        event_type=RunEventType.REASONING_DELTA,
                        state=RunState.RUNNING,
                        content="模型公开返回的思考",
                    ),
                )
                await complete_run(db, run.id, claimed.lease_token, final_text="完成")
                failed = await create_run(db, 1, input_text="失败轮次")
                failed.agent_id = 1
                failed.session_id = session.id
                failed.state = RunState.FAILED
                await add_event(db, failed, str(uuid4()), "user_tool_1_broken", RunEventType.TOOL_FAILED, call_kind=RunCallKind.TOOL, display_name="broken")

            async def database():
                """将正式 API 绑定到本测试的隔离数据库。"""
                async with sessions() as db:
                    yield db

            async def actor():
                """仅替换登录身份，保留业务层所有权与 Agent 授权检查。"""
                return Admin(id=actor_id, username="caller")

            monkeypatch.setitem(app.dependency_overrides, get_db_session, database)
            monkeypatch.setitem(app.dependency_overrides, get_current_admin, actor)
            async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://test") as client:
                response = await client.get(f"/api/v1/runs/{run.id}/calls")
                assert response.status_code == 200, response.text
                assert response.headers["cache-control"] == "no-store"
                row = response.json()["data"][0]
                assert row["name"] == "policy@v1" and row["status"] == "succeeded"
                assert set(row) == {
                    "call_id",
                    "kind",
                    "name",
                    "status",
                    "sequence",
                    "task_id",
                    "started_at",
                    "finished_at",
                    "elapsed_ms",
                    "failure_code",
                    "failure_reason",
                }
                history = await read_thread_messages(client, f"/api/v1/agents/1/sessions/{session.id}/messages")
                assert history.status_code == 200, history.text
                messages = history.json()["data"]
                assert len(messages) == 3
                assert all(message["calls"] for message in messages)
                answer = next(message for message in messages if message["role"] == "assistant")
                assert answer["reasoning_content"] == "模型公开返回的思考"
                assert answer["metrics"]["total_tokens"] == 1250
                assert answer["metrics"]["elapsed_ms"] >= 0
                assert "不应公开的参数和正文" not in history.text
                assert messages[-1]["role"] == "user" and messages[-1]["calls"][0]["status"] == "failed"
                totals_url = f"/api/v1/agents/1/sessions/{session.id}/metrics"
                totals = await client.get(totals_url)
                assert totals.status_code == 200, totals.text
                assert totals.headers["cache-control"] == "no-store"
                assert totals.json()["data"]["run_count"] == 2
                assert totals.json()["data"]["total_tokens"] == 1250
                assert totals.json()["data"]["missing_duration_runs"] == 1
                assert messages[-1]["calls"][0]["failure_reason"] == "本次调用失败，历史记录未保存具体原因。"
                actor_id = 2
                assert (await client.get(totals_url)).status_code == 404
                assert (await client.get(f"/api/v1/runs/{run.id}/calls")).status_code == 404
                actor_id = 1
                assert (await client.get(f"/api/v1/runs/{run.id}")).json()["data"]["diagnostics"]["phase"] == "terminal"
                async with sessions.begin() as db:
                    await db.delete(await db.get(AgentShare, share.id))
                denied = await client.get(f"/api/v1/runs/{run.id}")
                assert denied.status_code == 404 and denied.json()["code"] == 10002
                assert (await client.get(f"/api/v1/runs/{run.id}/calls")).status_code == 404
                assert (await read_thread_messages(client, f"/api/v1/agents/1/sessions/{session.id}/messages")).status_code == 404
                assert (await client.get(totals_url)).status_code == 404
        finally:
            await engine.dispose()

    asyncio.run(exercise())


# ── test_run_diagnostics ──

def test_run_diagnostics_phases(tmp_path: Path) -> None:
    """按真实运行转换验证等待、领取、重试、并行调用、审批及取消。"""

    async def exercise() -> None:
        """从已提交的运行和事件读取各阶段诊断。"""
        engine = create_async_engine(f"sqlite+aiosqlite:///{tmp_path / 'phases.db'}")
        sessions = async_sessionmaker(engine, expire_on_commit=False)
        try:
            async with engine.begin() as connection:
                await connection.run_sync(Base.metadata.create_all)
            async with sessions.begin() as db:
                run = await create_run(db, 1)
                timed_out = await create_run(db, 1)
                created = shanghai_datetime(run.create_time)
                runs = AgentRun.__table__
                await db.execute(update(runs).where(runs.c.id == timed_out.id).values(queue_expires_at=shanghai_now(naive=True) - timedelta(seconds=1)))

            async def diagnostic(run_id: str = run.id, *, now: datetime | None = None):
                """从独立事务读取当前诊断。"""
                async with sessions() as db:
                    return await read_run_diagnostics(db, await db.get(AgentRun, run_id), now=now)

            assert (await diagnostic(now=created + timedelta(seconds=1))).queue_wait_ms == 1000
            assert (await diagnostic(now=created + timedelta(seconds=15))).queue_wait_ms == 15000
            assert (await diagnostic(timed_out.id)).reason_code == Reason.QUEUE_DEADLINE_REACHED
            async with sessions.begin() as db:
                assert await expire_queued_runs(db) == 1
                active = await claim_run(db, run.id)
                token = active.lease_token
                await register_worker(db, "diagnostics-worker")
            expired_queue = await diagnostic(timed_out.id)
            assert expired_queue.phase == Phase.TERMINAL and expired_queue.queue_wait_ms is not None
            first_claim = await diagnostic()
            assert first_claim.phase == Phase.UNKNOWN and first_claim.reason_code == Reason.INSUFFICIENT_EVIDENCE
            assert first_claim.queue_wait_ms is not None
            async with sessions() as previous_view:
                before_attempt = await previous_view.get(AgentRun, run.id)
                before_seq = await get_event_seq(previous_view, run.id)
                async with sessions.begin() as db:
                    attempt = await append_model_attempt(db, run.id, token, Event.MODEL_ATTEMPT_STARTED)
                assert (await read_run_diagnostics(previous_view, before_attempt, through_sequence=before_seq)).phase == Phase.UNKNOWN
            waiting = await diagnostic()
            assert waiting.phase == Phase.WAITING_FOR_MODEL
            async with sessions.begin() as db:
                await append_model_attempt(db, run.id, token, Event.MODEL_ATTEMPT_RESPONDING, attempt)
            responding = await diagnostic()
            assert responding.phase == Phase.MODEL_RESPONDING and responding.phase_started_at >= waiting.phase_started_at
            async with sessions.begin() as db:
                await append_model_attempt(db, run.id, token, Event.MODEL_ATTEMPT_FINISHED, attempt)
            assert (await diagnostic()).phase == Phase.UNKNOWN
            call_a, call_b = str(uuid4()), str(uuid4())
            async with sessions.begin() as db:
                for call in (call_a, call_b):
                    await append_tool_event(db, run.id, token, Event.TOOL_STARTED, call, "tool")
                await append_tool_event(db, run.id, token, Event.TOOL_COMPLETED, call_a, "tool")
            assert (await diagnostic()).phase == Phase.EXECUTING_TOOL
            async with sessions.begin() as db:
                interrupt = await persist_interrupt(
                    db,
                    run.id,
                    token,
                    "checkpoint",
                    InterruptKind.TOOL_APPROVAL,
                    {
                        "actions": [
                            {
                                "name": "tool",
                                "arguments_hash": "a" * 64,
                            },
                        ],
                    },
                )
                assert interrupt.expires_at is None
            assert (await diagnostic()).phase == Phase.INTERRUPTED
            async with sessions.begin() as db:
                await resolve_interrupt(db, run.id, 1, "approve")
                resumed = await resume_interrupted_run(db, run.id)
            assert resumed is not None
            assert (await diagnostic()).phase == Phase.UNKNOWN
            assert (await diagnostic()).queue_wait_ms == first_claim.queue_wait_ms
            lease_deadline = shanghai_datetime(resumed.lease_expires_at)
            async with sessions() as db:
                assert (await inspect_worker_status(db))["worker_available"]
            assert (await diagnostic(now=lease_deadline)).phase == Phase.EXECUTOR_LEASE_EXPIRED
            async with sessions.begin() as db:
                await request_cancel(db, run.id, 1)
            cancelling = await diagnostic(now=lease_deadline)
            assert cancelling.phase == Phase.CANCELLING and cancelling.reason_code == Reason.LEASE_EXPIRED
            async with sessions.begin() as db:
                await acknowledge_cancel(db, run.id, resumed.lease_token)
            assert (await diagnostic()).phase == Phase.TERMINAL
        finally:
            await engine.dispose()

    asyncio.run(exercise())


def test_worker_metrics_window(tmp_path: Path) -> None:
    """以固定时刻验证半开窗口、去重、无样本及工具证据配对。"""

    async def exercise() -> None:
        """可选使用已迁移的独立 PostgreSQL 测试库执行相同查询。"""
        test_url = os.environ.get("IT01_METRICS_TEST_URL")
        engine = create_async_engine(test_url or f"sqlite+aiosqlite:///{tmp_path / 'metrics.db'}")
        sessions = async_sessionmaker(engine, expire_on_commit=False)
        end = datetime(2026, 12, 1, 9, 30)
        start = end - timedelta(minutes=15)
        try:
            if not test_url:
                async with engine.begin() as connection:
                    await connection.run_sync(Base.metadata.create_all)
            async with sessions() as db:
                empty = await inspect_worker_status(db, now=end)
                assert empty["run_sample_count"] == 0 and empty["run_failure_rate"] is None
                assert empty["tool_sample_count"] == 0 and empty["avg_tool_duration_ms"] is None
                events = []

                def event(run_id, sequence, timestamp, *, state=RunState.RUNNING, kind=Event.STATE, call_id=None):
                    """构造固定时间的历史源事件。"""
                    events.append(
                        AgentRunEvent(run_id=run_id, sequence=sequence, create_time=timestamp, state=state, event_type=kind, tool_call_id=call_id),
                    )

                event("completed", 1, start, state=RunState.COMPLETED)
                event("duplicate", 1, start, state=RunState.FAILED)
                event("duplicate", 2, start, state=RunState.FAILED)
                event("timeout", 1, start, state=RunState.TIMED_OUT)
                event("cancelled", 1, start, state=RunState.CANCELLED)
                event("outside", 1, end, state=RunState.COMPLETED)
                event("tool", 1, start - timedelta(seconds=2), kind=Event.TOOL_STARTED, call_id="a")
                event("tool", 2, start, kind=Event.TOOL_FAILED, call_id="a")
                event("tool", 3, start + timedelta(seconds=1), kind=Event.TOOL_FAILED, call_id="a")
                event("tool", 4, start, kind=Event.TOOL_STARTED, call_id="b")
                event("tool", 5, end, kind=Event.TOOL_COMPLETED, call_id="b")
                event("tool", 6, start, kind=Event.TOOL_FAILED, call_id="missing")
                event("tool", 7, start, kind=Event.TOOL_STARTED, call_id="missing")
                for sequence in range(8, ACTIVE_EVENT_LIMIT + 19):
                    event("tool", sequence, start, kind=Event.TEXT_DELTA)
                db.add_all(events)
                await db.flush()
                status = await inspect_worker_status(db, now=shanghai_datetime(end))
                assert status["run_sample_count"] == 3 and status["run_failure_rate"] == 2 / 3
                assert status["tool_sample_count"] == 1 and status["avg_tool_duration_ms"] == 2000
                assert status["window_started_at"] == shanghai_datetime(start)
                assert status["window_ended_at"] == shanghai_datetime(end)
        finally:
            await engine.dispose()

    asyncio.run(exercise())
