# -*- coding: utf-8 -*-
"""验证 Run 查询接口、游标权限与事件流持久化回放。"""

import app.services.runs.streaming.bus as stream_module
import asyncio
import jwt
import os
import pytest
import sqlite3
import subprocess
import sys
from langchain_core.messages import AIMessageChunk
from pathlib import Path
from redis.exceptions import RedisError
from sqlalchemy import select, update
from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine
from types import SimpleNamespace
from unittest.mock import AsyncMock
from app.api.v1.runs import stream_events
from app.core.config import get_config
from app.core.enums.run import RunEventType
from app.core.security import STREAM_COOKIE_NAME
from app.db.session import check_mapped_schema
from app.main import app
from app.models.auth import Admin
from app.models.base import Base
from app.models.run import AgentRun, AgentRunEvent, AgentRunEventSequence, AgentRunPublicHistory
from app.services.harness.engine import stream_graph_events
from app.services.runs.events import RunEventBuffer, append_text_delta, replay_events
from app.services.runs.lifecycle import claim_run, complete_run, create_run, get_event_seq, request_cancel
from app.services.runs.streaming.ag_ui import (
    PUBLIC_HISTORY_PROJECTION_VERSION,
    load_projection,
    register_ag_ui_delivery_hook,
    replay_live_deltas_into_projection,
)
from app.services.runs.streaming.bus import (
    LiveStreamSubscription,
    RunEventSubscription,
    notify_run_event,
    read_uncommitted_live_deltas,
    run_event_channel,
    run_stream_key,
)
from tests.support.ag_ui import environment, sse_events
from tests.support.paths import REPO_ROOT


# ── test_run_api ──

async def completed_run(sessions):
    """持久化带完整 Agent 快照和交付屏障的已完成运行。"""
    async with sessions.begin() as db:
        run = await create_run(
            db,
            1,
            model_id=1,
            agent_id=1,
            session_id="session",
            input_text="公开问题",
            agent_config_version=1,
            agent_system_prompt="",
            agent_temperature=0.1,
            thread_id="checkpoint-thread",
            agent_max_output_tokens=None,
        )
        claimed = await claim_run(db, run.id)
        await append_text_delta(db, run.id, claimed.lease_token, "公开回答")
        await complete_run(db, run.id, claimed.lease_token, final_text="公开回答")
        return run.id


def test_only_ag_ui_conversation_routes_are_exposed() -> None:
    """OpenAPI 不再公开旧提交、审批决定、原始事件或第二套历史接口。"""
    paths = app.openapi()["paths"]
    assert "post" in paths["/api/v1/agents/{agent_id}/ag-ui"]
    assert "get" in paths["/api/v1/agents/{agent_id}/ag-ui/threads/{session_id}"]
    assert "/api/v1/runs" not in paths
    assert "post" not in paths["/api/v1/agents/{agent_id}/sessions/{session_id}/runs"]
    assert "/api/v1/runs/{run_id}/interrupt" in paths
    for path in (
        "/api/v1/runs/{run_id}/approval",
        "/api/v1/runs/{run_id}/approval/decision",
        "/api/v1/runs/{run_id}/events",
        "/api/v1/runs/{run_id}/snapshot",
        "/api/v1/agents/{agent_id}/sessions/{session_id}/messages",
    ):
        assert path not in paths
    assert "protocol" not in {parameter["name"] for parameter in paths["/api/v1/runs/{run_id}/stream"]["get"]["parameters"]}


@pytest.mark.parametrize("secure", [False, True])
def test_stream_ticket_scope_and_resource_authorization(tmp_path: Path, monkeypatch, secure: bool) -> None:
    """验证票据 Cookie 的安全属性、运行范围及资源访问隔离。"""
    monkeypatch.setattr(get_config(), "STREAM_COOKIE_SECURE", secure)

    async def exercise():
        """在真实登录和隔离业务库中执行资源访问场景。"""
        async with environment(tmp_path) as (sessions, client, headers):
            run_id = await completed_run(sessions)
            base = f"/api/v1/runs/{run_id}"
            detail = await client.get(base, headers=headers)
            assert detail.status_code == 200 and detail.headers["cache-control"] == "no-store"
            data = detail.json()["data"]
            assert data["diagnostics"]["phase"] == "terminal"
            assert data["diagnostics"]["observed_at"].endswith("+08:00")
            assert "lease_token" not in data and "checkpoint_id" not in data
            snapshot = await client.get(base + "/ag-ui/snapshot", headers=headers)
            assert "diagnostics" not in snapshot.json()["data"]["run"]
            other = await client.post(
                "/api/v1/auth/login",
                json={
                    "identifier": "ag-ui-other",
                    "password": "StrongPassword123",
                },
            )
            outsider = {
                "Authorization": f"Bearer {other.json()['data']['access_token']}",
            }
            for suffix in ("", "/messages", "/calls", "/interrupt", "/ag-ui/snapshot", "/stream"):
                assert (await client.get(base + suffix, headers=outsider)).status_code == 404
            assert (await client.post(base + "/cancel", headers=outsider)).status_code == 404
            assert (await client.post(base + "/stream-ticket", headers=outsider)).status_code == 404
            assert (await client.get(base)).status_code == 401
            assert (
                await client.get(
                    base + "/stream",
                    params={
                        "access_token": headers["Authorization"].split()[1],
                    },
                )
            ).status_code == 401
            ticket = await client.post(base + "/stream-ticket", headers=headers)
            assert ticket.status_code == 200 and ticket.headers["cache-control"] == "no-store"
            cookie = ticket.headers["set-cookie"]
            assert "HttpOnly" in cookie and "SameSite=strict" in cookie
            assert f"Path=/api/v1/runs/{run_id}/stream" in cookie
            assert ("Secure" in cookie) == secure
            token = ticket.cookies.get(STREAM_COOKIE_NAME)
            stream = await client.get(
                base + "/stream",
                headers={
                    "Cookie": f"{STREAM_COOKIE_NAME}={token}",
                },
            )
            assert stream.status_code == 200
            assert sse_events(stream.text)[0]["type"] == "RUN_STARTED"
            assert sse_events(stream.text)[-1]["type"] == "RUN_FINISHED"
            second = await completed_run(sessions)
            assert (
                await client.get(
                    f"/api/v1/runs/{second}/stream",
                    headers={
                        "Cookie": f"{STREAM_COOKIE_NAME}={token}",
                    },
                )
            ).status_code == 401
            assert (
                await client.get(
                    base,
                    headers={
                        "Cookie": f"{STREAM_COOKIE_NAME}={token}",
                    },
                )
            ).status_code == 401
            messages = (await client.get(base + "/messages", headers=headers)).json()["data"]
            assert [item["content"] for item in messages] == ["公开问题", "公开回答"]
            thread = await client.get("/api/v1/agents/1/ag-ui/threads/session", headers=headers)
            assert thread.headers["cache-control"] == "no-store"
            assert "messageDetails" in thread.json()["data"]

    asyncio.run(exercise())


def test_stream_cursor_validation_and_token_revocation(tmp_path: Path) -> None:
    """验证协议线游标及已建立观察连接的持续撤权检查。"""

    async def exercise():
        """在真实登录和隔离业务库中执行资源访问场景。"""
        async with environment(tmp_path) as (sessions, client, headers):
            run_id = await completed_run(sessions)
            url = f"/api/v1/runs/{run_id}/stream"
            snapshot = (await client.get(f"/api/v1/runs/{run_id}/ag-ui/snapshot", headers=headers)).json()["data"]
            latest = snapshot["latest_sequence"]
            for event_id in ("bad", "another-run:1", f"{run_id}:-1", f"{run_id}:abc", f"{run_id}:" + "9" * 30):
                assert (
                    await client.get(
                        url,
                        headers={
                            **headers,
                            "Last-Event-ID": event_id,
                        },
                    )
                ).status_code == 400
            assert (
                await client.get(
                    url,
                    params={
                        "after": latest + 1,
                    },
                    headers=headers,
                )
            ).status_code == 400
            assert (
                await client.get(
                    url,
                    params={
                        "after": -1,
                    },
                    headers=headers,
                )
            ).status_code == 400
            tail = await client.get(
                url,
                headers={
                    **headers,
                    "Last-Event-ID": f"{run_id}:{latest - 1}",
                },
            )
            assert len(sse_events(tail.text)) == 1
            assert f"id: {run_id}:{latest}" in tail.text
            claims = jwt.decode(
                headers["Authorization"].split()[1],
                options={
                    "verify_signature": False,
                },
            )
            async with sessions() as db:
                state = dict(auth_session_id=claims["sid"], auth_token_version=claims["ver"], auth_token_expires_at=0)
                expired = SimpleNamespace(state=SimpleNamespace(**state), is_disconnected=AsyncMock(return_value=False))
                stream = await stream_events(run_id, expired, after=0, last_event_id=None, actor=SimpleNamespace(id=1), db=db)
                with pytest.raises(StopAsyncIteration):
                    await anext(stream.body_iterator)
                state["auth_token_expires_at"] = claims["exp"]
                live = SimpleNamespace(state=SimpleNamespace(**state), is_disconnected=AsyncMock(return_value=False))
                stream = await stream_events(run_id, live, after=0, last_event_id=None, actor=SimpleNamespace(id=1), db=db)
                assert f"id: {run_id}:1" in await anext(stream.body_iterator)
                async with sessions.begin() as changed:
                    await changed.execute(update(Admin).where(Admin.id == 1).values(token_version=claims["ver"] + 1))
                # Authorization is checked before each source polling batch. Finish the already-loaded batch first.
                async for _ in stream.body_iterator:
                    pass
                assert (await client.get(url, headers=headers)).status_code == 401

    asyncio.run(exercise())


# ── test_run_event_stream ──

def test_stream_buffer_coalesces_deltas_and_bounds_chunks(tmp_path: Path) -> None:
    register_ag_ui_delivery_hook()

    async def exercise() -> None:
        engine = create_async_engine(f"sqlite+aiosqlite:///{tmp_path / 'coalesce.db'}")
        sessions = async_sessionmaker(engine, expire_on_commit=False)
        try:
            async with engine.begin() as connection:
                await connection.run_sync(Base.metadata.create_all)
            async with sessions.begin() as db:
                run = await create_run(db, 1, input_text="coalesce")
                token = (await claim_run(db, run.id)).lease_token

            long_tail = "长" * 2600

            class Runtime:
                async def events(self, invocation):
                    for index in range(25):
                        yield (
                            "messages",
                            (
                                AIMessageChunk(
                                    id="msg-1",
                                    content="",
                                    additional_kwargs={"reasoning_content": f"r{index};"},
                                ),
                                {"langgraph_node": "model"},
                            ),
                        )
                    for index in range(25):
                        yield (
                            "messages",
                            (
                                AIMessageChunk(
                                    id="msg-1",
                                    content=f"c{index},",
                                ),
                                {"langgraph_node": "model"},
                            ),
                        )
                    yield (
                        "messages",
                        (
                            AIMessageChunk(id="msg-1", content=long_tail),
                            {"langgraph_node": "model"},
                        ),
                    )
                    yield ("updates", {"model": {}})

            await stream_graph_events(
                Runtime(),
                {},
                sessions,
                run.id,
                token,
                flush_interval_ms=500,
                flush_max_chars=2048,
            )
            async with sessions.begin() as db:
                await complete_run(db, run.id, token, checkpoint_id="cp-1")
            async with sessions() as db:
                events = await replay_events(db, run.id, 1, limit=200)
                text_events = [item for item in events if item.event_type == RunEventType.TEXT_DELTA]
                reasoning_events = [item for item in events if item.event_type == RunEventType.REASONING_DELTA]
                assert len(text_events) <= 3
                assert len(reasoning_events) == 1
                assert all(len(item.content or "") <= 2048 for item in text_events + reasoning_events)
                assert "".join(item.content or "" for item in text_events) == "".join(f"c{i}," for i in range(25)) + long_tail
                assert "".join(item.content or "" for item in reasoning_events) == "".join(f"r{i};" for i in range(25))
                assert [item.sequence for item in events] == list(range(1, len(events) + 1))
                assert await get_event_seq(db, run.id) == len(events)
                cached = await db.get(AgentRunPublicHistory, run.id)
                assert cached is not None
                assert cached.event_seq == len(events)
                assert cached.projection_version == PUBLIC_HISTORY_PROJECTION_VERSION
                assert any(msg.get("role") == "assistant" and long_tail in (msg.get("content") or "") for msg in cached.messages)
        finally:
            await engine.dispose()

    asyncio.run(exercise())


def test_stream_buffer_flushes_live_without_pg_writes_and_persists_on_cancel(tmp_path: Path) -> None:
    async def exercise() -> None:
        engine = create_async_engine(f"sqlite+aiosqlite:///{tmp_path / 'interval-cancel.db'}")
        sessions = async_sessionmaker(engine, expire_on_commit=False)
        try:
            async with engine.begin() as connection:
                await connection.run_sync(Base.metadata.create_all)
            async with sessions.begin() as db:
                run = await create_run(db, 1, input_text="timing")
                token = (await claim_run(db, run.id)).lease_token

            second_emitted = asyncio.Event()

            class SlowRuntime:
                async def events(self, invocation):
                    yield ("messages", (AIMessageChunk(id="m1", content="第一段"), {"langgraph_node": "model"}))
                    await asyncio.sleep(0.15)
                    yield ("messages", (AIMessageChunk(id="m1", content="第二段"), {"langgraph_node": "model"}))
                    second_emitted.set()
                    await asyncio.sleep(10)

            task = asyncio.create_task(
                stream_graph_events(
                    SlowRuntime(),
                    {},
                    sessions,
                    run.id,
                    token,
                    flush_interval_ms=50,
                    flush_max_chars=2048,
                ),
            )
            await asyncio.sleep(0.1)
            async with sessions() as db:
                pg_events = await replay_events(db, run.id, 1, limit=50)
                early_pg_text = [item for item in pg_events if item.event_type == RunEventType.TEXT_DELTA]
                assert early_pg_text == []
                anchor_seq = pg_events[-1].sequence
                live_deltas, _ = await read_uncommitted_live_deltas(run.id, anchor_seq=anchor_seq, redis_enabled=False)
                assert "".join(item["content"] for item in live_deltas) == "第一段"
            await second_emitted.wait()
            async with sessions.begin() as db:
                await request_cancel(db, run.id, 1)
            task.cancel()
            with pytest.raises(asyncio.CancelledError):
                await task
            async with sessions() as db:
                persisted = [
                    item.content
                    for item in await replay_events(db, run.id, 1, limit=50)
                    if item.event_type == RunEventType.TEXT_DELTA
                ]
                assert "".join(persisted) == "第一段第二段"
        finally:
            await engine.dispose()

    asyncio.run(exercise())


def test_live_delta_to_pg_commit_projection_parity(tmp_path: Path) -> None:
    async def exercise() -> None:
        engine = create_async_engine(f"sqlite+aiosqlite:///{tmp_path / 'parity.db'}")
        sessions = async_sessionmaker(engine, expire_on_commit=False)
        try:
            async with engine.begin() as connection:
                await connection.run_sync(Base.metadata.create_all)
            async with sessions.begin() as db:
                run = await create_run(db, 1, input_text="parity")
                token = (await claim_run(db, run.id)).lease_token

            gate = asyncio.Event()
            mid_ready = asyncio.Event()

            class TwoChunkRuntime:
                async def events(self, invocation):
                    yield ("messages", (AIMessageChunk(id="seg-1", content="", additional_kwargs={"reasoning_content": "先思考"}), {"langgraph_node": "model"}))
                    yield ("messages", (AIMessageChunk(id="seg-1", content="前半句"), {"langgraph_node": "model"}))
                    await asyncio.sleep(0.06)
                    mid_ready.set()
                    await gate.wait()
                    yield ("messages", (AIMessageChunk(id="seg-1", content="后半句"), {"langgraph_node": "model"}))
                    yield ("updates", {"model": {}})

            task = asyncio.create_task(
                stream_graph_events(
                    TwoChunkRuntime(),
                    {},
                    sessions,
                    run.id,
                    token,
                    flush_interval_ms=20,
                    flush_max_chars=2048,
                )
            )
            await mid_ready.wait()

            async with sessions() as db:
                db_run = await db.get(AgentRun, run.id)
                live_proj, live_frames = await load_projection(db, db_run)
                mid_deltas, live_seen, tail_id = await replay_live_deltas_into_projection(live_proj, run.id, redis_enabled=False)
                live_frames.extend(mid_deltas)
                assert any(f["event"]["type"] == "TEXT_MESSAGE_CONTENT" and f["event"]["delta"] == "前半句" for f in live_frames)

            async with LiveStreamSubscription({run_stream_key(run.id): tail_id}, redis_enabled=False) as sub:
                gate.set()
                await task
                items = await sub.read(timeout=0.5)
                for _, payload in items:
                    if payload.get("kind") == "delta" and int(payload.get("anchor_seq", -1)) == live_proj.source_sequence:
                        key = (int(payload["anchor_seq"]), str(payload["message_key"]))
                        idx = int(payload["chunk_index"])
                        if idx >= live_seen.get(key, 0):
                            live_frames.extend(live_proj.feed_live_delta(payload))
                            live_seen[key] = idx + 1

            async with sessions.begin() as db:
                await complete_run(db, run.id, token, checkpoint_id="cp-parity", final_text="前半句后半句")

            async with sessions() as db:
                db_run = await db.get(AgentRun, run.id)
                tail_events = await replay_events(db, run.id, 1, after=live_proj.source_sequence)
                for ev in tail_events:
                    details = ev.details or {}
                    skip = 0
                    if ev.event_type in (RunEventType.TEXT_DELTA, RunEventType.REASONING_DELTA):
                        anchor = details.get("anchor_seq")
                        msg_key = details.get("message_key")
                        if isinstance(anchor, int) and isinstance(msg_key, str):
                            skip = max(0, live_seen.get((anchor, msg_key), 0) - int(details.get("chunk_start", 0)))
                    live_frames.extend(live_proj.feed(ev, skip_chunks=skip))
                _, cold_frames = await load_projection(db, db_run)

            assert [f["sequence"] for f in live_frames] == list(range(1, len(live_frames) + 1))
            assert [f["sequence"] for f in live_frames] == [f["sequence"] for f in cold_frames]
            for live_f, cold_f in zip(live_frames, cold_frames, strict=True):
                live_ev = {k: v for k, v in live_f["event"].items() if k != "timestamp"}
                cold_ev = {k: v for k, v in cold_f["event"].items() if k != "timestamp"}
                assert live_ev == cold_ev
        finally:
            await engine.dispose()

    asyncio.run(exercise())


def test_stream_buffer_caches_skill_report_suppression(tmp_path: Path) -> None:
    calls = 0

    async def check_suppress(_db) -> bool:
        nonlocal calls
        calls += 1
        return True

    async def exercise() -> None:
        engine = create_async_engine(f"sqlite+aiosqlite:///{tmp_path / 'skill-report.db'}")
        sessions = async_sessionmaker(engine, expire_on_commit=False)
        try:
            async with engine.begin() as connection:
                await connection.run_sync(Base.metadata.create_all)
            async with sessions.begin() as db:
                run = await create_run(db, 1, input_text="report")
                token = (await claim_run(db, run.id)).lease_token

            buffer = RunEventBuffer(
                sessions,
                run.id,
                token,
                flush_interval_ms=20,
                flush_max_chars=16,
                should_suppress_text=check_suppress,
            )
            for idx in range(10):
                await buffer.add_reasoning(f"think-{idx}-")
                await buffer.add_text(f"body-{idx}-1234567890")
            await buffer.flush()

            assert calls == 1
            async with sessions() as db:
                events = list(await db.scalars(select(AgentRunEvent).where(AgentRunEvent.run_id == run.id)))
                assert any(item.event_type == RunEventType.REASONING_DELTA for item in events)
                assert not any(item.event_type == RunEventType.TEXT_DELTA for item in events)
        finally:
            await engine.dispose()

    asyncio.run(exercise())


def test_run_event_notifier_redis_pubsub_and_fallback(monkeypatch: pytest.MonkeyPatch) -> None:
    class FakePubSub:
        def __init__(self, broker: dict[str, list[asyncio.Queue]]) -> None:
            self._broker = broker
            self._channels: set[str] = set()
            self._queue: asyncio.Queue = asyncio.Queue()
            self.closed = False

        async def subscribe(self, channel: str) -> None:
            self._channels.add(channel)
            self._broker.setdefault(channel, []).append(self._queue)

        async def unsubscribe(self, channel: str) -> None:
            self._channels.discard(channel)

        async def get_message(self, *, ignore_subscribe_messages: bool = True, timeout: float = 0.0):
            try:
                return await asyncio.wait_for(self._queue.get(), timeout=timeout)
            except TimeoutError:
                return None

        async def aclose(self) -> None:
            self.closed = True

    class FakeRedis:
        def __init__(self) -> None:
            self.broker: dict[str, list[asyncio.Queue]] = {}
            self.published: list[tuple[str, str]] = []
            self.streams: dict[str, list[tuple[str, dict[str, str]]]] = {}
            self.stream_seq = 0
            self.fail = False

        async def xadd(self, key: str, fields: dict[str, str], **_kwargs) -> str:
            if self.fail:
                raise RedisError("broken")
            self.stream_seq += 1
            eid = f"{self.stream_seq}-0"
            self.streams.setdefault(key, []).append((eid, dict(fields)))
            return eid

        async def expire(self, _key: str, _ttl: int) -> bool:
            if self.fail:
                raise RedisError("broken")
            return True

        async def xrange(self, key: str, _min: str = "-", _max: str = "+"):
            if self.fail:
                raise RedisError("broken")
            return list(self.streams.get(key, []))

        async def xread(self, streams: dict[str, str], count: int = 64, block: int = 100):
            if self.fail:
                raise RedisError("broken")
            out = []
            for key, after_id in streams.items():
                after_seq = int(after_id.split("-", 1)[0]) if after_id and after_id[0].isdigit() else 0
                matched = [(eid, f) for eid, f in self.streams.get(key, []) if int(eid.split("-", 1)[0]) > after_seq][:count]
                if matched:
                    out.append((key, matched))
            if not out:
                await asyncio.sleep(min(block / 1000.0, 0.02))
            return out

        async def publish(self, channel: str, message: str) -> int:
            if self.fail:
                raise RedisError("broken")
            self.published.append((channel, message))
            queues = self.broker.get(channel, [])
            for queue in queues:
                await queue.put({"type": "message", "channel": channel, "data": message})
            return len(queues)

        def pubsub(self) -> FakePubSub:
            if self.fail:
                raise RedisError("broken")
            return FakePubSub(self.broker)

    async def exercise() -> None:
        await notify_run_event("run-off", 3, redis_enabled=False)
        async with RunEventSubscription("run-off", redis_enabled=False) as sub:
            woke = await sub.wait(timeout=0.03)
            assert woke is False

        fake = FakeRedis()

        async def fake_pool() -> FakeRedis:
            return fake

        monkeypatch.setattr(stream_module, "get_redis_pool", fake_pool)

        async with RunEventSubscription("run-live", redis_enabled=True) as sub:
            async with LiveStreamSubscription({run_stream_key("run-live"): "0-0"}, redis_enabled=True) as live_sub:
                await notify_run_event("run-live", 5, redis_enabled=True)
                assert fake.published == [(run_event_channel("run-live"), "5")]
                woke = await sub.wait(timeout=1.0)
                assert woke is True
                stream_items = await live_sub.read(timeout=1.0)
                assert len(stream_items) == 1
                assert stream_items[0][1]["kind"] == "pg"
                assert stream_items[0][1]["sequence"] == 5

        fake.fail = True
        await notify_run_event("run-live", 6, redis_enabled=True)
        async with RunEventSubscription("run-live", redis_enabled=True) as broken_sub:
            assert await broken_sub.wait(timeout=0.03) is False

    asyncio.run(exercise())


def test_migration_085_run_event_sequence(tmp_path: Path) -> None:
    database = tmp_path / "migration-085.db"
    env = {**os.environ, "DB_BACKEND": "sqlite", "SQLITE_DATABASE": str(database)}
    root = REPO_ROOT

    def migrate(*args: str) -> None:
        subprocess.run([sys.executable, "-m", "alembic", *args], cwd=root, env=env, check=True, capture_output=True, text=True)

    async def verify_schema() -> None:
        engine = create_async_engine(f"sqlite+aiosqlite:///{database}")
        try:
            async with engine.connect() as connection:
                await connection.run_sync(check_mapped_schema)
            async_session = async_sessionmaker(engine, expire_on_commit=False)
            async with async_session() as db:
                assert (await db.get(AgentRunEventSequence, "run-a")).latest_seq == 1
                assert (await db.get(AgentRunEventSequence, "run-b")).latest_seq == 7
        finally:
            await engine.dispose()

    migrate("upgrade", "084")
    with sqlite3.connect(database) as db:
        for run_id, seq in (("run-a", 1), ("run-b", 7)):
            db.execute(
                "INSERT INTO yp_agent_run "
                "(id, owner_id, thread_id, state, version, event_seq, require_mcp_approval, model_timeout_seconds, tool_timeout_seconds, "
                "create_time, update_time, create_timestamp, update_timestamp, is_deleted, status) "
                "VALUES (?, 1, ?, 'completed', 2, ?, 0, 60, 30, '2026-12-04 00:00:00', '2026-12-04 00:00:00', 1, 1, 0, 1)",
                (run_id, f"thread-{run_id}", seq),
            )
    migrate("upgrade", "085")
    with sqlite3.connect(database) as db:
        cols = [row[1] for row in db.execute("PRAGMA table_info(yp_agent_run)")]
        assert "event_seq" not in cols
        assert db.execute("SELECT run_id, latest_seq FROM yp_agent_run_event_seq ORDER BY run_id").fetchall() == [
            ("run-a", 1),
            ("run-b", 7),
        ]

    migrate("downgrade", "084")
    with sqlite3.connect(database) as db:
        cols = [row[1] for row in db.execute("PRAGMA table_info(yp_agent_run)")]
        assert "event_seq" in cols
        assert db.execute("SELECT id, event_seq FROM yp_agent_run ORDER BY id").fetchall() == [
            ("run-a", 1),
            ("run-b", 7),
        ]
        assert db.execute("SELECT name FROM sqlite_master WHERE name='yp_agent_run_event_seq'").fetchall() == []

    migrate("upgrade", "head")
    migrate("check")
    asyncio.run(verify_schema())
