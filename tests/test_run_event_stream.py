# -*- coding: utf-8 -*-
"""验证流式分片合并、模板报告降频核对、Redis Pub/Sub 唤醒与 085 迁移。"""

import asyncio
import os
import sqlite3
import subprocess
import sys
from pathlib import Path

from langchain_core.messages import AIMessageChunk
import pytest
from redis.exceptions import RedisError
from sqlalchemy import select
from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine

from app.core.config import get_config
from app.core.enums import RunEventType
from app.db.session import check_mapped_schema
from app.models.agent_run_event import AgentRunEvent
from app.models.agent_run_event_seq import AgentRunEventSequence
from app.models.base import Base
from app.services import run_event_stream as stream_module
from app.services import skill_reports as skill_reports_module
from app.services.run_event_stream import RunEventBuffer, RunEventSubscription, notify_run_event, run_event_channel
from app.services.run_executor import _stream_model_text
from app.services.run_manager import claim_run, complete_run, create_run, get_event_seq, replay_events


def test_stream_buffer_coalesces_deltas_and_bounds_chunks(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """相邻同类型文本与思考分片在窗口内合并批量落库，且超长内容自动按 2048 切分。"""
    monkeypatch.setattr(get_config(), "RUN_STREAM_FLUSH_INTERVAL_MS", 500)
    monkeypatch.setattr(get_config(), "RUN_STREAM_FLUSH_MAX_CHARS", 2048)

    async def exercise() -> None:
        """在隔离库中运行分片合并与长文本切分场景。"""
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
                """模拟高频吐出大量小分片并切入长正文的运行时。"""

                async def events(self, invocation):
                    """交替吐出思考、高频短正文和超长正文分片。"""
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

            await _stream_model_text(Runtime(), {}, sessions, run.id, token)
            async with sessions.begin() as db:
                await complete_run(db, run.id, token, checkpoint_id="cp-1")
            async with sessions() as db:
                events = await replay_events(db, run.id, 1, limit=200)
                text_events = [item for item in events if item.event_type == RunEventType.TEXT_DELTA]
                reasoning_events = [item for item in events if item.event_type == RunEventType.REASONING_DELTA]
                assert len(text_events) < 10
                assert len(reasoning_events) < 10
                assert all(len(item.content or "") <= 2048 for item in text_events + reasoning_events)
                assert "".join(item.content or "" for item in text_events) == "".join(f"c{i}," for i in range(25)) + long_tail
                assert "".join(item.content or "" for item in reasoning_events) == "".join(f"r{i};" for i in range(25))
                assert [item.sequence for item in events] == list(range(1, len(events) + 1))
                assert await get_event_seq(db, run.id) == len(events)
        finally:
            await engine.dispose()

    asyncio.run(exercise())


def test_stream_buffer_flushes_on_interval_and_cancellation(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """时间窗口到期会在等待下一分片时主动刷盘，取消前已产生片段不丢失。"""
    monkeypatch.setattr(get_config(), "RUN_STREAM_FLUSH_INTERVAL_MS", 50)
    monkeypatch.setattr(get_config(), "RUN_STREAM_FLUSH_MAX_CHARS", 2048)

    async def exercise() -> None:
        """测试定时自动刷盘与任务取消时的兜底刷盘。"""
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
                """控制分片间隔以验证等待期主动刷盘与取消兜底。"""

                async def events(self, invocation):
                    """先发第一片，等待 150ms 后发第二片，再阻塞直到取消。"""
                    yield ("messages", (AIMessageChunk(id="m1", content="第一段"), {"langgraph_node": "model"}))
                    await asyncio.sleep(0.15)
                    yield ("messages", (AIMessageChunk(id="m1", content="第二段"), {"langgraph_node": "model"}))
                    second_emitted.set()
                    await asyncio.sleep(10)

            task = asyncio.create_task(_stream_model_text(SlowRuntime(), {}, sessions, run.id, token))
            await asyncio.sleep(0.1)
            async with sessions() as db:
                early = [
                    item.content
                    for item in await replay_events(db, run.id, 1, limit=50)
                    if item.event_type == RunEventType.TEXT_DELTA
                ]
                assert "".join(early) == "第一段"
            await second_emitted.wait()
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


def test_stream_buffer_caches_skill_report_suppression(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """开启模板报告检查时只在首次正文刷盘检查一次，命中后本轮流不再重复查库或发布正文。"""
    calls = 0

    async def fake_required_report_skill_ids(db, run_id: str) -> list[int]:
        """统计查询次数并返回存在待交付模板。"""
        nonlocal calls
        calls += 1
        return [99]

    monkeypatch.setattr(skill_reports_module, "required_report_skill_ids", fake_required_report_skill_ids)

    async def exercise() -> None:
        """在开启模板检查的条件下连续写入多个思考和正文分片。"""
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
                check_skill_reports=True,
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
    """启用 Redis 时通过频道发布与唤醒；禁用或异常时平滑降级不中断。"""

    class FakePubSub:
        """内存队列实现的最小异步 Pub/Sub 替身。"""

        def __init__(self, broker: dict[str, list[asyncio.Queue]]) -> None:
            self._broker = broker
            self._channels: set[str] = set()
            self._queue: asyncio.Queue = asyncio.Queue()
            self.closed = False

        async def subscribe(self, channel: str) -> None:
            """订阅目标频道。"""
            self._channels.add(channel)
            self._broker.setdefault(channel, []).append(self._queue)

        async def unsubscribe(self, channel: str) -> None:
            """取消订阅目标频道。"""
            self._channels.discard(channel)

        async def get_message(self, *, ignore_subscribe_messages: bool = True, timeout: float = 0.0):
            """在有限超时内读取下一条消息。"""
            try:
                return await asyncio.wait_for(self._queue.get(), timeout=timeout)
            except TimeoutError:
                return None

        async def aclose(self) -> None:
            """关闭订阅连接。"""
            self.closed = True

    class FakeRedis:
        """支持 publish 与 pubsub 的内存 Redis 替身。"""

        def __init__(self) -> None:
            self.broker: dict[str, list[asyncio.Queue]] = {}
            self.published: list[tuple[str, str]] = []
            self.fail = False

        async def publish(self, channel: str, message: str) -> int:
            """发布唤醒消息到内存频道。"""
            if self.fail:
                raise RedisError("broken")
            self.published.append((channel, message))
            queues = self.broker.get(channel, [])
            for queue in queues:
                await queue.put({"type": "message", "channel": channel, "data": message})
            return len(queues)

        def pubsub(self) -> FakePubSub:
            """创建订阅句柄。"""
            if self.fail:
                raise RedisError("broken")
            return FakePubSub(self.broker)

    async def exercise() -> None:
        """分别验证关闭 Redis、正常 Pub/Sub 唤醒以及连接异常降级。"""
        monkeypatch.setattr(get_config(), "REDIS_ENABLED", False)
        await notify_run_event("run-off", 3)
        async with RunEventSubscription("run-off") as sub:
            woke = await sub.wait(timeout=0.03)
            assert woke is False

        fake = FakeRedis()

        async def fake_pool() -> FakeRedis:
            """返回内存 Redis 替身。"""
            return fake

        monkeypatch.setattr(get_config(), "REDIS_ENABLED", True)
        monkeypatch.setattr(stream_module, "get_redis_pool", fake_pool)

        async with RunEventSubscription("run-live") as sub:
            await notify_run_event("run-live", 5)
            assert fake.published == [(run_event_channel("run-live"), "5")]
            woke = await sub.wait(timeout=1.0)
            assert woke is True

        fake.fail = True
        await notify_run_event("run-live", 6)
        async with RunEventSubscription("run-live") as broken_sub:
            assert await broken_sub.wait(timeout=0.03) is False

    asyncio.run(exercise())


def test_migration_085_run_event_sequence(tmp_path: Path) -> None:
    """084 升级到 085 回填独立序列表并删除旧列，降级到 084 完整还原并支持重升。"""
    database = tmp_path / "migration-085.db"
    env = {**os.environ, "DB_BACKEND": "sqlite", "SQLITE_DATABASE": str(database)}
    root = Path(__file__).resolve().parents[1]

    def migrate(*args: str) -> None:
        """在隔离库执行指定 Alembic 命令。"""
        subprocess.run([sys.executable, "-m", "alembic", *args], cwd=root, env=env, check=True, capture_output=True, text=True)

    async def verify_schema() -> None:
        """核对 ORM 元数据与数据库结构一致且可读取事件序号。"""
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
    migrate("upgrade", "head")
    migrate("check")
    asyncio.run(verify_schema())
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
