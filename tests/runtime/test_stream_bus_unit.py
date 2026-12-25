# -*- coding: utf-8 -*-
"""流式事件总线单元测试：验证 RedisStreamHub 单通道复用、断连自愈与 LocalStreamBus 零 Redis 有序交付。"""

import asyncio
import time
from uuid import uuid4

import pytest
from redis.exceptions import RedisError

import app.services.runtime.streaming.bus as bus_module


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
                raw_fields = {(k.encode("ascii") if isinstance(k, str) else k): (v.encode("utf-8") if isinstance(v, str) else v) for k, v in fields.items()}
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
            matched = [(eid, fields) for eid, fields in self.streams.get(key, ()) if int(eid.decode("ascii").split("-", 1)[0]) > after_seq]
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

    key_a = bus_module.run_stream_key(f"hub-a-{uuid4().hex[:8]}")
    key_b = bus_module.run_stream_key(f"hub-b-{uuid4().hex[:8]}")
    key_c = bus_module.run_stream_key(f"hub-c-{uuid4().hex[:8]}")

    try:
        async with (
            bus_module.LiveStreamSubscription({key_a: "0-0"}) as sub_a1,
            bus_module.LiveStreamSubscription({key_a: "0-0"}) as sub_a2,
            bus_module.LiveStreamSubscription({key_b: "0-0"}) as sub_b,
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
            eid_a = await bus_module.publish_stream_entry(key_a, payload_a)
            res_a1, res_a2 = await asyncio.wait_for(asyncio.gather(t_a1, t_a2), timeout=1.0)
            assert eid_a == "1-0"
            assert time.monotonic() - t0 < 0.5
            assert res_a1 == [(key_a, payload_a)]
            assert res_a2 == [(key_a, payload_a)]
            assert not t_b.done()
            assert fake_redis.pipeline_execute_calls == 1

            payload_b = {"kind": "pg", "sequence": 2, "terminal": True}
            await bus_module.publish_stream_entry(key_b, payload_b, terminal=True)
            res_b = await asyncio.wait_for(t_b, timeout=1.0)
            assert res_b == [(key_b, payload_b)]
            assert fake_redis.ttls[key_b] == bus_module._REDIS_STREAM_TERMINAL_TTL
            assert fake_redis.pipeline_execute_calls == 2

            # 动态增删流与 Pub/Sub 断连自动重连
            await sub_b.add_stream(key_c, last_id="0-0")
            t_c = asyncio.create_task(sub_b.read(timeout=5.0))
            await asyncio.sleep(0.02)
            payload_c = {"kind": "ag_ui", "sequence": 1, "prev_seq": 0, "event": {"type": "RUN_FINISHED"}}
            await bus_module.publish_stream_entry(key_c, payload_c)
            assert await asyncio.wait_for(t_c, timeout=1.0) == [(key_c, payload_c)]
            sub_b.remove_stream(key_c)

            hub = bus_module._STREAM_HUBS[asyncio.get_running_loop()]
            assert key_c not in hub._subs

            fake_redis.subscribed_event.clear()
            active_ps.fail_next_get = True
            active_ps.queue.put_nowait({"type": "noop"})
            await asyncio.wait_for(fake_redis.subscribed_event.wait(), timeout=2.0)
            assert fake_redis.pubsub_created_count == 2

            t_reconn = asyncio.create_task(sub_a1.read(timeout=5.0))
            await asyncio.sleep(0.02)
            payload_a2 = {"kind": "ag_ui", "sequence": 2, "prev_seq": 1, "event": {"type": "RUN_FINISHED"}}
            await bus_module.publish_stream_entry(key_a, payload_a2)
            assert await asyncio.wait_for(t_reconn, timeout=1.0) == [(key_a, payload_a2)]

        # 退出所有订阅后，复用中心不残留任何 key 或 Event
        hub = bus_module._STREAM_HUBS[asyncio.get_running_loop()]
        assert hub._subs == {}
        assert fake_redis.xread_calls
        assert all(call["block"] is None for call in fake_redis.xread_calls)
    finally:
        await bus_module.close_stream_hub()


@pytest.mark.anyio
async def test_stream_bus_delivers_ordered_frames_via_redis() -> None:
    """验证纯 Redis 流总线即时唤醒并严格按序交付帧，退出订阅后不泄漏连接/句柄。"""
    key = bus_module.run_stream_key(f"ordered-{uuid4().hex[:8]}")
    try:
        async with bus_module.LiveStreamSubscription({key: "0-0"}) as sub:
            reader = asyncio.create_task(sub.read(timeout=5.0))
            await asyncio.sleep(0.02)

            t0 = time.monotonic()
            for seq in (1, 2, 3):
                await bus_module.publish_stream_entry(
                    key,
                    {"kind": "ag_ui", "sequence": seq, "prev_seq": seq - 1, "event": {"seq": seq}},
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

        hub = bus_module._STREAM_HUBS[asyncio.get_running_loop()]
        assert key not in hub._subs
    finally:
        await bus_module.close_stream_hub()


@pytest.mark.anyio
async def test_stream_bus_degrades_gracefully_on_redis_timeout(monkeypatch: pytest.MonkeyPatch) -> None:
    """高并发下 Redis 控制通知与实时流读取超时必须优雅降级，不抛未捕获异常打断 API 或 SSE。"""

    class _TimeoutPipeline:
        async def __aenter__(self) -> "_TimeoutPipeline":
            return self

        async def __aexit__(self, *_args: object) -> None:
            return None

        def xadd(self, *_args: object, **_kwargs: object) -> None:
            return None

        def expire(self, *_args: object, **_kwargs: object) -> None:
            return None

        def set(self, *_args: object, **_kwargs: object) -> None:
            return None

        def incr(self, *_args: object, **_kwargs: object) -> None:
            return None

        def publish(self, *_args: object, **_kwargs: object) -> None:
            return None

        async def execute(self) -> list[object]:
            raise TimeoutError("simulated redis pipeline timeout")

    class _TimeoutRedis:
        def pipeline(self, *, transaction: bool = False) -> _TimeoutPipeline:
            del transaction
            return _TimeoutPipeline()

        async def xadd(self, *_args: object, **_kwargs: object) -> str:
            raise TimeoutError("simulated xadd timeout")

        async def xrevrange(self, *_args: object, **_kwargs: object) -> list[object]:
            raise TimeoutError("simulated xrevrange timeout")

        async def xrange(self, *_args: object, **_kwargs: object) -> list[object]:
            raise TimeoutError("simulated xrange timeout")

        async def xread(self, *_args: object, **_kwargs: object) -> list[object]:
            raise TimeoutError("simulated xread timeout")

        async def get(self, *_args: object, **_kwargs: object) -> None:
            raise TimeoutError("simulated get timeout")

    timeout_redis = _TimeoutRedis()

    async def _fake_pool() -> _TimeoutRedis:
        return timeout_redis

    monkeypatch.setattr(bus_module, "get_redis_pool", _fake_pool)

    await bus_module.notify_worker_wakeup("session_run_created")
    await bus_module.notify_run_cancel("run-timeout")
    assert await bus_module.publish_stream_entry(bus_module.run_stream_key("run-timeout"), {"kind": "ag_ui", "sequence": 1, "event": {}}) == ""
    assert await bus_module.current_stream_tail(bus_module.run_stream_key("run-timeout")) == "0-0"
    assert await bus_module.buffered_tail_seq("run-timeout") == 0
    assert await bus_module.read_buffered_frames_after("run-timeout", after=0) == []
    assert await bus_module.get_blackboard_revision("session:s1") == 0
    assert await bus_module.bump_blackboard_revision("session:s1") == 0

    sub = bus_module.LiveStreamSubscription({bus_module.run_stream_key("run-timeout"): "0-0"})
    sub._redis = timeout_redis
    assert await sub._xread_once() == []


@pytest.mark.anyio
async def test_session_read_cache_clears_on_flush_commit_and_rollback() -> None:
    """会话级只读复用字典在同一事务内复用，在写语句/commit/rollback 后自动失效以保证强一致。"""
    from sqlalchemy import text
    from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine

    from app.db.session import session_read_cache

    eng = create_async_engine("sqlite+aiosqlite:///:memory:")
    sessions = async_sessionmaker(eng, expire_on_commit=False)
    try:
        async with sessions() as db:
            await db.execute(text("CREATE TABLE tmp_cache_test (id INTEGER PRIMARY KEY)"))
            await db.commit()

            session_read_cache(db)["k"] = "v1"
            assert session_read_cache(db)["k"] == "v1"
            await db.execute(text("INSERT INTO tmp_cache_test (id) VALUES (1)"))
            assert "k" not in session_read_cache(db)

            session_read_cache(db)["k"] = "v2"
            await db.commit()
            assert "k" not in session_read_cache(db)

            await db.execute(text("SELECT 1"))
            session_read_cache(db)["k"] = "v3"
            await db.rollback()
            assert "k" not in session_read_cache(db)
    finally:
        await eng.dispose()


@pytest.mark.anyio
async def test_ag_ui_bridge_flushes_first_visible_delta_immediately_and_coalesces_rest(monkeypatch: pytest.MonkeyPatch) -> None:
    """首个文本/思考 delta 应零等待立即推送，后续同消息小块继续按窗口聚合，避免首字人为延迟 150ms。"""
    from typing import Any, cast

    from ag_ui.core import EventType

    from app.core.execution import AttemptRef
    from app.services.runtime.streaming import ag_ui as ag_ui_mod

    published: list[tuple[int, dict]] = []
    persisted: list[list[Any]] = []

    async def _fake_publish(run_id: str, seq: int, prev_seq: int, payload: dict) -> None:
        del run_id, prev_seq
        published.append((seq, dict(payload)))

    monkeypatch.setattr(ag_ui_mod, "publish_ag_ui_frame", _fake_publish)

    bridge = ag_ui_mod.AGUIEventBridge(
        sessions=cast(Any, None),
        run_id="run-ttft",
        thread_id="thread-1",
        protocol_run_id="proto-1",
        attempt=AttemptRef(tenant_id=1, run_id="run-ttft", worker_id="w1", epoch=1, token="tok"),
        flush_interval_ms=5000,
        flush_max_chars=1024,
    )

    async def _fake_persist(drafts: Any, *, allow_cancel_requested: bool = False) -> bool:
        del allow_cancel_requested
        persisted.append(list(drafts))
        return True

    monkeypatch.setattr(bridge, "_persist_drafts", _fake_persist)

    await bridge._handle_event({"type": EventType.TEXT_MESSAGE_CONTENT.value, "messageId": "m-1", "delta": "你"})
    assert len(published) == 1
    assert published[0][1]["delta"] == "你"
    assert bridge._pending_live is None
    assert len(persisted) == 0

    # 后续同消息短增量应进入聚合缓冲，不立即推送
    await bridge._handle_event({"type": EventType.TEXT_MESSAGE_CONTENT.value, "messageId": "m-1", "delta": "好"})
    await bridge._handle_event({"type": EventType.TEXT_MESSAGE_CONTENT.value, "messageId": "m-1", "delta": "！"})
    assert len(published) == 1
    assert bridge._pending_live is not None
    assert bridge._pending_live["delta"] == "好！"
    assert bridge._pending_pg is not None
    assert bridge._pending_pg["delta"] == "你好！"

    # 新的推理消息首字同样立即推送，并把上一段聚合文本单次落库
    await bridge._handle_event({"type": EventType.REASONING_MESSAGE_CONTENT.value, "messageId": "r-1", "delta": "思"})
    assert len(published) == 3  # 先刷新上一个缓冲 "好！"，再立即刷新 "思"
    assert published[1][1]["delta"] == "好！"
    assert published[2][1]["delta"] == "思"
    assert len(persisted) == 1
    assert persisted[0][0].content == "你好！"


def test_build_ag_ui_draft_omits_duplicate_content_for_tool_call_args() -> None:
    """TOOL_CALL_ARGS 的 delta 仅存于 details，不在 content 列双写；文本与思考增量仍保留 content。"""
    from ag_ui.core import EventType

    from app.services.runtime.attempts import build_ag_ui_draft

    tool_draft = build_ag_ui_draft({"type": EventType.TOOL_CALL_ARGS.value, "toolCallId": "call-1", "delta": '{"a": 1}'})
    assert tool_draft.content is None
    assert tool_draft.details is not None
    assert tool_draft.details["delta"] == '{"a": 1}'

    text_draft = build_ag_ui_draft({"type": EventType.TEXT_MESSAGE_CONTENT.value, "messageId": "m-1", "delta": "hi"})
    assert text_draft.content == "hi"

    reasoning_draft = build_ag_ui_draft({"type": EventType.REASONING_MESSAGE_CONTENT.value, "messageId": "r-1", "delta": "hmm"})
    assert reasoning_draft.content == "hmm"


def test_function_schema_cache_reuses_validator_and_isolates_bound_instances() -> None:
    """静态工具 FunctionSchema 缓存应复用编译好的 validator/json_schema，同时严格绑定各自实例方法。"""
    from pydantic_ai import _function_schema
    from pydantic_ai.tools import GenerateToolJsonSchema

    from app.core.schema_cache import install_function_schema_cache

    install_function_schema_cache()

    class _DummyToolset:
        def __init__(self, label: str) -> None:
            self.label = label

        def echo(self, text: str, repeat: int = 1) -> str:
            """回显指定文本。"""
            return f"{self.label}:{text * repeat}"

    a, b = _DummyToolset("A"), _DummyToolset("B")
    sa = _function_schema.function_schema(a.echo, GenerateToolJsonSchema)
    sb = _function_schema.function_schema(b.echo, GenerateToolJsonSchema)

    assert sa.validator is sb.validator
    assert sa.json_schema == sb.json_schema
    assert sa.function is not sb.function
    assert sa.function("hi", 2) == "A:hihi"
    assert sb.function("hi", 2) == "B:hihi"
