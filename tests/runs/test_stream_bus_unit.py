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
