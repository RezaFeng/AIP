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
async def test_ag_ui_bridge_flushes_first_visible_delta_immediately_and_coalesces_rest(monkeypatch: pytest.MonkeyPatch) -> None:
    """首个非空白文本/思考 delta 应零等待立即推送，后续同消息小块继续聚合；Redis 写失败不推进 prev_seq。"""
    from typing import Any, cast

    from ag_ui.core import EventType

    from app.core.execution import AttemptRef
    from app.services.runtime.streaming import ag_ui as ag_ui_mod

    published: list[tuple[int, int, dict]] = []
    persisted: list[list[Any]] = []
    publish_ok = True

    async def _fake_publish(run_id: str, seq: int, prev_seq: int, payload: dict) -> bool:
        del run_id
        published.append((seq, prev_seq, dict(payload)))
        return publish_ok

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

    # 前导纯空白不应消耗首字直推机会
    await bridge._handle_event({"type": EventType.TEXT_MESSAGE_CONTENT.value, "messageId": "m-1", "delta": "\n\n"})
    assert len(published) == 0
    assert bridge._pending_live is not None

    # 首个可见字符立即推送（附带已聚合前导空白）
    await bridge._handle_event({"type": EventType.TEXT_MESSAGE_CONTENT.value, "messageId": "m-1", "delta": "你"})
    assert len(published) == 1
    assert published[0][2]["delta"] == "\n\n你"
    assert bridge._pending_live is None
    assert bridge._prev_seq == 1
    assert len(persisted) == 0

    # 后续同消息短增量应进入聚合缓冲，不立即推送
    await bridge._handle_event({"type": EventType.TEXT_MESSAGE_CONTENT.value, "messageId": "m-1", "delta": "好"})
    await bridge._handle_event({"type": EventType.TEXT_MESSAGE_CONTENT.value, "messageId": "m-1", "delta": "！"})
    assert len(published) == 1
    assert bridge._pending_live is not None
    assert bridge._pending_live["delta"] == "好！"
    assert bridge._pending_pg is not None
    assert bridge._pending_pg["delta"] == "\n\n你好！"

    # 模拟 Redis 写超时失败：prev_seq 不应被错误推进
    publish_ok = False
    await bridge._handle_event({"type": EventType.REASONING_MESSAGE_CONTENT.value, "messageId": "r-1", "delta": "思"})
    assert len(published) == 3  # 先刷 "好！"（失败），再刷 "思"（失败）
    assert published[1][2]["delta"] == "好！"
    assert published[2][2]["delta"] == "思"
    assert bridge._prev_seq == 1  # 两次 Redis 发布均失败，prev_seq 保持 1
    assert len(persisted) == 1
    assert persisted[0][0].content == "\n\n你好！"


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


@pytest.mark.anyio
async def test_sync_source_events_does_not_spin_when_redis_gap_returns_empty_frames(monkeypatch: pytest.MonkeyPatch) -> None:
    """当 PG 暂无新行且 Redis 缓冲返回空帧但 tail > cursor 时，has_more 必须为 False，避免 SSE 0-sleep 忙等死循环。"""
    from typing import Any, cast

    from app.services.runtime.streaming import sse as sse_mod

    async def _empty_pg(_db: Any, _run_id: str, *, after: int, limit: int) -> list[dict[str, Any]]:
        del after, limit
        return []

    async def _tail_ahead(_run_id: str) -> int:
        return 10

    async def _empty_redis(_run_id: str, _after: int, *, limit: int) -> list[dict[str, Any]]:
        del limit
        return []

    monkeypatch.setattr(sse_mod, "replay_ag_ui_frames", _empty_pg)
    monkeypatch.setattr(sse_mod, "buffered_tail_seq", _tail_ahead)
    monkeypatch.setattr(sse_mod, "read_buffered_frames_after", _empty_redis)

    frames, artifacts, cursor, seen_res, has_more = await sse_mod.sync_source_events(
        cast(Any, None),
        run_id="run-gap",
        cursor=2,
        seen_resource_seq=0,
        latest_seq=0,
        latest_ag_ui_seq=0,
    )
    assert frames == []
    assert artifacts == []
    assert cursor == 2
    assert seen_res == 0
    assert has_more is False


def test_build_chat_model_rejects_empty_preloaded_targets() -> None:
    """gateway.build_chat_model 收到显式空 targets=[] 时必须直接报错，禁止静默回落到无权模型。"""
    from app.core.custom_exception import CustomException
    from app.services.providers.gateway import build_chat_model

    with pytest.raises(CustomException):
        build_chat_model(targets=[])


@pytest.mark.anyio
async def test_verify_run_finalization_active_rejects_suspended_tenant_and_fact_revocation(monkeypatch: pytest.MonkeyPatch) -> None:
    """终态落库前必须同时校验 live 租户状态与非 agent_access 领域执行事实，避免绕过租户/空间/项目撤权。"""
    from types import SimpleNamespace
    from typing import Any, cast

    from app.services.auth import authorization as authz_mod

    fake_run = SimpleNamespace(tenant_id=1, id="run-1", agent_id=None, space_id=None, project_id=None, automation_id=None)

    monkeypatch.setattr(authz_mod, "sa_inspect", lambda _obj: SimpleNamespace(modified=True))

    async def _empty_chain(_db: Any, _run: Any, *, max_depth: int, live: bool = False) -> tuple[tuple[str, ...], Any, list[Any]]:
        del max_depth
        assert live is True
        return (), None, []

    monkeypatch.setattr(authz_mod, "_walk_chain", _empty_chain)

    # 1. 租户已停用直接拒绝
    async def _suspended_snap(_db: Any, _tid: int, _s: Any, *, live: bool = False, fail_closed_missing: bool = False) -> Any:
        assert live is True
        assert fail_closed_missing is True
        return SimpleNamespace(active=False)

    monkeypatch.setattr(authz_mod, "_resolve_tenant_snap", _suspended_snap)
    assert await authz_mod.verify_run_finalization_active(cast(Any, None), cast(Any, fake_run)) is False

    # 2. 租户有效、成员有效、但领域执行事实（如空间/项目归档）拒绝
    async def _active_snap(_db: Any, _tid: int, _s: Any, *, live: bool = False, fail_closed_missing: bool = False) -> Any:
        assert live is True
        assert fail_closed_missing is True
        return SimpleNamespace(active=True)

    async def _active_principal(_db: Any, _run: Any, *, delegation_chain: Any = None, live: bool = False) -> Any:
        del delegation_chain
        assert live is True
        return SimpleNamespace(active=True)

    async def _deny_provider(_db: Any, _run: Any) -> authz_mod.DomainExecutionFact:
        return authz_mod.DomainExecutionFact(allowed=False, denial_reason=authz_mod.ToolAuthReason.PRINCIPAL_INACTIVE)

    monkeypatch.setattr(authz_mod, "_resolve_tenant_snap", _active_snap)
    monkeypatch.setattr(authz_mod, "resolve_run_execution_principal", _active_principal)
    monkeypatch.setattr(authz_mod, "_check_delegation_boundary", lambda _run, _origin: None)
    monkeypatch.setattr(authz_mod, "_RUN_EXECUTION_FACT_PROVIDERS", {"project_access": _deny_provider})
    assert await authz_mod.verify_run_finalization_active(cast(Any, None), cast(Any, fake_run)) is False
