# -*- coding: utf-8 -*-
"""纯 Redis 分布式流式事件总线、Worker 唤醒/控制流与黑板修订号总线。"""

import asyncio
from collections import OrderedDict
from collections.abc import Awaitable, Callable, Collection, Sequence
from contextlib import suppress
import inspect
import json
import time
from typing import Any
import weakref

from loguru import logger
from redis.exceptions import RedisError

from app.core.lifespan import register_shutdown_hook
from app.core.registry import PluginSlot, assert_plugin_registries_mutable
from app.db.redis_client import get_redis_pool

_REDIS_STREAM_MAXLEN, _REDIS_STREAM_ACTIVE_TTL, _REDIS_STREAM_TERMINAL_TTL = 4096, 3600, 300
_REDIS_IO_TIMEOUT, _REDIS_TRANSIENT_ERRORS = 1.0, (RedisError, TimeoutError, OSError)
_STREAM_NOTIFY_CHANNEL, _HUB_FALLBACK_POLL_SECONDS = "loom:stream:notify", 2.0
WORKER_WAKEUP_STREAM_KEY, WORKER_CONTROL_STREAM_KEY = "loom:worker:wakeup", "loom:worker:control"
_WAKEUP_STREAM_MAXLEN, _CONTROL_STREAM_MAXLEN, _CONTROL_BACKFILL_MS, _CONTROL_BACKFILL_COUNT = 128, 256, 60_000, 64
_BLACKBOARD_REV_TTL_SECONDS = 3600
ProviderInvalidateCallback = Callable[[int, bool, str, int | None], None]
BlackboardRevisionGetter = Callable[[str, str | None], Awaitable[int]]
BlackboardRevisionBumper = Callable[[str, str | None], Awaitable[int]]
_BB_GETTER: PluginSlot[BlackboardRevisionGetter] = PluginSlot("runtime.streaming.bus.blackboard_revision_getter")
_BB_BUMPER: PluginSlot[BlackboardRevisionBumper] = PluginSlot("runtime.streaming.bus.blackboard_revision_bumper")


def register_blackboard_revision_hooks(*, getter: BlackboardRevisionGetter, bumper: BlackboardRevisionBumper) -> None:
    assert_plugin_registries_mutable()
    _BB_GETTER.set(getter)
    _BB_BUMPER.set(bumper)


def unregister_blackboard_revision_hooks() -> None:
    assert_plugin_registries_mutable()
    _BB_GETTER.clear()
    _BB_BUMPER.clear()


def blackboard_scope_keys(session_id: str | None, project_id: str | None) -> tuple[str, ...]:
    return tuple(k for k in (f"session:{session_id}" if session_id else "", f"project:{project_id}" if project_id else "") if k)


def run_stream_key(run_id: str) -> str:
    return f"loom:run_stream:{run_id}"


def run_tail_seq_key(run_id: str) -> str:
    return f"loom:run_tail_seq:{run_id}"


def _decode_str(raw: bytes | str) -> str:
    return raw.decode("utf-8", errors="replace") if isinstance(raw, bytes) else str(raw)


def _decode_field(fields: dict, name: str) -> str | None:
    raw = fields.get(name.encode("ascii")) if name.encode("ascii") in fields else fields.get(name)
    return _decode_str(raw) if raw is not None else None


def _decode_entry(fields: dict) -> dict | None:
    if (raw := _decode_field(fields, "data")) is None:
        return None
    try:
        return parsed if isinstance(parsed := json.loads(raw), dict) else None
    except (TypeError, ValueError):
        return None


async def _try_redis_pool() -> Any | None:
    try:
        return await get_redis_pool()
    except (*_REDIS_TRANSIENT_ERRORS, RuntimeError):
        return None


async def _redis_op(op_desc: str, target: str, default: Any, fn: Callable[[Any], Awaitable[Any]]) -> Any:
    if (redis := await _try_redis_pool()) is None:
        return default
    try:
        return await fn(redis)
    except _REDIS_TRANSIENT_ERRORS as exc:
        logger.warning("{}降级 target={} err={}", op_desc, target, type(exc).__name__)
        return default


async def _xadd_control(stream_key: str, fields: dict[Any, Any], *, maxlen: int) -> None:
    await _redis_op(
        "Redis 控制通知写入",
        stream_key,
        None,
        lambda r: asyncio.wait_for(r.xadd(stream_key, fields, maxlen=maxlen, approximate=True), timeout=_REDIS_IO_TIMEOUT),
    )


async def notify_worker_wakeup(reason: str = "run_ready") -> None:
    await _xadd_control(WORKER_WAKEUP_STREAM_KEY, {"reason": reason, "ts": str(int(time.time() * 1000))}, maxlen=_WAKEUP_STREAM_MAXLEN)


async def notify_run_cancel(run_id: str) -> None:
    if run_id:
        await _xadd_control(
            WORKER_CONTROL_STREAM_KEY, {"action": "cancel", "run_id": run_id, "ts": str(int(time.time() * 1000))}, maxlen=_CONTROL_STREAM_MAXLEN
        )


async def notify_provider_invalidation(
    *, provider_id: int, abort_active: bool = False, reason: str = "config_changed", revoked_version: int | None = None
) -> None:
    fields: dict[Any, Any] = {
        "action": "provider_invalidate",
        "provider_id": str(int(provider_id)),
        "abort_active": "1" if abort_active else "0",
        "reason": reason,
        "ts": str(int(time.time() * 1000)),
    }
    if revoked_version is not None:
        fields["revoked_version"] = str(int(revoked_version))
    await _xadd_control(WORKER_CONTROL_STREAM_KEY, fields, maxlen=_CONTROL_STREAM_MAXLEN)


class WakeupChannel:
    def __init__(self, sub: "WorkerWakeupSubscription", *, reasons: Collection[str] | None = None, exclude_reasons: Collection[str] = ()) -> None:
        self._sub, self._reasons, self._exclude = sub, frozenset(reasons) if reasons is not None else None, frozenset(exclude_reasons)
        self._event, self._seen = asyncio.Event(), dict(sub._reason_seqs)

    def _matches(self, reason: str) -> bool:
        return (reason in self._reasons) if self._reasons is not None else (reason not in self._exclude)

    def _notify(self, reason: str) -> None:
        if self._matches(reason):
            self._event.set()

    def _consume_pending(self) -> bool:
        changed = False
        for reason, cur in list(self._sub._reason_seqs.items()):
            if self._matches(reason) and cur != self._seen.get(reason, 0):
                self._seen[reason], changed = cur, True
        return changed

    async def wait(self, *, timeout: float) -> bool:
        if timeout <= 0:
            return False
        deadline = time.monotonic() + timeout
        while True:
            if self._consume_pending():
                return True
            if (rem := deadline - time.monotonic()) <= 0:
                return False
            self._event.clear()
            if self._consume_pending():
                return True
            try:
                await asyncio.wait_for(self._event.wait(), timeout=rem)
            except TimeoutError:
                return self._consume_pending()

    def close(self) -> None:
        self._sub._channels.discard(self)


class WorkerWakeupSubscription:
    def __init__(
        self,
        *,
        on_cancel: Callable[[str], None] | None = None,
        on_provider_invalidate: ProviderInvalidateCallback | None = None,
        on_control_resync: Callable[[], None] | None = None,
        reconnect_base_seconds: float = 0.5,
        reconnect_max_seconds: float = 5.0,
    ) -> None:
        self._on_cancel, self._on_provider_invalidate, self._on_control_resync = on_cancel, on_provider_invalidate, on_control_resync
        self._connected_once, self._redis, self._wakeup_cursor, self._control_cursor, self._wakeup_seq = False, None, "$", "$", 0
        self._reason_seqs: dict[str, int] = {}
        self._channels: set[WakeupChannel] = set()
        self._default_channel = self.channel()
        self._reader_task: asyncio.Task[None] | None = None
        self._closed = False
        self._base_backoff = max(0.01, float(reconnect_base_seconds))
        self._max_backoff = max(self._base_backoff, float(reconnect_max_seconds))
        self._seen_ctrl: OrderedDict[str, None] = OrderedDict()

    def channel(self, *, reasons: Collection[str] | None = None, exclude_reasons: Collection[str] = ()) -> WakeupChannel:
        ch = WakeupChannel(self, reasons=reasons, exclude_reasons=exclude_reasons)
        self._channels.add(ch)
        return ch

    def _remember_ctrl(self, sid: str) -> bool:
        if sid in self._seen_ctrl:
            return False
        self._seen_ctrl[sid] = None
        while len(self._seen_ctrl) > _CONTROL_STREAM_MAXLEN * 2:
            self._seen_ctrl.popitem(last=False)
        return True

    def _handle_control(self, entry_id: str, fields: dict) -> None:
        action = _decode_field(fields, "action")
        if action == "cancel" and self._remember_ctrl(entry_id):
            if (rid := _decode_field(fields, "run_id")) and self._on_cancel is not None:
                with suppress(Exception):
                    self._on_cancel(rid)
        elif action == "provider_invalidate" and self._remember_ctrl(entry_id):
            if (raw_pid := _decode_field(fields, "provider_id")) and self._on_provider_invalidate is not None:
                with suppress(ValueError, Exception):
                    raw_rev = _decode_field(fields, "revoked_version")
                    self._on_provider_invalidate(
                        int(raw_pid),
                        _decode_field(fields, "abort_active") in ("1", "true", "True"),
                        _decode_field(fields, "reason") or "config_changed",
                        int(raw_rev) if raw_rev else None,
                    )

    async def _connect_and_sync(self) -> None:
        redis = await get_redis_pool()
        tail = await asyncio.wait_for(redis.xrevrange(WORKER_WAKEUP_STREAM_KEY, "+", "-", count=1), timeout=0.3)
        self._wakeup_cursor = _decode_str(tail[0][0]) if tail else "0-0"
        ctrl = await asyncio.wait_for(redis.xrevrange(WORKER_CONTROL_STREAM_KEY, "+", "-", count=_CONTROL_BACKFILL_COUNT), timeout=0.3)
        is_reconnect, truncated = self._connected_once, False
        if ctrl:
            self._control_cursor, cutoff, truncated = (
                _decode_str(ctrl[0][0]),
                int(time.time() * 1000) - _CONTROL_BACKFILL_MS,
                len(ctrl) >= _CONTROL_BACKFILL_COUNT,
            )
            for raw_id, fields in reversed(ctrl):
                eid, raw_ts = _decode_str(raw_id), _decode_field(fields, "ts")
                ts_ms = int(raw_ts) if (raw_ts and raw_ts.isdigit()) else (int(eid.split("-", 1)[0]) if eid.split("-", 1)[0].isdigit() else None)
                if ts_ms is not None and ts_ms < cutoff:
                    truncated = True
                    continue
                self._handle_control(eid, fields)
        elif self._control_cursor == "$":
            self._control_cursor = "0-0"
        self._redis, self._connected_once = redis, True
        if (is_reconnect or truncated) and self._on_control_resync is not None:
            with suppress(Exception):
                self._on_control_resync()

    async def _reader_loop(self) -> None:
        backoff = self._base_backoff
        while not self._closed:
            try:
                if self._redis is None:
                    await self._connect_and_sync()
                    backoff = self._base_backoff
                if (redis := self._redis) is None:
                    continue
                resp = await redis.xread({WORKER_WAKEUP_STREAM_KEY: self._wakeup_cursor, WORKER_CONTROL_STREAM_KEY: self._control_cursor}, count=32, block=1000)
                backoff = self._base_backoff
                for raw_key, entries in resp or ():
                    if not entries:
                        continue
                    if _decode_str(raw_key) == WORKER_CONTROL_STREAM_KEY:
                        self._control_cursor = _decode_str(entries[-1][0])
                        for raw_id, fields in entries:
                            self._handle_control(_decode_str(raw_id), fields)
                    else:
                        self._wakeup_cursor = _decode_str(entries[-1][0])
                        for _, fields in entries:
                            reason = _decode_field(fields, "reason") or "run_ready"
                            self._wakeup_seq += 1
                            self._reason_seqs[reason] = self._wakeup_seq
                            for ch in list(self._channels):
                                ch._notify(reason)
            except asyncio.CancelledError:
                raise
            except (RedisError, RuntimeError, TimeoutError, OSError):
                self._redis = None
                await asyncio.sleep(backoff)
                backoff = min(self._max_backoff, backoff * 2.0)

    async def __aenter__(self) -> "WorkerWakeupSubscription":
        self._closed = False
        with suppress(RedisError, RuntimeError, TimeoutError, OSError):
            await self._connect_and_sync()
        self._reader_task = asyncio.create_task(self._reader_loop())
        return self

    async def __aexit__(self, exc_type: Any, exc: Any, tb: Any) -> None:
        self._closed = True
        if self._reader_task is not None:
            self._reader_task.cancel()
            with suppress(asyncio.CancelledError):
                await self._reader_task
            self._reader_task = None
        self._channels.clear()

    async def wait(self, *, timeout: float) -> bool:
        return await self._default_channel.wait(timeout=timeout)


async def bump_blackboard_revision(scope_key: str) -> int:
    if not (cleaned := (scope_key or "").strip()):
        return 0
    key = f"loom:blackboard:rev:{cleaned}"

    async def _run(redis: Any) -> int:
        if callable(pipe_fn := getattr(redis, "pipeline", None)):
            async with pipe_fn(transaction=False) as pipe:
                pipe.incr(key)
                pipe.expire(key, _BLACKBOARD_REV_TTL_SECONDS)
                return int((await asyncio.wait_for(pipe.execute(), timeout=_REDIS_IO_TIMEOUT))[0] or 0)
        val = await asyncio.wait_for(redis.incr(key), timeout=_REDIS_IO_TIMEOUT)
        await asyncio.wait_for(redis.expire(key, _BLACKBOARD_REV_TTL_SECONDS), timeout=_REDIS_IO_TIMEOUT)
        return int(val or 0)

    return int(await _redis_op("Redis 黑板修订号递增", cleaned, 0, _run))


async def get_blackboard_revision(scope_key: str) -> int:
    if not (cleaned := (scope_key or "").strip()):
        return 0
    key = f"loom:blackboard:rev:{cleaned}"

    async def _run(redis: Any) -> int:
        raw = await asyncio.wait_for(redis.get(key), timeout=_REDIS_IO_TIMEOUT)
        if raw is None:
            return 0
        try:
            return int(_decode_str(raw))
        except (ValueError, TypeError):
            return 0

    return int(await _redis_op("Redis 黑板修订号读取", cleaned, 0, _run))


async def bump_blackboard_scopes(*, session_id: str | None = None, project_id: str | None = None) -> int:
    if not (keys := blackboard_scope_keys(session_id, project_id)):
        return 0
    if (bumper := _BB_BUMPER.get()) is not None:
        with suppress(Exception):
            return int(await bumper(session_id or "", project_id))
    latest = 0
    for k in keys:
        latest = max(latest, await bump_blackboard_revision(k))
    return latest


async def get_blackboard_scopes_revision(*, session_id: str | None = None, project_id: str | None = None) -> int:
    if not (keys := blackboard_scope_keys(session_id, project_id)):
        return 0
    if (getter := _BB_GETTER.get()) is not None:
        with suppress(Exception):
            if (remote := int(await getter(session_id or "", project_id))) >= 0:
                return remote
    return sum([await get_blackboard_revision(k) for k in keys])


class _RedisStreamHub:
    def __init__(self, loop: asyncio.AbstractEventLoop) -> None:
        self._loop, self._subs, self._task, self._closed = loop, {}, None, False

    def register(self, stream_key: str, waiter: asyncio.Event) -> None:
        if self._closed:
            return
        self._subs.setdefault(stream_key, set()).add(waiter)
        if self._task is None or self._task.done():
            self._task = self._loop.create_task(self._reader_loop())

    def unregister(self, stream_key: str, waiter: asyncio.Event) -> None:
        if (waiters := self._subs.get(stream_key)) is not None:
            waiters.discard(waiter)
            if not waiters:
                self._subs.pop(stream_key, None)

    async def _reader_loop(self) -> None:
        while not self._closed:
            pubsub, had_error = None, False
            try:
                pubsub = (await get_redis_pool()).pubsub()
                await asyncio.wait_for(pubsub.subscribe(_STREAM_NOTIFY_CHANNEL), timeout=2.0)
                for ws in list(self._subs.values()):
                    for w in list(ws):
                        w.set()
                while not self._closed:
                    msg = await pubsub.get_message(ignore_subscribe_messages=True, timeout=1.0)
                    if msg and msg.get("type") == "message" and isinstance(msg.get("data"), (bytes, str)):
                        for w in list(self._subs.get(_decode_str(msg["data"]), ())):
                            w.set()
            except asyncio.CancelledError:
                raise
            except (RedisError, RuntimeError, TimeoutError, OSError):
                had_error = True
            finally:
                if pubsub is not None:
                    with suppress(Exception, asyncio.CancelledError):
                        await asyncio.wait_for(pubsub.unsubscribe(_STREAM_NOTIFY_CHANNEL), timeout=0.5)
                    if (close_fn := getattr(pubsub, "aclose", None) or getattr(pubsub, "close", None)) is not None:
                        with suppress(Exception, asyncio.CancelledError):
                            if inspect.isawaitable(res := close_fn()):
                                await asyncio.wait_for(res, timeout=0.5)
            if self._closed or (had_error and not self._subs):
                break
            if had_error:
                await asyncio.sleep(0.5)

    async def close(self) -> None:
        self._closed = True
        if self._task is not None and not self._task.done():
            self._task.cancel()
            with suppress(asyncio.CancelledError, RuntimeError):
                await self._task
        self._task = None
        self._subs.clear()


_STREAM_HUBS: weakref.WeakKeyDictionary[asyncio.AbstractEventLoop, _RedisStreamHub] = weakref.WeakKeyDictionary()


def reset_stream_hub() -> None:
    hubs = list(_STREAM_HUBS.values())
    _STREAM_HUBS.clear()
    for hub in hubs:
        hub._closed = True
        if hub._task is not None and not hub._task.done():
            with suppress(RuntimeError):
                hub._task.cancel()
        hub._task = None
        hub._subs.clear()


async def close_stream_hub() -> None:
    try:
        hub = _STREAM_HUBS.pop(asyncio.get_running_loop(), None)
    except RuntimeError:
        reset_stream_hub()
        return
    if hub is not None:
        await hub.close()


def register_stream_bus_lifecycle() -> None:
    register_shutdown_hook("close_stream_hub", close_stream_hub)


async def publish_stream_entry(stream_key: str, entry: dict, *, terminal: bool = False, tail_seq_key: str | None = None) -> str:
    ttl = _REDIS_STREAM_TERMINAL_TTL if terminal else _REDIS_STREAM_ACTIVE_TTL
    fields: dict[Any, Any] = {"data": json.dumps(entry, ensure_ascii=False)}
    if isinstance(kind := entry.get("kind"), str) and kind:
        fields["kind"] = kind
    if isinstance(seq := entry.get("sequence"), int) and not isinstance(seq, bool):
        fields["seq"] = str(seq)

    async def _run(redis: Any) -> str:
        async with redis.pipeline(transaction=False) as pipe:
            pipe.xadd(stream_key, fields, maxlen=_REDIS_STREAM_MAXLEN, approximate=True)
            pipe.expire(stream_key, ttl)
            if tail_seq_key is not None and kind == "ag_ui" and isinstance(seq, int):
                pipe.set(tail_seq_key, str(seq), ex=ttl)
            pipe.publish(_STREAM_NOTIFY_CHANNEL, stream_key)
            return _decode_str((await asyncio.wait_for(pipe.execute(), timeout=_REDIS_IO_TIMEOUT))[0])

    return str(await _redis_op("Redis 实时流写入", stream_key, "", _run))


async def current_stream_tail(stream_key: str) -> str:
    async def _run(redis: Any) -> str:
        tail = await asyncio.wait_for(redis.xrevrange(stream_key, "+", "-", count=1), timeout=_REDIS_IO_TIMEOUT)
        return _decode_str(tail[0][0]) if tail else "0-0"

    return str(await _redis_op("Redis 流游标查询", stream_key, "0-0", _run))


async def _redis_tail_seq_fast(redis: Any, run_id: str, stream_key: str) -> int:
    if callable(get_fn := getattr(redis, "get", None)):
        with suppress(*_REDIS_TRANSIENT_ERRORS, ValueError, TypeError):
            if (raw := await asyncio.wait_for(get_fn(run_tail_seq_key(run_id)), timeout=_REDIS_IO_TIMEOUT)) is not None and (v := int(_decode_str(raw))) > 0:
                return v
    with suppress(*_REDIS_TRANSIENT_ERRORS):
        for _, fields in (await asyncio.wait_for(redis.xrevrange(stream_key, "+", "-", count=8), timeout=_REDIS_IO_TIMEOUT)) or ():
            kind, seq_raw = _decode_field(fields, "kind"), _decode_field(fields, "seq")
            if kind == "ag_ui" and seq_raw is not None:
                with suppress(ValueError):
                    return int(seq_raw)
            if kind is None and (parsed := _decode_entry(fields)) is not None and parsed.get("kind") == "ag_ui":
                return int(parsed.get("sequence", 0))
    return 0


async def buffered_tail_seq(run_id: str) -> int:
    return int(await _redis_op("Redis 尾序号查询", run_id, 0, lambda r: _redis_tail_seq_fast(r, run_id, run_stream_key(run_id))))


def _decode_needed_ag_ui_entries(raw_entries: Sequence[Any], *, after: int) -> tuple[dict[int, dict[str, Any]], int | None]:
    by_seq: dict[int, dict[str, Any]] = {}
    min_seen: int | None = None
    for _, fields in raw_entries:
        parsed = _decode_entry(fields)
        if parsed is None or parsed.get("kind") != "ag_ui" or not isinstance(parsed.get("event"), dict):
            continue
        seq = int(parsed.get("sequence", 0))
        if min_seen is None or seq < min_seen:
            min_seen = seq
        if seq > after:
            by_seq[seq] = parsed["event"]
    return by_seq, min_seen


def _extract_contiguous_buffered_frames(by_seq: dict[int, dict[str, Any]], *, after: int, limit: int) -> list[dict[str, Any]]:
    out: list[dict[str, Any]] = []
    expected = after + 1
    while expected in by_seq and len(out) < limit:
        out.append({"sequence": expected, "prev_seq": expected - 1, "event": dict(by_seq[expected])})
        expected += 1
    return out


async def read_buffered_frames_after(run_id: str, after: int = 0, *, limit: int = 500) -> list[dict[str, Any]]:
    if after < 0 or limit < 1:
        raise ValueError("无效的流缓冲游标或数量")
    stream_key = run_stream_key(run_id)

    async def _run(redis: Any) -> list[dict[str, Any]]:
        if (tail_seq := await _redis_tail_seq_fast(redis, run_id, stream_key)) > 0 and tail_seq <= after:
            return []
        if after == 0:
            fetch_count = min(_REDIS_STREAM_MAXLEN, max(limit * 2 + 16, 64))
            raw_entries = list((await asyncio.wait_for(redis.xrange(stream_key, "-", "+", count=fetch_count), timeout=_REDIS_IO_TIMEOUT)) or ())
            parsed_entries, _ = _decode_needed_ag_ui_entries(raw_entries, after=0)
            frames = _extract_contiguous_buffered_frames(parsed_entries, after=0, limit=limit)
            if len(frames) >= limit or len(raw_entries) < fetch_count:
                return frames
        elif tail_seq > after:
            fetch_count = min(_REDIS_STREAM_MAXLEN, max((tail_seq - after) * 2 + 16, 32))
            raw_rev = list((await asyncio.wait_for(redis.xrevrange(stream_key, "+", "-", count=fetch_count), timeout=_REDIS_IO_TIMEOUT)) or ())
            parsed_entries, min_seen = _decode_needed_ag_ui_entries(list(reversed(raw_rev)), after=after)
            if (min_seen is not None and min_seen <= after + 1) or len(raw_rev) < fetch_count:
                return _extract_contiguous_buffered_frames(parsed_entries, after=after, limit=limit)
        raw_all = list((await asyncio.wait_for(redis.xrange(stream_key, "-", "+", count=_REDIS_STREAM_MAXLEN), timeout=_REDIS_IO_TIMEOUT)) or ())
        parsed_all, _ = _decode_needed_ag_ui_entries(raw_all, after=after)
        return _extract_contiguous_buffered_frames(parsed_all, after=after, limit=limit)

    return list(await _redis_op("Redis 流缓冲读取", f"{run_id}:{after}", [], _run))


async def publish_ag_ui_frame(run_id: str, sequence: int, prev_seq: int, event: dict, *, terminal: bool = False) -> bool:
    return bool(
        await publish_stream_entry(
            run_stream_key(run_id),
            {"kind": "ag_ui", "sequence": int(sequence), "prev_seq": int(prev_seq), "event": event, "terminal": bool(terminal)},
            terminal=terminal,
            tail_seq_key=run_tail_seq_key(run_id),
        )
    )


async def notify_run_event(run_id: str, sequence: int | None = None, *, terminal: bool = False) -> None:
    await publish_stream_entry(run_stream_key(run_id), {"kind": "pg", "sequence": int(sequence or 0), "terminal": bool(terminal)}, terminal=terminal)


class LiveStreamSubscription:
    def __init__(self, streams: dict[str, str] | None = None, *, subscribe_keys: Sequence[str] = ()) -> None:
        self._streams = dict(streams or {})
        self._initial = tuple(dict.fromkeys(subscribe_keys))
        self._redis: Any = None
        self._hub: _RedisStreamHub | None = None
        self._waiter = asyncio.Event()

    async def __aenter__(self) -> "LiveStreamSubscription":
        self._redis, loop = await _try_redis_pool(), asyncio.get_running_loop()
        if self._redis is None:
            return self
        hub = _STREAM_HUBS.get(loop)
        if hub is None or hub._closed:
            hub = _STREAM_HUBS[loop] = _RedisStreamHub(loop)
        self._hub = hub
        for k in self._streams:
            hub.register(k, self._waiter)
        for k in self._initial:
            await self.add_stream(k, last_id=None)
        return self

    async def __aexit__(self, exc_type: Any, exc: Any, tb: Any) -> None:
        if self._hub is not None:
            for k in list(self._streams):
                self._hub.unregister(k, self._waiter)
        self._streams.clear()
        self._hub = None

    async def add_stream(self, stream_key: str, *, last_id: str | None = "0-0") -> None:
        if stream_key in self._streams:
            return
        if self._hub is not None:
            self._hub.register(stream_key, self._waiter)
        self._streams[stream_key] = await current_stream_tail(stream_key) if last_id is None else last_id

    def remove_stream(self, stream_key: str) -> None:
        self._streams.pop(stream_key, None)
        if self._hub is not None:
            self._hub.unregister(stream_key, self._waiter)

    async def _xread_once(self) -> list[tuple[str, dict]]:
        if not self._streams or self._redis is None:
            return []
        try:
            raw_batches = (await asyncio.wait_for(self._redis.xread(dict(self._streams), count=64), timeout=_REDIS_IO_TIMEOUT)) or ()
        except _REDIS_TRANSIENT_ERRORS as exc:
            logger.warning("Redis 实时订阅读取降级 streams={} err={}", len(self._streams), type(exc).__name__)
            return []
        results: list[tuple[str, dict]] = []
        for raw_key, entries in raw_batches:
            key = _decode_str(raw_key)
            for raw_id, fields in entries:
                self._streams[key] = _decode_str(raw_id)
                if (parsed := _decode_entry(fields)) is not None:
                    results.append((key, parsed))
        return results

    async def read(self, *, timeout: float) -> list[tuple[str, dict]]:
        if not self._streams:
            await asyncio.sleep(min(timeout, 0.2))
            return []
        deadline = time.monotonic() + max(0.0, timeout)
        self._waiter.clear()
        if items := await self._xread_once():
            return items
        while (rem := deadline - time.monotonic()) > 0:
            timed_out = False
            try:
                await asyncio.wait_for(self._waiter.wait(), timeout=min(rem, _HUB_FALLBACK_POLL_SECONDS))
            except TimeoutError:
                timed_out = True
            self._waiter.clear()
            if items := await self._xread_once():
                return items
            if timed_out and rem <= _HUB_FALLBACK_POLL_SECONDS:
                return []
        return []
