import asyncio
from collections.abc import Callable, Collection
from contextlib import suppress
import json
import time
from dataclasses import dataclass, field

from redis.exceptions import RedisError

from app.db.redis_client import get_redis_pool


_LOCAL_STREAM_MAX_ENTRIES = 4096
_LOCAL_STREAM_RETENTION_SECONDS = 300.0
_REDIS_STREAM_MAXLEN = 4096
_REDIS_STREAM_ACTIVE_TTL = 3600
_REDIS_STREAM_TERMINAL_TTL = 300
WORKER_WAKEUP_STREAM_KEY = "ypoint:worker:wakeup"
WORKER_CONTROL_STREAM_KEY = "ypoint:worker:control"
_WAKEUP_STREAM_MAXLEN = 128
_CONTROL_STREAM_MAXLEN = 256
_LOCAL_WAKEUP_SEQ = 0
_LOCAL_WAKEUP_REASON_SEQS: dict[str, int] = {}
_LOCAL_WAKEUP_LISTENERS: set[Callable[[str], None]] = set()
_LOCAL_CANCEL_LISTENERS: set[Callable[[str], None]] = set()


def _bump_local_wakeup(reason: str = "run_ready") -> None:
    global _LOCAL_WAKEUP_SEQ
    _LOCAL_WAKEUP_SEQ += 1
    _LOCAL_WAKEUP_REASON_SEQS[reason] = _LOCAL_WAKEUP_SEQ
    for listener in list(_LOCAL_WAKEUP_LISTENERS):
        with suppress(Exception):
            listener(reason)


async def notify_worker_wakeup(reason: str = "run_ready", *, redis_enabled: bool = False) -> None:
    """唤醒空闲等待中的 Worker 执行器（支持进程内 Event 与跨进程 Redis Stream 双路径）。"""
    _bump_local_wakeup(reason)
    if redis_enabled:
        try:
            redis = await get_redis_pool()
            await asyncio.wait_for(
                redis.xadd(
                    WORKER_WAKEUP_STREAM_KEY,
                    {"reason": reason, "ts": str(int(time.time() * 1000))},
                    maxlen=_WAKEUP_STREAM_MAXLEN,
                    approximate=True,
                ),
                timeout=0.3,
            )
        except (RedisError, RuntimeError, TimeoutError, OSError):
            pass


async def notify_run_cancel(run_id: str, *, redis_enabled: bool = False) -> None:
    """向持有该 run_id 的 Worker 广播实时取消信号（进程内回调 + Redis 控制流双路径）。"""
    if not run_id:
        return
    for listener in list(_LOCAL_CANCEL_LISTENERS):
        with suppress(Exception):
            listener(run_id)
    if redis_enabled:
        try:
            redis = await get_redis_pool()
            await asyncio.wait_for(
                redis.xadd(
                    WORKER_CONTROL_STREAM_KEY,
                    {"action": "cancel", "run_id": run_id, "ts": str(int(time.time() * 1000))},
                    maxlen=_CONTROL_STREAM_MAXLEN,
                    approximate=True,
                ),
                timeout=0.3,
            )
        except (RedisError, RuntimeError, TimeoutError, OSError):
            pass


def _decode_field(raw_fields: dict, name: str) -> str | None:
    raw = raw_fields.get(name.encode("ascii")) if name.encode("ascii") in raw_fields else raw_fields.get(name)
    if raw is None:
        return None
    return raw.decode("utf-8", errors="replace") if isinstance(raw, bytes) else str(raw)


class WakeupChannel:
    """单消费者独立的唤醒通道：持有独立游标与 Event，避免多工作负载互相吞信号或竞态清事件。"""

    def __init__(
        self,
        subscription: "WorkerWakeupSubscription",
        *,
        reasons: Collection[str] | None = None,
        exclude_reasons: Collection[str] = (),
    ) -> None:
        self._sub = subscription
        self._reasons = frozenset(reasons) if reasons is not None else None
        self._exclude_reasons = frozenset(exclude_reasons)
        self._event = asyncio.Event()
        self._seen_local: dict[str, int] = dict(_LOCAL_WAKEUP_REASON_SEQS)
        self._seen_redis: dict[str, int] = dict(subscription._redis_reason_seqs)

    def _matches(self, reason: str) -> bool:
        if self._reasons is not None:
            return reason in self._reasons
        return reason not in self._exclude_reasons

    def _notify(self, reason: str) -> None:
        if self._matches(reason):
            self._event.set()

    def _consume_pending(self) -> bool:
        changed = False
        for reason, cur in list(_LOCAL_WAKEUP_REASON_SEQS.items()):
            if self._matches(reason) and cur != self._seen_local.get(reason, 0):
                self._seen_local[reason] = cur
                changed = True
        for reason, cur in list(self._sub._redis_reason_seqs.items()):
            if self._matches(reason) and cur != self._seen_redis.get(reason, 0):
                self._seen_redis[reason] = cur
                changed = True
        return changed

    async def wait(self, *, timeout: float) -> bool:
        if timeout <= 0:
            return False
        deadline = time.monotonic() + timeout
        while True:
            if self._consume_pending():
                return True
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                return False
            self._event.clear()
            if self._consume_pending():
                return True
            try:
                await asyncio.wait_for(self._event.wait(), timeout=remaining)
            except TimeoutError:
                return self._consume_pending()

    def close(self) -> None:
        self._sub._channels.discard(self)


class WorkerWakeupSubscription:
    """Worker 调度与控制面统一订阅器；启用 Redis 时复用单条后台 XREAD 协程，并向各独立消费通道扇出。"""

    def __init__(
        self,
        *,
        redis_enabled: bool = False,
        on_cancel: Callable[[str], None] | None = None,
    ) -> None:
        self._redis_enabled = redis_enabled
        self._on_cancel = on_cancel
        self._redis = None
        self._redis_cursor = "$"
        self._control_cursor = "$"
        self._redis_wakeup_seq = 0
        self._redis_reason_seqs: dict[str, int] = {}
        self._channels: set[WakeupChannel] = set()
        self._default_channel = self.channel()
        self._reader_task: asyncio.Task[None] | None = None
        self._closed = False

    def channel(
        self,
        *,
        reasons: Collection[str] | None = None,
        exclude_reasons: Collection[str] = (),
    ) -> WakeupChannel:
        """创建拥有独立游标与 Event 的消费通道。"""
        ch = WakeupChannel(self, reasons=reasons, exclude_reasons=exclude_reasons)
        self._channels.add(ch)
        return ch

    def _notify_channels(self, reason: str) -> None:
        for ch in list(self._channels):
            ch._notify(reason)

    def _dispatch_cancel(self, run_id: str) -> None:
        if self._on_cancel is not None and run_id:
            with suppress(Exception):
                self._on_cancel(run_id)

    async def _redis_reader_loop(self) -> None:
        while not self._closed and self._redis is not None:
            try:
                streams = {
                    WORKER_WAKEUP_STREAM_KEY: self._redis_cursor,
                    WORKER_CONTROL_STREAM_KEY: self._control_cursor,
                }
                response = await self._redis.xread(
                    streams,
                    count=32,
                    block=1000,
                )
                for raw_key, entries in response or ():
                    if not entries:
                        continue
                    key = _decode_stream_id(raw_key)
                    if key == WORKER_CONTROL_STREAM_KEY:
                        self._control_cursor = _decode_stream_id(entries[-1][0])
                        for _raw_id, fields in entries:
                            if _decode_field(fields, "action") == "cancel":
                                run_id = _decode_field(fields, "run_id")
                                if run_id:
                                    self._dispatch_cancel(run_id)
                    else:
                        self._redis_cursor = _decode_stream_id(entries[-1][0])
                        for _raw_id, fields in entries:
                            reason = _decode_field(fields, "reason") or "run_ready"
                            self._redis_wakeup_seq += 1
                            self._redis_reason_seqs[reason] = self._redis_wakeup_seq
                            self._notify_channels(reason)
            except asyncio.CancelledError:
                raise
            except (RedisError, RuntimeError, TimeoutError, OSError):
                await asyncio.sleep(0.5)

    async def __aenter__(self) -> "WorkerWakeupSubscription":
        self._closed = False
        _LOCAL_WAKEUP_LISTENERS.add(self._notify_channels)
        _LOCAL_CANCEL_LISTENERS.add(self._dispatch_cancel)
        if self._redis_enabled:
            try:
                self._redis = await get_redis_pool()
                tail = await asyncio.wait_for(
                    self._redis.xrevrange(WORKER_WAKEUP_STREAM_KEY, "+", "-", count=1),
                    timeout=0.3,
                )
                if tail:
                    self._redis_cursor = _decode_stream_id(tail[0][0])
                ctrl_tail = await asyncio.wait_for(
                    self._redis.xrevrange(WORKER_CONTROL_STREAM_KEY, "+", "-", count=1),
                    timeout=0.3,
                )
                if ctrl_tail:
                    self._control_cursor = _decode_stream_id(ctrl_tail[0][0])
                self._reader_task = asyncio.create_task(self._redis_reader_loop())
            except (RedisError, RuntimeError, TimeoutError, OSError):
                self._redis = None
        return self

    async def __aexit__(self, exc_type, exc, tb) -> None:
        self._closed = True
        _LOCAL_WAKEUP_LISTENERS.discard(self._notify_channels)
        _LOCAL_CANCEL_LISTENERS.discard(self._dispatch_cancel)
        if self._reader_task is not None:
            self._reader_task.cancel()
            with suppress(asyncio.CancelledError):
                await self._reader_task
            self._reader_task = None
        self._channels.clear()

    async def wait(self, *, timeout: float) -> bool:
        return await self._default_channel.wait(timeout=timeout)


def run_stream_key(run_id: str) -> str:
    return f"ypoint:run_stream:{run_id}"


@dataclass(slots=True)
class _LocalStreamBucket:
    entries: list[tuple[str, dict]] = field(default_factory=list)
    seq: int = 0
    waiters: set[asyncio.Event] = field(default_factory=set)
    updated_at: float = field(default_factory=time.monotonic)
    terminal_at: float | None = None


_LOCAL_STREAMS: dict[str, _LocalStreamBucket] = {}


def _prune_local_streams(now: float) -> None:
    if len(_LOCAL_STREAMS) <= 64:
        return
    expired = [
        key
        for key, bucket in _LOCAL_STREAMS.items()
        if not bucket.waiters
        and (
            (bucket.terminal_at is not None and now - bucket.terminal_at >= _LOCAL_STREAM_RETENTION_SECONDS)
            or now - bucket.updated_at >= _REDIS_STREAM_ACTIVE_TTL
        )
    ]
    for key in expired:
        _LOCAL_STREAMS.pop(key, None)


def _append_local_stream(stream_key: str, entry: dict, *, terminal: bool = False) -> str:
    now = time.monotonic()
    _prune_local_streams(now)
    bucket = _LOCAL_STREAMS.get(stream_key)
    if bucket is None:
        bucket = _LocalStreamBucket()
        _LOCAL_STREAMS[stream_key] = bucket
    bucket.seq += 1
    entry_id = f"{bucket.seq}-0"
    bucket.entries.append((entry_id, entry))
    if len(bucket.entries) > _LOCAL_STREAM_MAX_ENTRIES:
        del bucket.entries[: len(bucket.entries) - _LOCAL_STREAM_MAX_ENTRIES]
    bucket.updated_at = now
    if terminal:
        bucket.terminal_at = now
    for waiter in list(bucket.waiters):
        waiter.set()
    return entry_id


def _read_local_stream_after(stream_key: str, after_id: str) -> list[tuple[str, dict]]:
    bucket = _LOCAL_STREAMS.get(stream_key)
    if bucket is None or not bucket.entries:
        return []
    if after_id in ("0", "0-0", ""):
        return list(bucket.entries)
    after_seq = int(after_id.split("-", 1)[0]) if after_id[0].isdigit() else 0
    return [(eid, payload) for eid, payload in bucket.entries if int(eid.split("-", 1)[0]) > after_seq]


def _decode_stream_entry(raw_fields: dict) -> dict | None:
    raw = raw_fields.get(b"data") if b"data" in raw_fields else raw_fields.get("data")
    if raw is None:
        return None
    if isinstance(raw, bytes):
        raw = raw.decode("utf-8", errors="replace")
    try:
        parsed = json.loads(raw)
        return parsed if isinstance(parsed, dict) else None
    except (TypeError, ValueError):
        return None


def _decode_stream_id(raw_id: bytes | str) -> str:
    return raw_id.decode("ascii") if isinstance(raw_id, bytes) else str(raw_id)


async def publish_stream_entry(
    stream_key: str,
    entry: dict,
    *,
    redis_enabled: bool = False,
    terminal: bool = False,
) -> str:
    if redis_enabled:
        try:
            redis = await get_redis_pool()
            payload = json.dumps(entry, ensure_ascii=False)
            raw_id = await asyncio.wait_for(
                redis.xadd(stream_key, {"data": payload}, maxlen=_REDIS_STREAM_MAXLEN, approximate=True),
                timeout=0.5,
            )
            ttl = _REDIS_STREAM_TERMINAL_TTL if terminal else _REDIS_STREAM_ACTIVE_TTL
            await asyncio.wait_for(redis.expire(stream_key, ttl), timeout=0.5)
            return _decode_stream_id(raw_id)
        except (RedisError, RuntimeError, TimeoutError, OSError):
            pass
    return _append_local_stream(stream_key, entry, terminal=terminal)


async def read_uncommitted_live_deltas(
    run_id: str,
    *,
    anchor_seq: int,
    redis_enabled: bool = False,
) -> tuple[list[dict], str]:
    key = run_stream_key(run_id)
    pairs: list[tuple[str, dict]] = []
    if redis_enabled:
        try:
            redis = await get_redis_pool()
            raw_entries = await asyncio.wait_for(redis.xrange(key, "-", "+"), timeout=0.5)
            for raw_id, fields in raw_entries:
                parsed = _decode_stream_entry(fields)
                if parsed is not None:
                    pairs.append((_decode_stream_id(raw_id), parsed))
            tail_id = pairs[-1][0] if pairs else "0-0"
            deltas = [
                item
                for _, item in pairs
                if item.get("kind") == "delta" and int(item.get("anchor_seq", -1)) == anchor_seq
            ]
            return deltas, tail_id
        except (RedisError, RuntimeError, TimeoutError, OSError):
            pass
    pairs = _read_local_stream_after(key, "0-0")
    tail_id = pairs[-1][0] if pairs else "0-0"
    deltas = [
        item
        for _, item in pairs
        if item.get("kind") == "delta" and int(item.get("anchor_seq", -1)) == anchor_seq
    ]
    return deltas, tail_id


async def notify_run_event(
    run_id: str,
    sequence: int | None = None,
    *,
    terminal: bool = False,
    redis_enabled: bool = False,
) -> None:
    await publish_stream_entry(
        run_stream_key(run_id),
        {"kind": "pg", "sequence": int(sequence or 0), "terminal": bool(terminal)},
        redis_enabled=redis_enabled,
        terminal=terminal,
    )


class LiveStreamSubscription:
    def __init__(self, streams: dict[str, str] | None = None, *, redis_enabled: bool = False) -> None:
        self._streams: dict[str, str] = dict(streams or {})
        self._redis_enabled = redis_enabled
        self._redis = None
        self._waiter = asyncio.Event()

    async def __aenter__(self) -> "LiveStreamSubscription":
        if self._redis_enabled:
            try:
                self._redis = await get_redis_pool()
            except (RedisError, RuntimeError, TimeoutError, OSError):
                self._redis = None
        if self._redis is None:
            for key in self._streams:
                self._attach_local_waiter(key)
        return self

    async def __aexit__(self, exc_type, exc, tb) -> None:
        for key in list(self._streams):
            bucket = _LOCAL_STREAMS.get(key)
            if bucket is not None:
                bucket.waiters.discard(self._waiter)

    def _attach_local_waiter(self, key: str) -> None:
        bucket = _LOCAL_STREAMS.get(key)
        if bucket is None:
            bucket = _LocalStreamBucket()
            _LOCAL_STREAMS[key] = bucket
        bucket.waiters.add(self._waiter)

    async def add_stream(self, stream_key: str, *, last_id: str = "0-0") -> None:
        if stream_key in self._streams:
            return
        self._streams[stream_key] = last_id
        if self._redis is None:
            self._attach_local_waiter(stream_key)

    def remove_stream(self, stream_key: str) -> None:
        self._streams.pop(stream_key, None)
        bucket = _LOCAL_STREAMS.get(stream_key)
        if bucket is not None:
            bucket.waiters.discard(self._waiter)

    def _drain_local(self) -> list[tuple[str, dict]]:
        results: list[tuple[str, dict]] = []
        for key, cursor in list(self._streams.items()):
            items = _read_local_stream_after(key, cursor)
            if items:
                self._streams[key] = items[-1][0]
                for _, entry in items:
                    results.append((key, entry))
        return results

    async def read(self, *, timeout: float) -> list[tuple[str, dict]]:
        if not self._streams:
            await asyncio.sleep(min(timeout, 0.2))
            return []
        if self._redis is not None:
            block_ms = max(20, int(timeout * 1000))
            try:
                response = await asyncio.wait_for(
                    self._redis.xread(self._streams, count=64, block=block_ms),
                    timeout=timeout + 1.0,
                )
                results: list[tuple[str, dict]] = []
                for raw_key, entries in response or ():
                    key = _decode_stream_id(raw_key)
                    for raw_id, fields in entries:
                        eid = _decode_stream_id(raw_id)
                        self._streams[key] = eid
                        parsed = _decode_stream_entry(fields)
                        if parsed is not None:
                            results.append((key, parsed))
                return results
            except (RedisError, RuntimeError, TimeoutError, OSError):
                self._redis = None
                for key in self._streams:
                    self._attach_local_waiter(key)
        drained = self._drain_local()
        if drained:
            return drained
        self._waiter.clear()
        drained = self._drain_local()
        if drained:
            return drained
        try:
            await asyncio.wait_for(self._waiter.wait(), timeout=min(timeout, 0.25))
        except TimeoutError:
            return []
        return self._drain_local()
