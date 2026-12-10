import asyncio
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
_WAKEUP_STREAM_MAXLEN = 128
_LOCAL_WAKEUP_SEQ = 0
_LOCAL_WAKEUP_WAITERS: set[asyncio.Event] = set()


def _bump_local_wakeup() -> None:
    global _LOCAL_WAKEUP_SEQ
    _LOCAL_WAKEUP_SEQ += 1
    for waiter in list(_LOCAL_WAKEUP_WAITERS):
        waiter.set()


async def notify_worker_wakeup(reason: str = "run_ready", *, redis_enabled: bool = False) -> None:
    """唤醒空闲等待中的 Worker 执行器（支持进程内 Event 与跨进程 Redis Stream 双路径）。"""
    _bump_local_wakeup()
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


class WorkerWakeupSubscription:
    """Worker 调度循环唤醒订阅器；Redis 不可用或未启用时自动回退进程内 Event。"""

    def __init__(self, *, redis_enabled: bool = False) -> None:
        self._redis_enabled = redis_enabled
        self._redis = None
        self._redis_cursor = "$"
        self._local_waiter = asyncio.Event()
        self._seen_seq = _LOCAL_WAKEUP_SEQ

    async def __aenter__(self) -> "WorkerWakeupSubscription":
        _LOCAL_WAKEUP_WAITERS.add(self._local_waiter)
        if self._redis_enabled:
            try:
                self._redis = await get_redis_pool()
                tail = await asyncio.wait_for(
                    self._redis.xrevrange(WORKER_WAKEUP_STREAM_KEY, "+", "-", count=1),
                    timeout=0.3,
                )
                if tail:
                    self._redis_cursor = _decode_stream_id(tail[0][0])
            except (RedisError, RuntimeError, TimeoutError, OSError):
                self._redis = None
        return self

    async def __aexit__(self, exc_type, exc, tb) -> None:
        _LOCAL_WAKEUP_WAITERS.discard(self._local_waiter)

    async def wait(self, *, timeout: float) -> bool:
        if timeout <= 0:
            return False
        if _LOCAL_WAKEUP_SEQ != self._seen_seq:
            self._seen_seq = _LOCAL_WAKEUP_SEQ
            return True
        self._local_waiter.clear()
        if _LOCAL_WAKEUP_SEQ != self._seen_seq:
            self._seen_seq = _LOCAL_WAKEUP_SEQ
            return True
        if self._redis is None:
            try:
                await asyncio.wait_for(self._local_waiter.wait(), timeout=timeout)
                self._seen_seq = _LOCAL_WAKEUP_SEQ
                return True
            except TimeoutError:
                return False

        block_ms = max(20, int(timeout * 1000))
        local_task = asyncio.create_task(self._local_waiter.wait())
        redis_task = asyncio.create_task(
            asyncio.wait_for(
                self._redis.xread({WORKER_WAKEUP_STREAM_KEY: self._redis_cursor}, count=16, block=block_ms),
                timeout=timeout + 0.5,
            )
        )
        try:
            done, pending = await asyncio.wait(
                {local_task, redis_task},
                timeout=timeout,
                return_when=asyncio.FIRST_COMPLETED,
            )
            for task in pending:
                task.cancel()
            if pending:
                await asyncio.gather(*pending, return_exceptions=True)
            if local_task in done and not local_task.cancelled():
                self._seen_seq = _LOCAL_WAKEUP_SEQ
                return True
            if redis_task in done and not redis_task.cancelled():
                try:
                    response = redis_task.result()
                    for _raw_key, entries in response or ():
                        if entries:
                            self._redis_cursor = _decode_stream_id(entries[-1][0])
                            return True
                except (RedisError, RuntimeError, TimeoutError, OSError):
                    self._redis = None
            return False
        finally:
            for task in (local_task, redis_task):
                if not task.done():
                    task.cancel()
                    with suppress(asyncio.CancelledError):
                        await task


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
