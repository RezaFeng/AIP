import asyncio
from collections.abc import Awaitable, Callable, Iterable
from dataclasses import dataclass, field
import json
import time

from redis.exceptions import RedisError
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from app.core.enums.run import RunEventType
from app.db.redis_client import get_redis_pool
from app.services.runtime.manager import RunningEventDraft, append_running_events

_LOCAL_STREAM_MAX_ENTRIES = 4096
_LOCAL_STREAM_RETENTION_SECONDS = 300.0
_REDIS_STREAM_MAXLEN = 4096
_REDIS_STREAM_ACTIVE_TTL = 3600
_REDIS_STREAM_TERMINAL_TTL = 300


def run_event_channel(run_id: str) -> str:
    return f"ypoint:run_events:{run_id}"


def run_stream_key(run_id: str) -> str:
    return f"ypoint:run_stream:{run_id}"


def workspace_thread_channel(thread_id: str) -> str:
    return f"yp:ws:events:{thread_id}"


def workspace_stream_key(thread_id: str) -> str:
    return f"yp:ws:stream:{thread_id}"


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


def _local_stream_tail_id(stream_key: str) -> str:
    bucket = _LOCAL_STREAMS.get(stream_key)
    if bucket is None or not bucket.entries:
        return "0-0"
    return bucket.entries[-1][0]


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


async def _publish_channel(channel: str, sequence: int | None = None, *, redis_enabled: bool = False) -> None:
    if not redis_enabled:
        return
    try:
        redis = await get_redis_pool()
        await asyncio.wait_for(redis.publish(channel, str(sequence or 0)), timeout=0.5)
    except (RedisError, RuntimeError, TimeoutError, OSError):
        return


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
    await _publish_channel(run_event_channel(run_id), sequence, redis_enabled=redis_enabled)


async def notify_workspace_event(thread_id: str, sequence: int | None = None, *, redis_enabled: bool = False) -> None:
    await publish_stream_entry(
        workspace_stream_key(thread_id),
        {"kind": "ws", "sequence": int(sequence or 0)},
        redis_enabled=redis_enabled,
    )
    await _publish_channel(workspace_thread_channel(thread_id), sequence, redis_enabled=redis_enabled)


class MultiChannelEventSubscription:
    def __init__(self, channels: Iterable[str] = (), *, redis_enabled: bool = False) -> None:
        self._channels: set[str] = set(channels)
        self._redis_enabled = redis_enabled
        self._pubsub = None

    async def __aenter__(self) -> "MultiChannelEventSubscription":
        if not self._redis_enabled:
            return self
        pubsub = None
        try:
            redis = await get_redis_pool()
            pubsub = redis.pubsub()
            if self._channels:
                await asyncio.wait_for(pubsub.subscribe(*self._channels), timeout=0.5)
            self._pubsub = pubsub
        except (RedisError, RuntimeError, TimeoutError, OSError):
            await self._close_pubsub(pubsub)
        return self

    async def __aexit__(self, exc_type, exc, tb) -> None:
        pubsub = self._pubsub
        self._pubsub = None
        await self._close_pubsub(pubsub)

    async def add_channels(self, channels: Iterable[str]) -> None:
        fresh = [ch for ch in channels if ch not in self._channels]
        if not fresh:
            return
        self._channels.update(fresh)
        if self._pubsub is None:
            return
        try:
            await asyncio.wait_for(self._pubsub.subscribe(*fresh), timeout=0.5)
        except (RedisError, RuntimeError, TimeoutError, OSError):
            pubsub = self._pubsub
            self._pubsub = None
            await self._close_pubsub(pubsub)

    async def _close_pubsub(self, pubsub) -> None:
        if pubsub is None:
            return
        if self._channels:
            try:
                await asyncio.wait_for(pubsub.unsubscribe(*self._channels), timeout=0.5)
            except (RedisError, RuntimeError, TimeoutError, OSError):
                pass
        close_method = getattr(pubsub, "aclose", None) or getattr(pubsub, "close", None)
        if close_method is not None:
            try:
                await close_method()
            except (RedisError, RuntimeError, TimeoutError, OSError):
                pass

    async def wait(self, *, timeout: float) -> bool:
        if self._pubsub is None or not self._channels:
            await asyncio.sleep(min(timeout, 0.2))
            return False
        try:
            message = await self._pubsub.get_message(ignore_subscribe_messages=True, timeout=timeout)
            if message is None:
                return False
            for _ in range(64):
                extra = await self._pubsub.get_message(ignore_subscribe_messages=True, timeout=0.0)
                if extra is None:
                    break
            return True
        except (RedisError, RuntimeError, TimeoutError, OSError):
            pubsub = self._pubsub
            self._pubsub = None
            await self._close_pubsub(pubsub)
            await asyncio.sleep(min(timeout, 0.2))
            return False


class RunEventSubscription(MultiChannelEventSubscription):
    def __init__(self, run_id: str, *, redis_enabled: bool = False) -> None:
        super().__init__((run_event_channel(run_id),), redis_enabled=redis_enabled)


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


class RunEventBuffer:
    def __init__(
        self,
        sessions: async_sessionmaker[AsyncSession],
        run_id: str,
        lease_token: str,
        *,
        flush_interval_ms: int = 50,
        flush_max_chars: int = 1024,
        redis_enabled: bool = False,
        should_suppress_text: Callable[[AsyncSession], Awaitable[bool]] | None = None,
    ) -> None:
        self._sessions = sessions
        self._run_id = run_id
        self._lease_token = lease_token
        self._flush_interval_seconds = flush_interval_ms / 1000.0
        self._flush_max_chars = flush_max_chars
        self._redis_enabled = redis_enabled
        self._should_suppress_text = should_suppress_text
        self._segment_id = "initial"
        self._anchor_seq = 0
        self._reasoning_ordinal = 0
        self._text_ordinal = 0
        self._current_reasoning_key: str | None = None
        self._current_text_key: str | None = None
        self._pending: list[list[str]] = []
        self._buffered_chars = 0
        self._first_buffered_at: float | None = None
        self._segment_order: list[tuple[str, str]] = []
        self._segment_chunks: dict[tuple[str, str], list[str]] = {}
        self._suppression_checked = False
        self._suppress_text = False

    def start_segment(self, segment_id: str, *, anchor_seq: int) -> None:
        self._segment_id = segment_id
        self._anchor_seq = anchor_seq
        self._current_reasoning_key = None
        self._current_text_key = None

    @property
    def has_pending(self) -> bool:
        return bool(self._pending)

    @property
    def has_uncommitted(self) -> bool:
        return bool(self._pending or self._segment_order)

    def time_until_flush(self) -> float | None:
        if self._first_buffered_at is None:
            return None
        return max(0.0, self._flush_interval_seconds - (time.monotonic() - self._first_buffered_at))

    def _message_key_for(self, event_type: str) -> str:
        if event_type == RunEventType.REASONING_DELTA:
            if self._current_reasoning_key is None:
                self._current_reasoning_key = f"reasoning:{self._anchor_seq}:{self._segment_id}:{self._reasoning_ordinal}"
                self._reasoning_ordinal += 1
            return self._current_reasoning_key
        if self._current_text_key is None:
            self._current_text_key = f"text:{self._anchor_seq}:{self._segment_id}:{self._text_ordinal}"
            self._text_ordinal += 1
        return self._current_text_key

    async def add_reasoning(self, content: str) -> None:
        await self._append(RunEventType.REASONING_DELTA, content)

    async def add_text(self, content: str) -> None:
        if not self._suppress_text:
            await self._append(RunEventType.TEXT_DELTA, content)

    async def _append(self, event_type: str, content: str) -> None:
        if not content:
            return
        if self._pending and self._pending[-1][0] == event_type:
            self._pending[-1][1] += content
        else:
            self._pending.append([event_type, content])
        self._buffered_chars += len(content)
        if self._first_buffered_at is None:
            self._first_buffered_at = time.monotonic()
        if self._buffered_chars >= self._flush_max_chars or time.monotonic() - self._first_buffered_at >= self._flush_interval_seconds:
            await self.flush_live()

    async def _ensure_suppression_checked(self, has_text: bool) -> None:
        if not has_text or self._should_suppress_text is None or self._suppression_checked:
            return
        self._suppression_checked = True
        async with self._sessions() as db:
            if await self._should_suppress_text(db):
                self._suppress_text = True

    async def flush_live(self) -> None:
        if not self._pending:
            return
        pending = self._pending
        self._pending = []
        self._buffered_chars = 0
        self._first_buffered_at = None
        await self._ensure_suppression_checked(any(et == RunEventType.TEXT_DELTA for et, _ in pending))
        if self._suppress_text:
            pending = [pair for pair in pending if pair[0] != RunEventType.TEXT_DELTA]
        if not pending:
            return
        ts_ms = int(time.time() * 1000)
        stream_key = run_stream_key(self._run_id)
        for event_type, text in pending:
            msg_key = self._message_key_for(event_type)
            bucket_key = (event_type, msg_key)
            if bucket_key not in self._segment_chunks:
                self._segment_order.append(bucket_key)
                self._segment_chunks[bucket_key] = []
            chunks = self._segment_chunks[bucket_key]
            for offset in range(0, len(text), 2048):
                piece = text[offset : offset + 2048]
                chunk_index = len(chunks)
                chunks.append(piece)
                await publish_stream_entry(
                    stream_key,
                    {
                        "kind": "delta",
                        "anchor_seq": self._anchor_seq,
                        "event_type": event_type,
                        "message_key": msg_key,
                        "chunk_index": chunk_index,
                        "content": piece,
                        "timestamp_ms": ts_ms,
                    },
                    redis_enabled=self._redis_enabled,
                )

    async def commit_segment(
        self,
        *,
        finish_segment_id: str | None = None,
        allow_cancel_requested: bool = False,
    ) -> int | None:
        await self.flush_live()
        drafts: list[RunningEventDraft] = []
        if self._segment_order:
            order = self._segment_order
            chunks_map = self._segment_chunks
            self._segment_order = []
            self._segment_chunks = {}
            for event_type, msg_key in order:
                chunks = chunks_map.get((event_type, msg_key)) or []
                if not chunks:
                    continue
                batch: list[str] = []
                batch_len = 0
                batch_start = 0
                for idx, chunk in enumerate(chunks):
                    if batch and batch_len + len(chunk) > 2048:
                        drafts.append(
                            RunningEventDraft(
                                event_type=event_type,
                                content="".join(batch),
                                details={
                                    "version": 1,
                                    "anchor_seq": self._anchor_seq,
                                    "message_key": msg_key,
                                    "chunk_start": batch_start,
                                    "chunk_lengths": [len(c) for c in batch],
                                },
                            )
                        )
                        batch = []
                        batch_len = 0
                        batch_start = idx
                    batch.append(chunk)
                    batch_len += len(chunk)
                if batch:
                    drafts.append(
                        RunningEventDraft(
                            event_type=event_type,
                            content="".join(batch),
                            details={
                                "version": 1,
                                "anchor_seq": self._anchor_seq,
                                "message_key": msg_key,
                                "chunk_start": batch_start,
                                "chunk_lengths": [len(c) for c in batch],
                            },
                        )
                    )
        if finish_segment_id is not None:
            drafts.append(
                RunningEventDraft(
                    event_type=RunEventType.MODEL_FINISHED,
                    details={
                        "version": 1,
                        "segment_id": finish_segment_id,
                    },
                )
            )
        self._current_reasoning_key = None
        self._current_text_key = None
        if not drafts:
            return None
        last_sequence: int | None = None
        async with self._sessions.begin() as db:
            events = await append_running_events(
                db,
                self._run_id,
                self._lease_token,
                drafts,
                allow_cancel_requested=allow_cancel_requested,
            )
            last_sequence = events[-1].sequence
        if last_sequence is not None:
            await notify_run_event(self._run_id, last_sequence, redis_enabled=self._redis_enabled)
        return last_sequence

    async def flush(self) -> None:
        await self.commit_segment(allow_cancel_requested=True)
