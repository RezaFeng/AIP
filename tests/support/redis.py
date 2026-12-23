# -*- coding: utf-8 -*-
"""零外部依赖内存异步 Redis 客户端，供离线单测确定性运行并覆盖 Stream/PubSub/ZSET Lua/锁脚本契约。"""

from __future__ import annotations

import asyncio
from collections.abc import Iterable, Mapping
from contextlib import suppress
from dataclasses import dataclass, field
import time
from typing import Any

from redis.asyncio import Redis as AsyncRedis


def _to_str(value: Any) -> str:
    if isinstance(value, bytes):
        return value.decode("utf-8", errors="replace")
    if isinstance(value, memoryview):
        return value.tobytes().decode("utf-8", errors="replace")
    return str(value)


def _parse_stream_id(raw: str) -> tuple[int, int]:
    if not raw or raw in ("-", "0", "0-0"):
        return (0, 0)
    if raw == "+":
        return (1 << 62, 1 << 62)
    parts = raw.split("-", 1)
    try:
        ms = int(parts[0])
        seq = int(parts[1]) if len(parts) > 1 else 0
        return (ms, seq)
    except ValueError:
        return (0, 0)


def _parse_score_bound(bound: float | str) -> tuple[float, bool]:
    if isinstance(bound, (int, float)):
        return float(bound), False
    text = str(bound).strip().lower()
    if text == "-inf":
        return float("-inf"), False
    if text == "+inf" or text == "inf":
        return float("inf"), False
    if text.startswith("("):
        return float(text[1:]), True
    return float(text), False


@dataclass(slots=True)
class _StreamState:
    entries: list[tuple[str, dict[str, str]]] = field(default_factory=list)
    last_ms: int = 0
    last_seq: int = 0


class _InMemoryPubSub:
    """内存异步 Pub/Sub 订阅器，支持 subscribe/unsubscribe/get_message/aclose。"""

    def __init__(self, redis: InMemoryRedisClient) -> None:
        self._redis = redis
        self._channels: set[str] = set()
        self._queue: asyncio.Queue[dict[str, Any]] = asyncio.Queue()
        self._closed = False

    async def subscribe(self, *channels: str) -> None:
        for ch in channels:
            name = _to_str(ch)
            self._channels.add(name)
            self._redis._pubsub_channels.setdefault(name, set()).add(self)

    async def unsubscribe(self, *channels: str) -> None:
        targets = tuple(_to_str(c) for c in channels) if channels else tuple(self._channels)
        for name in targets:
            self._channels.discard(name)
            subs = self._redis._pubsub_channels.get(name)
            if subs is not None:
                subs.discard(self)
                if not subs:
                    self._redis._pubsub_channels.pop(name, None)

    async def get_message(self, *, ignore_subscribe_messages: bool = False, timeout: float = 0.0) -> dict[str, Any] | None:
        del ignore_subscribe_messages
        if self._closed:
            return None
        wait = max(0.0, float(timeout))
        if wait == 0.0:
            try:
                return self._queue.get_nowait()
            except asyncio.QueueEmpty:
                return None
        try:
            return await asyncio.wait_for(self._queue.get(), timeout=wait)
        except TimeoutError:
            return None

    async def aclose(self) -> None:
        if self._closed:
            return
        self._closed = True
        await self.unsubscribe()

    async def close(self) -> None:
        await self.aclose()


class _InMemoryPipeline:
    """内存异步 Pipeline：收集命令并在 execute() 时按序执行。"""

    def __init__(self, redis: InMemoryRedisClient, *, transaction: bool = True) -> None:
        self._redis = redis
        self.transaction = transaction
        self._ops: list[tuple[str, tuple[Any, ...], dict[str, Any]]] = []

    async def __aenter__(self) -> _InMemoryPipeline:
        return self

    async def __aexit__(self, exc_type: Any, exc: Any, tb: Any) -> None:
        return None

    def __getattr__(self, name: str) -> Any:
        target = getattr(self._redis, name, None)
        if not callable(target):
            raise AttributeError(name)

        def _record(*args: Any, **kwargs: Any) -> _InMemoryPipeline:
            self._ops.append((name, args, kwargs))
            return self

        return _record

    async def execute(self) -> list[Any]:
        ops = list(self._ops)
        self._ops.clear()
        results: list[Any] = []
        for name, args, kwargs in ops:
            results.append(await getattr(self._redis, name)(*args, **kwargs))
        return results

    def reset(self) -> None:
        self._ops.clear()


class _InMemoryScript:
    def __init__(self, redis: InMemoryRedisClient, script: str) -> None:
        self._redis = redis
        self._script = script

    async def __call__(self, keys: Iterable[Any] = (), args: Iterable[Any] = (), client: Any = None) -> Any:
        del client
        key_list = list(keys)
        arg_list = list(args)
        return await self._redis.eval(self._script, len(key_list), *key_list, *arg_list)


class InMemoryRedisClient(AsyncRedis):
    """继承 redis.asyncio.Redis 以兼容 opensandbox 类型校验；零网络连接、纯内存确定性执行。"""

    def __init__(self) -> None:
        # 刻意跳过 AsyncRedis.__init__()，避免构造连接池或触碰网络；置 connection=None 以保证 __del__ 安全。
        self.connection = None
        self._kv: dict[str, str] = {}
        self._zsets: dict[str, dict[str, float]] = {}
        self._hashes: dict[str, dict[str, str]] = {}
        self._lists: dict[str, list[str]] = {}
        self._streams: dict[str, _StreamState] = {}
        self._expires_at: dict[str, float] = {}
        self._pubsub_channels: dict[str, set[_InMemoryPubSub]] = {}
        self._stream_waiters: dict[str, set[asyncio.Event]] = {}
        self.closed = False

    def reset(self) -> None:
        self._kv.clear()
        self._zsets.clear()
        self._hashes.clear()
        self._lists.clear()
        self._streams.clear()
        self._expires_at.clear()
        self._pubsub_channels.clear()
        for waiters in self._stream_waiters.values():
            for ev in waiters:
                ev.set()
        self._stream_waiters.clear()
        self.closed = False

    def _purge_if_expired(self, key: str) -> None:
        exp = self._expires_at.get(key)
        if exp is not None and time.time() >= exp:
            self._delete_key(key)

    def _delete_key(self, key: str) -> bool:
        existed = False
        existed = (self._kv.pop(key, None) is not None) or existed
        existed = (self._zsets.pop(key, None) is not None) or existed
        existed = (self._hashes.pop(key, None) is not None) or existed
        existed = (self._lists.pop(key, None) is not None) or existed
        existed = (self._streams.pop(key, None) is not None) or existed
        self._expires_at.pop(key, None)
        return existed

    def _has_key(self, key: str) -> bool:
        self._purge_if_expired(key)
        return key in self._kv or key in self._zsets or key in self._hashes or key in self._lists or key in self._streams

    def _set_expiry_ms(self, key: str, ms: float) -> None:
        if ms <= 0:
            self._delete_key(key)
        else:
            self._expires_at[key] = time.time() + (ms / 1000.0)

    def _notify_stream(self, key: str) -> None:
        waiters = self._stream_waiters.get(key)
        if waiters:
            for ev in list(waiters):
                ev.set()

    async def ping(self, **kwargs: Any) -> bool:
        del kwargs
        return True

    async def get(self, name: Any) -> str | None:
        key = _to_str(name)
        self._purge_if_expired(key)
        return self._kv.get(key)

    async def set(
        self,
        name: Any,
        value: Any,
        ex: Any = None,
        px: Any = None,
        nx: bool = False,
        xx: bool = False,
        keepttl: bool = False,
        get: bool = False,
        exat: Any = None,
        pxat: Any = None,
    ) -> Any:
        del keepttl, exat, pxat
        key = _to_str(name)
        exists = self._has_key(key)
        if nx and exists:
            return None if get else False
        if xx and not exists:
            return None if get else False
        prev = self._kv.get(key) if get else None
        self._kv[key] = _to_str(value)
        if px is not None:
            self._set_expiry_ms(key, float(px.total_seconds() * 1000.0 if hasattr(px, "total_seconds") else px))
        elif ex is not None:
            self._set_expiry_ms(key, float(ex.total_seconds() if hasattr(ex, "total_seconds") else ex) * 1000.0)
        else:
            self._expires_at.pop(key, None)
        return prev if get else True

    async def setex(self, name: Any, time: Any, value: Any) -> Any:  # noqa: A002
        return await self.set(name, value, ex=time)

    async def mget(self, keys: Iterable[Any], *args: Any) -> list[str | None]:
        all_keys = list(keys) if isinstance(keys, (list, tuple, set)) else [keys]
        all_keys.extend(args)
        out: list[str | None] = []
        for raw in all_keys:
            key = _to_str(raw)
            self._purge_if_expired(key)
            out.append(self._kv.get(key))
        return out

    async def incr(self, name: Any, amount: int = 1) -> int:
        key = _to_str(name)
        self._purge_if_expired(key)
        current = int(self._kv.get(key, "0"))
        nxt = current + int(amount)
        self._kv[key] = str(nxt)
        return nxt

    async def delete(self, *names: Any) -> int:
        removed = 0
        for raw in names:
            if self._delete_key(_to_str(raw)):
                removed += 1
        return removed

    async def expire(
        self,
        name: Any,
        time: Any,  # noqa: A002
        nx: bool = False,
        xx: bool = False,
        gt: bool = False,
        lt: bool = False,
    ) -> Any:
        del nx, xx, gt, lt
        key = _to_str(name)
        if not self._has_key(key):
            return False
        secs = time.total_seconds() if hasattr(time, "total_seconds") else float(time)
        self._set_expiry_ms(key, secs * 1000.0)
        return True

    async def pexpire(
        self,
        name: Any,
        time: Any,  # noqa: A002
        nx: bool = False,
        xx: bool = False,
        gt: bool = False,
        lt: bool = False,
    ) -> Any:
        del nx, xx, gt, lt
        key = _to_str(name)
        if not self._has_key(key):
            return False
        ms = time.total_seconds() * 1000.0 if hasattr(time, "total_seconds") else float(time)
        self._set_expiry_ms(key, ms)
        return True

    async def zadd(
        self,
        name: Any,
        mapping: Mapping[Any, Any],
        nx: bool = False,
        xx: bool = False,
        ch: bool = False,
        incr: bool = False,
        gt: bool = False,
        lt: bool = False,
    ) -> Any:
        del nx, xx, ch, incr, gt, lt
        key = _to_str(name)
        self._purge_if_expired(key)
        bucket = self._zsets.setdefault(key, {})
        added = 0
        for member, score in mapping.items():
            m = _to_str(member)
            if m not in bucket:
                added += 1
            bucket[m] = float(score)
        return added

    async def zrem(self, name: Any, *values: Any) -> int:
        key = _to_str(name)
        self._purge_if_expired(key)
        bucket = self._zsets.get(key)
        if not bucket:
            return 0
        removed = 0
        for val in values:
            if bucket.pop(_to_str(val), None) is not None:
                removed += 1
        if not bucket:
            self._zsets.pop(key, None)
        return removed

    async def zcard(self, name: Any) -> int:
        key = _to_str(name)
        self._purge_if_expired(key)
        return len(self._zsets.get(key, ()))

    async def zscore(self, name: Any, value: Any) -> float | None:
        key = _to_str(name)
        self._purge_if_expired(key)
        bucket = self._zsets.get(key)
        return None if bucket is None else bucket.get(_to_str(value))

    async def zremrangebyscore(self, name: Any, min: float | str, max: float | str) -> int:  # noqa: A002
        key = _to_str(name)
        self._purge_if_expired(key)
        bucket = self._zsets.get(key)
        if not bucket:
            return 0
        lo, lo_exc = _parse_score_bound(min)
        hi, hi_exc = _parse_score_bound(max)
        victims = [member for member, score in bucket.items() if ((score > lo) if lo_exc else (score >= lo)) and ((score < hi) if hi_exc else (score <= hi))]
        for member in victims:
            bucket.pop(member, None)
        if not bucket:
            self._zsets.pop(key, None)
        return len(victims)

    async def hget(self, name: Any, key: Any) -> str | None:
        hkey = _to_str(name)
        self._purge_if_expired(hkey)
        return self._hashes.get(hkey, {}).get(_to_str(key))

    async def hset(self, name: Any, key: Any = None, value: Any = None, mapping: Mapping[Any, Any] | None = None, items: Any = None) -> int:
        del items
        hkey = _to_str(name)
        self._purge_if_expired(hkey)
        bucket = self._hashes.setdefault(hkey, {})
        added = 0
        if key is not None:
            fk = _to_str(key)
            if fk not in bucket:
                added += 1
            bucket[fk] = _to_str(value)
        if mapping:
            for k, v in mapping.items():
                fk = _to_str(k)
                if fk not in bucket:
                    added += 1
                bucket[fk] = _to_str(v)
        return added

    async def hdel(self, name: Any, *keys: Any) -> int:
        hkey = _to_str(name)
        self._purge_if_expired(hkey)
        bucket = self._hashes.get(hkey)
        if not bucket:
            return 0
        removed = 0
        for field_key in keys:
            if bucket.pop(_to_str(field_key), None) is not None:
                removed += 1
        return removed

    async def hlen(self, name: Any) -> int:
        hkey = _to_str(name)
        self._purge_if_expired(hkey)
        return len(self._hashes.get(hkey, ()))

    async def hgetall(self, name: Any) -> dict[str, str]:
        hkey = _to_str(name)
        self._purge_if_expired(hkey)
        return dict(self._hashes.get(hkey, ()))

    async def rpush(self, name: Any, *values: Any) -> int:
        lkey = _to_str(name)
        self._purge_if_expired(lkey)
        items = self._lists.setdefault(lkey, [])
        for val in values:
            items.append(_to_str(val))
        return len(items)

    async def lpop(self, name: Any, count: int | None = None) -> Any:
        lkey = _to_str(name)
        self._purge_if_expired(lkey)
        items = self._lists.get(lkey)
        if not items:
            return None
        if count is None:
            return items.pop(0)
        taken = items[:count]
        del items[:count]
        return taken

    async def lrem(self, name: Any, count: int, value: Any) -> int:
        lkey = _to_str(name)
        self._purge_if_expired(lkey)
        items = self._lists.get(lkey)
        if not items:
            return 0
        target = _to_str(value)
        removed = 0
        if count == 0:
            new_items = [x for x in items if x != target]
            removed = len(items) - len(new_items)
            self._lists[lkey] = new_items
        elif count > 0:
            new_items = []
            for x in items:
                if x == target and removed < count:
                    removed += 1
                else:
                    new_items.append(x)
            self._lists[lkey] = new_items
        else:
            limit = -count
            rev_out = []
            for x in reversed(items):
                if x == target and removed < limit:
                    removed += 1
                else:
                    rev_out.append(x)
            self._lists[lkey] = list(reversed(rev_out))
        return removed

    async def lrange(self, name: Any, start: int, end: int) -> list[str]:
        lkey = _to_str(name)
        self._purge_if_expired(lkey)
        items = self._lists.get(lkey)
        if not items:
            return []
        size = len(items)
        s = start + size if start < 0 else start
        e = end + size if end < 0 else end
        if s < 0:
            s = 0
        if e >= size:
            e = size - 1
        if s > e or s >= size:
            return []
        return list(items[s : e + 1])

    async def xadd(
        self,
        name: Any,
        fields: Mapping[Any, Any],
        id: Any = "*",  # noqa: A002
        maxlen: int | None = None,
        approximate: bool = True,
        nomkstream: bool = False,
        minid: Any = None,
        limit: int | None = None,
    ) -> Any:
        del approximate, nomkstream, minid, limit
        key = _to_str(name)
        self._purge_if_expired(key)
        stream = self._streams.setdefault(key, _StreamState())
        if id == "*" or not id:
            now_ms = int(time.time() * 1000)
            if now_ms > stream.last_ms:
                stream.last_ms, stream.last_seq = now_ms, 0
            else:
                stream.last_seq += 1
            entry_id = f"{stream.last_ms}-{stream.last_seq}"
        else:
            entry_id = _to_str(id)
            ms, seq = _parse_stream_id(entry_id)
            if (ms, seq) >= (stream.last_ms, stream.last_seq):
                stream.last_ms, stream.last_seq = ms, seq
        encoded = {_to_str(k): _to_str(v) for k, v in fields.items()}
        stream.entries.append((entry_id, encoded))
        if maxlen is not None and maxlen >= 0 and len(stream.entries) > maxlen:
            del stream.entries[: len(stream.entries) - maxlen]
        self._notify_stream(key)
        return entry_id

    async def xrange(self, name: Any, min: Any = "-", max: Any = "+", count: int | None = None) -> Any:  # noqa: A002
        key = _to_str(name)
        self._purge_if_expired(key)
        stream = self._streams.get(key)
        if not stream or not stream.entries:
            return []
        lo = _parse_stream_id(_to_str(min))
        hi = _parse_stream_id(_to_str(max))
        matched = [(eid, dict(f)) for eid, f in stream.entries if lo <= _parse_stream_id(eid) <= hi]
        return matched[:count] if count is not None else matched

    async def xrevrange(self, name: Any, max: Any = "+", min: Any = "-", count: int | None = None) -> Any:  # noqa: A002
        key = _to_str(name)
        self._purge_if_expired(key)
        stream = self._streams.get(key)
        if not stream or not stream.entries:
            return []
        lo = _parse_stream_id(_to_str(min))
        hi = _parse_stream_id(_to_str(max))
        matched = [(eid, dict(f)) for eid, f in reversed(stream.entries) if lo <= _parse_stream_id(eid) <= hi]
        return matched[:count] if count is not None else matched

    def _read_streams_once(
        self,
        cursors: dict[str, tuple[int, int]],
        count: int | None,
    ) -> list[tuple[str, list[tuple[str, dict[str, str]]]]]:
        response: list[tuple[str, list[tuple[str, dict[str, str]]]]] = []
        for key, after in cursors.items():
            self._purge_if_expired(key)
            stream = self._streams.get(key)
            if not stream or not stream.entries:
                continue
            matched = [(eid, dict(f)) for eid, f in stream.entries if _parse_stream_id(eid) > after]
            if count is not None:
                matched = matched[:count]
            if matched:
                response.append((key, matched))
        return response

    async def xread(
        self,
        streams: Mapping[Any, Any],
        count: int | None = None,
        block: int | None = None,
    ) -> list[tuple[str, list[tuple[str, dict[str, str]]]]]:
        cursors: dict[str, tuple[int, int]] = {}
        for raw_key, raw_cursor in streams.items():
            key = _to_str(raw_key)
            cur = _to_str(raw_cursor)
            if cur == "$":
                stream = self._streams.get(key)
                cursors[key] = _parse_stream_id(stream.entries[-1][0]) if (stream and stream.entries) else (0, 0)
            else:
                cursors[key] = _parse_stream_id(cur)

        items = self._read_streams_once(cursors, count)
        if items or block is None:
            return items

        waiter = asyncio.Event()
        for key in cursors:
            self._stream_waiters.setdefault(key, set()).add(waiter)
        try:
            items = self._read_streams_once(cursors, count)
            if items:
                return items
            timeout_s = None if block == 0 else max(0.0, float(block) / 1000.0)
            with suppress(TimeoutError):
                await asyncio.wait_for(waiter.wait(), timeout=timeout_s)
            return self._read_streams_once(cursors, count)
        finally:
            for key in cursors:
                waiters = self._stream_waiters.get(key)
                if waiters is not None:
                    waiters.discard(waiter)
                    if not waiters:
                        self._stream_waiters.pop(key, None)

    async def publish(self, channel: Any, message: Any, **_kwargs: Any) -> int:
        name = _to_str(channel)
        payload = _to_str(message)
        subscribers = list(self._pubsub_channels.get(name, ()))
        for ps in subscribers:
            ps._queue.put_nowait({"type": "message", "channel": name, "data": payload})
        return len(subscribers)

    def pubsub(self, **_kwargs: Any) -> Any:
        return _InMemoryPubSub(self)

    def pipeline(self, transaction: bool = True, shard_hint: str | None = None) -> Any:
        del shard_hint
        return _InMemoryPipeline(self, transaction=transaction)

    def register_script(self, script: Any) -> Any:
        return _InMemoryScript(self, _to_str(script))

    async def eval(self, script: str, numkeys: int, *keys_and_args: Any) -> Any:
        keys = [_to_str(k) for k in keys_and_args[:numkeys]]
        args = [_to_str(a) for a in keys_and_args[numkeys:]]
        return await self._exec_known_lua(script, keys, args)

    async def _exec_known_lua(self, script: str, keys: list[str], args: list[str]) -> Any:
        # 1) 有序集合并发租约（单桶/多桶）
        if "ZREMRANGEBYSCORE" in script and "ZCARD" in script:
            now = float(args[0])
            if len(keys) == 1:
                limit = int(float(args[1]))
                ttl = float(args[2])
                token = args[3]
                await self.zremrangebyscore(keys[0], "-inf", now)
                if await self.zcard(keys[0]) < limit:
                    await self.zadd(keys[0], {token: now + ttl})
                    await self.pexpire(keys[0], (ttl + 60.0) * 1000.0)
                    return 1
                return 0
            ttl = float(args[1])
            token = args[2]
            limits = [int(float(args[3 + i])) for i in range(len(keys))]
            for key, limit in zip(keys, limits, strict=True):
                await self.zremrangebyscore(key, "-inf", now)
                if await self.zcard(key) >= limit:
                    return 0
            pexpire_ms = (ttl + 60.0) * 1000.0
            for key in keys:
                await self.zadd(key, {token: now + ttl})
                await self.pexpire(key, pexpire_ms)
            return 1

        # 2) OpenSandbox: LPOP + HGET/HDEL take idle
        if "LPOP" in script and "HGET" in script:
            min_rem_ms = int(float(args[0])) if args else 0
            now_ms = int(time.time() * 1000)
            cutoff_ms = now_ms + min_rem_ms
            discarded: list[str] = []
            while True:
                sandbox_id = await self.lpop(keys[0])
                if not sandbox_id:
                    return None if not discarded else ["", discarded]
                raw_exp = await self.hget(keys[1], sandbox_id)
                if raw_exp is not None:
                    await self.hdel(keys[1], sandbox_id)
                    exp_ms = int(float(raw_exp))
                    if exp_ms > cutoff_ms:
                        return [sandbox_id, discarded]
                    if exp_ms > now_ms:
                        discarded.append(sandbox_id)

        # 3) OpenSandbox: put idle
        if "RPUSH" in script and "HSET" in script:
            if await self.get(keys[2]) is not None:
                return -1
            now_ms = int(time.time() * 1000)
            expires_at = now_ms + int(float(args[1]))
            cur = await self.hget(keys[1], args[0])
            if cur is not None and int(float(cur)) > now_ms:
                return 0
            if cur is None:
                await self.rpush(keys[0], args[0])
            await self.hset(keys[1], args[0], str(expires_at))
            return 1

        # 4) OpenSandbox: acquire / renew primary lock
        if "PEXPIRE" in script and "destroy_state" in script:
            if await self.get(keys[1]) is not None:
                return 0
            owner_id, ttl_ms = args[0], int(float(args[1]))
            if "NX" in script and await self.set(keys[0], owner_id, nx=True, px=ttl_ms):
                return 1
            if await self.get(keys[0]) == owner_id:
                await self.pexpire(keys[0], ttl_ms)
                return 1
            return 0

        # 5) OpenSandbox: reap expired idle
        if "HGETALL" in script and "LREM" in script:
            min_rem_ms = int(float(args[0])) if args else 0
            now_ms = int(time.time() * 1000)
            cutoff_ms = now_ms + min_rem_ms
            discarded = []
            for sandbox_id, raw_exp in list((await self.hgetall(keys[1])).items()):
                exp_ms = int(float(raw_exp))
                if exp_ms <= cutoff_ms:
                    await self.hdel(keys[1], sandbox_id)
                    await self.lrem(keys[0], 0, sandbox_id)
                    if exp_ms > now_ms:
                        discarded.append(sandbox_id)
            return discarded

        # 6) OpenSandbox: begin destroy
        if len(keys) == 2 and len(args) == 3 and "destroy_state" in script:
            if await self.get(keys[0]) == args[1]:
                return -1
            await self.set(keys[0], args[0])
            await self.set(keys[1], args[2])
            return 1

        # 7) OpenSandbox: fenced set value
        if len(keys) == 2 and len(args) == 1 and "destroy_state" in script:
            if await self.get(keys[1]) is not None:
                return -1
            await self.set(keys[0], args[0])
            return 1

        # 8) 通用 compare-and-delete 锁释放脚本
        upper = script.upper()
        if "GET" in upper and "DEL" in upper and len(keys) == 1 and len(args) == 1:
            if await self.get(keys[0]) == args[0]:
                return await self.delete(keys[0])
            return 0

        raise NotImplementedError(f"InMemoryRedisClient 不支持该 Lua 脚本: {script[:120]!r}")

    async def aclose(self, close_connection_pool: bool | None = None) -> None:
        del close_connection_pool
        self.closed = True
        for subs in list(self._pubsub_channels.values()):
            for ps in list(subs):
                await ps.aclose()
        self._pubsub_channels.clear()

    async def close(self, close_connection_pool: bool | None = None) -> None:
        await self.aclose(close_connection_pool=close_connection_pool)
