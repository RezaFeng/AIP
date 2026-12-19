import asyncio
from collections import OrderedDict
from collections.abc import Awaitable, Callable, Collection, Sequence
from contextlib import suppress
from dataclasses import dataclass, field
import inspect
import json
import time
from typing import Any
import weakref

from redis.exceptions import RedisError

from app.core.lifespan import register_shutdown_hook
from app.db.redis_client import get_redis_pool


_LOCAL_STREAM_MAX_ENTRIES = 4096
_LOCAL_STREAM_RETENTION_SECONDS = 300.0
_REDIS_STREAM_MAXLEN = 4096
_REDIS_STREAM_ACTIVE_TTL = 3600
_REDIS_STREAM_TERMINAL_TTL = 300
_STREAM_NOTIFY_CHANNEL = "yp:stream:notify"
_HUB_FALLBACK_POLL_SECONDS = 2.0
_HUB_READ_POLL_SECONDS = 1.0
_HUB_RECONNECT_BACKOFF_SECONDS = 0.5
WORKER_WAKEUP_STREAM_KEY = "ypoint:worker:wakeup"
WORKER_CONTROL_STREAM_KEY = "ypoint:worker:control"
_WAKEUP_STREAM_MAXLEN = 128
_CONTROL_STREAM_MAXLEN = 256
_CONTROL_RECONNECT_BACKFILL_MS = 60_000
_CONTROL_BACKFILL_SCAN_COUNT = 64
_WAKEUP_RECONNECT_BASE_SECONDS = 0.5
_WAKEUP_RECONNECT_MAX_SECONDS = 5.0
_LOCAL_WAKEUP_SEQ = 0
_LOCAL_WAKEUP_REASON_SEQS: dict[str, int] = {}
_LOCAL_WAKEUP_LISTENERS: set[Callable[[str], None]] = set()
_LOCAL_CANCEL_LISTENERS: set[Callable[[str], None]] = set()
ProviderInvalidateCallback = Callable[[int, bool, str, int | None], None]
_LOCAL_PROVIDER_INVALIDATE_LISTENERS: set[ProviderInvalidateCallback] = set()
_BLACKBOARD_REV_TTL_SECONDS = 3600
_LOCAL_BLACKBOARD_MAX_ENTRIES = 4096
_LOCAL_BLACKBOARD_REVISIONS: OrderedDict[str, tuple[int, float]] = OrderedDict()
_TAIL_SCAN_COUNT = 8

BlackboardRevisionGetter = Callable[[str, str | None], Awaitable[int]]
BlackboardRevisionBumper = Callable[[str, str | None], Awaitable[int]]
_BLACKBOARD_REVISION_GETTER: BlackboardRevisionGetter | None = None
_BLACKBOARD_REVISION_BUMPER: BlackboardRevisionBumper | None = None
_STREAM_BUS_REGISTRIES_FROZEN: bool = False


def _require_stream_bus_registries_mutable() -> None:
    if _STREAM_BUS_REGISTRIES_FROZEN:
        raise RuntimeError("事件流总线钩子注册表已冻结，禁止在装配完成后动态修改")


def freeze_stream_bus_registries() -> None:
    """冻结事件流总线黑板修订覆写钩子注册表。"""
    global _STREAM_BUS_REGISTRIES_FROZEN
    _STREAM_BUS_REGISTRIES_FROZEN = True


def unfreeze_stream_bus_registries() -> None:
    """解冻事件流总线黑板修订覆写钩子注册表（仅供受控测试重置使用）。"""
    global _STREAM_BUS_REGISTRIES_FROZEN
    _STREAM_BUS_REGISTRIES_FROZEN = False


def is_stream_bus_registries_frozen() -> bool:
    """返回事件流总线钩子注册表是否已冻结。"""
    return _STREAM_BUS_REGISTRIES_FROZEN


def register_blackboard_revision_hooks(
    *,
    getter: BlackboardRevisionGetter,
    bumper: BlackboardRevisionBumper,
) -> None:
    """注册外部黑板修订号覆写钩子（供测试或自定义扩展覆盖默认跨进程总线实现）。"""
    _require_stream_bus_registries_mutable()
    global _BLACKBOARD_REVISION_GETTER, _BLACKBOARD_REVISION_BUMPER
    _BLACKBOARD_REVISION_GETTER = getter
    _BLACKBOARD_REVISION_BUMPER = bumper


def unregister_blackboard_revision_hooks() -> None:
    """注销外部黑板修订号覆写钩子，恢复默认跨进程总线实现。"""
    _require_stream_bus_registries_mutable()
    global _BLACKBOARD_REVISION_GETTER, _BLACKBOARD_REVISION_BUMPER
    _BLACKBOARD_REVISION_GETTER = None
    _BLACKBOARD_REVISION_BUMPER = None


def blackboard_scope_keys(session_id: str | None, project_id: str | None) -> tuple[str, ...]:
    keys: list[str] = []
    if session_id:
        keys.append(f"session:{session_id}")
    if project_id:
        keys.append(f"project:{project_id}")
    return tuple(keys)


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


async def notify_provider_invalidation(
    *,
    provider_id: int,
    abort_active: bool = False,
    reason: str = "config_changed",
    revoked_version: int | None = None,
    redis_enabled: bool = False,
) -> None:
    """向本进程及跨进程 Worker 广播供应商凭据撤销/配置失效控制指令（进程内回调 + Redis 控制流双路径）。"""
    pid = int(provider_id)
    for listener in list(_LOCAL_PROVIDER_INVALIDATE_LISTENERS):
        with suppress(Exception):
            listener(pid, bool(abort_active), reason, revoked_version)
    if redis_enabled:
        fields: dict[Any, Any] = {
            "action": "provider_invalidate",
            "provider_id": str(pid),
            "abort_active": "1" if abort_active else "0",
            "reason": reason,
            "ts": str(int(time.time() * 1000)),
        }
        if revoked_version is not None:
            fields["revoked_version"] = str(int(revoked_version))
        try:
            redis = await get_redis_pool()
            await asyncio.wait_for(
                redis.xadd(
                    WORKER_CONTROL_STREAM_KEY,
                    fields,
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
        on_provider_invalidate: ProviderInvalidateCallback | None = None,
        on_control_resync: Callable[[], None] | None = None,
        reconnect_base_seconds: float = _WAKEUP_RECONNECT_BASE_SECONDS,
        reconnect_max_seconds: float = _WAKEUP_RECONNECT_MAX_SECONDS,
    ) -> None:
        self._redis_enabled = redis_enabled
        self._on_cancel = on_cancel
        self._on_provider_invalidate = on_provider_invalidate
        self._on_control_resync = on_control_resync
        self._connected_once = False
        self._redis = None
        self._redis_cursor = "$"
        self._control_cursor = "$"
        self._redis_wakeup_seq = 0
        self._redis_reason_seqs: dict[str, int] = {}
        self._channels: set[WakeupChannel] = set()
        self._default_channel = self.channel()
        self._reader_task: asyncio.Task[None] | None = None
        self._closed = False
        self._reconnect_base_seconds = max(0.01, float(reconnect_base_seconds))
        self._reconnect_max_seconds = max(self._reconnect_base_seconds, float(reconnect_max_seconds))
        self._seen_control_ids: OrderedDict[str, None] = OrderedDict()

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

    def _dispatch_provider_invalidate(
        self,
        provider_id: int,
        abort_active: bool,
        reason: str,
        revoked_version: int | None,
    ) -> None:
        if self._on_provider_invalidate is not None:
            with suppress(Exception):
                self._on_provider_invalidate(provider_id, abort_active, reason, revoked_version)

    def _dispatch_control_resync(self) -> None:
        if self._on_control_resync is not None:
            with suppress(Exception):
                self._on_control_resync()

    def _handle_control_fields(self, entry_id: str, fields: dict) -> None:
        action = _decode_field(fields, "action")
        if action == "cancel":
            if not self._remember_control_id(entry_id):
                return
            run_id = _decode_field(fields, "run_id")
            if run_id:
                self._dispatch_cancel(run_id)
        elif action == "provider_invalidate":
            if not self._remember_control_id(entry_id):
                return
            raw_pid = _decode_field(fields, "provider_id")
            if not raw_pid:
                return
            try:
                pid = int(raw_pid)
            except ValueError:
                return
            abort_active = _decode_field(fields, "abort_active") in ("1", "true", "True")
            reason = _decode_field(fields, "reason") or "config_changed"
            raw_rev = _decode_field(fields, "revoked_version")
            rev_ver: int | None = None
            if raw_rev is not None and raw_rev != "":
                with suppress(ValueError):
                    rev_ver = int(raw_rev)
            self._dispatch_provider_invalidate(pid, abort_active, reason, rev_ver)

    def _remember_control_id(self, stream_id: str) -> bool:
        """去重记录已投递的控制流条目 ID；返回 True 表示新条目，False 表示已处理过。"""
        if stream_id in self._seen_control_ids:
            return False
        self._seen_control_ids[stream_id] = None
        while len(self._seen_control_ids) > _CONTROL_STREAM_MAXLEN * 2:
            self._seen_control_ids.popitem(last=False)
        return True

    @staticmethod
    def _extract_entry_ts_ms(stream_id: str, fields: dict) -> int | None:
        raw_ts = _decode_field(fields, "ts")
        if raw_ts is not None:
            with suppress(ValueError):
                return int(raw_ts)
        head = stream_id.split("-", 1)[0]
        if head.isdigit():
            with suppress(ValueError):
                return int(head)
        return None

    async def _connect_and_sync_redis(self) -> bool:
        """连接 Redis 并同步唤醒/控制流尾游标，同时对控制流最近 60s 的 cancel 指令执行幂等回扫补投。"""
        redis = await get_redis_pool()
        tail = await asyncio.wait_for(
            redis.xrevrange(WORKER_WAKEUP_STREAM_KEY, "+", "-", count=1),
            timeout=0.3,
        )
        if tail:
            self._redis_cursor = _decode_stream_id(tail[0][0])
        elif self._redis_cursor == "$":
            self._redis_cursor = "$"
        ctrl_entries = await asyncio.wait_for(
            redis.xrevrange(WORKER_CONTROL_STREAM_KEY, "+", "-", count=_CONTROL_BACKFILL_SCAN_COUNT),
            timeout=0.3,
        )
        is_reconnect = self._connected_once
        backfill_possibly_truncated = False
        if ctrl_entries:
            self._control_cursor = _decode_stream_id(ctrl_entries[0][0])
            cutoff_ms = int(time.time() * 1000) - _CONTROL_RECONNECT_BACKFILL_MS
            if len(ctrl_entries) >= _CONTROL_BACKFILL_SCAN_COUNT:
                backfill_possibly_truncated = True
            for raw_id, fields in reversed(ctrl_entries):
                entry_id = _decode_stream_id(raw_id)
                action = _decode_field(fields, "action")
                if action not in ("cancel", "provider_invalidate"):
                    continue
                entry_ts = self._extract_entry_ts_ms(entry_id, fields)
                if entry_ts is not None and entry_ts < cutoff_ms:
                    backfill_possibly_truncated = True
                    continue
                self._handle_control_fields(entry_id, fields)
        self._redis = redis
        self._connected_once = True
        if is_reconnect or backfill_possibly_truncated:
            self._dispatch_control_resync()
        return True

    async def _redis_reader_loop(self) -> None:
        backoff = self._reconnect_base_seconds
        while not self._closed:
            if self._redis is None:
                try:
                    await self._connect_and_sync_redis()
                    backoff = self._reconnect_base_seconds
                except asyncio.CancelledError:
                    raise
                except (RedisError, RuntimeError, TimeoutError, OSError):
                    self._redis = None
                    await asyncio.sleep(backoff)
                    backoff = min(self._reconnect_max_seconds, backoff * 2.0)
                    continue
            redis = self._redis
            if redis is None:
                continue
            try:
                streams: dict[bytes | str | memoryview, int | bytes | str | memoryview] = {
                    WORKER_WAKEUP_STREAM_KEY: self._redis_cursor,
                    WORKER_CONTROL_STREAM_KEY: self._control_cursor,
                }
                response = await redis.xread(
                    streams,
                    count=32,
                    block=1000,
                )
                backoff = self._reconnect_base_seconds
                for raw_key, entries in response or ():
                    if not entries:
                        continue
                    key = _decode_stream_id(raw_key)
                    if key == WORKER_CONTROL_STREAM_KEY:
                        self._control_cursor = _decode_stream_id(entries[-1][0])
                        for raw_id, fields in entries:
                            entry_id = _decode_stream_id(raw_id)
                            self._handle_control_fields(entry_id, fields)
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
                self._redis = None
                await asyncio.sleep(backoff)
                backoff = min(self._reconnect_max_seconds, backoff * 2.0)

    async def __aenter__(self) -> "WorkerWakeupSubscription":
        self._closed = False
        _LOCAL_WAKEUP_LISTENERS.add(self._notify_channels)
        _LOCAL_CANCEL_LISTENERS.add(self._dispatch_cancel)
        _LOCAL_PROVIDER_INVALIDATE_LISTENERS.add(self._dispatch_provider_invalidate)
        if self._redis_enabled:
            with suppress(RedisError, RuntimeError, TimeoutError, OSError):
                await self._connect_and_sync_redis()
            # 无论首次连接是否超时，均无条件启动后台读取与自动重连循环，防止启动抖动导致永久失聪
            self._reader_task = asyncio.create_task(self._redis_reader_loop())
        return self

    async def __aexit__(self, exc_type, exc, tb) -> None:
        self._closed = True
        _LOCAL_WAKEUP_LISTENERS.discard(self._notify_channels)
        _LOCAL_CANCEL_LISTENERS.discard(self._dispatch_cancel)
        _LOCAL_PROVIDER_INVALIDATE_LISTENERS.discard(self._dispatch_provider_invalidate)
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


def run_tail_seq_key(run_id: str) -> str:
    return f"ypoint:run_tail_seq:{run_id}"


def _blackboard_revision_key(scope_key: str) -> str:
    return f"ypoint:blackboard:rev:{scope_key}"


def _prune_local_blackboard_revisions(now: float) -> None:
    if len(_LOCAL_BLACKBOARD_REVISIONS) <= 64:
        return
    expired = [
        key
        for key, (_rev, ts) in _LOCAL_BLACKBOARD_REVISIONS.items()
        if now - ts >= _BLACKBOARD_REV_TTL_SECONDS
    ]
    for key in expired:
        _LOCAL_BLACKBOARD_REVISIONS.pop(key, None)


def _record_local_blackboard_revision(cleaned: str, value: int | None = None) -> int:
    now = time.monotonic()
    _prune_local_blackboard_revisions(now)
    current, _ts = _LOCAL_BLACKBOARD_REVISIONS.get(cleaned, (0, now))
    next_rev = max(current + 1, value) if value is not None else current + 1
    _LOCAL_BLACKBOARD_REVISIONS[cleaned] = (next_rev, now)
    _LOCAL_BLACKBOARD_REVISIONS.move_to_end(cleaned)
    while len(_LOCAL_BLACKBOARD_REVISIONS) > _LOCAL_BLACKBOARD_MAX_ENTRIES:
        _LOCAL_BLACKBOARD_REVISIONS.popitem(last=False)
    return next_rev


async def bump_blackboard_revision(scope_key: str, *, redis_enabled: bool | None = None) -> int:
    """递增协作黑板修订号：启用且可达 Redis 时走 INCR + EXPIRE 3600，同时刷新有界本地镜像，避免无 Redis 读端漏检。"""
    cleaned = (scope_key or "").strip()
    if not cleaned:
        return 0
    if redis_enabled is not False:
        try:
            redis = await get_redis_pool()
            key = _blackboard_revision_key(cleaned)
            pipeline_fn = getattr(redis, "pipeline", None)
            if callable(pipeline_fn):
                async with pipeline_fn(transaction=False) as pipe:
                    pipe.incr(key)
                    pipe.expire(key, _BLACKBOARD_REV_TTL_SECONDS)
                    results = await asyncio.wait_for(pipe.execute(), timeout=0.3)
                val = int(results[0] or 0)
                _record_local_blackboard_revision(cleaned, val)
                return val
            next_val = await asyncio.wait_for(redis.incr(key), timeout=0.3)
            with suppress(RedisError, RuntimeError, TimeoutError, OSError):
                await asyncio.wait_for(redis.expire(key, _BLACKBOARD_REV_TTL_SECONDS), timeout=0.3)
            val = int(next_val or 0)
            _record_local_blackboard_revision(cleaned, val)
            return val
        except (RedisError, RuntimeError, TimeoutError, OSError):
            pass
    return _record_local_blackboard_revision(cleaned)


async def get_blackboard_revision(scope_key: str, *, redis_enabled: bool | None = None) -> int:
    """读取协作黑板当前修订号（O(1) 零 SQL 空闲判变）。"""
    cleaned = (scope_key or "").strip()
    if not cleaned:
        return 0
    if redis_enabled is not False:
        try:
            redis = await get_redis_pool()
            raw = await asyncio.wait_for(redis.get(_blackboard_revision_key(cleaned)), timeout=0.3)
            if raw is None:
                return 0
            if isinstance(raw, bytes):
                raw = raw.decode("ascii", errors="replace")
            return int(raw)
        except (RedisError, RuntimeError, TimeoutError, OSError, ValueError, TypeError):
            pass
    now = time.monotonic()
    entry = _LOCAL_BLACKBOARD_REVISIONS.get(cleaned)
    if entry is None:
        return 0
    rev, ts = entry
    if now - ts >= _BLACKBOARD_REV_TTL_SECONDS:
        _LOCAL_BLACKBOARD_REVISIONS.pop(cleaned, None)
        return 0
    _LOCAL_BLACKBOARD_REVISIONS.move_to_end(cleaned)
    return rev


async def bump_blackboard_scopes(
    *,
    session_id: str | None = None,
    project_id: str | None = None,
    redis_enabled: bool | None = None,
) -> int:
    """递增会话与/或项目工作区黑板修订号（统一由事务提交后或显式后置路径调用）。"""
    keys = blackboard_scope_keys(session_id, project_id)
    if not keys:
        return 0
    if _BLACKBOARD_REVISION_BUMPER is not None:
        try:
            return int(await _BLACKBOARD_REVISION_BUMPER(session_id or "", project_id))
        except Exception:
            pass
    latest = 0
    for key in keys:
        nxt = await bump_blackboard_revision(key, redis_enabled=redis_enabled)
        latest = max(latest, nxt)
    return latest


async def get_blackboard_scopes_revision(
    *,
    session_id: str | None = None,
    project_id: str | None = None,
    redis_enabled: bool | None = None,
) -> int:
    """读取会话与/或项目工作区黑板当前聚合修订号。"""
    keys = blackboard_scope_keys(session_id, project_id)
    if not keys:
        return 0
    if _BLACKBOARD_REVISION_GETTER is not None:
        try:
            remote = int(await _BLACKBOARD_REVISION_GETTER(session_id or "", project_id))
            if remote >= 0:
                return remote
        except Exception:
            pass
    total = 0
    for key in keys:
        total += await get_blackboard_revision(key, redis_enabled=redis_enabled)
    return total


@dataclass(slots=True)
class _LocalStreamBucket:
    entries: list[tuple[str, dict]] = field(default_factory=list)
    seq: int = 0
    tail_ag_ui_seq: int = 0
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
    if entry.get("kind") == "ag_ui":
        entry_seq = int(entry.get("sequence", 0))
        if entry_seq > bucket.tail_ag_ui_seq:
            bucket.tail_ag_ui_seq = entry_seq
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


async def _close_pubsub(pubsub: Any) -> None:
    if pubsub is None:
        return
    with suppress(Exception, asyncio.CancelledError):
        await asyncio.wait_for(pubsub.unsubscribe(_STREAM_NOTIFY_CHANNEL), timeout=0.5)
    close_method = getattr(pubsub, "aclose", None) or getattr(pubsub, "close", None)
    if close_method is not None:
        with suppress(Exception, asyncio.CancelledError):
            result = close_method()
            if inspect.isawaitable(result):
                await asyncio.wait_for(result, timeout=0.5)


class _RedisStreamHub:
    """事件循环级共享 Redis Pub/Sub 复用中心：用单条连接向本地所有 SSE 订阅者扇出唤醒信号。"""

    def __init__(self, loop: asyncio.AbstractEventLoop) -> None:
        self._loop = loop
        self._subscribers: dict[str, set[asyncio.Event]] = {}
        self._reader_task: asyncio.Task[None] | None = None
        self._closed = False

    def register(self, stream_key: str, waiter: asyncio.Event) -> None:
        if self._closed:
            return
        self._subscribers.setdefault(stream_key, set()).add(waiter)
        self._ensure_reader()

    def unregister(self, stream_key: str, waiter: asyncio.Event) -> None:
        waiters = self._subscribers.get(stream_key)
        if waiters is None:
            return
        waiters.discard(waiter)
        if not waiters:
            self._subscribers.pop(stream_key, None)

    def _ensure_reader(self) -> None:
        if self._closed:
            return
        if self._reader_task is None or self._reader_task.done():
            self._reader_task = self._loop.create_task(self._reader_loop())

    def _dispatch(self, stream_key: str) -> None:
        waiters = self._subscribers.get(stream_key)
        if not waiters:
            return
        for waiter in list(waiters):
            waiter.set()

    def _wake_all(self) -> None:
        for waiters in list(self._subscribers.values()):
            for waiter in list(waiters):
                waiter.set()

    async def _reader_loop(self) -> None:
        while not self._closed:
            pubsub = None
            had_error = False
            try:
                redis = await get_redis_pool()
                pubsub = redis.pubsub()
                await asyncio.wait_for(pubsub.subscribe(_STREAM_NOTIFY_CHANNEL), timeout=2.0)
                self._wake_all()
                while not self._closed:
                    message = await pubsub.get_message(
                        ignore_subscribe_messages=True,
                        timeout=_HUB_READ_POLL_SECONDS,
                    )
                    if not message or message.get("type") != "message":
                        continue
                    data = message.get("data")
                    if isinstance(data, bytes):
                        stream_key = data.decode("utf-8", errors="replace")
                    elif isinstance(data, str):
                        stream_key = data
                    else:
                        continue
                    self._dispatch(stream_key)
            except asyncio.CancelledError:
                raise
            except (RedisError, RuntimeError, TimeoutError, OSError):
                had_error = True
            finally:
                await _close_pubsub(pubsub)
            if self._closed:
                break
            if had_error:
                if not self._subscribers:
                    break
                await asyncio.sleep(_HUB_RECONNECT_BACKOFF_SECONDS)

    async def close(self) -> None:
        self._closed = True
        task = self._reader_task
        self._reader_task = None
        if task is not None and not task.done():
            task.cancel()
            with suppress(asyncio.CancelledError, RuntimeError):
                await task
        self._subscribers.clear()


_STREAM_HUBS: weakref.WeakKeyDictionary[asyncio.AbstractEventLoop, _RedisStreamHub] = weakref.WeakKeyDictionary()


def _get_stream_hub() -> _RedisStreamHub:
    loop = asyncio.get_running_loop()
    hub = _STREAM_HUBS.get(loop)
    if hub is None or hub._closed:
        hub = _RedisStreamHub(loop)
        _STREAM_HUBS[loop] = hub
    return hub


async def close_stream_hub() -> None:
    """关闭当前事件循环共享的 Redis Pub/Sub 流复用中心。"""
    try:
        loop = asyncio.get_running_loop()
    except RuntimeError:
        reset_stream_hub()
        return
    hub = _STREAM_HUBS.pop(loop, None)
    if hub is not None:
        await hub.close()


def reset_stream_hub() -> None:
    """同步重置所有事件循环的流复用中心状态（供测试隔离使用）。"""
    hubs = list(_STREAM_HUBS.values())
    _STREAM_HUBS.clear()
    for hub in hubs:
        hub._closed = True
        task = hub._reader_task
        hub._reader_task = None
        if task is not None and not task.done():
            with suppress(RuntimeError):
                task.cancel()
        hub._subscribers.clear()


def register_stream_bus_lifecycle() -> None:
    """将 Redis 流复用中心优雅关闭显式挂入应用生命周期钩子（由 app/assembly.py 在 API 角色装配时调用）。"""
    register_shutdown_hook("close_stream_hub", close_stream_hub)


async def publish_stream_entry(
    stream_key: str,
    entry: dict,
    *,
    redis_enabled: bool = False,
    terminal: bool = False,
    tail_seq_key: str | None = None,
) -> str:
    if redis_enabled:
        try:
            redis = await get_redis_pool()
            payload = json.dumps(entry, ensure_ascii=False)
            ttl = _REDIS_STREAM_TERMINAL_TTL if terminal else _REDIS_STREAM_ACTIVE_TTL
            fields: dict[Any, Any] = {"data": payload}
            kind = entry.get("kind")
            if isinstance(kind, str) and kind:
                fields["kind"] = kind
            seq_val = entry.get("sequence")
            if isinstance(seq_val, int) and not isinstance(seq_val, bool):
                fields["seq"] = str(seq_val)
            async with redis.pipeline(transaction=False) as pipe:
                pipe.xadd(stream_key, fields, maxlen=_REDIS_STREAM_MAXLEN, approximate=True)
                pipe.expire(stream_key, ttl)
                if tail_seq_key is not None and kind == "ag_ui" and isinstance(seq_val, int):
                    pipe.set(tail_seq_key, str(seq_val), ex=ttl)
                pipe.publish(_STREAM_NOTIFY_CHANNEL, stream_key)
                results = await asyncio.wait_for(pipe.execute(), timeout=0.5)
            return _decode_stream_id(results[0])
        except (RedisError, RuntimeError, TimeoutError, OSError):
            pass
    return _append_local_stream(stream_key, entry, terminal=terminal)


async def current_stream_tail(stream_key: str, *, redis_enabled: bool = False) -> str:
    if redis_enabled:
        try:
            redis = await get_redis_pool()
            tail = await asyncio.wait_for(redis.xrevrange(stream_key, "+", "-", count=1), timeout=0.3)
            if tail:
                return _decode_stream_id(tail[0][0])
            return "0-0"
        except (RedisError, RuntimeError, TimeoutError, OSError):
            pass
    bucket = _LOCAL_STREAMS.get(stream_key)
    return bucket.entries[-1][0] if bucket is not None and bucket.entries else "0-0"


def _extract_contiguous_buffered_frames(
    entries: list[dict[str, Any]],
    *,
    after: int,
    limit: int,
) -> list[dict[str, Any]]:
    by_seq: dict[int, dict[str, Any]] = {}
    for entry in entries:
        if entry.get("kind") != "ag_ui":
            continue
        ev = entry.get("event")
        if not isinstance(ev, dict):
            continue
        seq = int(entry.get("sequence", 0))
        if seq <= after:
            continue
        by_seq.setdefault(seq, ev)
    if not by_seq:
        return []
    expected = after + 1
    out: list[dict[str, Any]] = []
    for seq in sorted(by_seq):
        if seq < expected:
            continue
        if seq > expected:
            break
        out.append({"sequence": seq, "prev_seq": expected - 1, "event": dict(by_seq[seq])})
        expected += 1
        if len(out) >= limit:
            break
    return out


def _entry_header_meta(fields: dict) -> tuple[str | None, int | None]:
    """在不反序列化 JSON 正文的前提下读取 Stream 轻量头字段 (kind, seq)。"""
    kind = _decode_field(fields, "kind")
    seq_raw = _decode_field(fields, "seq")
    seq_int: int | None = None
    if seq_raw is not None:
        with suppress(ValueError):
            seq_int = int(seq_raw)
    return kind, seq_int


async def _redis_tail_seq_fast(redis: Any, run_id: str, stream_key: str) -> int:
    """O(1) 获取 Redis 中指定运行的最新 AG-UI 帧序号：优先读单键 tail_seq，未命中再逆向扫最近 8 条。"""
    get_fn = getattr(redis, "get", None)
    if callable(get_fn):
        with suppress(RedisError, RuntimeError, TimeoutError, OSError, ValueError, TypeError):
            raw_tail = await asyncio.wait_for(get_fn(run_tail_seq_key(run_id)), timeout=0.3)
            if raw_tail is not None:
                if isinstance(raw_tail, bytes):
                    raw_tail = raw_tail.decode("ascii", errors="replace")
                val = int(raw_tail)
                if val > 0:
                    return val
    raw_entries = await asyncio.wait_for(
        redis.xrevrange(stream_key, "+", "-", count=_TAIL_SCAN_COUNT),
        timeout=0.3,
    )
    for _raw_id, fields in raw_entries or ():
        kind, seq_int = _entry_header_meta(fields)
        if kind is not None:
            if kind == "ag_ui" and seq_int is not None:
                return seq_int
            continue
        parsed = _decode_stream_entry(fields)
        if parsed is not None and parsed.get("kind") == "ag_ui":
            return int(parsed.get("sequence", 0))
    return 0


async def buffered_tail_seq(run_id: str, *, redis_enabled: bool = False) -> int:
    """O(1) 返回指定运行流缓冲中最新 AG-UI 协议帧序号（忽略非 ag_ui 通知条目）。"""
    stream_key = run_stream_key(run_id)
    if redis_enabled:
        try:
            redis = await get_redis_pool()
            return await _redis_tail_seq_fast(redis, run_id, stream_key)
        except (RedisError, RuntimeError, TimeoutError, OSError):
            pass
    bucket = _LOCAL_STREAMS.get(stream_key)
    if bucket is None or not bucket.entries:
        return 0
    if bucket.tail_ag_ui_seq > 0:
        return bucket.tail_ag_ui_seq
    for _eid, payload in reversed(bucket.entries):
        if payload.get("kind") == "ag_ui":
            return int(payload.get("sequence", 0))
    return 0


def _decode_needed_ag_ui_entries(
    raw_entries: Sequence[tuple[Any, dict]],
    *,
    after: int,
) -> tuple[list[dict[str, Any]], int | None]:
    """仅反序列化 seq > after 的 ag_ui 帧，返回 (解析后条目, 观测到的最小 ag_ui seq)。"""
    parsed_entries: list[dict[str, Any]] = []
    min_ag_ui_seq: int | None = None
    for _raw_id, fields in raw_entries:
        kind, seq_int = _entry_header_meta(fields)
        if kind is not None:
            if kind != "ag_ui":
                continue
            if seq_int is not None:
                if min_ag_ui_seq is None or seq_int < min_ag_ui_seq:
                    min_ag_ui_seq = seq_int
                if seq_int <= after:
                    continue
        parsed = _decode_stream_entry(fields)
        if parsed is None or parsed.get("kind") != "ag_ui":
            continue
        p_seq = int(parsed.get("sequence", 0))
        if min_ag_ui_seq is None or p_seq < min_ag_ui_seq:
            min_ag_ui_seq = p_seq
        if p_seq > after:
            parsed_entries.append(parsed)
    return parsed_entries, min_ag_ui_seq


async def read_buffered_frames_after(
    run_id: str,
    after: int = 0,
    *,
    limit: int = 500,
    redis_enabled: bool = False,
) -> list[dict[str, Any]]:
    """从流缓冲读取严格连续衔接 after+1 的 AG-UI 帧；按尾部增量窗口读取避免全流反序列化，缺失时返回空列表以回退 PG。"""
    if after < 0 or limit < 1:
        raise ValueError("无效的流缓冲游标或数量")
    stream_key = run_stream_key(run_id)
    if redis_enabled:
        try:
            redis = await get_redis_pool()
            tail_seq = await _redis_tail_seq_fast(redis, run_id, stream_key)
            if tail_seq > 0 and tail_seq <= after:
                return []

            if after == 0:
                fetch_count = min(_REDIS_STREAM_MAXLEN, max(limit * 2 + 16, 64))
                raw_entries = list(
                    (await asyncio.wait_for(redis.xrange(stream_key, "-", "+", count=fetch_count), timeout=0.5)) or ()
                )
                parsed_entries, _ = _decode_needed_ag_ui_entries(raw_entries, after=0)
                frames = _extract_contiguous_buffered_frames(parsed_entries, after=0, limit=limit)
                if len(frames) >= limit or len(raw_entries) < fetch_count:
                    return frames
            elif tail_seq > after:
                delta = tail_seq - after
                fetch_count = min(_REDIS_STREAM_MAXLEN, max(delta * 2 + 16, 32))
                raw_rev = list(
                    (await asyncio.wait_for(redis.xrevrange(stream_key, "+", "-", count=fetch_count), timeout=0.5)) or ()
                )
                raw_asc = list(reversed(raw_rev))
                parsed_entries, min_seen = _decode_needed_ag_ui_entries(raw_asc, after=after)
                if (min_seen is not None and min_seen <= after + 1) or len(raw_rev) < fetch_count:
                    return _extract_contiguous_buffered_frames(parsed_entries, after=after, limit=limit)

            # 仅当流中夹杂大量非 ag_ui 通知条目导致首窗口未覆盖 after+1 时回退扫描，但仍通过头字段跳过 seq <= after 避免无效 JSON 反序列化
            raw_all = list(
                (await asyncio.wait_for(redis.xrange(stream_key, "-", "+", count=_REDIS_STREAM_MAXLEN), timeout=0.5))
                or ()
            )
            parsed_all, _ = _decode_needed_ag_ui_entries(raw_all, after=after)
            return _extract_contiguous_buffered_frames(parsed_all, after=after, limit=limit)
        except (RedisError, RuntimeError, TimeoutError, OSError):
            pass
    bucket = _LOCAL_STREAMS.get(stream_key)
    if bucket is None or not bucket.entries:
        return []
    if bucket.tail_ag_ui_seq > 0 and bucket.tail_ag_ui_seq <= after:
        return []
    return _extract_contiguous_buffered_frames([payload for _eid, payload in bucket.entries], after=after, limit=limit)


async def publish_ag_ui_frame(
    run_id: str,
    sequence: int,
    prev_seq: int,
    event: dict,
    *,
    terminal: bool = False,
    redis_enabled: bool = False,
) -> None:
    await publish_stream_entry(
        run_stream_key(run_id),
        {
            "kind": "ag_ui",
            "sequence": int(sequence),
            "prev_seq": int(prev_seq),
            "event": event,
            "terminal": bool(terminal),
        },
        redis_enabled=redis_enabled,
        terminal=terminal,
        tail_seq_key=run_tail_seq_key(run_id),
    )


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
    def __init__(
        self,
        streams: dict[str, str] | None = None,
        *,
        subscribe_keys: Sequence[str] = (),
        redis_enabled: bool = False,
    ) -> None:
        self._streams: dict[str, str] = dict(streams or {})
        self._initial_subscribe_keys: tuple[str, ...] = tuple(dict.fromkeys(subscribe_keys))
        self._redis_enabled = redis_enabled
        self._redis = None
        self._hub: _RedisStreamHub | None = None
        self._waiter = asyncio.Event()

    async def __aenter__(self) -> "LiveStreamSubscription":
        if self._redis_enabled:
            try:
                self._redis = await get_redis_pool()
            except (RedisError, RuntimeError, TimeoutError, OSError):
                self._redis = None
        if self._redis is not None:
            self._hub = _get_stream_hub()
            for key in self._streams:
                self._hub.register(key, self._waiter)
        else:
            for key in self._streams:
                self._attach_local_waiter(key)
        for key in self._initial_subscribe_keys:
            await self.add_stream(key, last_id=None)
        return self

    async def __aexit__(self, exc_type, exc, tb) -> None:
        for key in list(self._streams):
            if self._hub is not None:
                self._hub.unregister(key, self._waiter)
            self._detach_local_waiter(key)
        self._streams.clear()
        self._hub = None

    def _attach_local_waiter(self, key: str) -> None:
        bucket = _LOCAL_STREAMS.get(key)
        if bucket is None:
            bucket = _LocalStreamBucket()
            _LOCAL_STREAMS[key] = bucket
        bucket.waiters.add(self._waiter)

    def _detach_local_waiter(self, key: str) -> None:
        bucket = _LOCAL_STREAMS.get(key)
        if bucket is None:
            return
        bucket.waiters.discard(self._waiter)
        if not bucket.waiters and not bucket.entries:
            _LOCAL_STREAMS.pop(key, None)

    def _fallback_to_local(self) -> None:
        if self._hub is not None:
            for key in list(self._streams):
                self._hub.unregister(key, self._waiter)
            self._hub = None
        self._redis = None
        for key in self._streams:
            self._attach_local_waiter(key)

    async def add_stream(self, stream_key: str, *, last_id: str | None = "0-0") -> None:
        """注册流订阅；当 last_id is None 时先挂接唤醒器再截取当前流尾游标，确保先订阅后读高水位无窗口遗漏。"""
        if stream_key in self._streams:
            return
        if self._hub is not None:
            self._hub.register(stream_key, self._waiter)
        elif self._redis is None:
            self._attach_local_waiter(stream_key)
        resolved_last_id = (
            await current_stream_tail(stream_key, redis_enabled=self._redis_enabled)
            if last_id is None
            else last_id
        )
        self._streams[stream_key] = resolved_last_id

    def remove_stream(self, stream_key: str) -> None:
        self._streams.pop(stream_key, None)
        if self._hub is not None:
            self._hub.unregister(stream_key, self._waiter)
        self._detach_local_waiter(stream_key)

    def _drain_local(self) -> list[tuple[str, dict]]:
        results: list[tuple[str, dict]] = []
        for key, cursor in list(self._streams.items()):
            items = _read_local_stream_after(key, cursor)
            if items:
                self._streams[key] = items[-1][0]
                for _, entry in items:
                    results.append((key, entry))
        return results

    async def _xread_once(self) -> list[tuple[str, dict]]:
        if self._redis is None or not self._streams:
            return []
        streams: dict[bytes | str | memoryview, int | bytes | str | memoryview] = dict(self._streams)
        response = await asyncio.wait_for(
            self._redis.xread(streams, count=64),
            timeout=1.0,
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

    async def read(self, *, timeout: float) -> list[tuple[str, dict]]:
        if not self._streams:
            await asyncio.sleep(min(timeout, 0.2))
            return []
        if self._redis is not None:
            deadline = time.monotonic() + max(0.0, timeout)
            try:
                # Clear before non-blocking XREAD so any Pub/Sub notification arriving during XREAD is preserved.
                self._waiter.clear()
                items = await self._xread_once()
                if items:
                    return items
                while True:
                    remaining = deadline - time.monotonic()
                    if remaining <= 0:
                        return []
                    wait_timeout = min(remaining, _HUB_FALLBACK_POLL_SECONDS)
                    timed_out = False
                    try:
                        await asyncio.wait_for(self._waiter.wait(), timeout=wait_timeout)
                    except TimeoutError:
                        timed_out = True
                    self._waiter.clear()
                    items = await self._xread_once()
                    if items:
                        return items
                    if timed_out and remaining <= _HUB_FALLBACK_POLL_SECONDS:
                        return []
            except (RedisError, RuntimeError, TimeoutError, OSError):
                self._fallback_to_local()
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
