"""分布式并发限流（纯 Redis Lua ZSET）、三车道 QoS 分类与容量/预算原语。"""

import asyncio
from collections.abc import AsyncGenerator, Awaitable, Callable, Sequence
from contextlib import asynccontextmanager, suppress
from dataclasses import dataclass, field
from enum import IntEnum, StrEnum
from random import uniform
import time
from typing import Any, Literal
from uuid import uuid4
import weakref

from redis.exceptions import RedisError

from app.core.enums.run import RunExecutionMode, RunState, RunTriggerSource
from app.db.redis_client import get_redis_pool

_POLL_MIN, _POLL_MAX, _REDIS_OP_TIMEOUT, _REDIS_RELEASE_TIMEOUT = 0.05, 0.4, 0.5, 1.5
_UNSET: Any = object()
_BG_TRIGGERS = frozenset({RunTriggerSource.AMBIENT.value, "background", "memory", "memory_distill", "memory_extract"})
SUBAGENT_SLOT_ACTIVE_STATES: tuple[RunState, ...] = (RunState.RUNNING, RunState.CANCEL_REQUESTED)
_LUA_ACQUIRE_MULTI = """
local now, ttl, token, off = tonumber(ARGV[1]), tonumber(ARGV[2]), ARGV[3], 3
if #KEYS == 1 then ttl, token, off = tonumber(ARGV[3]), ARGV[4], 1 end
for i = 1, #KEYS do
    redis.call('ZREMRANGEBYSCORE', KEYS[i], '-inf', now)
    if redis.call('ZCARD', KEYS[i]) >= tonumber(ARGV[off + i]) then return 0 end
end
local expire_at, pexpire_ms = now + ttl, math.ceil((ttl + 60) * 1000)
for i = 1, #KEYS do
    redis.call('ZADD', KEYS[i], expire_at, token)
    redis.call('PEXPIRE', KEYS[i], pexpire_ms)
end
return 1
"""


class QoSLane(StrEnum):
    P0_INTERACTIVE, P1_SYNC_SUBAGENT, P2_BACKGROUND = "p0_interactive", "p1_sync_subagent", "p2_background"


def qos_lane_for_run(
    run: Any = None, *, parent_run_id: Any = _UNSET, execution_mode: Any = _UNSET, trigger_source: Any = _UNSET, automation_id: Any = _UNSET
) -> QoSLane:
    p_id = getattr(run, "parent_run_id", None) if parent_run_id is _UNSET else parent_run_id
    mode = getattr(run, "execution_mode", None) if execution_mode is _UNSET else execution_mode
    trig = getattr(run, "trigger_source", None) if trigger_source is _UNSET else trigger_source
    auto = getattr(run, "automation_id", None) if automation_id is _UNSET else automation_id
    tt = str(trig or "").strip().lower()
    if auto or tt in _BG_TRIGGERS or str(mode or "").strip().lower() == RunExecutionMode.BACKGROUND.value:
        return QoSLane.P2_BACKGROUND
    if tt != RunTriggerSource.USER_DIRECT.value and (p_id is not None or tt in (RunTriggerSource.DELEGATION.value, RunTriggerSource.REACTIVE_WAKEUP.value)):
        return QoSLane.P1_SYNC_SUBAGENT
    return QoSLane.P0_INTERACTIVE


class ConcurrencyLimitExceeded(Exception):
    pass


@dataclass(frozen=True, slots=True)
class ConcurrencyLease:
    token: str
    keys: tuple[str, ...]
    backend: Literal["redis"] = "redis"  # noqa: E702


class DistributedConcurrencyLimiter:
    def __init__(self, *, redis_factory: Callable[[], Awaitable[Any]] | None = None) -> None:
        self._redis_factory, self._cached_scripts = redis_factory, weakref.WeakKeyDictionary()

    reset = lambda self: self._cached_scripts.clear()  # noqa: E731

    def _resolve(self, rf: Callable[[], Awaitable[Any]] | None) -> Callable[[], Awaitable[Any]]:
        return rf or self._redis_factory or get_redis_pool

    async def _eval_acquire(self, redis: Any, keys: Sequence[str], args: Sequence[str]) -> Any:
        if callable(register_fn := getattr(redis, "register_script", None)):
            script = None
            with suppress(TypeError):
                script = self._cached_scripts.get(redis)
            if script is None:
                script = register_fn(_LUA_ACQUIRE_MULTI)
                with suppress(TypeError):
                    self._cached_scripts[redis] = script
            return await script(keys=list(keys), args=list(args))
        return await redis.eval(_LUA_ACQUIRE_MULTI, len(keys), *keys, *args)

    async def acquire_many(
        self,
        buckets: Sequence[tuple[str, int]],
        *,
        wait_timeout_seconds: float = 0.0,
        lease_ttl_seconds: float = 300.0,
        redis_factory: Callable[[], Awaitable[Any]] | None = None,
        priority: int = 0,
    ) -> ConcurrencyLease | None:
        del priority
        deduped: dict[str, int] = {}
        for key, limit in buckets:
            if limit is not None and limit > 0:
                deduped[key] = limit if key not in deduped else min(deduped[key], limit)
        if not deduped:
            return None
        keys, limits = tuple(deduped.keys()), [str(v) for v in deduped.values()]
        ttl_str, wait_budget, token = f"{max(1.0, float(lease_ttl_seconds)):.3f}", max(0.0, float(wait_timeout_seconds)), f"redis:{uuid4().hex}"
        factory, deadline, backoff = (redis_factory or self._redis_factory or get_redis_pool), time.monotonic() + wait_budget, _POLL_MIN
        while True:
            now_str, redis = f"{time.time():.3f}", await factory()
            args = (now_str, limits[0], ttl_str, token) if len(keys) == 1 else (now_str, ttl_str, token, *limits)
            if int(await asyncio.wait_for(self._eval_acquire(redis, keys, args), timeout=_REDIS_OP_TIMEOUT) or 0) == 1:
                return ConcurrencyLease(token=token, keys=keys)
            if wait_budget <= 0:
                raise ConcurrencyLimitExceeded("并发槽位已满")
            if (remaining := deadline - time.monotonic()) <= 0:
                raise ConcurrencyLimitExceeded("并发排队等待超时")
            await asyncio.sleep(min(remaining, backoff * uniform(0.85, 1.15)))
            backoff = min(_POLL_MAX, backoff * 2.0)

    async def acquire(self, key: str, limit: int | None, **kw: Any) -> ConcurrencyLease | None:
        return None if limit is None or limit <= 0 else await self.acquire_many(((key, limit),), **kw)

    async def release(self, lease: ConcurrencyLease | None, *, redis_factory: Callable[[], Awaitable[Any]] | None = None) -> None:
        if lease is None:
            return
        try:
            redis = await (redis_factory or self._redis_factory or get_redis_pool)()
            if callable(pipe_fn := getattr(redis, "pipeline", None)):
                try:
                    pipe = pipe_fn(transaction=False)
                except TypeError:
                    pipe = pipe_fn()
                for key in lease.keys:
                    pipe.zrem(key, lease.token)
                await asyncio.wait_for(pipe.execute(), timeout=_REDIS_RELEASE_TIMEOUT)
            else:
                tasks = [asyncio.wait_for(redis.zrem(k, lease.token), timeout=_REDIS_RELEASE_TIMEOUT) for k in lease.keys]
                await asyncio.gather(*tasks, return_exceptions=True)
        except (RedisError, RuntimeError, TimeoutError, OSError):
            return

    @asynccontextmanager
    async def slots(self, buckets: Sequence[tuple[str, int]], **kw: Any) -> AsyncGenerator[ConcurrencyLease | None, None]:
        lease = await self.acquire_many(buckets, **kw)
        try:
            yield lease
        finally:
            if lease is not None:
                task = asyncio.create_task(self.release(lease, redis_factory=kw.get("redis_factory")))
                try:
                    await asyncio.shield(task)
                except asyncio.CancelledError:
                    await task
                    raise

    @asynccontextmanager
    async def slot(self, key: str, limit: int | None, **kw: Any) -> AsyncGenerator[ConcurrencyLease | None, None]:
        async with self.slots(() if limit is None or limit <= 0 else ((key, limit),), **kw) as lease:
            yield lease


def subagent_slot_scope_key(session_id: str | None, space_id: str | None, parent_run_id: str | None) -> str:
    return f"session:{session_id}" if session_id is not None else (f"space:{space_id}" if space_id is not None else f"parent:{parent_run_id or ''}")


class CapacityScopeLevel(IntEnum):
    TENANT, SPACE, PROJECT, SESSION, AUTOMATION, DELEGATION, RUN = 10, 20, 30, 40, 50, 60, 70


@dataclass(frozen=True, slots=True)
class CapacityLockKey:
    level: CapacityScopeLevel
    stable_id: str  # noqa: E702
    advisory_name = property(lambda self: self.stable_id)


def subagent_capacity_lock_key(scope_key: str) -> CapacityLockKey:
    adv, raw = (scope_key if scope_key.startswith("subagent_slot:") else f"subagent_slot:{scope_key}"), scope_key.removeprefix("subagent_slot:")
    lvl = (
        CapacityScopeLevel.SPACE if raw.startswith("space:") else (CapacityScopeLevel.SESSION if raw.startswith("session:") else CapacityScopeLevel.DELEGATION)
    )
    return CapacityLockKey(lvl, adv)


def sort_capacity_lock_keys(keys: Sequence[CapacityLockKey]) -> list[CapacityLockKey]:
    return sorted(dict.fromkeys(keys), key=lambda item: (int(item.level), item.stable_id))


class RootBudgetExceededError(RuntimeError):
    def __init__(self, message: str, *, budget_status: str = "exhausted") -> None:
        super().__init__(message)
        self.budget_status = budget_status


@dataclass(slots=True)
class RootBudgetSnapshot:
    max_total_actions: int | None = None
    settled_actions: int = 0
    settled_subagent_spawns: int = 0  # noqa: E702
    reserved_actions: int = 0
    unknown_actions: int = 0
    max_model_calls: int | None = None  # noqa: E702
    settled_model_calls: int = 0
    reserved_model_calls: int = 0
    unknown_model_calls: int = 0  # noqa: E702
    unknown_model_ops_count: int = 0
    written_off_model_calls: int = 0
    max_total_tokens: int | None = None  # noqa: E702
    settled_total_tokens: int = 0
    reserved_tokens: int = 0
    unknown_tokens: int = 0
    written_off_tokens: int = 0  # noqa: E702
    max_pending_unknown_model_ops: int | None = None
    settled_steps: int = 0  # noqa: E702
    reserved_by_action: dict[str, int] = field(default_factory=dict)
    unknown_pending_by_action: dict[str, int] = field(default_factory=dict)  # noqa: E702
    reserved_model_calls_by_op: dict[str, int] = field(default_factory=dict)
    reserved_tokens_by_op: dict[str, int] = field(default_factory=dict)  # noqa: E702
    unknown_model_ops: dict[str, dict[str, Any]] = field(default_factory=dict)
    settled_model_calls_by_role: dict[str, int] = field(default_factory=dict)
    settled_tokens_by_role: dict[str, int] = field(default_factory=dict)  # noqa: E702

    max_total_actions_source = property(lambda s: "unlimited" if s.max_total_actions is None else "explicit")
    committed_and_reserved = property(lambda s: int(s.settled_actions) + int(s.reserved_actions) + int(s.unknown_actions))
    remaining = property(lambda s: None if s.max_total_actions is None else max(0, int(s.max_total_actions) - s.committed_and_reserved))
    in_flight_reserved_model_calls = property(lambda s: int(s.reserved_model_calls))
    in_flight_reserved_tokens = property(lambda s: int(s.reserved_tokens))
    unknown_model_tokens = property(lambda s: int(s.unknown_tokens))
    written_off_total_tokens = property(lambda s: int(s.written_off_tokens))
    committed_and_reserved_model_calls = property(
        lambda s: int(s.settled_model_calls) + int(s.reserved_model_calls) + int(s.unknown_model_calls) + int(s.written_off_model_calls)
    )  # noqa: E501
    remaining_model_calls = property(lambda s: None if s.max_model_calls is None else max(0, int(s.max_model_calls) - s.committed_and_reserved_model_calls))
    committed_and_reserved_tokens = property(lambda s: int(s.settled_total_tokens) + int(s.reserved_tokens) + int(s.unknown_tokens) + int(s.written_off_tokens))
    remaining_tokens = property(lambda s: None if s.max_total_tokens is None else max(0, int(s.max_total_tokens) - s.committed_and_reserved_tokens))
    action_budget_status = property(
        lambda s: (
            "unlimited"
            if s.max_total_actions is None
            else (
                "available"
                if s.committed_and_reserved < s.max_total_actions
                else ("temporarily_reserved" if s.settled_actions < s.max_total_actions else "exhausted")
            )
        )
    )
    budget_buckets = property(
        lambda s: {
            "settled": {"calls": int(s.settled_model_calls), "tokens": int(s.settled_total_tokens)},
            "in_flight_reserved": {"calls": int(s.reserved_model_calls), "tokens": int(s.reserved_tokens)},
            "unknown": {"calls": int(s.unknown_model_calls), "tokens": int(s.unknown_tokens)},
            "written_off": {"calls": int(s.written_off_model_calls), "tokens": int(s.written_off_tokens)},
        }
    )
    unknown_model_ops_audit_view = property(
        lambda s: [
            {
                "op_id": str(k),
                "calls": max(0, int(it.get("calls") or 0)),
                "reserved_tokens": max(0, int(it.get("reserved_tokens") or 0)),
                "role": str(it.get("role") or "primary"),
                "disposition": str(it.get("disposition") or "stream_interrupted_unknown"),
                "run_id": str(it["run_id"]) if isinstance(it.get("run_id"), str) and it["run_id"] else None,
                "updated_at": str(it["updated_at"]) if isinstance(it.get("updated_at"), str) and it["updated_at"] else None,
            }
            for k, it in s.unknown_model_ops.items()
            if isinstance(it, dict)
        ]
    )

    def format_action_budget_rejection(self, action_label: str = "工具操作") -> dict[str, Any]:
        status, retryable = self.action_budget_status, self.action_budget_status == "temporarily_reserved"
        msg = (
            f"根任务累计操作配额暂被在途预留或待核对动作占满（已结算 {self.settled_actions}/预留 {self.reserved_actions}/"
            f"待核对 {self.unknown_actions}/上限 {self.max_total_actions}），暂缓派发{action_label}，待预留释放后可重试"
            if retryable
            else f"根任务累计操作配额已耗尽（已用/预留/待核对 {self.committed_and_reserved}/{self.max_total_actions}），拒绝继续派发{action_label}"
        )
        return {
            "error": "root_budget_exceeded",
            "budget_status": status,
            "settled_actions": int(self.settled_actions),
            "reserved_actions": int(self.reserved_actions),
            "unknown_actions": int(self.unknown_actions),
            "max_total_actions": int(self.max_total_actions) if self.max_total_actions is not None else None,
            "retryable": retryable,
            "message": msg,
        }
