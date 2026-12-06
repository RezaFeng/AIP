# -*- coding: utf-8 -*-
# @Time    : 2026-12-04 21:05:00
# @Author  : yangyuexiong
# @File    : run_event_stream.py

"""流式运行事件内存合并刷盘及 Redis Pub/Sub 实时唤醒通道。"""

import asyncio
from collections.abc import Awaitable, Callable, Iterable
import time

from redis.exceptions import RedisError
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from app.core.enums.run import RunEventType
from app.db.redis_client import get_redis_pool
from app.services.runtime.manager import RunningEventDraft, append_running_events


def run_event_channel(run_id: str) -> str:
    """生成运行事件唤醒使用的 Redis Pub/Sub 频道名。"""
    return f"ypoint:run_events:{run_id}"


def workspace_thread_channel(thread_id: str) -> str:
    """生成工作区主对话事件唤醒使用的 Redis Pub/Sub 频道名。"""
    return f"yp:ws:events:{thread_id}"


async def _publish_channel(channel: str, sequence: int | None = None, *, redis_enabled: bool = False) -> None:
    """在业务事务提交后向 Redis 发布轻量唤醒信号；不可用时静默降级。"""
    if not redis_enabled:
        return
    try:
        redis = await get_redis_pool()
        await asyncio.wait_for(redis.publish(channel, str(sequence or 0)), timeout=0.5)
    except (RedisError, RuntimeError, TimeoutError, OSError):
        return


async def notify_run_event(run_id: str, sequence: int | None = None, *, redis_enabled: bool = False) -> None:
    """在运行事件提交后发布 Redis 唤醒信号。"""
    await _publish_channel(run_event_channel(run_id), sequence, redis_enabled=redis_enabled)


async def notify_workspace_event(thread_id: str, sequence: int | None = None, *, redis_enabled: bool = False) -> None:
    """在工作区主对话事件提交后发布 Redis 唤醒信号。"""
    await _publish_channel(workspace_thread_channel(thread_id), sequence, redis_enabled=redis_enabled)


class MultiChannelEventSubscription:
    """复用单条 Redis Pub/Sub 连接监听多个动态增删的事件频道，异常时安全退回短间隔探测。"""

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
        """在活跃流期间动态将新出现的运行或主对话频道并入同一订阅连接。"""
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
        """等待任意已订阅频道唤醒信号；未启用或异常时回退到 0.2s 数据库探测。"""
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
    """兼容单运行订阅入口。"""

    def __init__(self, run_id: str, *, redis_enabled: bool = False) -> None:
        super().__init__((run_event_channel(run_id),), redis_enabled=redis_enabled)


class RunEventBuffer:
    """在单协程流式消费循环内合并相邻文本/思考分片并按时间或体积批量落库。"""

    def __init__(
        self,
        sessions: async_sessionmaker[AsyncSession],
        run_id: str,
        lease_token: str,
        *,
        flush_interval_ms: int = 150,
        flush_max_chars: int = 2048,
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
        self._pending: list[list[str]] = []
        self._buffered_chars = 0
        self._first_buffered_at: float | None = None
        self._suppression_checked = False
        self._suppress_text = False

    @property
    def has_pending(self) -> bool:
        """返回内存中是否仍有未落库分片。"""
        return bool(self._pending)

    def time_until_flush(self) -> float | None:
        """返回距离下次定时刷盘的剩余秒数，无缓冲时返回 None。"""
        if self._first_buffered_at is None:
            return None
        return max(0.0, self._flush_interval_seconds - (time.monotonic() - self._first_buffered_at))

    async def add_reasoning(self, content: str) -> None:
        """追加公开思考片段并在达到阈值时自动刷盘。"""
        await self._append(RunEventType.REASONING_DELTA, content)

    async def add_text(self, content: str) -> None:
        """追加公开正文片段并在达到阈值时自动刷盘。"""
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
            await self.flush()

    async def flush(self) -> None:
        """将已合并分片切分为不超过 2048 字符的批次并在单事务中写入事件表。"""
        if not self._pending:
            return
        pending = self._pending
        self._pending = []
        self._buffered_chars = 0
        self._first_buffered_at = None
        drafts = [
            RunningEventDraft(event_type=event_type, content=text[offset : offset + 2048])
            for event_type, text in pending
            for offset in range(0, len(text), 2048)
        ]
        last_sequence: int | None = None
        async with self._sessions.begin() as db:
            if self._should_suppress_text is not None and not self._suppression_checked and any(item.event_type == RunEventType.TEXT_DELTA for item in drafts):
                self._suppression_checked = True
                if await self._should_suppress_text(db):
                    self._suppress_text = True
            if self._suppress_text:
                drafts = [item for item in drafts if item.event_type != RunEventType.TEXT_DELTA]
            if drafts:
                events = await append_running_events(db, self._run_id, self._lease_token, drafts)
                last_sequence = events[-1].sequence
        if last_sequence is not None:
            await notify_run_event(self._run_id, last_sequence, redis_enabled=self._redis_enabled)
