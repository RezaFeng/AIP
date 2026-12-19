# -*- coding: utf-8 -*-
"""协作空间统一实时事件流与事务后置事件广播队列（基于 _RedisStreamHub 与 LiveStreamSubscription）。"""

from __future__ import annotations

import asyncio
import json
import time
from typing import Any

from fastapi import Request
from fastapi.responses import StreamingResponse
from loguru import logger
from sqlalchemy import event, select
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.custom_exception import CustomException
from app.models.auth import Admin
from app.models.space import CollabMessage, CollabSpace, CollabSpaceMember
from app.services.runtime.streaming.bus import (
    LiveStreamSubscription,
    current_stream_tail,
    publish_stream_entry,
)
from app.services.runtime.streaming.sse import SSE_AUTH_RECHECK_SECONDS, verify_auth_session

SPACE_SSE_HEARTBEAT_SECONDS = 10.0
SPACE_SSE_MAX_IDLE_SECONDS = 60.0
_MESSAGE_BATCH_SIZE = 100


def space_stream_key(space_id: str) -> str:
    return f"ypoint:space_stream:{space_id}"


async def publish_space_event(
    space_id: str,
    event_type: str,
    *,
    seq: int | None = None,
    payload: dict[str, Any] | None = None,
    redis_enabled: bool = False,
) -> str:
    """向空间共享事件流发布轻量唤醒与状态元信息。"""
    entry: dict[str, Any] = {"event_type": event_type}
    if seq is not None:
        entry["seq"] = int(seq)
    if isinstance(payload, dict):
        entry["payload"] = dict(payload)
    return await publish_stream_entry(
        space_stream_key(space_id),
        entry,
        redis_enabled=redis_enabled,
        terminal=False,
    )


async def _flush_space_event_batch(events: list[dict[str, Any]]) -> None:
    for item in events:
        try:
            await publish_space_event(
                item["space_id"],
                item["event_type"],
                seq=item.get("seq"),
                payload=item.get("payload"),
                redis_enabled=bool(item.get("redis_enabled", False)),
            )
        except Exception as exc:
            logger.warning("协作空间后置 SSE 事件广播失败 space_id={} type={}: {}", item.get("space_id"), item.get("event_type"), exc)


def _ensure_session_event_hooks(db: AsyncSession) -> None:
    if db.info.get("_space_events_hooked"):
        return
    db.info["_space_events_hooked"] = True
    sync_session = db.sync_session

    def _on_after_commit(session: Any) -> None:
        session.info["_space_last_tx_committed"] = True

    def _on_after_rollback(session: Any) -> None:
        session.info["_space_last_tx_committed"] = False

    def _on_after_transaction_end(session: Any, transaction: Any) -> None:
        frames: dict[int, list[dict[str, Any]]] = session.info.setdefault("_space_event_frames", {})
        committed = bool(session.info.pop("_space_last_tx_committed", False))
        tx_id = id(transaction)
        if not committed:
            frames.pop(tx_id, None)
            if not getattr(transaction, "nested", False) and getattr(transaction, "parent", None) is None:
                frames.clear()
            return
        events = frames.pop(tx_id, [])
        if getattr(transaction, "nested", False):
            parent = getattr(transaction, "parent", None)
            if events and parent is not None:
                frames.setdefault(id(parent), []).extend(events)
            return
        root_loose = frames.pop(0, [])
        batch = [*root_loose, *events]
        if not batch:
            return
        try:
            loop = asyncio.get_running_loop()
        except RuntimeError:
            return
        task = loop.create_task(_flush_space_event_batch(batch))
        tasks: list[asyncio.Task[None]] = session.info.setdefault("_space_events_flush_tasks", [])
        tasks.append(task)

    event.listen(sync_session, "after_commit", _on_after_commit)
    event.listen(sync_session, "after_rollback", _on_after_rollback)
    event.listen(sync_session, "after_transaction_end", _on_after_transaction_end)


def queue_space_event(
    db: AsyncSession,
    space_id: str,
    event_type: str,
    *,
    seq: int | None = None,
    payload: dict[str, Any] | None = None,
    redis_enabled: bool = False,
) -> None:
    """将空间 SSE 事件缓冲至当前事务/Savepoint 帧，仅在根事务真正提交后推送；Savepoint 回滚时仅丢弃该层事件。"""
    _ensure_session_event_hooks(db)
    sync_session = db.sync_session
    tx = sync_session.get_nested_transaction() or sync_session.get_transaction()
    frame_key = id(tx) if tx is not None else 0
    frames: dict[int, list[dict[str, Any]]] = db.info.setdefault("_space_event_frames", {})
    frames.setdefault(frame_key, []).append(
        {
            "space_id": space_id,
            "event_type": event_type,
            "seq": seq,
            "payload": dict(payload) if isinstance(payload, dict) else None,
            "redis_enabled": bool(redis_enabled),
        }
    )


async def drain_space_events(db: AsyncSession, *, redis_enabled: bool | None = None) -> None:
    """等待当前根事务提交触发的后置空间事件广播完成（并冲刷任何非事务上下文的残余缓冲事件）。"""
    tasks: list[asyncio.Task[None]] = db.info.pop("_space_events_flush_tasks", [])
    if tasks:
        await asyncio.gather(*tasks, return_exceptions=True)
    frames: dict[int, list[dict[str, Any]]] = db.info.get("_space_event_frames") or {}
    pending = frames.pop(0, [])
    if pending:
        if redis_enabled is not None:
            for item in pending:
                item["redis_enabled"] = bool(redis_enabled)
        await _flush_space_event_batch(pending)


async def is_active_space_member(db: AsyncSession, space_id: str, user_id: int) -> bool:
    row = await db.scalar(
        select(CollabSpaceMember.id)
        .join(CollabSpace, CollabSpace.id == CollabSpaceMember.space_id)
        .where(
            CollabSpaceMember.space_id == space_id,
            CollabSpaceMember.user_id == user_id,
            CollabSpaceMember.removed_at.is_(None),
            CollabSpaceMember.is_deleted == 0,
            CollabSpace.is_deleted == 0,
        )
        .limit(1)
    )
    return row is not None


async def build_space_event_stream(
    space_id: str,
    request: Request,
    actor: Admin,
    db: AsyncSession,
    *,
    after_seq: int = 0,
    last_event_id: str | None = None,
    serialize_messages_fn: Any,
    list_active_runs_fn: Any,
    redis_enabled: bool = False,
) -> StreamingResponse:
    """构建空间级统一 SSE：按 100 条分批完整补发增量消息与活动任务快照，再通过 O(1) 多路复用流实时推送。"""
    if not await is_active_space_member(db, space_id, actor.id):
        raise CustomException(status_code=404, custom_code=10002, detail="协作空间不存在")

    if last_event_id is not None:
        prefix, sep, value = last_event_id.rpartition(":")
        if sep != ":" or prefix != space_id or not value.isdecimal() or len(value) > 20:
            raise CustomException(status_code=400, custom_code=10006, detail="无效的 Last-Event-ID")
        after_seq = max(after_seq, int(value))

    session_id = request.state.auth_session_id
    token_version = request.state.auth_token_version
    token_expires_at = request.state.auth_token_expires_at
    expected_tenant_id = getattr(request.state, "tenant_id", None)
    actor_id = actor.id

    async def _still_authorized() -> bool:
        await db.rollback()
        if not await verify_auth_session(
            db,
            owner_id=actor_id,
            session_id=session_id,
            token_version=token_version,
            token_expires_at=token_expires_at,
            expected_tenant_id=expected_tenant_id,
        ):
            return False
        return await is_active_space_member(db, space_id, actor_id)

    async def _load_message_batch(cursor_seq: int) -> list[dict[str, Any]]:
        rows = list(
            (
                await db.scalars(
                    select(CollabMessage)
                    .where(
                        CollabMessage.space_id == space_id,
                        CollabMessage.is_deleted == 0,
                        CollabMessage.seq > cursor_seq,
                    )
                    .order_by(CollabMessage.seq.asc())
                    .limit(_MESSAGE_BATCH_SIZE)
                )
            ).all()
        )
        if not rows:
            return []
        return [item.model_dump(mode="json") for item in await serialize_messages_fn(db, rows)]

    async def event_stream():
        cursor_seq = after_seq
        stream_key = space_stream_key(space_id)
        tail = await current_stream_tail(stream_key, redis_enabled=redis_enabled)
        last_activity = last_heartbeat = time.monotonic()
        last_auth_at = time.monotonic()

        try:
            async with LiveStreamSubscription({stream_key: tail}, redis_enabled=redis_enabled) as subscription:
                # 首次连接循环分页补发全部增量消息（避免积压超过 100 条丢消息）
                while True:
                    batch = await _load_message_batch(cursor_seq)
                    if not batch:
                        break
                    for msg in batch:
                        cursor_seq = max(cursor_seq, int(msg["seq"]))
                        yield f"id: {space_id}:{cursor_seq}\nevent: message.created\ndata: {json.dumps(msg, ensure_ascii=False)}\n\n"
                    if len(batch) < _MESSAGE_BATCH_SIZE:
                        break
                active_runs = await list_active_runs_fn(db, space_id, actor_id)
                if active_runs:
                    runs_data = [item.model_dump(mode="json") for item in active_runs]
                    yield f"event: run.snapshot\ndata: {json.dumps({'runs': runs_data}, ensure_ascii=False)}\n\n"
                await db.rollback()

                while not await request.is_disconnected():
                    if time.time() >= token_expires_at:
                        break
                    now = time.monotonic()
                    if (now - last_auth_at) >= SSE_AUTH_RECHECK_SECONDS:
                        if not await _still_authorized():
                            return
                        last_auth_at = time.monotonic()
                        await db.rollback()

                    remaining_token = token_expires_at - time.time()
                    if remaining_token <= 0:
                        break
                    items = await subscription.read(
                        timeout=min(
                            1.0,
                            max(0.02, SPACE_SSE_HEARTBEAT_SECONDS - (now - last_heartbeat)),
                            max(0.02, SPACE_SSE_MAX_IDLE_SECONDS - (now - last_activity)),
                            max(0.01, remaining_token),
                        )
                    )
                    if not items:
                        now_tick = time.monotonic()
                        if now_tick - last_heartbeat >= SPACE_SSE_HEARTBEAT_SECONDS:
                            last_heartbeat = now_tick
                            yield ": heartbeat\n\n"
                        if now_tick - last_activity >= SPACE_SSE_MAX_IDLE_SECONDS:
                            break
                        continue

                    force_auth_recheck = any(str(entry.get("event_type") or "") in ("member.updated", "space.deleted") for _k, entry in items)
                    if force_auth_recheck or (time.monotonic() - last_auth_at) >= SSE_AUTH_RECHECK_SECONDS:
                        if not await _still_authorized():
                            return
                        last_auth_at = time.monotonic()

                    had_event = False
                    need_msg_sync = False

                    for _k, entry in items:
                        ev_type = str(entry.get("event_type") or "")
                        if ev_type == "space.deleted":
                            yield f"event: space.deleted\ndata: {json.dumps({'space_id': space_id}, ensure_ascii=False)}\n\n"
                            return
                        if ev_type == "message.created":
                            need_msg_sync = True
                            continue
                        if ev_type in (
                            "message.withdrawn",
                            "run.state",
                            "run.interrupt",
                            "file.updated",
                            "automation.dispatch",
                            "member.updated",
                            "session.updated",
                        ):
                            payload = entry.get("payload") or {}
                            if entry.get("seq") is not None:
                                payload = {**payload, "seq": int(entry["seq"])}
                            yield f"event: {ev_type}\ndata: {json.dumps(payload, ensure_ascii=False)}\n\n"
                            had_event = True

                    if need_msg_sync:
                        while True:
                            batch = await _load_message_batch(cursor_seq)
                            if not batch:
                                break
                            for msg in batch:
                                cursor_seq = max(cursor_seq, int(msg["seq"]))
                                yield f"id: {space_id}:{cursor_seq}\nevent: message.created\ndata: {json.dumps(msg, ensure_ascii=False)}\n\n"
                                had_event = True
                            if len(batch) < _MESSAGE_BATCH_SIZE:
                                break

                    if had_event:
                        last_activity = time.monotonic()
                    await db.rollback()
        finally:
            await db.rollback()

    return StreamingResponse(
        event_stream(),
        media_type="text/event-stream",
        headers={"Cache-Control": "no-cache", "X-Accel-Buffering": "no"},
    )
