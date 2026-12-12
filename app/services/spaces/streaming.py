# -*- coding: utf-8 -*-
"""协作空间统一实时事件流：复用 _RedisStreamHub 与 LiveStreamSubscription，按连接用户严格过滤 private_to_trigger。"""

from __future__ import annotations

import json
import time
from typing import Any

from fastapi import Request
from fastapi.responses import StreamingResponse
from sqlalchemy import or_, select
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.custom_exception import CustomException
from app.core.enums.space import SpaceVisibility
from app.models.auth import Admin
from app.models.space import CollabMessage, CollabSpace, CollabSpaceMember
from app.services.runs.streaming.bus import LiveStreamSubscription, current_stream_tail, publish_stream_entry
from app.services.runs.streaming.sse import SSE_AUTH_RECHECK_SECONDS, verify_auth_session


SPACE_SSE_HEARTBEAT_SECONDS = 10.0
SPACE_SSE_MAX_IDLE_SECONDS = 60.0


def space_stream_key(space_id: str) -> str:
    return f"ypoint:space_stream:{space_id}"


async def publish_space_event(
    space_id: str,
    event_type: str,
    *,
    seq: int | None = None,
    payload: dict[str, Any] | None = None,
    visibility: str = SpaceVisibility.SPACE_PUBLIC.value,
    visible_to_user_id: int | None = None,
    redis_enabled: bool = False,
) -> str:
    """向空间共享流发布轻量唤醒与状态元信息（严禁在共享流缓存 private_to_trigger 明文正文）。"""
    safe_payload = None if visibility == SpaceVisibility.PRIVATE_TO_TRIGGER.value else (dict(payload) if isinstance(payload, dict) else None)
    entry: dict[str, Any] = {
        "event_type": event_type,
        "visibility": visibility,
        "visible_to_user_id": visible_to_user_id,
    }
    if seq is not None:
        entry["seq"] = int(seq)
    if safe_payload is not None:
        entry["payload"] = safe_payload
    return await publish_stream_entry(
        space_stream_key(space_id),
        entry,
        redis_enabled=redis_enabled,
        terminal=False,
    )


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
    """构建空间级统一 SSE：先增量补发可见消息与活动任务快照，再通过 O(1) 多路复用流实时推送。"""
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
    actor_id = actor.id

    async def _still_authorized() -> bool:
        await db.rollback()
        if not await verify_auth_session(
            db,
            owner_id=actor_id,
            session_id=session_id,
            token_version=token_version,
            token_expires_at=token_expires_at,
        ):
            return False
        return await is_active_space_member(db, space_id, actor_id)

    async def _load_messages_after(cursor_seq: int) -> list[dict[str, Any]]:
        rows = list(
            (
                await db.scalars(
                    select(CollabMessage)
                    .where(
                        CollabMessage.space_id == space_id,
                        CollabMessage.is_deleted == 0,
                        CollabMessage.seq > cursor_seq,
                        or_(
                            CollabMessage.visibility == SpaceVisibility.SPACE_PUBLIC.value,
                            CollabMessage.visible_to_user_id == actor_id,
                        ),
                    )
                    .order_by(CollabMessage.seq.asc())
                    .limit(100)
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
                # 首次连接补发增量可见消息与当前活动任务快照
                initial_msgs = await _load_messages_after(cursor_seq)
                for msg in initial_msgs:
                    cursor_seq = max(cursor_seq, int(msg["seq"]))
                    yield f"id: {space_id}:{cursor_seq}\nevent: message.created\ndata: {json.dumps(msg, ensure_ascii=False)}\n\n"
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

                    if not await _still_authorized():
                        return
                    last_auth_at = time.monotonic()
                    had_event = False
                    need_msg_sync = False

                    for _k, entry in items:
                        ev_vis = str(entry.get("visibility") or SpaceVisibility.SPACE_PUBLIC.value)
                        ev_target = entry.get("visible_to_user_id")
                        if ev_vis == SpaceVisibility.PRIVATE_TO_TRIGGER.value and ev_target != actor_id:
                            continue
                        ev_type = str(entry.get("event_type") or "")
                        if ev_type == "message.created":
                            need_msg_sync = True
                            continue
                        if ev_type in (
                            "message.withdrawn",
                            "message.published",
                            "run.state",
                            "run.interrupt",
                            "file.updated",
                            "automation.dispatch",
                            "member.updated",
                        ):
                            payload = entry.get("payload") or {}
                            if entry.get("seq") is not None:
                                payload = {**payload, "seq": int(entry["seq"])}
                            yield f"event: {ev_type}\ndata: {json.dumps(payload, ensure_ascii=False)}\n\n"
                            had_event = True

                    if need_msg_sync:
                        new_msgs = await _load_messages_after(cursor_seq)
                        for msg in new_msgs:
                            cursor_seq = max(cursor_seq, int(msg["seq"]))
                            yield f"id: {space_id}:{cursor_seq}\nevent: message.created\ndata: {json.dumps(msg, ensure_ascii=False)}\n\n"
                            had_event = True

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
