# -*- coding: utf-8 -*-
"""协作空间统一实时事件流与事务后置事件广播队列（基于 LiveStreamSubscription）。"""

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
from app.models.space import CollabMessage, CollabSpace, CollabSpaceMember
from app.services.runtime.streaming.bus import LiveStreamSubscription, current_stream_tail, publish_stream_entry
from app.services.runtime.streaming.sse import SSE_AUTH_RECHECK_SECONDS, verify_auth_session

SPACE_SSE_HEARTBEAT_SECONDS = 10.0
SPACE_SSE_MAX_IDLE_SECONDS = 60.0
_MESSAGE_BATCH_SIZE = 100
_PASSTHROUGH_EVENTS = frozenset(
    {"message.withdrawn", "run.state", "run.interrupt", "file.updated", "automation.dispatch", "member.updated", "session.updated", "blackboard.updated"}
)


def space_stream_key(space_id: str) -> str:
    return f"ypoint:space_stream:{space_id}"


async def publish_space_event(space_id: str, event_type: str, *, seq: int | None = None, payload: dict[str, Any] | None = None) -> str:
    entry: dict[str, Any] = {"event_type": event_type}
    if seq is not None:
        entry["seq"] = int(seq)
    if isinstance(payload, dict):
        entry["payload"] = dict(payload)
    return await publish_stream_entry(space_stream_key(space_id), entry, terminal=False)


async def _flush_batch(events: list[dict[str, Any]]) -> None:
    for item in events:
        try:
            await publish_space_event(item["space_id"], item["event_type"], seq=item.get("seq"), payload=item.get("payload"))
        except Exception as exc:
            logger.warning("协作空间后置 SSE 事件广播失败 space_id={} type={}: {}", item.get("space_id"), item.get("event_type"), exc)


def _ensure_hooks(db: AsyncSession) -> None:
    if db.info.get("_space_events_hooked"):
        return
    db.info["_space_events_hooked"] = True
    sync = db.sync_session

    def _on_end(session: Any, tx: Any) -> None:
        frames: dict[int, list[dict[str, Any]]] = session.info.setdefault("_space_event_frames", {})
        committed = bool(session.info.pop("_space_last_tx_committed", False))
        tx_id = id(tx)
        if not committed:
            frames.pop(tx_id, None)
            if not getattr(tx, "nested", False) and getattr(tx, "parent", None) is None:
                frames.clear()
            return
        evs = frames.pop(tx_id, [])
        if getattr(tx, "nested", False):
            parent = getattr(tx, "parent", None)
            if evs and parent is not None:
                frames.setdefault(id(parent), []).extend(evs)
            return
        batch = [*frames.pop(0, []), *evs]
        if batch:
            try:
                task = asyncio.get_running_loop().create_task(_flush_batch(batch))
                session.info.setdefault("_space_events_flush_tasks", []).append(task)
            except RuntimeError:
                pass

    event.listen(sync, "after_commit", lambda s: s.info.__setitem__("_space_last_tx_committed", True))
    event.listen(sync, "after_rollback", lambda s: s.info.__setitem__("_space_last_tx_committed", False))
    event.listen(sync, "after_transaction_end", _on_end)


def queue_space_event(db: AsyncSession, space_id: str, event_type: str, *, seq: int | None = None, payload: dict[str, Any] | None = None) -> None:
    """将空间 SSE 事件缓冲至当前事务/Savepoint 帧，仅在根事务提交后推送。"""
    _ensure_hooks(db)
    tx = db.sync_session.get_nested_transaction() or db.sync_session.get_transaction()
    db.info.setdefault("_space_event_frames", {}).setdefault(id(tx) if tx is not None else 0, []).append(
        {"space_id": space_id, "event_type": event_type, "seq": seq, "payload": dict(payload) if isinstance(payload, dict) else None}
    )


async def drain_space_events(db: AsyncSession) -> None:
    tasks: list[asyncio.Task[None]] = db.info.pop("_space_events_flush_tasks", [])
    if tasks:
        await asyncio.gather(*tasks, return_exceptions=True)
    pending = (db.info.get("_space_event_frames") or {}).pop(0, [])
    if pending:
        await _flush_batch(pending)


async def is_active_space_member(db: AsyncSession, space_id: str, user_id: int) -> bool:
    return (
        await db.scalar(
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
        is not None
    )


async def build_space_event_stream(
    space_id: str,
    request: Request,
    actor: Any,
    db: AsyncSession,
    *,
    after_seq: int = 0,
    last_event_id: str | None = None,
    serialize_messages_fn: Any,
    list_active_runs_fn: Any,
) -> StreamingResponse:
    if not await is_active_space_member(db, space_id, actor.id):
        raise CustomException(status_code=404, custom_code=10002, detail="协作空间不存在")
    if last_event_id is not None:
        prefix, sep, value = last_event_id.rpartition(":")
        if sep != ":" or prefix != space_id or not value.isdecimal() or len(value) > 20:
            raise CustomException(status_code=400, custom_code=10006, detail="无效的 Last-Event-ID")
        after_seq = max(after_seq, int(value))

    sid, tv, exp = request.state.auth_session_id, request.state.auth_token_version, request.state.auth_token_expires_at
    tid, actor_id = getattr(request.state, "tenant_id", None), actor.id

    async def _still_ok() -> bool:
        await db.rollback()
        return await verify_auth_session(
            db, owner_id=actor_id, session_id=sid, token_version=tv, token_expires_at=exp, expected_tenant_id=tid
        ) and await is_active_space_member(db, space_id, actor_id)

    async def _replay_messages(cursor: int) -> list[str]:
        chunks: list[str] = []
        while True:
            rows = list(
                (
                    await db.scalars(
                        select(CollabMessage)
                        .where(CollabMessage.space_id == space_id, CollabMessage.is_deleted == 0, CollabMessage.seq > cursor)
                        .order_by(CollabMessage.seq.asc())
                        .limit(_MESSAGE_BATCH_SIZE)
                    )
                ).all()
            )
            if not rows:
                break
            for item in await serialize_messages_fn(db, rows):
                msg = item.model_dump(mode="json")
                cursor = max(cursor, int(msg["seq"]))
                chunks.append(f"id: {space_id}:{cursor}\nevent: message.created\ndata: {json.dumps(msg, ensure_ascii=False)}\n\n")
            if len(rows) < _MESSAGE_BATCH_SIZE:
                break
        return chunks

    async def event_stream():
        cursor_seq = after_seq
        stream_key = space_stream_key(space_id)
        last_activity = last_heartbeat = last_auth = time.monotonic()
        try:
            async with LiveStreamSubscription({stream_key: await current_stream_tail(stream_key)}) as sub:
                for chunk in await _replay_messages(cursor_seq):
                    cursor_seq = max(cursor_seq, int(chunk.split("\n", 1)[0].rsplit(":", 1)[1]))
                    yield chunk
                active_runs = await list_active_runs_fn(db, space_id, actor_id)
                if active_runs:
                    yield f"event: run.snapshot\ndata: {json.dumps({'runs': [i.model_dump(mode='json') for i in active_runs]}, ensure_ascii=False)}\n\n"
                await db.rollback()
                while not await request.is_disconnected() and time.time() < exp:
                    now = time.monotonic()
                    if (now - last_auth) >= SSE_AUTH_RECHECK_SECONDS:
                        if not await _still_ok():
                            return
                        last_auth = time.monotonic()
                        await db.rollback()
                    rem = exp - time.time()
                    if rem <= 0:
                        break
                    items = await sub.read(
                        timeout=min(
                            1.0,
                            max(0.02, SPACE_SSE_HEARTBEAT_SECONDS - (now - last_heartbeat)),
                            max(0.02, SPACE_SSE_MAX_IDLE_SECONDS - (now - last_activity)),
                            max(0.01, rem),
                        )
                    )
                    if not items:
                        tick = time.monotonic()
                        if tick - last_heartbeat >= SPACE_SSE_HEARTBEAT_SECONDS:
                            last_heartbeat = tick
                            yield ": heartbeat\n\n"
                        if tick - last_activity >= SPACE_SSE_MAX_IDLE_SECONDS:
                            break
                        continue
                    if (
                        any(str(e.get("event_type") or "") in ("member.updated", "space.deleted") for _k, e in items)
                        or (time.monotonic() - last_auth) >= SSE_AUTH_RECHECK_SECONDS
                    ):
                        if not await _still_ok():
                            return
                        last_auth = time.monotonic()
                    had_ev = need_sync = False
                    for _k, entry in items:
                        ev = str(entry.get("event_type") or "")
                        if ev == "space.deleted":
                            yield f"event: space.deleted\ndata: {json.dumps({'space_id': space_id}, ensure_ascii=False)}\n\n"
                            return
                        if ev == "message.created":
                            need_sync = True
                        elif ev in _PASSTHROUGH_EVENTS:
                            payload = entry.get("payload") or {}
                            if entry.get("seq") is not None:
                                payload = {**payload, "seq": int(entry["seq"])}
                            yield f"event: {ev}\ndata: {json.dumps(payload, ensure_ascii=False)}\n\n"
                            had_ev = True
                    if need_sync:
                        for chunk in await _replay_messages(cursor_seq):
                            cursor_seq = max(cursor_seq, int(chunk.split("\n", 1)[0].rsplit(":", 1)[1]))
                            yield chunk
                            had_ev = True
                    if had_ev:
                        last_activity = time.monotonic()
                    await db.rollback()
        finally:
            await db.rollback()

    return StreamingResponse(event_stream(), media_type="text/event-stream", headers={"Cache-Control": "no-cache", "X-Accel-Buffering": "no"})
