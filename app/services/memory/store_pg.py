# -*- coding: utf-8 -*-
"""记忆域 PostgreSQL / SQLAlchemy 存储与任务队列原语（直查权威表、单 SQL 核验有效期与有效证据）。"""

from __future__ import annotations

from collections.abc import Iterable, Mapping, Sequence
from dataclasses import dataclass, field
from datetime import datetime, timedelta
import hashlib
import json
import re
from typing import Any, NamedTuple
from uuid import uuid4
from sqlalchemy import and_, exists, func, or_, select, update
from sqlalchemy.dialects.postgresql import insert as pg_insert
from sqlalchemy.dialects.sqlite import insert as sqlite_insert
from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker
from app.core.custom_exception import CustomException
import app.core.enums.memory as me
from app.core.tenant import system_cross_tenant_scope, tenant_scope
from app.models.base import shanghai_now
from app.models.memory import MemoryEvidence, MemoryItem, MemoryJob, MemoryScope
from app.schemas.memory import MemoryEvidenceOut, MemoryItemOut, MemoryScopeOut
from app.services.memory.protocols import MemoryIndexBackend, MemoryJobClaim, MemoryModelResolver, MemoryRuntimeSettings, ScopeKey, ScoredMemoryCandidate

MEMORY_EXTRACT_WAKEUP, MEMORY_INDEX_WAKEUP = "memory_extract_due", "memory_index_due"
DEFAULT_SCOPE_SETTINGS: Mapping[str, Any] = {
    "enabled": True,
    "learning_mode": me.MemoryLearningMode.SEMI_AUTO.value,
    "project_mode": me.ProjectMemoryMode.DEFAULT.value,
    "extraction_enabled": True,
}
CLEAR_EMBEDDING_VALUES: Mapping[str, Any] = {"embedding": None, "embedding_key": None, "embedding_dim": None, "embedding_revision": None}
_ITEM_PASS_FIELDS = (
    "subject content applies_when pref_key valid_from valid_to target_item_id expected_revision proposed_by_agent_id created_by_user_id confirmed_by_user_id"
    " confirmed_at review_note create_time update_time"
).split()


class EvidenceRef(NamedTuple):
    source_type: str
    source_id: str
    source_version: str | None = None
    locator: str | None = None


class MemoryWriteCommand(NamedTuple):
    kind: str
    subject: str
    content: str
    applies_when: str | None = None
    pref_key: str | None = None
    valid_from: datetime | None = None
    valid_to: datetime | None = None
    pinned: bool = False
    operation_key: str | None = None


class MemoryWriteResult(NamedTuple):
    item: MemoryItem | None
    outcome: str
    replayed: bool = False


@dataclass(frozen=True, slots=True)
class MemoryDeps:
    sessions: async_sessionmaker[AsyncSession]
    index: MemoryIndexBackend
    model_resolver: MemoryModelResolver
    settings: MemoryRuntimeSettings = field(default_factory=MemoryRuntimeSettings)


def scope_setting(scope: MemoryScope | None, key: str) -> Any:
    return scope.settings[key] if (scope is not None and isinstance(scope.settings, dict) and key in scope.settings) else DEFAULT_SCOPE_SETTINGS[key]


def scope_key_of(scope: MemoryScope) -> ScopeKey:
    return ScopeKey(scope.kind, scope.subject_key, scope.agent_id)


_PUNCT_WS_RE = re.compile(r"[\s，。；：、！？,.!?;:\"'“”‘’()（）\[\]【】《》<>—\-_/\\｜|·`~]+")


def normalize_memory_text(text: str) -> str:
    return _PUNCT_WS_RE.sub("", text).lower()


def claim_digest(subject: str, content: str) -> str:
    return hashlib.sha256(re.sub(r"\s+", "", f"{subject}|{content}").lower().encode("utf-8")).hexdigest()


def build_search_text(*parts: str | None) -> str:
    return "\n".join(p.strip() for p in parts if p and p.strip())


def encode_embedding(vector: Sequence[float] | None) -> str | None:
    return None if vector is None else json.dumps([float(v) for v in vector], separators=(",", ":"))


def normalize_dedupe_key(dedupe_key: str) -> str:
    return dedupe_key if len(dedupe_key) <= 191 else f"{dedupe_key[:120]}:sha:{hashlib.sha256(dedupe_key.encode('utf-8')).hexdigest()}"


def scope_out(scope: MemoryScope) -> MemoryScopeOut:
    kind = me.MemoryScopeKind(scope.kind)
    pid = scope.subject_key if kind in (me.MemoryScopeKind.PROJECT, me.MemoryScopeKind.PROJECT_AGENT) else None
    return MemoryScopeOut(
        id=int(scope.id), kind=kind, agent_id=scope.agent_id, project_id=pid, space_id=scope.subject_key if kind == me.MemoryScopeKind.SPACE else None
    )


def request_digest(cmd: MemoryWriteCommand, *, target_item_id: int | None = None) -> str:
    payload = {
        "kind": cmd.kind,
        "subject": cmd.subject.strip(),
        "content": cmd.content.strip(),
        "applies_when": (cmd.applies_when or "").strip() or None,
        "pref_key": cmd.pref_key,
        "valid_from": cmd.valid_from.isoformat() if cmd.valid_from else None,
        "valid_to": cmd.valid_to.isoformat() if cmd.valid_to else None,
        "pinned": cmd.pinned,
        "target_item_id": target_item_id,
    }
    return hashlib.sha256(json.dumps(payload, ensure_ascii=False, sort_keys=True).encode("utf-8")).hexdigest()


def valid_evidence_exists() -> Any:
    ev_c = (
        MemoryEvidence.tenant_id == MemoryItem.tenant_id,
        MemoryEvidence.item_id == MemoryItem.id,
        MemoryEvidence.source_state == me.MemorySourceState.VALID.value,
        MemoryEvidence.suppressed.is_(False),
        MemoryEvidence.is_deleted == 0,
    )
    return exists(select(1).where(*ev_c))


def _live_conds(tenant_id: int, scope_ids: Sequence[int] | None, *more: Any) -> list[Any]:
    scoped = [MemoryItem.scope_id.in_(list(scope_ids))] if scope_ids is not None else []
    return [MemoryItem.tenant_id == tenant_id, *scoped, MemoryItem.state == me.MemoryItemState.ACTIVE.value, MemoryItem.is_deleted == 0, *more]


def _active_conds(tenant_id: int, scope_ids: Sequence[int]) -> list[Any]:
    now = shanghai_now(naive=True)
    valid = (or_(MemoryItem.valid_from.is_(None), MemoryItem.valid_from <= now), or_(MemoryItem.valid_to.is_(None), MemoryItem.valid_to > now))
    return _live_conds(tenant_id, scope_ids, *valid, valid_evidence_exists())


async def load_scopes(db: AsyncSession, tenant_id: int, keys: Iterable[ScopeKey]) -> dict[ScopeKey, MemoryScope]:
    if not (unique := list(dict.fromkeys(keys))):
        return {}
    conds = [
        and_(
            MemoryScope.kind == k.kind,
            MemoryScope.subject_key == k.subject_key,
            MemoryScope.agent_id.is_(None) if k.agent_id is None else MemoryScope.agent_id == k.agent_id,
        )
        for k in unique
    ]
    return {
        scope_key_of(r): r
        for r in (await db.scalars(select(MemoryScope).where(MemoryScope.tenant_id == tenant_id, MemoryScope.is_deleted == 0, or_(*conds)))).all()
    }


async def get_or_create_scope(db: AsyncSession, tenant_id: int, key: ScopeKey, *, owner_user_id: int | None) -> MemoryScope:
    if (existing := (await load_scopes(db, tenant_id, [key])).get(key)) is not None:
        return existing
    scope = MemoryScope(
        tenant_id=tenant_id, kind=key.kind, subject_key=key.subject_key, agent_id=key.agent_id, owner_user_id=owner_user_id, settings={}, policy_version=1
    )
    try:
        async with db.begin_nested():
            db.add(scope)
            await db.flush()
    except IntegrityError:
        if (existing := (await load_scopes(db, tenant_id, [key])).get(key)) is not None:
            return existing
        raise
    return scope


async def verify_recallable_items(
    db: AsyncSession, tenant_id: int, allowed_scope_ids: Iterable[int], candidates: Sequence[ScoredMemoryCandidate]
) -> dict[int, MemoryItem]:
    allowed, wanted = {int(s) for s in allowed_scope_ids}, {}
    for c in candidates:
        if c.scope_id in allowed:
            wanted.setdefault(c.item_id, []).append(c)
    if not wanted:
        return {}
    stmt = select(MemoryItem).join(MemoryScope, and_(MemoryScope.tenant_id == MemoryItem.tenant_id, MemoryScope.id == MemoryItem.scope_id))
    stmt = stmt.where(*_active_conds(tenant_id, list(allowed)), MemoryItem.id.in_(list(wanted)), MemoryScope.archived.is_(False), MemoryScope.is_deleted == 0)
    return {
        int(r.id): r
        for r in (await db.scalars(stmt)).all()
        if int(r.tenant_id) == tenant_id and any(int(r.scope_id) == c.scope_id and int(r.revision) == c.revision for c in wanted[int(r.id)])
    }


async def load_resident_items(db: AsyncSession, tenant_id: int, scope_ids: Sequence[int]) -> list[MemoryItem]:
    return list((await db.scalars(select(MemoryItem).where(*_active_conds(tenant_id, scope_ids), MemoryItem.pinned.is_(True)))).all()) if scope_ids else []


async def list_items_in_scope(
    db: AsyncSession, tenant_id: int, scope_id: int, *, states: Sequence[str], kind: me.MemoryKind | None, q: str | None, page: int, page_size: int
) -> tuple[list[MemoryItem], int]:
    conds: list[Any] = [
        MemoryItem.tenant_id == tenant_id,
        MemoryItem.scope_id == scope_id,
        MemoryItem.state.in_(list(states)),
        MemoryItem.is_deleted == 0,
        *([MemoryItem.kind == kind.value] if kind is not None else []),
    ]
    if kw := (q or "").strip():
        pat = f"%{kw.replace('\\', '\\\\').replace('%', '\\%').replace('_', '\\_')}%"
        conds.append(
            or_(MemoryItem.subject.ilike(pat, escape="\\"), MemoryItem.content.ilike(pat, escape="\\"), MemoryItem.applies_when.ilike(pat, escape="\\"))
        )
    total = int(await db.scalar(select(func.count()).select_from(MemoryItem).where(*conds)) or 0)
    stmt = select(MemoryItem).where(*conds).order_by(MemoryItem.pinned.desc(), MemoryItem.id.desc()).offset((page - 1) * page_size).limit(page_size)
    return list((await db.scalars(stmt)).all()), total


async def load_item_and_scope(db: AsyncSession, tenant_id: int, item_id: int) -> tuple[MemoryItem, MemoryScope]:
    item = await db.scalar(select(MemoryItem).where(MemoryItem.tenant_id == tenant_id, MemoryItem.id == item_id, MemoryItem.is_deleted == 0))
    scope = await db.scalar(select(MemoryScope).where(MemoryScope.tenant_id == tenant_id, MemoryScope.id == item.scope_id)) if item is not None else None
    if item is None or scope is None or scope.archived:
        raise CustomException(status_code=404, error_code="NOT_FOUND", detail="记忆不存在")
    return item, scope


def add_evidence(db: AsyncSession, item: MemoryItem, refs: Sequence[EvidenceRef]) -> None:
    digest = claim_digest(item.subject, item.content)
    db.add_all(
        MemoryEvidence(
            tenant_id=int(item.tenant_id),
            scope_id=int(item.scope_id),
            item_id=int(item.id),
            item_revision=int(item.revision),
            source_type=r.source_type,
            source_id=str(r.source_id)[:64],
            source_version=r.source_version,
            locator=r.locator,
            source_state=me.MemorySourceState.VALID.value,
            claim_digest=digest,
            suppressed=False,
        )
        for r in refs
    )


async def suppress_item_evidence(db: AsyncSession, item: MemoryItem, reason: me.MemorySuppressionReason) -> None:
    stmt = update(MemoryEvidence).where(MemoryEvidence.tenant_id == item.tenant_id, MemoryEvidence.item_id == item.id)
    await db.execute(stmt.values(suppressed=True, suppression_reason=reason.value).execution_options(synchronize_session=False))


async def find_conflict(db: AsyncSession, scope: MemoryScope, cmd: MemoryWriteCommand) -> MemoryItem | None:
    base = _live_conds(int(scope.tenant_id), [int(scope.id)])
    if cmd.pref_key:
        if (hit := await db.scalar(select(MemoryItem).where(*base, MemoryItem.pref_key == cmd.pref_key).order_by(MemoryItem.id.desc()).limit(1))) is not None:
            return hit
    subj_cond = (MemoryItem.kind == cmd.kind, func.lower(MemoryItem.subject) == cmd.subject.strip().lower())
    if (hit := await db.scalar(select(MemoryItem).where(*base, *subj_cond).order_by(MemoryItem.id.desc()).limit(1))) is not None:
        return hit
    if target_norm := normalize_memory_text(cmd.content):
        for row in (await db.scalars(select(MemoryItem).where(*base, MemoryItem.kind == cmd.kind).order_by(MemoryItem.id.desc()))).all():
            if normalize_memory_text(row.content) == target_norm:
                return row
    return None


async def serialize_items(db: AsyncSession, items: Sequence[MemoryItem], scopes: Mapping[int, MemoryScope]) -> list[MemoryItemOut]:
    if not items:
        return []
    tid, ids, by_item, now = int(items[0].tenant_id), [int(i.id) for i in items], {}, shanghai_now(naive=True)
    for ev in (
        await db.scalars(
            select(MemoryEvidence)
            .where(MemoryEvidence.tenant_id == tid, MemoryEvidence.item_id.in_(ids), MemoryEvidence.is_deleted == 0)
            .order_by(MemoryEvidence.id)
        )
    ).all():
        by_item.setdefault(int(ev.item_id or 0), []).append(ev)
    return [
        MemoryItemOut.model_validate(
            {
                **{f: getattr(i, f) for f in _ITEM_PASS_FIELDS},
                "id": int(i.id),
                "scope": scope_out(scopes[int(i.scope_id)]),
                "kind": me.MemoryKind(i.kind),
                "revision": int(i.revision),
                "state": me.MemoryItemState(i.state),
                "pinned": bool(i.pinned),
                "origin": me.MemoryItemOrigin(i.origin),
                "recallable": (
                    i.state == me.MemoryItemState.ACTIVE.value
                    and (i.valid_from is None or i.valid_from <= now)
                    and (i.valid_to is None or i.valid_to > now)
                    and any(e.source_state == me.MemorySourceState.VALID.value and not e.suppressed for e in by_item.get(int(i.id), ()))
                ),
                "sources": [
                    MemoryEvidenceOut(
                        source_type=me.MemorySourceType(e.source_type),
                        source_id=e.source_id,
                        source_version=e.source_version,
                        locator=e.locator,
                        source_state=me.MemorySourceState(e.source_state),
                    )
                    for e in by_item.get(int(i.id), ())
                    if not e.suppressed
                ],
            }
        )
        for i in items
    ]


def job_row(
    tenant_id: int,
    kind: me.MemoryJobKind,
    dedupe_key: str,
    scope_id: int,
    payload: Mapping[str, Any],
    now: datetime,
    *,
    item_id: int | None = None,
    policy_version: int | None = None,
) -> dict[str, Any]:
    return {
        "tenant_id": tenant_id,
        "kind": kind.value,
        "scope_id": scope_id,
        "item_id": item_id,
        "payload": dict(payload),
        "policy_version": policy_version,
        "dedupe_key": normalize_dedupe_key(dedupe_key),
        "state": me.MemoryJobState.PENDING.value,
        "attempts": 0,
        "due_at": now,
        "create_time": now,
        "update_time": now,
        "is_deleted": 0,
        "status": 1,
    }


def _index_row(tenant_id: int, scope_id: int, item_id: int, revision: int, generation: str, emb_key: str | None, now: datetime) -> dict[str, Any]:
    payload = {
        "op": me.MemoryIndexOperation.UPSERT.value,
        "revision": revision,
        "generation": generation,
        **({"expected_embedding_key": emb_key} if emb_key else {}),
    }
    key = f"index:{generation}:{item_id}:r{revision}" + (f":emb:{emb_key}" if emb_key else "")
    return job_row(tenant_id, me.MemoryJobKind.INDEX, key, scope_id, payload, now, item_id=item_id)


async def insert_jobs(db: AsyncSession, rows: list[dict[str, Any]]) -> int:
    fn = pg_insert if db.get_bind().dialect.name == "postgresql" else sqlite_insert
    return int((await db.execute(fn(MemoryJob).values(rows).on_conflict_do_nothing(index_elements=["tenant_id", "dedupe_key"]))).rowcount or 0) if rows else 0


async def enqueue_index_upsert(db: AsyncSession, item: MemoryItem, *, generation: str) -> bool:
    row = _index_row(int(item.tenant_id), int(item.scope_id), int(item.id), int(item.revision), generation, None, shanghai_now(naive=True))
    return await insert_jobs(db, [row]) > 0


async def invalidate_memory_sources(db: AsyncSession, *, tenant_id: int, source_type: str, source_ids: Sequence[str]) -> list[int]:
    if not (ids := [str(s)[:64] for s in source_ids if s]):
        return []
    ev_c = (MemoryEvidence.tenant_id == tenant_id, MemoryEvidence.source_type == source_type, MemoryEvidence.source_id.in_(ids))
    await db.execute(update(MemoryEvidence).where(*ev_c).values(source_state=me.MemorySourceState.WITHDRAWN.value).execution_options(synchronize_session=False))
    item_ids = [int(i) for i in await db.scalars(select(MemoryEvidence.item_id).where(*ev_c, MemoryEvidence.item_id.is_not(None))) if i is not None]
    active_ids: list[int] = []
    if item_ids:
        item_c = (
            MemoryItem.tenant_id == tenant_id,
            MemoryItem.id.in_(item_ids),
            MemoryItem.state.in_((me.MemoryItemState.ACTIVE.value, me.MemoryItemState.PENDING_REVIEW.value)),
            ~valid_evidence_exists(),
        )
        for item in (await db.scalars(select(MemoryItem).where(*item_c))).all():
            item.search_text = ""
            item.embedding = item.embedding_key = item.embedding_dim = item.embedding_revision = None
            if item.state == me.MemoryItemState.PENDING_REVIEW.value:
                item.state, item.revision = me.MemoryItemState.INVALIDATED.value, int(item.revision) + 1
            else:
                active_ids.append(int(item.id))
        await db.flush()
    return active_ids


async def archive_container_scopes(db: AsyncSession, *, tenant_id: int, kinds: Sequence[me.MemoryScopeKind], subject_key: str) -> list[int]:
    conds = (
        MemoryScope.tenant_id == tenant_id,
        MemoryScope.kind.in_([k.value for k in kinds]),
        MemoryScope.subject_key == subject_key,
        MemoryScope.is_deleted == 0,
    )
    if sids := [int(s) for s in (await db.scalars(select(MemoryScope.id).where(*conds))).all()]:
        stmt = update(MemoryScope).where(MemoryScope.tenant_id == tenant_id, MemoryScope.id.in_(sids)).values(archived=True)
        await db.execute(stmt.execution_options(synchronize_session=False))
    return sids


def _stale_predicate(active_embedding_key: str | None) -> Any:
    return or_(
        MemoryItem.embedding.is_(None),
        MemoryItem.embedding_revision.is_(None),
        MemoryItem.embedding_revision != MemoryItem.revision,
        *([MemoryItem.embedding_key.is_(None), MemoryItem.embedding_key != active_embedding_key] if active_embedding_key else []),
    )


async def has_stale_embedding_items(db: AsyncSession, tenant_id: int, scope_ids: Sequence[int], *, active_embedding_key: str) -> bool:
    stmt = select(MemoryItem.id).where(*_live_conds(tenant_id, scope_ids, _stale_predicate(active_embedding_key))).limit(1)
    return bool(scope_ids and active_embedding_key) and await db.scalar(stmt) is not None


async def enqueue_stale_embeddings(
    db: AsyncSession,
    tenant_id: int,
    scope_ids: Sequence[int] | None,
    *,
    generation: str,
    active_embedding_key: str | None,
    max_items: int = 16,
    after_item_id: int = 0,
) -> tuple[int, int, bool]:
    limit = max(1, int(max_items))
    if scope_ids is not None and not scope_ids:
        return 0, int(after_item_id), False
    conds = _live_conds(tenant_id, scope_ids, MemoryItem.id > int(after_item_id), _stale_predicate(active_embedding_key))
    rows = list(
        (await db.execute(select(MemoryItem.id, MemoryItem.scope_id, MemoryItem.revision).where(*conds).order_by(MemoryItem.id.asc()).limit(limit + 1))).all()
    )
    has_more, rows = len(rows) > limit, rows[:limit]
    if not rows:
        return 0, int(after_item_id), has_more
    now, next_cur = shanghai_now(naive=True), max(int(after_item_id), *(int(r[0]) for r in rows))
    return await insert_jobs(db, [_index_row(tenant_id, int(s), int(i), int(r), generation, active_embedding_key, now) for i, s, r in rows]), next_cur, has_more


async def claim_jobs(
    sessions: async_sessionmaker[AsyncSession], kind: me.MemoryJobKind, *, tenant_id: int | None = None, limit: int = 1, lease_seconds: int, max_attempts: int
) -> list[MemoryJobClaim]:
    if limit <= 0:
        return []
    with tenant_scope(tenant_id) if tenant_id is not None else system_cross_tenant_scope(f"claim_memory_{kind.value}_job"):
        async with sessions.begin() as db:
            now = shanghai_now(naive=True)
            due = or_(
                and_(MemoryJob.state == me.MemoryJobState.PENDING.value, MemoryJob.due_at <= now),
                and_(MemoryJob.state == me.MemoryJobState.CLAIMED.value, MemoryJob.lease_expires_at <= now),
            )
            conds: list[Any] = [
                MemoryJob.kind == kind.value,
                MemoryJob.state.in_((me.MemoryJobState.PENDING.value, me.MemoryJobState.CLAIMED.value)),
                due,
                *([MemoryJob.tenant_id == tenant_id] if tenant_id is not None else []),
            ]
            stmt = select(MemoryJob.id, MemoryJob.tenant_id, MemoryJob.attempts, MemoryJob.lease_token).where(*conds).order_by(MemoryJob.due_at, MemoryJob.id)
            claimed: list[MemoryJobClaim] = []
            for jid, tid, att, old_tok in (await db.execute(stmt.limit(limit + max(1, max_attempts)).with_for_update(skip_locked=True))).all():
                if len(claimed) >= limit:
                    break
                if int(att) >= max_attempts:
                    fail_vals = {"state": me.MemoryJobState.FAILED.value, "lease_token": None, "lease_expires_at": None, "last_error": "max_attempts_exceeded"}
                    await db.execute(
                        update(MemoryJob).where(MemoryJob.id == jid, MemoryJob.attempts == att).values(**fail_vals).execution_options(synchronize_session=False)
                    )
                    continue
                tok, lease_until = str(uuid4()), now + timedelta(seconds=lease_seconds)
                tok_c = MemoryJob.lease_token.is_(None) if old_tok is None else MemoryJob.lease_token == old_tok
                vals = {"state": me.MemoryJobState.CLAIMED.value, "lease_token": tok, "lease_expires_at": lease_until, "attempts": MemoryJob.attempts + 1}
                res = await db.execute(
                    update(MemoryJob)
                    .where(MemoryJob.id == jid, MemoryJob.attempts == att, tok_c, due)
                    .values(**vals)
                    .execution_options(synchronize_session=False)
                )
                if res.rowcount == 1:
                    claimed.append(MemoryJobClaim(int(jid), int(tid), kind.value, tok, int(att) + 1))
            return claimed


def _claim_conds(claim: MemoryJobClaim) -> tuple[Any, ...]:
    return MemoryJob.tenant_id == claim.tenant_id, MemoryJob.id == claim.job_id, MemoryJob.lease_token == claim.lease_token


async def load_claimed_job(db: AsyncSession, claim: MemoryJobClaim) -> MemoryJob | None:
    return await db.scalar(select(MemoryJob).where(*_claim_conds(claim), MemoryJob.state == me.MemoryJobState.CLAIMED.value))


async def settle_job(db: AsyncSession, claim: MemoryJobClaim, state: me.MemoryJobState, *, error: str | None = None, retry_at: datetime | None = None) -> bool:
    vals = {"state": state.value, "lease_token": None, "lease_expires_at": None, "last_error": error, **({"due_at": retry_at} if retry_at else {})}
    return (await db.execute(update(MemoryJob).where(*_claim_conds(claim)).values(**vals).execution_options(synchronize_session=False))).rowcount == 1
