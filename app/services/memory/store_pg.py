# -*- coding: utf-8 -*-
"""记忆域 PostgreSQL / SQLAlchemy 存储与任务队列后端实现（MemoryStoreBackend & MemoryJobQueueBackend）。"""

from __future__ import annotations

from collections.abc import Iterable, Mapping, Sequence
from dataclasses import dataclass, field
from datetime import datetime, timedelta
import hashlib
import json
import re
from typing import Any
from uuid import uuid4

from sqlalchemy import and_, func, or_, select, update
from sqlalchemy.dialects.postgresql import insert as pg_insert
from sqlalchemy.dialects.sqlite import insert as sqlite_insert
from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from app.core.custom_exception import CustomException
from app.core.enums.memory import (
    MemoryIndexOperation,
    MemoryItemOrigin,
    MemoryItemState,
    MemoryJobKind,
    MemoryJobState,
    MemoryKind,
    MemoryLearningMode,
    MemoryScopeKind,
    MemorySourceState,
    MemorySourceType,
    MemorySuppressionReason,
    ProjectMemoryMode,
)
from app.core.tenant import system_cross_tenant_scope, tenant_scope
from app.models.base import shanghai_now
from app.models.memory import MemoryEvidence, MemoryItem, MemoryJob, MemoryScope
from app.schemas.memory import MemoryEvidenceOut, MemoryItemOut, MemoryScopeOut
from app.services.memory.protocols import (
    MemoryIndexBackend,
    MemoryJobClaim,
    MemoryJobQueueBackend,
    MemoryModelResolver,
    MemoryRuntimeSettings,
    MemoryStoreBackend,
    ScopeKey,
    ScoredMemoryCandidate,
)

MEMORY_EXTRACT_WAKEUP = "memory_extract_due"
MEMORY_INDEX_WAKEUP = "memory_index_due"

DEFAULT_SCOPE_SETTINGS: Mapping[str, Any] = {
    "enabled": True,
    "learning_mode": MemoryLearningMode.SEMI_AUTO.value,
    "project_mode": ProjectMemoryMode.DEFAULT.value,
    "extraction_enabled": True,
}


@dataclass(frozen=True, slots=True)
class EvidenceRef:
    """证据来源引用。"""

    source_type: str
    source_id: str
    source_version: str | None = None
    locator: str | None = None


@dataclass(frozen=True, slots=True)
class MemoryWriteCommand:
    """强类型写入命令（人工、工具与提炼共用）。"""

    kind: str
    subject: str
    content: str
    applies_when: str | None = None
    pref_key: str | None = None
    valid_from: datetime | None = None
    valid_to: datetime | None = None
    pinned: bool = False
    operation_key: str | None = None


@dataclass(frozen=True, slots=True)
class MemoryWriteResult:
    """写入结果：生效、待审、合并或因策略跳过。"""

    item: MemoryItem | None
    outcome: str
    replayed: bool = False


def scope_setting(scope: MemoryScope | None, key: str) -> Any:
    """读取范围设置，缺省回退默认值。"""
    if scope is not None and isinstance(scope.settings, dict) and key in scope.settings:
        return scope.settings[key]
    return DEFAULT_SCOPE_SETTINGS[key]


def scope_key_of(scope: MemoryScope) -> ScopeKey:
    return ScopeKey(scope.kind, scope.subject_key, scope.agent_id)


def scope_out(scope: MemoryScope) -> MemoryScopeOut:
    kind = MemoryScopeKind(scope.kind)
    return MemoryScopeOut(
        id=int(scope.id),
        kind=kind,
        agent_id=scope.agent_id,
        project_id=scope.subject_key if kind in (MemoryScopeKind.PROJECT, MemoryScopeKind.PROJECT_AGENT) else None,
        space_id=scope.subject_key if kind == MemoryScopeKind.SPACE else None,
    )


def request_digest(cmd: MemoryWriteCommand, *, target_item_id: int | None = None) -> str:
    """幂等请求摘要。"""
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


def claim_digest(subject: str, content: str) -> str:
    """断言摘要（用于抑制墓碑匹配，忽略空白与大小写差异）。"""
    normalized = re.sub(r"\s+", "", f"{subject}|{content}").lower()
    return hashlib.sha256(normalized.encode("utf-8")).hexdigest()


def build_search_text(*parts: str | None) -> str:
    """拼接词法检索文本（与条目写入同事务同步维护）。"""
    return "\n".join(part.strip() for part in parts if part and part.strip())


def encode_embedding(vector: Sequence[float] | None) -> str | None:
    """把向量编码为 pgvector 可直接解析的紧凑 JSON 数组文本。"""
    if vector is None:
        return None
    return json.dumps([float(v) for v in vector], separators=(",", ":"))


def within_validity(item: MemoryItem, now: datetime) -> bool:
    return (item.valid_from is None or item.valid_from <= now) and (item.valid_to is None or item.valid_to > now)


def _scope_key_condition(key: ScopeKey):
    agent_cond = MemoryScope.agent_id.is_(None) if key.agent_id is None else MemoryScope.agent_id == key.agent_id
    return and_(MemoryScope.kind == key.kind, MemoryScope.subject_key == key.subject_key, agent_cond)


def _escape_like(raw: str) -> str:
    return raw.replace("\\", "\\\\").replace("%", "\\%").replace("_", "\\_")


async def load_scopes(db: AsyncSession, tenant_id: int, keys: Iterable[ScopeKey]) -> dict[ScopeKey, MemoryScope]:
    """批量加载已建立的范围行。"""
    unique = list(dict.fromkeys(keys))
    if not unique:
        return {}
    rows = (
        await db.scalars(
            select(MemoryScope).where(
                MemoryScope.tenant_id == tenant_id,
                MemoryScope.is_deleted == 0,
                or_(*(_scope_key_condition(key) for key in unique)),
            )
        )
    ).all()
    return {scope_key_of(row): row for row in rows}


async def get_or_create_scope(db: AsyncSession, tenant_id: int, key: ScopeKey, *, owner_user_id: int | None) -> MemoryScope:
    """获取或并发安全地创建范围行（部分唯一索引兜底，冲突时回读）。"""
    existing = (await load_scopes(db, tenant_id, [key])).get(key)
    if existing is not None:
        return existing
    scope = MemoryScope(
        tenant_id=tenant_id,
        kind=key.kind,
        subject_key=key.subject_key,
        agent_id=key.agent_id,
        owner_user_id=owner_user_id,
        settings={},
        policy_version=1,
        enabled_since_at=None,
    )
    try:
        async with db.begin_nested():
            db.add(scope)
            await db.flush()
    except IntegrityError:
        existing = (await load_scopes(db, tenant_id, [key])).get(key)
        if existing is None:
            raise
        return existing
    return scope


async def valid_evidence_item_ids(db: AsyncSession, tenant_id: int, item_ids: Sequence[int]) -> set[int]:
    if not item_ids:
        return set()
    rows = await db.scalars(
        select(MemoryEvidence.item_id).where(
            MemoryEvidence.tenant_id == tenant_id,
            MemoryEvidence.item_id.in_(list(item_ids)),
            MemoryEvidence.source_state == MemorySourceState.VALID.value,
            MemoryEvidence.suppressed.is_(False),
            MemoryEvidence.is_deleted == 0,
        )
    )
    return {int(i) for i in rows if i is not None}


async def verify_recallable_items(
    db: AsyncSession,
    tenant_id: int,
    allowed_scope_ids: Iterable[int],
    candidates: Sequence[ScoredMemoryCandidate],
) -> dict[int, MemoryItem]:
    """回权威表核验插件候选：租户、授权范围、active、修订号一致、有效期内且至少一条有效未抑制证据。"""
    allowed = {int(s) for s in allowed_scope_ids}
    wanted: dict[int, list[ScoredMemoryCandidate]] = {}
    for cand in candidates:
        if cand.scope_id in allowed:
            wanted.setdefault(cand.item_id, []).append(cand)
    if not wanted:
        return {}
    rows = (
        await db.scalars(
            select(MemoryItem)
            .join(
                MemoryScope,
                and_(
                    MemoryScope.tenant_id == MemoryItem.tenant_id,
                    MemoryScope.id == MemoryItem.scope_id,
                    MemoryScope.archived.is_(False),
                    MemoryScope.is_deleted == 0,
                ),
            )
            .where(
                MemoryItem.tenant_id == tenant_id,
                MemoryItem.id.in_(list(wanted)),
                MemoryItem.scope_id.in_(list(allowed)),
                MemoryItem.state == MemoryItemState.ACTIVE.value,
                MemoryItem.is_deleted == 0,
            )
        )
    ).all()
    now = shanghai_now(naive=True)
    evidence_ok = await valid_evidence_item_ids(db, tenant_id, [int(r.id) for r in rows])
    verified: dict[int, MemoryItem] = {}
    for row in rows:
        if int(row.tenant_id) != tenant_id:
            continue
        if not any(int(row.scope_id) == c.scope_id and int(row.revision) == c.revision for c in wanted[int(row.id)]):
            continue
        if not within_validity(row, now) or int(row.id) not in evidence_ok:
            continue
        verified[int(row.id)] = row
    return verified


async def load_resident_items(db: AsyncSession, tenant_id: int, scope_ids: Sequence[int]) -> list[MemoryItem]:
    if not scope_ids:
        return []
    rows = (
        await db.scalars(
            select(MemoryItem).where(
                MemoryItem.tenant_id == tenant_id,
                MemoryItem.scope_id.in_(list(scope_ids)),
                MemoryItem.state == MemoryItemState.ACTIVE.value,
                MemoryItem.pinned.is_(True),
                MemoryItem.is_deleted == 0,
            )
        )
    ).all()
    now = shanghai_now(naive=True)
    evidence_ok = await valid_evidence_item_ids(db, tenant_id, [int(r.id) for r in rows])
    return [r for r in rows if within_validity(r, now) and int(r.id) in evidence_ok]


async def list_items_in_scope(
    db: AsyncSession,
    tenant_id: int,
    scope_id: int,
    *,
    states: Sequence[str],
    kind: MemoryKind | None,
    q: str | None,
    page: int,
    page_size: int,
) -> tuple[list[MemoryItem], int]:
    """服务端 SQL 过滤（state / kind / q）与分页查询。"""
    conds: list[Any] = [
        MemoryItem.tenant_id == tenant_id,
        MemoryItem.scope_id == scope_id,
        MemoryItem.state.in_(list(states)),
        MemoryItem.is_deleted == 0,
    ]
    if kind is not None:
        conds.append(MemoryItem.kind == kind.value)
    keyword = (q or "").strip()
    if keyword:
        pattern = f"%{_escape_like(keyword)}%"
        conds.append(
            or_(
                MemoryItem.subject.ilike(pattern, escape="\\"),
                MemoryItem.content.ilike(pattern, escape="\\"),
                MemoryItem.applies_when.ilike(pattern, escape="\\"),
            )
        )
    total = int(await db.scalar(select(func.count()).select_from(MemoryItem).where(*conds)) or 0)
    rows = list(
        (
            await db.scalars(
                select(MemoryItem)
                .where(*conds)
                .order_by(MemoryItem.pinned.desc(), MemoryItem.id.desc())
                .offset((page - 1) * page_size)
                .limit(page_size)
            )
        ).all()
    )
    return rows, total


async def load_item_and_scope(db: AsyncSession, tenant_id: int, item_id: int) -> tuple[MemoryItem, MemoryScope]:
    item = await db.scalar(select(MemoryItem).where(MemoryItem.tenant_id == tenant_id, MemoryItem.id == item_id, MemoryItem.is_deleted == 0))
    if item is None:
        raise CustomException(status_code=404, error_code="NOT_FOUND", detail="记忆不存在")
    scope = await db.scalar(select(MemoryScope).where(MemoryScope.tenant_id == tenant_id, MemoryScope.id == item.scope_id))
    if scope is None or scope.archived:
        raise CustomException(status_code=404, error_code="NOT_FOUND", detail="记忆不存在")
    return item, scope


def add_evidence(db: AsyncSession, item: MemoryItem, refs: Sequence[EvidenceRef]) -> None:
    digest = claim_digest(item.subject, item.content)
    for ref in refs:
        db.add(
            MemoryEvidence(
                tenant_id=int(item.tenant_id),
                scope_id=int(item.scope_id),
                item_id=int(item.id),
                item_revision=int(item.revision),
                source_type=ref.source_type,
                source_id=str(ref.source_id)[:64],
                source_version=ref.source_version,
                locator=ref.locator,
                source_state=MemorySourceState.VALID.value,
                claim_digest=digest,
                suppressed=False,
            )
        )


async def suppress_item_evidence(db: AsyncSession, item: MemoryItem, reason: MemorySuppressionReason) -> None:
    await db.execute(
        update(MemoryEvidence)
        .where(MemoryEvidence.tenant_id == item.tenant_id, MemoryEvidence.item_id == item.id)
        .values(suppressed=True, suppression_reason=reason.value)
        .execution_options(synchronize_session=False)
    )


async def find_conflict(db: AsyncSession, scope: MemoryScope, cmd: MemoryWriteCommand) -> MemoryItem | None:
    conds = [
        MemoryItem.tenant_id == scope.tenant_id,
        MemoryItem.scope_id == scope.id,
        MemoryItem.state == MemoryItemState.ACTIVE.value,
        MemoryItem.is_deleted == 0,
    ]
    if cmd.pref_key:
        conds.append(MemoryItem.pref_key == cmd.pref_key)
    else:
        conds.extend([MemoryItem.kind == cmd.kind, func.lower(MemoryItem.subject) == cmd.subject.strip().lower()])
    return await db.scalar(select(MemoryItem).where(*conds).order_by(MemoryItem.id.desc()).limit(1))


async def serialize_items(db: AsyncSession, items: Sequence[MemoryItem], scopes: Mapping[int, MemoryScope]) -> list[MemoryItemOut]:
    """批量序列化条目、证据与可召回状态。"""
    if not items:
        return []
    tenant_id = int(items[0].tenant_id)
    ids = [int(i.id) for i in items]
    evidence_rows = (
        await db.scalars(
            select(MemoryEvidence)
            .where(MemoryEvidence.tenant_id == tenant_id, MemoryEvidence.item_id.in_(ids), MemoryEvidence.is_deleted == 0)
            .order_by(MemoryEvidence.id)
        )
    ).all()
    by_item: dict[int, list[MemoryEvidence]] = {}
    for ev in evidence_rows:
        by_item.setdefault(int(ev.item_id or 0), []).append(ev)
    now = shanghai_now(naive=True)
    out: list[MemoryItemOut] = []
    for item in items:
        evs = by_item.get(int(item.id), [])
        recallable = (
            item.state == MemoryItemState.ACTIVE.value
            and within_validity(item, now)
            and any(e.source_state == MemorySourceState.VALID.value and not e.suppressed for e in evs)
        )
        out.append(
            MemoryItemOut(
                id=int(item.id),
                scope=scope_out(scopes[int(item.scope_id)]),
                kind=MemoryKind(item.kind),
                subject=item.subject,
                content=item.content,
                applies_when=item.applies_when,
                pref_key=item.pref_key,
                valid_from=item.valid_from,
                valid_to=item.valid_to,
                revision=int(item.revision),
                state=MemoryItemState(item.state),
                pinned=bool(item.pinned),
                origin=MemoryItemOrigin(item.origin),
                target_item_id=item.target_item_id,
                expected_revision=item.expected_revision,
                proposed_by_agent_id=item.proposed_by_agent_id,
                created_by_user_id=item.created_by_user_id,
                confirmed_by_user_id=item.confirmed_by_user_id,
                confirmed_at=item.confirmed_at,
                review_note=item.review_note,
                recallable=recallable,
                sources=[
                    MemoryEvidenceOut(
                        source_type=MemorySourceType(e.source_type),
                        source_id=e.source_id,
                        source_version=e.source_version,
                        locator=e.locator,
                        source_state=MemorySourceState(e.source_state),
                    )
                    for e in evs
                    if not e.suppressed
                ],
                create_time=item.create_time,
                update_time=item.update_time,
            )
        )
    return out


def normalize_dedupe_key(dedupe_key: str) -> str:
    """规范化业务幂等去重键：超长时使用完整输入 SHA-256 摘要，禁止简单前缀截断。"""
    if len(dedupe_key) <= 191:
        return dedupe_key
    digest = hashlib.sha256(dedupe_key.encode("utf-8")).hexdigest()
    return f"{dedupe_key[:120]}:sha:{digest}"


async def enqueue_memory_job(
    db: AsyncSession,
    *,
    tenant_id: int,
    kind: MemoryJobKind,
    dedupe_key: str,
    scope_id: int | None = None,
    item_id: int | None = None,
    payload: Mapping[str, Any] | None = None,
    policy_version: int | None = None,
    due_at: datetime | None = None,
) -> bool:
    """业务写入/提炼同事务幂等入队（按租户内完整去重键永久判重），返回是否新建。"""
    normalized_key = normalize_dedupe_key(dedupe_key)
    existing = await db.scalar(select(MemoryJob.id).where(MemoryJob.tenant_id == tenant_id, MemoryJob.dedupe_key == normalized_key))
    if existing is not None:
        return False
    job = MemoryJob(
        tenant_id=tenant_id,
        kind=kind.value,
        scope_id=scope_id,
        item_id=item_id,
        payload=dict(payload or {}),
        policy_version=policy_version,
        dedupe_key=normalized_key,
        state=MemoryJobState.PENDING.value,
        attempts=0,
        due_at=due_at or shanghai_now(naive=True),
    )
    try:
        async with db.begin_nested():
            db.add(job)
            await db.flush()
    except IntegrityError:
        return False
    return True


async def enqueue_index_upsert(db: AsyncSession, item: MemoryItem, *, generation: str, dedupe_suffix: str | None = None) -> bool:
    """生效条目同事务登记异步向量回填任务。"""
    dedupe_key = f"index:{generation}:{item.id}:r{item.revision}"
    if dedupe_suffix:
        dedupe_key = f"{dedupe_key}:{dedupe_suffix}"
    return await enqueue_memory_job(
        db,
        tenant_id=int(item.tenant_id),
        kind=MemoryJobKind.INDEX,
        dedupe_key=dedupe_key,
        scope_id=int(item.scope_id),
        item_id=int(item.id),
        payload={"op": MemoryIndexOperation.UPSERT.value, "revision": int(item.revision), "generation": generation},
    )


async def invalidate_memory_sources(db: AsyncSession, *, tenant_id: int, source_type: str, source_ids: Sequence[str]) -> list[int]:
    """来源撤回或删除：同事务标记证据失效、清空受影响条目的检索文本与向量并使待审建议失效；返回受影响的生效条目 ID。"""
    ids = [str(s)[:64] for s in source_ids if s]
    if not ids:
        return []
    await db.execute(
        update(MemoryEvidence)
        .where(MemoryEvidence.tenant_id == tenant_id, MemoryEvidence.source_type == source_type, MemoryEvidence.source_id.in_(ids))
        .values(source_state=MemorySourceState.WITHDRAWN.value)
        .execution_options(synchronize_session=False)
    )
    item_ids = [
        int(i)
        for i in await db.scalars(
            select(MemoryEvidence.item_id).where(
                MemoryEvidence.tenant_id == tenant_id,
                MemoryEvidence.source_type == source_type,
                MemoryEvidence.source_id.in_(ids),
                MemoryEvidence.item_id.is_not(None),
            )
        )
        if i is not None
    ]
    if not item_ids:
        return []
    still_valid = await valid_evidence_item_ids(db, tenant_id, item_ids)
    affected = (
        await db.scalars(
            select(MemoryItem).where(
                MemoryItem.tenant_id == tenant_id,
                MemoryItem.id.in_([i for i in item_ids if i not in still_valid]),
                MemoryItem.state.in_([MemoryItemState.ACTIVE.value, MemoryItemState.PENDING_REVIEW.value]),
            )
        )
    ).all()
    active_ids: list[int] = []
    for item in affected:
        item.search_text = ""
        item.embedding = None
        item.embedding_key = None
        item.embedding_dim = None
        item.embedding_revision = None
        if item.state == MemoryItemState.PENDING_REVIEW.value:
            item.state = MemoryItemState.INVALIDATED.value
            item.revision = int(item.revision) + 1
        else:
            active_ids.append(int(item.id))
    await db.flush()
    return active_ids


async def archive_container_scopes(
    db: AsyncSession,
    *,
    tenant_id: int,
    kinds: Sequence[MemoryScopeKind],
    subject_key: str,
) -> list[int]:
    """项目或群归档/删除时立即取消对应范围可见性（单表直查 archived=False，无需后台投影删除任务）。"""
    kind_values = [k.value for k in kinds]
    if not kind_values:
        return []
    scope_ids = [
        int(sid)
        for sid in (
            await db.scalars(
                select(MemoryScope.id).where(
                    MemoryScope.tenant_id == tenant_id,
                    MemoryScope.kind.in_(kind_values),
                    MemoryScope.subject_key == subject_key,
                    MemoryScope.is_deleted == 0,
                )
            )
        ).all()
    ]
    if not scope_ids:
        return []
    await db.execute(
        update(MemoryScope)
        .where(MemoryScope.tenant_id == tenant_id, MemoryScope.id.in_(scope_ids))
        .values(archived=True)
        .execution_options(synchronize_session=False)
    )
    return scope_ids


def _stale_embedding_predicate(active_embedding_key: str | None) -> Any:
    clauses: list[Any] = [
        MemoryItem.embedding.is_(None),
        MemoryItem.embedding_revision.is_(None),
        MemoryItem.embedding_revision != MemoryItem.revision,
    ]
    if active_embedding_key:
        clauses.extend(
            [
                MemoryItem.embedding_key.is_(None),
                MemoryItem.embedding_key != active_embedding_key,
            ]
        )
    return or_(*clauses)


async def has_stale_embedding_items(
    db: AsyncSession,
    tenant_id: int,
    scope_ids: Sequence[int],
    *,
    active_embedding_key: str,
) -> bool:
    """常数级 LIMIT 1 探测授权范围内是否存在缺少向量、版本落后或模型键不匹配的生效条目。"""
    if not scope_ids or not active_embedding_key:
        return False
    hit = await db.scalar(
        select(MemoryItem.id)
        .where(
            MemoryItem.tenant_id == tenant_id,
            MemoryItem.scope_id.in_(list(scope_ids)),
            MemoryItem.state == MemoryItemState.ACTIVE.value,
            MemoryItem.is_deleted == 0,
            _stale_embedding_predicate(active_embedding_key),
        )
        .limit(1)
    )
    return hit is not None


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
    """按主键游标为缺失/过期/模型变更的生效条目登记有界异步向量回填任务，返回 (入队数, 下一游标, 是否有更多)。"""
    limit = max(1, int(max_items))
    if scope_ids is not None and len(scope_ids) == 0:
        return 0, int(after_item_id), False
    conds: list[Any] = [
        MemoryItem.tenant_id == tenant_id,
        MemoryItem.state == MemoryItemState.ACTIVE.value,
        MemoryItem.is_deleted == 0,
        MemoryItem.id > int(after_item_id),
        _stale_embedding_predicate(active_embedding_key),
    ]
    if scope_ids is not None:
        conds.append(MemoryItem.scope_id.in_(list(scope_ids)))
    rows = list(
        (
            await db.execute(
                select(MemoryItem.id, MemoryItem.scope_id, MemoryItem.revision)
                .where(*conds)
                .order_by(MemoryItem.id.asc())
                .limit(limit + 1)
            )
        ).all()
    )
    has_more = len(rows) > limit
    if has_more:
        rows = rows[:limit]
    now = shanghai_now(naive=True)
    candidates: list[tuple[str, dict[str, Any]]] = []
    next_cursor = int(after_item_id)
    for item_id, scope_id, revision in rows:
        iid = int(item_id)
        next_cursor = max(next_cursor, iid)
        payload: dict[str, Any] = {
            "op": MemoryIndexOperation.UPSERT.value,
            "revision": int(revision),
            "generation": generation,
        }
        dedupe_key = f"index:{generation}:{iid}:r{int(revision)}"
        if active_embedding_key:
            payload["expected_embedding_key"] = active_embedding_key
            dedupe_key = f"{dedupe_key}:emb:{active_embedding_key}"
        norm_key = normalize_dedupe_key(dedupe_key)
        candidates.append(
            (
                norm_key,
                {
                    "tenant_id": tenant_id,
                    "kind": MemoryJobKind.INDEX.value,
                    "scope_id": int(scope_id),
                    "item_id": iid,
                    "payload": payload,
                    "policy_version": None,
                    "dedupe_key": norm_key,
                    "state": MemoryJobState.PENDING.value,
                    "attempts": 0,
                    "due_at": now,
                    "create_time": now,
                    "update_time": now,
                    "is_deleted": 0,
                    "status": 1,
                },
            )
        )
    if not candidates:
        return 0, next_cursor, has_more
    existing_keys = set(
        (
            await db.scalars(
                select(MemoryJob.dedupe_key).where(
                    MemoryJob.tenant_id == tenant_id,
                    MemoryJob.dedupe_key.in_([k for k, _row in candidates]),
                )
            )
        ).all()
    )
    new_rows = [row for k, row in candidates if k not in existing_keys]
    if not new_rows:
        return 0, next_cursor, has_more
    insert_fn = pg_insert if db.get_bind().dialect.name == "postgresql" else sqlite_insert
    res = await db.execute(
        insert_fn(MemoryJob)
        .values(new_rows)
        .on_conflict_do_nothing(index_elements=["tenant_id", "dedupe_key"])
    )
    return int(res.rowcount or 0), next_cursor, has_more


class PgMemoryStore:
    """PostgreSQL / SQLAlchemy 记忆权威存储实现。"""

    async def load_scopes(self, db: AsyncSession, tenant_id: int, keys: Iterable[ScopeKey]) -> dict[ScopeKey, MemoryScope]:
        return await load_scopes(db, tenant_id, keys)

    async def get_or_create_scope(self, db: AsyncSession, tenant_id: int, key: ScopeKey, *, owner_user_id: int | None) -> MemoryScope:
        return await get_or_create_scope(db, tenant_id, key, owner_user_id=owner_user_id)

    async def list_items_in_scope(
        self,
        db: AsyncSession,
        tenant_id: int,
        scope_id: int,
        *,
        states: Sequence[str],
        kind: MemoryKind | None,
        q: str | None,
        page: int,
        page_size: int,
    ) -> tuple[list[MemoryItem], int]:
        return await list_items_in_scope(
            db,
            tenant_id,
            scope_id,
            states=states,
            kind=kind,
            q=q,
            page=page,
            page_size=page_size,
        )

    async def verify_recallable_items(
        self,
        db: AsyncSession,
        tenant_id: int,
        allowed_scope_ids: Iterable[int],
        candidates: Sequence[ScoredMemoryCandidate],
    ) -> dict[int, MemoryItem]:
        return await verify_recallable_items(db, tenant_id, allowed_scope_ids, candidates)

    async def load_resident_items(self, db: AsyncSession, tenant_id: int, scope_ids: Sequence[int]) -> list[MemoryItem]:
        return await load_resident_items(db, tenant_id, scope_ids)

    async def archive_container_scopes(
        self,
        db: AsyncSession,
        *,
        tenant_id: int,
        kinds: Sequence[MemoryScopeKind],
        subject_key: str,
    ) -> list[int]:
        return await archive_container_scopes(db, tenant_id=tenant_id, kinds=kinds, subject_key=subject_key)


class PgMemoryJobQueue:
    """PostgreSQL / SQLAlchemy 记忆后台任务队列实现（短事务 SKIP LOCKED + 同租户微批认领）。"""

    def __init__(self, sessions: async_sessionmaker[AsyncSession]) -> None:
        self._sessions = sessions

    async def enqueue_job(
        self,
        db: AsyncSession,
        *,
        tenant_id: int,
        kind: MemoryJobKind,
        dedupe_key: str,
        scope_id: int | None = None,
        item_id: int | None = None,
        payload: Mapping[str, Any] | None = None,
        policy_version: int | None = None,
        due_at: datetime | None = None,
    ) -> bool:
        return await enqueue_memory_job(
            db,
            tenant_id=tenant_id,
            kind=kind,
            dedupe_key=dedupe_key,
            scope_id=scope_id,
            item_id=item_id,
            payload=payload,
            policy_version=policy_version,
            due_at=due_at,
        )

    async def _claim_due_jobs(
        self,
        db: AsyncSession,
        kind: MemoryJobKind,
        *,
        tenant_id: int | None,
        limit: int,
        lease_seconds: int,
        max_attempts: int,
    ) -> list[MemoryJobClaim]:
        now = shanghai_now(naive=True)
        due = or_(
            and_(MemoryJob.state == MemoryJobState.PENDING.value, MemoryJob.due_at <= now),
            and_(MemoryJob.state == MemoryJobState.CLAIMED.value, MemoryJob.lease_expires_at <= now),
        )
        conds: list[Any] = [
            MemoryJob.kind == kind.value,
            MemoryJob.state.in_((MemoryJobState.PENDING.value, MemoryJobState.CLAIMED.value)),
            due,
        ]
        if tenant_id is not None:
            conds.append(MemoryJob.tenant_id == tenant_id)
        rows = (
            await db.execute(
                select(MemoryJob.id, MemoryJob.tenant_id, MemoryJob.attempts, MemoryJob.lease_token)
                .where(*conds)
                .order_by(MemoryJob.due_at, MemoryJob.id)
                .limit(limit + max(1, max_attempts))
                .with_for_update(skip_locked=True)
            )
        ).all()
        claimed_list: list[MemoryJobClaim] = []
        for job_id, row_tenant_id, attempts, old_token in rows:
            if len(claimed_list) >= limit:
                break
            if int(attempts) >= max_attempts:
                await db.execute(
                    update(MemoryJob)
                    .where(MemoryJob.id == job_id, MemoryJob.attempts == attempts)
                    .values(state=MemoryJobState.FAILED.value, lease_token=None, lease_expires_at=None, last_error="max_attempts_exceeded")
                    .execution_options(synchronize_session=False)
                )
                continue
            token = str(uuid4())
            token_cond = MemoryJob.lease_token.is_(None) if old_token is None else MemoryJob.lease_token == old_token
            res = await db.execute(
                update(MemoryJob)
                .where(MemoryJob.id == job_id, MemoryJob.attempts == attempts, token_cond, due)
                .values(
                    state=MemoryJobState.CLAIMED.value,
                    lease_token=token,
                    lease_expires_at=now + timedelta(seconds=lease_seconds),
                    attempts=MemoryJob.attempts + 1,
                )
                .execution_options(synchronize_session=False)
            )
            if res.rowcount == 1:
                claimed_list.append(
                    MemoryJobClaim(
                        job_id=int(job_id),
                        tenant_id=int(row_tenant_id),
                        kind=kind.value,
                        lease_token=token,
                        attempts=int(attempts) + 1,
                    )
                )
        return claimed_list

    async def claim_job(
        self,
        kind: MemoryJobKind,
        worker_id: str,
        *,
        lease_seconds: int,
        max_attempts: int,
    ) -> MemoryJobClaim | None:
        del worker_id
        with system_cross_tenant_scope(f"claim_memory_{kind.value}_job"):
            async with self._sessions.begin() as db:
                claimed = await self._claim_due_jobs(db, kind, tenant_id=None, limit=1, lease_seconds=lease_seconds, max_attempts=max_attempts)
                return claimed[0] if claimed else None

    async def claim_job_batch(
        self,
        kind: MemoryJobKind,
        worker_id: str,
        *,
        tenant_id: int,
        limit: int,
        lease_seconds: int,
        max_attempts: int,
    ) -> list[MemoryJobClaim]:
        del worker_id
        if limit <= 0:
            return []
        with tenant_scope(tenant_id):
            async with self._sessions.begin() as db:
                return await self._claim_due_jobs(db, kind, tenant_id=tenant_id, limit=limit, lease_seconds=lease_seconds, max_attempts=max_attempts)

    async def load_claimed_job(self, db: AsyncSession, claim: MemoryJobClaim) -> MemoryJob | None:
        return await db.scalar(
            select(MemoryJob).where(
                MemoryJob.tenant_id == claim.tenant_id,
                MemoryJob.id == claim.job_id,
                MemoryJob.state == MemoryJobState.CLAIMED.value,
                MemoryJob.lease_token == claim.lease_token,
            )
        )

    async def settle_job(
        self,
        db: AsyncSession,
        claim: MemoryJobClaim,
        state: MemoryJobState,
        *,
        error: str | None = None,
        retry_at: datetime | None = None,
    ) -> bool:
        values: dict[str, Any] = {"state": state.value, "lease_token": None, "lease_expires_at": None, "last_error": error}
        if retry_at is not None:
            values["due_at"] = retry_at
        result = await db.execute(
            update(MemoryJob)
            .where(MemoryJob.tenant_id == claim.tenant_id, MemoryJob.id == claim.job_id, MemoryJob.lease_token == claim.lease_token)
            .values(**values)
            .execution_options(synchronize_session=False)
        )
        return result.rowcount == 1


@dataclass(frozen=True, slots=True)
class MemoryDeps:
    """记忆内核依赖：会话工厂、可替换检索插件、模型解析器、存储与任务队列后端与运行参数。"""

    sessions: async_sessionmaker[AsyncSession]
    index: MemoryIndexBackend
    model_resolver: MemoryModelResolver
    settings: MemoryRuntimeSettings = field(default_factory=MemoryRuntimeSettings)
    store: MemoryStoreBackend | None = None
    job_queue: MemoryJobQueueBackend | None = None

    @property
    def store_backend(self) -> MemoryStoreBackend:
        return self.store if self.store is not None else PgMemoryStore()

    @property
    def queue_backend(self) -> MemoryJobQueueBackend:
        return self.job_queue if self.job_queue is not None else PgMemoryJobQueue(self.sessions)
