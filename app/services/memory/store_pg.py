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

from sqlalchemy import and_, exists, func, insert, or_, select, update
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
from app.models.memory import MemoryEvidence, MemoryItem, MemoryJob, MemoryProjection, MemoryScope
from app.schemas.memory import MemoryEvidenceOut, MemoryItemOut, MemoryScopeOut
from app.services.memory.protocols import (
    MemoryIndexBackend,
    MemoryJobClaim,
    MemoryJobQueueBackend,
    MemoryModelResolver,
    MemoryRuntimeSettings,
    MemoryStoreBackend,
    ProjectionDeleteSpec,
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


def repair_target_digest(
    *,
    tenant_id: int,
    op: str,
    generation: str,
    scope_id: int | None,
    item_id: int | None,
    revision: int | None,
    embedding_key: str | None,
) -> str:
    """对修复目标完整元组计算稳定 SHA-256 摘要（无截断碰撞）。"""
    raw = json.dumps(
        [tenant_id, op, generation, scope_id, item_id, revision, embedding_key],
        ensure_ascii=False,
        separators=(",", ":"),
    )
    return hashlib.sha256(raw.encode("utf-8")).hexdigest()


@dataclass(frozen=True, slots=True)
class ProjectionDriftCandidate:
    """单条待修复记忆投影偏差条目。"""

    item_id: int
    scope_id: int
    revision: int
    reason: str


@dataclass(frozen=True, slots=True)
class OrphanProjectionCandidate:
    """单条多余孤儿投影条目（源已失效/删除/归档）。"""

    projection_id: int
    scope_id: int
    item_id: int
    index_generation: str


@dataclass(frozen=True, slots=True)
class ProjectionDriftReport:
    """记忆投影对账偏差统计与有界游标推进结果。"""

    missing_count: int = 0
    stale_count: int = 0
    embedding_mismatch_count: int = 0
    null_vector_count: int = 0
    orphan_count: int = 0
    enqueued_upserts: int = 0
    enqueued_deletes: int = 0
    coalesced_in_flight: int = 0
    next_item_cursor: int = 0
    next_projection_cursor: int = 0
    has_more_items: bool = False
    has_more_projections: bool = False

    @property
    def total_drift(self) -> int:
        return self.missing_count + self.stale_count + self.embedding_mismatch_count + self.null_vector_count + self.orphan_count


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
    """生效条目同事务登记投影任务。"""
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


async def enqueue_index_delete(db: AsyncSession, item: MemoryItem) -> bool:
    """遗忘或失效条目同事务登记全部索引代的删除任务。"""
    return await enqueue_memory_job(
        db,
        tenant_id=int(item.tenant_id),
        kind=MemoryJobKind.INDEX,
        dedupe_key=f"index:delete:{item.id}:r{item.revision}",
        scope_id=int(item.scope_id),
        item_id=int(item.id),
        payload={"op": MemoryIndexOperation.DELETE.value, "revision": int(item.revision), "scope_id": int(item.scope_id)},
    )


async def enqueue_scope_index_delete(db: AsyncSession, *, tenant_id: int, scope_id: int) -> bool:
    """范围归档时同事务登记整范围派生索引清理任务。"""
    return await enqueue_memory_job(
        db,
        tenant_id=tenant_id,
        kind=MemoryJobKind.INDEX,
        dedupe_key=f"index:delete_scope:{scope_id}",
        scope_id=scope_id,
        item_id=None,
        payload={"op": MemoryIndexOperation.DELETE.value, "scope_id": scope_id},
    )


async def invalidate_memory_sources(db: AsyncSession, *, tenant_id: int, source_type: str, source_ids: Sequence[str]) -> list[int]:
    """来源撤回或删除：同事务标记证据失效、待审建议失效并登记索引删除；返回受影响的生效条目 ID。"""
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
        if item.state == MemoryItemState.PENDING_REVIEW.value:
            item.state = MemoryItemState.INVALIDATED.value
            item.revision = int(item.revision) + 1
        else:
            active_ids.append(int(item.id))
            await enqueue_index_delete(db, item)
    await db.flush()
    return active_ids


async def archive_container_scopes(
    db: AsyncSession,
    *,
    tenant_id: int,
    kinds: Sequence[MemoryScopeKind],
    subject_key: str,
    index: MemoryIndexBackend | None = None,
) -> list[int]:
    """项目或群归档/删除时立即取消对应范围可见性，并联动清理索引后端中该范围的派生投影。"""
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
    for sid in scope_ids:
        if index is not None:
            await index.delete_projections(ProjectionDeleteSpec(tenant_id=tenant_id, scope_id=sid))
        else:
            await enqueue_scope_index_delete(db, tenant_id=tenant_id, scope_id=sid)
    return scope_ids


def _source_drift_predicate(
    active_embedding_key: str | None,
    *,
    check_pg_vector: bool = False,
) -> Any:
    drift_clauses: list[Any] = [
        MemoryProjection.id.is_(None),
        MemoryProjection.revision != MemoryItem.revision,
        MemoryProjection.scope_id != MemoryItem.scope_id,
    ]
    if active_embedding_key:
        drift_clauses.extend(
            [
                MemoryProjection.embedding_key.is_(None),
                MemoryProjection.embedding_json.is_(None),
                MemoryProjection.embedding_key != active_embedding_key,
            ]
        )
        if check_pg_vector:
            drift_clauses.append(MemoryProjection.embedding.is_(None))
    return or_(*drift_clauses)


async def find_projection_drift_chunk(
    db: AsyncSession,
    tenant_id: int,
    *,
    index_generation: str,
    active_embedding_key: str | None = None,
    scope_ids: Sequence[int] | None = None,
    after_item_id: int = 0,
    after_projection_id: int = 0,
    chunk_size: int = 100,
    scan_items: bool = True,
    scan_projections: bool = True,
) -> tuple[list[ProjectionDriftCandidate], list[OrphanProjectionCandidate], ProjectionDriftReport]:
    """从可索引源条目出发左连接投影（并反向检查多余/证据已撤回投影），按稳定主键分段发现全部偏差。"""
    limit = max(1, min(int(chunk_size), 500))
    scope_filter = [int(s) for s in scope_ids] if scope_ids is not None else None
    if scope_filter is not None and not scope_filter:
        return [], [], ProjectionDriftReport()

    upserts: list[ProjectionDriftCandidate] = []
    missing_count = stale_count = mismatch_count = null_vec_count = 0
    next_item_cursor = int(after_item_id)
    has_more_items = False

    if scan_items:
        bind = db.get_bind()
        is_pg = bool(bind is not None and bind.dialect.name == "postgresql")
        src_conds: list[Any] = [
            MemoryItem.tenant_id == tenant_id,
            MemoryItem.state == MemoryItemState.ACTIVE.value,
            MemoryItem.is_deleted == 0,
            MemoryItem.id > int(after_item_id),
        ]
        if scope_filter is not None:
            src_conds.append(MemoryItem.scope_id.in_(scope_filter))

        src_stmt = (
            select(
                MemoryItem.id,
                MemoryItem.scope_id,
                MemoryItem.revision,
                MemoryProjection.id.label("proj_id"),
                MemoryProjection.scope_id.label("proj_scope_id"),
                MemoryProjection.revision.label("proj_revision"),
                MemoryProjection.embedding_key.label("proj_embedding_key"),
                MemoryProjection.embedding_json.label("proj_embedding_json"),
                MemoryProjection.embedding.is_(None).label("proj_vec_is_null"),
            )
            .join(
                MemoryScope,
                and_(
                    MemoryScope.tenant_id == MemoryItem.tenant_id,
                    MemoryScope.id == MemoryItem.scope_id,
                    MemoryScope.archived.is_(False),
                    MemoryScope.is_deleted == 0,
                ),
            )
            .outerjoin(
                MemoryProjection,
                and_(
                    MemoryProjection.tenant_id == MemoryItem.tenant_id,
                    MemoryProjection.item_id == MemoryItem.id,
                    MemoryProjection.index_generation == index_generation,
                    MemoryProjection.is_deleted == 0,
                ),
            )
            .where(*src_conds, _source_drift_predicate(active_embedding_key, check_pg_vector=is_pg))
            .order_by(MemoryItem.id.asc())
            .limit(limit + 1)
        )
        src_rows = list((await db.execute(src_stmt)).all())
        has_more_items = len(src_rows) > limit
        if has_more_items:
            src_rows = src_rows[:limit]

        evidence_ok = await valid_evidence_item_ids(db, tenant_id, [int(r.id) for r in src_rows]) if src_rows else set()
        for row in src_rows:
            iid = int(row.id)
            next_item_cursor = max(next_item_cursor, iid)
            if iid not in evidence_ok:
                continue
            if row.proj_id is None:
                reason = "missing"
                missing_count += 1
            elif int(row.proj_revision) != int(row.revision) or int(row.proj_scope_id) != int(row.scope_id):
                reason = "stale_revision"
                stale_count += 1
            elif active_embedding_key and (
                row.proj_embedding_key is None
                or row.proj_embedding_json is None
                or (is_pg and bool(row.proj_vec_is_null))
            ):
                reason = "null_vector"
                null_vec_count += 1
            else:
                reason = "embedding_mismatch"
                mismatch_count += 1
            upserts.append(
                ProjectionDriftCandidate(
                    item_id=iid,
                    scope_id=int(row.scope_id),
                    revision=int(row.revision),
                    reason=reason,
                )
            )

    orphans: list[OrphanProjectionCandidate] = []
    next_projection_cursor = int(after_projection_id)
    has_more_projections = False

    if scan_projections:
        orphan_conds: list[Any] = [
            MemoryProjection.tenant_id == tenant_id,
            MemoryProjection.index_generation == index_generation,
            MemoryProjection.is_deleted == 0,
            MemoryProjection.id > int(after_projection_id),
        ]
        if scope_filter is not None:
            orphan_conds.append(MemoryProjection.scope_id.in_(scope_filter))
        has_valid_evidence = exists(
            select(1).where(
                MemoryEvidence.tenant_id == MemoryProjection.tenant_id,
                MemoryEvidence.item_id == MemoryProjection.item_id,
                MemoryEvidence.source_state == MemorySourceState.VALID.value,
                MemoryEvidence.suppressed.is_(False),
                MemoryEvidence.is_deleted == 0,
            )
        )
        orphan_stmt = (
            select(
                MemoryProjection.id,
                MemoryProjection.scope_id,
                MemoryProjection.item_id,
                MemoryProjection.index_generation,
            )
            .outerjoin(
                MemoryItem,
                and_(
                    MemoryItem.tenant_id == MemoryProjection.tenant_id,
                    MemoryItem.id == MemoryProjection.item_id,
                ),
            )
            .outerjoin(
                MemoryScope,
                and_(
                    MemoryScope.tenant_id == MemoryProjection.tenant_id,
                    MemoryScope.id == MemoryProjection.scope_id,
                ),
            )
            .where(
                *orphan_conds,
                or_(
                    MemoryItem.id.is_(None),
                    MemoryItem.is_deleted != 0,
                    MemoryItem.state != MemoryItemState.ACTIVE.value,
                    MemoryScope.id.is_(None),
                    MemoryScope.is_deleted != 0,
                    MemoryScope.archived.is_(True),
                    ~has_valid_evidence,
                ),
            )
            .order_by(MemoryProjection.id.asc())
            .limit(limit + 1)
        )
        orphan_rows = list((await db.execute(orphan_stmt)).all())
        has_more_projections = len(orphan_rows) > limit
        if has_more_projections:
            orphan_rows = orphan_rows[:limit]
        for row in orphan_rows:
            pid = int(row.id)
            next_projection_cursor = max(next_projection_cursor, pid)
            orphans.append(
                OrphanProjectionCandidate(
                    projection_id=pid,
                    scope_id=int(row.scope_id),
                    item_id=int(row.item_id),
                    index_generation=str(row.index_generation),
                )
            )

    report = ProjectionDriftReport(
        missing_count=missing_count,
        stale_count=stale_count,
        embedding_mismatch_count=mismatch_count,
        null_vector_count=null_vec_count,
        orphan_count=len(orphans),
        next_item_cursor=next_item_cursor,
        next_projection_cursor=next_projection_cursor,
        has_more_items=has_more_items,
        has_more_projections=has_more_projections,
    )
    return upserts, orphans, report


async def enqueue_projection_repair_jobs(
    db: AsyncSession,
    *,
    tenant_id: int,
    index_generation: str,
    upsert_items: Sequence[ProjectionDriftCandidate] = (),
    orphan_projections: Sequence[OrphanProjectionCandidate] = (),
    active_embedding_key: str | None = None,
) -> tuple[int, int, int]:
    """批量查在途修复集合并合并同目标在途任务，保留已结束审计记录，支持 A -> B -> A 反复修复。"""
    target_item_ids = sorted(
        {*(c.item_id for c in upsert_items), *(o.item_id for o in orphan_projections)}
    )
    if not target_item_ids:
        return 0, 0, 0

    in_flight_rows = (
        await db.execute(
            select(MemoryJob.item_id, MemoryJob.scope_id, MemoryJob.payload).where(
                MemoryJob.tenant_id == tenant_id,
                MemoryJob.kind == MemoryJobKind.INDEX.value,
                MemoryJob.state.in_((MemoryJobState.PENDING.value, MemoryJobState.CLAIMED.value)),
                MemoryJob.item_id.in_(target_item_ids),
            )
        )
    ).all()

    in_flight_targets: set[str] = set()
    for row_item_id, row_scope_id, row_payload in in_flight_rows:
        payload = row_payload if isinstance(row_payload, Mapping) else {}
        existing_digest = payload.get("repair_target")
        if isinstance(existing_digest, str) and existing_digest:
            in_flight_targets.add(existing_digest)
        else:
            op = str(payload.get("op") or MemoryIndexOperation.UPSERT.value)
            gen = str(payload.get("generation") or index_generation)
            rev = int(payload["revision"]) if payload.get("revision") is not None else None
            ek = str(payload["expected_embedding_key"]) if payload.get("expected_embedding_key") else None
            sid = int(payload["scope_id"]) if payload.get("scope_id") is not None else (int(row_scope_id) if row_scope_id is not None else None)
            in_flight_targets.add(
                repair_target_digest(
                    tenant_id=tenant_id,
                    op=op,
                    generation=gen,
                    scope_id=sid,
                    item_id=int(row_item_id) if row_item_id is not None else None,
                    revision=rev,
                    embedding_key=ek,
                )
            )

    now = shanghai_now(naive=True)
    new_job_rows: list[dict[str, Any]] = []
    upserts_enqueued = 0
    deletes_enqueued = 0
    coalesced = 0

    for cand in upsert_items:
        target = repair_target_digest(
            tenant_id=tenant_id,
            op=MemoryIndexOperation.UPSERT.value,
            generation=index_generation,
            scope_id=cand.scope_id,
            item_id=cand.item_id,
            revision=cand.revision,
            embedding_key=active_embedding_key,
        )
        if target in in_flight_targets:
            coalesced += 1
            continue
        in_flight_targets.add(target)
        payload: dict[str, Any] = {
            "op": MemoryIndexOperation.UPSERT.value,
            "revision": cand.revision,
            "generation": index_generation,
            "scope_id": cand.scope_id,
            "repair_target": target,
            "repair_reason": cand.reason,
        }
        if active_embedding_key is not None:
            payload["expected_embedding_key"] = active_embedding_key
        new_job_rows.append(
            {
                "tenant_id": tenant_id,
                "kind": MemoryJobKind.INDEX.value,
                "scope_id": cand.scope_id,
                "item_id": cand.item_id,
                "payload": payload,
                "dedupe_key": f"repair:u:{target[:32]}:{uuid4().hex[:12]}",
                "state": MemoryJobState.PENDING.value,
                "attempts": 0,
                "due_at": now,
                "create_time": now,
                "update_time": now,
                "is_deleted": 0,
                "status": 1,
            }
        )
        upserts_enqueued += 1

    for orphan in orphan_projections:
        target = repair_target_digest(
            tenant_id=tenant_id,
            op=MemoryIndexOperation.DELETE.value,
            generation=orphan.index_generation,
            scope_id=orphan.scope_id,
            item_id=orphan.item_id,
            revision=None,
            embedding_key=None,
        )
        if target in in_flight_targets:
            coalesced += 1
            continue
        in_flight_targets.add(target)
        new_job_rows.append(
            {
                "tenant_id": tenant_id,
                "kind": MemoryJobKind.INDEX.value,
                "scope_id": orphan.scope_id,
                "item_id": orphan.item_id,
                "payload": {
                    "op": MemoryIndexOperation.DELETE.value,
                    "generation": orphan.index_generation,
                    "scope_id": orphan.scope_id,
                    "repair_target": target,
                    "repair_reason": "orphan_projection",
                },
                "dedupe_key": f"repair:d:{target[:32]}:{uuid4().hex[:12]}",
                "state": MemoryJobState.PENDING.value,
                "attempts": 0,
                "due_at": now,
                "create_time": now,
                "update_time": now,
                "is_deleted": 0,
                "status": 1,
            }
        )
        deletes_enqueued += 1

    if new_job_rows:
        await db.execute(insert(MemoryJob), new_job_rows)
        await db.flush()
    return upserts_enqueued, deletes_enqueued, coalesced


async def has_embedding_key_mismatch(
    db: AsyncSession,
    tenant_id: int,
    scope_ids: Sequence[int],
    *,
    index_generation: str,
    active_embedding_key: str,
) -> bool:
    """从可索引源条目左连接投影探测缺行、版本落后、空向量或模型不匹配（单条 LIMIT 1 常数开销）。"""
    if not scope_ids or not active_embedding_key:
        return False
    hit = await db.scalar(
        select(MemoryItem.id)
        .join(
            MemoryScope,
            and_(
                MemoryScope.tenant_id == MemoryItem.tenant_id,
                MemoryScope.id == MemoryItem.scope_id,
                MemoryScope.archived.is_(False),
                MemoryScope.is_deleted == 0,
            ),
        )
        .outerjoin(
            MemoryProjection,
            and_(
                MemoryProjection.tenant_id == MemoryItem.tenant_id,
                MemoryProjection.item_id == MemoryItem.id,
                MemoryProjection.index_generation == index_generation,
                MemoryProjection.is_deleted == 0,
            ),
        )
        .where(
            MemoryItem.tenant_id == tenant_id,
            MemoryItem.scope_id.in_(list(scope_ids)),
            MemoryItem.state == MemoryItemState.ACTIVE.value,
            MemoryItem.is_deleted == 0,
            _source_drift_predicate(active_embedding_key),
        )
        .limit(1)
    )
    return hit is not None


async def enqueue_embedding_key_rebuilds(
    db: AsyncSession,
    tenant_id: int,
    scope_ids: Sequence[int],
    *,
    index_generation: str,
    active_embedding_key: str,
    max_items: int = 16,
) -> int:
    """在线召回有界修复提示：按稳定主键上限批量探测缺失/漂移条目并合并在途任务（SQL 次数常数级）。"""
    if not scope_ids or not active_embedding_key:
        return 0
    upserts, orphans, _report = await find_projection_drift_chunk(
        db,
        tenant_id,
        index_generation=index_generation,
        active_embedding_key=active_embedding_key,
        scope_ids=scope_ids,
        chunk_size=max(1, int(max_items)),
    )
    enq_upserts, enq_deletes, _coalesced = await enqueue_projection_repair_jobs(
        db,
        tenant_id=tenant_id,
        index_generation=index_generation,
        upsert_items=upserts,
        orphan_projections=orphans,
        active_embedding_key=active_embedding_key,
    )
    return enq_upserts + enq_deletes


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
        index: MemoryIndexBackend | None = None,
    ) -> list[int]:
        return await archive_container_scopes(db, tenant_id=tenant_id, kinds=kinds, subject_key=subject_key, index=index)

    async def has_embedding_key_mismatch(
        self,
        db: AsyncSession,
        tenant_id: int,
        scope_ids: Sequence[int],
        *,
        index_generation: str,
        active_embedding_key: str,
    ) -> bool:
        return await has_embedding_key_mismatch(
            db,
            tenant_id,
            scope_ids,
            index_generation=index_generation,
            active_embedding_key=active_embedding_key,
        )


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
                now = shanghai_now(naive=True)
                due = or_(
                    and_(MemoryJob.state == MemoryJobState.PENDING.value, MemoryJob.due_at <= now),
                    and_(MemoryJob.state == MemoryJobState.CLAIMED.value, MemoryJob.lease_expires_at <= now),
                )
                rows = (
                    await db.execute(
                        select(MemoryJob.id, MemoryJob.tenant_id, MemoryJob.attempts, MemoryJob.lease_token)
                        .where(
                            MemoryJob.kind == kind.value,
                            MemoryJob.state.in_((MemoryJobState.PENDING.value, MemoryJobState.CLAIMED.value)),
                            due,
                        )
                        .order_by(MemoryJob.due_at, MemoryJob.id)
                        .limit(max(1, max_attempts))
                        .with_for_update(skip_locked=True)
                    )
                ).all()
                for job_id, tenant_id, attempts, old_token in rows:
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
                    claimed = await db.execute(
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
                    if claimed.rowcount == 1:
                        return MemoryJobClaim(job_id=int(job_id), tenant_id=int(tenant_id), kind=kind.value, lease_token=token, attempts=int(attempts) + 1)
        return None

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
        claimed_list: list[MemoryJobClaim] = []
        with tenant_scope(tenant_id):
            async with self._sessions.begin() as db:
                now = shanghai_now(naive=True)
                due = or_(
                    and_(MemoryJob.state == MemoryJobState.PENDING.value, MemoryJob.due_at <= now),
                    and_(MemoryJob.state == MemoryJobState.CLAIMED.value, MemoryJob.lease_expires_at <= now),
                )
                rows = (
                    await db.execute(
                        select(MemoryJob.id, MemoryJob.attempts, MemoryJob.lease_token)
                        .where(
                            MemoryJob.tenant_id == tenant_id,
                            MemoryJob.kind == kind.value,
                            MemoryJob.state.in_((MemoryJobState.PENDING.value, MemoryJobState.CLAIMED.value)),
                            due,
                        )
                        .order_by(MemoryJob.due_at, MemoryJob.id)
                        .limit(limit + max(1, max_attempts))
                        .with_for_update(skip_locked=True)
                    )
                ).all()
                for job_id, attempts, old_token in rows:
                    if len(claimed_list) >= limit:
                        break
                    if int(attempts) >= max_attempts:
                        await db.execute(
                            update(MemoryJob)
                            .where(MemoryJob.tenant_id == tenant_id, MemoryJob.id == job_id, MemoryJob.attempts == attempts)
                            .values(state=MemoryJobState.FAILED.value, lease_token=None, lease_expires_at=None, last_error="max_attempts_exceeded")
                            .execution_options(synchronize_session=False)
                        )
                        continue
                    token = str(uuid4())
                    token_cond = MemoryJob.lease_token.is_(None) if old_token is None else MemoryJob.lease_token == old_token
                    res = await db.execute(
                        update(MemoryJob)
                        .where(MemoryJob.tenant_id == tenant_id, MemoryJob.id == job_id, MemoryJob.attempts == attempts, token_cond, due)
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
                            MemoryJobClaim(job_id=int(job_id), tenant_id=tenant_id, kind=kind.value, lease_token=token, attempts=int(attempts) + 1)
                        )
        return claimed_list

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
