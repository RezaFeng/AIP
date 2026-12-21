# -*- coding: utf-8 -*-
"""记忆域后台作业执行器：提炼执行（含 enabled_since_at 水位过滤）与同租户微批向量化索引。"""

from __future__ import annotations

import asyncio
from collections.abc import Awaitable, Callable, Mapping, Sequence
from dataclasses import replace
from datetime import datetime, timedelta
from typing import Any
from zoneinfo import ZoneInfo

from loguru import logger
from sqlalchemy import exists, select, update
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.enums.common import MessageRole
from app.core.registry import PluginRegistry
from app.core.enums.memory import (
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
)
from app.core.tenant import tenant_scope
from app.models.base import shanghai_now
from app.models.memory import MemoryEvidence, MemoryItem, MemoryJob, MemoryScope
from app.models.run import AgentRun, AgentRunMessage
from app.services.memory.policy import resolve_run_access_plan, write_memory
from app.services.memory.protocols import (
    ExistingMemoryBrief,
    ExtractionSourceBatch,
    ExtractionSourceSnippet,
    MemoryJobClaim,
    MemoryProposalDraft,
    MemoryRuntimeSettings,
    ScopeKey,
    iter_shadow_memory_extractors,
)
from app.services.memory.recall import resolve_models
from app.services.memory.store_pg import (
    MEMORY_INDEX_WAKEUP,
    EvidenceRef,
    MemoryDeps,
    MemoryWriteCommand,
    MemoryWriteResult,
    build_search_text,
    claim_digest,
    encode_embedding,
    enqueue_memory_job,
    enqueue_stale_embeddings,
    get_or_create_scope,
    scope_setting,
)
from app.services.runtime.streaming.bus import notify_worker_wakeup

_SHANGHAI_TZ = ZoneInfo("Asia/Shanghai")

MemorySourceLoader = Callable[[AsyncSession, Sequence[Mapping[str, Any]]], Awaitable[list[ExtractionSourceSnippet]]]
_SOURCE_LOADERS: PluginRegistry[str, MemorySourceLoader] = PluginRegistry("memory.jobs.source_loaders")


def register_memory_source_loader(source_type: str, loader: MemorySourceLoader) -> None:
    """由来源所属领域注册窄接口：按强类型引用加载仍有效的人类来源片段（撤回或删除的来源不返回）。"""
    _SOURCE_LOADERS.register(source_type, loader)


def unregister_memory_source_loader(source_type: str) -> None:
    """注销指定来源类型的记忆来源加载器。"""
    _SOURCE_LOADERS.unregister(source_type)


def get_memory_source_loader(source_type: str) -> MemorySourceLoader | None:
    """按强类型来源名获取已注册来源加载器。"""
    return _SOURCE_LOADERS.get(source_type)


def _to_naive_shanghai(dt: datetime) -> datetime:
    if dt.tzinfo is None:
        return dt
    return dt.astimezone(_SHANGHAI_TZ).replace(tzinfo=None)


async def enqueue_memory_extraction(
    db: AsyncSession,
    scope: MemoryScope,
    sources: Sequence[EvidenceRef],
    *,
    agent_id: int | None,
    dedupe_suffix: str,
) -> bool:
    """同事务登记提炼任务（仅存来源引用）：按范围、来源与策略版本去重，学习关闭或暂停提炼时不登记。"""
    if scope.archived or not sources or not scope_setting(scope, "extraction_enabled"):
        return False
    if scope.kind != MemoryScopeKind.SPACE.value and scope_setting(scope, "learning_mode") == MemoryLearningMode.OFF.value:
        return False
    return await enqueue_memory_job(
        db,
        tenant_id=int(scope.tenant_id),
        kind=MemoryJobKind.EXTRACT,
        dedupe_key=f"extract:{scope.id}:p{scope.policy_version}:{dedupe_suffix}",
        scope_id=int(scope.id),
        payload={
            "sources": [{"source_type": s.source_type, "source_id": s.source_id, "source_version": s.source_version} for s in sources],
            "agent_id": agent_id,
        },
        policy_version=int(scope.policy_version),
    )


async def register_run_sources_for_extraction(db: AsyncSession, run: AgentRun, *, settings: MemoryRuntimeSettings) -> bool:
    """按规范 AgentRunMessage.id 登记个人与项目主运行待提炼来源（子代理、自动化、群运行不登记）。"""
    if run.parent_run_id or run.automation_id or run.space_id:
        return False
    plan = await resolve_run_access_plan(db, run, settings=settings)
    if not plan.enabled or not plan.can_extract or plan.general_target is None:
        return False
    message_id = await db.scalar(
        select(AgentRunMessage.id)
        .where(
            AgentRunMessage.run_id == run.id,
            AgentRunMessage.role == MessageRole.USER.value,
            AgentRunMessage.is_deleted == 0,
        )
        .limit(1)
    )
    if message_id is None:
        return False
    target = plan.agent_target or plan.general_target
    scope = await get_or_create_scope(db, plan.tenant_id, target, owner_user_id=plan.owner_user_id)
    general = await get_or_create_scope(db, plan.tenant_id, plan.general_target, owner_user_id=plan.owner_user_id)
    if not scope_setting(general, "extraction_enabled") or scope_setting(general, "learning_mode") == MemoryLearningMode.OFF.value:
        return False
    return await enqueue_memory_extraction(
        db,
        scope,
        (EvidenceRef(MemorySourceType.RUN_MESSAGE.value, str(message_id), run.id),),
        agent_id=run.agent_id,
        dedupe_suffix=f"run_message:{message_id}",
    )


async def register_space_message_for_extraction(
    db: AsyncSession,
    *,
    tenant_id: int,
    space_id: str,
    message_id: str,
    seq: int,
    agent_id: int | None = None,
) -> bool:
    """群消息入库时登记后台提议任务。"""
    scope = await get_or_create_scope(db, tenant_id, ScopeKey.space(space_id), owner_user_id=None)
    return await enqueue_memory_extraction(
        db,
        scope,
        (EvidenceRef(MemorySourceType.SPACE_MESSAGE.value, str(message_id), str(seq)),),
        agent_id=agent_id,
        dedupe_suffix=f"space_message:{space_id}:{message_id}",
    )


async def claim_memory_job(deps: MemoryDeps, kind: MemoryJobKind, worker_id: str) -> MemoryJobClaim | None:
    """跨租户短事务领取到期或租约过期任务。"""
    return await deps.queue_backend.claim_job(
        kind,
        worker_id,
        lease_seconds=deps.settings.job_lease_seconds,
        max_attempts=deps.settings.job_max_attempts,
    )


async def claim_memory_extract_job(deps: MemoryDeps, worker_id: str) -> MemoryJobClaim | None:
    """Worker JobSpec 领取提炼任务。"""
    return await claim_memory_job(deps, MemoryJobKind.EXTRACT, worker_id)


async def claim_memory_index_job(deps: MemoryDeps, worker_id: str) -> MemoryJobClaim | None:
    """Worker JobSpec 领取索引任务。"""
    return await claim_memory_job(deps, MemoryJobKind.INDEX, worker_id)


async def _settle_failure(deps: MemoryDeps, claim: MemoryJobClaim, exc: BaseException) -> None:
    settings = deps.settings
    error = type(exc).__name__[:255]
    queue = deps.queue_backend
    with tenant_scope(claim.tenant_id):
        async with deps.sessions.begin() as db:
            if claim.attempts >= settings.job_max_attempts:
                await queue.settle_job(db, claim, MemoryJobState.FAILED, error=error)
            else:
                delay = settings.job_retry_base_seconds * (2 ** (claim.attempts - 1))
                await queue.settle_job(
                    db,
                    claim,
                    MemoryJobState.PENDING,
                    error=error,
                    retry_at=shanghai_now(naive=True) + timedelta(seconds=delay),
                )


async def _sources_suppressed_in_scope(db: AsyncSession, tenant_id: int, scope_id: int, source_ids: Sequence[str]) -> set[str]:
    if not source_ids:
        return set()
    rows = await db.scalars(
        select(MemoryEvidence.source_id).where(
            MemoryEvidence.tenant_id == tenant_id,
            MemoryEvidence.scope_id == scope_id,
            MemoryEvidence.source_id.in_(list(source_ids)),
            MemoryEvidence.suppressed.is_(True),
            MemoryEvidence.suppression_reason == MemorySuppressionReason.FORGOTTEN.value,
        )
    )
    return {str(r) for r in rows}


async def _suppressed_digests(db: AsyncSession, tenant_id: int, scope_id: int) -> set[str]:
    rows = await db.scalars(
        select(MemoryEvidence.claim_digest).where(
            MemoryEvidence.tenant_id == tenant_id,
            MemoryEvidence.scope_id == scope_id,
            MemoryEvidence.suppressed.is_(True),
            MemoryEvidence.claim_digest.is_not(None),
        )
    )
    return {str(r) for r in rows}


def _passes_watermark(scope: MemoryScope, snippet: ExtractionSourceSnippet) -> bool:
    """严格落实 scope.enabled_since_at 水位过滤：早于启用水位的来源片段一律拦截。"""
    if scope.enabled_since_at is None or snippet.occurred_at is None:
        return True
    return _to_naive_shanghai(snippet.occurred_at) >= _to_naive_shanghai(scope.enabled_since_at)


async def load_extraction_inputs(db: AsyncSession, job: MemoryJob, scope: MemoryScope, *, existing_limit: int) -> ExtractionSourceBatch | None:
    refs: list[Mapping[str, Any]] = [r for r in (job.payload or {}).get("sources", []) if isinstance(r, Mapping)]
    by_type: dict[str, list[Mapping[str, Any]]] = {}
    for ref in refs:
        by_type.setdefault(str(ref.get("source_type")), []).append(ref)
    suppressed = await _sources_suppressed_in_scope(db, int(job.tenant_id), int(scope.id), [str(r.get("source_id")) for r in refs])
    snippets: list[ExtractionSourceSnippet] = []
    for source_type, group in by_type.items():
        loader = _SOURCE_LOADERS.get(source_type)
        if loader is None:
            continue
        for snip in await loader(db, group):
            if snip.source_id in suppressed:
                continue
            if not _passes_watermark(scope, snip):
                continue
            snippets.append(replace(snip, ref=f"S{len(snippets) + 1}"))
    if not snippets:
        return None
    existing = (
        await db.scalars(
            select(MemoryItem)
            .where(
                MemoryItem.tenant_id == job.tenant_id,
                MemoryItem.scope_id == scope.id,
                MemoryItem.state == MemoryItemState.ACTIVE.value,
            )
            .order_by(MemoryItem.update_time.desc())
            .limit(max(0, existing_limit))
        )
    ).all()
    return ExtractionSourceBatch(
        tenant_id=int(job.tenant_id),
        scope_id=int(scope.id),
        scope_kind=scope.kind,
        snippets=tuple(snippets),
        existing=tuple(ExistingMemoryBrief(int(e.id), int(e.revision), e.kind, e.subject, e.content) for e in existing),
    )


def _extraction_allowed(scope: MemoryScope, job: MemoryJob) -> bool:
    if scope.archived or not scope_setting(scope, "extraction_enabled"):
        return False
    if job.policy_version is not None and int(job.policy_version) != int(scope.policy_version):
        return False
    return scope.kind == MemoryScopeKind.SPACE.value or scope_setting(scope, "learning_mode") != MemoryLearningMode.OFF.value


async def _apply_extracted_draft(
    db: AsyncSession,
    scope: MemoryScope,
    draft: MemoryProposalDraft,
    *,
    snippet_by_ref: Mapping[str, ExtractionSourceSnippet],
    live_source_keys: set[tuple[str, str]],
    suppressed_digests: set[str],
    agent_id: int | None,
    extractor_version: str,
    generation: str,
) -> MemoryWriteResult | None:
    """把提炼候选当作外部数据核对后交给唯一写入入口：证据编号必须属于本批且来源仍有效，命中抑制墓碑跳过。"""
    refs = [snippet_by_ref[r] for r in draft.source_refs if r in snippet_by_ref]
    if not refs or any((r.source_type, r.source_id) not in live_source_keys for r in refs):
        return None
    if draft.kind not in {k.value for k in MemoryKind} or not draft.subject.strip() or not draft.claim.strip():
        return None
    if claim_digest(draft.subject, draft.claim) in suppressed_digests:
        return None
    cmd = MemoryWriteCommand(
        kind=draft.kind,
        subject=draft.subject,
        content=draft.claim,
        applies_when=draft.applies_when,
        pref_key=draft.pref_key,
        valid_from=draft.valid_from,
        valid_to=draft.valid_to,
    )
    return await write_memory(
        db,
        scope,
        cmd,
        origin=MemoryItemOrigin.EXTRACTOR,
        long_term=draft.long_term,
        actor_user_id=None,
        agent_id=agent_id,
        evidence=[EvidenceRef(r.source_type, r.source_id, r.source_version, r.ref) for r in refs],
        generation=generation,
        extractor_version=extractor_version[:64],
        review_note="Agent 后台归纳建议" if draft.intent == "create" else "Agent 后台归纳的修订建议",
    )


async def execute_memory_extract_job(deps: MemoryDeps, claim: MemoryJobClaim, worker_id: str) -> None:
    """执行提炼：租户作用域内短事务取引用（含水位过滤）-> 锁外调用提炼模型 -> 短事务复核租约、策略与来源后经策略门禁落库。"""
    del worker_id
    queue = deps.queue_backend
    try:
        with tenant_scope(claim.tenant_id):
            async with deps.sessions.begin() as db:
                job = await queue.load_claimed_job(db, claim)
                if job is None:
                    return
                scope = await db.scalar(select(MemoryScope).where(MemoryScope.tenant_id == claim.tenant_id, MemoryScope.id == job.scope_id))
                batch = None
                if scope is not None and _extraction_allowed(scope, job):
                    batch = await load_extraction_inputs(db, job, scope, existing_limit=deps.settings.extraction_existing_limit)
                if batch is None:
                    await queue.settle_job(db, claim, MemoryJobState.SKIPPED, error="sources_unavailable_or_policy_changed")
                    return
            models = await resolve_models(deps, claim.tenant_id, background=True)
            if models.extractor is None:
                async with deps.sessions.begin() as db:
                    await queue.settle_job(db, claim, MemoryJobState.SKIPPED, error="no_extractor_model")
                return
            primary_task = asyncio.ensure_future(models.extractor.extract(batch))
            shadows = iter_shadow_memory_extractors()
            shadow_results = await asyncio.gather(*(s.extract(batch) for s in shadows), return_exceptions=True)
            drafts = await primary_task
            for shadow, outcome in zip(shadows, shadow_results, strict=True):
                count = -1 if isinstance(outcome, BaseException) else len(outcome)
                logger.info("影子提炼评测 extractor={} primary={} shadow={}", shadow.name, len(drafts), count)
            snippet_by_ref = {s.ref: s for s in batch.snippets}
            async with deps.sessions.begin() as db:
                job = await queue.load_claimed_job(db, claim)
                if job is None:
                    return
                scope = await db.scalar(select(MemoryScope).where(MemoryScope.tenant_id == claim.tenant_id, MemoryScope.id == job.scope_id))
                if scope is None or not _extraction_allowed(scope, job):
                    await queue.settle_job(db, claim, MemoryJobState.SKIPPED, error="policy_changed")
                    return
                live_keys: set[tuple[str, str]] = {
                    (s.source_type, s.source_id)
                    for loader_type in {s.source_type for s in batch.snippets}
                    if (loader := _SOURCE_LOADERS.get(loader_type)) is not None
                    for s in await loader(
                        db,
                        [{"source_type": x.source_type, "source_id": x.source_id} for x in batch.snippets if x.source_type == loader_type],
                    )
                    if _passes_watermark(scope, s)
                }
                suppressed_digests = await _suppressed_digests(db, claim.tenant_id, int(scope.id))
                agent_id = (job.payload or {}).get("agent_id")
                extractor_version = f"{models.extractor.name}:{models.extractor.version}"
                for draft in drafts:
                    await _apply_extracted_draft(
                        db,
                        scope,
                        draft,
                        snippet_by_ref=snippet_by_ref,
                        live_source_keys=live_keys,
                        suppressed_digests=suppressed_digests,
                        agent_id=int(agent_id) if isinstance(agent_id, int) else None,
                        extractor_version=extractor_version,
                        generation=deps.settings.index_generation,
                    )
                await queue.settle_job(db, claim, MemoryJobState.DONE)
        await notify_worker_wakeup(MEMORY_INDEX_WAKEUP, redis_enabled=deps.settings.redis_enabled)
    except asyncio.CancelledError:
        raise
    except Exception as exc:
        logger.warning("记忆提炼任务 {} 失败：{}", claim.job_id, type(exc).__name__)
        await _settle_failure(deps, claim, exc)


async def execute_memory_index_job(deps: MemoryDeps, claim: MemoryJobClaim, worker_id: str) -> int:
    """单表微批向量回填执行器：仅对仍为 active 且版本匹配的 yp_memory_item 条件更新向量列。"""
    queue = deps.queue_backend
    batch_size = max(1, int(deps.settings.index_batch_size))
    extra_claims = (
        await queue.claim_job_batch(
            MemoryJobKind.INDEX,
            worker_id,
            tenant_id=claim.tenant_id,
            limit=batch_size - 1,
            lease_seconds=deps.settings.job_lease_seconds,
            max_attempts=deps.settings.job_max_attempts,
        )
        if batch_size > 1
        else []
    )
    batch_claims = [claim, *extra_claims]
    settled_ids: set[int] = set()
    try:
        with tenant_scope(claim.tenant_id):
            loaded_jobs: list[tuple[MemoryJobClaim, MemoryJob, dict[str, Any]]] = []
            items_by_id: dict[int, MemoryItem] = {}
            async with deps.sessions.begin() as db:
                for c in batch_claims:
                    job = await queue.load_claimed_job(db, c)
                    if job is not None:
                        loaded_jobs.append((c, job, dict(job.payload or {})))
                wanted_ids = sorted({int(job.item_id) for _c, job, _p in loaded_jobs if job.item_id is not None})
                if wanted_ids:
                    rows = (
                        await db.scalars(
                            select(MemoryItem).where(MemoryItem.tenant_id == claim.tenant_id, MemoryItem.id.in_(wanted_ids))
                        )
                    ).all()
                    items_by_id = {int(r.id): r for r in rows}

            if not loaded_jobs:
                return 0

            skipped_claims: list[tuple[MemoryJobClaim, str]] = []
            embed_entries: list[tuple[MemoryJobClaim, int, int, int, str, str | None]] = []

            for c, job, payload in loaded_jobs:
                item = items_by_id.get(int(job.item_id)) if job.item_id is not None else None
                if item is None or item.is_deleted != 0 or item.state != MemoryItemState.ACTIVE.value:
                    skipped_claims.append((c, "source_unavailable"))
                    continue
                expected_rev = int(payload.get("revision") or 0)
                if int(item.revision) != expected_rev:
                    skipped_claims.append((c, "revision_superseded"))
                    continue
                expected_ek = str(payload["expected_embedding_key"]) if payload.get("expected_embedding_key") else None
                search_text = item.search_text or build_search_text(item.subject, item.content, item.applies_when)
                embed_entries.append((c, int(item.id), int(item.scope_id), expected_rev, search_text, expected_ek))

            done_claims: list[MemoryJobClaim] = []
            if embed_entries:
                models = await resolve_models(deps, claim.tenant_id, background=True)
                if models.embedder is None:
                    skipped_claims.extend((c, "no_embedder_model") for c, *_rest in embed_entries)
                else:
                    batch = await models.embedder.embed([entry[4] for entry in embed_entries], input_type="document")
                    if len(batch.vectors) != len(embed_entries):
                        raise RuntimeError("embedding_count_mismatch")
                    current_models = await resolve_models(deps, claim.tenant_id, background=True)
                    raw_mk = getattr(current_models.embedder, "embedding_key", None) if current_models.embedder is not None else None
                    current_model_key = raw_mk if isinstance(raw_mk, str) and raw_mk else None
                    has_valid_evidence = exists(
                        select(1).where(
                            MemoryEvidence.tenant_id == MemoryItem.tenant_id,
                            MemoryEvidence.item_id == MemoryItem.id,
                            MemoryEvidence.source_state == MemorySourceState.VALID.value,
                            MemoryEvidence.suppressed.is_(False),
                            MemoryEvidence.is_deleted == 0,
                        )
                    )
                    async with deps.sessions.begin() as db:
                        missed: list[tuple[MemoryJobClaim, int, int]] = []
                        for idx, (c, item_id, scope_id, expected_rev, _text, expected_ek) in enumerate(embed_entries):
                            if expected_ek is not None and batch.embedding_key != expected_ek:
                                skipped_claims.append((c, "model_superseded"))
                                continue
                            if current_model_key is not None and batch.embedding_key != current_model_key:
                                skipped_claims.append((c, "model_superseded"))
                                continue
                            vec = batch.vectors[idx]
                            res = await db.execute(
                                update(MemoryItem)
                                .where(
                                    MemoryItem.tenant_id == claim.tenant_id,
                                    MemoryItem.id == item_id,
                                    MemoryItem.scope_id == scope_id,
                                    MemoryItem.revision == expected_rev,
                                    MemoryItem.state == MemoryItemState.ACTIVE.value,
                                    MemoryItem.is_deleted == 0,
                                    has_valid_evidence,
                                )
                                .values(
                                    embedding=encode_embedding(vec),
                                    embedding_key=batch.embedding_key,
                                    embedding_dim=len(vec),
                                    embedding_revision=expected_rev,
                                )
                                .execution_options(synchronize_session=False)
                            )
                            if res.rowcount == 1:
                                done_claims.append(c)
                            else:
                                missed.append((c, item_id, expected_rev))
                        if missed:
                            live_rows = {
                                int(row_id): (row_state, row_deleted, int(row_rev))
                                for row_id, row_state, row_deleted, row_rev in (
                                    await db.execute(
                                        select(MemoryItem.id, MemoryItem.state, MemoryItem.is_deleted, MemoryItem.revision).where(
                                            MemoryItem.tenant_id == claim.tenant_id,
                                            MemoryItem.id.in_([m[1] for m in missed]),
                                        )
                                    )
                                ).all()
                            }
                            for c, item_id, expected_rev in missed:
                                live = live_rows.get(item_id)
                                if live is not None and live[1] == 0 and live[0] == MemoryItemState.ACTIVE.value and live[2] != expected_rev:
                                    skipped_claims.append((c, "revision_superseded"))
                                else:
                                    skipped_claims.append((c, "source_unavailable"))

            async with deps.sessions.begin() as db:
                for c, skip_reason in skipped_claims:
                    await queue.settle_job(db, c, MemoryJobState.SKIPPED, error=skip_reason)
                    settled_ids.add(c.job_id)
                for c in done_claims:
                    await queue.settle_job(db, c, MemoryJobState.DONE)
                    settled_ids.add(c.job_id)
        return len(loaded_jobs)
    except asyncio.CancelledError:
        raise
    except Exception as exc:
        logger.warning("记忆索引微批任务（首任务 {}，共 {} 条）失败：{}", claim.job_id, len(batch_claims), type(exc).__name__)
        for c in batch_claims:
            if c.job_id not in settled_ids:
                await _settle_failure(deps, c, exc)
        return 0


async def rebuild_memory_index(deps: MemoryDeps, tenant_id: int, *, generation: str | None = None) -> int:
    """按主键游标扫描 yp_memory_item，为缺失或版本/模型陈旧的生效条目登记异步向量回填任务。"""
    resolved_gen = generation or deps.settings.index_generation
    models = await resolve_models(deps, tenant_id, background=True)
    raw_key = getattr(models.embedder, "embedding_key", None) if models.embedder is not None else None
    active_key = raw_key if isinstance(raw_key, str) and raw_key else None
    total_enqueued = 0
    cursor = 0
    with tenant_scope(tenant_id):
        while True:
            async with deps.sessions.begin() as db:
                enqueued, next_cursor, has_more = await enqueue_stale_embeddings(
                    db,
                    tenant_id,
                    None,
                    generation=resolved_gen,
                    active_embedding_key=active_key,
                    max_items=200,
                    after_item_id=cursor,
                )
            total_enqueued += enqueued
            if not has_more or next_cursor == cursor:
                break
            cursor = next_cursor
    if total_enqueued > 0:
        await notify_worker_wakeup(MEMORY_INDEX_WAKEUP, redis_enabled=deps.settings.redis_enabled)
    return total_enqueued


async def drain_memory_jobs(deps: MemoryDeps, *, worker_id: str = "memory-drain") -> int:
    """同步循环排空全部到期记忆任务（供 --once 模式与集成测试确定性驱动）。"""
    processed = 0
    while True:
        progressed = False
        idx_claim = await claim_memory_index_job(deps, worker_id)
        if idx_claim is not None:
            count = await execute_memory_index_job(deps, idx_claim, worker_id)
            processed += count if count > 0 else 1
            progressed = True
        ext_claim = await claim_memory_extract_job(deps, worker_id)
        if ext_claim is not None:
            await execute_memory_extract_job(deps, ext_claim, worker_id)
            processed += 1
            progressed = True
        if not progressed:
            return processed
