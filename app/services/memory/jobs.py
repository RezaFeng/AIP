# -*- coding: utf-8 -*-
"""记忆域后台作业执行器：提炼执行（含 enabled_since_at 水位过滤）与同租户微批向量化索引。"""
from __future__ import annotations

import asyncio
from collections.abc import Awaitable, Callable, Mapping, Sequence
from datetime import datetime, timedelta
from typing import Any
from zoneinfo import ZoneInfo
from loguru import logger
from sqlalchemy import select, update
from sqlalchemy.ext.asyncio import AsyncSession
from app.core.enums.common import MessageRole
from app.core.enums.memory import (
    MemoryItemOrigin, MemoryItemState, MemoryJobKind, MemoryJobState, MemoryKind,
    MemoryLearningMode, MemoryScopeKind, MemorySourceType, MemorySuppressionReason,
)
from app.core.registry import PluginRegistry
from app.core.tenant import tenant_scope
from app.models.base import shanghai_now
from app.models.memory import MemoryEvidence, MemoryItem, MemoryJob, MemoryScope
from app.models.run import AgentRun, AgentRunMessage
from app.services.memory.policy import resolve_run_access_plan, write_memory
from app.services.memory.protocols import (
    ExistingMemoryBrief, ExtractionSourceBatch, ExtractionSourceSnippet, MemoryJobClaim, MemoryRuntimeSettings, ScopeKey,
)
from app.services.memory.recall import resolve_models
from app.services.memory.store_pg import (
    MEMORY_INDEX_WAKEUP, EvidenceRef, MemoryDeps, MemoryWriteCommand, build_search_text, claim_jobs, claim_digest,
    encode_embedding, enqueue_memory_job, enqueue_stale_embeddings, get_or_create_scope, load_claimed_job,
    scope_setting, settle_job, valid_evidence_exists,
)
from app.services.runtime.streaming.bus import notify_worker_wakeup

_SHANGHAI_TZ = ZoneInfo("Asia/Shanghai")
MemorySourceLoader = Callable[[AsyncSession, Sequence[Mapping[str, Any]]], Awaitable[list[ExtractionSourceSnippet]]]
_SOURCE_LOADERS: PluginRegistry[str, MemorySourceLoader] = PluginRegistry("memory.jobs.source_loaders")
register_memory_source_loader = _SOURCE_LOADERS.register
def _naive_sh(dt: datetime) -> datetime: return dt if dt.tzinfo is None else dt.astimezone(_SHANGHAI_TZ).replace(tzinfo=None)
def _passes_watermark(scope: MemoryScope, snip: ExtractionSourceSnippet) -> bool:
    return scope.enabled_since_at is None or snip.occurred_at is None or _naive_sh(snip.occurred_at) >= _naive_sh(scope.enabled_since_at)
def _extraction_allowed(scope: MemoryScope, job: MemoryJob) -> bool:
    return (not scope.archived and bool(scope_setting(scope, "extraction_enabled"))
            and (job.policy_version is None or int(job.policy_version) == int(scope.policy_version))
            and (scope.kind == MemoryScopeKind.SPACE.value or scope_setting(scope, "learning_mode") != MemoryLearningMode.OFF.value))
async def _load_snippets(
    db: AsyncSession, scope: MemoryScope, refs: Sequence[Mapping[str, Any]], suppressed: set[str] | None = None,
) -> list[ExtractionSourceSnippet]:
    by_type: dict[str, list[Mapping[str, Any]]] = {}
    for r in refs:
        by_type.setdefault(str(r.get("source_type")), []).append(r)
    out, sup = [], suppressed or set()
    for stype, group in by_type.items():
        if (loader := _SOURCE_LOADERS.get(stype)) is not None:
            for snip in await loader(db, group):
                if snip.source_id not in sup and _passes_watermark(scope, snip):
                    out.append(snip._replace(ref=f"S{len(out) + 1}"))
    return out
async def _claimed_job_scope(db: AsyncSession, claim: MemoryJobClaim) -> tuple[MemoryJob | None, MemoryScope | None]:
    if (job := await load_claimed_job(db, claim)) is None:
        return None, None
    scope = await db.scalar(select(MemoryScope).where(MemoryScope.tenant_id == claim.tenant_id, MemoryScope.id == job.scope_id))
    return job, scope
async def resolve_extractable_run_scope(db: AsyncSession, run: AgentRun, settings: MemoryRuntimeSettings) -> MemoryScope | None:
    if run.parent_run_id or run.automation_id or run.space_id:
        return None
    plan = await resolve_run_access_plan(db, run, settings=settings)
    if not plan.enabled or not plan.can_extract or plan.general_target is None:
        return None
    scope = await get_or_create_scope(db, plan.tenant_id, plan.agent_target or plan.general_target, owner_user_id=plan.owner_user_id)
    general = await get_or_create_scope(db, plan.tenant_id, plan.general_target, owner_user_id=plan.owner_user_id)
    return scope if (scope_setting(general, "extraction_enabled") and scope_setting(general, "learning_mode") != MemoryLearningMode.OFF.value) else None
async def enqueue_memory_extraction(
    db: AsyncSession, scope: MemoryScope, sources: Sequence[EvidenceRef], *, agent_id: int | None, dedupe_suffix: str,
) -> bool:
    if (scope.archived or not sources or not scope_setting(scope, "extraction_enabled")
            or (scope.kind != MemoryScopeKind.SPACE.value and scope_setting(scope, "learning_mode") == MemoryLearningMode.OFF.value)):
        return False
    payload = {"sources": [{"source_type": s.source_type, "source_id": s.source_id, "source_version": s.source_version} for s in sources], "agent_id": agent_id}
    return await enqueue_memory_job(
        db, tenant_id=int(scope.tenant_id), kind=MemoryJobKind.EXTRACT, dedupe_key=f"extract:{scope.id}:p{scope.policy_version}:{dedupe_suffix}",
        scope_id=int(scope.id), payload=payload, policy_version=int(scope.policy_version),
    )
async def register_run_sources_for_extraction(db: AsyncSession, run: AgentRun, *, settings: MemoryRuntimeSettings) -> bool:
    if (scope := await resolve_extractable_run_scope(db, run, settings)) is None:
        return False
    msg_id = await db.scalar(select(AgentRunMessage.id).where(
        AgentRunMessage.run_id == run.id, AgentRunMessage.role == MessageRole.USER.value, AgentRunMessage.is_deleted == 0).limit(1))
    return False if msg_id is None else await enqueue_memory_extraction(
        db, scope, (EvidenceRef(MemorySourceType.RUN_MESSAGE.value, str(msg_id), run.id),), agent_id=run.agent_id, dedupe_suffix=f"run_message:{msg_id}",
    )
async def register_space_message_for_extraction(
    db: AsyncSession, *, tenant_id: int, space_id: str, message_id: str, seq: int, agent_id: int | None = None,
) -> bool:
    scope = await get_or_create_scope(db, tenant_id, ScopeKey.space(space_id), owner_user_id=None)
    return await enqueue_memory_extraction(
        db, scope, (EvidenceRef(MemorySourceType.SPACE_MESSAGE.value, str(message_id), str(seq)),),
        agent_id=agent_id, dedupe_suffix=f"space_message:{space_id}:{message_id}",
    )
async def _claim_one(deps: MemoryDeps, kind: MemoryJobKind) -> MemoryJobClaim | None:
    res = await claim_jobs(deps.sessions, kind, lease_seconds=deps.settings.job_lease_seconds, max_attempts=deps.settings.job_max_attempts)
    return res[0] if res else None
async def claim_memory_extract_job(deps: MemoryDeps, worker_id: str) -> MemoryJobClaim | None: return await _claim_one(deps, MemoryJobKind.EXTRACT)
async def claim_memory_index_job(deps: MemoryDeps, worker_id: str) -> MemoryJobClaim | None: return await _claim_one(deps, MemoryJobKind.INDEX)
async def _settle_failure(deps: MemoryDeps, claim: MemoryJobClaim, exc: BaseException) -> None:
    s, err = deps.settings, type(exc).__name__[:255]
    with tenant_scope(claim.tenant_id):
        async with deps.sessions.begin() as db:
            delay = s.job_retry_base_seconds * (2 ** (claim.attempts - 1))
            retry_at = None if claim.attempts >= s.job_max_attempts else shanghai_now(naive=True) + timedelta(seconds=delay)
            await settle_job(db, claim, MemoryJobState.FAILED if retry_at is None else MemoryJobState.PENDING, error=err, retry_at=retry_at)
async def execute_memory_extract_job(deps: MemoryDeps, claim: MemoryJobClaim, worker_id: str) -> None:
    del worker_id
    try:
        with tenant_scope(claim.tenant_id):
            async with deps.sessions.begin() as db:
                job, scope = await _claimed_job_scope(db, claim)
                if job is None:
                    return
                batch: ExtractionSourceBatch | None = None
                if scope and _extraction_allowed(scope, job):
                    refs = [r for r in (job.payload or {}).get("sources", []) if isinstance(r, Mapping)]
                    src_ids = [str(r.get("source_id")) for r in refs]
                    sup = {str(r) for r in await db.scalars(select(MemoryEvidence.source_id).where(
                        MemoryEvidence.tenant_id == int(job.tenant_id), MemoryEvidence.scope_id == int(scope.id), MemoryEvidence.source_id.in_(src_ids),
                        MemoryEvidence.suppressed.is_(True), MemoryEvidence.suppression_reason == MemorySuppressionReason.FORGOTTEN.value,
                    ))} if src_ids else set()
                    if snippets := await _load_snippets(db, scope, refs, sup):
                        existing = (await db.scalars(select(MemoryItem).where(
                            MemoryItem.tenant_id == job.tenant_id, MemoryItem.scope_id == scope.id, MemoryItem.state == MemoryItemState.ACTIVE.value,
                        ).order_by(MemoryItem.update_time.desc()).limit(max(0, deps.settings.extraction_existing_limit)))).all()
                        batch = ExtractionSourceBatch(
                            int(job.tenant_id), int(scope.id), scope.kind, tuple(snippets),
                            tuple(ExistingMemoryBrief(int(e.id), int(e.revision), e.kind, e.subject, e.content) for e in existing),
                        )
                if batch is None:
                    await settle_job(db, claim, MemoryJobState.SKIPPED, error="sources_unavailable_or_policy_changed")
                    return
            models = await resolve_models(deps, claim.tenant_id, background=True)
            if models.extractor is None:
                async with deps.sessions.begin() as db:
                    await settle_job(db, claim, MemoryJobState.SKIPPED, error="no_extractor_model")
                return
            drafts, snip_map, valid_kinds = await models.extractor.extract(batch), {s.ref: s for s in batch.snippets}, {k.value for k in MemoryKind}
            async with deps.sessions.begin() as db:
                job, scope = await _claimed_job_scope(db, claim)
                if job is None:
                    return
                if scope is None or not _extraction_allowed(scope, job):
                    await settle_job(db, claim, MemoryJobState.SKIPPED, error="policy_changed")
                    return
                live_keys = {(s.source_type, s.source_id) for s in await _load_snippets(
                    db, scope, [{"source_type": x.source_type, "source_id": x.source_id} for x in batch.snippets])}
                sup_digests = {str(r) for r in await db.scalars(select(MemoryEvidence.claim_digest).where(
                    MemoryEvidence.tenant_id == claim.tenant_id, MemoryEvidence.scope_id == int(scope.id),
                    MemoryEvidence.suppressed.is_(True), MemoryEvidence.claim_digest.is_not(None)))}
                aid, ext_ver = (job.payload or {}).get("agent_id"), f"{models.extractor.name}:{models.extractor.version}"[:64]
                for d in drafts:
                    refs = [snip_map[r] for r in d.source_refs if r in snip_map]
                    if (refs and all((r.source_type, r.source_id) in live_keys for r in refs) and d.kind in valid_kinds
                            and d.subject.strip() and d.claim.strip() and claim_digest(d.subject, d.claim) not in sup_digests):
                        await write_memory(
                            db, scope, MemoryWriteCommand(d.kind, d.subject, d.claim, d.applies_when, d.pref_key, d.valid_from, d.valid_to),
                            origin=MemoryItemOrigin.EXTRACTOR, long_term=d.long_term, actor_user_id=None, agent_id=int(aid) if isinstance(aid, int) else None,
                            evidence=[EvidenceRef(r.source_type, r.source_id, r.source_version, r.ref) for r in refs],
                            generation=deps.settings.index_generation, extractor_version=ext_ver,
                            review_note="Agent 后台归纳建议" if d.intent == "create" else "Agent 后台归纳的修订建议",
                        )
                await settle_job(db, claim, MemoryJobState.DONE)
        await notify_worker_wakeup(MEMORY_INDEX_WAKEUP)
    except asyncio.CancelledError:
        raise
    except Exception as exc:
        logger.warning("记忆提炼任务 {} 失败：{}", claim.job_id, type(exc).__name__)
        await _settle_failure(deps, claim, exc)
async def execute_memory_index_job(deps: MemoryDeps, claim: MemoryJobClaim, worker_id: str) -> int:
    del worker_id
    bs = max(1, int(deps.settings.index_batch_size))
    claims = [claim, *(await claim_jobs(
        deps.sessions, MemoryJobKind.INDEX, tenant_id=claim.tenant_id, limit=bs - 1,
        lease_seconds=deps.settings.job_lease_seconds, max_attempts=deps.settings.job_max_attempts,
    ) if bs > 1 else [])]
    try:
        with tenant_scope(claim.tenant_id):
            async with deps.sessions.begin() as db:
                loaded = [(c, j, dict(j.payload or {})) for c in claims if (j := await load_claimed_job(db, c)) is not None]
                ids = sorted({int(j.item_id) for _, j, _ in loaded if j.item_id is not None})
                items_by_id = {int(r.id): r for r in (await db.scalars(select(MemoryItem).where(
                    MemoryItem.tenant_id == claim.tenant_id, MemoryItem.id.in_(ids)))).all()} if ids else {}
            if not loaded:
                return 0
            skipped: list[tuple[MemoryJobClaim, str]] = []
            entries: list[tuple[MemoryJobClaim, int, int, int, str, str | None]] = []
            for c, j, p in loaded:
                item = items_by_id.get(int(j.item_id)) if j.item_id is not None else None
                if item is None or item.is_deleted != 0 or item.state != MemoryItemState.ACTIVE.value:
                    skipped.append((c, "source_unavailable"))
                elif int(item.revision) != (rev := int(p.get("revision") or 0)):
                    skipped.append((c, "revision_superseded"))
                else:
                    ek = str(p["expected_embedding_key"]) if p.get("expected_embedding_key") else None
                    txt = item.search_text or build_search_text(item.subject, item.content, item.applies_when)
                    entries.append((c, int(item.id), int(item.scope_id), rev, txt, ek))
            batch = cur_k = None
            if entries:
                models = await resolve_models(deps, claim.tenant_id, background=True)
                if models.embedder is None:
                    skipped.extend((c, "no_embedder_model") for c, *_ in entries)
                else:
                    batch = await models.embedder.embed([e[4] for e in entries], input_type="document")
                    if len(batch.vectors) != len(entries):
                        raise RuntimeError("embedding_count_mismatch")
                    cur_m = await resolve_models(deps, claim.tenant_id, background=True)
                    raw_mk = getattr(cur_m.embedder, "embedding_key", None) if cur_m.embedder is not None else None
                    cur_k = raw_mk if isinstance(raw_mk, str) and raw_mk else None
            async with deps.sessions.begin() as db:
                done, missed, ev_ok = [], [], valid_evidence_exists()
                if batch is not None:
                    for idx, (c, iid, sid, rev, _, ek) in enumerate(entries):
                        if (ek and batch.embedding_key != ek) or (cur_k and batch.embedding_key != cur_k):
                            skipped.append((c, "model_superseded"))
                            continue
                        vec = batch.vectors[idx]
                        res = await db.execute(update(MemoryItem).where(
                            MemoryItem.tenant_id == claim.tenant_id, MemoryItem.id == iid, MemoryItem.scope_id == sid,
                            MemoryItem.revision == rev, MemoryItem.state == MemoryItemState.ACTIVE.value, MemoryItem.is_deleted == 0, ev_ok,
                        ).values(embedding=encode_embedding(vec), embedding_key=batch.embedding_key,
                                 embedding_dim=len(vec), embedding_revision=rev).execution_options(synchronize_session=False))
                        (done.append(c) if res.rowcount == 1 else missed.append((c, iid, rev)))
                    if missed:
                        live = {int(i): (st, dl, int(rv)) for i, st, dl, rv in (await db.execute(select(
                            MemoryItem.id, MemoryItem.state, MemoryItem.is_deleted, MemoryItem.revision,
                        ).where(MemoryItem.tenant_id == claim.tenant_id, MemoryItem.id.in_([m[1] for m in missed])))).all()}
                        for c, iid, rev in missed:
                            r = live.get(iid)
                            sup = bool(r and r[1] == 0 and r[0] == MemoryItemState.ACTIVE.value and r[2] != rev)
                            skipped.append((c, "revision_superseded" if sup else "source_unavailable"))
                for c, st, err in [*((c, MemoryJobState.SKIPPED, e) for c, e in skipped), *((c, MemoryJobState.DONE, None) for c in done)]:
                    await settle_job(db, c, st, error=err)
        return len(loaded)
    except asyncio.CancelledError:
        raise
    except Exception as exc:
        logger.warning("记忆索引微批任务（首任务 {}，共 {} 条）失败：{}", claim.job_id, len(claims), type(exc).__name__)
        for c in claims:
            await _settle_failure(deps, c, exc)
        return 0
async def rebuild_memory_index(deps: MemoryDeps, tenant_id: int, *, generation: str | None = None) -> int:
    gen, models = generation or deps.settings.index_generation, await resolve_models(deps, tenant_id, background=True)
    raw_k = getattr(models.embedder, "embedding_key", None) if models.embedder is not None else None
    key, total, cursor = (raw_k if isinstance(raw_k, str) and raw_k else None), 0, 0
    with tenant_scope(tenant_id):
        while True:
            async with deps.sessions.begin() as db:
                enq, nxt, more = await enqueue_stale_embeddings(
                    db, tenant_id, None, generation=gen, active_embedding_key=key, max_items=200, after_item_id=cursor,
                )
            total += enq
            if not more or nxt == cursor:
                break
            cursor = nxt
    if total > 0:
        await notify_worker_wakeup(MEMORY_INDEX_WAKEUP)
    return total
async def drain_memory_jobs(deps: MemoryDeps, *, worker_id: str = "memory-drain") -> int:
    processed = 0
    while True:
        progressed = False
        if (idx := await claim_memory_index_job(deps, worker_id)) is not None:
            processed, progressed = processed + (await execute_memory_index_job(deps, idx, worker_id) or 1), True
        if (ext := await claim_memory_extract_job(deps, worker_id)) is not None:
            await execute_memory_extract_job(deps, ext, worker_id)
            processed, progressed = processed + 1, True
        if not progressed:
            return processed
