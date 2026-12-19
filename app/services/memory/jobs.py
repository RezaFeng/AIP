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
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.enums.common import MessageRole
from app.core.enums.memory import (
    MemoryIndexOperation,
    MemoryItemOrigin,
    MemoryItemState,
    MemoryJobKind,
    MemoryJobState,
    MemoryKind,
    MemoryLearningMode,
    MemoryScopeKind,
    MemorySourceType,
    MemorySuppressionReason,
)
from app.core.tenant import system_cross_tenant_scope, tenant_scope
from app.models.base import shanghai_now
from app.models.memory import MemoryEvidence, MemoryItem, MemoryJob, MemoryProjection, MemoryScope
from app.models.run import AgentRun, AgentRunMessage
from app.services.memory.policy import resolve_run_access_plan, write_memory
from app.services.memory.protocols import (
    ExistingMemoryBrief,
    ExtractionSourceBatch,
    ExtractionSourceSnippet,
    MemoryJobClaim,
    MemoryProjectionRecord,
    MemoryProposalDraft,
    MemoryRuntimeSettings,
    ProjectionDeleteSpec,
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
    ProjectionDriftReport,
    claim_digest,
    enqueue_memory_job,
    enqueue_projection_repair_jobs,
    find_projection_drift_chunk,
    get_or_create_scope,
    scope_setting,
    valid_evidence_item_ids,
)
from app.services.runs.streaming.bus import notify_worker_wakeup

_SHANGHAI_TZ = ZoneInfo("Asia/Shanghai")

MemorySourceLoader = Callable[[AsyncSession, Sequence[Mapping[str, Any]]], Awaitable[list[ExtractionSourceSnippet]]]
_SOURCE_LOADERS: dict[str, MemorySourceLoader] = {}
_SOURCE_LOADERS_FROZEN: bool = False


def _require_source_loaders_mutable() -> None:
    if _SOURCE_LOADERS_FROZEN:
        raise RuntimeError("记忆来源加载器注册表已冻结，禁止在装配完成后动态修改")


def freeze_memory_source_loader_registry() -> None:
    """冻结记忆来源加载器注册表。"""
    global _SOURCE_LOADERS_FROZEN
    _SOURCE_LOADERS_FROZEN = True


def unfreeze_memory_source_loader_registry() -> None:
    """解冻记忆来源加载器注册表（仅供受控测试重置使用）。"""
    global _SOURCE_LOADERS_FROZEN
    _SOURCE_LOADERS_FROZEN = False


def is_memory_source_loader_registry_frozen() -> bool:
    """返回记忆来源加载器注册表是否已冻结。"""
    return _SOURCE_LOADERS_FROZEN


def register_memory_source_loader(source_type: str, loader: MemorySourceLoader) -> None:
    """由来源所属领域注册窄接口：按强类型引用加载仍有效的人类来源片段（撤回或删除的来源不返回）。"""
    _require_source_loaders_mutable()
    _SOURCE_LOADERS[source_type] = loader


def unregister_memory_source_loader(source_type: str) -> None:
    """注销指定来源类型的记忆来源加载器。"""
    _require_source_loaders_mutable()
    _SOURCE_LOADERS.pop(source_type, None)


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
    """微批向量化索引执行器：同租户一次合并最多 batch_size=32 条 INDEX 任务批量向量化与批量投影。"""
    queue = deps.queue_backend
    batch_size = max(1, int(deps.settings.index_batch_size))
    extra_claims: list[MemoryJobClaim] = []
    if batch_size > 1:
        extra_claims = await queue.claim_job_batch(
            MemoryJobKind.INDEX,
            worker_id,
            tenant_id=claim.tenant_id,
            limit=batch_size - 1,
            lease_seconds=deps.settings.job_lease_seconds,
            max_attempts=deps.settings.job_max_attempts,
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
                wanted_item_ids = sorted({int(job.item_id) for _c, job, _p in loaded_jobs if job.item_id is not None})
                if wanted_item_ids:
                    rows = (
                        await db.scalars(
                            select(MemoryItem).where(
                                MemoryItem.tenant_id == claim.tenant_id,
                                MemoryItem.id.in_(wanted_item_ids),
                            )
                        )
                    ).all()
                    items_by_id = {int(r.id): r for r in rows}

            if not loaded_jobs:
                return 0

            scope_delete_specs: list[tuple[MemoryJobClaim, ProjectionDeleteSpec]] = []
            item_delete_groups: dict[tuple[int | None, str | None], tuple[list[MemoryJobClaim], list[int]]] = {}
            skipped_claims: list[tuple[MemoryJobClaim, str]] = []
            upsert_entries: list[tuple[MemoryJobClaim, MemoryItem, str, str, str | None]] = []

            for c, job, payload in loaded_jobs:
                op = payload.get("op")
                item = items_by_id.get(int(job.item_id)) if job.item_id is not None else None
                raw_scope_id = payload.get("scope_id") if payload.get("scope_id") is not None else job.scope_id
                if op == MemoryIndexOperation.DELETE.value and job.item_id is None and raw_scope_id is not None:
                    sid = int(raw_scope_id)
                    gen = str(payload["generation"]) if payload.get("generation") else None
                    scope_delete_specs.append((c, ProjectionDeleteSpec(tenant_id=claim.tenant_id, scope_id=sid, index_generation=gen)))
                    continue
                if op == MemoryIndexOperation.DELETE.value or item is None:
                    sid = int(payload["scope_id"]) if payload.get("scope_id") is not None else (int(job.scope_id) if job.scope_id is not None else None)
                    gen = str(payload["generation"]) if payload.get("generation") else None
                    group_key = (sid, gen)
                    claims_list, ids_list = item_delete_groups.setdefault(group_key, ([], []))
                    claims_list.append(c)
                    if job.item_id is not None:
                        ids_list.append(int(job.item_id))
                    continue
                generation = str(payload.get("generation") or deps.settings.index_generation)
                expected_rev = int(payload.get("revision") or 0)
                if item.is_deleted != 0 or item.state != MemoryItemState.ACTIVE.value:
                    group_key = (int(item.scope_id), generation)
                    claims_list, ids_list = item_delete_groups.setdefault(group_key, ([], []))
                    claims_list.append(c)
                    ids_list.append(int(item.id))
                    continue
                if int(item.revision) != expected_rev:
                    skipped_claims.append((c, "revision_superseded"))
                    continue
                expected_ek = str(payload["expected_embedding_key"]) if payload.get("expected_embedding_key") else None
                search_text = deps.index.build_search_text(subject=item.subject, content=item.content, applies_when=item.applies_when)
                upsert_entries.append((c, item, generation, search_text, expected_ek))

            # 1) 执行范围级删除
            for _c, spec in scope_delete_specs:
                await deps.index.delete_projections(spec)

            # 2) 按 (scope_id, generation) 合并执行条目级删除
            for (sid, gen), (_claims_list, ids_list) in item_delete_groups.items():
                unique_ids = tuple(sorted(set(ids_list)))
                if unique_ids:
                    await deps.index.delete_projections(
                        ProjectionDeleteSpec(tenant_id=claim.tenant_id, scope_id=sid, item_ids=unique_ids, index_generation=gen)
                    )

            # 3) 微批向量化 -> 写入前条件复核源版本/模型代际/审核删除状态/有效证据 -> 条件写入 + 并发删除防复活复核
            verified_upsert_claims: list[MemoryJobClaim] = []
            if upsert_entries:
                models = await resolve_models(deps, claim.tenant_id, background=True)
                vectors: tuple[tuple[float, ...], ...] | None = None
                embedding_key: str | None = None
                if models.embedder is not None:
                    texts = [entry[3] for entry in upsert_entries]
                    batch = await models.embedder.embed(texts, input_type="document")
                    if len(batch.vectors) == len(upsert_entries):
                        vectors = batch.vectors
                        embedding_key = batch.embedding_key

                # 向量生成完成后，先检查当前活跃模型代际，再批量复核源条目版本/状态/作用域归档/有效证据
                current_models = await resolve_models(deps, claim.tenant_id, background=True)
                current_model_key: str | None = None
                if current_models.embedder is not None:
                    raw_mk = getattr(current_models.embedder, "embedding_key", None)
                    if isinstance(raw_mk, str) and raw_mk:
                        current_model_key = raw_mk

                check_ids = sorted({int(item.id) for _c, item, _g, _t, _ek in upsert_entries})
                async with deps.sessions() as db:
                    live_items = {
                        int(row.id): row
                        for row in (
                            await db.scalars(
                                select(MemoryItem).where(
                                    MemoryItem.tenant_id == claim.tenant_id,
                                    MemoryItem.id.in_(check_ids),
                                )
                            )
                        ).all()
                    }
                    scope_ids_needed = sorted({int(item.scope_id) for item in live_items.values()})
                    live_scopes = (
                        {
                            int(s.id): s
                            for s in (
                                await db.scalars(
                                    select(MemoryScope).where(
                                        MemoryScope.tenant_id == claim.tenant_id,
                                        MemoryScope.id.in_(scope_ids_needed),
                                    )
                                )
                            ).all()
                        }
                        if scope_ids_needed
                        else {}
                    )
                    evidence_ok = await valid_evidence_item_ids(db, claim.tenant_id, check_ids)

                records: list[MemoryProjectionRecord] = []
                revoked_by_scope: dict[int, list[int]] = {}
                written_entries: list[tuple[MemoryJobClaim, MemoryItem]] = []
                for idx, (c, item, generation, search_text, expected_ek) in enumerate(upsert_entries):
                    iid = int(item.id)
                    live_item = live_items.get(iid)
                    live_scope = live_scopes.get(int(live_item.scope_id)) if live_item is not None else None
                    if (
                        live_item is None
                        or live_item.is_deleted != 0
                        or live_item.state != MemoryItemState.ACTIVE.value
                        or live_scope is None
                        or live_scope.is_deleted != 0
                        or live_scope.archived
                        or iid not in evidence_ok
                    ):
                        revoked_by_scope.setdefault(int(item.scope_id), []).append(iid)
                        skipped_claims.append((c, "source_unavailable"))
                        continue
                    if int(live_item.revision) != int(item.revision) or int(live_item.scope_id) != int(item.scope_id):
                        skipped_claims.append((c, "revision_superseded"))
                        continue
                    if expected_ek is not None and embedding_key is not None and embedding_key != expected_ek:
                        skipped_claims.append((c, "model_superseded"))
                        continue
                    if current_model_key is not None and embedding_key is not None and embedding_key != current_model_key:
                        skipped_claims.append((c, "model_superseded"))
                        continue
                    records.append(
                        MemoryProjectionRecord(
                            tenant_id=claim.tenant_id,
                            scope_id=int(live_item.scope_id),
                            item_id=iid,
                            revision=int(live_item.revision),
                            index_generation=generation,
                            search_text=search_text,
                            embedding=vectors[idx] if vectors is not None else None,
                            embedding_key=embedding_key if vectors is not None else None,
                        )
                    )
                    written_entries.append((c, live_item))

                if records:
                    await deps.index.upsert_projections(records)
                    # 写入后复核写入窗口内是否发生并发删除/遗忘/撤回，确保已删除条目永不复活
                    written_ids = sorted({int(item.id) for _c, item in written_entries})
                    async with deps.sessions() as db:
                        post_rows = (
                            await db.execute(
                                select(MemoryItem.id, MemoryItem.scope_id, MemoryItem.state, MemoryItem.is_deleted).where(
                                    MemoryItem.tenant_id == claim.tenant_id,
                                    MemoryItem.id.in_(written_ids),
                                )
                            )
                        ).all()
                        post_ev = await valid_evidence_item_ids(db, claim.tenant_id, written_ids)
                    seen_post_ids: set[int] = set()
                    for row_id, row_scope_id, row_state, row_deleted in post_rows:
                        rid = int(row_id)
                        seen_post_ids.add(rid)
                        if row_deleted != 0 or row_state != MemoryItemState.ACTIVE.value or rid not in post_ev:
                            revoked_by_scope.setdefault(int(row_scope_id), []).append(rid)
                    for _c, item in written_entries:
                        if int(item.id) not in seen_post_ids:
                            revoked_by_scope.setdefault(int(item.scope_id), []).append(int(item.id))
                    verified_upsert_claims.extend(c for c, _item in written_entries)

                for r_scope_id, r_ids in revoked_by_scope.items():
                    await deps.index.delete_projections(
                        ProjectionDeleteSpec(tenant_id=claim.tenant_id, scope_id=r_scope_id, item_ids=tuple(sorted(set(r_ids))))
                    )

            # 4) 单事务结算全部批次任务
            async with deps.sessions.begin() as db:
                for c, skip_reason in skipped_claims:
                    await queue.settle_job(db, c, MemoryJobState.SKIPPED, error=skip_reason)
                    settled_ids.add(c.job_id)
                for c, _spec in scope_delete_specs:
                    await queue.settle_job(db, c, MemoryJobState.DONE)
                    settled_ids.add(c.job_id)
                for claims_list, _ids_list in item_delete_groups.values():
                    for c in claims_list:
                        await queue.settle_job(db, c, MemoryJobState.DONE)
                        settled_ids.add(c.job_id)
                for c in verified_upsert_claims:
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


async def list_memory_reconcile_tenant_ids(
    deps: MemoryDeps,
    *,
    after_tenant_id: int = 0,
    limit: int = 20,
) -> list[int]:
    """跨租户分页发现存在记忆条目或投影的租户 ID（升序），供 Worker 周期巡检按游标轮询。"""
    cap = max(1, min(int(limit), 100))
    with system_cross_tenant_scope("memory_reconcile_tenants"):
        async with deps.sessions() as db:
            item_tenants = list(
                (
                    await db.scalars(
                        select(MemoryItem.tenant_id)
                        .where(MemoryItem.tenant_id > int(after_tenant_id), MemoryItem.is_deleted == 0)
                        .distinct()
                        .order_by(MemoryItem.tenant_id.asc())
                        .limit(cap)
                    )
                ).all()
            )
            proj_tenants = list(
                (
                    await db.scalars(
                        select(MemoryProjection.tenant_id)
                        .where(MemoryProjection.tenant_id > int(after_tenant_id), MemoryProjection.is_deleted == 0)
                        .distinct()
                        .order_by(MemoryProjection.tenant_id.asc())
                        .limit(cap)
                    )
                ).all()
            )
    merged = sorted({int(t) for t in (*item_tenants, *proj_tenants) if t is not None})
    return merged[:cap]


async def reconcile_memory_projections(
    deps: MemoryDeps,
    tenant_id: int,
    *,
    scope_ids: Sequence[int] | None = None,
    generation: str | None = None,
    active_embedding_key: str | None = None,
    chunk_size: int = 100,
    max_chunks: int = 20,
    after_item_id: int = 0,
    after_projection_id: int = 0,
    dry_run: bool = False,
) -> ProjectionDriftReport:
    """从源条目与投影双向按稳定主键分段对账：发现缺行、版本落后、模型不符、空向量与孤儿投影，支持仅观测（dry_run）或可重复修复入队。"""
    resolved_gen = generation or deps.settings.index_generation
    resolved_ek = active_embedding_key
    if resolved_ek is None:
        models = await resolve_models(deps, tenant_id, background=True)
        if models.embedder is not None:
            raw_key = getattr(models.embedder, "embedding_key", None)
            if isinstance(raw_key, str) and raw_key:
                resolved_ek = raw_key
            else:
                try:
                    probe = await models.embedder.embed(["probe"], input_type="document")
                    resolved_ek = probe.embedding_key
                except Exception as exc:
                    logger.info("记忆对账探测向量模型失败，按词法/版本/缺行继续对账：{}", type(exc).__name__)

    item_cursor = int(after_item_id)
    proj_cursor = int(after_projection_id)
    totals = {
        "missing": 0,
        "stale": 0,
        "mismatch": 0,
        "null_vec": 0,
        "orphan": 0,
        "enq_upserts": 0,
        "enq_deletes": 0,
        "coalesced": 0,
    }
    has_more_items = True
    has_more_projs = True

    with tenant_scope(tenant_id):
        for _ in range(max(1, int(max_chunks))):
            if not has_more_items and not has_more_projs:
                break
            async with deps.sessions.begin() as db:
                upserts, orphans, chunk_report = await find_projection_drift_chunk(
                    db,
                    tenant_id,
                    index_generation=resolved_gen,
                    active_embedding_key=resolved_ek,
                    scope_ids=scope_ids,
                    after_item_id=item_cursor,
                    after_projection_id=proj_cursor,
                    chunk_size=chunk_size,
                    scan_items=has_more_items,
                    scan_projections=has_more_projs,
                )
                totals["missing"] += chunk_report.missing_count
                totals["stale"] += chunk_report.stale_count
                totals["mismatch"] += chunk_report.embedding_mismatch_count
                totals["null_vec"] += chunk_report.null_vector_count
                totals["orphan"] += chunk_report.orphan_count
                item_cursor = max(item_cursor, chunk_report.next_item_cursor)
                proj_cursor = max(proj_cursor, chunk_report.next_projection_cursor)
                has_more_items = chunk_report.has_more_items
                has_more_projs = chunk_report.has_more_projections

                if not dry_run and (upserts or orphans):
                    enq_u, enq_d, coal = await enqueue_projection_repair_jobs(
                        db,
                        tenant_id=tenant_id,
                        index_generation=resolved_gen,
                        upsert_items=upserts,
                        orphan_projections=orphans,
                        active_embedding_key=resolved_ek,
                    )
                    totals["enq_upserts"] += enq_u
                    totals["enq_deletes"] += enq_d
                    totals["coalesced"] += coal

    if not dry_run and (totals["enq_upserts"] > 0 or totals["enq_deletes"] > 0):
        await notify_worker_wakeup(MEMORY_INDEX_WAKEUP, redis_enabled=deps.settings.redis_enabled)

    return ProjectionDriftReport(
        missing_count=totals["missing"],
        stale_count=totals["stale"],
        embedding_mismatch_count=totals["mismatch"],
        null_vector_count=totals["null_vec"],
        orphan_count=totals["orphan"],
        enqueued_upserts=totals["enq_upserts"],
        enqueued_deletes=totals["enq_deletes"],
        coalesced_in_flight=totals["coalesced"],
        next_item_cursor=item_cursor,
        next_projection_cursor=proj_cursor,
        has_more_items=has_more_items,
        has_more_projections=has_more_projs,
    )


async def rebuild_memory_index(deps: MemoryDeps, tenant_id: int, *, generation: str) -> int:
    """为新索引代号按主键分段循环对账并回填全部生效条目投影任务（不静默截断，支持反复切换与幂等合并）。"""
    total_enqueued = 0
    item_cursor = 0
    proj_cursor = 0
    while True:
        report = await reconcile_memory_projections(
            deps,
            tenant_id,
            generation=generation,
            chunk_size=200,
            max_chunks=50,
            after_item_id=item_cursor,
            after_projection_id=proj_cursor,
            dry_run=False,
        )
        total_enqueued += report.enqueued_upserts + report.enqueued_deletes
        if not report.has_more_items and not report.has_more_projections:
            return total_enqueued
        if report.next_item_cursor == item_cursor and report.next_projection_cursor == proj_cursor:
            return total_enqueued
        item_cursor = report.next_item_cursor
        proj_cursor = report.next_projection_cursor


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
