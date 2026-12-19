# -*- coding: utf-8 -*-
"""记忆域召回协调器：作用域解析、插件索引检索、权威表二次核验、重排、预算裁剪与向量漂移自愈。"""

from __future__ import annotations

import asyncio
from collections.abc import Mapping
from dataclasses import dataclass, replace

from loguru import logger

from app.core.context_budget import estimate_tokens
from app.core.tenant import tenant_scope
from app.models.memory import MemoryItem, MemoryScope
from app.models.run import AgentRun
from app.services.memory.policy import SCOPE_PRIORITY, readable_scope_map, resolve_run_access_plan
from app.services.memory.protocols import (
    MemoryRerankerBackend,
    MemoryRuntimeSettings,
    RerankDocument,
    ResolvedMemoryModels,
    ScopedSearchQuery,
    ScoredMemoryCandidate,
    get_memory_reranker,
    has_memory_reranker,
    rerank_with_deadline,
)
from app.services.memory.store_pg import (
    MEMORY_INDEX_WAKEUP,
    MemoryDeps,
    enqueue_embedding_key_rebuilds,
)
from app.services.runtime.streaming.bus import notify_worker_wakeup


def recall_budget_tokens(context_window: int | None, settings: MemoryRuntimeSettings) -> int:
    """召回 Token 预算：按模型上下文窗口动态比例计算，未知窗口使用保守默认窗口。"""
    window = int(context_window) if context_window and context_window > 0 else settings.default_context_window
    return max(1, int(window * settings.recall_budget_ratio))


def format_memory_line(kind: str, subject: str, content: str, applies_when: str | None) -> str:
    """单条记忆的模型可读文本。"""
    head = f"[{kind}] {subject}".strip()
    tail = f"（适用：{applies_when}）" if applies_when else ""
    return f"{head}：{content}{tail}"


@dataclass(frozen=True, slots=True)
class RecalledMemory:
    """回表核验后可出站的记忆条目。"""

    item_id: int
    scope_id: int
    scope_kind: str
    revision: int
    kind: str
    subject: str
    content: str
    applies_when: str | None
    pinned: bool
    lexical_score: float
    semantic_score: float
    fused_score: float
    tokens: int


@dataclass(frozen=True, slots=True)
class RecallResult:
    """一次召回的核验结果与预算使用。"""

    items: tuple[RecalledMemory, ...] = ()
    budget_tokens: int = 0
    used_tokens: int = 0
    semantic_enabled: bool = False


async def resolve_models(deps: MemoryDeps, tenant_id: int, *, background: bool) -> ResolvedMemoryModels:
    try:
        return await deps.model_resolver.resolve(tenant_id, background=background)
    except Exception as exc:
        logger.warning("记忆模型解析失败，降级纯词法：{}", type(exc).__name__)
        return ResolvedMemoryModels()


def _select_reranker(models: ResolvedMemoryModels, settings: MemoryRuntimeSettings) -> MemoryRerankerBackend:
    if settings.reranker_backend and has_memory_reranker(settings.reranker_backend):
        return get_memory_reranker(settings.reranker_backend)
    return models.reranker


class RecallCoordinator:
    """记忆召回协调器：无事务内远程调用，支持插件检索、二次回表核验、Rerank 与向量键漂移自愈。"""

    def __init__(self, deps: MemoryDeps) -> None:
        self._deps = deps

    async def recall_in_scopes(
        self,
        tenant_id: int,
        scopes: Mapping[int, MemoryScope],
        query: str,
        *,
        budget_tokens: int,
    ) -> tuple[RecallResult, dict[int, ScoredMemoryCandidate]]:
        deps = self._deps
        settings = deps.settings
        scope_ids = tuple(sorted(scopes))
        if not scope_ids:
            return RecallResult(budget_tokens=budget_tokens), {}

        models = await resolve_models(deps, tenant_id, background=False)
        query_vec: tuple[float, ...] | None = None
        embedding_key: str | None = None
        if models.embedder is not None and query.strip():
            try:
                batch = await asyncio.wait_for(
                    models.embedder.embed([query], input_type="query"),
                    timeout=settings.query_timeout_seconds,
                )
                if batch.vectors:
                    query_vec, embedding_key = batch.vectors[0], batch.embedding_key
            except Exception as exc:
                logger.info("记忆问题向量化超时或失败，降级纯词法：{}", type(exc).__name__)

        candidates: list[ScoredMemoryCandidate] = []
        if query.strip():
            try:
                candidates = await asyncio.wait_for(
                    deps.index.search(
                        ScopedSearchQuery(
                            tenant_id=tenant_id,
                            scope_ids=scope_ids,
                            text=query,
                            index_generation=settings.index_generation,
                            limit=settings.search_depth,
                            query_embedding=query_vec,
                            embedding_key=embedding_key,
                        )
                    ),
                    timeout=settings.query_timeout_seconds,
                )
            except Exception as exc:
                logger.info("记忆检索插件超时或失败，仅保留常驻条目：{}", type(exc).__name__)

        store = deps.store_backend
        mismatch_detected = False
        uses_pg_projection = bool(getattr(deps.index, "uses_projection_table", False))
        with tenant_scope(tenant_id):
            async with deps.sessions() as db:
                residents = await store.load_resident_items(db, tenant_id, scope_ids)
                verified = await store.verify_recallable_items(db, tenant_id, scope_ids, candidates)
                if embedding_key is not None and uses_pg_projection:
                    try:
                        mismatch_detected = await store.has_embedding_key_mismatch(
                            db,
                            tenant_id,
                            scope_ids,
                            index_generation=settings.index_generation,
                            active_embedding_key=embedding_key,
                        )
                    except Exception as exc:
                        logger.debug("向量键漂移探测跳过：{}", type(exc).__name__)

        if mismatch_detected and embedding_key is not None:
            await self._trigger_embedding_rebuild(tenant_id, scope_ids, active_embedding_key=embedding_key)

        resident_ids = {int(r.id) for r in residents}
        by_item: dict[int, ScoredMemoryCandidate] = {}
        searched: list[MemoryItem] = []
        for cand in candidates:
            row = verified.get(cand.item_id)
            if row is None or cand.item_id in by_item or cand.revision != int(row.revision) or cand.scope_id != int(row.scope_id):
                continue
            by_item[cand.item_id] = cand
            if cand.item_id not in resident_ids:
                searched.append(row)

        if len(searched) > 1:
            reranker = _select_reranker(models, settings)
            order = await rerank_with_deadline(
                reranker,
                query,
                [RerankDocument(item_id=int(r.id), text=format_memory_line(r.kind, r.subject, r.content, r.applies_when)) for r in searched],
                timeout_seconds=settings.rerank_timeout_seconds,
            )
            index_of = {item_id: pos for pos, item_id in enumerate(order)}
            searched.sort(key=lambda r: index_of[int(r.id)])

        residents.sort(key=lambda r: (SCOPE_PRIORITY.get(scopes[int(r.scope_id)].kind, 9), -int(r.id)))
        picked: list[RecalledMemory] = []
        used = 0
        for row, resident in [*((r, True) for r in residents), *((r, False) for r in searched)]:
            line = format_memory_line(row.kind, row.subject, row.content, row.applies_when)
            cost = max(1, estimate_tokens(line))
            if used + cost > budget_tokens:
                continue
            cand = by_item.get(int(row.id))
            picked.append(
                RecalledMemory(
                    item_id=int(row.id),
                    scope_id=int(row.scope_id),
                    scope_kind=scopes[int(row.scope_id)].kind,
                    revision=int(row.revision),
                    kind=row.kind,
                    subject=row.subject,
                    content=row.content,
                    applies_when=row.applies_when,
                    pinned=resident,
                    lexical_score=cand.lexical_score if cand else 0.0,
                    semantic_score=cand.semantic_score if cand else 0.0,
                    fused_score=cand.fused_score if cand else 0.0,
                    tokens=cost,
                )
            )
            used += cost
        return RecallResult(items=tuple(picked), budget_tokens=budget_tokens, used_tokens=used, semantic_enabled=query_vec is not None), by_item

    async def _trigger_embedding_rebuild(self, tenant_id: int, scope_ids: tuple[int, ...], *, active_embedding_key: str) -> None:
        """检测到当前活跃 embedding_key 与范围内源条目投影存在缺行/漂移时，仅记录有界修复提示（常数级 SQL 开销）。"""
        deps = self._deps
        created = 0
        hint_limit = min(16, max(1, int(deps.settings.index_batch_size)))
        try:
            with tenant_scope(tenant_id):
                async with deps.sessions.begin() as db:
                    created = await enqueue_embedding_key_rebuilds(
                        db,
                        tenant_id,
                        scope_ids,
                        index_generation=deps.settings.index_generation,
                        active_embedding_key=active_embedding_key,
                        max_items=hint_limit,
                    )
            if created > 0:
                await notify_worker_wakeup(MEMORY_INDEX_WAKEUP, redis_enabled=deps.settings.redis_enabled)
                logger.info(
                    "检测到记忆投影缺失或向量模型漂移，已登记有界修复提示 tenant_id={} scopes={} key={} jobs={}",
                    tenant_id,
                    len(scope_ids),
                    active_embedding_key,
                    created,
                )
        except Exception as exc:
            logger.warning("记忆向量漂移补建入队失败：{}", type(exc).__name__)

    async def recall_for_run(self, run_id: str, *, tenant_id: int, query: str, context_window: int | None) -> RecallResult:
        deps = self._deps
        budget = recall_budget_tokens(context_window, deps.settings)
        with tenant_scope(tenant_id):
            async with deps.sessions() as db:
                run = await db.get(AgentRun, run_id)
                if run is None or int(run.tenant_id) != tenant_id:
                    return RecallResult(budget_tokens=budget)
                plan = await resolve_run_access_plan(db, run, settings=deps.settings)
                scopes = await readable_scope_map(db, plan)
        result, _ = await self.recall_in_scopes(tenant_id, scopes, query, budget_tokens=budget)
        return result

    async def reverify_recall_for_run(self, run_id: str, *, tenant_id: int, previous: RecallResult) -> RecallResult:
        deps = self._deps
        store = deps.store_backend
        with tenant_scope(tenant_id):
            async with deps.sessions() as db:
                run = await db.get(AgentRun, run_id)
                if run is None or int(run.tenant_id) != tenant_id:
                    return RecallResult(budget_tokens=previous.budget_tokens)
                plan = await resolve_run_access_plan(db, run, settings=deps.settings)
                scopes = await readable_scope_map(db, plan)
                verified = await store.verify_recallable_items(
                    db,
                    tenant_id,
                    scopes,
                    [ScoredMemoryCandidate(m.scope_id, m.item_id, m.revision, m.lexical_score, m.semantic_score, m.fused_score) for m in previous.items],
                )
        kept = tuple(m for m in previous.items if m.item_id in verified)
        return replace(previous, items=kept, used_tokens=sum(m.tokens for m in kept))


async def recall_in_scopes(
    deps: MemoryDeps,
    tenant_id: int,
    scopes: Mapping[int, MemoryScope],
    query: str,
    *,
    budget_tokens: int,
) -> tuple[RecallResult, dict[int, ScoredMemoryCandidate]]:
    """在已授权范围集合内执行检索、回表核验、可选重排与预算裁剪。"""
    return await RecallCoordinator(deps).recall_in_scopes(tenant_id, scopes, query, budget_tokens=budget_tokens)


async def recall_for_run(deps: MemoryDeps, run_id: str, *, tenant_id: int, query: str, context_window: int | None) -> RecallResult:
    """按运行授权召回记忆：短事务解析计划与范围后立即释放连接，检索与模型调用均在事务外。"""
    return await RecallCoordinator(deps).recall_for_run(run_id, tenant_id=tenant_id, query=query, context_window=context_window)


async def reverify_recall_for_run(deps: MemoryDeps, run_id: str, *, tenant_id: int, previous: RecallResult) -> RecallResult:
    """同一运行多步请求复用已选候选：按当前授权重新回表核验 ID 与修订号。"""
    return await RecallCoordinator(deps).reverify_recall_for_run(run_id, tenant_id=tenant_id, previous=previous)
