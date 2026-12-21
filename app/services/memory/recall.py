# -*- coding: utf-8 -*-
"""记忆域召回链路：作用域解析、插件索引检索、权威表二次核验、重排、预算裁剪与向量漂移自愈。"""

from __future__ import annotations

import asyncio
from collections.abc import Mapping
from dataclasses import dataclass, replace
from typing import NamedTuple
from loguru import logger
from sqlalchemy.ext.asyncio import AsyncSession
from app.core.context_budget import estimate_tokens
from app.core.tenant import tenant_scope
from app.models.memory import MemoryItem, MemoryScope
from app.models.run import AgentRun
from app.services.memory.policy import SCOPE_PRIORITY, readable_scope_map, resolve_run_access_plan
import app.services.memory.protocols as mp
import app.services.memory.store_pg as spg
from app.services.runtime.streaming.bus import notify_worker_wakeup


def recall_budget_tokens(context_window: int | None, settings: mp.MemoryRuntimeSettings) -> int:
    return max(1, int((int(context_window) if context_window and context_window > 0 else settings.default_context_window) * settings.recall_budget_ratio))


def format_memory_line(kind: str, subject: str, content: str, applies_when: str | None) -> str:
    return f"{f'[{kind}] {subject}'.strip()}：{content}" + (f"（适用：{applies_when}）" if applies_when else "")


RecalledMemory = NamedTuple(
    "RecalledMemory",
    [
        ("item_id", int),
        ("scope_id", int),
        ("scope_kind", str),
        ("revision", int),
        ("kind", str),
        ("subject", str),
        ("content", str),
        ("applies_when", str | None),
        ("pinned", bool),
        ("lexical_score", float),
        ("semantic_score", float),
        ("fused_score", float),
        ("tokens", int),
    ],
)


@dataclass(frozen=True, slots=True)
class RecallResult:
    items: tuple[RecalledMemory, ...] = ()
    budget_tokens: int = 0
    used_tokens: int = 0
    semantic_enabled: bool = False


async def resolve_models(deps: spg.MemoryDeps, tenant_id: int, *, background: bool) -> mp.ResolvedMemoryModels:
    try:
        return await deps.model_resolver.resolve(tenant_id, background=background)
    except Exception as exc:
        logger.warning("记忆模型解析失败，降级纯词法：{}", type(exc).__name__)
        return mp.ResolvedMemoryModels()


async def _load_run_scopes(db: AsyncSession, run_id: str, tenant_id: int, settings: mp.MemoryRuntimeSettings) -> dict[int, MemoryScope] | None:
    run = await db.get(AgentRun, run_id)
    return None if (run is None or int(run.tenant_id) != tenant_id) else await readable_scope_map(db, await resolve_run_access_plan(db, run, settings=settings))


async def recall_in_scopes(
    deps: spg.MemoryDeps, tenant_id: int, scopes: Mapping[int, MemoryScope], query: str, *, budget_tokens: int
) -> tuple[RecallResult, dict[int, mp.ScoredMemoryCandidate]]:
    s, scope_ids = deps.settings, tuple(sorted(scopes))
    if not scope_ids:
        return RecallResult(budget_tokens=budget_tokens), {}
    models, qvec, emb_key, cands = await resolve_models(deps, tenant_id, background=False), None, None, []
    if models.embedder is not None and query.strip():
        try:
            batch = await asyncio.wait_for(models.embedder.embed([query], input_type="query"), timeout=s.query_timeout_seconds)
            if batch.vectors:
                qvec, emb_key = batch.vectors[0], batch.embedding_key
        except Exception as exc:
            logger.info("记忆问题向量化超时或失败，降级纯词法：{}", type(exc).__name__)
    if query.strip():
        try:
            cands = await asyncio.wait_for(
                deps.index.search(mp.ScopedSearchQuery(tenant_id, scope_ids, query, s.index_generation, s.search_depth, qvec, emb_key)),
                timeout=s.query_timeout_seconds,
            )
        except Exception as exc:
            logger.info("记忆检索插件超时或失败，仅保留常驻条目：{}", type(exc).__name__)
    stale = False
    with tenant_scope(tenant_id):
        async with deps.sessions() as db:
            residents, verified = await spg.load_resident_items(db, tenant_id, scope_ids), await spg.verify_recallable_items(db, tenant_id, scope_ids, cands)
            if emb_key is not None:
                try:
                    stale = await spg.has_stale_embedding_items(db, tenant_id, scope_ids, active_embedding_key=emb_key)
                except Exception as exc:
                    logger.debug("向量陈旧状态探测跳过：{}", type(exc).__name__)
    if stale and emb_key is not None:
        try:
            with tenant_scope(tenant_id):
                async with deps.sessions.begin() as db:
                    created, _, _ = await spg.enqueue_stale_embeddings(
                        db,
                        tenant_id,
                        scope_ids,
                        generation=s.index_generation,
                        active_embedding_key=emb_key,
                        max_items=min(16, max(1, int(s.index_batch_size))),
                    )
            if created > 0:
                await notify_worker_wakeup(spg.MEMORY_INDEX_WAKEUP)
        except Exception as exc:
            logger.warning("记忆向量回填补建入队失败：{}", type(exc).__name__)
    res_ids, by_item, searched = {int(r.id) for r in residents}, {}, []
    for c in cands:
        row: MemoryItem | None = verified.get(c.item_id)
        if row is not None and c.item_id not in by_item and c.revision == int(row.revision) and c.scope_id == int(row.scope_id):
            by_item[c.item_id] = c
            if c.item_id not in res_ids:
                searched.append(row)
    if len(searched) > 1:
        rr = mp.get_memory_reranker(s.reranker_backend) if (s.reranker_backend and mp.has_memory_reranker(s.reranker_backend)) else models.reranker
        docs = [mp.RerankDocument(int(r.id), format_memory_line(r.kind, r.subject, r.content, r.applies_when)) for r in searched]
        order = {iid: pos for pos, iid in enumerate(await mp.rerank_with_deadline(rr, query, docs, timeout_seconds=s.rerank_timeout_seconds))}
        searched.sort(key=lambda r: order[int(r.id)])
    residents.sort(key=lambda r: (SCOPE_PRIORITY.get(scopes[int(r.scope_id)].kind, 9), -int(r.id)))
    picked, used = [], 0
    for row, resident in [*((r, True) for r in residents), *((r, False) for r in searched)]:
        cost = max(1, estimate_tokens(format_memory_line(row.kind, row.subject, row.content, row.applies_when)))
        if used + cost <= budget_tokens:
            c = by_item.get(int(row.id))
            picked.append(
                RecalledMemory(
                    int(row.id),
                    int(row.scope_id),
                    scopes[int(row.scope_id)].kind,
                    int(row.revision),
                    row.kind,
                    row.subject,
                    row.content,
                    row.applies_when,
                    resident,
                    c.lexical_score if c else 0.0,
                    c.semantic_score if c else 0.0,
                    c.fused_score if c else 0.0,
                    cost,
                )
            )
            used += cost
    return RecallResult(tuple(picked), budget_tokens, used, qvec is not None), by_item


async def recall_for_run(deps: spg.MemoryDeps, run_id: str, *, tenant_id: int, query: str, context_window: int | None) -> RecallResult:
    budget = recall_budget_tokens(context_window, deps.settings)
    with tenant_scope(tenant_id):
        async with deps.sessions() as db:
            if (scopes := await _load_run_scopes(db, run_id, tenant_id, deps.settings)) is None:
                return RecallResult(budget_tokens=budget)
    return (await recall_in_scopes(deps, tenant_id, scopes, query, budget_tokens=budget))[0]


async def reverify_recall_for_run(deps: spg.MemoryDeps, run_id: str, *, tenant_id: int, previous: RecallResult) -> RecallResult:
    with tenant_scope(tenant_id):
        async with deps.sessions() as db:
            if (scopes := await _load_run_scopes(db, run_id, tenant_id, deps.settings)) is None:
                return RecallResult(budget_tokens=previous.budget_tokens)
            cands = [mp.ScoredMemoryCandidate(m.scope_id, m.item_id, m.revision, m.lexical_score, m.semantic_score, m.fused_score) for m in previous.items]
            verified = await spg.verify_recallable_items(db, tenant_id, scopes, cands)
    kept = tuple(m for m in previous.items if m.item_id in verified)
    return replace(previous, items=kept, used_tokens=sum(m.tokens for m in kept))
