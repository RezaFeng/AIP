# -*- coding: utf-8 -*-
"""记忆域可热插拔纯叶子协议：检索索引、提炼、重排、向量化与模型解析器契约及进程内注册表。

本模块零数据库、零 ORM、零跨服务依赖。插件只返回引用句柄（范围 ID、条目 ID、修订号与分数），
严禁返回正文；内核拿到候选后必须回权威表二次核验租户、范围、状态、修订号、有效期与来源。
"""

from __future__ import annotations

import asyncio
from collections.abc import Sequence
from dataclasses import dataclass, field
from datetime import datetime
from typing import Literal, Protocol, runtime_checkable

ProposalIntent = Literal["create", "revise"]


@dataclass(frozen=True, slots=True)
class MemoryProjectionRecord:
    """单条可检索派生投影（条目文本与可选向量，不含权限信息以外的业务字段）。"""

    tenant_id: int
    scope_id: int
    item_id: int
    revision: int
    index_generation: str
    search_text: str
    embedding: tuple[float, ...] | None = None
    embedding_key: str | None = None


@dataclass(frozen=True, slots=True)
class ScopedSearchQuery:
    """绑定服务端授权范围集合的检索请求；插件不得扩大范围。"""

    tenant_id: int
    scope_ids: tuple[int, ...]
    text: str
    index_generation: str
    limit: int
    query_embedding: tuple[float, ...] | None = None
    embedding_key: str | None = None


@dataclass(frozen=True, slots=True)
class ScoredMemoryCandidate:
    """检索插件返回的唯一合法结果形态：仅引用元组与分数，严禁携带正文。"""

    scope_id: int
    item_id: int
    revision: int
    lexical_score: float
    semantic_score: float
    fused_score: float


@runtime_checkable
class MemoryIndexBackend(Protocol):
    """可替换检索索引协议：按范围、条目 ID、修订号与索引代号幂等维护并检索。"""

    @property
    def name(self) -> str: ...

    async def upsert_projections(self, records: Sequence[MemoryProjectionRecord]) -> None: ...

    async def delete_projections(self, tenant_id: int, item_ids: Sequence[int], *, index_generation: str | None = None) -> None: ...

    async def search(self, query: ScopedSearchQuery) -> list[ScoredMemoryCandidate]: ...


@dataclass(frozen=True, slots=True)
class ExtractionSourceSnippet:
    """提炼输入中带编号的单条来源片段。"""

    ref: str
    source_type: str
    source_id: str
    source_version: str | None
    speaker: str
    text: str
    occurred_at: datetime | None = None


@dataclass(frozen=True, slots=True)
class ExistingMemoryBrief:
    """供提炼比对的同范围已生效条目摘要。"""

    item_id: int
    revision: int
    kind: str
    subject: str
    content: str


@dataclass(frozen=True, slots=True)
class ExtractionSourceBatch:
    """单一范围内允许使用的来源批次。"""

    tenant_id: int
    scope_id: int
    scope_kind: str
    snippets: tuple[ExtractionSourceSnippet, ...]
    existing: tuple[ExistingMemoryBrief, ...] = ()
    allowed_kinds: tuple[str, ...] = ("preference", "fact", "decision", "experience")


@dataclass(frozen=True, slots=True)
class MemoryProposalDraft:
    """提炼插件输出的候选建议（外部数据，无落库权，由内核策略决定去向）。"""

    kind: str
    subject: str
    claim: str
    source_refs: tuple[str, ...]
    intent: ProposalIntent = "create"
    applies_when: str | None = None
    valid_from: datetime | None = None
    valid_to: datetime | None = None
    replaces_item_id: int | None = None
    pref_key: str | None = None
    long_term: bool = False
    confidence: float | None = None


@runtime_checkable
class MemoryExtractorBackend(Protocol):
    """可替换提炼协议：单范围带编号证据进入，返回零到多条建议，无落库权。"""

    @property
    def name(self) -> str: ...

    @property
    def version(self) -> str: ...

    async def extract(self, batch: ExtractionSourceBatch) -> list[MemoryProposalDraft]: ...


@dataclass(frozen=True, slots=True)
class RerankDocument:
    """重排输入文档（内核回表核验后的正文，仅在进程内传递给重排器）。"""

    item_id: int
    text: str


@runtime_checkable
class MemoryRerankerBackend(Protocol):
    """可替换重排协议：返回条目 ID 排序；超时或失败必须由调用方回退到原顺序。"""

    @property
    def name(self) -> str: ...

    async def rerank(self, query: str, documents: Sequence[RerankDocument]) -> list[int]: ...


class NoopReranker:
    """默认空重排器：保持检索融合顺序。"""

    name = "noop"

    async def rerank(self, query: str, documents: Sequence[RerankDocument]) -> list[int]:
        del query
        return [doc.item_id for doc in documents]


async def rerank_with_deadline(
    reranker: MemoryRerankerBackend,
    query: str,
    documents: Sequence[RerankDocument],
    *,
    timeout_seconds: float,
) -> list[int]:
    """带硬超时调用重排器；超时、异常或返回非法 ID 时回退原顺序。"""
    original = [doc.item_id for doc in documents]
    if not documents:
        return original
    try:
        ordered = await asyncio.wait_for(reranker.rerank(query, documents), timeout=max(0.001, timeout_seconds))
    except Exception:
        return original
    allowed = set(original)
    seen: list[int] = []
    for item_id in ordered:
        if item_id in allowed and item_id not in seen:
            seen.append(item_id)
    seen.extend(item_id for item_id in original if item_id not in seen)
    return seen


@dataclass(frozen=True, slots=True)
class EmbeddingBatch:
    """向量化结果与模型标识。"""

    vectors: tuple[tuple[float, ...], ...]
    embedding_key: str


@runtime_checkable
class MemoryEmbedder(Protocol):
    """向量化协议。"""

    async def embed(self, texts: Sequence[str], *, input_type: Literal["query", "document"]) -> EmbeddingBatch: ...


@dataclass(frozen=True, slots=True)
class ResolvedMemoryModels:
    """租户当前可用的记忆模型组合；缺失向量模型时检索自动降级纯词法。"""

    embedder: MemoryEmbedder | None = None
    extractor: MemoryExtractorBackend | None = None
    reranker: MemoryRerankerBackend = field(default_factory=NoopReranker)


@runtime_checkable
class MemoryModelResolver(Protocol):
    """按租户解析记忆所需模型；background=True 表示后台提炼与向量化请求。"""

    async def resolve(self, tenant_id: int, *, background: bool) -> ResolvedMemoryModels: ...


class NullMemoryModelResolver:
    """无模型解析器：纯词法检索、不提炼。"""

    async def resolve(self, tenant_id: int, *, background: bool) -> ResolvedMemoryModels:
        del tenant_id, background
        return ResolvedMemoryModels()


_INDEX_BACKENDS: dict[str, MemoryIndexBackend] = {}
_SHADOW_EXTRACTORS: dict[str, MemoryExtractorBackend] = {}
_RERANKERS: dict[str, MemoryRerankerBackend] = {"noop": NoopReranker()}


def register_memory_index_backend(name: str, backend: MemoryIndexBackend) -> None:
    """幂等注册检索索引插件。"""
    _INDEX_BACKENDS[name] = backend


def get_memory_index_backend(name: str) -> MemoryIndexBackend:
    """按名称获取已注册检索索引插件。"""
    try:
        return _INDEX_BACKENDS[name]
    except KeyError:
        raise LookupError(f"未注册的记忆检索插件: {name}") from None


def register_shadow_memory_extractor(name: str, backend: MemoryExtractorBackend) -> None:
    """注册影子提炼插件：与主插件对相同来源并行评测，结果只记录计数，无落库权。"""
    _SHADOW_EXTRACTORS[name] = backend


def unregister_shadow_memory_extractor(name: str) -> None:
    """注销影子提炼插件。"""
    _SHADOW_EXTRACTORS.pop(name, None)


def iter_shadow_memory_extractors() -> tuple[MemoryExtractorBackend, ...]:
    """列出全部影子提炼插件。"""
    return tuple(_SHADOW_EXTRACTORS.values())


def register_memory_reranker(name: str, backend: MemoryRerankerBackend) -> None:
    """注册重排插件。"""
    _RERANKERS[name] = backend


def get_memory_reranker(name: str) -> MemoryRerankerBackend:
    """按名称获取重排插件。"""
    try:
        return _RERANKERS[name]
    except KeyError:
        raise LookupError(f"未注册的记忆重排插件: {name}") from None
