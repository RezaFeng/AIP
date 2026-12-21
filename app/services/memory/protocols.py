# -*- coding: utf-8 -*-
"""记忆域可热插拔纯叶子协议与注册表（零 DB/服务依赖）。"""

from __future__ import annotations

import asyncio
from collections.abc import Sequence
from dataclasses import dataclass, field
from datetime import datetime
from typing import Any, Literal, NamedTuple, Protocol, runtime_checkable
from app.core.context_budget import DEFAULT_CONTEXT_WINDOW
from app.core.enums.memory import MemoryItemState, MemoryScopeKind
from app.core.registry import PluginRegistry, assert_plugin_registries_mutable

ProposalIntent = Literal["create", "revise"]
MemoryActor = NamedTuple("MemoryActor", [("tenant_id", int), ("user_id", int)])
ScoredMemoryCandidate = NamedTuple(
    "ScoredMemoryCandidate",
    [("scope_id", int), ("item_id", int), ("revision", int), ("lexical_score", float), ("semantic_score", float), ("fused_score", float)],
)
MemoryJobClaim = NamedTuple("MemoryJobClaim", [("job_id", int), ("tenant_id", int), ("kind", str), ("lease_token", str), ("attempts", int)])
ExistingMemoryBrief = NamedTuple("ExistingMemoryBrief", [("item_id", int), ("revision", int), ("kind", str), ("subject", str), ("content", str)])
RerankDocument = NamedTuple("RerankDocument", [("item_id", int), ("text", str)])
EmbeddingBatch = NamedTuple("EmbeddingBatch", [("vectors", tuple[tuple[float, ...], ...]), ("embedding_key", str)])


@dataclass(frozen=True, slots=True)
class MemoryRuntimeSettings:
    enabled: bool = True
    recall_budget_ratio: float = 0.05
    default_context_window: int = DEFAULT_CONTEXT_WINDOW
    search_depth: int = 8
    index_generation: str = "g1"
    query_timeout_seconds: float = 0.3
    rerank_timeout_seconds: float = 0.3
    automation_recall_enabled: bool = False
    job_lease_seconds: int = 120
    job_max_attempts: int = 5
    job_retry_base_seconds: float = 2.0
    extraction_existing_limit: int = 20
    index_backend: str | None = None
    reranker_backend: str | None = None
    extractor_backend: str | None = None
    index_batch_size: int = 32

    def __post_init__(self) -> None:
        if not 0 < self.recall_budget_ratio <= 1:
            raise ValueError("recall_budget_ratio 必须在 (0, 1] 区间")
        if self.default_context_window <= 0 or self.search_depth <= 0 or self.index_batch_size <= 0:
            raise ValueError("default_context_window、search_depth 与 index_batch_size 必须为正整数")


@dataclass(frozen=True, slots=True, order=True)
class ScopeKey:
    kind: str
    subject_key: str
    agent_id: int | None = None

    @classmethod
    def personal(cls, user_id: int) -> ScopeKey:
        return cls(MemoryScopeKind.PERSONAL.value, str(int(user_id)))

    @classmethod
    def agent(cls, user_id: int, agent_id: int) -> ScopeKey:
        return cls(MemoryScopeKind.AGENT.value, str(int(user_id)), int(agent_id))

    @classmethod
    def project(cls, project_id: str) -> ScopeKey:
        return cls(MemoryScopeKind.PROJECT.value, str(project_id))

    @classmethod
    def project_agent(cls, project_id: str, agent_id: int) -> ScopeKey:
        return cls(MemoryScopeKind.PROJECT_AGENT.value, str(project_id), int(agent_id))

    @classmethod
    def space(cls, space_id: str) -> ScopeKey:
        return cls(MemoryScopeKind.SPACE.value, str(space_id))


class ScopedSearchQuery(NamedTuple):
    tenant_id: int
    scope_ids: tuple[int, ...]
    text: str
    index_generation: str
    limit: int
    query_embedding: tuple[float, ...] | None = None
    embedding_key: str | None = None


class VisibleScopeContainer(NamedTuple):
    scope_kind: str
    subject_key: str
    label: str
    can_manage: bool
    archived: bool = False


class WritePolicyContext(NamedTuple):
    scope_kind: str
    learning_mode: str
    kind: str
    origin: str
    long_term: bool
    pref_key: str | None
    has_conflict: bool
    subject: str = ""
    content: str = ""
    applies_when: str | None = None


class ExtractionSourceSnippet(NamedTuple):
    ref: str
    source_type: str
    source_id: str
    source_version: str | None
    speaker: str
    text: str
    occurred_at: datetime | None = None


class ExtractionSourceBatch(NamedTuple):
    tenant_id: int
    scope_id: int
    scope_kind: str
    snippets: tuple[ExtractionSourceSnippet, ...]
    existing: tuple[ExistingMemoryBrief, ...] = ()
    allowed_kinds: tuple[str, ...] = ("preference", "fact", "decision", "experience")


class MemoryProposalDraft(NamedTuple):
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
class MemoryIndexBackend(Protocol):
    name: str

    def build_search_text(self, *, subject: str, content: str, applies_when: str | None) -> str: ...
    async def search(self, query: ScopedSearchQuery) -> list[ScoredMemoryCandidate]: ...


@runtime_checkable
class ScopeContainerAdapter(Protocol):
    scope_kind: str

    async def verify_access(self, db: Any, actor: MemoryActor, subject_key: str, *, manage: bool, lock: bool = False) -> None: ...
    async def list_visible_containers(self, db: Any, actor: MemoryActor) -> Sequence[VisibleScopeContainer]: ...


@runtime_checkable
class WritePolicyPlugin(Protocol):
    name: str

    def decide_state(self, ctx: WritePolicyContext) -> MemoryItemState | None: ...


@runtime_checkable
class MemoryExtractorBackend(Protocol):
    name: str
    version: str

    async def extract(self, batch: ExtractionSourceBatch) -> list[MemoryProposalDraft]: ...


@runtime_checkable
class MemoryRerankerBackend(Protocol):
    @property
    def name(self) -> str: ...
    async def rerank(self, query: str, documents: Sequence[RerankDocument]) -> list[int]: ...


@runtime_checkable
class MemoryEmbedder(Protocol):
    async def embed(self, texts: Sequence[str], *, input_type: Literal["query", "document"]) -> EmbeddingBatch: ...


class NoopReranker:
    name = "noop"

    async def rerank(self, query: str, documents: Sequence[RerankDocument]) -> list[int]:
        del query
        return [d.item_id for d in documents]


@dataclass(frozen=True, slots=True)
class ResolvedMemoryModels:
    embedder: MemoryEmbedder | None = None
    extractor: MemoryExtractorBackend | None = None
    reranker: MemoryRerankerBackend = field(default_factory=NoopReranker)


@runtime_checkable
class MemoryModelResolver(Protocol):
    async def resolve(self, tenant_id: int, *, background: bool) -> ResolvedMemoryModels: ...


class NullMemoryModelResolver:
    async def resolve(self, tenant_id: int, *, background: bool) -> ResolvedMemoryModels:
        del tenant_id, background
        return ResolvedMemoryModels()


async def rerank_with_deadline(reranker: MemoryRerankerBackend, query: str, documents: Sequence[RerankDocument], *, timeout_seconds: float) -> list[int]:
    orig = [d.item_id for d in documents]
    if not documents:
        return orig
    try:
        ordered = await asyncio.wait_for(reranker.rerank(query, documents), timeout=max(0.001, timeout_seconds))
    except Exception:
        return orig
    seen = list(dict.fromkeys(i for i in ordered if i in set(orig)))
    return [*seen, *(i for i in orig if i not in seen)]


_INDEX_BACKENDS: PluginRegistry[str, MemoryIndexBackend] = PluginRegistry("memory.protocols.index_backends")
_PRIMARY_EXTRACTORS: PluginRegistry[str, MemoryExtractorBackend] = PluginRegistry("memory.protocols.primary_extractors")
_RERANKERS: PluginRegistry[str, MemoryRerankerBackend] = PluginRegistry("memory.protocols.rerankers", initial={"noop": NoopReranker()})
_SCOPE_ADAPTERS: PluginRegistry[str, ScopeContainerAdapter] = PluginRegistry("memory.protocols.scope_adapters")
_WRITE_POLICY_PLUGINS: PluginRegistry[str, WritePolicyPlugin] = PluginRegistry("memory.protocols.write_policy_plugins")
register_memory_index_backend, unregister_memory_index_backend = _INDEX_BACKENDS.register, _INDEX_BACKENDS.unregister
register_memory_extractor, unregister_memory_extractor = _PRIMARY_EXTRACTORS.register, _PRIMARY_EXTRACTORS.unregister
get_scope_container_adapter, has_memory_reranker = _SCOPE_ADAPTERS.get, _RERANKERS.__contains__
unregister_write_policy_plugin, iter_write_policy_plugins = _WRITE_POLICY_PLUGINS.unregister, _WRITE_POLICY_PLUGINS.values


def get_memory_extractor(name: str | None = None) -> MemoryExtractorBackend | None:
    return None if name is None else _PRIMARY_EXTRACTORS.get(name)


def _req(reg: PluginRegistry[str, Any], name: str, label: str) -> Any:
    if (b := reg.get(name)) is None:
        raise LookupError(f"未注册的记忆{label}插件: {name}")
    return b


def get_memory_index_backend(name: str) -> MemoryIndexBackend:
    return _req(_INDEX_BACKENDS, name, "检索")


def get_memory_reranker(name: str) -> MemoryRerankerBackend:
    return _req(_RERANKERS, name, "重排")


def register_scope_container_adapter(adapter: ScopeContainerAdapter) -> None:
    assert_plugin_registries_mutable()
    _SCOPE_ADAPTERS.register(adapter.scope_kind, adapter)


def register_write_policy_plugin(plugin: WritePolicyPlugin) -> None:
    assert_plugin_registries_mutable()
    _WRITE_POLICY_PLUGINS.register(plugin.name, plugin)
