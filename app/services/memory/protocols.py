# -*- coding: utf-8 -*-
"""记忆域可热插拔纯叶子协议：检索索引、存储、任务队列、范围容器、写入门禁、提炼、重排、向量化与注册表。

本模块零数据库、零 ORM、零跨服务依赖。插件只返回引用句柄（范围 ID、条目 ID、修订号与分数），
严禁返回正文；内核拿到候选后必须回权威表二次核验租户、范围、状态、修订号、有效期与来源。
"""

from __future__ import annotations

import asyncio
from collections.abc import Iterable, Mapping, Sequence
from dataclasses import dataclass, field
from datetime import datetime
from typing import Any, Literal, Protocol, runtime_checkable

from app.core.enums.memory import MemoryItemState, MemoryJobKind, MemoryJobState, MemoryKind, MemoryScopeKind

ProposalIntent = Literal["create", "revise"]


@dataclass(frozen=True, slots=True)
class MemoryRuntimeSettings:
    """记忆域运行参数（由启动入口从平台配置映射注入；服务层不读取全局配置）。"""

    enabled: bool = True
    recall_budget_ratio: float = 0.05
    default_context_window: int = 8192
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
    redis_enabled: bool = False

    def __post_init__(self) -> None:
        if not 0 < self.recall_budget_ratio <= 1:
            raise ValueError("recall_budget_ratio 必须在 (0, 1] 区间")
        if self.default_context_window <= 0 or self.search_depth <= 0:
            raise ValueError("default_context_window 与 search_depth 必须为正整数")
        if self.index_batch_size <= 0:
            raise ValueError("index_batch_size 必须为正整数")


@dataclass(frozen=True, slots=True)
class MemoryActor:
    """记忆管理接口调用者（由鉴权上下文构造，禁止客户端指定）。"""

    tenant_id: int
    user_id: int


@dataclass(frozen=True, slots=True, order=True)
class ScopeKey:
    """强类型记忆归属键（租户之下的唯一范围坐标）。"""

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
class ProjectionDeleteSpec:
    """检索投影删除规格（支持按范围或条目列表清理，兼容外部向量库按 tenant_id/scope_id 分片删除）。"""

    tenant_id: int
    scope_id: int | None = None
    item_ids: tuple[int, ...] = ()
    index_generation: str | None = None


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

    def build_search_text(self, *, subject: str, content: str, applies_when: str | None) -> str: ...

    async def upsert_projections(self, records: Sequence[MemoryProjectionRecord]) -> None: ...

    async def delete_projections(self, spec: ProjectionDeleteSpec) -> None: ...

    async def search(self, query: ScopedSearchQuery) -> list[ScoredMemoryCandidate]: ...


@dataclass(frozen=True, slots=True)
class VisibleScopeContainer:
    """容器适配器返回的当前用户可见范围容器摘要（用于总览聚合与跨范围发现）。"""

    scope_kind: str
    subject_key: str
    label: str
    can_manage: bool
    archived: bool = False


@runtime_checkable
class ScopeContainerAdapter(Protocol):
    """可插拔范围容器适配器：解耦记忆内核对 projects / spaces / agents 具体服务的硬编码依赖。"""

    @property
    def scope_kind(self) -> str: ...

    async def verify_access(self, db: Any, actor: MemoryActor, subject_key: str, *, manage: bool, lock: bool = False) -> None: ...

    async def list_visible_containers(self, db: Any, actor: MemoryActor) -> Sequence[VisibleScopeContainer]: ...


@dataclass(frozen=True, slots=True)
class WritePolicyContext:
    """写入门禁插件上下文：包含范围、策略、内容与冲突判定。"""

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


@runtime_checkable
class WritePolicyPlugin(Protocol):
    """可插拔写入门禁与合规审查插件。

    返回值语义：
    - 返回 ``MemoryItemState.ACTIVE`` 或 ``MemoryItemState.PENDING_REVIEW``：强制采用该写入态；
    - 返回 ``MemoryItemState.REJECTED``（或其他终态）：拦截本次写入（内核按 skipped 跳过，不落库）；
    - 返回 ``None``：交由后续插件或内置默认策略决定。
    """

    @property
    def name(self) -> str: ...

    def decide_state(self, ctx: WritePolicyContext) -> MemoryItemState | None: ...


@dataclass(frozen=True, slots=True)
class MemoryJobClaim:
    """已领取的记忆任务句柄（只含引用，执行期在租户作用域内回表）。"""

    job_id: int
    tenant_id: int
    kind: str
    lease_token: str
    attempts: int


@runtime_checkable
class MemoryStoreBackend(Protocol):
    """记忆权威存储协议：抽象范围、条目、证据读写与服务端过滤分页。"""

    async def load_scopes(self, db: Any, tenant_id: int, keys: Iterable[ScopeKey]) -> dict[ScopeKey, Any]: ...

    async def get_or_create_scope(self, db: Any, tenant_id: int, key: ScopeKey, *, owner_user_id: int | None) -> Any: ...

    async def list_items_in_scope(
        self,
        db: Any,
        tenant_id: int,
        scope_id: int,
        *,
        states: Sequence[str],
        kind: MemoryKind | None,
        q: str | None,
        page: int,
        page_size: int,
    ) -> tuple[list[Any], int]: ...

    async def verify_recallable_items(
        self,
        db: Any,
        tenant_id: int,
        allowed_scope_ids: Iterable[int],
        candidates: Sequence[ScoredMemoryCandidate],
    ) -> dict[int, Any]: ...

    async def load_resident_items(self, db: Any, tenant_id: int, scope_ids: Sequence[int]) -> list[Any]: ...

    async def archive_container_scopes(
        self,
        db: Any,
        *,
        tenant_id: int,
        kinds: Sequence[MemoryScopeKind],
        subject_key: str,
        index: MemoryIndexBackend | None = None,
    ) -> list[int]: ...

    async def has_embedding_key_mismatch(
        self,
        db: Any,
        tenant_id: int,
        scope_ids: Sequence[int],
        *,
        index_generation: str,
        active_embedding_key: str,
    ) -> bool: ...


@runtime_checkable
class MemoryJobQueueBackend(Protocol):
    """记忆后台任务队列协议：幂等入队、单条与同租户微批租约认领、状态结算。"""

    async def enqueue_job(
        self,
        db: Any,
        *,
        tenant_id: int,
        kind: MemoryJobKind,
        dedupe_key: str,
        scope_id: int | None = None,
        item_id: int | None = None,
        payload: Mapping[str, Any] | None = None,
        policy_version: int | None = None,
        due_at: datetime | None = None,
    ) -> bool: ...

    async def claim_job(
        self,
        kind: MemoryJobKind,
        worker_id: str,
        *,
        lease_seconds: int,
        max_attempts: int,
    ) -> MemoryJobClaim | None: ...

    async def claim_job_batch(
        self,
        kind: MemoryJobKind,
        worker_id: str,
        *,
        tenant_id: int,
        limit: int,
        lease_seconds: int,
        max_attempts: int,
    ) -> list[MemoryJobClaim]: ...

    async def load_claimed_job(self, db: Any, claim: MemoryJobClaim) -> Any | None: ...

    async def settle_job(
        self,
        db: Any,
        claim: MemoryJobClaim,
        state: MemoryJobState,
        *,
        error: str | None = None,
        retry_at: datetime | None = None,
    ) -> bool: ...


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


# ---------------------------------------------------------------------------
# 进程内插件注册表（零侵入替换 Index / Extractor / Reranker / ScopeAdapter / WritePolicy）
# ---------------------------------------------------------------------------

_INDEX_BACKENDS: dict[str, MemoryIndexBackend] = {}
_PRIMARY_EXTRACTORS: dict[str, MemoryExtractorBackend] = {}
_SHADOW_EXTRACTORS: dict[str, MemoryExtractorBackend] = {}
_RERANKERS: dict[str, MemoryRerankerBackend] = {"noop": NoopReranker()}
_SCOPE_ADAPTERS: dict[str, ScopeContainerAdapter] = {}
_WRITE_POLICY_PLUGINS: dict[str, WritePolicyPlugin] = {}
_MEMORY_PROTOCOL_REGISTRIES_FROZEN: bool = False


def _require_memory_registries_mutable() -> None:
    if _MEMORY_PROTOCOL_REGISTRIES_FROZEN:
        raise RuntimeError("记忆域协议插件注册表已冻结，禁止在装配完成后动态修改")


def freeze_memory_protocol_registries() -> None:
    """冻结记忆域检索索引、提炼器、重排器、范围适配器与写入门禁注册表。"""
    global _MEMORY_PROTOCOL_REGISTRIES_FROZEN
    _MEMORY_PROTOCOL_REGISTRIES_FROZEN = True


def unfreeze_memory_protocol_registries() -> None:
    """解冻记忆域协议插件注册表（仅供受控测试重置使用）。"""
    global _MEMORY_PROTOCOL_REGISTRIES_FROZEN
    _MEMORY_PROTOCOL_REGISTRIES_FROZEN = False


def is_memory_protocol_registries_frozen() -> bool:
    """返回记忆域协议插件注册表是否已冻结。"""
    return _MEMORY_PROTOCOL_REGISTRIES_FROZEN


def register_memory_index_backend(name: str, backend: MemoryIndexBackend) -> None:
    """幂等注册检索索引插件。"""
    _require_memory_registries_mutable()
    _INDEX_BACKENDS[name] = backend


def unregister_memory_index_backend(name: str) -> None:
    """注销检索索引插件。"""
    _require_memory_registries_mutable()
    _INDEX_BACKENDS.pop(name, None)


def has_memory_index_backend(name: str) -> bool:
    """查询检索索引插件是否已注册。"""
    return name in _INDEX_BACKENDS


def get_memory_index_backend(name: str) -> MemoryIndexBackend:
    """按名称获取已注册检索索引插件。"""
    try:
        return _INDEX_BACKENDS[name]
    except KeyError:
        raise LookupError(f"未注册的记忆检索插件: {name}") from None


def register_memory_extractor(name: str, backend: MemoryExtractorBackend) -> None:
    """幂等注册主记忆提炼插件（可按名称热替换默认 PydanticAI 提炼器）。"""
    _require_memory_registries_mutable()
    _PRIMARY_EXTRACTORS[name] = backend


def unregister_memory_extractor(name: str) -> None:
    """注销主记忆提炼插件。"""
    _require_memory_registries_mutable()
    _PRIMARY_EXTRACTORS.pop(name, None)


def get_memory_extractor(name: str | None = None) -> MemoryExtractorBackend | None:
    """按名称获取主记忆提炼插件；未指定名称时返回 None（由模型解析器回退默认实现）。"""
    if name is None:
        return None
    return _PRIMARY_EXTRACTORS.get(name)


def register_shadow_memory_extractor(name: str, backend: MemoryExtractorBackend) -> None:
    """注册影子提炼插件：与主插件对相同来源并行评测，结果只记录计数，无落库权。"""
    _require_memory_registries_mutable()
    _SHADOW_EXTRACTORS[name] = backend


def unregister_shadow_memory_extractor(name: str) -> None:
    """注销影子提炼插件。"""
    _require_memory_registries_mutable()
    _SHADOW_EXTRACTORS.pop(name, None)


def iter_shadow_memory_extractors() -> tuple[MemoryExtractorBackend, ...]:
    """列出全部影子提炼插件。"""
    return tuple(_SHADOW_EXTRACTORS.values())


def register_memory_reranker(name: str, backend: MemoryRerankerBackend) -> None:
    """注册重排插件。"""
    _require_memory_registries_mutable()
    _RERANKERS[name] = backend


def unregister_memory_reranker(name: str) -> None:
    """注销重排插件（保留内置 noop）。"""
    _require_memory_registries_mutable()
    if name != "noop":
        _RERANKERS.pop(name, None)


def has_memory_reranker(name: str) -> bool:
    """查询重排插件是否已注册。"""
    return name in _RERANKERS


def get_memory_reranker(name: str) -> MemoryRerankerBackend:
    """按名称获取重排插件。"""
    try:
        return _RERANKERS[name]
    except KeyError:
        raise LookupError(f"未注册的记忆重排插件: {name}") from None


def register_scope_container_adapter(adapter: ScopeContainerAdapter) -> None:
    """幂等注册范围容器适配器。"""
    _require_memory_registries_mutable()
    _SCOPE_ADAPTERS[adapter.scope_kind] = adapter


def unregister_scope_container_adapter(scope_kind: str) -> None:
    """注销范围容器适配器。"""
    _require_memory_registries_mutable()
    _SCOPE_ADAPTERS.pop(scope_kind, None)


def get_scope_container_adapter(scope_kind: str) -> ScopeContainerAdapter | None:
    """按范围维度获取已注册容器适配器。"""
    return _SCOPE_ADAPTERS.get(scope_kind)


def iter_scope_container_adapters() -> tuple[ScopeContainerAdapter, ...]:
    """列出全部已注册范围容器适配器。"""
    return tuple(_SCOPE_ADAPTERS.values())


def register_write_policy_plugin(plugin: WritePolicyPlugin) -> None:
    """幂等注册写入门禁插件（按注册顺序执行）。"""
    _require_memory_registries_mutable()
    _WRITE_POLICY_PLUGINS[plugin.name] = plugin


def unregister_write_policy_plugin(name: str) -> None:
    """注销写入门禁插件。"""
    _require_memory_registries_mutable()
    _WRITE_POLICY_PLUGINS.pop(name, None)


def iter_write_policy_plugins() -> tuple[WritePolicyPlugin, ...]:
    """列出全部已注册写入门禁插件。"""
    return tuple(_WRITE_POLICY_PLUGINS.values())
