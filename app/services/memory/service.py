# -*- coding: utf-8 -*-
"""多租户五维记忆域内核：权限矩阵、回表核验召回、单一写入入口、审批状态机与后台任务。

内核拥有权限、来源、发布、纠错、遗忘与审计；检索、提炼与重排均为可替换插件，
插件只返回引用句柄，任何候选都必须在这里按租户、范围、状态、修订号、有效期与来源回表核验后才可出站。
"""

from __future__ import annotations

import asyncio
from collections.abc import Awaitable, Callable, Iterable, Mapping, Sequence
from dataclasses import dataclass, field, replace
from datetime import datetime, timedelta
import hashlib
import json
import re
from typing import Any
from uuid import uuid4

from loguru import logger
from sqlalchemy import and_, case, func, or_, select, update
from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from app.core.custom_exception import CustomException
from app.core.enums.common import MessageRole
from app.core.enums.memory import (
    MemoryIndexOperation,
    MemoryItemOrigin,
    MemoryItemState,
    MemoryJobKind,
    MemoryJobState,
    MemoryKind,
    MemoryLearningMode,
    MemoryReviewDecision,
    MemoryScopeKind,
    MemorySourceState,
    MemorySourceType,
    MemorySuppressionReason,
    ProjectMemoryMode,
)
from app.core.tenant import system_cross_tenant_scope, tenant_scope
from app.models.agent import AgentConfig
from app.models.base import shanghai_now
from app.models.memory import MemoryEvidence, MemoryItem, MemoryJob, MemoryScope
from app.models.run import AgentRun, AgentRunMessage
from app.schemas.memory import (
    MemoryCreateIn,
    MemoryEvidenceOut,
    MemoryForgetIn,
    MemoryItemOut,
    MemoryItemPageOut,
    MemoryKindCountsOut,
    MemoryOverviewOut,
    MemoryRecallItemOut,
    MemoryReviewIn,
    MemoryReviseIn,
    MemoryScopeOut,
    MemoryScopeOverviewItemOut,
    MemoryScopeTargetIn,
    MemorySearchOut,
    MemorySettingsOut,
    MemorySettingsUpdateIn,
)
from app.services.memory.index_pg import build_search_text
from app.services.memory.protocols import (
    ExistingMemoryBrief,
    ExtractionSourceBatch,
    ExtractionSourceSnippet,
    MemoryIndexBackend,
    MemoryModelResolver,
    MemoryProjectionRecord,
    MemoryProposalDraft,
    RerankDocument,
    ResolvedMemoryModels,
    ScopedSearchQuery,
    ScoredMemoryCandidate,
    iter_shadow_memory_extractors,
    rerank_with_deadline,
)
from app.services.projects.files import find_owned_project
from app.services.projects.service import list_owned_project_summaries
from app.services.runs.streaming.bus import notify_worker_wakeup
from app.services.spaces.service import get_active_space_and_member, list_actor_space_summaries, require_space_admin

MEMORY_EXTRACT_WAKEUP = "memory_extract_due"
MEMORY_INDEX_WAKEUP = "memory_index_due"

# ---------------------------------------------------------------------------
# 运行时设置与依赖
# ---------------------------------------------------------------------------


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
    redis_enabled: bool = False

    def __post_init__(self) -> None:
        if not 0 < self.recall_budget_ratio <= 1:
            raise ValueError("recall_budget_ratio 必须在 (0, 1] 区间")
        if self.default_context_window <= 0 or self.search_depth <= 0:
            raise ValueError("default_context_window 与 search_depth 必须为正整数")


@dataclass(frozen=True, slots=True)
class MemoryDeps:
    """记忆内核依赖：会话工厂、可替换检索插件、模型解析器与运行参数。"""

    sessions: async_sessionmaker[AsyncSession]
    index: MemoryIndexBackend
    model_resolver: MemoryModelResolver
    settings: MemoryRuntimeSettings = field(default_factory=MemoryRuntimeSettings)


_RUNTIME: list[MemoryDeps] = []


def configure_memory_runtime(deps: MemoryDeps) -> None:
    """登记当前进程的记忆运行时（API 与 Worker 对称调用；重复调用即热切换插件）。"""
    _RUNTIME[:] = [deps]


def get_memory_runtime() -> MemoryDeps:
    """获取当前进程记忆运行时；未装配或已关闭时返回 503。"""
    if not _RUNTIME or not _RUNTIME[0].settings.enabled:
        raise CustomException(status_code=503, error_code="MEMORY_DISABLED", detail="记忆功能未启用")
    return _RUNTIME[0]


def memory_runtime_or_none() -> MemoryDeps | None:
    """获取已启用的记忆运行时，未装配或关闭时返回 None。"""
    if not _RUNTIME or not _RUNTIME[0].settings.enabled:
        return None
    return _RUNTIME[0]


def recall_budget_tokens(context_window: int | None, settings: MemoryRuntimeSettings) -> int:
    """召回 Token 预算：按模型上下文窗口动态比例计算，未知窗口使用保守默认窗口。"""
    window = int(context_window) if context_window and context_window > 0 else settings.default_context_window
    return max(1, int(window * settings.recall_budget_ratio))


_CJK_CHAR_RE = re.compile(r"[\u3000-\u303f\u3400-\u4dbf\u4e00-\u9fff\uff00-\uffef]")


def estimate_tokens(text: str) -> int:
    """保守估算 Token 数：中日韩字符按 1 个计，其余按 4 字符 1 个计。"""
    cjk = len(_CJK_CHAR_RE.findall(text))
    return max(1, cjk + (len(text) - cjk + 3) // 4)


# ---------------------------------------------------------------------------
# 五维范围与权限矩阵（纯函数）
# ---------------------------------------------------------------------------

SCOPE_PRIORITY: Mapping[str, int] = {
    MemoryScopeKind.PROJECT_AGENT.value: 0,
    MemoryScopeKind.PROJECT.value: 1,
    MemoryScopeKind.SPACE.value: 1,
    MemoryScopeKind.AGENT.value: 2,
    MemoryScopeKind.PERSONAL.value: 3,
}
"""冲突时的适用优先级：项目内当前 Agent > 项目通用 > 个人与当前 Agent > 个人通用。"""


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
class MemoryRunContext:
    """由冻结运行解析出的记忆访问输入；模型无权传入其中任何字段。"""

    tenant_id: int
    user_id: int
    agent_id: int | None
    project_id: str | None
    space_id: str | None
    session_id: str | None
    automation_id: str | None = None


@dataclass(frozen=True, slots=True)
class MemoryAccessPlan:
    """单次运行的可读范围集合与写入归属。"""

    tenant_id: int
    readable: tuple[ScopeKey, ...] = ()
    general_target: ScopeKey | None = None
    agent_target: ScopeKey | None = None
    can_write: bool = False
    can_extract: bool = False
    review_required: bool = False
    owner_user_id: int | None = None
    disabled_reason: str | None = None

    @property
    def enabled(self) -> bool:
        return self.disabled_reason is None and bool(self.readable)


def disabled_plan(tenant_id: int, reason: str) -> MemoryAccessPlan:
    """关闭记忆的访问计划。"""
    return MemoryAccessPlan(tenant_id=tenant_id, disabled_reason=reason)


def plan_root_access(ctx: MemoryRunContext, *, project_mode: ProjectMemoryMode = ProjectMemoryMode.DEFAULT) -> MemoryAccessPlan:
    """交互式主运行的五维权限矩阵。

    - 个人会话：读 personal(U) + agent(U, A)
    - 单人项目默认：读 project(P) + project_agent(P, A) + personal(U) + agent(U, A)，写入只留本项目
    - 单人项目仅限项目：读 project(P) + project_agent(P, A)
    - 群（含群助手）：仅读 space(S) 已发布内容，写入一律待群主或管理员审核
    - 群与项目并存、临时或独立运行：关闭记忆
    """
    if ctx.space_id and ctx.project_id:
        return disabled_plan(ctx.tenant_id, "space_and_project_conflict")
    if ctx.space_id:
        space_key = ScopeKey.space(ctx.space_id)
        return MemoryAccessPlan(
            tenant_id=ctx.tenant_id,
            readable=(space_key,),
            general_target=space_key,
            can_write=True,
            can_extract=False,
            review_required=True,
        )
    if not ctx.session_id:
        return disabled_plan(ctx.tenant_id, "ephemeral_run")
    personal = (ScopeKey.personal(ctx.user_id),) + ((ScopeKey.agent(ctx.user_id, ctx.agent_id),) if ctx.agent_id else ())
    if ctx.project_id:
        project_keys = (ScopeKey.project(ctx.project_id),) + ((ScopeKey.project_agent(ctx.project_id, ctx.agent_id),) if ctx.agent_id else ())
        readable = project_keys if project_mode == ProjectMemoryMode.PROJECT_ISOLATED else project_keys + personal
        return MemoryAccessPlan(
            tenant_id=ctx.tenant_id,
            readable=readable,
            general_target=project_keys[0],
            agent_target=project_keys[1] if len(project_keys) > 1 else None,
            can_write=True,
            can_extract=True,
            owner_user_id=ctx.user_id,
        )
    return MemoryAccessPlan(
        tenant_id=ctx.tenant_id,
        readable=personal,
        general_target=personal[0],
        agent_target=personal[1] if len(personal) > 1 else None,
        can_write=True,
        can_extract=True,
        owner_user_id=ctx.user_id,
    )


def derive_delegated_access(parent: MemoryAccessPlan, *, child_agent_id: int | None) -> MemoryAccessPlan:
    """子代理与自动化的只读继承：按父运行已授权的容器维度，结合子代理自身专职 agent_id 重新计算。

    绝不与父 ScopeKey（含父 agent_id）做字面集合交集：
    - 父授权 SPACE(S) -> 子读 SPACE(S)
    - 父授权 PROJECT(P) -> 子读 PROJECT(P) + PROJECT_AGENT(P, A_child)
    - 父授权 PERSONAL(U) -> 子读 PERSONAL(U) + AGENT(U, A_child)
    父的 Agent 专属维度不向下传递；子代理无写入与提炼权限。
    """
    if not parent.enabled:
        return disabled_plan(parent.tenant_id, parent.disabled_reason or "parent_memory_disabled")
    readable: list[ScopeKey] = []
    for key in parent.readable:
        if key.kind == MemoryScopeKind.SPACE.value:
            readable.append(key)
        elif key.kind == MemoryScopeKind.PROJECT.value:
            readable.append(key)
            if child_agent_id:
                readable.append(ScopeKey.project_agent(key.subject_key, child_agent_id))
        elif key.kind == MemoryScopeKind.PERSONAL.value:
            readable.append(key)
            if child_agent_id:
                readable.append(ScopeKey.agent(int(key.subject_key), child_agent_id))
    deduped = tuple(dict.fromkeys(readable))
    if not deduped:
        return disabled_plan(parent.tenant_id, "no_inheritable_container")
    return MemoryAccessPlan(tenant_id=parent.tenant_id, readable=deduped, owner_user_id=parent.owner_user_id)


def context_from_run(run: AgentRun) -> MemoryRunContext:
    """从冻结运行快照构造记忆访问输入（实际使用者为运行所属用户）。"""
    return MemoryRunContext(
        tenant_id=int(run.tenant_id),
        user_id=int(run.owner_id),
        agent_id=run.agent_id,
        project_id=run.project_id,
        space_id=run.space_id,
        session_id=run.session_id,
        automation_id=run.automation_id,
    )


# ---------------------------------------------------------------------------
# 范围持久化与授权解析
# ---------------------------------------------------------------------------

_DEFAULT_SETTINGS: Mapping[str, Any] = {
    "enabled": True,
    "learning_mode": MemoryLearningMode.SEMI_AUTO.value,
    "project_mode": ProjectMemoryMode.DEFAULT.value,
    "extraction_enabled": True,
}


def scope_setting(scope: MemoryScope | None, key: str) -> Any:
    """读取范围设置，缺省回退默认值。"""
    if scope is not None and isinstance(scope.settings, dict) and key in scope.settings:
        return scope.settings[key]
    return _DEFAULT_SETTINGS[key]


def scope_key_of(scope: MemoryScope) -> ScopeKey:
    return ScopeKey(scope.kind, scope.subject_key, scope.agent_id)


def _scope_key_condition(key: ScopeKey):
    agent_cond = MemoryScope.agent_id.is_(None) if key.agent_id is None else MemoryScope.agent_id == key.agent_id
    return and_(MemoryScope.kind == key.kind, MemoryScope.subject_key == key.subject_key, agent_cond)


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
        enabled_since_at=shanghai_now(naive=True),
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


async def _verify_root_authorization(db: AsyncSession, run: AgentRun) -> str | None:
    """以当前授权复核运行所属容器仍然有效（权限扩大在下一次运行生效，撤权即时生效）。"""
    if run.project_id:
        project = await find_owned_project(db, run.project_id, run.owner_id)
        if project is None:
            return "project_unavailable"
        if project.archived:
            return "project_archived"
    if run.space_id:
        try:
            await get_active_space_and_member(db, run.space_id, int(run.triggered_by_user_id or run.owner_id))
        except CustomException:
            return "space_membership_revoked"
    return None


async def resolve_run_access_plan(db: AsyncSession, run: AgentRun, *, settings: MemoryRuntimeSettings) -> MemoryAccessPlan:
    """按冻结运行与当前授权解析访问计划；子代理沿父链递归后按自身专职 agent_id 只读继承。"""
    tenant_id = int(run.tenant_id)
    if run.parent_run_id:
        parent = await db.get(AgentRun, run.parent_run_id)
        if parent is None or int(parent.tenant_id) != tenant_id:
            return disabled_plan(tenant_id, "parent_run_unavailable")
        parent_plan = await resolve_run_access_plan(db, parent, settings=settings)
        return derive_delegated_access(parent_plan, child_agent_id=run.agent_id)
    if run.automation_id and not settings.automation_recall_enabled:
        return disabled_plan(tenant_id, "automation_recall_disabled")
    ctx = context_from_run(run)
    project_mode = ProjectMemoryMode.DEFAULT
    if ctx.project_id and not ctx.space_id:
        project_scope = (await load_scopes(db, tenant_id, [ScopeKey.project(ctx.project_id)])).get(ScopeKey.project(ctx.project_id))
        project_mode = ProjectMemoryMode(scope_setting(project_scope, "project_mode"))
    plan = plan_root_access(ctx, project_mode=project_mode)
    if not plan.enabled:
        return plan
    reason = await _verify_root_authorization(db, run)
    if reason is not None:
        return disabled_plan(tenant_id, reason)
    if run.automation_id:
        return derive_delegated_access(plan, child_agent_id=run.agent_id)
    return plan


async def readable_scope_map(db: AsyncSession, plan: MemoryAccessPlan) -> dict[int, MemoryScope]:
    """把可读范围键映射为已建立、未归档且启用读取的范围行。"""
    if not plan.enabled:
        return {}
    scopes = await load_scopes(db, plan.tenant_id, plan.readable)
    return {int(s.id): s for s in scopes.values() if not s.archived and bool(scope_setting(s, "enabled"))}


# ---------------------------------------------------------------------------
# 回表核验与召回
# ---------------------------------------------------------------------------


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


async def _valid_evidence_item_ids(db: AsyncSession, tenant_id: int, item_ids: Sequence[int]) -> set[int]:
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


def _within_validity(item: MemoryItem, now: datetime) -> bool:
    return (item.valid_from is None or item.valid_from <= now) and (item.valid_to is None or item.valid_to > now)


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
            select(MemoryItem).where(
                MemoryItem.tenant_id == tenant_id,
                MemoryItem.id.in_(list(wanted)),
                MemoryItem.scope_id.in_(list(allowed)),
                MemoryItem.state == MemoryItemState.ACTIVE.value,
                MemoryItem.is_deleted == 0,
            )
        )
    ).all()
    now = shanghai_now(naive=True)
    evidence_ok = await _valid_evidence_item_ids(db, tenant_id, [int(r.id) for r in rows])
    verified: dict[int, MemoryItem] = {}
    for row in rows:
        if int(row.tenant_id) != tenant_id:
            continue
        if not any(int(row.scope_id) == c.scope_id and int(row.revision) == c.revision for c in wanted[int(row.id)]):
            continue
        if not _within_validity(row, now) or int(row.id) not in evidence_ok:
            continue
        verified[int(row.id)] = row
    return verified


async def _resident_items(db: AsyncSession, tenant_id: int, scope_ids: Sequence[int]) -> list[MemoryItem]:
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
    evidence_ok = await _valid_evidence_item_ids(db, tenant_id, [int(r.id) for r in rows])
    return [r for r in rows if _within_validity(r, now) and int(r.id) in evidence_ok]


def format_memory_line(kind: str, subject: str, content: str, applies_when: str | None) -> str:
    """单条记忆的模型可读文本。"""
    head = f"[{kind}] {subject}".strip()
    tail = f"（适用：{applies_when}）" if applies_when else ""
    return f"{head}：{content}{tail}"


async def _resolve_models(deps: MemoryDeps, tenant_id: int, *, background: bool) -> ResolvedMemoryModels:
    try:
        return await deps.model_resolver.resolve(tenant_id, background=background)
    except Exception as exc:
        logger.warning("记忆模型解析失败，降级纯词法：{}", type(exc).__name__)
        return ResolvedMemoryModels()


async def recall_in_scopes(
    deps: MemoryDeps,
    tenant_id: int,
    scopes: Mapping[int, MemoryScope],
    query: str,
    *,
    budget_tokens: int,
) -> tuple[RecallResult, dict[int, ScoredMemoryCandidate]]:
    """在已授权范围集合内执行检索、回表核验、可选重排与预算裁剪（远程调用均不占用数据库事务）。"""
    settings = deps.settings
    scope_ids = tuple(sorted(scopes))
    if not scope_ids:
        return RecallResult(budget_tokens=budget_tokens), {}
    models = await _resolve_models(deps, tenant_id, background=False)
    query_vec: tuple[float, ...] | None = None
    embedding_key: str | None = None
    if models.embedder is not None and query.strip():
        try:
            batch = await asyncio.wait_for(models.embedder.embed([query], input_type="query"), timeout=settings.query_timeout_seconds)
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
    with tenant_scope(tenant_id):
        async with deps.sessions() as db:
            residents = await _resident_items(db, tenant_id, scope_ids)
            verified = await verify_recallable_items(db, tenant_id, scope_ids, candidates)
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
        order = await rerank_with_deadline(
            models.reranker,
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
        cost = estimate_tokens(line)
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


async def recall_for_run(deps: MemoryDeps, run_id: str, *, tenant_id: int, query: str, context_window: int | None) -> RecallResult:
    """按运行授权召回记忆：短事务解析计划与范围后立即释放连接，检索与模型调用均在事务外。"""
    budget = recall_budget_tokens(context_window, deps.settings)
    with tenant_scope(tenant_id):
        async with deps.sessions() as db:
            run = await db.get(AgentRun, run_id)
            if run is None or int(run.tenant_id) != tenant_id:
                return RecallResult(budget_tokens=budget)
            plan = await resolve_run_access_plan(db, run, settings=deps.settings)
            scopes = await readable_scope_map(db, plan)
    result, _ = await recall_in_scopes(deps, tenant_id, scopes, query, budget_tokens=budget)
    return result


async def reverify_recall_for_run(deps: MemoryDeps, run_id: str, *, tenant_id: int, previous: RecallResult) -> RecallResult:
    """同一运行多步请求复用已选候选：按当前授权重新回表核验 ID 与修订号，撤权、遗忘或版本变化的条目直接移除。"""
    with tenant_scope(tenant_id):
        async with deps.sessions() as db:
            run = await db.get(AgentRun, run_id)
            if run is None or int(run.tenant_id) != tenant_id:
                return RecallResult(budget_tokens=previous.budget_tokens)
            plan = await resolve_run_access_plan(db, run, settings=deps.settings)
            scopes = await readable_scope_map(db, plan)
            verified = await verify_recallable_items(
                db,
                tenant_id,
                scopes,
                [ScoredMemoryCandidate(m.scope_id, m.item_id, m.revision, m.lexical_score, m.semantic_score, m.fused_score) for m in previous.items],
            )
    kept = tuple(m for m in previous.items if m.item_id in verified)
    return replace(previous, items=kept, used_tokens=sum(m.tokens for m in kept))


# ---------------------------------------------------------------------------
# 单一写入入口：幂等、策略门禁、冲突与证据
# ---------------------------------------------------------------------------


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


def decide_write_state(
    scope_kind: str,
    learning_mode: str,
    *,
    kind: str,
    origin: str,
    long_term: bool,
    pref_key: str | None,
    has_conflict: bool,
) -> MemoryItemState | None:
    """策略门禁：返回 active / pending_review，或 None（仅当轮或学习关闭，不落库）。

    群内一律待群主或管理员审核；个人与项目范围按本人学习策略，显式长期低风险偏好可当轮生效，
    业务口径（事实、决定、经验）与冲突修订进入待确认。
    """
    if not long_term:
        return None
    if scope_kind == MemoryScopeKind.SPACE.value:
        return MemoryItemState.PENDING_REVIEW
    mode = MemoryLearningMode(learning_mode)
    if mode == MemoryLearningMode.OFF:
        return None
    if mode == MemoryLearningMode.REVIEW or has_conflict:
        return MemoryItemState.PENDING_REVIEW
    if kind == MemoryKind.PREFERENCE.value:
        if origin == MemoryItemOrigin.TOOL.value or pref_key or mode == MemoryLearningMode.AUTO:
            return MemoryItemState.ACTIVE
        return MemoryItemState.PENDING_REVIEW
    if mode == MemoryLearningMode.AUTO and kind == MemoryKind.EXPERIENCE.value:
        return MemoryItemState.ACTIVE
    return MemoryItemState.PENDING_REVIEW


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
    """同事务幂等入队（按租户内去重键），返回是否新建。"""
    existing = await db.scalar(select(MemoryJob.id).where(MemoryJob.tenant_id == tenant_id, MemoryJob.dedupe_key == dedupe_key))
    if existing is not None:
        return False
    job = MemoryJob(
        tenant_id=tenant_id,
        kind=kind.value,
        scope_id=scope_id,
        item_id=item_id,
        payload=dict(payload or {}),
        policy_version=policy_version,
        dedupe_key=dedupe_key[:191],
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


async def enqueue_index_upsert(db: AsyncSession, item: MemoryItem, *, generation: str) -> None:
    """生效条目同事务登记投影任务。"""
    await enqueue_memory_job(
        db,
        tenant_id=int(item.tenant_id),
        kind=MemoryJobKind.INDEX,
        dedupe_key=f"index:{generation}:{item.id}:r{item.revision}",
        scope_id=int(item.scope_id),
        item_id=int(item.id),
        payload={"op": MemoryIndexOperation.UPSERT.value, "revision": int(item.revision), "generation": generation},
    )


async def enqueue_index_delete(db: AsyncSession, item: MemoryItem) -> None:
    """遗忘或失效条目同事务登记全部索引代的删除任务。"""
    await enqueue_memory_job(
        db,
        tenant_id=int(item.tenant_id),
        kind=MemoryJobKind.INDEX,
        dedupe_key=f"index:delete:{item.id}:r{item.revision}",
        scope_id=int(item.scope_id),
        item_id=int(item.id),
        payload={"op": MemoryIndexOperation.DELETE.value, "revision": int(item.revision)},
    )


def _add_evidence(db: AsyncSession, item: MemoryItem, refs: Sequence[EvidenceRef]) -> None:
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


async def _find_conflict(db: AsyncSession, scope: MemoryScope, cmd: MemoryWriteCommand) -> MemoryItem | None:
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


async def write_memory(
    db: AsyncSession,
    scope: MemoryScope,
    cmd: MemoryWriteCommand,
    *,
    origin: MemoryItemOrigin,
    long_term: bool,
    actor_user_id: int | None,
    agent_id: int | None,
    evidence: Sequence[EvidenceRef],
    generation: str,
    forced_state: MemoryItemState | None = None,
    extractor_version: str | None = None,
    review_note: str | None = None,
) -> MemoryWriteResult:
    """记忆唯一写入入口：幂等键校验 -> 冲突识别 -> 策略门禁 -> 落库条目与证据 -> 同事务登记索引任务。"""
    if cmd.kind not in {k.value for k in MemoryKind}:
        raise CustomException(status_code=422, error_code="MEMORY_KIND_INVALID", detail="不支持的记忆类别")
    if not cmd.subject.strip() or not cmd.content.strip():
        raise CustomException(status_code=422, error_code="MEMORY_CONTENT_REQUIRED", detail="记忆主题与正文不能为空")
    if cmd.valid_from and cmd.valid_to and cmd.valid_to <= cmd.valid_from:
        raise CustomException(status_code=422, error_code="MEMORY_VALIDITY_INVALID", detail="有效期终点必须晚于起点")
    digest_target = None
    if cmd.operation_key:
        replay = await db.scalar(
            select(MemoryItem).where(
                MemoryItem.tenant_id == scope.tenant_id,
                MemoryItem.scope_id == scope.id,
                MemoryItem.operation_key == cmd.operation_key,
            )
        )
        if replay is not None:
            if replay.request_digest != request_digest(cmd, target_item_id=replay.target_item_id):
                raise CustomException(status_code=409, error_code="IDEMPOTENCY_KEY_REUSED", detail="幂等键已用于不同内容的写入")
            return MemoryWriteResult(item=replay, outcome=replay.state, replayed=True)

    conflict = await _find_conflict(db, scope, cmd)
    if conflict is not None and conflict.content.strip() == cmd.content.strip() and (conflict.applies_when or "") == (cmd.applies_when or ""):
        await db.flush()
        _add_evidence(db, conflict, evidence)
        await db.flush()
        return MemoryWriteResult(item=conflict, outcome="merged")

    state = forced_state or decide_write_state(
        scope.kind,
        str(scope_setting(scope, "learning_mode")),
        kind=cmd.kind,
        origin=origin.value,
        long_term=long_term,
        pref_key=cmd.pref_key,
        has_conflict=conflict is not None,
    )
    if state is None:
        return MemoryWriteResult(item=None, outcome="skipped")
    if forced_state is None and state == MemoryItemState.ACTIVE and conflict is not None:
        state = MemoryItemState.PENDING_REVIEW
    target = conflict if forced_state is None and state == MemoryItemState.PENDING_REVIEW and conflict is not None else None
    if target is not None:
        digest_target = int(target.id)
    now = shanghai_now(naive=True)
    item = MemoryItem(
        tenant_id=int(scope.tenant_id),
        scope_id=int(scope.id),
        kind=cmd.kind,
        subject=cmd.subject.strip()[:255],
        content=cmd.content.strip(),
        applies_when=(cmd.applies_when or "").strip()[:512] or None,
        pref_key=cmd.pref_key,
        valid_from=cmd.valid_from,
        valid_to=cmd.valid_to,
        revision=1,
        state=state.value,
        pinned=bool(cmd.pinned),
        target_item_id=digest_target,
        expected_revision=int(target.revision) if target is not None else None,
        operation_key=cmd.operation_key,
        request_digest=request_digest(cmd, target_item_id=digest_target) if cmd.operation_key else None,
        origin=origin.value,
        proposed_by_agent_id=agent_id,
        created_by_user_id=actor_user_id,
        confirmed_by_user_id=actor_user_id if state == MemoryItemState.ACTIVE else None,
        confirmed_at=now if state == MemoryItemState.ACTIVE else None,
        extractor_version=extractor_version,
        review_note=review_note,
    )
    try:
        async with db.begin_nested():
            db.add(item)
            await db.flush()
    except IntegrityError:
        raise CustomException(status_code=409, error_code="MEMORY_WRITE_CONFLICT", detail="同一范围的偏好或幂等键并发写入冲突，请重试") from None
    _add_evidence(db, item, evidence)
    if state == MemoryItemState.ACTIVE:
        await enqueue_index_upsert(db, item, generation=generation)
    await db.flush()
    return MemoryWriteResult(item=item, outcome=state.value)


# ---------------------------------------------------------------------------
# 管理接口：授权、列表、新增、更正、遗忘、审核、设置
# ---------------------------------------------------------------------------


@dataclass(frozen=True, slots=True)
class MemoryActor:
    """管理接口调用者（由鉴权上下文构造，禁止客户端指定）。"""

    tenant_id: int
    user_id: int


def _generation() -> str:
    runtime = memory_runtime_or_none()
    return runtime.settings.index_generation if runtime is not None else MemoryRuntimeSettings().index_generation


async def _wake(reason: str) -> None:
    runtime = memory_runtime_or_none()
    await notify_worker_wakeup(reason, redis_enabled=runtime.settings.redis_enabled if runtime is not None else False)


async def _authorize_space(db: AsyncSession, actor: MemoryActor, space_id: str, *, manage: bool, lock_member: bool = False) -> None:
    _space, member = await get_active_space_and_member(db, space_id, actor.user_id, for_update=lock_member)
    if manage:
        require_space_admin(member)


async def authorize_scope_target(
    db: AsyncSession,
    actor: MemoryActor,
    target: MemoryScopeTargetIn,
    *,
    manage: bool,
) -> tuple[ScopeKey, int | None]:
    """校验当前用户对范围的读取或管理权，返回范围键与管理者用户 ID。"""
    kind = MemoryScopeKind(target.kind)
    if kind in (MemoryScopeKind.AGENT, MemoryScopeKind.PROJECT_AGENT) and not target.agent_id:
        raise CustomException(status_code=422, error_code="MEMORY_SCOPE_INVALID", detail="Agent 专属范围必须提供 agent_id")
    if kind in (MemoryScopeKind.PROJECT, MemoryScopeKind.PROJECT_AGENT):
        if not target.project_id:
            raise CustomException(status_code=422, error_code="MEMORY_SCOPE_INVALID", detail="项目范围必须提供 project_id")
        if await find_owned_project(db, target.project_id, actor.user_id) is None:
            raise CustomException(status_code=404, error_code="NOT_FOUND", detail="项目工作区不存在")
        key = ScopeKey.project(target.project_id) if kind == MemoryScopeKind.PROJECT else ScopeKey.project_agent(target.project_id, int(target.agent_id or 0))
        return key, actor.user_id
    if kind == MemoryScopeKind.SPACE:
        if not target.space_id:
            raise CustomException(status_code=422, error_code="MEMORY_SCOPE_INVALID", detail="群范围必须提供 space_id")
        await _authorize_space(db, actor, target.space_id, manage=manage)
        return ScopeKey.space(target.space_id), None
    if kind == MemoryScopeKind.AGENT:
        return ScopeKey.agent(actor.user_id, int(target.agent_id or 0)), actor.user_id
    return ScopeKey.personal(actor.user_id), actor.user_id


def _target_of_scope(scope: MemoryScope) -> MemoryScopeTargetIn:
    kind = MemoryScopeKind(scope.kind)
    if kind in (MemoryScopeKind.PROJECT, MemoryScopeKind.PROJECT_AGENT):
        return MemoryScopeTargetIn(kind=kind, project_id=scope.subject_key, agent_id=scope.agent_id)
    if kind == MemoryScopeKind.SPACE:
        return MemoryScopeTargetIn(kind=kind, space_id=scope.subject_key)
    return MemoryScopeTargetIn(kind=kind, agent_id=scope.agent_id)


async def _authorize_scope_row(db: AsyncSession, actor: MemoryActor, scope: MemoryScope, *, manage: bool, lock_member: bool = False) -> None:
    kind = MemoryScopeKind(scope.kind)
    if kind in (MemoryScopeKind.PERSONAL, MemoryScopeKind.AGENT):
        if scope.owner_user_id != actor.user_id or scope.subject_key != str(actor.user_id):
            raise CustomException(status_code=404, error_code="NOT_FOUND", detail="记忆不存在")
        return
    if kind == MemoryScopeKind.SPACE:
        await _authorize_space(db, actor, scope.subject_key, manage=manage, lock_member=lock_member)
        return
    await authorize_scope_target(db, actor, _target_of_scope(scope), manage=manage)


def scope_out(scope: MemoryScope) -> MemoryScopeOut:
    kind = MemoryScopeKind(scope.kind)
    return MemoryScopeOut(
        id=int(scope.id),
        kind=kind,
        agent_id=scope.agent_id,
        project_id=scope.subject_key if kind in (MemoryScopeKind.PROJECT, MemoryScopeKind.PROJECT_AGENT) else None,
        space_id=scope.subject_key if kind == MemoryScopeKind.SPACE else None,
    )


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
            and _within_validity(item, now)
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


async def get_memory_overview(
    db: AsyncSession,
    actor: MemoryActor,
) -> MemoryOverviewOut:
    """单批 SQL 零 N+1 聚合当前用户在当前租户下跨四维授权可见记忆范围的分类总览。"""
    project_summaries = await list_owned_project_summaries(db, actor.user_id)
    unarchived_projects = [(pid, name) for pid, name, archived in project_summaries if not archived]
    project_name_by_id = {pid: name for pid, name in unarchived_projects}

    space_summaries = await list_actor_space_summaries(db, actor.user_id)
    unarchived_spaces = [(sid, title, role) for sid, title, role, archived in space_summaries if not archived]
    space_info_by_id = {sid: (title, role) for sid, title, role in unarchived_spaces}

    user_subject = str(int(actor.user_id))
    scope_branches = [
        and_(MemoryScope.kind == MemoryScopeKind.PERSONAL.value, MemoryScope.subject_key == user_subject),
        and_(MemoryScope.kind == MemoryScopeKind.AGENT.value, MemoryScope.subject_key == user_subject),
    ]
    if project_name_by_id:
        scope_branches.append(
            and_(
                MemoryScope.kind.in_((MemoryScopeKind.PROJECT.value, MemoryScopeKind.PROJECT_AGENT.value)),
                MemoryScope.subject_key.in_(list(project_name_by_id)),
            )
        )
    if space_info_by_id:
        scope_branches.append(
            and_(
                MemoryScope.kind == MemoryScopeKind.SPACE.value,
                MemoryScope.subject_key.in_(list(space_info_by_id)),
            )
        )

    scopes = list(
        (
            await db.scalars(
                select(MemoryScope).where(
                    MemoryScope.tenant_id == actor.tenant_id,
                    MemoryScope.is_deleted == 0,
                    MemoryScope.archived.is_(False),
                    or_(*scope_branches),
                )
            )
        ).all()
    )
    scopes_by_key = {scope_key_of(scope): scope for scope in scopes}
    scope_ids = [int(scope.id) for scope in scopes]

    @dataclass
    class _ScopeAgg:
        active_count: int = 0
        pending_review_count: int = 0
        pinned_count: int = 0
        preference: int = 0
        fact: int = 0
        decision: int = 0
        experience: int = 0
        active_updated_at: datetime | None = None
        any_updated_at: datetime | None = None

    agg_by_scope: dict[int, _ScopeAgg] = {}
    if scope_ids:
        agg_rows = (
            await db.execute(
                select(
                    MemoryItem.scope_id,
                    MemoryItem.state,
                    MemoryItem.kind,
                    func.count(MemoryItem.id).label("cnt"),
                    func.sum(case((MemoryItem.pinned.is_(True), 1), else_=0)).label("pinned_cnt"),
                    func.max(MemoryItem.update_time).label("max_updated_at"),
                )
                .where(
                    MemoryItem.tenant_id == actor.tenant_id,
                    MemoryItem.scope_id.in_(scope_ids),
                    MemoryItem.state.in_((MemoryItemState.ACTIVE.value, MemoryItemState.PENDING_REVIEW.value)),
                    MemoryItem.is_deleted == 0,
                )
                .group_by(MemoryItem.scope_id, MemoryItem.state, MemoryItem.kind)
            )
        ).all()
        for raw_sid, state, kind, cnt, pinned_cnt, max_upd in agg_rows:
            sid = int(raw_sid)
            bucket = agg_by_scope.setdefault(sid, _ScopeAgg())
            count_val = int(cnt or 0)
            if max_upd is not None and (bucket.any_updated_at is None or max_upd > bucket.any_updated_at):
                bucket.any_updated_at = max_upd
            if state == MemoryItemState.ACTIVE.value:
                bucket.active_count += count_val
                bucket.pinned_count += int(pinned_cnt or 0)
                if max_upd is not None and (bucket.active_updated_at is None or max_upd > bucket.active_updated_at):
                    bucket.active_updated_at = max_upd
                if kind == MemoryKind.PREFERENCE.value:
                    bucket.preference += count_val
                elif kind == MemoryKind.FACT.value:
                    bucket.fact += count_val
                elif kind == MemoryKind.DECISION.value:
                    bucket.decision += count_val
                elif kind == MemoryKind.EXPERIENCE.value:
                    bucket.experience += count_val
            elif state == MemoryItemState.PENDING_REVIEW.value:
                bucket.pending_review_count += count_val

    agent_ids = sorted({int(scope.agent_id) for scope in scopes if scope.agent_id is not None})
    agent_names: dict[int, str] = {}
    if agent_ids:
        for aid, aname in (
            await db.execute(select(AgentConfig.id, AgentConfig.name).where(AgentConfig.id.in_(agent_ids)))
        ).all():
            agent_names[int(aid)] = str(aname)

    def _build_item(
        *,
        scope_kind: MemoryScopeKind,
        scope: MemoryScope | None,
        label: str,
        can_manage: bool,
        agent_id: int | None = None,
        project_id: str | None = None,
        space_id: str | None = None,
    ) -> MemoryScopeOverviewItemOut:
        agg = agg_by_scope.get(int(scope.id)) if scope is not None else None
        active_count = agg.active_count if agg is not None else 0
        pending_count = (agg.pending_review_count if agg is not None else 0) if can_manage else 0
        pinned_count = agg.pinned_count if agg is not None else 0
        by_kind = MemoryKindCountsOut(
            preference=agg.preference if agg is not None else 0,
            fact=agg.fact if agg is not None else 0,
            decision=agg.decision if agg is not None else 0,
            experience=agg.experience if agg is not None else 0,
        )
        if agg is not None:
            updated_at = agg.any_updated_at if can_manage else agg.active_updated_at
        else:
            updated_at = None
        if updated_at is None and scope is not None:
            updated_at = scope.update_time
        return MemoryScopeOverviewItemOut(
            scope_kind=scope_kind,
            scope_id=int(scope.id) if scope is not None else None,
            label=label,
            agent_id=agent_id,
            project_id=project_id,
            space_id=space_id,
            can_manage=can_manage,
            enabled=bool(scope_setting(scope, "enabled")),
            active_count=active_count,
            pending_review_count=pending_count,
            pinned_count=pinned_count,
            by_kind=by_kind,
            updated_at=updated_at,
        )

    def _sort_key(item: MemoryScopeOverviewItemOut) -> tuple[int, int, int, str]:
        total_items = item.active_count + item.pending_review_count
        return (0 if total_items > 0 else 1, -total_items, -item.pinned_count, item.label)

    personal_scope = scopes_by_key.get(ScopeKey.personal(actor.user_id))
    personal_item = _build_item(
        scope_kind=MemoryScopeKind.PERSONAL,
        scope=personal_scope,
        label="个人通用记忆",
        can_manage=True,
    )

    agent_items: list[MemoryScopeOverviewItemOut] = []
    for scope in scopes:
        if scope.kind != MemoryScopeKind.AGENT.value or scope.agent_id is None:
            continue
        aid = int(scope.agent_id)
        agent_items.append(
            _build_item(
                scope_kind=MemoryScopeKind.AGENT,
                scope=scope,
                label=agent_names.get(aid, f"智能体#{aid}"),
                can_manage=True,
                agent_id=aid,
            )
        )
    agent_items.sort(key=_sort_key)

    project_items: list[MemoryScopeOverviewItemOut] = []
    for pid, pname in unarchived_projects:
        proj_scope = scopes_by_key.get(ScopeKey.project(pid))
        project_items.append(
            _build_item(
                scope_kind=MemoryScopeKind.PROJECT,
                scope=proj_scope,
                label=pname,
                can_manage=True,
                project_id=pid,
            )
        )
    for scope in scopes:
        if scope.kind != MemoryScopeKind.PROJECT_AGENT.value or scope.agent_id is None:
            continue
        pid = scope.subject_key
        if pid not in project_name_by_id:
            continue
        aid = int(scope.agent_id)
        project_items.append(
            _build_item(
                scope_kind=MemoryScopeKind.PROJECT_AGENT,
                scope=scope,
                label=f"{project_name_by_id[pid]} · {agent_names.get(aid, f'智能体#{aid}')}",
                can_manage=True,
                agent_id=aid,
                project_id=pid,
            )
        )
    project_items.sort(key=_sort_key)

    space_items: list[MemoryScopeOverviewItemOut] = []
    for sid, title, role in unarchived_spaces:
        sp_scope = scopes_by_key.get(ScopeKey.space(sid))
        can_manage = role in ("owner", "admin")
        space_items.append(
            _build_item(
                scope_kind=MemoryScopeKind.SPACE,
                scope=sp_scope,
                label=title,
                can_manage=can_manage,
                space_id=sid,
            )
        )
    space_items.sort(key=_sort_key)

    all_items = [personal_item, *agent_items, *project_items, *space_items]
    totals_by_kind = MemoryKindCountsOut(
        preference=sum(item.by_kind.preference for item in all_items),
        fact=sum(item.by_kind.fact for item in all_items),
        decision=sum(item.by_kind.decision for item in all_items),
        experience=sum(item.by_kind.experience for item in all_items),
    )
    return MemoryOverviewOut(
        total_active=sum(item.active_count for item in all_items),
        total_pending_review=sum(item.pending_review_count for item in all_items),
        total_pinned=sum(item.pinned_count for item in all_items),
        totals_by_kind=totals_by_kind,
        personal=personal_item,
        agents=agent_items,
        projects=project_items,
        spaces=space_items,
    )


async def list_memory_items(
    db: AsyncSession,
    actor: MemoryActor,
    target: MemoryScopeTargetIn,
    *,
    state: MemoryItemState | None,
    page: int,
    page_size: int,
) -> MemoryItemPageOut:
    """分页列出范围内条目；群内待审建议仅对群主与管理员可见。"""
    wants_pending = state is None or state == MemoryItemState.PENDING_REVIEW
    is_space = MemoryScopeKind(target.kind) == MemoryScopeKind.SPACE
    key, _owner = await authorize_scope_target(db, actor, target, manage=is_space and wants_pending)
    scope = (await load_scopes(db, actor.tenant_id, [key])).get(key)
    if scope is None:
        return MemoryItemPageOut(items=[], total=0, page=page, page_size=page_size)
    visible_states = [state.value] if state is not None else [MemoryItemState.ACTIVE.value, MemoryItemState.PENDING_REVIEW.value]
    conds = [
        MemoryItem.tenant_id == actor.tenant_id,
        MemoryItem.scope_id == scope.id,
        MemoryItem.state.in_(visible_states),
        MemoryItem.is_deleted == 0,
    ]
    total = int(await db.scalar(select(func.count()).select_from(MemoryItem).where(*conds)) or 0)
    rows = (
        await db.scalars(
            select(MemoryItem).where(*conds).order_by(MemoryItem.pinned.desc(), MemoryItem.id.desc()).offset((page - 1) * page_size).limit(page_size)
        )
    ).all()
    return MemoryItemPageOut(items=await serialize_items(db, rows, {int(scope.id): scope}), total=total, page=page, page_size=page_size)


async def _load_item_and_scope(db: AsyncSession, actor: MemoryActor, item_id: int) -> tuple[MemoryItem, MemoryScope]:
    item = await db.scalar(select(MemoryItem).where(MemoryItem.tenant_id == actor.tenant_id, MemoryItem.id == item_id, MemoryItem.is_deleted == 0))
    if item is None:
        raise CustomException(status_code=404, error_code="NOT_FOUND", detail="记忆不存在")
    scope = await db.scalar(select(MemoryScope).where(MemoryScope.tenant_id == actor.tenant_id, MemoryScope.id == item.scope_id))
    if scope is None or scope.archived:
        raise CustomException(status_code=404, error_code="NOT_FOUND", detail="记忆不存在")
    return item, scope


async def get_memory_item(db: AsyncSession, actor: MemoryActor, item_id: int) -> MemoryItemOut:
    """按 ID 读取条目（同样受范围授权约束；群待审建议仅管理员可见）。"""
    item, scope = await _load_item_and_scope(db, actor, item_id)
    manage = scope.kind == MemoryScopeKind.SPACE.value and item.state != MemoryItemState.ACTIVE.value
    await _authorize_scope_row(db, actor, scope, manage=manage)
    return (await serialize_items(db, [item], {int(scope.id): scope}))[0]


async def create_memory_item(db: AsyncSession, actor: MemoryActor, body: MemoryCreateIn) -> MemoryItemOut:
    """本人或群管理员人工新增：直接生效，记录操作人为证据，不虚构消息来源。"""
    key, owner = await authorize_scope_target(db, actor, body.scope, manage=True)
    scope = await get_or_create_scope(db, actor.tenant_id, key, owner_user_id=owner)
    if scope.archived:
        raise CustomException(status_code=409, error_code="MEMORY_SCOPE_ARCHIVED", detail="记忆范围已停用")
    cmd = MemoryWriteCommand(
        kind=body.kind.value,
        subject=body.subject,
        content=body.content,
        applies_when=body.applies_when,
        pref_key=body.pref_key,
        valid_from=body.valid_from,
        valid_to=body.valid_to,
        pinned=body.pinned,
        operation_key=body.operation_key,
    )
    result = await write_memory(
        db,
        scope,
        cmd,
        origin=MemoryItemOrigin.MANUAL,
        long_term=True,
        actor_user_id=actor.user_id,
        agent_id=None,
        evidence=(EvidenceRef(MemorySourceType.MANUAL.value, f"user:{actor.user_id}"),),
        generation=_generation(),
        forced_state=MemoryItemState.ACTIVE,
    )
    assert result.item is not None
    out = (await serialize_items(db, [result.item], {int(scope.id): scope}))[0]
    await db.commit()
    await _wake(MEMORY_INDEX_WAKEUP)
    return out


def _precondition_failed() -> CustomException:
    return CustomException(status_code=412, error_code="ETAG_MISMATCH", detail="记忆版本已变化，请刷新并核对差异后重试")


async def revise_memory_item(db: AsyncSession, actor: MemoryActor, item_id: int, expected_revision: int, body: MemoryReviseIn) -> MemoryItemOut:
    """条件更新生效条目：scope + id + expected_revision + state 校验，旧版本返回 412。"""
    item, scope = await _load_item_and_scope(db, actor, item_id)
    await _authorize_scope_row(db, actor, scope, manage=True)
    values: dict[str, Any] = {"revision": MemoryItem.revision + 1, "confirmed_by_user_id": actor.user_id, "confirmed_at": shanghai_now(naive=True)}
    if body.subject is not None:
        values["subject"] = body.subject.strip()
    if body.content is not None:
        values["content"] = body.content.strip()
    if body.applies_when is not None:
        values["applies_when"] = body.applies_when.strip() or None
    if body.valid_to is not None:
        values["valid_to"] = body.valid_to
    if body.pinned is not None:
        values["pinned"] = body.pinned
    result = await db.execute(
        update(MemoryItem)
        .where(
            MemoryItem.tenant_id == actor.tenant_id,
            MemoryItem.id == item_id,
            MemoryItem.scope_id == scope.id,
            MemoryItem.revision == expected_revision,
            MemoryItem.state == MemoryItemState.ACTIVE.value,
        )
        .values(**values)
        .execution_options(synchronize_session=False)
    )
    if result.rowcount != 1:
        await db.rollback()
        raise _precondition_failed()
    await db.refresh(item)
    _add_evidence(db, item, (EvidenceRef(MemorySourceType.MANUAL.value, f"user:{actor.user_id}", f"r{item.revision}"),))
    await enqueue_index_upsert(db, item, generation=_generation())
    await db.flush()
    out = (await serialize_items(db, [item], {int(scope.id): scope}))[0]
    await db.commit()
    await _wake(MEMORY_INDEX_WAKEUP)
    return out


async def _suppress_item_evidence(db: AsyncSession, item: MemoryItem, reason: MemorySuppressionReason) -> None:
    await db.execute(
        update(MemoryEvidence)
        .where(MemoryEvidence.tenant_id == item.tenant_id, MemoryEvidence.item_id == item.id)
        .values(suppressed=True, suppression_reason=reason.value)
        .execution_options(synchronize_session=False)
    )


async def forget_memory_item(db: AsyncSession, actor: MemoryActor, item_id: int, expected_revision: int, body: MemoryForgetIn) -> MemoryItemOut:
    """遗忘：取消可见性、清空正文与关联待审副本、保留不含正文的抑制墓碑并异步清理派生索引。"""
    item, scope = await _load_item_and_scope(db, actor, item_id)
    await _authorize_scope_row(db, actor, scope, manage=True)
    result = await db.execute(
        update(MemoryItem)
        .where(
            MemoryItem.tenant_id == actor.tenant_id,
            MemoryItem.id == item_id,
            MemoryItem.revision == expected_revision,
            MemoryItem.state == MemoryItemState.ACTIVE.value,
        )
        .values(
            state=MemoryItemState.FORGOTTEN.value,
            revision=MemoryItem.revision + 1,
            content="",
            applies_when=None,
            pinned=False,
            pref_key=None,
            review_note=(body.note or None),
        )
        .execution_options(synchronize_session=False)
    )
    if result.rowcount != 1:
        await db.rollback()
        raise _precondition_failed()
    await _suppress_item_evidence(db, item, MemorySuppressionReason.FORGOTTEN)
    pending = (
        await db.scalars(
            select(MemoryItem).where(
                MemoryItem.tenant_id == actor.tenant_id,
                MemoryItem.target_item_id == item_id,
                MemoryItem.state == MemoryItemState.PENDING_REVIEW.value,
            )
        )
    ).all()
    for proposal in pending:
        proposal.state = MemoryItemState.INVALIDATED.value
        proposal.content = ""
        proposal.revision = int(proposal.revision) + 1
        await _suppress_item_evidence(db, proposal, MemorySuppressionReason.FORGOTTEN)
    await db.refresh(item)
    await enqueue_index_delete(db, item)
    await db.flush()
    out = (await serialize_items(db, [item], {int(scope.id): scope}))[0]
    await db.commit()
    await _wake(MEMORY_INDEX_WAKEUP)
    return out


async def review_memory_proposal(
    db: AsyncSession,
    actor: MemoryActor,
    proposal_id: int,
    expected_revision: int,
    body: MemoryReviewIn,
) -> MemoryItemOut:
    """审核待审建议：群内在短事务中锁定审批人成员行并复核当前角色；修订建议同时核对建议与目标版本。"""
    proposal, scope = await _load_item_and_scope(db, actor, proposal_id)
    await _authorize_scope_row(db, actor, scope, manage=True, lock_member=True)
    if proposal.state != MemoryItemState.PENDING_REVIEW.value or int(proposal.revision) != expected_revision:
        await db.rollback()
        raise _precondition_failed()
    now = shanghai_now(naive=True)
    generation = _generation()
    if body.decision == MemoryReviewDecision.REJECT:
        rejected = await db.execute(
            update(MemoryItem)
            .where(
                MemoryItem.tenant_id == actor.tenant_id,
                MemoryItem.id == proposal_id,
                MemoryItem.scope_id == scope.id,
                MemoryItem.revision == expected_revision,
                MemoryItem.state == MemoryItemState.PENDING_REVIEW.value,
            )
            .values(
                state=MemoryItemState.REJECTED.value,
                revision=MemoryItem.revision + 1,
                content="",
                review_note=body.note,
                confirmed_by_user_id=actor.user_id,
                confirmed_at=now,
            )
            .execution_options(synchronize_session=False)
        )
        if rejected.rowcount != 1:
            await db.rollback()
            raise _precondition_failed()
        await _suppress_item_evidence(db, proposal, MemorySuppressionReason.REJECTED)
        await db.refresh(proposal)
        await db.flush()
        result_item = proposal
    elif proposal.target_item_id is not None:
        proposal_applied = await db.execute(
            update(MemoryItem)
            .where(
                MemoryItem.tenant_id == actor.tenant_id,
                MemoryItem.id == proposal_id,
                MemoryItem.scope_id == scope.id,
                MemoryItem.revision == expected_revision,
                MemoryItem.state == MemoryItemState.PENDING_REVIEW.value,
            )
            .values(
                state=MemoryItemState.APPLIED.value,
                revision=MemoryItem.revision + 1,
                confirmed_by_user_id=actor.user_id,
                confirmed_at=now,
                review_note=body.note or proposal.review_note,
            )
            .execution_options(synchronize_session=False)
        )
        if proposal_applied.rowcount != 1:
            await db.rollback()
            raise _precondition_failed()
        target_values: dict[str, Any] = {
            "subject": (body.subject or proposal.subject).strip(),
            "content": (body.content or proposal.content).strip(),
            "applies_when": proposal.applies_when,
            "valid_from": proposal.valid_from,
            "valid_to": proposal.valid_to,
            "revision": MemoryItem.revision + 1,
            "confirmed_by_user_id": actor.user_id,
            "confirmed_at": now,
        }
        applied = await db.execute(
            update(MemoryItem)
            .where(
                MemoryItem.tenant_id == actor.tenant_id,
                MemoryItem.id == proposal.target_item_id,
                MemoryItem.scope_id == scope.id,
                MemoryItem.revision == proposal.expected_revision,
                MemoryItem.state == MemoryItemState.ACTIVE.value,
            )
            .values(**target_values)
            .execution_options(synchronize_session=False)
        )
        if applied.rowcount != 1:
            await db.rollback()
            raise CustomException(status_code=409, error_code="MEMORY_TARGET_CHANGED", detail="被替换的记忆已被他人更改，请重新确认差异")
        target = await db.get(MemoryItem, proposal.target_item_id, populate_existing=True)
        assert target is not None
        evidence_rows = (
            await db.scalars(
                select(MemoryEvidence).where(
                    MemoryEvidence.tenant_id == actor.tenant_id, MemoryEvidence.item_id == proposal.id, MemoryEvidence.suppressed.is_(False)
                )
            )
        ).all()
        _add_evidence(
            db,
            target,
            [EvidenceRef(e.source_type, e.source_id, e.source_version, e.locator) for e in evidence_rows]
            or [EvidenceRef(MemorySourceType.MANUAL.value, f"user:{actor.user_id}", f"r{target.revision}")],
        )
        await enqueue_index_upsert(db, target, generation=generation)
        await db.flush()
        result_item = target
    else:
        activate_values: dict[str, Any] = {
            "state": MemoryItemState.ACTIVE.value,
            "revision": MemoryItem.revision + 1,
            "confirmed_by_user_id": actor.user_id,
            "confirmed_at": now,
            "review_note": body.note or proposal.review_note,
        }
        if body.subject is not None:
            activate_values["subject"] = body.subject.strip()
        if body.content is not None:
            activate_values["content"] = body.content.strip()
        try:
            async with db.begin_nested():
                activated = await db.execute(
                    update(MemoryItem)
                    .where(
                        MemoryItem.tenant_id == actor.tenant_id,
                        MemoryItem.id == proposal_id,
                        MemoryItem.scope_id == scope.id,
                        MemoryItem.revision == expected_revision,
                        MemoryItem.state == MemoryItemState.PENDING_REVIEW.value,
                    )
                    .values(**activate_values)
                    .execution_options(synchronize_session=False)
                )
        except IntegrityError:
            await db.rollback()
            raise CustomException(status_code=409, error_code="MEMORY_WRITE_CONFLICT", detail="同一偏好键已有生效记忆，请改为修订") from None
        if activated.rowcount != 1:
            await db.rollback()
            raise _precondition_failed()
        await db.refresh(proposal)
        await enqueue_index_upsert(db, proposal, generation=generation)
        await db.flush()
        result_item = proposal
    out = (await serialize_items(db, [result_item], {int(scope.id): scope}))[0]
    await db.commit()
    await _wake(MEMORY_INDEX_WAKEUP)
    return out


def _settings_out(scope: MemoryScope | None) -> MemorySettingsOut:
    return MemorySettingsOut(
        scope=scope_out(scope) if scope is not None else None,
        enabled=bool(scope_setting(scope, "enabled")),
        learning_mode=MemoryLearningMode(scope_setting(scope, "learning_mode")),
        project_mode=ProjectMemoryMode(scope_setting(scope, "project_mode")),
        extraction_enabled=bool(scope_setting(scope, "extraction_enabled")),
        policy_version=int(scope.policy_version) if scope is not None else 1,
    )


async def get_memory_settings(db: AsyncSession, actor: MemoryActor, target: MemoryScopeTargetIn) -> MemorySettingsOut:
    """读取范围策略设置。"""
    key, _owner = await authorize_scope_target(db, actor, target, manage=False)
    return _settings_out((await load_scopes(db, actor.tenant_id, [key])).get(key))


async def update_memory_settings(db: AsyncSession, actor: MemoryActor, body: MemorySettingsUpdateIn) -> MemorySettingsOut:
    """更新范围策略；学习或提炼策略变化时递增策略版本，令在途旧策略提炼结果失效。"""
    key, owner = await authorize_scope_target(db, actor, body.scope, manage=True)
    if body.project_mode is not None and key.kind != MemoryScopeKind.PROJECT.value:
        raise CustomException(status_code=422, error_code="MEMORY_SETTING_INVALID", detail="项目读取模式仅适用于 project 范围")
    scope = await get_or_create_scope(db, actor.tenant_id, key, owner_user_id=owner)
    settings = dict(scope.settings or {})
    bump = False
    for name, value in (
        ("enabled", body.enabled),
        ("learning_mode", body.learning_mode.value if body.learning_mode else None),
        ("project_mode", body.project_mode.value if body.project_mode else None),
        ("extraction_enabled", body.extraction_enabled),
    ):
        if value is None or settings.get(name, _DEFAULT_SETTINGS[name]) == value:
            continue
        settings[name] = value
        bump = bump or name in ("learning_mode", "extraction_enabled")
        if name == "extraction_enabled" and value:
            scope.enabled_since_at = shanghai_now(naive=True)
    scope.settings = settings
    if bump:
        scope.policy_version = int(scope.policy_version) + 1
    await db.flush()
    out = _settings_out(scope)
    await db.commit()
    return out


async def search_memories_for_actor(
    deps: MemoryDeps, actor: MemoryActor, target: MemoryScopeTargetIn, query: str, *, context_window: int | None
) -> MemorySearchOut:
    """在当前用户有权读取的单一范围内预览召回结果（与运行召回共用核验链路）。"""
    with tenant_scope(actor.tenant_id):
        async with deps.sessions() as db:
            key, _owner = await authorize_scope_target(db, actor, target, manage=False)
            scope = (await load_scopes(db, actor.tenant_id, [key])).get(key)
    budget = recall_budget_tokens(context_window, deps.settings)
    if scope is None or scope.archived or not scope_setting(scope, "enabled"):
        return MemorySearchOut(items=[], budget_tokens=budget, used_tokens=0, semantic_enabled=False)
    result, by_item = await recall_in_scopes(deps, actor.tenant_id, {int(scope.id): scope}, query, budget_tokens=budget)
    with tenant_scope(actor.tenant_id):
        async with deps.sessions() as db:
            rows = (
                await db.scalars(select(MemoryItem).where(MemoryItem.tenant_id == actor.tenant_id, MemoryItem.id.in_([r.item_id for r in result.items])))
            ).all()
            serialized = {o.id: o for o in await serialize_items(db, rows, {int(scope.id): scope})}
    items = [
        MemoryRecallItemOut(
            item=serialized[r.item_id],
            lexical_score=r.lexical_score,
            semantic_score=r.semantic_score,
            fused_score=by_item[r.item_id].fused_score if r.item_id in by_item else 0.0,
            pinned_resident=r.pinned,
        )
        for r in result.items
        if r.item_id in serialized
    ]
    return MemorySearchOut(items=items, budget_tokens=result.budget_tokens, used_tokens=result.used_tokens, semantic_enabled=result.semantic_enabled)


# ---------------------------------------------------------------------------
# 运行内工具写入（save_memory）
# ---------------------------------------------------------------------------


async def save_memory_from_run(
    db: AsyncSession,
    run: AgentRun,
    cmd: MemoryWriteCommand,
    *,
    agent_specific: bool,
    long_term: bool,
    settings: MemoryRuntimeSettings,
) -> MemoryWriteResult:
    """模型显式「记住」：归属只能由服务端计划决定；子代理、自动化与关闭记忆的运行无写权。"""
    plan = await resolve_run_access_plan(db, run, settings=settings)
    if not plan.enabled or not plan.can_write or run.parent_run_id or run.automation_id:
        raise CustomException(status_code=403, error_code="MEMORY_WRITE_FORBIDDEN", detail="当前运行无记忆写入权限")
    key = plan.agent_target if agent_specific and plan.agent_target is not None else plan.general_target
    assert key is not None
    scope = await get_or_create_scope(db, plan.tenant_id, key, owner_user_id=plan.owner_user_id)
    if scope.archived:
        raise CustomException(status_code=409, error_code="MEMORY_SCOPE_ARCHIVED", detail="记忆范围已停用")
    user_message_id = await db.scalar(
        select(AgentRunMessage.id)
        .where(
            AgentRunMessage.run_id == run.id,
            AgentRunMessage.role == MessageRole.USER.value,
            AgentRunMessage.is_deleted == 0,
        )
        .limit(1)
    )
    evidence = (
        EvidenceRef(MemorySourceType.RUN_MESSAGE.value, str(user_message_id), run.id)
        if user_message_id is not None
        else EvidenceRef(MemorySourceType.MANUAL.value, f"user:{run.triggered_by_user_id or run.owner_id}", run.id)
    )
    return await write_memory(
        db,
        scope,
        cmd,
        origin=MemoryItemOrigin.TOOL,
        long_term=long_term,
        actor_user_id=int(run.triggered_by_user_id or run.owner_id),
        agent_id=run.agent_id,
        evidence=(evidence,),
        generation=settings.index_generation,
    )


# ---------------------------------------------------------------------------
# 来源登记、来源失效与项目或群生命周期
# ---------------------------------------------------------------------------

MemorySourceLoader = Callable[[AsyncSession, Sequence[Mapping[str, Any]]], Awaitable[list[ExtractionSourceSnippet]]]
_SOURCE_LOADERS: dict[str, MemorySourceLoader] = {}


def register_memory_source_loader(source_type: str, loader: MemorySourceLoader) -> None:
    """由来源所属领域注册窄接口：按引用加载仍有效的人类来源片段（撤回或删除的来源不返回）。"""
    _SOURCE_LOADERS[source_type] = loader


async def load_run_message_sources(db: AsyncSession, refs: Sequence[Mapping[str, Any]]) -> list[ExtractionSourceSnippet]:
    """内置来源加载器：会话中仍有效的用户发言（助手回复与工具输出不作为证据）。"""
    ids = [str(r["source_id"]) for r in refs if r.get("source_id")]
    if not ids:
        return []
    rows = (
        await db.scalars(
            select(AgentRunMessage).where(
                AgentRunMessage.id.in_([int(i) for i in ids if i.isdigit()]),
                AgentRunMessage.role == MessageRole.USER.value,
                AgentRunMessage.is_deleted == 0,
            )
        )
    ).all()
    return [
        ExtractionSourceSnippet(
            ref=f"S{pos + 1}",
            source_type=MemorySourceType.RUN_MESSAGE.value,
            source_id=str(row.id),
            source_version=row.run_id,
            speaker="user",
            text=row.content,
            occurred_at=row.create_time,
        )
        for pos, row in enumerate(rows)
        if row.content and row.content.strip()
    ]


register_memory_source_loader(MemorySourceType.RUN_MESSAGE.value, load_run_message_sources)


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
    created = await enqueue_memory_job(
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
    return created


async def register_run_sources_for_extraction(db: AsyncSession, run: AgentRun, *, settings: MemoryRuntimeSettings) -> bool:
    """运行完成钩子：个人与项目主运行同事务仅登记待处理来源引用（子代理、自动化、群运行不登记）。"""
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
    created = await enqueue_memory_extraction(
        db,
        scope,
        (EvidenceRef(MemorySourceType.RUN_MESSAGE.value, str(message_id), run.id),),
        agent_id=run.agent_id,
        dedupe_suffix=f"run_message:{message_id}",
    )
    return created


async def register_space_message_for_extraction(
    db: AsyncSession,
    *,
    tenant_id: int,
    space_id: str,
    message_id: str,
    seq: int,
    agent_id: int | None = None,
) -> bool:
    """群消息入库时登记后台提议任务（Wave 2 由空间域在 post_space_message 同事务调用）。"""
    scope = await get_or_create_scope(db, tenant_id, ScopeKey.space(space_id), owner_user_id=None)
    return await enqueue_memory_extraction(
        db,
        scope,
        (EvidenceRef(MemorySourceType.SPACE_MESSAGE.value, str(message_id), str(seq)),),
        agent_id=agent_id,
        dedupe_suffix=f"space_message:{space_id}:{message_id}",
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
    still_valid = await _valid_evidence_item_ids(db, tenant_id, item_ids)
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


async def on_space_message_withdrawn(db: AsyncSession, *, tenant_id: int, space_id: str, message_id: str) -> None:
    """群消息撤回监听（Wave 2 由空间域在 withdraw_space_message 同事务调用）。"""
    del space_id
    await invalidate_memory_sources(db, tenant_id=tenant_id, source_type=MemorySourceType.SPACE_MESSAGE.value, source_ids=[message_id])


async def on_run_messages_deleted(db: AsyncSession, *, tenant_id: int, message_ids: Sequence[int]) -> None:
    """会话或消息删除监听（Wave 2 由会话域在删除会话同事务调用）。"""
    await invalidate_memory_sources(db, tenant_id=tenant_id, source_type=MemorySourceType.RUN_MESSAGE.value, source_ids=[str(i) for i in message_ids])


async def archive_container_scopes(db: AsyncSession, *, tenant_id: int, kinds: Sequence[MemoryScopeKind], subject_key: str) -> None:
    """项目或群删除时立即取消对应范围的可见性（记忆仍归原容器，绝不改挂个人）。"""
    await db.execute(
        update(MemoryScope)
        .where(MemoryScope.tenant_id == tenant_id, MemoryScope.kind.in_([k.value for k in kinds]), MemoryScope.subject_key == subject_key)
        .values(archived=True)
        .execution_options(synchronize_session=False)
    )


# ---------------------------------------------------------------------------
# 后台任务：短事务 SKIP LOCKED 领取，锁外调用模型，租约令牌 CAS 落库
# ---------------------------------------------------------------------------


@dataclass(frozen=True, slots=True)
class MemoryJobClaim:
    """已领取的记忆任务句柄（只含引用，执行期在租户作用域内回表）。"""

    job_id: int
    tenant_id: int
    kind: str
    lease_token: str
    attempts: int


async def claim_memory_job(deps: MemoryDeps, kind: MemoryJobKind, worker_id: str) -> MemoryJobClaim | None:
    """跨租户短事务领取到期或租约过期任务（PostgreSQL FOR UPDATE SKIP LOCKED，SQLite 条件 CAS）。"""
    del worker_id
    settings = deps.settings
    with system_cross_tenant_scope(f"claim_memory_{kind.value}_job"):
        async with deps.sessions.begin() as db:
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
                    .limit(max(1, settings.job_max_attempts))
                    .with_for_update(skip_locked=True)
                )
            ).all()
            for job_id, tenant_id, attempts, old_token in rows:
                if int(attempts) >= settings.job_max_attempts:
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
                        lease_expires_at=now + timedelta(seconds=settings.job_lease_seconds),
                        attempts=MemoryJob.attempts + 1,
                    )
                    .execution_options(synchronize_session=False)
                )
                if claimed.rowcount == 1:
                    return MemoryJobClaim(job_id=int(job_id), tenant_id=int(tenant_id), kind=kind.value, lease_token=token, attempts=int(attempts) + 1)
    return None


async def claim_memory_extract_job(deps: MemoryDeps, worker_id: str) -> MemoryJobClaim | None:
    """Worker JobSpec 领取提炼任务。"""
    return await claim_memory_job(deps, MemoryJobKind.EXTRACT, worker_id)


async def claim_memory_index_job(deps: MemoryDeps, worker_id: str) -> MemoryJobClaim | None:
    """Worker JobSpec 领取索引任务。"""
    return await claim_memory_job(deps, MemoryJobKind.INDEX, worker_id)


async def _load_claimed_job(db: AsyncSession, claim: MemoryJobClaim) -> MemoryJob | None:
    return await db.scalar(
        select(MemoryJob).where(
            MemoryJob.tenant_id == claim.tenant_id,
            MemoryJob.id == claim.job_id,
            MemoryJob.state == MemoryJobState.CLAIMED.value,
            MemoryJob.lease_token == claim.lease_token,
        )
    )


async def _settle_job(db: AsyncSession, claim: MemoryJobClaim, state: MemoryJobState, *, error: str | None = None, retry_at: datetime | None = None) -> bool:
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


async def _settle_failure(deps: MemoryDeps, claim: MemoryJobClaim, exc: BaseException) -> None:
    settings = deps.settings
    error = type(exc).__name__[:255]
    with tenant_scope(claim.tenant_id):
        async with deps.sessions.begin() as db:
            if claim.attempts >= settings.job_max_attempts:
                await _settle_job(db, claim, MemoryJobState.FAILED, error=error)
            else:
                delay = settings.job_retry_base_seconds * (2 ** (claim.attempts - 1))
                await _settle_job(db, claim, MemoryJobState.PENDING, error=error, retry_at=shanghai_now(naive=True) + timedelta(seconds=delay))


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


async def _load_extraction_inputs(db: AsyncSession, job: MemoryJob, scope: MemoryScope, *, existing_limit: int) -> ExtractionSourceBatch | None:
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
            if snip.source_id not in suppressed:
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


async def execute_memory_extract_job(deps: MemoryDeps, claim: MemoryJobClaim, worker_id: str) -> None:
    """执行提炼：租户作用域内短事务取引用 -> 锁外调用提炼模型（后台优先级）-> 短事务复核租约、策略与来源后经策略门禁落库。"""
    del worker_id
    try:
        with tenant_scope(claim.tenant_id):
            async with deps.sessions.begin() as db:
                job = await _load_claimed_job(db, claim)
                if job is None:
                    return
                scope = await db.scalar(select(MemoryScope).where(MemoryScope.tenant_id == claim.tenant_id, MemoryScope.id == job.scope_id))
                batch = None
                if scope is not None and _extraction_allowed(scope, job):
                    batch = await _load_extraction_inputs(db, job, scope, existing_limit=deps.settings.extraction_existing_limit)
                if batch is None:
                    await _settle_job(db, claim, MemoryJobState.SKIPPED, error="sources_unavailable_or_policy_changed")
                    return
            models = await _resolve_models(deps, claim.tenant_id, background=True)
            if models.extractor is None:
                async with deps.sessions.begin() as db:
                    await _settle_job(db, claim, MemoryJobState.SKIPPED, error="no_extractor_model")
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
                job = await _load_claimed_job(db, claim)
                if job is None:
                    return
                scope = await db.scalar(select(MemoryScope).where(MemoryScope.tenant_id == claim.tenant_id, MemoryScope.id == job.scope_id))
                if scope is None or not _extraction_allowed(scope, job):
                    await _settle_job(db, claim, MemoryJobState.SKIPPED, error="policy_changed")
                    return
                live = {
                    s.source_id
                    for loader_type in {s.source_type for s in batch.snippets}
                    if (loader := _SOURCE_LOADERS.get(loader_type)) is not None
                    for s in await loader(
                        db, [{"source_type": x.source_type, "source_id": x.source_id} for x in batch.snippets if x.source_type == loader_type]
                    )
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
                        live_source_ids=live,
                        suppressed_digests=suppressed_digests,
                        agent_id=int(agent_id) if isinstance(agent_id, int) else None,
                        extractor_version=extractor_version,
                        generation=deps.settings.index_generation,
                    )
                await _settle_job(db, claim, MemoryJobState.DONE)
        await notify_worker_wakeup(MEMORY_INDEX_WAKEUP, redis_enabled=deps.settings.redis_enabled)
    except asyncio.CancelledError:
        raise
    except Exception as exc:
        logger.warning("记忆提炼任务 {} 失败：{}", claim.job_id, type(exc).__name__)
        await _settle_failure(deps, claim, exc)


async def _apply_extracted_draft(
    db: AsyncSession,
    scope: MemoryScope,
    draft: MemoryProposalDraft,
    *,
    snippet_by_ref: Mapping[str, ExtractionSourceSnippet],
    live_source_ids: set[str],
    suppressed_digests: set[str],
    agent_id: int | None,
    extractor_version: str,
    generation: str,
) -> MemoryWriteResult | None:
    """把提炼候选当作外部数据核对后交给唯一写入入口：证据编号必须属于本批且来源仍有效，命中抑制墓碑跳过。"""
    refs = [snippet_by_ref[r] for r in draft.source_refs if r in snippet_by_ref]
    if not refs or any(r.source_id not in live_source_ids for r in refs):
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


async def execute_memory_index_job(deps: MemoryDeps, claim: MemoryJobClaim, worker_id: str) -> None:
    """执行索引：回表取当前版本 -> 锁外向量化（后台优先级）-> 插件幂等写入 -> 复核删除状态防止旧投影复活。"""
    del worker_id
    try:
        with tenant_scope(claim.tenant_id):
            async with deps.sessions.begin() as db:
                job = await _load_claimed_job(db, claim)
                if job is None:
                    return
                payload = dict(job.payload or {})
                item = await db.scalar(select(MemoryItem).where(MemoryItem.tenant_id == claim.tenant_id, MemoryItem.id == job.item_id))
            op = payload.get("op")
            if op == MemoryIndexOperation.DELETE.value or item is None:
                await deps.index.delete_projections(claim.tenant_id, [int(job.item_id or 0)])
                async with deps.sessions.begin() as db:
                    await _settle_job(db, claim, MemoryJobState.DONE)
                return
            generation = str(payload.get("generation") or deps.settings.index_generation)
            if item.state != MemoryItemState.ACTIVE.value or int(item.revision) != int(payload.get("revision") or 0):
                async with deps.sessions.begin() as db:
                    await _settle_job(db, claim, MemoryJobState.SKIPPED, error="revision_superseded")
                return
            search_text = build_search_text(item.subject, item.content, item.applies_when)
            models = await _resolve_models(deps, claim.tenant_id, background=True)
            embedding: tuple[float, ...] | None = None
            embedding_key: str | None = None
            if models.embedder is not None:
                batch = await models.embedder.embed([search_text], input_type="document")
                embedding, embedding_key = batch.vectors[0], batch.embedding_key
            await deps.index.upsert_projections(
                [
                    MemoryProjectionRecord(
                        tenant_id=claim.tenant_id,
                        scope_id=int(item.scope_id),
                        item_id=int(item.id),
                        revision=int(item.revision),
                        index_generation=generation,
                        search_text=search_text,
                        embedding=embedding,
                        embedding_key=embedding_key,
                    )
                ]
            )
            async with deps.sessions() as db:
                current = await db.scalar(select(MemoryItem.state).where(MemoryItem.tenant_id == claim.tenant_id, MemoryItem.id == item.id))
            if current != MemoryItemState.ACTIVE.value:
                await deps.index.delete_projections(claim.tenant_id, [int(item.id)])
            async with deps.sessions.begin() as db:
                await _settle_job(db, claim, MemoryJobState.DONE)
    except asyncio.CancelledError:
        raise
    except Exception as exc:
        logger.warning("记忆索引任务 {} 失败：{}", claim.job_id, type(exc).__name__)
        await _settle_failure(deps, claim, exc)


async def rebuild_memory_index(deps: MemoryDeps, tenant_id: int, *, generation: str) -> int:
    """为新索引代号按主键回填全部生效条目的投影任务（检索插件热切换或向量模型升级）。"""
    created = 0
    with tenant_scope(tenant_id):
        async with deps.sessions.begin() as db:
            items = (
                await db.scalars(
                    select(MemoryItem).where(MemoryItem.tenant_id == tenant_id, MemoryItem.state == MemoryItemState.ACTIVE.value).order_by(MemoryItem.id)
                )
            ).all()
            for item in items:
                before = await enqueue_memory_job(
                    db,
                    tenant_id=tenant_id,
                    kind=MemoryJobKind.INDEX,
                    dedupe_key=f"index:{generation}:{item.id}:r{item.revision}",
                    scope_id=int(item.scope_id),
                    item_id=int(item.id),
                    payload={"op": MemoryIndexOperation.UPSERT.value, "revision": int(item.revision), "generation": generation},
                )
                created += int(before)
    await notify_worker_wakeup(MEMORY_INDEX_WAKEUP, redis_enabled=deps.settings.redis_enabled)
    return created


async def drain_memory_jobs(deps: MemoryDeps, *, worker_id: str = "memory-drain") -> int:
    """同步循环排空全部到期记忆任务（供 --once 模式与集成测试确定性驱动）。"""
    processed = 0
    while True:
        progressed = False
        for claim_fn, exec_fn in (
            (claim_memory_index_job, execute_memory_index_job),
            (claim_memory_extract_job, execute_memory_extract_job),
        ):
            claim = await claim_fn(deps, worker_id)
            if claim is not None:
                await exec_fn(deps, claim, worker_id)
                processed += 1
                progressed = True
        if not progressed:
            return processed
