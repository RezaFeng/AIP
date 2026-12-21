# -*- coding: utf-8 -*-
"""多租户五维记忆域薄门面：运行时装配、管理 CRUD、跨范围总览聚合与统一公共导出。

本模块仅负责领域编排与对外公共门面；存储与任务队列在 ``store_pg.py``、权限矩阵与写入门禁在 ``policy.py``、
召回协调在 ``recall.py``、后台提炼与微批索引执行器在 ``jobs.py``。严禁反向依赖任何具体检索后端插件。
"""

from __future__ import annotations

from collections.abc import Sequence
from dataclasses import dataclass
from datetime import datetime
from typing import Any

from sqlalchemy import and_, case, func, or_, select, update
from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.context_budget import estimate_tokens
from app.core.custom_exception import CustomException
from app.core.enums.common import MessageRole
from app.core.enums.memory import (
    MemoryItemOrigin,
    MemoryItemState,
    MemoryKind,
    MemoryLearningMode,
    MemoryReviewDecision,
    MemoryScopeKind,
    MemorySourceType,
    MemorySuppressionReason,
    ProjectMemoryMode,
)
from app.core.registry import PluginSlot
from app.core.tenant import tenant_scope
from app.models.agent import AgentConfig
from app.models.base import shanghai_now
from app.models.memory import MemoryEvidence, MemoryItem, MemoryScope
from app.models.run import AgentRun, AgentRunMessage
from app.schemas.memory import (
    MemoryCreateIn,
    MemoryForgetIn,
    MemoryItemOut,
    MemoryItemPageOut,
    MemoryKindCountsOut,
    MemoryOverviewOut,
    MemoryRecallItemOut,
    MemoryReviewIn,
    MemoryReviseIn,
    MemoryScopeOverviewItemOut,
    MemoryScopeTargetIn,
    MemorySearchOut,
    MemorySettingsOut,
    MemorySettingsUpdateIn,
)
from app.services.memory.jobs import (
    MemorySourceLoader,
    claim_memory_extract_job,
    claim_memory_index_job,
    claim_memory_job,
    drain_memory_jobs,
    enqueue_memory_extraction,
    execute_memory_extract_job,
    execute_memory_index_job,
    get_memory_source_loader,
    rebuild_memory_index,
    register_memory_source_loader,
    register_run_sources_for_extraction,
    register_space_message_for_extraction,
)
from app.services.memory.policy import (
    SCOPE_PRIORITY,
    MemoryAccessPlan,
    MemoryPolicyEngine,
    MemoryRunContext,
    authorize_scope_row,
    authorize_scope_target,
    context_from_run,
    decide_write_state,
    derive_delegated_access,
    disabled_plan,
    plan_root_access,
    readable_scope_map,
    resolve_run_access_plan,
    write_memory,
)
from app.services.memory.protocols import (
    MemoryActor,
    MemoryJobClaim,
    MemoryRuntimeSettings,
    ScopeKey,
    get_scope_container_adapter,
)
from app.services.memory.recall import (
    RecallCoordinator,
    RecalledMemory,
    RecallResult,
    format_memory_line,
    recall_budget_tokens,
    recall_for_run,
    recall_in_scopes,
    reverify_recall_for_run,
)
from app.services.memory.store_pg import (
    DEFAULT_SCOPE_SETTINGS,
    MEMORY_EXTRACT_WAKEUP,
    MEMORY_INDEX_WAKEUP,
    EvidenceRef,
    MemoryDeps,
    MemoryWriteCommand,
    MemoryWriteResult,
    PgMemoryJobQueue,
    PgMemoryStore,
    add_evidence,
    archive_container_scopes,
    build_search_text,
    claim_digest,
    enqueue_index_upsert,
    enqueue_memory_job,
    get_or_create_scope,
    invalidate_memory_sources,
    list_items_in_scope,
    load_item_and_scope,
    load_scopes,
    request_digest,
    scope_key_of,
    scope_out,
    scope_setting,
    serialize_items,
    suppress_item_evidence,
    verify_recallable_items,
)
from app.services.runtime.streaming.bus import notify_worker_wakeup

__all__ = [
    "DEFAULT_SCOPE_SETTINGS",
    "MEMORY_EXTRACT_WAKEUP",
    "MEMORY_INDEX_WAKEUP",
    "SCOPE_PRIORITY",
    "EvidenceRef",
    "MemoryAccessPlan",
    "MemoryActor",
    "MemoryDeps",
    "MemoryJobClaim",
    "MemoryPolicyEngine",
    "MemoryRunContext",
    "MemoryRuntimeSettings",
    "MemorySourceLoader",
    "MemoryWriteCommand",
    "MemoryWriteResult",
    "PgMemoryJobQueue",
    "PgMemoryStore",
    "RecallCoordinator",
    "RecallResult",
    "RecalledMemory",
    "ScopeKey",
    "archive_container_scopes",
    "authorize_scope_row",
    "authorize_scope_target",
    "claim_digest",
    "claim_memory_extract_job",
    "claim_memory_index_job",
    "claim_memory_job",
    "configure_memory_runtime",
    "context_from_run",
    "create_memory_item",
    "decide_write_state",
    "derive_delegated_access",
    "disabled_plan",
    "drain_memory_jobs",
    "enqueue_index_upsert",
    "enqueue_memory_extraction",
    "enqueue_memory_job",
    "estimate_tokens",
    "execute_memory_extract_job",
    "execute_memory_index_job",
    "forget_memory_item",
    "format_memory_line",
    "get_memory_item",
    "get_memory_overview",
    "get_memory_runtime",
    "get_memory_settings",
    "get_memory_source_loader",
    "get_or_create_scope",
    "invalidate_memory_sources",
    "list_memory_items",
    "load_scopes",
    "memory_runtime_or_none",
    "on_run_messages_deleted",
    "on_space_message_withdrawn",
    "plan_root_access",
    "readable_scope_map",
    "rebuild_memory_index",
    "recall_budget_tokens",
    "recall_for_run",
    "recall_in_scopes",
    "register_memory_source_loader",
    "register_run_sources_for_extraction",
    "register_space_message_for_extraction",
    "request_digest",
    "resolve_run_access_plan",
    "reverify_recall_for_run",
    "review_memory_proposal",
    "revise_memory_item",
    "save_memory_from_run",
    "scope_key_of",
    "scope_out",
    "scope_setting",
    "search_memories_for_actor",
    "serialize_items",
    "update_memory_settings",
    "verify_recallable_items",
    "write_memory",
]

# ---------------------------------------------------------------------------
# 运行时句柄
# ---------------------------------------------------------------------------

_RUNTIME_SLOT: PluginSlot[MemoryDeps] = PluginSlot("memory.service.runtime")


def configure_memory_runtime(deps: MemoryDeps) -> None:
    """登记当前进程的记忆运行时（API 与 Worker 对称调用；统一经 PluginSlot 受全局注册表冻结态保护）。"""
    _RUNTIME_SLOT.set(deps)


def get_memory_runtime() -> MemoryDeps:
    """获取当前进程记忆运行时；未装配或已关闭时返回 503。"""
    runtime = _RUNTIME_SLOT.get()
    if runtime is None or not runtime.settings.enabled:
        raise CustomException(status_code=503, error_code="MEMORY_DISABLED", detail="记忆功能未启用")
    return runtime


def memory_runtime_or_none() -> MemoryDeps | None:
    """获取已启用的记忆运行时，未装配或关闭时返回 None。"""
    runtime = _RUNTIME_SLOT.get()
    if runtime is None or not runtime.settings.enabled:
        return None
    return runtime


def _generation() -> str:
    runtime = memory_runtime_or_none()
    return runtime.settings.index_generation if runtime is not None else MemoryRuntimeSettings().index_generation


async def _wake(reason: str) -> None:
    runtime = memory_runtime_or_none()
    await notify_worker_wakeup(reason, redis_enabled=runtime.settings.redis_enabled if runtime is not None else False)


def _precondition_failed() -> CustomException:
    return CustomException(status_code=412, error_code="ETAG_MISMATCH", detail="记忆版本已变化，请刷新并核对差异后重试")


# ---------------------------------------------------------------------------
# 跨四维总览聚合（通过 ScopeContainerAdapter 发现可见容器，零硬编码跨模块服务）
# ---------------------------------------------------------------------------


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


async def get_memory_overview(
    db: AsyncSession,
    actor: MemoryActor,
) -> MemoryOverviewOut:
    """单批 SQL 零 N+1 聚合当前用户在当前租户下跨四维授权可见记忆范围的分类总览。"""
    project_adapter = get_scope_container_adapter(MemoryScopeKind.PROJECT.value)
    project_containers = list(await project_adapter.list_visible_containers(db, actor)) if project_adapter is not None else []
    project_name_by_id = {c.subject_key: c.label for c in project_containers if not c.archived}

    space_adapter = get_scope_container_adapter(MemoryScopeKind.SPACE.value)
    space_containers = list(await space_adapter.list_visible_containers(db, actor)) if space_adapter is not None else []
    space_info_by_id = {c.subject_key: (c.label, c.can_manage) for c in space_containers if not c.archived}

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
        for aid, aname in (await db.execute(select(AgentConfig.id, AgentConfig.name).where(AgentConfig.id.in_(agent_ids)))).all():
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
        updated_at = (agg.any_updated_at if can_manage else agg.active_updated_at) if agg is not None else None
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

    personal_item = _build_item(
        scope_kind=MemoryScopeKind.PERSONAL,
        scope=scopes_by_key.get(ScopeKey.personal(actor.user_id)),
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
    for pid, pname in project_name_by_id.items():
        project_items.append(
            _build_item(
                scope_kind=MemoryScopeKind.PROJECT,
                scope=scopes_by_key.get(ScopeKey.project(pid)),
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
    for sid, (title, can_manage) in space_info_by_id.items():
        space_items.append(
            _build_item(
                scope_kind=MemoryScopeKind.SPACE,
                scope=scopes_by_key.get(ScopeKey.space(sid)),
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


# ---------------------------------------------------------------------------
# 管理 CRUD 门面（分页过滤、新增、更正、遗忘、审核、设置、预览）
# ---------------------------------------------------------------------------


async def list_memory_items(
    db: AsyncSession,
    actor: MemoryActor,
    target: MemoryScopeTargetIn,
    *,
    state: MemoryItemState | None,
    page: int,
    page_size: int,
    kind: MemoryKind | None = None,
    q: str | None = None,
) -> MemoryItemPageOut:
    """分页列出范围内条目（支持服务端 kind 与 q SQL 过滤）；群内待审建议仅对群主与管理员可见。"""
    wants_pending = state is None or state == MemoryItemState.PENDING_REVIEW
    is_space = MemoryScopeKind(target.kind) == MemoryScopeKind.SPACE
    key, _owner = await authorize_scope_target(db, actor, target, manage=is_space and wants_pending)
    scope = (await load_scopes(db, actor.tenant_id, [key])).get(key)
    if scope is None:
        return MemoryItemPageOut(items=[], total=0, page=page, page_size=page_size)
    visible_states = [state.value] if state is not None else [MemoryItemState.ACTIVE.value, MemoryItemState.PENDING_REVIEW.value]
    rows, total = await list_items_in_scope(
        db,
        actor.tenant_id,
        int(scope.id),
        states=visible_states,
        kind=kind,
        q=q,
        page=page,
        page_size=page_size,
    )
    return MemoryItemPageOut(items=await serialize_items(db, rows, {int(scope.id): scope}), total=total, page=page, page_size=page_size)


async def get_memory_item(db: AsyncSession, actor: MemoryActor, item_id: int) -> MemoryItemOut:
    """按 ID 读取条目（同样受范围授权约束；群待审建议仅管理员可见）。"""
    item, scope = await load_item_and_scope(db, actor.tenant_id, item_id)
    manage = scope.kind == MemoryScopeKind.SPACE.value and item.state != MemoryItemState.ACTIVE.value
    await authorize_scope_row(db, actor, scope, manage=manage)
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


async def revise_memory_item(db: AsyncSession, actor: MemoryActor, item_id: int, expected_revision: int, body: MemoryReviseIn) -> MemoryItemOut:
    """条件更新生效条目：同事务同步维护 search_text，文本变更时清空旧向量并入队异步回填，旧版本返回 412。"""
    item, scope = await load_item_and_scope(db, actor.tenant_id, item_id)
    await authorize_scope_row(db, actor, scope, manage=True)
    new_subject = body.subject.strip() if body.subject is not None else item.subject
    new_content = body.content.strip() if body.content is not None else item.content
    new_applies_when = (body.applies_when.strip() or None) if body.applies_when is not None else item.applies_when
    text_changed = (new_subject != item.subject) or (new_content != item.content) or (new_applies_when != item.applies_when)
    values: dict[str, Any] = {
        "revision": MemoryItem.revision + 1,
        "confirmed_by_user_id": actor.user_id,
        "confirmed_at": shanghai_now(naive=True),
    }
    if body.subject is not None:
        values["subject"] = new_subject
    if body.content is not None:
        values["content"] = new_content
    if body.applies_when is not None:
        values["applies_when"] = new_applies_when
    if body.valid_to is not None:
        values["valid_to"] = body.valid_to
    if body.pinned is not None:
        values["pinned"] = body.pinned
    if text_changed:
        values["search_text"] = build_search_text(new_subject, new_content, new_applies_when)
        values["embedding"] = None
        values["embedding_key"] = None
        values["embedding_dim"] = None
        values["embedding_revision"] = None
    else:
        values["embedding_revision"] = case((MemoryItem.embedding.is_not(None), MemoryItem.revision + 1), else_=None)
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
    add_evidence(db, item, (EvidenceRef(MemorySourceType.MANUAL.value, f"user:{actor.user_id}", f"r{item.revision}"),))
    needs_embed = text_changed or item.embedding is None
    if needs_embed:
        await enqueue_index_upsert(db, item, generation=_generation())
    await db.flush()
    out = (await serialize_items(db, [item], {int(scope.id): scope}))[0]
    await db.commit()
    if needs_embed:
        await _wake(MEMORY_INDEX_WAKEUP)
    return out


async def forget_memory_item(db: AsyncSession, actor: MemoryActor, item_id: int, expected_revision: int, body: MemoryForgetIn) -> MemoryItemOut:
    """遗忘：同事务取消可见性、清空正文/search_text/向量与关联待审副本，并保留不含正文的抑制墓碑。"""
    item, scope = await load_item_and_scope(db, actor.tenant_id, item_id)
    await authorize_scope_row(db, actor, scope, manage=True)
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
            search_text="",
            embedding=None,
            embedding_key=None,
            embedding_dim=None,
            embedding_revision=None,
            pinned=False,
            pref_key=None,
            review_note=(body.note or None),
        )
        .execution_options(synchronize_session=False)
    )
    if result.rowcount != 1:
        await db.rollback()
        raise _precondition_failed()
    await suppress_item_evidence(db, item, MemorySuppressionReason.FORGOTTEN)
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
        proposal.search_text = ""
        proposal.embedding = None
        proposal.embedding_key = None
        proposal.embedding_dim = None
        proposal.embedding_revision = None
        proposal.revision = int(proposal.revision) + 1
        await suppress_item_evidence(db, proposal, MemorySuppressionReason.FORGOTTEN)
    await db.refresh(item)
    await db.flush()
    out = (await serialize_items(db, [item], {int(scope.id): scope}))[0]
    await db.commit()
    return out


async def review_memory_proposal(
    db: AsyncSession,
    actor: MemoryActor,
    proposal_id: int,
    expected_revision: int,
    body: MemoryReviewIn,
) -> MemoryItemOut:
    """审核待审建议：群内在短事务中锁定审批人成员行并复核当前角色；修订建议同时核对建议与目标版本。"""
    proposal, scope = await load_item_and_scope(db, actor.tenant_id, proposal_id)
    await authorize_scope_row(db, actor, scope, manage=True, lock_member=True)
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
                search_text="",
                embedding=None,
                embedding_key=None,
                embedding_dim=None,
                embedding_revision=None,
                review_note=body.note,
                confirmed_by_user_id=actor.user_id,
                confirmed_at=now,
            )
            .execution_options(synchronize_session=False)
        )
        if rejected.rowcount != 1:
            await db.rollback()
            raise _precondition_failed()
        await suppress_item_evidence(db, proposal, MemorySuppressionReason.REJECTED)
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
                search_text="",
                embedding=None,
                embedding_key=None,
                embedding_dim=None,
                embedding_revision=None,
                confirmed_by_user_id=actor.user_id,
                confirmed_at=now,
                review_note=body.note or proposal.review_note,
            )
            .execution_options(synchronize_session=False)
        )
        if proposal_applied.rowcount != 1:
            await db.rollback()
            raise _precondition_failed()
        new_subject = (body.subject or proposal.subject).strip()
        new_content = (body.content or proposal.content).strip()
        target_values: dict[str, Any] = {
            "subject": new_subject,
            "content": new_content,
            "applies_when": proposal.applies_when,
            "search_text": build_search_text(new_subject, new_content, proposal.applies_when),
            "embedding": None,
            "embedding_key": None,
            "embedding_dim": None,
            "embedding_revision": None,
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
        add_evidence(
            db,
            target,
            [EvidenceRef(e.source_type, e.source_id, e.source_version, e.locator) for e in evidence_rows]
            or [EvidenceRef(MemorySourceType.MANUAL.value, f"user:{actor.user_id}", f"r{target.revision}")],
        )
        await enqueue_index_upsert(db, target, generation=generation)
        await db.flush()
        result_item = target
    else:
        new_subject = body.subject.strip() if body.subject is not None else proposal.subject
        new_content = body.content.strip() if body.content is not None else proposal.content
        activate_values: dict[str, Any] = {
            "state": MemoryItemState.ACTIVE.value,
            "revision": MemoryItem.revision + 1,
            "search_text": build_search_text(new_subject, new_content, proposal.applies_when),
            "embedding": None,
            "embedding_key": None,
            "embedding_dim": None,
            "embedding_revision": None,
            "confirmed_by_user_id": actor.user_id,
            "confirmed_at": now,
            "review_note": body.note or proposal.review_note,
        }
        if body.subject is not None:
            activate_values["subject"] = new_subject
        if body.content is not None:
            activate_values["content"] = new_content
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
    """更新范围策略；学习或提炼策略变化时递增策略版本，重新开启提炼时推进 enabled_since_at 水位线。"""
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
        if value is None or settings.get(name, DEFAULT_SCOPE_SETTINGS[name]) == value:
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


async def on_space_message_withdrawn(db: AsyncSession, *, tenant_id: int, space_id: str, message_id: str) -> None:
    """群消息撤回监听（由空间域在 withdraw_space_message 同事务调用）。"""
    del space_id
    await invalidate_memory_sources(db, tenant_id=tenant_id, source_type=MemorySourceType.SPACE_MESSAGE.value, source_ids=[message_id])


async def on_run_messages_deleted(db: AsyncSession, *, tenant_id: int, message_ids: Sequence[int]) -> None:
    """会话或消息删除监听（由会话域在删除会话同事务调用）。"""
    await invalidate_memory_sources(db, tenant_id=tenant_id, source_type=MemorySourceType.RUN_MESSAGE.value, source_ids=[str(i) for i in message_ids])
