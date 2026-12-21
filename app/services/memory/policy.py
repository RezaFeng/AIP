# -*- coding: utf-8 -*-
"""记忆域策略引擎、五维授权适配器（ScopeContainerAdapter）、写入门禁插件链与唯一写入入口。"""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from dataclasses import dataclass

from sqlalchemy import select
from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.custom_exception import CustomException
from app.core.enums.memory import (
    MemoryItemOrigin,
    MemoryItemState,
    MemoryKind,
    MemoryLearningMode,
    MemoryScopeKind,
    ProjectMemoryMode,
)
from app.models.base import shanghai_now
from app.models.memory import MemoryItem, MemoryScope
from app.models.run import AgentRun
from app.schemas.memory import MemoryScopeTargetIn
from app.services.memory.protocols import (
    MemoryActor,
    MemoryRuntimeSettings,
    ScopeKey,
    VisibleScopeContainer,
    WritePolicyContext,
    get_scope_container_adapter,
    iter_write_policy_plugins,
    register_scope_container_adapter,
)
from app.services.memory.store_pg import (
    EvidenceRef,
    MemoryWriteCommand,
    MemoryWriteResult,
    add_evidence,
    build_search_text,
    enqueue_index_upsert,
    find_conflict,
    load_scopes,
    request_digest,
    scope_setting,
)
from app.services.projects.files import find_owned_project
from app.services.projects.service import list_owned_project_summaries
from app.services.spaces.service import get_active_space_and_member, list_actor_space_summaries, require_space_admin

SCOPE_PRIORITY: Mapping[str, int] = {
    MemoryScopeKind.PROJECT_AGENT.value: 0,
    MemoryScopeKind.PROJECT.value: 1,
    MemoryScopeKind.SPACE.value: 1,
    MemoryScopeKind.AGENT.value: 2,
    MemoryScopeKind.PERSONAL.value: 3,
}
"""冲突时的适用优先级：项目内当前 Agent > 项目通用 > 个人与当前 Agent > 个人通用。"""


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
    """交互式主运行的五维权限矩阵。"""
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
    """子代理与自动化的只读继承：按父运行已授权的容器维度，结合子代理自身专职 agent_id 重新计算。"""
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
# 五维容器授权适配器（收口对 projects / spaces 的跨模块调用）
# ---------------------------------------------------------------------------


class PersonalContainerAdapter:
    """个人通用范围容器适配器。"""

    scope_kind = MemoryScopeKind.PERSONAL.value

    async def verify_access(self, db: AsyncSession, actor: MemoryActor, subject_key: str, *, manage: bool, lock: bool = False) -> None:
        del db, manage, lock
        if subject_key != str(actor.user_id):
            raise CustomException(status_code=404, error_code="NOT_FOUND", detail="记忆不存在")

    async def list_visible_containers(self, db: AsyncSession, actor: MemoryActor) -> Sequence[VisibleScopeContainer]:
        del db
        return (
            VisibleScopeContainer(
                scope_kind=self.scope_kind,
                subject_key=str(int(actor.user_id)),
                label="个人通用记忆",
                can_manage=True,
                archived=False,
            ),
        )


class AgentContainerAdapter:
    """个人与专职智能体范围容器适配器。"""

    scope_kind = MemoryScopeKind.AGENT.value

    async def verify_access(self, db: AsyncSession, actor: MemoryActor, subject_key: str, *, manage: bool, lock: bool = False) -> None:
        del db, manage, lock
        if subject_key != str(actor.user_id):
            raise CustomException(status_code=404, error_code="NOT_FOUND", detail="记忆不存在")

    async def list_visible_containers(self, db: AsyncSession, actor: MemoryActor) -> Sequence[VisibleScopeContainer]:
        del db, actor
        return ()


class ProjectContainerAdapter:
    """自有项目工作区范围容器适配器（同时服务 project 与 project_agent）。"""

    def __init__(self, scope_kind: str = MemoryScopeKind.PROJECT.value) -> None:
        self._scope_kind = scope_kind

    @property
    def scope_kind(self) -> str:
        return self._scope_kind

    async def verify_access(self, db: AsyncSession, actor: MemoryActor, subject_key: str, *, manage: bool, lock: bool = False) -> None:
        del manage, lock
        if await find_owned_project(db, subject_key, actor.user_id) is None:
            raise CustomException(status_code=404, error_code="NOT_FOUND", detail="项目工作区不存在")

    async def list_visible_containers(self, db: AsyncSession, actor: MemoryActor) -> Sequence[VisibleScopeContainer]:
        summaries = await list_owned_project_summaries(db, actor.user_id)
        return tuple(
            VisibleScopeContainer(
                scope_kind=MemoryScopeKind.PROJECT.value,
                subject_key=pid,
                label=name,
                can_manage=True,
                archived=bool(archived),
            )
            for pid, name, archived in summaries
            if not archived
        )


class SpaceContainerAdapter:
    """协作空间范围容器适配器。"""

    scope_kind = MemoryScopeKind.SPACE.value

    async def verify_access(self, db: AsyncSession, actor: MemoryActor, subject_key: str, *, manage: bool, lock: bool = False) -> None:
        _space, member = await get_active_space_and_member(db, subject_key, actor.user_id, for_update=lock)
        if manage:
            require_space_admin(member)

    async def list_visible_containers(self, db: AsyncSession, actor: MemoryActor) -> Sequence[VisibleScopeContainer]:
        summaries = await list_actor_space_summaries(db, actor.user_id)
        return tuple(
            VisibleScopeContainer(
                scope_kind=MemoryScopeKind.SPACE.value,
                subject_key=sid,
                label=title,
                can_manage=role in ("owner", "admin"),
                archived=bool(archived),
            )
            for sid, title, role, archived in summaries
            if not archived
        )


def register_builtin_scope_adapters() -> None:
    """幂等注册五维内置范围容器适配器（由 app/assembly.py 显式装配）。"""
    register_scope_container_adapter(PersonalContainerAdapter())
    register_scope_container_adapter(AgentContainerAdapter())
    register_scope_container_adapter(ProjectContainerAdapter(MemoryScopeKind.PROJECT.value))
    register_scope_container_adapter(ProjectContainerAdapter(MemoryScopeKind.PROJECT_AGENT.value))
    register_scope_container_adapter(SpaceContainerAdapter())


async def authorize_scope_target(
    db: AsyncSession,
    actor: MemoryActor,
    target: MemoryScopeTargetIn,
    *,
    manage: bool,
    lock: bool = False,
) -> tuple[ScopeKey, int | None]:
    """通过已注册 ScopeContainerAdapter 校验当前用户对范围的读取或管理权，返回范围键与管理者用户 ID。"""
    kind = MemoryScopeKind(target.kind)
    if kind in (MemoryScopeKind.AGENT, MemoryScopeKind.PROJECT_AGENT) and not target.agent_id:
        raise CustomException(status_code=422, error_code="MEMORY_SCOPE_INVALID", detail="Agent 专属范围必须提供 agent_id")
    adapter = get_scope_container_adapter(kind.value)
    if kind in (MemoryScopeKind.PROJECT, MemoryScopeKind.PROJECT_AGENT):
        if not target.project_id:
            raise CustomException(status_code=422, error_code="MEMORY_SCOPE_INVALID", detail="项目范围必须提供 project_id")
        if adapter is not None:
            await adapter.verify_access(db, actor, target.project_id, manage=manage, lock=lock)
        key = ScopeKey.project(target.project_id) if kind == MemoryScopeKind.PROJECT else ScopeKey.project_agent(target.project_id, int(target.agent_id or 0))
        return key, actor.user_id
    if kind == MemoryScopeKind.SPACE:
        if not target.space_id:
            raise CustomException(status_code=422, error_code="MEMORY_SCOPE_INVALID", detail="群范围必须提供 space_id")
        if adapter is not None:
            await adapter.verify_access(db, actor, target.space_id, manage=manage, lock=lock)
        return ScopeKey.space(target.space_id), None
    if kind == MemoryScopeKind.AGENT:
        subject_key = str(actor.user_id)
        if adapter is not None:
            await adapter.verify_access(db, actor, subject_key, manage=manage, lock=lock)
        return ScopeKey.agent(actor.user_id, int(target.agent_id or 0)), actor.user_id
    subject_key = str(actor.user_id)
    if adapter is not None:
        await adapter.verify_access(db, actor, subject_key, manage=manage, lock=lock)
    return ScopeKey.personal(actor.user_id), actor.user_id


async def authorize_scope_row(
    db: AsyncSession,
    actor: MemoryActor,
    scope: MemoryScope,
    *,
    manage: bool,
    lock_member: bool = False,
) -> None:
    """按已落库范围行复核当前用户读取或管理权。"""
    kind = MemoryScopeKind(scope.kind)
    if kind in (MemoryScopeKind.PERSONAL, MemoryScopeKind.AGENT):
        if scope.owner_user_id != actor.user_id or scope.subject_key != str(actor.user_id):
            raise CustomException(status_code=404, error_code="NOT_FOUND", detail="记忆不存在")
        return
    adapter = get_scope_container_adapter(kind.value)
    if adapter is not None:
        await adapter.verify_access(db, actor, scope.subject_key, manage=manage, lock=lock_member)
        return
    raise CustomException(status_code=404, error_code="NOT_FOUND", detail="记忆不存在")


async def verify_root_authorization(db: AsyncSession, run: AgentRun) -> str | None:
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
    reason = await verify_root_authorization(db, run)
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
# 写入门禁策略引擎（内置策略 + 可插拔 WritePolicyPlugin 链）
# ---------------------------------------------------------------------------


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
    """内置策略门禁：返回 active / pending_review，或 None（仅当轮或学习关闭，不落库）。"""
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


class MemoryPolicyEngine:
    """可插拔写入门禁与冲突策略引擎：先执行 WritePolicyPlugin 链，未命中时回退内置矩阵。"""

    def decide_state(self, ctx: WritePolicyContext) -> MemoryItemState | None:
        for plugin in iter_write_policy_plugins():
            override = plugin.decide_state(ctx)
            if override is None:
                continue
            if override in (MemoryItemState.ACTIVE, MemoryItemState.PENDING_REVIEW):
                return override
            return None
        return decide_write_state(
            ctx.scope_kind,
            ctx.learning_mode,
            kind=ctx.kind,
            origin=ctx.origin,
            long_term=ctx.long_term,
            pref_key=ctx.pref_key,
            has_conflict=ctx.has_conflict,
        )

    async def find_conflict(self, db: AsyncSession, scope: MemoryScope, cmd: MemoryWriteCommand) -> MemoryItem | None:
        return await find_conflict(db, scope, cmd)


DEFAULT_POLICY_ENGINE = MemoryPolicyEngine()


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
    policy_engine: MemoryPolicyEngine | None = None,
) -> MemoryWriteResult:
    """记忆唯一写入入口：幂等键校验 -> 冲突识别 -> 插件+内置策略门禁 -> 落库条目与证据 -> 同事务登记索引任务。"""
    if cmd.kind not in {k.value for k in MemoryKind}:
        raise CustomException(status_code=422, error_code="MEMORY_KIND_INVALID", detail="不支持的记忆类别")
    if not cmd.subject.strip() or not cmd.content.strip():
        raise CustomException(status_code=422, error_code="MEMORY_CONTENT_REQUIRED", detail="记忆主题与正文不能为空")
    if cmd.valid_from and cmd.valid_to and cmd.valid_to <= cmd.valid_from:
        raise CustomException(status_code=422, error_code="MEMORY_VALIDITY_INVALID", detail="有效期终点必须晚于起点")
    engine = policy_engine or DEFAULT_POLICY_ENGINE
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

    conflict = await engine.find_conflict(db, scope, cmd)
    if conflict is not None and conflict.content.strip() == cmd.content.strip() and (conflict.applies_when or "") == (cmd.applies_when or ""):
        await db.flush()
        add_evidence(db, conflict, evidence)
        await db.flush()
        return MemoryWriteResult(item=conflict, outcome="merged")

    if forced_state is not None:
        state: MemoryItemState | None = forced_state
    else:
        policy_ctx = WritePolicyContext(
            scope_kind=scope.kind,
            learning_mode=str(scope_setting(scope, "learning_mode")),
            kind=cmd.kind,
            origin=origin.value,
            long_term=long_term,
            pref_key=cmd.pref_key,
            has_conflict=conflict is not None,
            subject=cmd.subject.strip(),
            content=cmd.content.strip(),
            applies_when=(cmd.applies_when or "").strip() or None,
        )
        state = engine.decide_state(policy_ctx)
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
        search_text=build_search_text(cmd.subject, cmd.content, cmd.applies_when) if state == MemoryItemState.ACTIVE else "",
    )
    try:
        async with db.begin_nested():
            db.add(item)
            await db.flush()
    except IntegrityError:
        raise CustomException(status_code=409, error_code="MEMORY_WRITE_CONFLICT", detail="同一范围的偏好或幂等键并发写入冲突，请重试") from None
    add_evidence(db, item, evidence)
    if state == MemoryItemState.ACTIVE:
        await enqueue_index_upsert(db, item, generation=generation)
    await db.flush()
    return MemoryWriteResult(item=item, outcome=state.value)
