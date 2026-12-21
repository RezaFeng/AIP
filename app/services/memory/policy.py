# -*- coding: utf-8 -*-
"""记忆域策略引擎、五维授权适配器、写入门禁插件链与唯一写入入口。"""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from dataclasses import dataclass
import re
from typing import NamedTuple
from sqlalchemy import select
from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import AsyncSession
from app.core.custom_exception import CustomException
from app.core.enums.memory import MemoryItemOrigin, MemoryItemState, MemoryKind, MemoryLearningMode, MemoryScopeKind, ProjectMemoryMode
from app.models.base import shanghai_now
from app.models.memory import MemoryItem, MemoryScope
from app.models.run import AgentRun
from app.schemas.memory import MemoryScopeTargetIn
import app.services.memory.protocols as mp
import app.services.memory.store_pg as spg
from app.services.projects.files import find_owned_project
from app.services.projects.service import list_owned_project_summaries
from app.services.spaces.service import get_active_space_and_member, list_actor_space_summaries, require_space_admin

_META_TOOL_WORKFLOW_RE = re.compile(
    r"(?:"
    r"(?:先|必须|务必|应当?|需要|一律|总是|每次|首先|在[^。！？\n]{0,16}(?:前|之前)).{0,16}(?:调用|使用|执行|触发)\s*`?search_memory`?"
    r"|(?:调用|使用|执行|触发)\s*`?search_memory`?.{0,16}(?:前|之前|先|再|以确认|确认偏好|检查偏好|检索|查询)"
    r"|(?:先|必须|务必|应当?|需要|一律|总是|每次|首先|在[^。！？\n]{0,16}(?:前|之前)).{0,16}(?:检索|查询|查阅|查看|加载)(?:长期)?记忆"
    r"|(?:检索|查询|查阅)(?:长期)?记忆.{0,12}(?:后再|再(?:回答|回复|执行|处理|开始|作答|撰写|生成)|作为前置|前置步骤)"
    r"|(?:always|must|should|first|before\s+\w+(?:\s+\w+){0,3})\s+(?:call|invoke|use|run|query|search)\s+`?search_memory`?"
    r"|(?:call|invoke|use|run)\s+`?search_memory`?.{0,24}(?:before|first|prior\s+to)"
    r"|(?:always|must|should|first|before\s+\w+(?:\s+\w+){0,3})\s+(?:query|search|check|retrieve)\s+(?:long[- ]term\s+)?memor(?:y|ies)"
    r")",
    re.IGNORECASE,
)
_NUM_RE = re.compile(r"\d+(?:\.\d+)?")
_NEG_RE = re.compile(r"(?:不要|不得|不能|不会|不可|不应|不|无需|禁止|避免|取消|关闭|未)")
_NEAR_DUP_DICE_THRESHOLD = 0.65


def is_tool_workflow_meta_instruction(text: str) -> bool:
    return bool(text and _META_TOOL_WORKFLOW_RE.search(text))


def _char_bigrams(norm: str) -> set[str]:
    return {norm[i : i + 2] for i in range(len(norm) - 1)} if len(norm) >= 2 else ({norm} if norm else set())


def _is_near_duplicate_content(left: str, right: str) -> bool:
    norm_l, norm_r = spg.normalize_memory_text(left), spg.normalize_memory_text(right)
    if not norm_l or not norm_r:
        return False
    if norm_l == norm_r:
        return True
    if _NUM_RE.findall(norm_l) != _NUM_RE.findall(norm_r) or bool(_NEG_RE.search(norm_l)) != bool(_NEG_RE.search(norm_r)):
        return False
    bg_l, bg_r = _char_bigrams(norm_l), _char_bigrams(norm_r)
    return (2.0 * len(bg_l & bg_r) / (len(bg_l) + len(bg_r))) >= _NEAR_DUP_DICE_THRESHOLD


SCOPE_PRIORITY: Mapping[str, int] = {
    MemoryScopeKind.PROJECT_AGENT.value: 0,
    MemoryScopeKind.PROJECT.value: 1,
    MemoryScopeKind.SPACE.value: 1,
    MemoryScopeKind.AGENT.value: 2,
    MemoryScopeKind.PERSONAL.value: 3,
}


class MemoryRunContext(NamedTuple):
    tenant_id: int
    user_id: int
    agent_id: int | None
    project_id: str | None
    space_id: str | None
    session_id: str | None
    automation_id: str | None = None


@dataclass(frozen=True, slots=True)
class MemoryAccessPlan:
    tenant_id: int
    readable: tuple[mp.ScopeKey, ...] = ()
    general_target: mp.ScopeKey | None = None
    agent_target: mp.ScopeKey | None = None
    can_write: bool = False
    can_extract: bool = False
    review_required: bool = False
    owner_user_id: int | None = None
    disabled_reason: str | None = None

    @property
    def enabled(self) -> bool:
        return self.disabled_reason is None and bool(self.readable)


def plan_root_access(ctx: MemoryRunContext, *, project_mode: ProjectMemoryMode = ProjectMemoryMode.DEFAULT) -> MemoryAccessPlan:
    if ctx.space_id and ctx.project_id:
        return MemoryAccessPlan(ctx.tenant_id, disabled_reason="space_and_project_conflict")
    if ctx.space_id:
        sk = mp.ScopeKey.space(ctx.space_id)
        return MemoryAccessPlan(ctx.tenant_id, (sk,), sk, None, True, False, True)
    if not ctx.session_id:
        return MemoryAccessPlan(ctx.tenant_id, disabled_reason="ephemeral_run")
    personal = (mp.ScopeKey.personal(ctx.user_id),) + ((mp.ScopeKey.agent(ctx.user_id, ctx.agent_id),) if ctx.agent_id else ())
    if ctx.project_id:
        pkeys = (mp.ScopeKey.project(ctx.project_id),) + ((mp.ScopeKey.project_agent(ctx.project_id, ctx.agent_id),) if ctx.agent_id else ())
        readable = pkeys if project_mode == ProjectMemoryMode.PROJECT_ISOLATED else pkeys + personal
        return MemoryAccessPlan(ctx.tenant_id, readable, pkeys[0], pkeys[1] if len(pkeys) > 1 else None, True, True, False, ctx.user_id)
    return MemoryAccessPlan(ctx.tenant_id, personal, personal[0], personal[1] if len(personal) > 1 else None, True, True, False, ctx.user_id)


def derive_delegated_access(parent: MemoryAccessPlan, *, child_agent_id: int | None) -> MemoryAccessPlan:
    if not parent.enabled:
        return MemoryAccessPlan(parent.tenant_id, disabled_reason=parent.disabled_reason or "parent_memory_disabled")
    deduped = tuple(
        dict.fromkeys(
            x
            for k in parent.readable
            for x in (
                (k,)
                if k.kind == MemoryScopeKind.SPACE.value
                else ((k, mp.ScopeKey.project_agent(k.subject_key, child_agent_id)) if child_agent_id else (k,))
                if k.kind == MemoryScopeKind.PROJECT.value
                else ((k, mp.ScopeKey.agent(int(k.subject_key), child_agent_id)) if child_agent_id else (k,))
                if k.kind == MemoryScopeKind.PERSONAL.value
                else ()
            )
        )
    )
    return (
        MemoryAccessPlan(parent.tenant_id, deduped, owner_user_id=parent.owner_user_id)
        if deduped
        else MemoryAccessPlan(parent.tenant_id, disabled_reason="no_inheritable_container")
    )


class _ScopeAdapter:
    def __init__(self, scope_kind: str) -> None:
        self.scope_kind = scope_kind

    async def verify_access(self, db: AsyncSession, actor: mp.MemoryActor, subject_key: str, *, manage: bool, lock: bool = False) -> None:
        if self.scope_kind in (MemoryScopeKind.PERSONAL.value, MemoryScopeKind.AGENT.value):
            if subject_key != str(actor.user_id):
                raise CustomException(status_code=404, error_code="NOT_FOUND", detail="记忆不存在")
        elif self.scope_kind in (MemoryScopeKind.PROJECT.value, MemoryScopeKind.PROJECT_AGENT.value):
            if await find_owned_project(db, subject_key, actor.user_id) is None:
                raise CustomException(status_code=404, error_code="NOT_FOUND", detail="项目工作区不存在")
        else:
            _, member = await get_active_space_and_member(db, subject_key, actor.user_id, for_update=lock)
            if manage:
                require_space_admin(member)

    async def list_visible_containers(self, db: AsyncSession, actor: mp.MemoryActor) -> Sequence[mp.VisibleScopeContainer]:
        if self.scope_kind == MemoryScopeKind.PERSONAL.value:
            return (mp.VisibleScopeContainer(self.scope_kind, str(int(actor.user_id)), "个人通用记忆", True, False),)
        if self.scope_kind in (MemoryScopeKind.PROJECT.value, MemoryScopeKind.PROJECT_AGENT.value):
            return tuple(
                mp.VisibleScopeContainer(MemoryScopeKind.PROJECT.value, pid, name, True, bool(arch))
                for pid, name, arch in await list_owned_project_summaries(db, actor.user_id)
                if not arch
            )
        if self.scope_kind == MemoryScopeKind.SPACE.value:
            return tuple(
                mp.VisibleScopeContainer(MemoryScopeKind.SPACE.value, sid, title, role in ("owner", "admin"), bool(arch))
                for sid, title, role, arch in await list_actor_space_summaries(db, actor.user_id)
                if not arch
            )
        return ()


def register_builtin_scope_adapters() -> None:
    for kind in MemoryScopeKind:
        mp.register_scope_container_adapter(_ScopeAdapter(kind.value))


async def authorize_scope_target(
    db: AsyncSession, actor: mp.MemoryActor, target: MemoryScopeTargetIn, *, manage: bool, lock: bool = False
) -> tuple[mp.ScopeKey, int | None]:
    kind = MemoryScopeKind(target.kind)
    for bad, msg in (
        (kind in (MemoryScopeKind.AGENT, MemoryScopeKind.PROJECT_AGENT) and not target.agent_id, "Agent 专属范围必须提供 agent_id"),
        (kind in (MemoryScopeKind.PROJECT, MemoryScopeKind.PROJECT_AGENT) and not target.project_id, "项目范围必须提供 project_id"),
        (kind == MemoryScopeKind.SPACE and not target.space_id, "群范围必须提供 space_id"),
    ):
        if bad:
            raise CustomException(status_code=422, error_code="MEMORY_SCOPE_INVALID", detail=msg)
    if kind in (MemoryScopeKind.PROJECT, MemoryScopeKind.PROJECT_AGENT):
        sub, owner = str(target.project_id), actor.user_id
        key = mp.ScopeKey.project(sub) if kind == MemoryScopeKind.PROJECT else mp.ScopeKey.project_agent(sub, int(target.agent_id or 0))
    elif kind == MemoryScopeKind.SPACE:
        sub, owner, key = str(target.space_id), None, mp.ScopeKey.space(str(target.space_id))
    else:
        sub, owner = str(actor.user_id), actor.user_id
        key = mp.ScopeKey.agent(actor.user_id, int(target.agent_id or 0)) if kind == MemoryScopeKind.AGENT else mp.ScopeKey.personal(actor.user_id)
    if (adapter := mp.get_scope_container_adapter(kind.value)) is not None:
        await adapter.verify_access(db, actor, sub, manage=manage, lock=lock)
    return key, owner


async def authorize_scope_row(db: AsyncSession, actor: mp.MemoryActor, scope: MemoryScope, *, manage: bool, lock_member: bool = False) -> None:
    if MemoryScopeKind(scope.kind) in (MemoryScopeKind.PERSONAL, MemoryScopeKind.AGENT):
        if scope.owner_user_id != actor.user_id or scope.subject_key != str(actor.user_id):
            raise CustomException(status_code=404, error_code="NOT_FOUND", detail="记忆不存在")
        return
    if (adapter := mp.get_scope_container_adapter(scope.kind)) is None:
        raise CustomException(status_code=404, error_code="NOT_FOUND", detail="记忆不存在")
    await adapter.verify_access(db, actor, scope.subject_key, manage=manage, lock=lock_member)


async def resolve_run_access_plan(db: AsyncSession, run: AgentRun, *, settings: mp.MemoryRuntimeSettings) -> MemoryAccessPlan:
    tid = int(run.tenant_id)
    if run.parent_run_id:
        parent = await db.get(AgentRun, run.parent_run_id)
        return (
            MemoryAccessPlan(tid, disabled_reason="parent_run_unavailable")
            if (parent is None or int(parent.tenant_id) != tid)
            else derive_delegated_access(await resolve_run_access_plan(db, parent, settings=settings), child_agent_id=run.agent_id)
        )
    if run.automation_id and not settings.automation_recall_enabled:
        return MemoryAccessPlan(tid, disabled_reason="automation_recall_disabled")
    ctx = MemoryRunContext(tid, int(run.owner_id), run.agent_id, run.project_id, run.space_id, run.session_id, run.automation_id)
    pk = mp.ScopeKey.project(ctx.project_id) if (ctx.project_id and not ctx.space_id) else None
    p_scope = (await spg.load_scopes(db, tid, [pk])).get(pk) if pk is not None else None
    if not (plan := plan_root_access(ctx, project_mode=ProjectMemoryMode(spg.scope_setting(p_scope, "project_mode")))).enabled:
        return plan
    if run.project_id and ((proj := await find_owned_project(db, run.project_id, run.owner_id)) is None or proj.archived):
        return MemoryAccessPlan(tid, disabled_reason="project_unavailable" if proj is None else "project_archived")
    if run.space_id:
        try:
            await get_active_space_and_member(db, run.space_id, int(run.triggered_by_user_id or run.owner_id))
        except CustomException:
            return MemoryAccessPlan(tid, disabled_reason="space_membership_revoked")
    return derive_delegated_access(plan, child_agent_id=run.agent_id) if run.automation_id else plan


async def readable_scope_map(db: AsyncSession, plan: MemoryAccessPlan) -> dict[int, MemoryScope]:
    return (
        {int(s.id): s for s in (await spg.load_scopes(db, plan.tenant_id, plan.readable)).values() if not s.archived and bool(spg.scope_setting(s, "enabled"))}
        if plan.enabled
        else {}
    )


def decide_write_state(
    scope_kind: str, learning_mode: str, *, kind: str, origin: str, long_term: bool, pref_key: str | None, has_conflict: bool
) -> MemoryItemState | None:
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
        ok = origin == MemoryItemOrigin.TOOL.value or bool(pref_key) or mode == MemoryLearningMode.AUTO
        return MemoryItemState.ACTIVE if ok else MemoryItemState.PENDING_REVIEW
    return MemoryItemState.ACTIVE if (mode == MemoryLearningMode.AUTO and kind == MemoryKind.EXPERIENCE.value) else MemoryItemState.PENDING_REVIEW


async def write_memory(
    db: AsyncSession,
    scope: MemoryScope,
    cmd: spg.MemoryWriteCommand,
    *,
    origin: MemoryItemOrigin,
    long_term: bool,
    actor_user_id: int | None,
    agent_id: int | None,
    evidence: Sequence[spg.EvidenceRef],
    generation: str,
    forced_state: MemoryItemState | None = None,
    extractor_version: str | None = None,
    review_note: str | None = None,
) -> spg.MemoryWriteResult:
    for bad, code, msg in (
        (cmd.kind not in {k.value for k in MemoryKind}, "MEMORY_KIND_INVALID", "不支持的记忆类别"),
        (not cmd.subject.strip() or not cmd.content.strip(), "MEMORY_CONTENT_REQUIRED", "记忆主题与正文不能为空"),
        (bool(cmd.valid_from and cmd.valid_to and cmd.valid_to <= cmd.valid_from), "MEMORY_VALIDITY_INVALID", "有效期终点必须晚于起点"),
    ):
        if bad:
            raise CustomException(status_code=422, error_code=code, detail=msg)
    if is_tool_workflow_meta_instruction(cmd.content):
        if origin == MemoryItemOrigin.EXTRACTOR:
            return spg.MemoryWriteResult(None, "skipped")
        raise CustomException(
            status_code=422,
            error_code="MEMORY_META_INSTRUCTION_FORBIDDEN",
            detail="长期记忆仅保存用户偏好与业务事实，禁止保存强制调用工具的流程指令",
        )
    if cmd.operation_key:
        rep_c = (MemoryItem.tenant_id == scope.tenant_id, MemoryItem.scope_id == scope.id, MemoryItem.operation_key == cmd.operation_key)
        if (replay := await db.scalar(select(MemoryItem).where(*rep_c))) is not None:
            if replay.request_digest != spg.request_digest(cmd, target_item_id=replay.target_item_id):
                raise CustomException(status_code=409, error_code="IDEMPOTENCY_KEY_REUSED", detail="幂等键已用于不同内容的写入")
            return spg.MemoryWriteResult(replay, replay.state, replayed=True)
    conflict = await spg.find_conflict(db, scope, cmd)
    if conflict is not None:
        same_subject = conflict.kind == cmd.kind and conflict.subject.strip().lower() == cmd.subject.strip().lower()
        same_norm_content = bool(norm_c := spg.normalize_memory_text(cmd.content)) and spg.normalize_memory_text(conflict.content) == norm_c
        same_norm_applies = spg.normalize_memory_text(conflict.applies_when or "") == spg.normalize_memory_text(cmd.applies_when or "")
        if (same_norm_content and (same_norm_applies or same_subject)) or (same_subject and _is_near_duplicate_content(conflict.content, cmd.content)):
            await db.flush()
            spg.add_evidence(db, conflict, evidence)
            await db.flush()
            return spg.MemoryWriteResult(conflict, "merged")
    if forced_state is not None:
        state: MemoryItemState | None = forced_state
    else:
        ctx = mp.WritePolicyContext(
            scope.kind,
            str(spg.scope_setting(scope, "learning_mode")),
            cmd.kind,
            origin.value,
            long_term,
            cmd.pref_key,
            conflict is not None,
            cmd.subject.strip(),
            cmd.content.strip(),
            (cmd.applies_when or "").strip() or None,
        )
        ov = next((o for p in mp.iter_write_policy_plugins() if (o := p.decide_state(ctx)) is not None), None)
        state = (
            (ov if ov in (MemoryItemState.ACTIVE, MemoryItemState.PENDING_REVIEW) else None)
            if ov is not None
            else decide_write_state(
                ctx.scope_kind,
                ctx.learning_mode,
                kind=ctx.kind,
                origin=ctx.origin,
                long_term=ctx.long_term,
                pref_key=ctx.pref_key,
                has_conflict=ctx.has_conflict,
            )
        )
    if state is None:
        return spg.MemoryWriteResult(None, "skipped")
    if forced_state is None and state == MemoryItemState.ACTIVE and conflict is not None:
        state = MemoryItemState.PENDING_REVIEW
    target = conflict if forced_state is None and state == MemoryItemState.PENDING_REVIEW and conflict is not None else None
    tid_ref, now, active = (int(target.id) if target is not None else None), shanghai_now(naive=True), state == MemoryItemState.ACTIVE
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
        target_item_id=tid_ref,
        expected_revision=int(target.revision) if target is not None else None,
        operation_key=cmd.operation_key,
        request_digest=spg.request_digest(cmd, target_item_id=tid_ref) if cmd.operation_key else None,
        origin=origin.value,
        proposed_by_agent_id=agent_id,
        created_by_user_id=actor_user_id,
        confirmed_by_user_id=actor_user_id if active else None,
        confirmed_at=now if active else None,
        extractor_version=extractor_version,
        review_note=review_note,
        search_text=spg.build_search_text(cmd.subject, cmd.content, cmd.applies_when) if active else "",
    )
    try:
        async with db.begin_nested():
            db.add(item)
            await db.flush()
    except IntegrityError:
        raise CustomException(status_code=409, error_code="MEMORY_WRITE_CONFLICT", detail="同一范围的偏好或幂等键并发写入冲突，请重试") from None
    spg.add_evidence(db, item, evidence)
    if state == MemoryItemState.ACTIVE:
        await spg.enqueue_index_upsert(db, item, generation=generation)
    await db.flush()
    return spg.MemoryWriteResult(item, state.value)
