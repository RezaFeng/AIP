# -*- coding: utf-8 -*-
"""多租户五维记忆域薄门面：运行时装配、管理 CRUD 与跨四维总览聚合。"""
from __future__ import annotations

from collections.abc import Mapping, Sequence
from datetime import datetime
from typing import Any
from sqlalchemy import and_, case, func, or_, select, update
from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import AsyncSession
from app.core.custom_exception import CustomException
from app.core.enums.common import MessageRole
from app.core.enums.memory import (
    MemoryItemOrigin, MemoryItemState, MemoryKind, MemoryLearningMode, MemoryReviewDecision,
    MemoryScopeKind, MemorySourceType, MemorySuppressionReason, ProjectMemoryMode,
)
from app.core.registry import PluginSlot
from app.core.tenant import tenant_scope
from app.models.agent import AgentConfig
from app.models.base import shanghai_now
from app.models.memory import MemoryEvidence, MemoryItem, MemoryScope
from app.models.run import AgentRun, AgentRunMessage
from app.schemas.memory import (
    MemoryCreateIn, MemoryForgetIn, MemoryItemOut, MemoryItemPageOut, MemoryKindCountsOut, MemoryOverviewOut,
    MemoryRecallItemOut, MemoryReviewIn, MemoryReviseIn, MemoryScopeOverviewItemOut, MemoryScopeTargetIn,
    MemorySearchOut, MemorySettingsOut, MemorySettingsUpdateIn,
)
from app.services.memory.jobs import (
    claim_memory_extract_job as claim_memory_extract_job, claim_memory_index_job as claim_memory_index_job,
    drain_memory_jobs as drain_memory_jobs, execute_memory_extract_job as execute_memory_extract_job,
    execute_memory_index_job as execute_memory_index_job,
)
from app.services.memory.policy import authorize_scope_row, authorize_scope_target, resolve_run_access_plan, write_memory as write_memory
from app.services.memory.protocols import MemoryActor as MemoryActor, MemoryRuntimeSettings, ScopeKey as ScopeKey, get_scope_container_adapter
from app.services.memory.recall import recall_budget_tokens, recall_for_run as recall_for_run, recall_in_scopes
from app.services.memory.store_pg import (
    CLEAR_EMBEDDING_VALUES, DEFAULT_SCOPE_SETTINGS, MEMORY_EXTRACT_WAKEUP as MEMORY_EXTRACT_WAKEUP,
    MEMORY_INDEX_WAKEUP as MEMORY_INDEX_WAKEUP, EvidenceRef, MemoryDeps as MemoryDeps, MemoryWriteCommand, MemoryWriteResult,
    add_evidence, build_search_text, enqueue_index_upsert, get_or_create_scope, invalidate_memory_sources,
    list_items_in_scope, load_item_and_scope, load_scopes, scope_key_of, scope_out, scope_setting, serialize_items, suppress_item_evidence,
)
from app.services.runtime.streaming.bus import notify_worker_wakeup

_RUNTIME_SLOT: PluginSlot[MemoryDeps] = PluginSlot("memory.service.runtime")
_KINDS = ("preference", "fact", "decision", "experience")
def configure_memory_runtime(deps: MemoryDeps) -> None: _RUNTIME_SLOT.set(deps)
def memory_runtime_or_none() -> MemoryDeps | None: return rt if ((rt := _RUNTIME_SLOT.get()) is not None and rt.settings.enabled) else None
def get_memory_runtime() -> MemoryDeps:
    if (rt := memory_runtime_or_none()) is None:
        raise CustomException(status_code=503, error_code="MEMORY_DISABLED", detail="记忆功能未启用")
    return rt
def _generation() -> str: return rt.settings.index_generation if (rt := memory_runtime_or_none()) is not None else MemoryRuntimeSettings().index_generation
def _etag_err() -> CustomException: return CustomException(status_code=412, error_code="ETAG_MISMATCH", detail="记忆版本已变化，请刷新并核对差异后重试")
async def _load_managed(db: AsyncSession, actor: MemoryActor, item_id: int, *, lock_member: bool = False) -> tuple[MemoryItem, MemoryScope]:
    item, scope = await load_item_and_scope(db, actor.tenant_id, item_id)
    await authorize_scope_row(db, actor, scope, manage=True, lock_member=lock_member)
    return item, scope
async def _update_item_versioned(
    db: AsyncSession, tenant_id: int, item_id: int, expected_revision: int, expected_state: MemoryItemState,
    values: Mapping[str, Any], *, scope_id: int | None = None, conflict_exc: CustomException | None = None,
) -> None:
    conds = [MemoryItem.tenant_id == tenant_id, MemoryItem.id == item_id, MemoryItem.revision == expected_revision,
             MemoryItem.state == expected_state.value, *([MemoryItem.scope_id == scope_id] if scope_id is not None else [])]
    if (await db.execute(update(MemoryItem).where(*conds).values(**values, revision=MemoryItem.revision + 1).execution_options(
        synchronize_session=False))).rowcount != 1:
        await db.rollback()
        raise conflict_exc or _etag_err()
async def _commit_item(db: AsyncSession, item: MemoryItem, scope: MemoryScope, *, wake_index: bool) -> MemoryItemOut:
    await db.flush()
    out = (await serialize_items(db, [item], {int(scope.id): scope}))[0]
    await db.commit()
    if wake_index:
        await notify_worker_wakeup(MEMORY_INDEX_WAKEUP)
    return out
async def get_memory_overview(db: AsyncSession, actor: MemoryActor) -> MemoryOverviewOut:
    p_ad, s_ad = get_scope_container_adapter(MemoryScopeKind.PROJECT.value), get_scope_container_adapter(MemoryScopeKind.SPACE.value)
    projects = {c.subject_key: c.label for c in (await p_ad.list_visible_containers(db, actor) if p_ad else ()) if not c.archived}
    spaces = {c.subject_key: (c.label, c.can_manage) for c in (await s_ad.list_visible_containers(db, actor) if s_ad else ()) if not c.archived}
    branches = [
        and_(MemoryScope.kind.in_((MemoryScopeKind.PERSONAL.value, MemoryScopeKind.AGENT.value)), MemoryScope.subject_key == str(int(actor.user_id))),
        *([and_(MemoryScope.kind.in_((MemoryScopeKind.PROJECT.value, MemoryScopeKind.PROJECT_AGENT.value)),
                MemoryScope.subject_key.in_(list(projects)))] if projects else []),
        *([and_(MemoryScope.kind == MemoryScopeKind.SPACE.value, MemoryScope.subject_key.in_(list(spaces)))] if spaces else []),
    ]
    scopes = list((await db.scalars(select(MemoryScope).where(
        MemoryScope.tenant_id == actor.tenant_id, MemoryScope.is_deleted == 0, MemoryScope.archived.is_(False), or_(*branches)))).all())
    by_key, sids, agg = {scope_key_of(s): s for s in scopes}, [int(s.id) for s in scopes], {}
    if sids:
        stmt = select(
            MemoryItem.scope_id, MemoryItem.state, MemoryItem.kind, func.count(MemoryItem.id),
            func.sum(case((MemoryItem.pinned.is_(True), 1), else_=0)), func.max(MemoryItem.update_time),
        ).where(MemoryItem.tenant_id == actor.tenant_id, MemoryItem.scope_id.in_(sids),
                MemoryItem.state.in_((MemoryItemState.ACTIVE.value, MemoryItemState.PENDING_REVIEW.value)),
                MemoryItem.is_deleted == 0).group_by(MemoryItem.scope_id, MemoryItem.state, MemoryItem.kind)
        for sid, st, kind, cnt, pcnt, upd in (await db.execute(stmt)).all():
            b, c = agg.setdefault(int(sid), {"a": 0, "p": 0, "pin": 0, "k": {k: 0 for k in _KINDS}, "au": None, "u": None}), int(cnt or 0)
            b["u"] = max(b["u"], upd) if (isinstance(upd, datetime) and b["u"]) else (upd if isinstance(upd, datetime) else b["u"])
            if st == MemoryItemState.ACTIVE.value:
                b["a"], b["pin"] = b["a"] + c, b["pin"] + int(pcnt or 0)
                b["au"] = max(b["au"], upd) if (isinstance(upd, datetime) and b["au"]) else (upd if isinstance(upd, datetime) else b["au"])
                if kind in b["k"]:
                    b["k"][kind] += c
            elif st == MemoryItemState.PENDING_REVIEW.value:
                b["p"] += c
    aids = sorted({int(s.agent_id) for s in scopes if s.agent_id is not None})
    anames = {int(i): str(n) for i, n in (await db.execute(select(AgentConfig.id, AgentConfig.name).where(AgentConfig.id.in_(aids)))).all()} if aids else {}
    def _card(sk: MemoryScopeKind, s: MemoryScope | None, label: str, cm: bool, **kw: Any) -> MemoryScopeOverviewItemOut:
        b = agg.get(int(s.id)) if s is not None else None
        return MemoryScopeOverviewItemOut(
            scope_kind=sk, scope_id=int(s.id) if s else None, label=label, can_manage=cm, enabled=bool(scope_setting(s, "enabled")),
            active_count=b["a"] if b else 0, pending_review_count=(b["p"] if b else 0) if cm else 0, pinned_count=b["pin"] if b else 0,
            by_kind=MemoryKindCountsOut(**b["k"]) if b else MemoryKindCountsOut(),
            updated_at=((b["u"] if cm else b["au"]) if b else None) or (s.update_time if s else None), **kw,
        )
    _sort = lambda xs: sorted(xs, key=lambda i: (0 if (t := i.active_count + i.pending_review_count) > 0 else 1, -t, -i.pinned_count, i.label))  # noqa: E731
    personal = _card(MemoryScopeKind.PERSONAL, by_key.get(ScopeKey.personal(actor.user_id)), "个人通用记忆", True)
    agents = _sort([_card(MemoryScopeKind.AGENT, s, anames.get(int(s.agent_id), f"智能体#{s.agent_id}"), True, agent_id=int(s.agent_id))
                    for s in scopes if s.kind == MemoryScopeKind.AGENT.value and s.agent_id is not None])
    proj_items = _sort([
        *(_card(MemoryScopeKind.PROJECT, by_key.get(ScopeKey.project(pid)), pname, True, project_id=pid) for pid, pname in projects.items()),
        *(_card(MemoryScopeKind.PROJECT_AGENT, s, f"{projects[s.subject_key]} · {anames.get(int(s.agent_id), f'智能体#{s.agent_id}')}",
                True, agent_id=int(s.agent_id), project_id=s.subject_key)
          for s in scopes if s.kind == MemoryScopeKind.PROJECT_AGENT.value and s.agent_id is not None and s.subject_key in projects),
    ])
    space_items = _sort([_card(MemoryScopeKind.SPACE, by_key.get(ScopeKey.space(sid)), t, cm, space_id=sid) for sid, (t, cm) in spaces.items()])
    cards = [personal, *agents, *proj_items, *space_items]
    return MemoryOverviewOut(
        total_active=sum(i.active_count for i in cards), total_pending_review=sum(i.pending_review_count for i in cards),
        total_pinned=sum(i.pinned_count for i in cards), totals_by_kind=MemoryKindCountsOut(**{k: sum(getattr(i.by_kind, k) for i in cards) for k in _KINDS}),
        personal=personal, agents=agents, projects=proj_items, spaces=space_items,
    )
async def list_memory_items(
    db: AsyncSession, actor: MemoryActor, target: MemoryScopeTargetIn, *, state: MemoryItemState | None,
    page: int, page_size: int, kind: MemoryKind | None = None, q: str | None = None,
) -> MemoryItemPageOut:
    need_mgr = MemoryScopeKind(target.kind) == MemoryScopeKind.SPACE and state in (None, MemoryItemState.PENDING_REVIEW)
    key, _ = await authorize_scope_target(db, actor, target, manage=need_mgr)
    if (scope := (await load_scopes(db, actor.tenant_id, [key])).get(key)) is None:
        return MemoryItemPageOut(items=[], total=0, page=page, page_size=page_size)
    states = [state.value] if state is not None else [MemoryItemState.ACTIVE.value, MemoryItemState.PENDING_REVIEW.value]
    rows, total = await list_items_in_scope(db, actor.tenant_id, int(scope.id), states=states, kind=kind, q=q, page=page, page_size=page_size)
    return MemoryItemPageOut(items=await serialize_items(db, rows, {int(scope.id): scope}), total=total, page=page, page_size=page_size)
async def get_memory_item(db: AsyncSession, actor: MemoryActor, item_id: int) -> MemoryItemOut:
    item, scope = await load_item_and_scope(db, actor.tenant_id, item_id)
    await authorize_scope_row(db, actor, scope, manage=(scope.kind == MemoryScopeKind.SPACE.value and item.state != MemoryItemState.ACTIVE.value))
    return (await serialize_items(db, [item], {int(scope.id): scope}))[0]
async def create_memory_item(db: AsyncSession, actor: MemoryActor, body: MemoryCreateIn) -> MemoryItemOut:
    key, owner = await authorize_scope_target(db, actor, body.scope, manage=True)
    scope = await get_or_create_scope(db, actor.tenant_id, key, owner_user_id=owner)
    if scope.archived:
        raise CustomException(status_code=409, error_code="MEMORY_SCOPE_ARCHIVED", detail="记忆范围已停用")
    cmd = MemoryWriteCommand(body.kind.value, body.subject, body.content, body.applies_when, body.pref_key,
                             body.valid_from, body.valid_to, body.pinned, body.operation_key)
    res = await write_memory(
        db, scope, cmd, origin=MemoryItemOrigin.MANUAL, long_term=True, actor_user_id=actor.user_id, agent_id=None,
        evidence=(EvidenceRef(MemorySourceType.MANUAL.value, f"user:{actor.user_id}"),), generation=_generation(), forced_state=MemoryItemState.ACTIVE,
    )
    assert res.item is not None
    return await _commit_item(db, res.item, scope, wake_index=True)
async def revise_memory_item(db: AsyncSession, actor: MemoryActor, item_id: int, expected_revision: int, body: MemoryReviseIn) -> MemoryItemOut:
    item, scope = await _load_managed(db, actor, item_id)
    new_sub = body.subject.strip() if body.subject is not None else item.subject
    new_cnt = body.content.strip() if body.content is not None else item.content
    new_app = (body.applies_when.strip() or None) if body.applies_when is not None else item.applies_when
    changed = (new_sub, new_cnt, new_app) != (item.subject, item.content, item.applies_when)
    vals: dict[str, Any] = {
        "confirmed_by_user_id": actor.user_id, "confirmed_at": shanghai_now(naive=True),
        **{k: v for k, v, p in (("subject", new_sub, body.subject is not None), ("content", new_cnt, body.content is not None),
                                ("applies_when", new_app, body.applies_when is not None), ("valid_to", body.valid_to, body.valid_to is not None),
                                ("pinned", body.pinned, body.pinned is not None)) if p},
        **({"search_text": build_search_text(new_sub, new_cnt, new_app), **CLEAR_EMBEDDING_VALUES} if changed
           else {"embedding_revision": case((MemoryItem.embedding.is_not(None), MemoryItem.revision + 1), else_=None)}),
    }
    await _update_item_versioned(db, actor.tenant_id, item_id, expected_revision, MemoryItemState.ACTIVE, vals, scope_id=int(scope.id))
    await db.refresh(item)
    add_evidence(db, item, (EvidenceRef(MemorySourceType.MANUAL.value, f"user:{actor.user_id}", f"r{item.revision}"),))
    needs_embed = changed or item.embedding is None
    if needs_embed:
        await enqueue_index_upsert(db, item, generation=_generation())
    return await _commit_item(db, item, scope, wake_index=needs_embed)
async def forget_memory_item(db: AsyncSession, actor: MemoryActor, item_id: int, expected_revision: int, body: MemoryForgetIn) -> MemoryItemOut:
    item, scope = await _load_managed(db, actor, item_id)
    vals = {"state": MemoryItemState.FORGOTTEN.value, "content": "", "applies_when": None, "search_text": "",
            "pinned": False, "pref_key": None, "review_note": body.note or None, **CLEAR_EMBEDDING_VALUES}
    await _update_item_versioned(db, actor.tenant_id, item_id, expected_revision, MemoryItemState.ACTIVE, vals)
    await suppress_item_evidence(db, item, MemorySuppressionReason.FORGOTTEN)
    for p in (await db.scalars(select(MemoryItem).where(
        MemoryItem.tenant_id == actor.tenant_id, MemoryItem.target_item_id == item_id, MemoryItem.state == MemoryItemState.PENDING_REVIEW.value,
    ))).all():
        p.state, p.content, p.search_text, p.revision = MemoryItemState.INVALIDATED.value, "", "", int(p.revision) + 1
        p.embedding = p.embedding_key = p.embedding_dim = p.embedding_revision = None
        await suppress_item_evidence(db, p, MemorySuppressionReason.FORGOTTEN)
    await db.refresh(item)
    return await _commit_item(db, item, scope, wake_index=False)
async def review_memory_proposal(
    db: AsyncSession, actor: MemoryActor, proposal_id: int, expected_revision: int, body: MemoryReviewIn,
) -> MemoryItemOut:
    proposal, scope = await _load_managed(db, actor, proposal_id, lock_member=True)
    if proposal.state != MemoryItemState.PENDING_REVIEW.value or int(proposal.revision) != expected_revision:
        await db.rollback()
        raise _etag_err()
    gen, sid = _generation(), int(scope.id)
    base: dict[str, Any] = {"confirmed_by_user_id": actor.user_id, "confirmed_at": shanghai_now(naive=True), **CLEAR_EMBEDDING_VALUES}
    if body.decision == MemoryReviewDecision.REJECT:
        await _update_item_versioned(
            db, actor.tenant_id, proposal_id, expected_revision, MemoryItemState.PENDING_REVIEW,
            {**base, "state": MemoryItemState.REJECTED.value, "content": "", "search_text": "", "review_note": body.note}, scope_id=sid,
        )
        await suppress_item_evidence(db, proposal, MemorySuppressionReason.REJECTED)
        await db.refresh(proposal)
        return await _commit_item(db, proposal, scope, wake_index=True)
    new_sub = body.subject.strip() if body.subject is not None else proposal.subject
    new_cnt = body.content.strip() if body.content is not None else proposal.content
    st_text = build_search_text(new_sub, new_cnt, proposal.applies_when)
    if proposal.target_item_id is not None:
        await _update_item_versioned(
            db, actor.tenant_id, proposal_id, expected_revision, MemoryItemState.PENDING_REVIEW,
            {**base, "state": MemoryItemState.APPLIED.value, "search_text": "", "review_note": body.note or proposal.review_note}, scope_id=sid,
        )
        assert proposal.expected_revision is not None
        await _update_item_versioned(
            db, actor.tenant_id, proposal.target_item_id, int(proposal.expected_revision), MemoryItemState.ACTIVE,
            {**base, "subject": new_sub, "content": new_cnt, "applies_when": proposal.applies_when, "search_text": st_text,
             "valid_from": proposal.valid_from, "valid_to": proposal.valid_to},
            scope_id=sid, conflict_exc=CustomException(status_code=409, error_code="MEMORY_TARGET_CHANGED", detail="被替换的记忆已被他人更改，请重新确认差异"),
        )
        target = await db.get(MemoryItem, proposal.target_item_id, populate_existing=True)
        assert target is not None
        evs = (await db.scalars(select(MemoryEvidence).where(
            MemoryEvidence.tenant_id == actor.tenant_id, MemoryEvidence.item_id == proposal.id, MemoryEvidence.suppressed.is_(False),
        ))).all()
        add_evidence(db, target, [EvidenceRef(e.source_type, e.source_id, e.source_version, e.locator) for e in evs]
                     or [EvidenceRef(MemorySourceType.MANUAL.value, f"user:{actor.user_id}", f"r{target.revision}")])
        result_item = target
    else:
        a_vals = {**base, "state": MemoryItemState.ACTIVE.value, "search_text": st_text, "review_note": body.note or proposal.review_note,
                  **({"subject": new_sub} if body.subject is not None else {}), **({"content": new_cnt} if body.content is not None else {})}
        try:
            async with db.begin_nested():
                await _update_item_versioned(db, actor.tenant_id, proposal_id, expected_revision, MemoryItemState.PENDING_REVIEW, a_vals, scope_id=sid)
        except IntegrityError:
            await db.rollback()
            raise CustomException(status_code=409, error_code="MEMORY_WRITE_CONFLICT", detail="同一偏好键已有生效记忆，请改为修订") from None
        await db.refresh(proposal)
        result_item = proposal
    await enqueue_index_upsert(db, result_item, generation=gen)
    return await _commit_item(db, result_item, scope, wake_index=True)
def _settings_out(scope: MemoryScope | None) -> MemorySettingsOut:
    return MemorySettingsOut(
        scope=scope_out(scope) if scope is not None else None, enabled=bool(scope_setting(scope, "enabled")),
        learning_mode=MemoryLearningMode(scope_setting(scope, "learning_mode")), project_mode=ProjectMemoryMode(scope_setting(scope, "project_mode")),
        extraction_enabled=bool(scope_setting(scope, "extraction_enabled")), policy_version=int(scope.policy_version) if scope is not None else 1,
    )
async def get_memory_settings(db: AsyncSession, actor: MemoryActor, target: MemoryScopeTargetIn) -> MemorySettingsOut:
    key, _ = await authorize_scope_target(db, actor, target, manage=False)
    return _settings_out((await load_scopes(db, actor.tenant_id, [key])).get(key))
async def update_memory_settings(db: AsyncSession, actor: MemoryActor, body: MemorySettingsUpdateIn) -> MemorySettingsOut:
    key, owner = await authorize_scope_target(db, actor, body.scope, manage=True)
    if body.project_mode is not None and key.kind != MemoryScopeKind.PROJECT.value:
        raise CustomException(status_code=422, error_code="MEMORY_SETTING_INVALID", detail="项目读取模式仅适用于 project 范围")
    scope = await get_or_create_scope(db, actor.tenant_id, key, owner_user_id=owner)
    settings, bump = dict(scope.settings or {}), False
    for name, val in (("enabled", body.enabled), ("learning_mode", body.learning_mode.value if body.learning_mode else None),
                      ("project_mode", body.project_mode.value if body.project_mode else None), ("extraction_enabled", body.extraction_enabled)):
        if val is not None and settings.get(name, DEFAULT_SCOPE_SETTINGS[name]) != val:
            settings[name], bump = val, bump or name in ("learning_mode", "extraction_enabled")
            if name == "extraction_enabled" and val:
                scope.enabled_since_at = shanghai_now(naive=True)
    scope.settings, scope.policy_version = settings, int(scope.policy_version) + (1 if bump else 0)
    await db.flush()
    out = _settings_out(scope)
    await db.commit()
    return out
async def search_memories_for_actor(
    deps: MemoryDeps, actor: MemoryActor, target: MemoryScopeTargetIn, query: str, *, context_window: int | None,
) -> MemorySearchOut:
    with tenant_scope(actor.tenant_id):
        async with deps.sessions() as db:
            key, _ = await authorize_scope_target(db, actor, target, manage=False)
            scope = (await load_scopes(db, actor.tenant_id, [key])).get(key)
    budget = recall_budget_tokens(context_window, deps.settings)
    if scope is None or scope.archived or not scope_setting(scope, "enabled"):
        return MemorySearchOut(items=[], budget_tokens=budget, used_tokens=0, semantic_enabled=False)
    res, by_item = await recall_in_scopes(deps, actor.tenant_id, {int(scope.id): scope}, query, budget_tokens=budget)
    with tenant_scope(actor.tenant_id):
        async with deps.sessions() as db:
            ids = [r.item_id for r in res.items]
            rows = (await db.scalars(select(MemoryItem).where(MemoryItem.tenant_id == actor.tenant_id, MemoryItem.id.in_(ids)))).all() if ids else []
            ser = {o.id: o for o in await serialize_items(db, rows, {int(scope.id): scope})}
    items = [MemoryRecallItemOut(item=ser[r.item_id], lexical_score=r.lexical_score, semantic_score=r.semantic_score,
                                 fused_score=by_item[r.item_id].fused_score if r.item_id in by_item else 0.0, pinned_resident=r.pinned)
             for r in res.items if r.item_id in ser]
    return MemorySearchOut(items=items, budget_tokens=res.budget_tokens, used_tokens=res.used_tokens, semantic_enabled=res.semantic_enabled)
async def save_memory_from_run(
    db: AsyncSession, run: AgentRun, cmd: MemoryWriteCommand, *, agent_specific: bool, long_term: bool, settings: MemoryRuntimeSettings,
) -> MemoryWriteResult:
    plan = await resolve_run_access_plan(db, run, settings=settings)
    if not plan.enabled or not plan.can_write or run.parent_run_id or run.automation_id:
        raise CustomException(status_code=403, error_code="MEMORY_WRITE_FORBIDDEN", detail="当前运行无记忆写入权限")
    key = plan.agent_target if agent_specific and plan.agent_target is not None else plan.general_target
    assert key is not None
    scope = await get_or_create_scope(db, plan.tenant_id, key, owner_user_id=plan.owner_user_id)
    if scope.archived:
        raise CustomException(status_code=409, error_code="MEMORY_SCOPE_ARCHIVED", detail="记忆范围已停用")
    msg_id = await db.scalar(select(AgentRunMessage.id).where(
        AgentRunMessage.run_id == run.id, AgentRunMessage.role == MessageRole.USER.value, AgentRunMessage.is_deleted == 0).limit(1))
    ev = (EvidenceRef(MemorySourceType.RUN_MESSAGE.value, str(msg_id), run.id) if msg_id is not None
          else EvidenceRef(MemorySourceType.MANUAL.value, f"user:{run.triggered_by_user_id or run.owner_id}", run.id))
    return await write_memory(
        db, scope, cmd, origin=MemoryItemOrigin.TOOL, long_term=long_term, actor_user_id=int(run.triggered_by_user_id or run.owner_id),
        agent_id=run.agent_id, evidence=(ev,), generation=settings.index_generation,
    )
async def on_space_message_withdrawn(db: AsyncSession, *, tenant_id: int, space_id: str, message_id: str) -> None:
    del space_id
    await invalidate_memory_sources(db, tenant_id=tenant_id, source_type=MemorySourceType.SPACE_MESSAGE.value, source_ids=[message_id])
async def on_run_messages_deleted(db: AsyncSession, *, tenant_id: int, message_ids: Sequence[int]) -> None:
    await invalidate_memory_sources(db, tenant_id=tenant_id, source_type=MemorySourceType.RUN_MESSAGE.value, source_ids=[str(i) for i in message_ids])
