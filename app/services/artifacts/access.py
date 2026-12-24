# -*- coding: utf-8 -*-
"""产物授权、零 N+1 批量过滤、会话文件可见性与沙箱输入解析。"""

from __future__ import annotations
from collections.abc import Awaitable, Callable, Mapping, Sequence, Set as AbstractSet
from datetime import datetime
from pathlib import Path
from typing import Any, TypeVar
from sqlalchemy import and_, or_, select
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker
from app.core.enums.artifact import ArtifactOrigin as _O, ArtifactState as _S, ArtifactVisibility as _V
from app.core.enums.governance import ResourceType
from app.core.enums.run import RunState
from app.core.registry import PluginRegistry
from app.core.settings import ArtifactStorageSettings as _Cfg
from app.core.tenant import require_current_tenant_id
from app.models.agent import AgentConfig
from app.models.artifact import Artifact
from app.models.base import shanghai_now
from app.models.run import AgentMessageAttachment, AgentRun, AgentRunMessage
from app.services.artifacts.codecs import GENERATED_CONTEXT_MEDIA_TYPES, ArtifactNotFoundError, artifact_read_max_bytes
from app.services.auth.grants import has_resource_grant, resolve_principal_context

_A, _R, _M, _MA = Artifact, AgentRun, AgentRunMessage, AgentMessageAttachment
_Sess = async_sessionmaker[AsyncSession]
_ScopedItemT = TypeVar("_ScopedItemT")
MAX_EXTRA_INPUT_ARTIFACTS, _UNSET = 10, object()
ArtifactAccessProvider = Callable[[AsyncSession, int, Sequence[str]], Awaitable[set[str]]]
RunArtifactAccessProvider = Callable[[AsyncSession, AgentRun, int], Awaitable[bool | None]]
ScopedArtifactIdsProvider = Callable[[AsyncSession, AgentRun], Awaitable[list[str] | None]]
_ARTIFACT_ACCESS_PROVIDERS: PluginRegistry[str, ArtifactAccessProvider] = PluginRegistry("artifacts.access.artifact_access_providers")
_RUN_ARTIFACT_ACCESS_PROVIDERS: PluginRegistry[str, RunArtifactAccessProvider] = PluginRegistry("artifacts.access.run_artifact_access_providers")
_SCOPED_ARTIFACT_IDS_PROVIDERS: PluginRegistry[str, ScopedArtifactIdsProvider] = PluginRegistry("artifacts.access.scoped_artifact_ids_providers")


def _req(cond: bool, msg: str, err: type[Exception] = ValueError) -> None:
    if not cond:
        raise err(msg)


register_artifact_access_provider, unregister_artifact_access_provider = _ARTIFACT_ACCESS_PROVIDERS.register, _ARTIFACT_ACCESS_PROVIDERS.unregister
register_run_artifact_access_provider, unregister_run_artifact_access_provider = (
    _RUN_ARTIFACT_ACCESS_PROVIDERS.register,
    _RUN_ARTIFACT_ACCESS_PROVIDERS.unregister,
)
register_scoped_artifact_ids_provider, unregister_scoped_artifact_ids_provider = (
    _SCOPED_ARTIFACT_IDS_PROVIDERS.register,
    _SCOPED_ARTIFACT_IDS_PROVIDERS.unregister,
)


def ready_artifact_conds(now: datetime | None = None) -> tuple[Any, ...]:
    ts = shanghai_now(naive=True) if now is None else now
    return (_A.state == _S.READY, _A.status == 1, _A.is_deleted == 0, or_(_A.expires_at.is_(None), _A.expires_at > ts))


async def load_scoped_artifact_ids(db: AsyncSession, run: AgentRun) -> list[str] | None:
    for provider in tuple(_SCOPED_ARTIFACT_IDS_PROVIDERS.values()):
        if (ids := await provider(db, run)) is not None:
            return ids
    return None


async def _can_read_run_agent(db: AsyncSession, agent_id: int | None, actor_id: int, *, space_id: str | None = None) -> bool:
    if agent_id is None:
        return True
    if (agent := await db.get(AgentConfig, agent_id)) is None or (agent.owner_id != actor_id and agent.is_deleted != 0):
        return False
    if agent.owner_id == actor_id or agent.is_system_default:
        return True
    tid = agent.tenant_id if agent.tenant_id is not None else require_current_tenant_id()
    return await has_resource_grant(db, await resolve_principal_context(db, tenant_id=tid, user_id=actor_id, space_id=space_id), ResourceType.AGENT, agent.id)


async def can_read_artifact_run(db: AsyncSession, run: AgentRun | None, actor_id: int) -> bool:
    if run is None or run.is_deleted:
        return False
    for provider in tuple(_RUN_ARTIFACT_ACCESS_PROVIDERS.values()):
        if (decision := await provider(db, run, actor_id)) is not None:
            return bool(decision)
    return run.owner_id == actor_id and await _can_read_run_agent(db, run.agent_id, actor_id, space_id=run.space_id)


async def _visible_run_ids(db: AsyncSession, runs_by_id: Mapping[str, AgentRun], actor_id: int | None = None) -> set[str]:
    cache, visible = {}, set()
    for rid, r in runs_by_id.items():
        if r is None or r.is_deleted:
            continue
        eff = r.owner_id if actor_id is None else actor_id
        ck = (eff, r.agent_id)
        ok = (
            await can_read_artifact_run(db, r, eff)
            if (r.space_id is not None and _RUN_ARTIFACT_ACCESS_PROVIDERS)
            else (cache[ck] if ck in cache else cache.setdefault(ck, await _can_read_run_agent(db, r.agent_id, eff)))
        )
        visible.add(rid) if ok else None
    return visible


async def filter_accessible_artifacts(
    db: AsyncSession, owner_id: int, artifacts: Sequence[Artifact], *, check_run: bool = True, check_validity: bool = True
) -> set[str]:
    now, owned, cross_ids, allowed = shanghai_now(naive=True), [], [], set()
    for i in artifacts:
        if check_validity and (i.state != _S.READY or i.status != 1 or i.is_deleted != 0 or (i.expires_at is not None and i.expires_at <= now)):
            continue
        owned.append(i) if i.owner_id == owner_id else (cross_ids.append(i.id) if i.visibility != _V.INTERNAL else None)
    for provider in tuple(_ARTIFACT_ACCESS_PROVIDERS.values()) if cross_ids else ():
        allowed.update(await provider(db, owner_id, cross_ids))
    if not owned:
        return allowed
    rids = sorted({i.run_id for i in owned if i.run_id is not None})
    runs = {r.id: r for r in (await db.scalars(select(_R).where(_R.id.in_(rids)))).all()} if (rids and check_run) else {}
    vis = await _visible_run_ids(db, runs, actor_id=owner_id) if (check_run and runs) else set(runs)
    return allowed | {i.id for i in owned if not (check_run and i.run_id in runs and i.run_id not in vis)}


async def get_owned_artifact(db: AsyncSession, artifact_id: str, owner_id: int, *, check_run: bool = True) -> Artifact:
    art = await db.get(_A, artifact_id)
    _req(art is not None and art.id in await filter_accessible_artifacts(db, owner_id, [art], check_run=check_run), "文件不存在", ArtifactNotFoundError)
    assert art is not None
    return art


async def load_owned_ready_artifacts_map(db: AsyncSession, owner_id: int, artifact_ids: Sequence[str]) -> dict[str, Artifact]:
    ids = list(dict.fromkeys(a for a in artifact_ids if a))
    return {i.id: i for i in (await db.scalars(select(_A).where(_A.id.in_(ids), _A.owner_id == owner_id, *ready_artifact_conds()))).all()} if ids else {}


async def load_accessible_artifacts_by_ids(db: AsyncSession, actor_id: int, artifact_ids: Sequence[str]) -> list[Artifact]:
    if not (ordered := list(dict.fromkeys(a for a in artifact_ids if a))):
        return []
    rows = list((await db.scalars(select(_A).where(_A.id.in_(ordered)))).all())
    allowed = await filter_accessible_artifacts(db, actor_id, rows, check_run=False, check_validity=True)
    _req(len(by_id := {i.id: i for i in rows if i.id in allowed}) == len(ordered), "存在不存在或无权引用的文件", ArtifactNotFoundError)
    return [by_id[a] for a in ordered]


async def load_annotatable_artifacts(
    db: AsyncSession,
    actor_id: int,
    artifact_ids: Sequence[str],
    *,
    session_id: str | None = None,
    project_id: str | None = None,
    space_id: str | None = None,
) -> list[Artifact]:
    """校验批注引用的文件均处于 READY 状态且在当前作用域内对 actor_id 可访问（缺失或越权抛 ArtifactNotFoundError）。"""
    if not (ordered := list(dict.fromkeys(a for a in artifact_ids if a))):
        return []
    if space_id is not None:
        return await load_accessible_artifacts_by_ids(db, actor_id, ordered)
    rows = list((await db.scalars(select(_A).where(_A.id.in_(ordered)))).all())
    allowed = await filter_accessible_artifacts(db, actor_id, rows, check_run=False, check_validity=True)
    in_scope = {a.id for a in rows if a.id in allowed and a.owner_id == actor_id and a.source == _O.UPLOAD and a.run_id is None}
    if session_id is not None and (missing := [a for a in ordered if a in allowed and a not in in_scope]):
        sess_rids = set((await db.scalars(select(_R.id).where(_R.session_id == session_id, _R.owner_id == actor_id, _R.is_deleted == 0))).all())
        if sess_rids:
            in_scope.update(a.id for a in rows if a.id in missing and a.owner_id == actor_id and a.source == _O.GENERATED and a.run_id in sess_rids)
            att_stmt = _join_msg_attachments(select(_A.id), with_run=True).where(
                _A.id.in_(missing), _R.session_id == session_id, _R.owner_id == actor_id, _R.is_deleted == 0
            )
            in_scope.update((await db.scalars(att_stmt)).all())
    if project_id is not None and [a for a in ordered if a in allowed and a not in in_scope]:
        probe = _R(owner_id=actor_id, project_id=project_id, session_id=session_id)
        if scoped := await load_scoped_artifact_ids(db, probe):
            in_scope.update(set(scoped) & set(ordered))
    _req(len(by_id := {a.id: a for a in rows if a.id in allowed and a.id in in_scope}) == len(ordered), "存在不存在或无权批注的文件", ArtifactNotFoundError)
    return [by_id[a] for a in ordered]


def normalize_extra_input_ids(raw_ids: Sequence[str] | None) -> list[str]:
    cleaned = list(dict.fromkeys(i.strip() for i in (raw_ids or ()) if isinstance(i, str) and i.strip()))
    _req(len(cleaned) <= MAX_EXTRA_INPUT_ARTIFACTS, f"单次最多额外指定 {MAX_EXTRA_INPUT_ARTIFACTS} 个输入文件")
    return cleaned


def safe_input_filename(raw_name: str, used: set[str]) -> str:
    cand = Path(raw_name).name.replace("\x00", "").strip().lstrip(".")
    cand = "input_file" if (not cand or cand in {".", ".."}) else cand
    if cand in used:
        stem, suffix, idx = Path(cand).stem or "file", Path(cand).suffix, 2
        while (cand := f"{stem}_{idx}{suffix}") in used:
            idx += 1
    used.add(cand)
    return cand


def session_file_run_scope(run: AgentRun) -> Any:
    return and_(_R.session_id == run.session_id if run.session_id is not None else _R.id == run.id, _R.is_deleted == 0)


def _join_msg_attachments(stmt: Any, *, with_run: bool = False) -> Any:
    q = stmt.join(_MA, _MA.artifact_id == _A.id).join(_M, _M.id == _MA.message_id)
    return q.join(_R, _R.id == _M.run_id) if with_run else q


async def _find_readable_session_files_batch(
    db: AsyncSession,
    run: AgentRun,
    owner_id: int,
    artifact_ids: Sequence[str],
    *,
    max_bytes: int,
    scope: Any,
    scoped_ids: Any = _UNSET,
    media_types: AbstractSet[str] | None = None,
) -> dict[str, Artifact]:
    if not (ids := list(dict.fromkeys(artifact_ids))) or scope is None:
        return {}
    now, found, mt = shanghai_now(naive=True), {}, ([_A.media_type.in_(media_types)] if media_types is not None else [])
    resolved: list[str] | None = await load_scoped_artifact_ids(db, run) if scoped_ids is _UNSET else scoped_ids
    if resolved is not None and (s_ok := [a for a in ids if a in set(resolved)]):
        found.update({i.id: i for i in (await db.scalars(select(_A).where(_A.id.in_(s_ok), _A.byte_size <= max_bytes, *ready_artifact_conds(now), *mt))).all()})
    common = [_A.id.in_(ids), _A.owner_id == owner_id, _A.status == 1, _A.is_deleted == 0, _A.byte_size <= max_bytes]
    common += [or_(_A.expires_at.is_(None), _A.expires_at > now), scope, _R.owner_id == owner_id, *mt]
    gen_cond = or_(and_(_R.state == RunState.COMPLETED, _A.state == _S.READY), and_(_R.id == run.id, _A.state.in_((_S.READY, _S.PENDING))))
    gen_rows = (await db.execute(select(_A, _R).join(_R, _A.run_id == _R.id).where(*common, _A.source == _O.GENERATED, gen_cond))).all()
    up_rows = (await db.execute(_join_msg_attachments(select(_A, _R), with_run=True).where(*common, _A.source == _O.UPLOAD, _A.state == _S.READY))).all()
    vis = await _visible_run_ids(db, {r.id: r for _, r in (*gen_rows, *up_rows)})
    vis_gen = [i for i, r in gen_rows if r.id in vis]
    allowed_gen = await filter_accessible_artifacts(db, owner_id, vis_gen, check_run=False, check_validity=False)
    return {**{i.id: i for i, r in up_rows if r.id in vis}, **found, **{i.id: i for i in vis_gen if i.id in allowed_gen}}


async def find_readable_session_file(
    db: AsyncSession,
    run: AgentRun,
    owner_id: int,
    artifact_id: str,
    *,
    media_types: AbstractSet[str] | None = GENERATED_CONTEXT_MEDIA_TYPES,
    max_bytes: int | None = None,
    scope: Any = None,
    settings: _Cfg | None = None,
) -> Artifact | None:
    lim, sc = (artifact_read_max_bytes(settings) if max_bytes is None else max_bytes), (session_file_run_scope(run) if scope is None else scope)
    return (await _find_readable_session_files_batch(db, run, owner_id, [artifact_id], max_bytes=lim, scope=sc, media_types=media_types)).get(artifact_id)


def select_scoped_items_within_budget(
    items: Sequence[_ScopedItemT],
    *,
    max_input_bytes: int,
    reserved_bytes: int = 0,
    already_mounted_ids: AbstractSet[str] = frozenset(),
    id_getter: Callable[[_ScopedItemT], str],
    size_getter: Callable[[_ScopedItemT], int],
) -> tuple[list[_ScopedItemT], list[_ScopedItemT]]:
    limit, running, mounted, unmounted, seen = max(0, int(max_input_bytes)), max(0, int(reserved_bytes)), [], [], set(already_mounted_ids)
    for item in items:
        if (iid := id_getter(item)) in already_mounted_ids:
            mounted.append(item)
        elif iid not in seen:
            if (sz := max(0, int(size_getter(item)))) <= limit and running + sz <= limit:
                seen.add(iid)
                mounted.append(item)
                running += sz
            else:
                unmounted.append(item)
    return mounted, unmounted


async def _load_run_current_uploads(db: AsyncSession, run: AgentRun, *, max_input_bytes: int, now: datetime) -> list[Artifact]:
    owner_c: tuple[Any, ...] = (_A.owner_id == run.owner_id,) if run.space_id is None else ()
    stmt = _join_msg_attachments(select(_A)).where(_M.run_id == run.id, _A.byte_size <= max_input_bytes, *ready_artifact_conds(now), *owner_c)
    raw = list((await db.scalars(stmt.order_by(_MA.position))).all())
    allowed = await filter_accessible_artifacts(db, run.owner_id, raw, check_run=False, check_validity=True) if (run.space_id is not None and raw) else None
    return list({i.id: i for i in raw if allowed is None or i.id in allowed}.values())


async def load_run_mandatory_mount_state(db: AsyncSession, run: AgentRun, *, max_input_bytes: int) -> tuple[int, set[str]]:
    uploads = await _load_run_current_uploads(db, run, max_input_bytes=max(0, int(max_input_bytes)), now=shanghai_now(naive=True))
    return sum(max(0, int(i.byte_size)) for i in uploads), {i.id for i in uploads}


async def resolve_sandbox_input_artifacts(
    sessions: _Sess, run: AgentRun, *, max_input_bytes: int, extra_input_ids: Sequence[str] = ()
) -> list[tuple[str, Artifact]]:
    extra, now, ordered, seen = normalize_extra_input_ids(extra_input_ids), shanghai_now(naive=True), [], set()

    def _add(item: Artifact) -> int:
        seen.add(item.id)
        ordered.append(item)
        return item.byte_size

    async with sessions() as db:
        running = sum(_add(i) for i in await _load_run_current_uploads(db, run, max_input_bytes=max_input_bytes, now=now))
        scope, scoped_ids = session_file_run_scope(run), await load_scoped_artifact_ids(db, run)
        if lookup := [a for a in extra if a not in seen]:
            readable = await _find_readable_session_files_batch(db, run, run.owner_id, lookup, max_bytes=max_input_bytes, scope=scope, scoped_ids=scoped_ids)
            miss = [r for r in lookup if r not in readable]
            miss_map = {a.id: a for a in (await db.scalars(select(_A).where(_A.id.in_(miss)))).all()} if miss else {}
            for rid in lookup:
                found, cand = readable.get(rid), readable.get(rid) or miss_map.get(rid)
                _req(
                    not (cand and cand.run_id == run.id and cand.owner_id == run.owner_id and cand.source == _O.GENERATED),
                    f"文件 {cand.filename if cand else ''} 是本轮工作区生成的产物，请直接在 /workspace 中读写，无需挂载到 /input",
                )
                _req(found is not None, f"文件 {rid} 不存在或无权挂载到本次代码沙箱，请核对当前会话可用文件 ID")
                assert found is not None
                _req(found.state == _S.READY, f"文件 {found.filename} 尚未固化完成，请直接在 /workspace 中读写")
                running += _add(found)
        _req(running <= max_input_bytes, f"挂载到 /input 的文件总大小超过 {max_input_bytes} 字节限制")
        if scoped_ids and (s_cands := [a for a in scoped_ids if a not in seen]):
            s_q = select(_A).where(_A.id.in_(s_cands), _A.byte_size <= max_input_bytes, *ready_artifact_conds(now))
            s_map = {i.id: i for i in (await db.scalars(s_q)).all()}
            kw: dict[str, Any] = dict(max_input_bytes=max_input_bytes, reserved_bytes=running, already_mounted_ids=seen)
            kw.update(id_getter=lambda a: a.id, size_getter=lambda a: int(a.byte_size))
            mounted, _ = select_scoped_items_within_budget([s_map[a] for a in s_cands if a in s_map], **kw)
            running += sum(_add(i) for i in mounted if i.id not in seen)
        if scope is not None and (scoped_ids is None or run.session_id is not None):
            hc = (scope, _R.owner_id == run.owner_id, _R.id != run.id, _A.owner_id == run.owner_id, _A.source == _O.UPLOAD)
            hc = (*hc, _A.byte_size <= max_input_bytes, *ready_artifact_conds(now))
            hist = (
                await db.execute(_join_msg_attachments(select(_A, _R), with_run=True).where(*hc).order_by(_R.create_time.desc(), _MA.position).limit(50))
            ).all()
            vis = await _visible_run_ids(db, {r.id: r for _, r in hist}) if hist else set()
            for item, r in hist:
                if item.id not in seen and r.id in vis and running + item.byte_size <= max_input_bytes:
                    running += _add(item)
    used: set[str] = set()
    return [(safe_input_filename(i.filename, used), i) for i in ordered]


async def load_ready_artifact_ids_set(db: AsyncSession, artifact_ids: Sequence[str]) -> set[str]:
    ids = list(dict.fromkeys(a for a in artifact_ids if isinstance(a, str) and a))
    return {str(a) for a in (await db.scalars(select(_A.id).where(_A.id.in_(ids), *ready_artifact_conds()))).all()} if ids else set()
