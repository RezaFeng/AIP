# -*- coding: utf-8 -*-
"""产物授权、零 N+1 批量过滤、会话文件可见性与沙箱输入解析。"""

from __future__ import annotations

from collections.abc import Awaitable, Callable, Mapping, Sequence, Set as AbstractSet
from pathlib import Path

from sqlalchemy import and_, or_, select
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from app.core.enums.artifact import ArtifactOrigin, ArtifactState
from app.core.enums.common import Visibility
from app.core.enums.run import RunState
from app.core.settings import ArtifactStorageSettings
from app.models.agent import AgentConfig
from app.models.artifact import Artifact
from app.models.base import shanghai_now
from app.models.run import AgentMessageAttachment, AgentRun, AgentRunMessage
from app.services.artifacts.codecs import (
    GENERATED_CONTEXT_MEDIA_TYPES,
    ArtifactNotFoundError,
    artifact_read_max_bytes,
)

MAX_EXTRA_INPUT_ARTIFACTS = 10

ArtifactAccessProvider = Callable[[AsyncSession, int, Sequence[str]], Awaitable[set[str]]]
RunArtifactAccessProvider = Callable[[AsyncSession, AgentRun, int], Awaitable[bool | None]]
ScopedArtifactIdsProvider = Callable[[AsyncSession, AgentRun], Awaitable[list[str] | None]]
_ARTIFACT_ACCESS_PROVIDERS: dict[str, ArtifactAccessProvider] = {}
_RUN_ARTIFACT_ACCESS_PROVIDERS: dict[str, RunArtifactAccessProvider] = {}
_SCOPED_ARTIFACT_IDS_PROVIDERS: dict[str, ScopedArtifactIdsProvider] = {}


def register_artifact_access_provider(name: str, provider: ArtifactAccessProvider) -> None:
    _ARTIFACT_ACCESS_PROVIDERS[name] = provider


def unregister_artifact_access_provider(name: str) -> None:
    _ARTIFACT_ACCESS_PROVIDERS.pop(name, None)


def register_run_artifact_access_provider(name: str, provider: RunArtifactAccessProvider) -> None:
    _RUN_ARTIFACT_ACCESS_PROVIDERS[name] = provider


def unregister_run_artifact_access_provider(name: str) -> None:
    _RUN_ARTIFACT_ACCESS_PROVIDERS.pop(name, None)


def register_scoped_artifact_ids_provider(name: str, provider: ScopedArtifactIdsProvider) -> None:
    _SCOPED_ARTIFACT_IDS_PROVIDERS[name] = provider


def unregister_scoped_artifact_ids_provider(name: str) -> None:
    _SCOPED_ARTIFACT_IDS_PROVIDERS.pop(name, None)


async def load_scoped_artifact_ids(db: AsyncSession, run: AgentRun) -> list[str] | None:
    """调用已注册跨域提供方拉取当前运行所属共享作用域（如协作空间群文件库）的有序可见产物 ID 列表。"""
    for provider in tuple(_SCOPED_ARTIFACT_IDS_PROVIDERS.values()):
        ids = await provider(db, run)
        if ids is not None:
            return ids
    return None


async def _can_read_run_agent(db: AsyncSession, agent_id: int | None, actor_id: int) -> bool:
    """基础产物域零反向依赖校验：允许所有者审计已删除智能体的历史运行，以及未删除系统默认主控或公开智能体。"""
    if agent_id is None:
        return True
    agent = await db.get(AgentConfig, agent_id)
    return agent is not None and (
        agent.owner_id == actor_id
        or (agent.is_deleted == 0 and agent.visibility == Visibility.PUBLIC.value)
    )


async def can_read_artifact_run(db: AsyncSession, run: AgentRun | None, actor_id: int) -> bool:
    if run is None or run.is_deleted:
        return False
    for provider in tuple(_RUN_ARTIFACT_ACCESS_PROVIDERS.values()):
        decision = await provider(db, run, actor_id)
        if decision is not None:
            return bool(decision)
    return run.owner_id == actor_id and await _can_read_run_agent(db, run.agent_id, actor_id)


async def _visible_run_ids(db: AsyncSession, runs_by_id: Mapping[str, AgentRun], actor_id: int | None = None) -> set[str]:
    if not runs_by_id:
        return set()
    agent_access_cache: dict[tuple[int, int | None], bool] = {}
    visible: set[str] = set()
    for rid, owner_run in runs_by_id.items():
        if owner_run is None or owner_run.is_deleted:
            continue
        effective_actor = owner_run.owner_id if actor_id is None else actor_id
        if owner_run.space_id is not None and _RUN_ARTIFACT_ACCESS_PROVIDERS:
            if await can_read_artifact_run(db, owner_run, effective_actor):
                visible.add(rid)
            continue
        cache_key = (effective_actor, owner_run.agent_id)
        allowed = agent_access_cache.get(cache_key)
        if allowed is None:
            allowed = await _can_read_run_agent(db, owner_run.agent_id, effective_actor)
            agent_access_cache[cache_key] = allowed
        if allowed:
            visible.add(rid)
    return visible


async def filter_accessible_artifacts(
    db: AsyncSession,
    owner_id: int,
    artifacts: Sequence[Artifact],
    *,
    check_run: bool = True,
    check_validity: bool = True,
) -> set[str]:
    """零 N+1 批量鉴权：1 次加载关联 Run + 去重 Agent/Guard 校验。"""
    if not artifacts:
        return set()
    now = shanghai_now(naive=True)
    candidates: list[Artifact] = []
    cross_owner_candidates: list[Artifact] = []
    for item in artifacts:
        if check_validity and (
            item.state != ArtifactState.READY
            or item.status != 1
            or item.is_deleted != 0
            or (item.expires_at is not None and item.expires_at <= now)
        ):
            continue
        if item.owner_id == owner_id:
            candidates.append(item)
        else:
            cross_owner_candidates.append(item)

    allowed: set[str] = set()
    if cross_owner_candidates and _ARTIFACT_ACCESS_PROVIDERS:
        cross_ids = [item.id for item in cross_owner_candidates]
        for provider in tuple(_ARTIFACT_ACCESS_PROVIDERS.values()):
            allowed.update(await provider(db, owner_id, cross_ids))

    if cross_owner_candidates and _RUN_ARTIFACT_ACCESS_PROVIDERS:
        remaining_run_ids = sorted({item.run_id for item in cross_owner_candidates if item.id not in allowed and item.run_id is not None})
        if remaining_run_ids:
            cross_runs = (await db.scalars(select(AgentRun).where(AgentRun.id.in_(remaining_run_ids)))).all()
            readable_cross_runs: set[str] = set()
            for cr in cross_runs:
                if await can_read_artifact_run(db, cr, owner_id):
                    readable_cross_runs.add(cr.id)
            for item in cross_owner_candidates:
                if item.run_id is not None and item.run_id in readable_cross_runs:
                    allowed.add(item.id)

    if not candidates:
        return allowed

    run_ids = sorted({item.run_id for item in candidates if item.run_id is not None})
    runs_by_id: dict[str, AgentRun] = {}
    if run_ids and check_run:
        runs = (await db.scalars(select(AgentRun).where(AgentRun.id.in_(run_ids)))).all()
        runs_by_id = {r.id: r for r in runs}

    visible_runs = await _visible_run_ids(db, runs_by_id, actor_id=owner_id) if (check_run and runs_by_id) else set(runs_by_id)
    for item in candidates:
        if check_run and item.run_id is not None and item.run_id in runs_by_id and item.run_id not in visible_runs:
            continue
        allowed.add(item.id)
    return allowed


async def get_owned_artifact(
    db: AsyncSession,
    artifact_id: str,
    owner_id: int,
    *,
    check_run: bool = True,
) -> Artifact:
    """将不存在、过期、无权及跨用户文件统一隐藏为 ArtifactNotFoundError。"""
    artifact = await db.get(Artifact, artifact_id)
    if artifact is None:
        raise ArtifactNotFoundError("文件不存在")
    allowed = await filter_accessible_artifacts(
        db,
        owner_id,
        [artifact],
        check_run=check_run,
        check_validity=True,
    )
    if artifact.id not in allowed:
        raise ArtifactNotFoundError("文件不存在")
    return artifact


async def load_owned_ready_artifacts_map(
    db: AsyncSession,
    owner_id: int,
    artifact_ids: Sequence[str],
) -> dict[str, Artifact]:
    """批量加载当前用户自有且有效未过期的 READY 产物映射。"""
    unique_ids = list(dict.fromkeys(aid for aid in artifact_ids if aid))
    if not unique_ids:
        return {}
    now = shanghai_now(naive=True)
    rows = (
        await db.scalars(
            select(Artifact).where(
                Artifact.id.in_(unique_ids),
                Artifact.owner_id == owner_id,
                Artifact.state == ArtifactState.READY,
                Artifact.status == 1,
                Artifact.is_deleted == 0,
                or_(Artifact.expires_at.is_(None), Artifact.expires_at > now),
            )
        )
    ).all()
    return {item.id: item for item in rows}


async def load_accessible_artifacts_by_ids(
    db: AsyncSession,
    actor_id: int,
    artifact_ids: Sequence[str],
) -> list[Artifact]:
    """按输入顺序返回当前用户有权读取的全部有效 Artifact（含本人上传与已授权空间群文件）。"""
    ordered = list(dict.fromkeys(aid for aid in artifact_ids if aid))
    if not ordered:
        return []
    rows = list((await db.scalars(select(Artifact).where(Artifact.id.in_(ordered)))).all())
    allowed = await filter_accessible_artifacts(db, actor_id, rows, check_run=False, check_validity=True)
    by_id = {item.id: item for item in rows if item.id in allowed}
    if len(by_id) != len(ordered):
        raise ArtifactNotFoundError("存在不存在或无权引用的文件")
    return [by_id[aid] for aid in ordered]


# ── 会话作用域与沙箱输入解析 ──


def normalize_extra_input_ids(raw_ids: Sequence[str] | None) -> list[str]:
    cleaned = list(dict.fromkeys(item.strip() for item in (raw_ids or ()) if isinstance(item, str) and item.strip()))
    if len(cleaned) > MAX_EXTRA_INPUT_ARTIFACTS:
        raise ValueError(f"单次最多额外指定 {MAX_EXTRA_INPUT_ARTIFACTS} 个输入文件")
    return cleaned


def safe_input_filename(raw_name: str, used: set[str]) -> str:
    candidate = Path(raw_name).name.replace("\x00", "").strip().lstrip(".")
    if not candidate or candidate in {".", ".."}:
        candidate = "input_file"
    if candidate not in used:
        used.add(candidate)
        return candidate
    stem = Path(candidate).stem or "file"
    suffix = Path(candidate).suffix
    index = 2
    while True:
        numbered = f"{stem}_{index}{suffix}"
        if numbered not in used:
            used.add(numbered)
            return numbered
        index += 1


async def session_file_run_scope(db: AsyncSession, run: AgentRun):
    del db
    if run.session_id is not None:
        return and_(AgentRun.session_id == run.session_id, AgentRun.is_deleted == 0)
    return and_(AgentRun.id == run.id, AgentRun.is_deleted == 0)


async def find_readable_session_file(
    db: AsyncSession,
    run: AgentRun,
    owner_id: int,
    artifact_id: str,
    *,
    media_types: AbstractSet[str] | None = GENERATED_CONTEXT_MEDIA_TYPES,
    max_bytes: int | None = None,
    scope=None,
    settings: ArtifactStorageSettings | None = None,
) -> Artifact | None:
    active_scope = scope if scope is not None else await session_file_run_scope(db, run)
    now = shanghai_now(naive=True)
    limit = artifact_read_max_bytes(settings) if max_bytes is None else max_bytes
    scoped_ids = await load_scoped_artifact_ids(db, run)
    if scoped_ids is not None and artifact_id in set(scoped_ids):
        scoped_conds = [
            Artifact.id == artifact_id,
            Artifact.state == ArtifactState.READY,
            Artifact.status == 1,
            Artifact.is_deleted == 0,
            Artifact.byte_size <= limit,
            or_(Artifact.expires_at.is_(None), Artifact.expires_at > now),
        ]
        if media_types is not None:
            scoped_conds.append(Artifact.media_type.in_(media_types))
        scoped_item = await db.scalar(select(Artifact).where(*scoped_conds).limit(1))
        if scoped_item is not None:
            return scoped_item
    common = [
        Artifact.id == artifact_id,
        Artifact.owner_id == owner_id,
        Artifact.status == 1,
        Artifact.is_deleted == 0,
        Artifact.byte_size <= limit,
        or_(Artifact.expires_at.is_(None), Artifact.expires_at > now),
    ]
    if media_types is not None:
        common.append(Artifact.media_type.in_(media_types))
    generated_row = (
        await db.execute(
            select(Artifact, AgentRun)
            .join(AgentRun, Artifact.run_id == AgentRun.id)
            .where(
                *common,
                active_scope,
                Artifact.source == ArtifactOrigin.GENERATED,
                AgentRun.owner_id == owner_id,
                or_(
                    and_(AgentRun.state == RunState.COMPLETED, Artifact.state == ArtifactState.READY),
                    and_(AgentRun.id == run.id, Artifact.state.in_((ArtifactState.READY, ArtifactState.PENDING))),
                ),
            )
            .limit(1)
        )
    ).first()
    if generated_row is not None:
        generated, owner_run = generated_row
        if not await can_read_artifact_run(db, owner_run, owner_run.owner_id):
            return None
        return generated
    uploaded = (
        await db.execute(
            select(Artifact, AgentRun)
            .join(AgentMessageAttachment, AgentMessageAttachment.artifact_id == Artifact.id)
            .join(AgentRunMessage, AgentRunMessage.id == AgentMessageAttachment.message_id)
            .join(AgentRun, AgentRun.id == AgentRunMessage.run_id)
            .where(
                *common,
                active_scope,
                Artifact.source == ArtifactOrigin.UPLOAD,
                Artifact.state == ArtifactState.READY,
                AgentRun.owner_id == owner_id,
            )
            .limit(1)
        )
    ).first()
    if uploaded is None:
        return None
    upload_item, owner_run = uploaded
    if not await can_read_artifact_run(db, owner_run, owner_run.owner_id):
        return None
    return upload_item


async def _find_readable_session_files_batch(
    db: AsyncSession,
    run: AgentRun,
    owner_id: int,
    artifact_ids: Sequence[str],
    *,
    max_bytes: int,
    scope,
) -> dict[str, Artifact]:
    """零 N+1 批量解析会话可见文件，供 resolve_sandbox_input_artifacts 使用。"""
    unique_ids = list(dict.fromkeys(artifact_ids))
    if not unique_ids or scope is None:
        return {}
    now = shanghai_now(naive=True)
    found: dict[str, Artifact] = {}
    scoped_ids = await load_scoped_artifact_ids(db, run)
    if scoped_ids is not None:
        scoped_allowed = [aid for aid in unique_ids if aid in set(scoped_ids)]
        if scoped_allowed:
            scoped_rows = (
                await db.scalars(
                    select(Artifact).where(
                        Artifact.id.in_(scoped_allowed),
                        Artifact.state == ArtifactState.READY,
                        Artifact.status == 1,
                        Artifact.is_deleted == 0,
                        Artifact.byte_size <= max_bytes,
                        or_(Artifact.expires_at.is_(None), Artifact.expires_at > now),
                    )
                )
            ).all()
            for item in scoped_rows:
                found[item.id] = item
    common = [
        Artifact.id.in_(unique_ids),
        Artifact.owner_id == owner_id,
        Artifact.status == 1,
        Artifact.is_deleted == 0,
        Artifact.byte_size <= max_bytes,
        or_(Artifact.expires_at.is_(None), Artifact.expires_at > now),
    ]
    generated_rows = (
        await db.execute(
            select(Artifact, AgentRun)
            .join(AgentRun, Artifact.run_id == AgentRun.id)
            .where(
                *common,
                scope,
                Artifact.source == ArtifactOrigin.GENERATED,
                AgentRun.owner_id == owner_id,
                or_(
                    and_(AgentRun.state == RunState.COMPLETED, Artifact.state == ArtifactState.READY),
                    and_(AgentRun.id == run.id, Artifact.state.in_((ArtifactState.READY, ArtifactState.PENDING))),
                ),
            )
        )
    ).all()
    upload_rows = (
        await db.execute(
            select(Artifact, AgentRun)
            .join(AgentMessageAttachment, AgentMessageAttachment.artifact_id == Artifact.id)
            .join(AgentRunMessage, AgentRunMessage.id == AgentMessageAttachment.message_id)
            .join(AgentRun, AgentRun.id == AgentRunMessage.run_id)
            .where(
                *common,
                scope,
                Artifact.source == ArtifactOrigin.UPLOAD,
                Artifact.state == ArtifactState.READY,
                AgentRun.owner_id == owner_id,
            )
        )
    ).all()

    runs_by_id: dict[str, AgentRun] = {}
    for _, owner_run in generated_rows:
        runs_by_id.setdefault(owner_run.id, owner_run)
    for _, owner_run in upload_rows:
        runs_by_id.setdefault(owner_run.id, owner_run)
    visible_runs = await _visible_run_ids(db, runs_by_id)

    visible_generated = [item for item, owner_run in generated_rows if owner_run.id in visible_runs]
    allowed_generated_ids = await filter_accessible_artifacts(
        db,
        owner_id,
        visible_generated,
        check_run=False,
        check_validity=False,
    )
    for item in visible_generated:
        if item.id in allowed_generated_ids:
            found[item.id] = item
    for item, owner_run in upload_rows:
        if owner_run.id in visible_runs:
            found.setdefault(item.id, item)
    return found


async def list_scoped_session_files(
    db: AsyncSession,
    run: AgentRun,
    owner_id: int,
    *,
    limit: int = 50,
) -> list[Artifact]:
    scope = await session_file_run_scope(db, run)
    now = shanghai_now(naive=True)
    scoped_ids = await load_scoped_artifact_ids(db, run)
    if scoped_ids is not None and run.session_id is None:
        if not scoped_ids:
            return []
        scoped_rows = (
            await db.scalars(
                select(Artifact).where(
                    Artifact.id.in_(scoped_ids),
                    Artifact.state == ArtifactState.READY,
                    Artifact.status == 1,
                    Artifact.is_deleted == 0,
                    or_(Artifact.expires_at.is_(None), Artifact.expires_at > now),
                )
            )
        ).all()
        by_id = {item.id: item for item in scoped_rows}
        ordered_scoped = [by_id[aid] for aid in scoped_ids if aid in by_id]
        return ordered_scoped[:limit]
    generated_rows = (
        await db.execute(
            select(Artifact, AgentRun)
            .join(AgentRun, Artifact.run_id == AgentRun.id)
            .where(
                scope,
                AgentRun.owner_id == owner_id,
                or_(
                    and_(AgentRun.state == RunState.COMPLETED, Artifact.state == ArtifactState.READY),
                    and_(AgentRun.id == run.id, Artifact.state.in_((ArtifactState.READY, ArtifactState.PENDING))),
                ),
                Artifact.owner_id == owner_id,
                Artifact.source == ArtifactOrigin.GENERATED,
                Artifact.status == 1,
                Artifact.is_deleted == 0,
                or_(Artifact.expires_at.is_(None), Artifact.expires_at > now),
            )
            .order_by(Artifact.create_time.desc(), Artifact.id.desc())
            .limit(limit),
        )
    ).all()
    upload_rows = (
        await db.execute(
            select(Artifact, AgentRun)
            .join(AgentMessageAttachment, AgentMessageAttachment.artifact_id == Artifact.id)
            .join(AgentRunMessage, AgentRunMessage.id == AgentMessageAttachment.message_id)
            .join(AgentRun, AgentRun.id == AgentRunMessage.run_id)
            .where(
                scope,
                AgentRun.owner_id == owner_id,
                Artifact.owner_id == owner_id,
                Artifact.source == ArtifactOrigin.UPLOAD,
                Artifact.state == ArtifactState.READY,
                Artifact.status == 1,
                Artifact.is_deleted == 0,
                or_(Artifact.expires_at.is_(None), Artifact.expires_at > now),
            )
            .order_by(Artifact.create_time.desc(), Artifact.id.desc())
            .limit(limit),
        )
    ).all()
    runs_by_id: dict[str, AgentRun] = {}
    for _, owner_run in generated_rows:
        runs_by_id.setdefault(owner_run.id, owner_run)
    for _, owner_run in upload_rows:
        runs_by_id.setdefault(owner_run.id, owner_run)
    visible_ids = await _visible_run_ids(db, runs_by_id)

    visible_generated = [item for item, owner_run in generated_rows if owner_run.id in visible_ids]
    allowed_generated_ids = await filter_accessible_artifacts(
        db,
        owner_id,
        visible_generated,
        check_run=False,
        check_validity=False,
    )
    candidates: dict[str, Artifact] = {}
    for item in visible_generated:
        if item.id in allowed_generated_ids:
            candidates[item.id] = item
    for item, owner_run in upload_rows:
        if owner_run.id in visible_ids:
            candidates.setdefault(item.id, item)
    if scoped_ids:
        scoped_rows = (
            await db.scalars(
                select(Artifact).where(
                    Artifact.id.in_(scoped_ids),
                    Artifact.state == ArtifactState.READY,
                    Artifact.status == 1,
                    Artifact.is_deleted == 0,
                    or_(Artifact.expires_at.is_(None), Artifact.expires_at > now),
                )
            )
        ).all()
        for item in scoped_rows:
            candidates.setdefault(item.id, item)
    ordered = sorted(candidates.values(), key=lambda item: (item.create_time, item.id), reverse=True)
    return ordered[:limit]


async def resolve_sandbox_input_artifacts(
    sessions: async_sessionmaker[AsyncSession],
    run: AgentRun,
    *,
    max_input_bytes: int,
    extra_input_ids: Sequence[str] = (),
    settings: ArtifactStorageSettings | None = None,
) -> list[tuple[str, Artifact]]:
    """零 N+1 批量解析并排序当前沙箱应挂载到 /input 的只读文件列表。"""
    del settings
    requested_extra = normalize_extra_input_ids(extra_input_ids)
    now = shanghai_now(naive=True)
    ordered_artifacts: list[Artifact] = []
    seen_ids: set[str] = set()

    async with sessions() as db:
        if run.space_id is not None:
            raw_attached = (
                await db.scalars(
                    select(Artifact)
                    .join(AgentMessageAttachment, AgentMessageAttachment.artifact_id == Artifact.id)
                    .join(AgentRunMessage, AgentRunMessage.id == AgentMessageAttachment.message_id)
                    .where(
                        AgentRunMessage.run_id == run.id,
                        Artifact.state == ArtifactState.READY,
                        Artifact.status == 1,
                        Artifact.is_deleted == 0,
                        Artifact.byte_size <= max_input_bytes,
                    )
                    .order_by(AgentMessageAttachment.position),
                )
            ).all()
            allowed_attached = await filter_accessible_artifacts(db, run.owner_id, raw_attached, check_run=False, check_validity=True)
            current_uploads = [item for item in raw_attached if item.id in allowed_attached]
        else:
            current_uploads = (
                await db.scalars(
                    select(Artifact)
                    .join(AgentMessageAttachment, AgentMessageAttachment.artifact_id == Artifact.id)
                    .join(AgentRunMessage, AgentRunMessage.id == AgentMessageAttachment.message_id)
                    .where(
                        AgentRunMessage.run_id == run.id,
                        Artifact.owner_id == run.owner_id,
                        Artifact.source == ArtifactOrigin.UPLOAD,
                        Artifact.state == ArtifactState.READY,
                        Artifact.status == 1,
                        Artifact.is_deleted == 0,
                        Artifact.byte_size <= max_input_bytes,
                    )
                    .order_by(AgentMessageAttachment.position),
                )
            ).all()
        for item in current_uploads:
            if item.expires_at is not None and item.expires_at <= now:
                continue
            if item.id not in seen_ids:
                seen_ids.add(item.id)
                ordered_artifacts.append(item)

        try:
            scope = await session_file_run_scope(db, run)
        except ValueError:
            if requested_extra:
                raise
            scope = None

        batch_lookup_ids = [aid for aid in requested_extra if aid not in seen_ids]
        readable_batch = (
            await _find_readable_session_files_batch(db, run, run.owner_id, batch_lookup_ids, max_bytes=max_input_bytes, scope=scope)
            if batch_lookup_ids and scope is not None
            else {}
        )

        if requested_extra:
            raw_by_id = {
                art.id: art
                for art in (await db.scalars(select(Artifact).where(Artifact.id.in_(requested_extra)))).all()
            }
            for requested_id in requested_extra:
                if requested_id in seen_ids:
                    continue
                raw_art = raw_by_id.get(requested_id)
                if (
                    raw_art is not None
                    and raw_art.run_id == run.id
                    and raw_art.owner_id == run.owner_id
                    and raw_art.source == ArtifactOrigin.GENERATED
                ):
                    raise ValueError(f"文件 {raw_art.filename} 是本轮工作区生成的产物，请直接在 /workspace 中读写，无需挂载到 /input")
                found = readable_batch.get(requested_id)
                if found is None:
                    raise ValueError(f"文件 {requested_id} 不存在或无权挂载到本次代码沙箱，请核对当前会话可用文件 ID")
                if found.state != ArtifactState.READY:
                    raise ValueError(f"文件 {found.filename} 尚未固化完成，请直接在 /workspace 中读写")
                seen_ids.add(found.id)
                ordered_artifacts.append(found)

        mandatory_bytes = sum(item.byte_size for item in ordered_artifacts)
        if mandatory_bytes > max_input_bytes:
            raise ValueError(f"挂载到 /input 的文件总大小超过 {max_input_bytes} 字节限制")
        running_bytes = mandatory_bytes

        scoped_ids = await load_scoped_artifact_ids(db, run)
        if scoped_ids:
            scoped_candidates = [aid for aid in scoped_ids if aid not in seen_ids]
            if scoped_candidates:
                scoped_rows = (
                    await db.scalars(
                        select(Artifact).where(
                            Artifact.id.in_(scoped_candidates),
                            Artifact.state == ArtifactState.READY,
                            Artifact.status == 1,
                            Artifact.is_deleted == 0,
                            Artifact.byte_size <= max_input_bytes,
                            or_(Artifact.expires_at.is_(None), Artifact.expires_at > now),
                        )
                    )
                ).all()
                scoped_by_id = {item.id: item for item in scoped_rows}
                for aid in scoped_candidates:
                    item = scoped_by_id.get(aid)
                    if item is None or item.id in seen_ids:
                        continue
                    if running_bytes + item.byte_size <= max_input_bytes:
                        seen_ids.add(item.id)
                        ordered_artifacts.append(item)
                        running_bytes += item.byte_size

        if scope is not None and (scoped_ids is None or run.session_id is not None):
            history_uploads = (
                await db.execute(
                    select(Artifact, AgentRun)
                    .join(AgentMessageAttachment, AgentMessageAttachment.artifact_id == Artifact.id)
                    .join(AgentRunMessage, AgentRunMessage.id == AgentMessageAttachment.message_id)
                    .join(AgentRun, AgentRun.id == AgentRunMessage.run_id)
                    .where(
                        scope,
                        AgentRun.owner_id == run.owner_id,
                        AgentRun.id != run.id,
                        Artifact.owner_id == run.owner_id,
                        Artifact.source == ArtifactOrigin.UPLOAD,
                        Artifact.state == ArtifactState.READY,
                        Artifact.status == 1,
                        Artifact.is_deleted == 0,
                        Artifact.byte_size <= max_input_bytes,
                        or_(Artifact.expires_at.is_(None), Artifact.expires_at > now),
                    )
                    .order_by(AgentRun.create_time.desc(), AgentMessageAttachment.position)
                    .limit(50),
                )
            ).all()
            history_runs = {owner_run.id: owner_run for _, owner_run in history_uploads}
            visible_history = await _visible_run_ids(db, history_runs) if history_runs else set()
            for item, owner_run in history_uploads:
                if item.id in seen_ids or owner_run.id not in visible_history:
                    continue
                if running_bytes + item.byte_size <= max_input_bytes:
                    seen_ids.add(item.id)
                    ordered_artifacts.append(item)
                    running_bytes += item.byte_size

    used_names: set[str] = set()
    return [(safe_input_filename(item.filename, used_names), item) for item in ordered_artifacts]
