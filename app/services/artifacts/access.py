# -*- coding: utf-8 -*-
"""产物授权、零 N+1 批量过滤、可插拔来源策略注册表、会话文件可见性与沙箱输入解析。"""

from __future__ import annotations

from collections.abc import Awaitable, Callable, Mapping, Sequence, Set as AbstractSet
from pathlib import Path
from typing import Any

from sqlalchemy import and_, func, or_, select
from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from app.core.enums.artifact import ArtifactOrigin, ArtifactState
from app.core.enums.run import RunState
from app.core.enums.tool import ToolKind
from app.core.settings import ArtifactStorageSettings
from app.models.artifact import Artifact
from app.models.base import shanghai_now
from app.models.run import AgentMessageAttachment, AgentRun, AgentRunMessage, RunArtifactRead
from app.services.agents.access import can_access_run_agent
from app.services.artifacts.codecs import (
    GENERATED_CONTEXT_MEDIA_TYPES,
    ArtifactNotFoundError,
    artifact_read_max_bytes,
)
from app.services.runs.hooks import iter_run_access_guards

MAX_EXTRA_INPUT_ARTIFACTS = 10

ResultSourceAuthorizer = Callable[[AsyncSession, int, Any], Awaitable[bool]]
BatchResultSourceAuthorizer = Callable[[AsyncSession, int, Sequence[Any]], Awaitable[set[Any]]]

_RESULT_SOURCE_AUTHORIZERS: dict[str, ResultSourceAuthorizer] = {}
_BATCH_RESULT_SOURCE_AUTHORIZERS: dict[str, BatchResultSourceAuthorizer] = {}


def register_result_source_authorizer(source_key: str, authorizer: ResultSourceAuthorizer) -> None:
    _RESULT_SOURCE_AUTHORIZERS[source_key] = authorizer


def register_batch_result_source_authorizer(source_key: str, authorizer: BatchResultSourceAuthorizer) -> None:
    _BATCH_RESULT_SOURCE_AUTHORIZERS[source_key] = authorizer


async def can_read_artifact_run(db: AsyncSession, run: AgentRun | None, actor_id: int) -> bool:
    if run is None or run.is_deleted:
        return False
    if not await can_access_run_agent(db, run.agent_id, actor_id):
        return False
    for guard in iter_run_access_guards():
        if not await guard(db, run, actor_id):
            return False
    return True


async def _visible_run_ids(db: AsyncSession, runs_by_id: Mapping[str, AgentRun], actor_id: int | None = None) -> set[str]:
    if not runs_by_id:
        return set()
    agent_access_cache: dict[tuple[int, int | None], bool] = {}
    visible: set[str] = set()
    guards = iter_run_access_guards()
    for rid, owner_run in runs_by_id.items():
        if owner_run is None or owner_run.is_deleted:
            continue
        effective_actor = owner_run.owner_id if actor_id is None else actor_id
        cache_key = (effective_actor, owner_run.agent_id)
        allowed = agent_access_cache.get(cache_key)
        if allowed is None:
            allowed = await can_access_run_agent(db, owner_run.agent_id, effective_actor)
            agent_access_cache[cache_key] = allowed
        if not allowed:
            continue
        guard_ok = True
        for guard in guards:
            if not await guard(db, owner_run, effective_actor):
                guard_ok = False
                break
        if guard_ok:
            visible.add(rid)
    return visible


async def can_access_result_source(db: AsyncSession, run_id: str | None, owner_id: int, source: dict[str, Any]) -> bool:
    if source.get("tool_kind") != ToolKind.SCRIPT:
        return True
    run = await db.get(AgentRun, run_id) if run_id is not None else None
    if run is None or run.owner_id != owner_id or not await can_access_run_agent(db, run.agent_id, owner_id):
        return False
    for key, authorizer in tuple(_RESULT_SOURCE_AUTHORIZERS.items()):
        value = source.get(key)
        if value is not None:
            return await authorizer(db, owner_id, value)
    return False


async def filter_accessible_artifacts(
    db: AsyncSession,
    owner_id: int,
    artifacts: Sequence[Artifact],
    *,
    check_run: bool = True,
    check_result_source: bool = True,
    check_validity: bool = True,
) -> set[str]:
    """零 N+1 批量鉴权：1 次加载关联 Run + 去重 Agent/Guard 校验 + 批量来源策略校验。"""
    if not artifacts:
        return set()
    now = shanghai_now(naive=True)
    candidates: list[Artifact] = []
    for item in artifacts:
        if item.owner_id != owner_id:
            continue
        if check_validity and (
            item.state != ArtifactState.READY
            or item.status != 1
            or item.is_deleted != 0
            or (item.expires_at is not None and item.expires_at <= now)
        ):
            continue
        candidates.append(item)
    if not candidates:
        return set()

    run_ids = sorted({item.run_id for item in candidates if item.run_id is not None})
    runs_by_id: dict[str, AgentRun] = {}
    if run_ids and (check_run or check_result_source):
        runs = (await db.scalars(select(AgentRun).where(AgentRun.id.in_(run_ids)))).all()
        runs_by_id = {r.id: r for r in runs}

    visible_runs = await _visible_run_ids(db, runs_by_id, actor_id=owner_id) if (check_run and runs_by_id) else set(runs_by_id)

    # 为脚本类 tool_result 预校验 Run 所属及 Agent 可见性（不重复查库）
    script_run_agent_cache: dict[tuple[int, int | None], bool] = {}

    async def _script_run_ok(run_id: str | None) -> bool:
        if run_id is None:
            return False
        run = runs_by_id.get(run_id)
        if run is None or run.owner_id != owner_id:
            return False
        ck = (owner_id, run.agent_id)
        ok = script_run_agent_cache.get(ck)
        if ok is None:
            ok = await can_access_run_agent(db, run.agent_id, owner_id)
            script_run_agent_cache[ck] = ok
        return ok

    # 收集需要批量校验的来源键
    source_values_by_key: dict[str, list[Any]] = {}
    script_items: list[tuple[Artifact, str | None, Any]] = []
    pre_allowed: set[str] = set()
    registered_keys = tuple(_RESULT_SOURCE_AUTHORIZERS.keys())

    for item in candidates:
        if check_run and item.run_id is not None:
            run = runs_by_id.get(item.run_id)
            if run is not None and item.run_id not in visible_runs:
                continue
        if not check_result_source or item.tool_result is None or item.tool_result.get("tool_kind") != ToolKind.SCRIPT:
            pre_allowed.add(item.id)
            continue
        if not await _script_run_ok(item.run_id):
            continue
        matched_key: str | None = None
        matched_val: Any = None
        for key in registered_keys:
            val = item.tool_result.get(key)
            if val is not None:
                matched_key = key
                matched_val = val
                break
        if matched_key is None:
            continue
        source_values_by_key.setdefault(matched_key, []).append(matched_val)
        script_items.append((item, matched_key, matched_val))

    allowed_values_by_key: dict[str, set[Any]] = {}
    for key, values in source_values_by_key.items():
        unique_values = list(dict.fromkeys(values))
        batch_auth = _BATCH_RESULT_SOURCE_AUTHORIZERS.get(key)
        if batch_auth is not None:
            allowed_values_by_key[key] = await batch_auth(db, owner_id, unique_values)
        else:
            single_auth = _RESULT_SOURCE_AUTHORIZERS.get(key)
            allowed_set: set[Any] = set()
            if single_auth is not None:
                for val in unique_values:
                    if await single_auth(db, owner_id, val):
                        allowed_set.add(val)
            allowed_values_by_key[key] = allowed_set

    for item, matched_key, matched_val in script_items:
        if matched_key is not None and matched_val in allowed_values_by_key.get(matched_key, set()):
            pre_allowed.add(item.id)
    return pre_allowed


async def get_owned_artifact(
    db: AsyncSession,
    artifact_id: str,
    owner_id: int,
    *,
    check_result_source: bool = True,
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
        check_result_source=check_result_source,
        check_validity=True,
    )
    if artifact.id not in allowed:
        raise ArtifactNotFoundError("文件不存在")
    return artifact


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
    for guard in iter_run_access_guards():
        if not await guard(db, run, run.owner_id):
            raise ValueError("交付资料的访问权限已变化")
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
        if generated.tool_result is not None and not await can_access_result_source(db, generated.run_id, run.owner_id, generated.tool_result):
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
        check_result_source=True,
        check_validity=False,
    )
    found: dict[str, Artifact] = {}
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
        check_result_source=True,
        check_validity=False,
    )
    candidates: dict[str, Artifact] = {}
    for item in visible_generated:
        if item.id in allowed_generated_ids:
            candidates[item.id] = item
    for item, owner_run in upload_rows:
        if owner_run.id in visible_ids:
            candidates.setdefault(item.id, item)
    ordered = sorted(candidates.values(), key=lambda item: (item.create_time, item.id), reverse=True)
    return ordered[:limit]


async def record_run_artifact_read(
    db: AsyncSession,
    run_id: str,
    owner_id: int,
    source_artifact_ids: Sequence[str],
) -> None:
    """幂等记录 Run 对旧产物的读取血缘，使用 savepoint 免疫并发 TOCTOU 冲突。"""
    unique_ids = list(dict.fromkeys(source_artifact_ids))
    if not unique_ids:
        return
    existing = set(
        (
            await db.scalars(
                select(RunArtifactRead.source_artifact_id).where(
                    RunArtifactRead.run_id == run_id,
                    RunArtifactRead.source_artifact_id.in_(unique_ids),
                )
            )
        ).all()
    )
    for src_id in unique_ids:
        if src_id in existing:
            continue
        try:
            async with db.begin_nested():
                db.add(RunArtifactRead(run_id=run_id, owner_id=owner_id, source_artifact_id=src_id))
                await db.flush()
        except IntegrityError:
            pass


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
    new_lineage_ids: list[str] = []

    async with sessions() as db:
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

        prior_read_ids = list(
            (
                await db.scalars(
                    select(RunArtifactRead.source_artifact_id)
                    .where(RunArtifactRead.run_id == run.id, RunArtifactRead.owner_id == run.owner_id)
                    .order_by(RunArtifactRead.id)
                )
            ).all()
        )

        # 一次性批量解析 requested_extra 与 prior_read_ids，彻底消灭 N+1 循环查库
        batch_lookup_ids = [aid for aid in [*requested_extra, *prior_read_ids] if aid not in seen_ids]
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
                    and raw_art.tool_result is None
                ):
                    raise ValueError(f"文件 {raw_art.filename} 是本轮工作区生成的产物，请直接在 /workspace 中读写，无需挂载到 /input")
                found = readable_batch.get(requested_id)
                if found is None:
                    raise ValueError(f"文件 {requested_id} 不存在或无权挂载到本次代码沙箱，请先调用 list_session_files 核对可用 ID")
                if found.state != ArtifactState.READY:
                    raise ValueError(f"文件 {found.filename} 尚未固化完成，请直接在 /workspace 中读写")
                seen_ids.add(found.id)
                ordered_artifacts.append(found)
                new_lineage_ids.append(found.id)

        mandatory_bytes = sum(item.byte_size for item in ordered_artifacts)
        if mandatory_bytes > max_input_bytes:
            raise ValueError(f"挂载到 /input 的文件总大小超过 {max_input_bytes} 字节限制")
        running_bytes = mandatory_bytes

        for prev_id in prior_read_ids:
            if prev_id in seen_ids:
                continue
            found = readable_batch.get(prev_id)
            if (
                found is None
                or found.state != ArtifactState.READY
                or (found.run_id == run.id and found.source == ArtifactOrigin.GENERATED and found.tool_result is None)
            ):
                continue
            if running_bytes + found.byte_size <= max_input_bytes:
                seen_ids.add(found.id)
                ordered_artifacts.append(found)
                running_bytes += found.byte_size

        tool_result_items = list(
            (
                await db.scalars(
                    select(Artifact)
                    .where(
                        Artifact.run_id == run.id,
                        Artifact.owner_id == run.owner_id,
                        Artifact.source == ArtifactOrigin.GENERATED,
                        Artifact.tool_result.is_not(None),
                        Artifact.state == ArtifactState.READY,
                        Artifact.status == 1,
                        Artifact.is_deleted == 0,
                        Artifact.byte_size <= max_input_bytes,
                    )
                    .order_by(Artifact.create_time, Artifact.id),
                )
            ).all()
        )
        valid_tool_results = [item for item in tool_result_items if item.id not in seen_ids and (item.expires_at is None or item.expires_at > now)]
        allowed_tool_result_ids = await filter_accessible_artifacts(
            db,
            run.owner_id,
            valid_tool_results,
            check_run=False,
            check_result_source=True,
            check_validity=False,
        )
        for item in valid_tool_results:
            if item.id not in allowed_tool_result_ids:
                continue
            if running_bytes + item.byte_size <= max_input_bytes:
                seen_ids.add(item.id)
                ordered_artifacts.append(item)
                running_bytes += item.byte_size

        if scope is not None:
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

    if new_lineage_ids:
        async with sessions.begin() as db:
            await record_run_artifact_read(db, run.id, run.owner_id, new_lineage_ids)

    used_names: set[str] = set()
    return [(safe_input_filename(item.filename, used_names), item) for item in ordered_artifacts]


async def sandbox_input_hydration_watermark(
    sessions: async_sessionmaker[AsyncSession],
    run: AgentRun,
    synced_artifact_ids: Sequence[str] = (),
) -> tuple[int, int, int]:
    """返回当前 Run 的工具大结果快照数、已读产物审计数与已挂载产物有效数，用于判断沙箱 /input 是否需要重水合。"""
    unique_synced = tuple(sorted(set(synced_artifact_ids)))
    async with sessions() as db:
        tool_result_count = int(
            (
                await db.scalar(
                    select(func.count(Artifact.id)).where(
                        Artifact.run_id == run.id,
                        Artifact.owner_id == run.owner_id,
                        Artifact.tool_result.is_not(None),
                    )
                )
            )
            or 0
        )
        read_count = int(
            (
                await db.scalar(
                    select(func.count(RunArtifactRead.source_artifact_id)).where(
                        RunArtifactRead.run_id == run.id,
                        RunArtifactRead.owner_id == run.owner_id,
                    )
                )
            )
            or 0
        )
        active_synced_count = 0
        if unique_synced:
            active_synced_count = int(
                (
                    await db.scalar(
                        select(func.count(Artifact.id)).where(
                            Artifact.id.in_(unique_synced),
                            Artifact.owner_id == run.owner_id,
                            Artifact.state == ArtifactState.READY,
                            Artifact.status == 1,
                            Artifact.is_deleted == 0,
                        )
                    )
                )
                or 0
            )
    return tool_result_count, read_count, active_synced_count
