import asyncio
import hashlib
from collections import OrderedDict
from collections.abc import Mapping, Sequence, Set as AbstractSet
from pathlib import Path

from sqlalchemy import and_, or_, select
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from app.core.enums.artifact import ArtifactOrigin, ArtifactState
from app.core.enums.run import RunState
from app.core.settings import ArtifactStorageSettings
from app.models.artifact import Artifact
from app.models.base import shanghai_now
from app.models.run import AgentMessageAttachment, AgentRun, AgentRunMessage, RunArtifactRead
from app.services.agents.access import can_access_run_agent
from app.services.artifacts.attachment_text import (
    GENERATED_CONTEXT_MEDIA_TYPES,
    UTF8_TEXT_MEDIA_TYPES,
    extract_context_text,
)
from app.services.artifacts.private_blob_store import read_blob, using_s3
from app.services.artifacts.store import (
    artifact_read_max_bytes,
    artifact_root,
    can_access_result_source,
    storage_path,
)
from app.services.runs.hooks import iter_run_access_guards


MAX_EXTRA_INPUT_ARTIFACTS = 10
_EXTRACTED_TEXT_CACHE_MAX_ENTRIES = 32
_EXTRACTED_TEXT_CACHE_MAX_CHARS = 512 * 1024
_EXTRACTED_TEXT_CACHE: OrderedDict[tuple[str, str, int, int], str] = OrderedDict()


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


async def _run_is_visible(db: AsyncSession, run: AgentRun | None) -> bool:
    if run is None or run.is_deleted:
        return False
    if not await can_access_run_agent(db, run.agent_id, run.owner_id):
        return False
    for guard in iter_run_access_guards():
        if not await guard(db, run, run.owner_id):
            return False
    return True


async def _collect_predecessor_ids(db: AsyncSession, run: AgentRun) -> set[str]:
    ids: set[str] = set()
    current = run
    seen = {run.id}
    while current.predecessor_run_id and current.predecessor_run_id not in seen:
        prev = await db.get(AgentRun, current.predecessor_run_id)
        if prev is None or prev.owner_id != run.owner_id or prev.state != RunState.COMPLETED:
            raise ValueError("前序阶段不可用")
        ids.add(prev.id)
        seen.add(prev.id)
        current = prev
    return ids


async def session_file_run_scope(db: AsyncSession, run: AgentRun):
    for guard in iter_run_access_guards():
        if not await guard(db, run, run.owner_id):
            raise ValueError("交付资料的访问权限已变化")
    source_ids = set(run.source_run_ids or ())
    source_ids.update(await _collect_predecessor_ids(db, run))
    if run.session_id is not None:
        return or_(AgentRun.session_id == run.session_id, AgentRun.id.in_(source_ids))
    if run.orchestration_thread_id is not None:
        clauses = [
            AgentRun.id == run.id,
            AgentRun.parent_run_id == run.id,
        ]
        if source_ids:
            clauses.append(AgentRun.id.in_(source_ids))
        if run.parent_run_id is None and run.agent_id is None:
            lead_scope = AgentRun.orchestration_thread_id == run.orchestration_thread_id
            if run.turn_seq is not None:
                lead_scope = lead_scope & (AgentRun.turn_seq.is_(None) | (AgentRun.turn_seq <= run.turn_seq))
            clauses.append(lead_scope)
        elif run.parent_run_id is None:
            same_lane = (
                (AgentRun.orchestration_thread_id == run.orchestration_thread_id)
                & (AgentRun.parent_run_id.is_(None))
                & (AgentRun.agent_id == run.agent_id)
            )
            clauses.append(same_lane)
        return or_(*clauses)
    return or_(AgentRun.id == run.id, AgentRun.id.in_(source_ids))


async def _visible_run_ids(db: AsyncSession, runs_by_id: Mapping[str, AgentRun]) -> set[str]:
    visible: set[str] = set()
    for rid, owner_run in runs_by_id.items():
        if await _run_is_visible(db, owner_run):
            visible.add(rid)
    return visible


async def find_readable_session_file(
    db: AsyncSession,
    run: AgentRun,
    owner_id: int,
    artifact_id: str,
    *,
    media_types: AbstractSet[str] | None = GENERATED_CONTEXT_MEDIA_TYPES,
    max_bytes: int | None = None,
    scope=None,
) -> Artifact | None:
    active_scope = scope if scope is not None else await session_file_run_scope(db, run)
    now = shanghai_now(naive=True)
    common = [
        Artifact.id == artifact_id,
        Artifact.owner_id == owner_id,
        Artifact.status == 1,
        Artifact.is_deleted == 0,
        Artifact.byte_size <= (artifact_read_max_bytes() if max_bytes is None else max_bytes),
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
        if not await _run_is_visible(db, owner_run):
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
    if not await _run_is_visible(db, owner_run):
        return None
    return upload_item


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
    candidates: dict[str, Artifact] = {}
    for item, owner_run in generated_rows:
        if owner_run.id not in visible_ids:
            continue
        if item.tool_result is not None and not await can_access_result_source(db, item.run_id, run.owner_id, item.tool_result):
            continue
        candidates[item.id] = item
    for item, owner_run in upload_rows:
        if owner_run.id not in visible_ids:
            continue
        candidates.setdefault(item.id, item)
    ordered = sorted(candidates.values(), key=lambda item: (item.create_time, item.id), reverse=True)
    return ordered[:limit]


async def resolve_sandbox_input_artifacts(
    sessions: async_sessionmaker[AsyncSession],
    run: AgentRun,
    *,
    max_input_bytes: int,
    extra_input_ids: Sequence[str] = (),
) -> list[tuple[str, Artifact]]:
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
                found = await find_readable_session_file(
                    db,
                    run,
                    run.owner_id,
                    requested_id,
                    media_types=None,
                    max_bytes=max_input_bytes,
                    scope=scope,
                )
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

        prior_read_ids = (
            await db.scalars(
                select(RunArtifactRead.source_artifact_id)
                .where(RunArtifactRead.run_id == run.id, RunArtifactRead.owner_id == run.owner_id)
                .order_by(RunArtifactRead.id)
            )
        ).all()
        if prior_read_ids and scope is not None:
            for prev_id in prior_read_ids:
                if prev_id in seen_ids:
                    continue
                found = await find_readable_session_file(
                    db,
                    run,
                    run.owner_id,
                    prev_id,
                    media_types=None,
                    max_bytes=max_input_bytes,
                    scope=scope,
                )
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

        tool_result_items = (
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
        for item in tool_result_items:
            if item.id in seen_ids or (item.expires_at is not None and item.expires_at <= now):
                continue
            if not await can_access_result_source(db, item.run_id, run.owner_id, item.tool_result):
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
                    .order_by(AgentRun.create_time.desc(), AgentMessageAttachment.position),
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
            existing_reads = set(
                (
                    await db.scalars(
                        select(RunArtifactRead.source_artifact_id).where(
                            RunArtifactRead.run_id == run.id,
                            RunArtifactRead.owner_id == run.owner_id,
                            RunArtifactRead.source_artifact_id.in_(new_lineage_ids),
                        )
                    )
                ).all()
            )
            for src_id in new_lineage_ids:
                if src_id not in existing_reads:
                    db.add(RunArtifactRead(run_id=run.id, owner_id=run.owner_id, source_artifact_id=src_id))

    used_names: set[str] = set()
    return [(safe_input_filename(item.filename, used_names), item) for item in ordered_artifacts]


async def read_extracted_artifact_text(
    storage_key: str,
    *,
    expected_sha256: str,
    expected_size: int,
    media_type: str,
    root: Path | None = None,
    settings: ArtifactStorageSettings | None = None,
) -> str:
    active = settings if settings is not None else ArtifactStorageSettings()
    resolved_root = root if root is not None else artifact_root(active)
    cache_key: tuple[str, str, int, int]
    if using_s3(active):
        cache_key = (storage_key, expected_sha256, 0, expected_size)
    else:
        disk_path = storage_path(resolved_root, storage_key)
        st = disk_path.lstat()
        if st.st_size != expected_size:
            raise ValueError("文件不可读取")
        cache_key = (storage_key, expected_sha256, st.st_mtime_ns, st.st_size)

    cached = _EXTRACTED_TEXT_CACHE.get(cache_key)
    if cached is not None:
        _EXTRACTED_TEXT_CACHE.move_to_end(cache_key)
        return cached

    content = await read_blob(
        resolved_root,
        storage_key,
        max_bytes=artifact_read_max_bytes(active),
        settings=active,
    )
    if len(content) != expected_size or hashlib.sha256(content).hexdigest() != expected_sha256:
        raise ValueError("文件不可读取")
    if media_type in UTF8_TEXT_MEDIA_TYPES:
        extracted = content.decode("utf-8")
    else:
        extracted = await asyncio.to_thread(
            extract_context_text,
            content,
            media_type,
            max_bytes=active.attachment_context_max_bytes,
        )
    if len(extracted) <= _EXTRACTED_TEXT_CACHE_MAX_CHARS:
        _EXTRACTED_TEXT_CACHE[cache_key] = extracted
        _EXTRACTED_TEXT_CACHE.move_to_end(cache_key)
        while len(_EXTRACTED_TEXT_CACHE) > _EXTRACTED_TEXT_CACHE_MAX_ENTRIES:
            _EXTRACTED_TEXT_CACHE.popitem(last=False)
    return extracted
