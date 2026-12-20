# -*- coding: utf-8 -*-
"""基于 pydantic_ai.workspaces 的会话沙箱工作区适配器（单一 DB WorkspaceMergeIntent 合并状态机 + 扁平存储驱动）。"""

import asyncio
from collections.abc import AsyncGenerator, Awaitable, Callable, Mapping, Sequence
from contextlib import asynccontextmanager, suppress
from dataclasses import replace
from datetime import datetime, timedelta
import hashlib
import os
from pathlib import Path, PurePosixPath
import posixpath
import re
import shlex
import tempfile
import time
from typing import Any, Literal
from uuid import uuid4

from pydantic_ai.capabilities import AbstractCapability
from pydantic_ai.tools import RunContext
from pydantic_ai.workspaces import (
    AuthorityWorkspace,
    CommandResult,
    FileEntry,
    ReadOnlyWorkspace,
    SupportsCommands,
    SupportsFilesystem,
    SupportsMove,
    SupportsRealpath,
    SupportsRunInDirectory,
    Workspace,
    WorkspaceBackend,
    WorkspaceCommand,
    WorkspaceReadOnlyError,
    WorkspaceRef,
    WorkspaceTimeoutError,
)
from sqlalchemy import and_, or_, select
from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from app.core.enums.agent import AgentWorkspaceMode, resolve_effective_workspace_mode
from app.core.enums.run import RunCallFailure, RunEventType, RunState
from app.core.enums.tool import SandboxLeaseState
from app.core.execution import AttemptRef
from app.core.registry import PluginSlot
from app.core.settings import AppSettings
from app.core.tenant import TenantScopeMode, get_tenant_scope, system_cross_tenant_scope, tenant_scope
from app.models.base import shanghai_now
from app.models.run import AgentRun, AgentRunEvent
from app.models.sandbox import SandboxLease, WorkspaceMergeIntent
from app.services.artifacts.access import load_owned_ready_artifacts_map
from app.services.artifacts.blob import (
    SANDBOX_BLOB_NAMESPACE,
    BlobIntegrityError,
    delete_blob,
    open_blob_stream,
    read_blob,
    verify_blob_integrity,
    write_bytes_blob,
)
from app.services.artifacts.store import list_run_ready_deliverables_by_source
from app.services.sandbox.compute import ComputeExecRequest
from app.services.sandbox.lifecycle import (
    ManagedSandboxHandle,
    SandboxScope,
    SandboxSessionManager,
    assert_compute_network_deny_satisfied,
    check_compute_network_deny_satisfied,
    commit_workspace_merge_outcome_in_tx,
    connect_backend_instance,
    get_shared_sandbox_backend,
    open_backend_storage,
    release_backend_client,
    resolve_sandbox_scope,
    resolve_sandbox_scope_chain_for_run,
    resolve_sandbox_scope_from_db,
)
from app.services.sandbox.mounts import (
    MAX_WORKSPACE_TEXT_BYTES,
    BackendCapabilities,
    CommittedDeliverableBlob,
    FrozenExpectedDeliverable,
    IsolatedWorkspaceCommitResult,
    IsolatedWorkspaceMergeStatus,
    MountPlan,
    ProvisionedSandboxContract,
    SandboxExecutionConstraints,
    SandboxExecutionError,
    SandboxSkillMount,
    WorkspaceCommitResult,
    WorkspaceDeliverableUnavailableError,
    WorkspaceOutputConflictError,
    WorkspaceQuotaExceededError,
    WorkspaceUnrecoverableError,
    WorkspaceVersionConflictError,
    build_isolated_merge_metadata,
    build_safe_tar_gz,
    extract_safe_tar_gz,
    intersect_sandbox_execution_constraints,
    narrow_code_sandbox_settings,
    normalize_input_relpath,
    normalize_public_merge_status,
    normalize_skill_relpath,
    normalize_workspace_relpath,
    resolve_mount_plan,
    resolve_sandbox_resource_spec,
)
from app.services.sandbox.storage import (
    MERGE_STALE_SECONDS,
    LocalPosixWorkspaceStorage,
    StorageRoot,
    WorkspacePathLockRegistry,
    WorkspaceStorage,
    commit_deliverable_blobs_to_parent_workspace,
    list_local_skill_dir_sync,
    open_local_skill_file_sync,
    read_workspace_commit_snapshot_sync,
    stat_local_skill_entry_sync,
)

_HANDLE_CACHE_TTL_SECONDS = 30.0
_INPUT_STREAM_CHUNK_BYTES = 65536
_CONFLICT_TAG_RE = re.compile(r"[^a-zA-Z0-9_-]+")
_ROOT_PREFIXES: tuple[tuple[str, str], ...] = (("/workspace", "workspace"), ("/input", "input"), ("/skills", "skills"))

VirtualRoot = Literal["root", "workspace", "input", "skills"]
AuthorityLevel = Literal["operator", "user", "none"]
SkillAuthorityLoader = Callable[[AsyncSession, AgentRun], Awaitable[Mapping[str, AuthorityLevel]]]
_SKILL_AUTHORITY_LOADER: PluginSlot[SkillAuthorityLoader] = PluginSlot("sandbox.workspace.skill_authority_loader")

MERGE_INTENT_STATE_PENDING = "pending"
MERGE_INTENT_STATE_MERGING = "merging"
MERGE_INTENT_STATE_RETRYABLE = "retryable"
MERGE_INTENT_STATE_FAILED = "failed"
MERGE_INTENT_STATE_MERGED = "merged"
_MERGE_STALE_SECONDS = MERGE_STALE_SECONDS
_FROZEN_MANIFEST_SCHEMA_VERSION = 2
_FROZEN_DELIVERABLE_KIND = "expected_deliverable"
_FROZEN_MANIFEST_SENTINEL_KIND = "expected_manifest_frozen"


def register_skill_authority_loader(loader: SkillAuthorityLoader) -> None:
    _SKILL_AUTHORITY_LOADER.set(loader)


async def resolve_run_skill_path_authority(db: AsyncSession, run: AgentRun) -> dict[str, AuthorityLevel]:
    loader = _SKILL_AUTHORITY_LOADER.get()
    return dict(await loader(db, run)) if loader is not None else {}


def parse_sandbox_virtual_path(raw_path: str) -> tuple[VirtualRoot, str]:
    """将虚拟 POSIX 路径规范化并严格限制在 /workspace、/input 或 /skills 根域内。"""
    norm = posixpath.normpath((raw_path or "/workspace").strip())
    if not norm.startswith("/"):
        norm = posixpath.normpath(f"/workspace/{norm}")
    if norm == "/":
        return "root", ""
    if norm == "/workspace":
        return "workspace", ""
    if norm.startswith("/workspace/"):
        return "workspace", normalize_workspace_relpath(norm)
    if norm == "/input":
        return "input", ""
    if norm.startswith("/input/"):
        return "input", normalize_input_relpath(norm)
    if norm == "/skills":
        return "skills", ""
    if norm.startswith("/skills/"):
        return "skills", normalize_skill_relpath(norm)
    raise PermissionError(f"路径超出沙箱允许边界：{raw_path}")


def _create_temp_read_file(suffix: str) -> Path:
    with tempfile.NamedTemporaryFile(mode="wb", prefix="yp-ws-read-", suffix=suffix, delete=False) as tmp:
        return Path(tmp.name)


def _compute_files_manifest_sha256(files: Mapping[str, bytes]) -> str:
    digest = hashlib.sha256()
    for rel_path in sorted(files):
        payload = files[rel_path]
        digest.update(f"{rel_path}:{len(payload)}:{hashlib.sha256(payload).hexdigest()}\n".encode("utf-8"))
    return digest.hexdigest()


# ── 冻结预期交付清单（fail-closed）与 DB WorkspaceMergeIntent 唯一状态机 ──


def _parse_declared_and_frozen_manifest(raw: Any) -> tuple[list[str], bool, tuple[FrozenExpectedDeliverable, ...]]:
    if raw is None:
        return [], False, ()
    if isinstance(raw, Mapping):
        schema_ver = raw.get("schema_version")
        if not isinstance(schema_ver, int) or isinstance(schema_ver, bool) or schema_ver != _FROZEN_MANIFEST_SCHEMA_VERSION:
            raise WorkspaceUnrecoverableError(f"冻结交付清单 schema_version 非法（期望 {_FROZEN_MANIFEST_SCHEMA_VERSION}，实际 {schema_ver!r}）")
        declared_raw = raw.get("declared_paths")
        if not isinstance(declared_raw, list) or any(not isinstance(p, str) for p in declared_raw):
            raise WorkspaceUnrecoverableError("冻结交付清单 declared_paths 字段损坏")
        frozen_raw = raw.get("frozen")
        if not isinstance(frozen_raw, bool):
            raise WorkspaceUnrecoverableError("冻结交付清单 frozen 标记非法")
        deliverables_raw = raw.get("deliverables")
        if not isinstance(deliverables_raw, list):
            raise WorkspaceUnrecoverableError("冻结交付清单 deliverables 字段损坏")
        by_path: dict[str, FrozenExpectedDeliverable] = {}
        for idx, item in enumerate(deliverables_raw):
            if not isinstance(item, Mapping) or isinstance(item.get("byte_size"), bool):
                raise WorkspaceUnrecoverableError(f"冻结交付清单第 {idx} 项格式损坏，拒绝静默忽略")
            parsed = FrozenExpectedDeliverable.from_dict(item)
            if parsed is None:
                raise WorkspaceUnrecoverableError(f"冻结交付清单第 {idx} 项缺少必需字段或字节数非法，拒绝静默忽略")
            by_path[parsed.path] = parsed
        if by_path and not frozen_raw:
            raise WorkspaceUnrecoverableError("冻结交付清单结构不一致：存在交付条目但 frozen=False")
        return list(declared_raw), frozen_raw, tuple(by_path[p] for p in sorted(by_path))
    if isinstance(raw, list):
        declared_paths: list[str] = []
        saw_sentinel = False
        by_path_v1: dict[str, FrozenExpectedDeliverable] = {}
        for idx, item in enumerate(raw):
            if isinstance(item, str):
                declared_paths.append(item)
                continue
            if not isinstance(item, Mapping):
                raise WorkspaceUnrecoverableError(f"历史冻结交付清单第 {idx} 项类型非法，拒绝静默忽略")
            kind = item.get("_kind")
            if kind == _FROZEN_MANIFEST_SENTINEL_KIND:
                saw_sentinel = True
                continue
            if kind == _FROZEN_DELIVERABLE_KIND and not isinstance(item.get("byte_size"), bool):
                parsed = FrozenExpectedDeliverable.from_dict(item)
                if parsed is None:
                    raise WorkspaceUnrecoverableError(f"历史冻结交付清单第 {idx} 项已损坏，拒绝静默忽略")
                by_path_v1[parsed.path] = parsed
                continue
            raise WorkspaceUnrecoverableError(f"历史冻结交付清单第 {idx} 项包含未知字典标记 {kind!r}，拒绝静默忽略")
        return declared_paths, bool(saw_sentinel or by_path_v1), tuple(by_path_v1[p] for p in sorted(by_path_v1))
    raise WorkspaceUnrecoverableError(f"冻结交付清单顶层类型非法：{type(raw).__name__}")


def _extract_declared_output_paths(raw: Any) -> list[str]:
    return _parse_declared_and_frozen_manifest(raw)[0]


def _extract_expected_deliverables(raw: Any) -> tuple[bool, tuple[FrozenExpectedDeliverable, ...]]:
    _, is_frozen, deliverables = _parse_declared_and_frozen_manifest(raw)
    return is_frozen, deliverables


def extract_expected_deliverables_from_intent(intent: WorkspaceMergeIntent) -> tuple[FrozenExpectedDeliverable, ...]:
    return _extract_expected_deliverables(intent.declared_output_paths)[1]


def _encode_declared_and_frozen_manifest(
    declared_paths: Sequence[str],
    *,
    existing_raw: Any = None,
    frozen_deliverables: Sequence[FrozenExpectedDeliverable] | None = None,
    mark_frozen: bool = False,
) -> dict[str, Any]:
    existing_paths, already_frozen, existing_frozen = _parse_declared_and_frozen_manifest(existing_raw)
    cleaned_paths: list[str] = []
    for p in declared_paths if declared_paths else existing_paths:
        if isinstance(p, str) and p not in cleaned_paths:
            cleaned_paths.append(p)
    if existing_frozen:
        effective_frozen: Sequence[FrozenExpectedDeliverable] = existing_frozen
        effective_mark = True
    elif frozen_deliverables:
        effective_frozen = tuple(sorted(frozen_deliverables, key=lambda d: (d.path, d.artifact_id)))
        effective_mark = True
    else:
        effective_frozen = ()
        effective_mark = bool(already_frozen or mark_frozen)
    return {
        "schema_version": _FROZEN_MANIFEST_SCHEMA_VERSION,
        "declared_paths": cleaned_paths,
        "frozen": effective_mark,
        "deliverables": [item.to_dict() for item in effective_frozen],
    }


async def _load_frozen_expected_deliverables_in_tx(db: AsyncSession, *, run_id: str, owner_id: int) -> list[FrozenExpectedDeliverable]:
    ready_map = await list_run_ready_deliverables_by_source(db, run_id=run_id, owner_id=owner_id)
    artifact_ids = [str(item["artifact_id"]) for item in ready_map.values() if item.get("artifact_id")]
    artifacts_by_id = await load_owned_ready_artifacts_map(db, owner_id, artifact_ids)
    by_rel: dict[str, FrozenExpectedDeliverable] = {}
    for (source_path, sha256_hex), meta in ready_map.items():
        art = artifacts_by_id.get(str(meta.get("artifact_id") or ""))
        if art is None or not art.storage_key or not art.sha256:
            continue
        try:
            clean_rel = normalize_workspace_relpath(source_path, allow_root=False, strip_prefix=True)
        except ValueError:
            continue
        byte_size = int(art.byte_size or 0)
        if byte_size > 0:
            by_rel[clean_rel] = FrozenExpectedDeliverable(
                path=clean_rel,
                artifact_id=art.id,
                sha256=str(art.sha256 or sha256_hex),
                byte_size=byte_size,
            )
    return [by_rel[rel] for rel in sorted(by_rel)]


def _validate_live_blobs_against_frozen_manifest(
    *,
    run_id: str,
    blobs: Sequence[CommittedDeliverableBlob],
    frozen_expected: Sequence[FrozenExpectedDeliverable],
) -> None:
    if not frozen_expected:
        return
    live_by_path = {blob.source_path: blob for blob in blobs}
    live_by_id = {blob.artifact_id: blob for blob in blobs}
    missing: list[dict[str, Any]] = []
    for exp in frozen_expected:
        live = live_by_path.get(exp.path)
        if live is None:
            reason = "path_mismatch" if exp.artifact_id in live_by_id else "missing_or_expired"
            missing.append(
                {"path": exp.path, "artifact_id": exp.artifact_id, "expected_sha256": exp.sha256, "expected_byte_size": exp.byte_size, "reason": reason}
            )
        elif live.artifact_id != exp.artifact_id:
            missing.append({"path": exp.path, "artifact_id": exp.artifact_id, "actual_artifact_id": live.artifact_id, "reason": "artifact_id_mismatch"})
        elif live.sha256 != exp.sha256:
            missing.append(
                {"path": exp.path, "artifact_id": exp.artifact_id, "expected_sha256": exp.sha256, "actual_sha256": live.sha256, "reason": "sha256_mismatch"}
            )
        elif int(live.byte_size) != int(exp.byte_size):
            missing.append(
                {
                    "path": exp.path,
                    "artifact_id": exp.artifact_id,
                    "expected_byte_size": exp.byte_size,
                    "actual_byte_size": int(live.byte_size),
                    "reason": "byte_size_mismatch",
                }
            )
        elif not live.storage_key:
            missing.append({"path": exp.path, "artifact_id": exp.artifact_id, "reason": "missing_storage_key"})
    if missing:
        summary = ", ".join(f"{item['path']}(artifact={item['artifact_id']},reason={item['reason']})" for item in missing[:5])
        raise WorkspaceDeliverableUnavailableError(f"子运行 {run_id} 预期交付物不可用或已过期，拒绝按空交付标记 merged：{summary}", missing_items=missing)


def _canonical_merge_checkpoint_key(checkpoint_id: str | None) -> str:
    cleaned = (checkpoint_id or "").strip()
    return cleaned[:128] if cleaned else "__completed__"


def _intent_to_merge_metadata(intent: WorkspaceMergeIntent) -> dict[str, Any]:
    raw_conflicts = intent.conflict_paths if isinstance(intent.conflict_paths, list) else []
    conflicts = [(str(pair[0]), str(pair[1])) for pair in raw_conflicts if isinstance(pair, (list, tuple)) and len(pair) >= 2]
    ts = intent.merged_at or intent.update_time or shanghai_now(naive=True)
    _, frozen = _extract_expected_deliverables(intent.declared_output_paths)
    meta = build_isolated_merge_metadata(
        status=normalize_public_merge_status(intent.state),
        parent_run_id=intent.parent_run_id,
        checkpoint_id=None if intent.checkpoint_id == "__completed__" else intent.checkpoint_id,
        lease_epoch=int(intent.child_lease_epoch or 0),
        merged_paths=[str(p) for p in (intent.merged_paths or ()) if isinstance(p, str)],
        conflict_paths=conflicts,
        artifact_ids=[str(a) for a in (intent.artifact_ids or ()) if isinstance(a, str)],
        declared_output_paths=_extract_declared_output_paths(intent.declared_output_paths),
        expected_deliverables=[item.to_dict() for item in frozen] if frozen else None,
        parent_version=intent.result_parent_version,
        attempts=int(intent.attempts or 0),
        last_error=None if intent.state == MERGE_INTENT_STATE_MERGED else intent.last_error,
        updated_at=ts.isoformat(),
    )
    meta.update(
        {"state": intent.state, "intent_id": intent.id, "committed": bool(intent.committed), "parent_manifest_sha256": intent.result_parent_manifest_sha256}
    )
    return meta


def _intent_to_commit_result(intent: WorkspaceMergeIntent) -> IsolatedWorkspaceCommitResult:
    raw_conflicts = intent.conflict_paths if isinstance(intent.conflict_paths, list) else []
    conflicts = tuple((str(pair[0]), str(pair[1])) for pair in raw_conflicts if isinstance(pair, (list, tuple)) and len(pair) >= 2)
    return IsolatedWorkspaceCommitResult(
        run_id=intent.child_run_id,
        parent_run_id=intent.parent_run_id,
        committed_paths=tuple(str(p) for p in (intent.merged_paths or ()) if isinstance(p, str)),
        conflict_paths=conflicts,
        skipped_paths=tuple(str(p) for p in (intent.skipped_paths or ()) if isinstance(p, str)),
        parent_version=intent.result_parent_version,
        parent_manifest_sha256=intent.result_parent_manifest_sha256,
        committed=bool(intent.committed),
        artifact_ids=tuple(str(a) for a in (intent.artifact_ids or ()) if isinstance(a, str)),
        merge_status="merged" if intent.state == MERGE_INTENT_STATE_MERGED else normalize_public_merge_status(intent.state),
        last_error=None if intent.state == MERGE_INTENT_STATE_MERGED else intent.last_error,
    )


async def _sync_delivery_event_merge_projection_in_tx(db: AsyncSession, run_id: str, payload: Mapping[str, Any]) -> None:
    ev = await db.scalar(
        select(AgentRunEvent)
        .where(AgentRunEvent.run_id == run_id, AgentRunEvent.event_type == RunEventType.DELIVERY_COMPLETED, AgentRunEvent.is_deleted == 0)
        .order_by(AgentRunEvent.sequence.desc())
        .limit(1)
        .with_for_update()
    )
    if ev is None:
        return
    prev_details = dict(ev.details) if isinstance(ev.details, Mapping) else {"version": 1}
    ev.details = {**prev_details, "isolated_workspace_merge": dict(payload)}
    await db.flush()


async def _find_intent_for_update(db: AsyncSession, child_run_id: str, ckpt_key: str, *, intent_id: str | None = None) -> WorkspaceMergeIntent | None:
    intent: WorkspaceMergeIntent | None = None
    cleaned_id = (intent_id or "").strip()
    if cleaned_id:
        intent = await db.scalar(
            select(WorkspaceMergeIntent).where(WorkspaceMergeIntent.id == cleaned_id, WorkspaceMergeIntent.is_deleted == 0).with_for_update()
        )
    if intent is None:
        intent = await db.scalar(
            select(WorkspaceMergeIntent)
            .where(WorkspaceMergeIntent.child_run_id == child_run_id, WorkspaceMergeIntent.checkpoint_id == ckpt_key, WorkspaceMergeIntent.is_deleted == 0)
            .with_for_update()
        )
    if intent is None and ckpt_key != "__completed__":
        placeholder = await db.scalar(
            select(WorkspaceMergeIntent)
            .where(
                WorkspaceMergeIntent.child_run_id == child_run_id, WorkspaceMergeIntent.checkpoint_id == "__completed__", WorkspaceMergeIntent.is_deleted == 0
            )
            .with_for_update()
        )
        if placeholder is not None:
            placeholder.checkpoint_id = ckpt_key
            await db.flush()
            intent = placeholder
    return intent


async def ensure_workspace_merge_intent_in_tx(
    db: AsyncSession,
    child_run: AgentRun,
    *,
    declared_output_paths: Sequence[str] = (),
    now: datetime | None = None,
) -> dict[str, Any] | None:
    if child_run.parent_run_id is None or child_run.workspace_mode != AgentWorkspaceMode.ISOLATED.value or child_run.space_id is not None:
        return None
    ckpt_key = _canonical_merge_checkpoint_key(child_run.checkpoint_id)
    existing = await _find_intent_for_update(db, child_run.id, ckpt_key)
    frozen_deliverables = await _load_frozen_expected_deliverables_in_tx(db, run_id=child_run.id, owner_id=int(child_run.owner_id))
    if existing is not None:
        if existing.state != MERGE_INTENT_STATE_MERGED:
            existing_declared = _extract_declared_output_paths(existing.declared_output_paths)
            _, existing_frozen = _extract_expected_deliverables(existing.declared_output_paths)
            changed = False
            if (declared_output_paths and not existing_declared) or (frozen_deliverables and not existing_frozen):
                existing.declared_output_paths = _encode_declared_and_frozen_manifest(
                    declared_output_paths if (declared_output_paths and not existing_declared) else existing_declared,
                    existing_raw=existing.declared_output_paths,
                    frozen_deliverables=frozen_deliverables if not existing_frozen else None,
                    mark_frozen=True,
                )
                changed = True
            if frozen_deliverables and not existing.artifact_ids:
                existing.artifact_ids = [d.artifact_id for d in frozen_deliverables]
                changed = True
            if changed:
                await db.flush()
        return _intent_to_merge_metadata(existing)

    parent_run = await db.get(AgentRun, child_run.parent_run_id)
    if parent_run is None or parent_run.is_deleted != 0 or int(parent_run.tenant_id) != int(child_run.tenant_id):
        return None
    c_scope = await resolve_sandbox_scope_from_db(db, child_run)
    p_scope = await resolve_sandbox_scope_from_db(db, parent_run)
    target_scope_key = c_scope.parent_scope_key or p_scope.readonly_source_scope_key or p_scope.scope_key
    if not target_scope_key or target_scope_key == c_scope.scope_key:
        return None

    ts = now or shanghai_now(naive=True)
    effective_declared = [str(p) for p in declared_output_paths if isinstance(p, str)] if declared_output_paths else [d.path for d in frozen_deliverables]
    intent = WorkspaceMergeIntent(
        id=str(uuid4()),
        tenant_id=int(child_run.tenant_id),
        owner_id=int(child_run.owner_id),
        session_id=child_run.session_id or parent_run.session_id,
        parent_run_id=child_run.parent_run_id,
        child_run_id=child_run.id,
        checkpoint_id=ckpt_key,
        child_lease_epoch=int(child_run.lease_epoch or 0),
        target_scope_key=target_scope_key,
        child_scope_key=c_scope.scope_key,
        state=MERGE_INTENT_STATE_PENDING,
        attempts=0,
        declared_output_paths=_encode_declared_and_frozen_manifest(effective_declared, frozen_deliverables=frozen_deliverables, mark_frozen=True),
        merged_paths=[],
        conflict_paths=[],
        skipped_paths=[],
        artifact_ids=[d.artifact_id for d in frozen_deliverables],
        committed=False,
        version=1,
        create_time=ts,
        update_time=ts,
        is_deleted=0,
        status=1,
    )
    try:
        async with db.begin_nested():
            db.add(intent)
            await db.flush()
    except IntegrityError:
        raced = await db.scalar(
            select(WorkspaceMergeIntent).where(
                WorkspaceMergeIntent.child_run_id == child_run.id,
                WorkspaceMergeIntent.checkpoint_id == ckpt_key,
                WorkspaceMergeIntent.is_deleted == 0,
            )
        )
        if raced is not None:
            return _intent_to_merge_metadata(raced)
        raise
    return _intent_to_merge_metadata(intent)


async def read_isolated_workspace_merge_state(db: AsyncSession, run_id: str, *, checkpoint_id: str | None = None) -> dict[str, Any] | None:
    conds: list[Any] = [WorkspaceMergeIntent.child_run_id == run_id, WorkspaceMergeIntent.is_deleted == 0]
    if checkpoint_id is not None:
        conds.append(WorkspaceMergeIntent.checkpoint_id == _canonical_merge_checkpoint_key(checkpoint_id))
    intent = await db.scalar(
        select(WorkspaceMergeIntent).where(*conds).order_by(WorkspaceMergeIntent.create_time.desc(), WorkspaceMergeIntent.id.desc()).limit(1)
    )
    if intent is not None:
        return _intent_to_merge_metadata(intent)
    ev = await db.scalar(
        select(AgentRunEvent)
        .where(AgentRunEvent.run_id == run_id, AgentRunEvent.event_type == RunEventType.DELIVERY_COMPLETED, AgentRunEvent.is_deleted == 0)
        .order_by(AgentRunEvent.sequence.desc())
        .limit(1)
    )
    if ev is None or not isinstance(ev.details, Mapping):
        return None
    raw = ev.details.get("isolated_workspace_merge")
    return dict(raw) if isinstance(raw, Mapping) else None


async def persist_isolated_workspace_merge_state(
    sessions: async_sessionmaker[AsyncSession],
    run_id: str,
    *,
    status: IsolatedWorkspaceMergeStatus,
    intent_id: str | None = None,
    scope_key: str | None = None,
    parent_run_id: str | None = None,
    checkpoint_id: str | None = None,
    lease_epoch: int | None = None,
    merged_paths: Sequence[str] = (),
    conflict_paths: Sequence[tuple[str, str] | Sequence[str]] = (),
    artifact_ids: Sequence[str] = (),
    declared_output_paths: Sequence[str] = (),
    skipped_paths: Sequence[str] = (),
    parent_version: int | None = None,
    parent_manifest_sha256: str | None = None,
    node_id: str | None = None,
    create_lease_scope: SandboxScope | None = None,
    lease_provider: str | None = None,
    committed: bool | None = None,
    last_error: str | None = None,
    increment_attempts: bool = False,
    expected_attempt_token: str | None = None,
) -> dict[str, Any] | None:
    target_state = (
        MERGE_INTENT_STATE_MERGED
        if status == "merged"
        else MERGE_INTENT_STATE_MERGING
        if status == "merging"
        else MERGE_INTENT_STATE_FAILED
        if status == "failed"
        else MERGE_INTENT_STATE_RETRYABLE
        if status in ("retryable", "pending_retry")
        else MERGE_INTENT_STATE_PENDING
    )

    async def _do_update() -> dict[str, Any] | None:
        async with sessions.begin() as db:
            now = shanghai_now(naive=True)
            child = await db.get(AgentRun, run_id)
            ckpt_key = _canonical_merge_checkpoint_key(checkpoint_id if checkpoint_id is not None else (child.checkpoint_id if child is not None else None))
            intent = await _find_intent_for_update(db, run_id, ckpt_key, intent_id=intent_id)
            if intent is None and child is not None and child.state == RunState.COMPLETED:
                await ensure_workspace_merge_intent_in_tx(db, child, declared_output_paths=declared_output_paths, now=now)
                intent = await _find_intent_for_update(db, run_id, ckpt_key)
            if intent is None:
                return None

            if target_state == MERGE_INTENT_STATE_MERGED:
                encoded_declared = (
                    _encode_declared_and_frozen_manifest(declared_output_paths, existing_raw=intent.declared_output_paths)
                    if declared_output_paths and intent.state != MERGE_INTENT_STATE_MERGED
                    else None
                )
                _, committed_intent = await commit_workspace_merge_outcome_in_tx(
                    db,
                    scope_key=scope_key or intent.target_scope_key,
                    intent_id=intent.id,
                    child_run_id=intent.child_run_id,
                    checkpoint_id=intent.checkpoint_id,
                    parent_run_id=parent_run_id,
                    lease_epoch=lease_epoch,
                    merge_attempt_token=expected_attempt_token,
                    require_attempt_token_match=(expected_attempt_token is not None),
                    merged_paths=merged_paths,
                    conflict_paths=conflict_paths,
                    skipped_paths=skipped_paths,
                    artifact_ids=artifact_ids,
                    parent_version=parent_version,
                    manifest_sha256=parent_manifest_sha256,
                    node_id=node_id,
                    committed=committed,
                    declared_output_paths_value=encoded_declared,
                    increment_attempts=increment_attempts,
                    create_lease_scope=create_lease_scope,
                    lease_provider=lease_provider,
                    now=now,
                )
                payload = _intent_to_merge_metadata(committed_intent or intent)
                await _sync_delivery_event_merge_projection_in_tx(db, run_id, payload)
                return payload

            if intent.state == MERGE_INTENT_STATE_MERGED:
                payload = _intent_to_merge_metadata(intent)
                await _sync_delivery_event_merge_projection_in_tx(db, run_id, payload)
                return payload
            if expected_attempt_token is not None:
                if intent.state != MERGE_INTENT_STATE_MERGING or intent.merge_attempt_token != expected_attempt_token:
                    return _intent_to_merge_metadata(intent)
            elif target_state in (MERGE_INTENT_STATE_RETRYABLE, MERGE_INTENT_STATE_FAILED) and intent.state == MERGE_INTENT_STATE_MERGING:
                if intent.merging_started_at is not None and intent.merging_started_at > now - timedelta(seconds=_MERGE_STALE_SECONDS):
                    return _intent_to_merge_metadata(intent)

            if parent_run_id is not None:
                intent.parent_run_id = str(parent_run_id)
            if lease_epoch is not None:
                intent.child_lease_epoch = int(lease_epoch)
            if declared_output_paths:
                intent.declared_output_paths = _encode_declared_and_frozen_manifest(declared_output_paths, existing_raw=intent.declared_output_paths)
            if increment_attempts:
                intent.attempts = max(0, int(intent.attempts or 0)) + 1

            if target_state == MERGE_INTENT_STATE_FAILED:
                intent.state = MERGE_INTENT_STATE_FAILED
                intent.merge_attempt_token = None
                intent.merging_started_at = None
                intent.next_retry_at = None
                intent.committed = False
                intent.last_error = str(last_error)[:500] if last_error else "isolated_workspace_deliverable_unavailable"
            elif target_state == MERGE_INTENT_STATE_RETRYABLE:
                intent.state = MERGE_INTENT_STATE_RETRYABLE
                intent.merge_attempt_token = None
                intent.merging_started_at = None
                intent.next_retry_at = now + timedelta(seconds=min(60.0, float(2 ** min(5, max(0, int(intent.attempts or 1) - 1)))))
                intent.last_error = str(last_error)[:500] if last_error else "isolated_workspace_merge_failed"
            elif target_state == MERGE_INTENT_STATE_PENDING and intent.state not in (MERGE_INTENT_STATE_RETRYABLE, MERGE_INTENT_STATE_FAILED):
                intent.state = MERGE_INTENT_STATE_PENDING
            intent.version = max(1, int(intent.version or 1)) + 1
            intent.update_time = now
            await db.flush()
            payload = _intent_to_merge_metadata(intent)
            await _sync_delivery_event_merge_projection_in_tx(db, run_id, payload)
            return payload

    if get_tenant_scope().mode == TenantScopeMode.UNSET:
        with system_cross_tenant_scope("sandbox_persist_isolated_merge_state"):
            return await _do_update()
    return await _do_update()


async def mark_isolated_workspace_merge_pending_retry(
    sessions: async_sessionmaker[AsyncSession],
    run_id: str,
    *,
    parent_run_id: str | None = None,
    checkpoint_id: str | None = None,
    lease_epoch: int | None = None,
    declared_output_paths: Sequence[str] = (),
    error: BaseException | str,
    expected_attempt_token: str | None = None,
) -> dict[str, Any] | None:
    err_text = f"{type(error).__name__}: {error}" if isinstance(error, BaseException) else str(error)
    return await persist_isolated_workspace_merge_state(
        sessions,
        run_id,
        status="retryable",
        parent_run_id=parent_run_id,
        checkpoint_id=checkpoint_id,
        lease_epoch=lease_epoch,
        declared_output_paths=declared_output_paths,
        last_error=err_text,
        increment_attempts=(expected_attempt_token is None),
        expected_attempt_token=expected_attempt_token,
    )


async def mark_isolated_workspace_merge_failed(
    sessions: async_sessionmaker[AsyncSession],
    run_id: str,
    *,
    parent_run_id: str | None = None,
    checkpoint_id: str | None = None,
    lease_epoch: int | None = None,
    declared_output_paths: Sequence[str] = (),
    error: BaseException | str,
    expected_attempt_token: str | None = None,
) -> dict[str, Any] | None:
    err_text = f"{type(error).__name__}: {error}" if isinstance(error, BaseException) else str(error)
    return await persist_isolated_workspace_merge_state(
        sessions,
        run_id,
        status="failed",
        parent_run_id=parent_run_id,
        checkpoint_id=checkpoint_id,
        lease_epoch=lease_epoch,
        declared_output_paths=declared_output_paths,
        last_error=err_text,
        increment_attempts=(expected_attempt_token is None),
        expected_attempt_token=expected_attempt_token,
    )


def _classify_merge_failure_status(exc: BaseException) -> Literal["retryable", "failed"]:
    return "failed" if isinstance(exc, WorkspaceDeliverableUnavailableError) else "retryable"


async def load_committed_run_deliverable_blobs(
    db: AsyncSession,
    *,
    run_id: str,
    owner_id: int,
    declared_output_paths: Sequence[str] = (),
) -> tuple[list[CommittedDeliverableBlob], list[str]]:
    ready_map = await list_run_ready_deliverables_by_source(db, run_id=run_id, owner_id=owner_id)
    artifact_ids = [str(item["artifact_id"]) for item in ready_map.values() if item.get("artifact_id")]
    artifacts_by_id = await load_owned_ready_artifacts_map(db, owner_id, artifact_ids)
    by_rel: dict[str, CommittedDeliverableBlob] = {}
    for (source_path, sha256_hex), meta in ready_map.items():
        art_id = str(meta.get("artifact_id") or "")
        art = artifacts_by_id.get(art_id)
        if art is None or not art.storage_key or not art.sha256:
            raise BlobIntegrityError(f"子运行交付物元数据不可用或缺失存储指针（run_id={run_id}, artifact_id={art_id or 'unknown'}, path={source_path}）")
        try:
            clean_rel = normalize_workspace_relpath(source_path, allow_root=False, strip_prefix=True)
        except ValueError:
            continue
        by_rel[clean_rel] = CommittedDeliverableBlob(
            artifact_id=art.id,
            source_path=clean_rel,
            storage_key=str(art.storage_key),
            sha256=str(art.sha256 or sha256_hex),
            byte_size=int(art.byte_size or 0),
        )
    skipped: list[str] = []
    for raw_declared in declared_output_paths:
        if not isinstance(raw_declared, str) or not raw_declared.strip():
            continue
        try:
            clean_declared = normalize_workspace_relpath(raw_declared, allow_root=False, strip_prefix=True)
        except ValueError:
            skipped.append(raw_declared)
            continue
        if clean_declared not in by_rel:
            skipped.append(clean_declared)
    return [by_rel[rel] for rel in sorted(by_rel)], sorted(set(skipped))


# ── 无持久卷合并（单一内存规划 + 快照先写后提交） ──


def _plan_snapshot_merge(
    parent_files: Mapping[str, bytes],
    loaded_blobs: Sequence[tuple[str, CommittedDeliverableBlob, bytes]],
    *,
    safe_tag: str,
    conflict_policy: Literal["save_conflict_copy", "reject"],
    max_ws_files: int,
    max_ws_bytes: int,
) -> tuple[dict[str, bytes], list[tuple[str, bytes, bool]], list[str], list[tuple[str, str]], list[str]]:
    merged_files = dict(parent_files)
    writes: list[tuple[str, bytes, bool]] = []
    detected_conflicts: list[str] = []
    committed_paths: list[str] = []
    conflict_pairs: list[tuple[str, str]] = []
    artifact_ids: list[str] = []
    for rel, blob, data in loaded_blobs:
        existing = parent_files.get(rel)
        if existing is None or hashlib.sha256(existing).hexdigest() == blob.sha256:
            target_rel = rel
            needs_write = existing is None
        else:
            detected_conflicts.append(rel)
            target_rel, needs_write = f"output/conflict-{safe_tag}/{rel}", True
            conflict_pairs.append((rel, target_rel))
        merged_files[target_rel] = data
        writes.append((target_rel, data, needs_write))
        committed_paths.append(target_rel)
        artifact_ids.append(blob.artifact_id)
    if detected_conflicts and conflict_policy == "reject":
        raise WorkspaceOutputConflictError(
            f"隔离子工作区提交检测到 {len(detected_conflicts)} 个写写冲突：{', '.join(detected_conflicts[:5])}",
            conflict_paths=detected_conflicts,
        )
    if len(merged_files) > max_ws_files or sum(len(v) for v in merged_files.values()) > max_ws_bytes:
        raise WorkspaceQuotaExceededError("合并交付物后父工作区文件数或容量超出上限")
    return merged_files, writes, committed_paths, conflict_pairs, artifact_ids


async def _commit_no_volume_merge_atomically(
    sessions: async_sessionmaker[AsyncSession],
    *,
    child_run: AgentRun,
    parent_scope: SandboxScope,
    active_manager: SandboxSessionManager,
    intent_id: str | None,
    expected_attempt_token: str | None,
    declared_output_paths: Sequence[str],
    committed_paths: Sequence[str],
    conflict_pairs: Sequence[tuple[str, str]],
    skipped_paths: Sequence[str],
    committed_art_ids: Sequence[str],
    expected_workspace_version: int,
    new_version: int,
    manifest_sha: str,
    new_snapshot_key: str,
    new_snapshot_sha: str,
    new_snapshot_bytes: int,
    hibernate_lease: bool,
) -> tuple[bool, IsolatedWorkspaceCommitResult]:
    declared_val = _encode_declared_and_frozen_manifest(declared_output_paths) if declared_output_paths else None
    with tenant_scope(parent_scope.tenant_id):
        async with sessions.begin() as db:
            prev_state: str | None = None
            if intent_id:
                existing = await db.scalar(select(WorkspaceMergeIntent).where(WorkspaceMergeIntent.id == intent_id, WorkspaceMergeIntent.is_deleted == 0))
                if existing is not None:
                    prev_state = existing.state
            lease_row, intent_row = await commit_workspace_merge_outcome_in_tx(
                db,
                scope_key=parent_scope.scope_key,
                intent_id=intent_id,
                child_run_id=child_run.id,
                checkpoint_id=child_run.checkpoint_id,
                parent_run_id=child_run.parent_run_id,
                lease_epoch=int(child_run.lease_epoch or 0),
                merge_attempt_token=expected_attempt_token,
                require_attempt_token_match=(expected_attempt_token is not None),
                merged_paths=committed_paths,
                conflict_paths=conflict_pairs,
                skipped_paths=skipped_paths,
                artifact_ids=committed_art_ids,
                parent_version=new_version,
                expected_workspace_version=expected_workspace_version,
                manifest_sha256=manifest_sha,
                snapshot_storage_key=new_snapshot_key,
                snapshot_sha256=new_snapshot_sha,
                snapshot_bytes=new_snapshot_bytes,
                hibernate_lease=hibernate_lease,
                committed=bool(committed_paths or conflict_pairs),
                declared_output_paths_value=declared_val,
                increment_attempts=False,
                create_lease_scope=parent_scope if hibernate_lease else None,
                lease_provider=active_manager.backend.backend_name if hibernate_lease else None,
                now=shanghai_now(naive=True),
            )
            if intent_row is not None:
                await _sync_delivery_event_merge_projection_in_tx(db, child_run.id, _intent_to_merge_metadata(intent_row))
                if prev_state == MERGE_INTENT_STATE_MERGED or (expected_attempt_token is not None and intent_row.state != MERGE_INTENT_STATE_MERGED):
                    return False, _intent_to_commit_result(intent_row)
            resolved_ver = (
                int(lease_row.workspace_version or 0)
                if lease_row is not None
                else int(intent_row.result_parent_version or new_version if intent_row is not None else new_version)
            )
            return True, IsolatedWorkspaceCommitResult(
                run_id=child_run.id,
                parent_run_id=child_run.parent_run_id,
                committed_paths=tuple(committed_paths),
                conflict_paths=tuple(conflict_pairs),
                skipped_paths=tuple(sorted(set(skipped_paths))),
                parent_version=resolved_ver,
                parent_manifest_sha256=manifest_sha,
                committed=True,
                artifact_ids=tuple(committed_art_ids),
                merge_status="merged",
            )


async def _commit_deliverable_blobs_without_persistent_volume(
    sessions: async_sessionmaker[AsyncSession],
    *,
    child_run: AgentRun,
    parent_scope: SandboxScope,
    active_manager: SandboxSessionManager,
    blobs: Sequence[CommittedDeliverableBlob],
    skipped_paths: Sequence[str],
    conflict_policy: Literal["save_conflict_copy", "reject"],
    expected_parent_base_version: int | None,
    intent_id: str | None = None,
    expected_attempt_token: str | None = None,
    declared_output_paths: Sequence[str] = (),
    settings: AppSettings,
) -> IsolatedWorkspaceCommitResult:
    max_ws_bytes = max(1, int(settings.code_sandbox.workspace_max_bytes))
    max_ws_files = max(1, int(settings.code_sandbox.workspace_max_files))
    safe_tag = _CONFLICT_TAG_RE.sub("", child_run.thread_id or "")[:8] or "sub"
    loaded_blobs: list[tuple[str, CommittedDeliverableBlob, bytes]] = []
    seen_rels: set[str] = set()
    for blob in blobs:
        clean_rel = normalize_workspace_relpath(blob.source_path, allow_root=False, strip_prefix=True)
        if clean_rel in seen_rels:
            continue
        seen_rels.add(clean_rel)
        data = await read_blob(
            blob.storage_key, expected_sha256=blob.sha256, expected_size=int(blob.byte_size), max_bytes=max_ws_bytes, settings=settings.artifact
        )
        loaded_blobs.append((clean_rel, blob, data))

    if not loaded_blobs:
        if intent_id:
            await persist_isolated_workspace_merge_state(
                sessions,
                child_run.id,
                status="merged",
                intent_id=intent_id,
                scope_key=parent_scope.scope_key,
                parent_run_id=child_run.parent_run_id,
                checkpoint_id=child_run.checkpoint_id,
                lease_epoch=int(child_run.lease_epoch or 0),
                skipped_paths=skipped_paths,
                declared_output_paths=declared_output_paths,
                committed=False,
                expected_attempt_token=expected_attempt_token,
            )
        return IsolatedWorkspaceCommitResult(
            run_id=child_run.id,
            parent_run_id=child_run.parent_run_id,
            committed_paths=(),
            skipped_paths=tuple(sorted(set(skipped_paths))),
            committed=False,
            merge_status="merged",
        )

    parent_scope_key = parent_scope.scope_key
    async with active_manager._acquire_scope_lock(parent_scope_key, redis_enabled=settings.run.redis_enabled):
        with tenant_scope(parent_scope.tenant_id):
            async with sessions() as db:
                parent_lease = await db.scalar(select(SandboxLease).where(SandboxLease.scope_key == parent_scope_key))
        if parent_lease is not None and parent_lease.state in (SandboxLeaseState.HIBERNATING, SandboxLeaseState.PROVISIONING):
            raise SandboxExecutionError(RunCallFailure.REMOTE_ERROR, "父工作区沙箱正在休眠或创建中，请稍后重试合并")
        actual_version = int(parent_lease.workspace_version or 0) if parent_lease is not None else 0
        if expected_parent_base_version is not None and actual_version != int(expected_parent_base_version):
            raise WorkspaceVersionConflictError(
                f"父工作区版本冲突：期望 {expected_parent_base_version}，实际 {actual_version}",
                expected_version=int(expected_parent_base_version),
                actual_version=actual_version,
            )
        old_snapshot_key = parent_lease.snapshot_storage_key if parent_lease is not None else None

        active_compute = None
        active_storage: WorkspaceStorage | None = None
        connected_fresh = False
        if parent_lease is not None and parent_lease.state == SandboxLeaseState.ACTIVE and parent_lease.sandbox_id:
            for handle in active_manager._run_handles.values():
                if handle.scope.scope_key == parent_scope_key and handle.compute.instance_id == parent_lease.sandbox_id:
                    active_compute, active_storage = handle.compute, handle.storage
                    break
            if active_compute is None:
                existing_contract = ProvisionedSandboxContract.from_dict(
                    parent_lease.provisioned_contract_json if isinstance(parent_lease.provisioned_contract_json, Mapping) else None
                )
                active_compute = await connect_backend_instance(active_manager.backend, parent_lease.sandbox_id, provisioned_contract=existing_contract)
                if active_compute is not None:
                    connected_fresh = True
                    active_storage = open_backend_storage(
                        active_manager.backend, active_compute, scope_key=parent_scope_key, lock_registry=active_manager.path_lock_registry
                    )

        new_snapshot_key: str | None = None
        persisted = False
        try:
            parent_files: dict[str, bytes] = {}
            if active_storage is not None:
                existing_entries = await active_storage.list_entries("workspace")
                if len(existing_entries) > max_ws_files or sum(int(e.byte_size) for e in existing_entries) > max_ws_bytes:
                    raise WorkspaceQuotaExceededError("合并前父工作区文件数或容量已超出上限")
                total_loaded = 0
                for entry in existing_entries:
                    clean_existing = normalize_workspace_relpath(entry.path, allow_root=False, strip_prefix=False)
                    raw_bytes = await active_storage.read_bytes(clean_existing, root="workspace", max_bytes=max_ws_bytes)
                    total_loaded += len(raw_bytes)
                    if total_loaded > max_ws_bytes:
                        raise WorkspaceQuotaExceededError("合并前父工作区容量超出上限")
                    parent_files[clean_existing] = raw_bytes
            elif old_snapshot_key:
                snap_bytes = await read_blob(
                    old_snapshot_key,
                    namespace=SANDBOX_BLOB_NAMESPACE,
                    expected_sha256=parent_lease.snapshot_sha256 if parent_lease is not None else None,
                    max_bytes=max_ws_bytes,
                    settings=settings.artifact,
                )
                parent_files = await asyncio.to_thread(extract_safe_tar_gz, snap_bytes)

            merged_files, writes, committed_paths, conflict_pairs, committed_art_ids = _plan_snapshot_merge(
                parent_files,
                loaded_blobs,
                safe_tag=safe_tag,
                conflict_policy=conflict_policy,
                max_ws_files=max_ws_files,
                max_ws_bytes=max_ws_bytes,
            )
            if active_storage is not None and intent_id:
                with tenant_scope(parent_scope.tenant_id):
                    async with sessions() as db:
                        intent = await db.scalar(select(WorkspaceMergeIntent).where(WorkspaceMergeIntent.id == intent_id, WorkspaceMergeIntent.is_deleted == 0))
                if intent is not None and (
                    intent.state == MERGE_INTENT_STATE_MERGED
                    or (
                        expected_attempt_token is not None
                        and (intent.state != MERGE_INTENT_STATE_MERGING or intent.merge_attempt_token != expected_attempt_token)
                    )
                ):
                    return _intent_to_commit_result(intent)

            tar_bytes = await asyncio.to_thread(build_safe_tar_gz, merged_files)
            new_snapshot_key = uuid4().hex
            new_snapshot_sha = hashlib.sha256(tar_bytes).hexdigest()
            manifest_sha = _compute_files_manifest_sha256(merged_files)
            await write_bytes_blob(new_snapshot_key, tar_bytes, namespace=SANDBOX_BLOB_NAMESPACE, settings=settings.artifact)
            await verify_blob_integrity(
                new_snapshot_key, expected_sha256=new_snapshot_sha, expected_size=len(tar_bytes), namespace=SANDBOX_BLOB_NAMESPACE, settings=settings.artifact
            )

            if active_storage is not None:
                for target_rel, data, needs_write in writes:
                    if needs_write:
                        await active_storage.write_bytes(target_rel, data, append=False)

            persisted, commit_res = await _commit_no_volume_merge_atomically(
                sessions,
                child_run=child_run,
                parent_scope=parent_scope,
                active_manager=active_manager,
                intent_id=intent_id,
                expected_attempt_token=expected_attempt_token,
                declared_output_paths=declared_output_paths,
                committed_paths=committed_paths,
                conflict_pairs=conflict_pairs,
                skipped_paths=skipped_paths,
                committed_art_ids=committed_art_ids,
                expected_workspace_version=actual_version,
                new_version=actual_version + 1,
                manifest_sha=manifest_sha,
                new_snapshot_key=new_snapshot_key,
                new_snapshot_sha=new_snapshot_sha,
                new_snapshot_bytes=len(tar_bytes),
                hibernate_lease=(active_storage is None),
            )
            if persisted and old_snapshot_key and old_snapshot_key != new_snapshot_key:
                with suppress(Exception):
                    await delete_blob(old_snapshot_key, namespace=SANDBOX_BLOB_NAMESPACE, settings=settings.artifact)
            return commit_res
        finally:
            if new_snapshot_key and not persisted:
                with suppress(Exception):
                    await delete_blob(new_snapshot_key, namespace=SANDBOX_BLOB_NAMESPACE, settings=settings.artifact)
            if connected_fresh and active_compute is not None:
                await release_backend_client(active_manager.backend, active_compute)


async def commit_isolated_run_deliverables_to_parent(
    sessions: async_sessionmaker[AsyncSession],
    run_id: str,
    *,
    manager: SandboxSessionManager | None = None,
    expected_checkpoint_id: str | None = None,
    declared_output_paths: Sequence[str] = (),
    attempt: AttemptRef | None = None,
    settings: AppSettings | None = None,
    conflict_policy: Literal["save_conflict_copy", "reject"] = "save_conflict_copy",
    expected_parent_base_version: int | None = None,
    expected_lease_epoch: int | None = None,
) -> IsolatedWorkspaceCommitResult | None:
    """隔离子工作区唯一受控终态提交入口（以 DB WorkspaceMergeIntent 与 READY Artifact 为双唯一真相源）。"""
    active = settings if settings is not None else AppSettings()

    def _run_is_eligible(child: AgentRun) -> bool:
        if child.state != RunState.COMPLETED:
            return False
        if expected_checkpoint_id is not None and child.checkpoint_id != expected_checkpoint_id:
            return False
        if attempt is not None:
            return attempt.run_id == child.id and attempt.tenant_id == int(child.tenant_id) and int(child.lease_epoch or 0) == attempt.epoch
        return expected_lease_epoch is None or int(child.lease_epoch or 0) == int(expected_lease_epoch)

    def _short_circuit_intent(
        intent: WorkspaceMergeIntent,
        child_id: str,
        parent_id: str | None,
        skipped: Sequence[str],
        now: datetime,
    ) -> IsolatedWorkspaceCommitResult | None:
        if intent.state == MERGE_INTENT_STATE_MERGED:
            return _intent_to_commit_result(intent)
        if (
            intent.state == MERGE_INTENT_STATE_MERGING
            and intent.merging_started_at is not None
            and intent.merging_started_at > now - timedelta(seconds=_MERGE_STALE_SECONDS)
        ):
            return IsolatedWorkspaceCommitResult(
                run_id=child_id,
                parent_run_id=parent_id,
                committed_paths=(),
                skipped_paths=tuple(skipped),
                committed=False,
                merge_status="merging",
            )
        return None

    async def _run_scoped(fn: Callable[[], Awaitable[Any]]) -> Any:
        if get_tenant_scope().mode == TenantScopeMode.UNSET:
            with system_cross_tenant_scope("sandbox_commit_isolated_deliverables"):
                return await fn()
        return await fn()

    async def _record_error(
        child: AgentRun,
        exc: Exception,
        *,
        failed: bool,
        outputs: Sequence[str],
        token: str | None = None,
    ) -> None:
        fn = mark_isolated_workspace_merge_failed if failed else mark_isolated_workspace_merge_pending_retry
        with suppress(Exception):
            await fn(
                sessions,
                child.id,
                parent_run_id=child.parent_run_id,
                checkpoint_id=child.checkpoint_id,
                lease_epoch=int(child.lease_epoch or 0),
                declared_output_paths=outputs,
                error=exc,
                expected_attempt_token=token,
            )

    async def _preflight():
        async with sessions() as db:
            now = shanghai_now(naive=True)
            child = await db.get(AgentRun, run_id)
            if (
                child is None
                or child.is_deleted != 0
                or child.parent_run_id is None
                or child.workspace_mode != AgentWorkspaceMode.ISOLATED.value
                or child.space_id is not None
            ):
                return None, None, None, None, [], [], (), None
            parent = await db.get(AgentRun, child.parent_run_id)
            if parent is None or parent.is_deleted != 0 or int(child.tenant_id) != int(parent.tenant_id):
                return child, None, None, None, [], [], (), None
            c_scope = await resolve_sandbox_scope_from_db(db, child)
            p_scope = await resolve_sandbox_scope_from_db(db, parent)
            blobs, skipped = await load_committed_run_deliverable_blobs(
                db, run_id=child.id, owner_id=child.owner_id, declared_output_paths=declared_output_paths
            )
            if not _run_is_eligible(child):
                return (
                    child,
                    parent,
                    c_scope,
                    p_scope,
                    blobs,
                    skipped,
                    (),
                    IsolatedWorkspaceCommitResult(
                        run_id=run_id, parent_run_id=child.parent_run_id, committed_paths=(), skipped_paths=tuple(skipped), committed=False
                    ),
                )
            intent = await db.scalar(
                select(WorkspaceMergeIntent)
                .where(
                    WorkspaceMergeIntent.child_run_id == child.id,
                    WorkspaceMergeIntent.checkpoint_id == _canonical_merge_checkpoint_key(child.checkpoint_id),
                    WorkspaceMergeIntent.is_deleted == 0,
                )
                .limit(1)
            )
            frozen_expected: tuple[FrozenExpectedDeliverable, ...] = ()
            sc: IsolatedWorkspaceCommitResult | None = None
            if intent is not None:
                _, frozen_expected = _extract_expected_deliverables(intent.declared_output_paths)
                sc = _short_circuit_intent(intent, child.id, child.parent_run_id, skipped, now)
            return child, parent, c_scope, p_scope, blobs, skipped, frozen_expected, sc

    child_run, parent_run, scope, parent_scope, blobs, skipped_paths, frozen_expected, short_circuit = await _run_scoped(_preflight)

    if short_circuit is not None:
        return short_circuit
    if child_run is None or child_run.parent_run_id is None:
        return None
    if parent_run is None or scope is None or parent_scope is None:
        return IsolatedWorkspaceCommitResult(
            run_id=run_id, parent_run_id=child_run.parent_run_id, committed_paths=(), skipped_paths=tuple(skipped_paths), committed=False
        )

    target_parent_scope_key: str | None = None
    effective_parent_scope: SandboxScope | None = None
    active_manager: SandboxSessionManager | None = None
    parent_dir: Path | None = None
    child_dir: Path | None = None
    parent_ledger_ver: int | None = None
    parent_ledger_manifest: str | None = None

    if blobs or frozen_expected:
        target_parent_scope_key = scope.parent_scope_key or parent_scope.readonly_source_scope_key or parent_scope.scope_key
        if not target_parent_scope_key or target_parent_scope_key == scope.scope_key:
            return IsolatedWorkspaceCommitResult(
                run_id=child_run.id, parent_run_id=child_run.parent_run_id, committed_paths=(), skipped_paths=tuple(skipped_paths), committed=False
            )
        active_manager = (
            manager if manager is not None else SandboxSessionManager(backend=get_shared_sandbox_backend(active), settings=active, owns_backend=False)
        )
        resolver = getattr(active_manager.backend, "resolve_workspace_host_dir", None)
        p_raw = resolver(target_parent_scope_key) if callable(resolver) else None
        c_raw = resolver(scope.scope_key) if callable(resolver) else None
        parent_dir = p_raw if isinstance(p_raw, Path) else None
        child_dir = c_raw if isinstance(c_raw, Path) else None
        effective_parent_scope = (
            replace(parent_scope, scope_key=target_parent_scope_key, workspace_readonly=False)
            if (parent_scope.scope_key != target_parent_scope_key or parent_scope.workspace_readonly)
            else parent_scope
        )
        if parent_dir is not None:
            try:
                with tenant_scope(effective_parent_scope.tenant_id):
                    await active_manager.verify_persistent_volume_recoverable(sessions, effective_parent_scope, allow_snapshot_restore=False)
                    async with sessions() as db:
                        p_lease = await db.scalar(select(SandboxLease).where(SandboxLease.scope_key == target_parent_scope_key))
                        if p_lease is not None and p_lease.state == SandboxLeaseState.HIBERNATED:
                            parent_ledger_ver = int(p_lease.workspace_version or 0)
                            parent_ledger_manifest = p_lease.workspace_manifest_sha256
            except Exception as exc:
                await _record_error(
                    child_run,
                    exc,
                    failed=False,
                    outputs=declared_output_paths or [b.source_path for b in blobs] or [d.path for d in frozen_expected],
                )
                raise

    if frozen_expected:
        try:
            _validate_live_blobs_against_frozen_manifest(run_id=child_run.id, blobs=blobs, frozen_expected=frozen_expected)
        except WorkspaceDeliverableUnavailableError as exc:
            await _record_error(child_run, exc, failed=True, outputs=declared_output_paths or [d.path for d in frozen_expected])
            raise

    async def _claim():
        async with sessions.begin() as db:
            now = shanghai_now(naive=True)
            child = await db.get(AgentRun, child_run.id)
            if child is None or child.is_deleted != 0 or child.state != RunState.COMPLETED:
                return (
                    IsolatedWorkspaceCommitResult(
                        run_id=child_run.id, parent_run_id=child_run.parent_run_id, committed_paths=(), skipped_paths=tuple(skipped_paths), committed=False
                    ),
                    None,
                    (),
                    None,
                )
            ckpt_key = _canonical_merge_checkpoint_key(child.checkpoint_id)
            await ensure_workspace_merge_intent_in_tx(db, child, declared_output_paths=declared_output_paths or [b.source_path for b in blobs], now=now)
            intent = await _find_intent_for_update(db, child.id, ckpt_key)
            if intent is None:
                return None, None, (), None
            _, claimed_frozen = _extract_expected_deliverables(intent.declared_output_paths)
            sc = _short_circuit_intent(intent, child.id, child.parent_run_id, skipped_paths, now)
            if sc is not None:
                return sc, None, claimed_frozen, intent.id
            claim_token = str(uuid4())
            intent.state = MERGE_INTENT_STATE_MERGING
            intent.merge_attempt_token = claim_token
            intent.merging_started_at = now
            intent.attempts = max(0, int(intent.attempts or 0)) + 1
            if declared_output_paths:
                intent.declared_output_paths = _encode_declared_and_frozen_manifest(declared_output_paths, existing_raw=intent.declared_output_paths)
            intent.version = max(1, int(intent.version or 1)) + 1
            intent.update_time = now
            await db.flush()
            return None, claim_token, claimed_frozen, intent.id

    claimed_sc, attempt_token, claimed_frozen, claimed_intent_id = await _run_scoped(_claim)
    if claimed_sc is not None:
        return claimed_sc

    effective_frozen = claimed_frozen or frozen_expected
    if effective_frozen:
        try:
            _validate_live_blobs_against_frozen_manifest(run_id=child_run.id, blobs=blobs, frozen_expected=effective_frozen)
        except WorkspaceDeliverableUnavailableError as exc:
            await _record_error(
                child_run, exc, failed=True, outputs=declared_output_paths or [d.path for d in effective_frozen], token=attempt_token
            )
            raise

    if not blobs:
        await persist_isolated_workspace_merge_state(
            sessions,
            child_run.id,
            status="merged",
            intent_id=claimed_intent_id,
            parent_run_id=child_run.parent_run_id,
            checkpoint_id=child_run.checkpoint_id,
            lease_epoch=int(child_run.lease_epoch or 0),
            skipped_paths=skipped_paths,
            declared_output_paths=declared_output_paths,
            committed=False,
            expected_attempt_token=attempt_token,
        )
        return IsolatedWorkspaceCommitResult(
            run_id=child_run.id,
            parent_run_id=child_run.parent_run_id,
            committed_paths=(),
            skipped_paths=tuple(skipped_paths),
            committed=False,
            merge_status="merged",
        )

    assert target_parent_scope_key is not None and effective_parent_scope is not None and active_manager is not None
    try:
        if parent_dir is not None:
            result = await commit_deliverable_blobs_to_parent_workspace(
                run_id=child_run.id,
                parent_run_id=child_run.parent_run_id,
                parent_scope_key=target_parent_scope_key,
                parent_dir=parent_dir,
                child_dir=child_dir,
                thread_id=child_run.thread_id,
                lock_registry=active_manager.path_lock_registry,
                deliverables=blobs,
                skipped_paths=skipped_paths,
                conflict_policy=conflict_policy,
                expected_parent_base_version=expected_parent_base_version,
                expected_parent_ledger_version=parent_ledger_ver,
                expected_parent_manifest_sha256=parent_ledger_manifest,
                max_workspace_bytes=active.code_sandbox.workspace_max_bytes,
                max_workspace_files=active.code_sandbox.workspace_max_files,
                artifact_settings=active.artifact,
            )
            commit_node_id: str | None = None
            need_lease_sync = bool(result.committed or (result.parent_version and result.parent_version > int(parent_ledger_ver or 0)))
            if need_lease_sync:
                commit_res = await asyncio.to_thread(read_workspace_commit_snapshot_sync, parent_dir)
                commit_node_id = commit_res.node_id
                with tenant_scope(effective_parent_scope.tenant_id):
                    await active_manager.ensure_storage_lease(sessions, effective_parent_scope, commit_result=commit_res)
            await persist_isolated_workspace_merge_state(
                sessions,
                child_run.id,
                status="merged",
                intent_id=claimed_intent_id,
                scope_key=target_parent_scope_key,
                parent_run_id=child_run.parent_run_id,
                checkpoint_id=child_run.checkpoint_id,
                lease_epoch=int(child_run.lease_epoch or 0),
                merged_paths=result.committed_paths,
                conflict_paths=result.conflict_paths,
                skipped_paths=result.skipped_paths,
                artifact_ids=result.artifact_ids,
                declared_output_paths=declared_output_paths or [b.source_path for b in blobs],
                parent_version=result.parent_version,
                parent_manifest_sha256=result.parent_manifest_sha256,
                node_id=commit_node_id,
                create_lease_scope=effective_parent_scope if need_lease_sync else None,
                lease_provider=active_manager.backend.backend_name if need_lease_sync else None,
                committed=result.committed,
                expected_attempt_token=attempt_token,
            )
            return result
        return await _commit_deliverable_blobs_without_persistent_volume(
            sessions,
            child_run=child_run,
            parent_scope=effective_parent_scope,
            active_manager=active_manager,
            blobs=blobs,
            skipped_paths=skipped_paths,
            conflict_policy=conflict_policy,
            expected_parent_base_version=expected_parent_base_version,
            intent_id=claimed_intent_id,
            expected_attempt_token=attempt_token,
            declared_output_paths=declared_output_paths or [b.source_path for b in blobs],
            settings=active,
        )
    except Exception as exc:
        await _record_error(
            child_run,
            exc,
            failed=_classify_merge_failure_status(exc) == "failed",
            outputs=declared_output_paths or [b.source_path for b in blobs],
            token=attempt_token,
        )
        raise


async def reconcile_pending_isolated_workspace_commits(
    sessions: async_sessionmaker[AsyncSession],
    *,
    parent_run_id: str | None = None,
    parent_run: AgentRun | None = None,
    parent_scope_key: str | None = None,
    session_id: str | None = None,
    run_id: str | None = None,
    manager: SandboxSessionManager | None = None,
    settings: AppSettings | None = None,
    include_pending: bool = True,
    respect_retry_schedule: bool = False,
    limit: int = 64,
    conflict_policy: Literal["save_conflict_copy", "reject"] = "save_conflict_copy",
) -> list[IsolatedWorkspaceCommitResult]:
    active_states = (
        (MERGE_INTENT_STATE_PENDING, MERGE_INTENT_STATE_RETRYABLE, MERGE_INTENT_STATE_MERGING)
        if include_pending
        else (MERGE_INTENT_STATE_RETRYABLE, MERGE_INTENT_STATE_MERGING)
    )

    async def _find_candidates():
        async with sessions() as db:
            now = shanghai_now(naive=True)
            stale_cutoff = now - timedelta(seconds=_MERGE_STALE_SECONDS)
            eff_parent_id = parent_run_id or (parent_run.id if parent_run is not None else None)
            eff_session_id = session_id
            eff_scope_key = parent_scope_key
            if parent_run is not None and eff_scope_key is None:
                p_scope = await resolve_sandbox_scope_from_db(db, parent_run)
                eff_scope_key = p_scope.readonly_source_scope_key or p_scope.scope_key
                if (
                    eff_session_id is None
                    and parent_run.session_id
                    and parent_run.space_id is None
                    and (parent_run.parent_run_id is None or parent_run.workspace_mode != AgentWorkspaceMode.ISOLATED.value)
                ):
                    eff_session_id = parent_run.session_id

            conds: list[Any] = [
                WorkspaceMergeIntent.is_deleted == 0,
                WorkspaceMergeIntent.state.in_(active_states),
                or_(
                    WorkspaceMergeIntent.state.in_(
                        (MERGE_INTENT_STATE_PENDING, MERGE_INTENT_STATE_RETRYABLE) if include_pending else (MERGE_INTENT_STATE_RETRYABLE,)
                    ),
                    and_(
                        WorkspaceMergeIntent.state == MERGE_INTENT_STATE_MERGING,
                        or_(WorkspaceMergeIntent.merging_started_at.is_(None), WorkspaceMergeIntent.merging_started_at <= stale_cutoff),
                    ),
                ),
            ]
            if respect_retry_schedule:
                conds.append(or_(WorkspaceMergeIntent.next_retry_at.is_(None), WorkspaceMergeIntent.next_retry_at <= now))
            if run_id is not None:
                conds.append(WorkspaceMergeIntent.child_run_id == run_id)
            elif eff_scope_key is not None:
                conds.append(WorkspaceMergeIntent.target_scope_key == eff_scope_key)
            elif eff_parent_id is not None and eff_session_id is not None:
                conds.append(or_(WorkspaceMergeIntent.parent_run_id == eff_parent_id, WorkspaceMergeIntent.session_id == eff_session_id))
            elif eff_parent_id is not None:
                conds.append(WorkspaceMergeIntent.parent_run_id == eff_parent_id)
            elif eff_session_id is not None:
                conds.append(WorkspaceMergeIntent.session_id == eff_session_id)

            rows = list(
                (
                    await db.scalars(
                        select(WorkspaceMergeIntent)
                        .where(*conds)
                        .order_by(WorkspaceMergeIntent.create_time.asc(), WorkspaceMergeIntent.id.asc())
                        .limit(max(1, int(limit)))
                    )
                ).all()
            )
            return [
                (
                    r.child_run_id,
                    r.parent_run_id,
                    None if r.checkpoint_id == "__completed__" else r.checkpoint_id,
                    int(r.child_lease_epoch or 0),
                    _extract_declared_output_paths(r.declared_output_paths),
                )
                for r in rows
            ]

    if get_tenant_scope().mode == TenantScopeMode.UNSET:
        with system_cross_tenant_scope("sandbox_reconcile_isolated_commits"):
            candidates = await _find_candidates()
    else:
        candidates = await _find_candidates()

    results: list[IsolatedWorkspaceCommitResult] = []
    for child_id, p_run_id, ckpt, epoch, declared in candidates:
        try:
            res = await commit_isolated_run_deliverables_to_parent(
                sessions,
                child_id,
                manager=manager,
                expected_checkpoint_id=ckpt,
                declared_output_paths=declared,
                settings=settings,
                conflict_policy=conflict_policy,
                expected_lease_epoch=epoch,
            )
            if res is not None and res.merge_status != "merging":
                results.append(res)
        except Exception as exc:
            failure_status = _classify_merge_failure_status(exc)
            results.append(
                IsolatedWorkspaceCommitResult(
                    run_id=child_id,
                    parent_run_id=p_run_id,
                    committed_paths=(),
                    committed=False,
                    merge_status="failed" if failure_status == "failed" else "pending_retry",
                    last_error=f"{type(exc).__name__}: {exc}"[:500],
                )
            )
    return results


# ── pydantic_ai.workspaces 扁平适配器 ──


class SandboxWorkspaceBackend(WorkspaceBackend, SupportsFilesystem, SupportsCommands, SupportsMove, SupportsRealpath, SupportsRunInDirectory):
    """将扁平 LocalPosixWorkspaceStorage + bwrap/OpenSandbox 计算后端适配为原生 pydantic_ai WorkspaceBackend。"""

    def __init__(
        self,
        *,
        manager: SandboxSessionManager,
        sessions: async_sessionmaker[AsyncSession],
        run: AgentRun,
        settings: AppSettings,
        delegation_workspace_mode: str | None = None,
        mount_plan: MountPlan | None = None,
        scope: SandboxScope | None = None,
        ancestor_scopes: Sequence[SandboxScope] = (),
        base_constraints: SandboxExecutionConstraints | None = None,
        runtime_constraints_provider: Callable[[], SandboxExecutionConstraints | None] | None = None,
    ) -> None:
        self._manager = manager
        self._sessions = sessions
        self._run = run
        self._settings = settings
        self._delegation_workspace_mode = delegation_workspace_mode
        self._mount_plan_explicit = mount_plan is not None
        self._base_constraints = base_constraints
        self._runtime_constraints_provider = runtime_constraints_provider
        self._scope = scope if scope is not None else resolve_sandbox_scope(run, delegation_workspace_mode=delegation_workspace_mode)
        self._ancestor_scopes: tuple[SandboxScope, ...] = tuple(ancestor_scopes)
        self._scope_resolved = scope is not None or run.parent_run_id is None
        self._mount_plan = mount_plan if mount_plan is not None else self._build_mount_plan(self._scope)
        self._ref = WorkspaceRef(provider=manager.backend.backend_name, id=self._scope.scope_key)
        self._known_dirs: set[str] = {"output"}
        shared_outputs_fn = getattr(manager, "recorded_output_paths_for_run", None)
        self._recorded_output_paths: set[str] = shared_outputs_fn(run.id) if callable(shared_outputs_fn) else set()
        self._acquired = False
        self._storage_touched = False
        self._storage_lease_ensured = False
        self._volume_recovery_checked = False
        self._isolated_fork_ensured = False
        self._cached_handle: ManagedSandboxHandle | None = None
        self._cached_at = 0.0
        self._cached_skill_revision = -1
        self._storage: LocalPosixWorkspaceStorage | None = None
        self._storage_dir: Path | None = None
        self._virtual_inputs_cache: dict[str, Any] | None = None
        self._skill_mounts_cache: dict[str, SandboxSkillMount] | None = None
        self._skill_mounts_revision = -1

    def _build_mount_plan(self, scope: SandboxScope) -> MountPlan:
        if callable(getattr(self._manager, "resolve_run_mount_plan", None)):
            return self._manager.resolve_run_mount_plan(self._run, self._settings, delegation_workspace_mode=self._delegation_workspace_mode, scope=scope)
        caps = getattr(getattr(self._manager, "backend", None), "capabilities", None)
        return resolve_mount_plan(
            tenant_id=scope.tenant_id,
            scope_key=scope.scope_key,
            workspace_mode=getattr(self._run, "workspace_mode", None),
            delegation_workspace_mode=self._delegation_workspace_mode,
            settings=self._settings.code_sandbox,
            workspace_source_scope_key=scope.readonly_source_scope_key,
            run_timeout_seconds=getattr(self._run, "tool_timeout_seconds", None),
            persistent=scope.persistent,
            has_parent_fork=scope.parent_scope_key is not None,
            backend_capabilities=caps if isinstance(caps, BackendCapabilities) else None,
        )

    async def _ensure_scope_resolved(self) -> SandboxScope:
        if self._scope_resolved or self._sessions is None or self._run.parent_run_id is None:
            return self._scope
        chain = await resolve_sandbox_scope_chain_for_run(self._sessions, self._run, delegation_workspace_mode=self._delegation_workspace_mode)
        resolved = chain[-1]
        self._ancestor_scopes = chain[:-1]
        if (resolved.scope_key, resolved.parent_scope_key, resolved.readonly_source_scope_key) != (
            self._scope.scope_key,
            self._scope.parent_scope_key,
            self._scope.readonly_source_scope_key,
        ):
            self._scope = resolved
            self._ref = WorkspaceRef(provider=self._manager.backend.backend_name, id=resolved.scope_key)
            self._storage = None
            self._storage_dir = None
            if not self._mount_plan_explicit:
                self._mount_plan = self._build_mount_plan(resolved)
        self._scope_resolved = True
        return self._scope

    @property
    def mount_plan(self) -> MountPlan:
        return self._mount_plan

    @property
    def manager(self) -> SandboxSessionManager:
        return self._manager

    @property
    def recorded_output_paths(self) -> tuple[str, ...]:
        return tuple(sorted(self._recorded_output_paths))

    @property
    def ref(self) -> WorkspaceRef | None:
        return self._ref

    @property
    def was_acquired(self) -> bool:
        return self._acquired or self._storage_touched or self._manager.has_active_run(self._run.id) or self._manager.has_storage_run(self._run.id)

    @property
    def is_persistent(self) -> bool:
        return self._scope.persistent

    @property
    def local_workspace_dir(self) -> Path | None:
        if self._cached_handle is not None and isinstance(self._cached_handle.storage.workspace_dir, Path):
            return self._cached_handle.storage.workspace_dir
        resolver = getattr(self._manager.backend, "resolve_workspace_host_dir", None)
        ws_dir = resolver(self._scope.readonly_source_scope_key or self._scope.scope_key) if callable(resolver) else None
        return ws_dir if isinstance(ws_dir, Path) else None

    async def working_dir(self) -> str:
        return "/workspace"

    async def realpath(self, path: str) -> str:
        raw = (path or "/workspace").strip()
        return posixpath.normpath(raw if raw.startswith("/") else f"/workspace/{raw}")

    def _assert_workspace_writable(self, root: VirtualRoot, *, action: str) -> None:
        if root != "workspace":
            raise WorkspaceReadOnlyError(f"/{root} 为只读目录，禁止{action}")
        if self._mount_plan.workspace_mount.read_only:
            raise WorkspaceReadOnlyError(f"当前工作区为只读模式，禁止{action}")

    def _has_active_compute_sandbox(self) -> bool:
        checker = getattr(self._manager, "has_active_compute_sandbox", None)
        if not callable(checker):
            return self._manager.has_active_run(self._run.id)
        return bool(checker(self._scope.scope_key) or (self._scope.readonly_source_scope_key and checker(self._scope.readonly_source_scope_key)))

    async def _has_materialized_remote_workspace(self) -> bool:
        if self._has_active_compute_sandbox() or self._sessions is None:
            return True
        await self._ensure_scope_resolved()
        keys = {self._scope.scope_key}
        for k in (self._scope.readonly_source_scope_key, self._scope.parent_scope_key):
            if k:
                keys.add(k)
        keys.update(anc.readonly_source_scope_key or anc.scope_key for anc in self._ancestor_scopes)

        async def _check() -> bool:
            async with self._sessions() as db:
                rows = (await db.execute(select(SandboxLease.state, SandboxLease.snapshot_storage_key).where(SandboxLease.scope_key.in_(sorted(keys))))).all()
            return any(st in (SandboxLeaseState.ACTIVE, SandboxLeaseState.PROVISIONING, SandboxLeaseState.HIBERNATING) or bool(snap) for st, snap in rows)

        if get_tenant_scope().mode == TenantScopeMode.UNSET:
            with tenant_scope(self._scope.tenant_id):
                return await _check()
        return await _check()

    def _get_local_storage(self) -> LocalPosixWorkspaceStorage | None:
        ws_dir = self.local_workspace_dir
        if ws_dir is None:
            return None
        if self._storage is None or self._storage_dir != ws_dir:
            lock_reg = getattr(self._manager, "path_lock_registry", None)
            self._storage = LocalPosixWorkspaceStorage(
                scope_key=self._scope.scope_key,
                workspace_dir=ws_dir,
                max_workspace_bytes=self._settings.code_sandbox.workspace_max_bytes,
                max_workspace_files=self._settings.code_sandbox.workspace_max_files,
                lock_registry=lock_reg if isinstance(lock_reg, WorkspacePathLockRegistry) else WorkspacePathLockRegistry(),
            )
            self._storage_dir = ws_dir
        return self._storage

    async def _prepare_local_storage(self, *, for_write: bool = False) -> LocalPosixWorkspaceStorage | None:
        await self._ensure_scope_resolved()
        storage = self._get_local_storage()
        if storage is None:
            return None
        if for_write and not self._volume_recovery_checked and self._sessions is not None:
            verify_fn = getattr(self._manager, "verify_persistent_volume_recoverable", None)
            if callable(verify_fn):
                await verify_fn(self._sessions, self._scope)
            self._volume_recovery_checked = True
        if not self._isolated_fork_ensured and self._scope.parent_scope_key:
            fork_fn = getattr(self._manager, "ensure_isolated_workspace_forked", None)
            if callable(fork_fn):
                await fork_fn(self._scope, self._settings, ancestor_scopes=self._ancestor_scopes)
            self._isolated_fork_ensured = True
        return storage

    async def _mark_storage_touched(self, *, commit_result: WorkspaceCommitResult | None = None) -> None:
        self._storage_touched = True
        if self._sessions is None:
            return
        if callable((reg_fn := getattr(self._manager, "register_storage_run", None))):
            reg_fn(self._run, sessions=self._sessions, settings=self._settings, scope=self._scope)
        if not self._storage_lease_ensured or commit_result is not None:
            if callable((ensure_fn := getattr(self._manager, "ensure_storage_lease", None))):
                await ensure_fn(self._sessions, self._scope, commit_result=commit_result)
            self._storage_lease_ensured = True

    async def committed_version(self) -> int:
        storage = await self._prepare_local_storage(for_write=True)
        return await storage.read_version() if storage is not None else 0

    async def commit(self, *, expected_base_version: int | None = None) -> WorkspaceCommitResult:
        if self._mount_plan.workspace_mount.read_only:
            raise WorkspaceReadOnlyError("当前工作区为只读模式，禁止提交修改")
        storage = await self._prepare_local_storage(for_write=True)
        if storage is not None:
            result = await storage.commit(expected_base_version=expected_base_version)
            self._recorded_output_paths.update(result.output_paths)
            await self._mark_storage_touched(commit_result=result)
            return result
        entries = await (await self._acquire_handle()).storage.list_entries("workspace")
        digest = hashlib.sha256()
        outputs: list[str] = []
        for entry in sorted(entries, key=lambda item: item.path):
            digest.update(f"{entry.path}:{entry.byte_size}:{entry.mtime_ns}\n".encode("utf-8"))
            if entry.path.startswith("output/"):
                outputs.append(entry.path)
        self._recorded_output_paths.update(outputs)
        return WorkspaceCommitResult(
            version=1 if expected_base_version is None else expected_base_version + 1,
            manifest_sha256=digest.hexdigest(),
            output_paths=tuple(sorted(set(outputs))),
            node_id=self._mount_plan.node_affinity,
        )

    async def commit_isolated_outputs(
        self,
        sessions: async_sessionmaker[AsyncSession] | None = None,
        *,
        declared_output_paths: Sequence[str] = (),
        conflict_policy: Literal["save_conflict_copy", "reject"] = "save_conflict_copy",
        expected_parent_base_version: int | None = None,
        expected_checkpoint_id: str | None = None,
        expected_lease_epoch: int | None = None,
    ) -> IsolatedWorkspaceCommitResult | None:
        if not getattr(self._run, "parent_run_id", None) or (active_sessions := sessions or self._sessions) is None:
            return None
        return await commit_isolated_run_deliverables_to_parent(
            active_sessions,
            self._run.id,
            manager=self._manager,
            declared_output_paths=declared_output_paths,
            conflict_policy=conflict_policy,
            expected_parent_base_version=expected_parent_base_version,
            expected_checkpoint_id=expected_checkpoint_id,
            expected_lease_epoch=expected_lease_epoch,
            settings=self._settings,
        )

    async def synchronize_pending_child_merges(self) -> list[IsolatedWorkspaceCommitResult]:
        if self._sessions is None or self._run.space_id is not None:
            return []
        await self._ensure_scope_resolved()
        return await reconcile_pending_isolated_workspace_commits(
            self._sessions,
            parent_run=self._run,
            parent_scope_key=self._scope.readonly_source_scope_key or self._scope.scope_key,
            manager=self._manager,
            settings=self._settings,
            include_pending=True,
        )

    async def _resolve_virtual_inputs(self) -> dict[str, Any] | None:
        if self._sessions is None:
            return None
        if self._virtual_inputs_cache is None and callable((fn := getattr(self._manager, "resolve_virtual_inputs", None))):
            res = await fn(self._sessions, self._run, self._settings)
            if isinstance(res, dict):
                self._virtual_inputs_cache = res
        return self._virtual_inputs_cache

    async def _resolve_skill_mounts(self) -> dict[str, SandboxSkillMount] | None:
        if self._sessions is None:
            return None
        skill_rev = self._manager.run_skill_revision(self._run.id)
        if (self._skill_mounts_cache is None or self._skill_mounts_revision != skill_rev) and callable(
            (fn := getattr(self._manager, "resolve_skill_mounts", None))
        ):
            res = await fn(self._sessions, self._run, self._settings)
            if isinstance(res, dict):
                self._skill_mounts_cache, self._skill_mounts_revision = res, skill_rev
        return self._skill_mounts_cache

    def _effective_execution_constraints(self, extra: SandboxExecutionConstraints | None = None) -> SandboxExecutionConstraints:
        cs = self._settings.code_sandbox
        if self._base_constraints is not None:
            raw_cpu = self._base_constraints.max_cpu_cores
            raw_mem = self._base_constraints.max_memory_mb
            cpu_cap = float(raw_cpu) if raw_cpu is not None and raw_cpu > 0 else float(cs.platform_max_cpus)
            mem_cap = int(raw_mem) if raw_mem is not None and raw_mem > 0 else int(cs.platform_max_memory_mib)
        else:
            cpu_cap = float(self._mount_plan.limits.cpus) if self._mount_plan_explicit else float(cs.platform_max_cpus)
            mem_cap = int(self._mount_plan.limits.memory_mib) if self._mount_plan_explicit else int(cs.platform_max_memory_mib)
        plan_c = SandboxExecutionConstraints(
            timeout_seconds=max(1, int(self._mount_plan.limits.timeout_seconds)),
            network_enabled=not bool(self._mount_plan.network_deny),
            max_cpu_cores=cpu_cap,
            max_memory_mb=mem_cap,
            workspace_mode=self._delegation_workspace_mode,
        )
        if self._base_constraints is not None:
            plan_c = intersect_sandbox_execution_constraints(plan_c, self._base_constraints) or plan_c
        live = extra if extra is not None else (self._runtime_constraints_provider() if self._runtime_constraints_provider is not None else None)
        return intersect_sandbox_execution_constraints(plan_c, live) or plan_c

    async def _acquire_handle(
        self, *, extra_constraints: SandboxExecutionConstraints | None = None, require_verified_contract: bool = False
    ) -> ManagedSandboxHandle:
        await self._ensure_scope_resolved()
        eff_c = self._effective_execution_constraints(extra_constraints)
        eff_cs = narrow_code_sandbox_settings(self._settings.code_sandbox, eff_c)
        eff_settings = replace(self._settings, code_sandbox=eff_cs)
        eff_ws_mode = eff_c.workspace_mode or self._delegation_workspace_mode
        req_readonly = bool(
            self._scope.workspace_readonly
            or resolve_effective_workspace_mode(getattr(self._run, "workspace_mode", None), delegation_workspace_mode=eff_ws_mode)
            == AgentWorkspaceMode.READONLY.value
        )
        req_spec = resolve_sandbox_resource_spec(eff_cs, input_bytes=0)
        req_contract = ProvisionedSandboxContract(
            tenant_id=int(self._scope.tenant_id),
            owner_id=int(self._scope.owner_id),
            scope_key=str(self._scope.scope_key),
            workspace_readonly=req_readonly,
            network_deny=bool(eff_cs.enable_network_deny_policy),
            cpus=float(req_spec.cpus),
            memory_mib=int(req_spec.memory_mib),
        )
        skill_rev = self._manager.run_skill_revision(self._run.id)
        if (
            self._cached_handle is not None
            and self._manager.has_active_run(self._run.id)
            and (time.monotonic() - self._cached_at) < _HANDLE_CACHE_TTL_SECONDS
            and skill_rev == self._cached_skill_revision
        ):
            handle = self._cached_handle
            net_ok = True if not eff_cs.enable_network_deny_policy else await check_compute_network_deny_satisfied(handle.compute)
            enforce = bool(
                require_verified_contract
                or extra_constraints is not None
                or self._runtime_constraints_provider is not None
                or isinstance(self._manager, SandboxSessionManager)
            )
            contract_ok = (
                handle.provisioned_contract.is_reusable_for(
                    req_contract,
                    max_allowed_cpus=float(eff_cs.platform_max_cpus),
                    max_allowed_memory_mib=int(eff_cs.platform_max_memory_mib),
                    check_skill_mounts=False,
                )
                if handle.provisioned_contract is not None
                else (not enforce)
            )
            if contract_ok and net_ok:
                return handle
            self._cached_handle, self._cached_at = None, 0.0
        handle = await self._manager.acquire_for_run(self._sessions, self._run, eff_settings, delegation_workspace_mode=eff_ws_mode)
        if eff_cs.enable_network_deny_policy:
            await assert_compute_network_deny_satisfied(handle.compute)
        self._acquired = True
        self._cached_handle, self._cached_at, self._cached_skill_revision = handle, time.monotonic(), self._manager.run_skill_revision(self._run.id)
        return handle

    async def _remote_storage(self) -> WorkspaceStorage:
        return (await self._acquire_handle()).storage

    def _local_dir_exists(self, storage: WorkspaceStorage, root: VirtualRoot, rel: str) -> bool:
        if root != "workspace" or not isinstance(storage.workspace_dir, Path):
            return False
        candidate = storage.workspace_dir / rel if rel else storage.workspace_dir
        return candidate.is_dir() and not candidate.is_symlink()

    def _merge_known_dirs(self, entries: Mapping[str, FileEntry], rel: str) -> list[FileEntry]:
        merged = dict(entries)
        prefix = f"{rel}/" if rel else ""
        for known in self._known_dirs:
            if not prefix or known.startswith(prefix):
                rem = known[len(prefix) :]
                if rem:
                    top = rem.split("/", 1)[0]
                    merged.setdefault(top, FileEntry(name=top, path=f"/workspace/{f'{rel}/{top}' if rel else top}", is_dir=True, size=None))
        return [merged[k] for k in sorted(merged)]

    async def _stat_via_storage(self, storage: WorkspaceStorage, root: StorageRoot, rel: str) -> tuple[bool, int | None] | None:
        try:
            return await storage.stat_entry(root, rel)
        except Exception:
            self._cached_handle, self._cached_at = None, 0.0
            raise

    async def _resolve_skill_mount(self, rel: str) -> tuple[SandboxSkillMount | None, str, str, bool]:
        mounts = await self._resolve_skill_mounts()
        if mounts is None:
            return None, "", "", False
        parts = rel.split("/", 1)
        return mounts.get(parts[0]), parts[0], (parts[1] if len(parts) > 1 else ""), True

    @asynccontextmanager
    async def _open_virtual_input_file(self, rel: str, art: Any, *, max_bytes: int | None = None) -> AsyncGenerator[Path, None]:
        limit = min(self._settings.code_sandbox.max_input_bytes, max_bytes) if max_bytes is not None else self._settings.code_sandbox.max_input_bytes
        byte_size = int(getattr(art, "byte_size", 0) or 0)
        if max_bytes is not None and byte_size > max_bytes:
            raise ValueError(f"输入文件超过大小上限（{max_bytes} B）：{rel}")
        tmp_path = await asyncio.to_thread(_create_temp_read_file, Path(rel).suffix)
        try:
            stream = await open_blob_stream(str(art.storage_key), chunk_size=_INPUT_STREAM_CHUNK_BYTES, max_bytes=limit, settings=self._settings.artifact)
            digest, total = hashlib.sha256(), 0
            try:
                with tmp_path.open("wb") as out:
                    async for chunk in stream.chunks:
                        if not chunk:
                            continue
                        total += len(chunk)
                        if total > limit:
                            raise ValueError(f"输入文件超过大小上限（{limit} B）：{rel}")
                        digest.update(chunk)
                        await asyncio.to_thread(out.write, chunk)
            finally:
                if callable((aclose := getattr(stream.chunks, "aclose", None))):
                    with suppress(Exception):
                        await aclose()
            if (expected_sha := getattr(art, "sha256", None)) and (total != byte_size or digest.hexdigest() != expected_sha):
                raise ValueError(f"输入文件 {rel} 完整性校验失败")
            yield tmp_path
        finally:
            await asyncio.to_thread(tmp_path.unlink, missing_ok=True)

    async def exists(self, path: str) -> bool:
        try:
            root, rel = parse_sandbox_virtual_path(path)
        except (PermissionError, ValueError):
            return False
        if root == "root" or not rel:
            return True
        if root == "workspace":
            if rel in self._known_dirs:
                return True
            if (storage := await self._prepare_local_storage()) is not None:
                return await storage.exists(rel)
            if not await self._has_materialized_remote_workspace():
                return False
        elif root == "input":
            if (v_inputs := await self._resolve_virtual_inputs()) is not None and (rel in v_inputs or not self._has_active_compute_sandbox()):
                return rel in v_inputs
        elif root == "skills":
            mount, name, sub, has_mounts = await self._resolve_skill_mount(rel)
            if has_mounts:
                if mount is not None and mount.host_dir.is_dir():
                    try:
                        return (await asyncio.to_thread(stat_local_skill_entry_sync, mount.host_dir, name, sub)) is not None
                    except ValueError:
                        return False
                if mount is None and not self._has_active_compute_sandbox():
                    return False

        remote = await self._remote_storage()
        if callable(getattr(remote, "stat_entry", None)):
            return (await self._stat_via_storage(remote, root, rel)) is not None or self._local_dir_exists(remote, root, rel)
        entries = await remote.list_entries(root)
        return any(e.path == rel or e.path.startswith(f"{rel}/") for e in entries) or self._local_dir_exists(remote, root, rel)

    async def stat(self, path: str) -> FileEntry:
        try:
            root, rel = parse_sandbox_virtual_path(path)
        except ValueError as exc:
            raise FileNotFoundError(str(exc)) from None
        if root == "root":
            return FileEntry(name="/", path="/", is_dir=True, size=None)
        if not rel:
            return FileEntry(name=root, path=f"/{root}", is_dir=True, size=None)

        if root == "workspace":
            if (storage := await self._prepare_local_storage()) is not None:
                try:
                    return await storage.stat(rel)
                except FileNotFoundError:
                    if rel in self._known_dirs:
                        return FileEntry(name=PurePosixPath(rel).name, path=f"/workspace/{rel}", is_dir=True, size=None)
                    raise FileNotFoundError(path) from None
            if not await self._has_materialized_remote_workspace():
                if rel in self._known_dirs:
                    return FileEntry(name=PurePosixPath(rel).name, path=f"/workspace/{rel}", is_dir=True, size=None)
                raise FileNotFoundError(path)
        elif root == "input":
            if (v_inputs := await self._resolve_virtual_inputs()) is not None:
                if (art := v_inputs.get(rel)) is not None:
                    return FileEntry(name=rel, path=f"/input/{rel}", is_dir=False, size=int(getattr(art, "byte_size", 0) or 0))
                if not self._has_active_compute_sandbox():
                    raise FileNotFoundError(path)
        elif root == "skills":
            mount, name, sub, has_mounts = await self._resolve_skill_mount(rel)
            if has_mounts:
                if mount is not None and mount.host_dir.is_dir():
                    if (entry := await asyncio.to_thread(stat_local_skill_entry_sync, mount.host_dir, name, sub)) is not None:
                        return entry
                    raise FileNotFoundError(path)
                if mount is None and not self._has_active_compute_sandbox():
                    raise FileNotFoundError(path)

        remote = await self._remote_storage()
        if callable(getattr(remote, "stat_entry", None)):
            if (direct := await self._stat_via_storage(remote, root, rel)) is not None:
                return FileEntry(name=PurePosixPath(rel).name, path=f"/{root}/{rel}", is_dir=direct[0], size=None if direct[0] else direct[1])
            if (root == "workspace" and rel in self._known_dirs) or self._local_dir_exists(remote, root, rel):
                return FileEntry(name=PurePosixPath(rel).name, path=f"/{root}/{rel}", is_dir=True, size=None)
            raise FileNotFoundError(path)
        entries = await remote.list_entries(root)
        for entry in entries:
            if entry.path == rel:
                return FileEntry(name=PurePosixPath(rel).name, path=f"/{root}/{rel}", is_dir=False, size=entry.byte_size)
        if (root == "workspace" and rel in self._known_dirs) or any(e.path.startswith(f"{rel}/") for e in entries) or self._local_dir_exists(remote, root, rel):
            return FileEntry(name=PurePosixPath(rel).name, path=f"/{root}/{rel}", is_dir=True, size=None)
        raise FileNotFoundError(path)

    async def list_dir(self, path: str) -> Sequence[FileEntry]:
        root, rel = parse_sandbox_virtual_path(path)
        if root == "root":
            return [FileEntry(name=r, path=p, is_dir=True, size=None) for p, r in _ROOT_PREFIXES]
        if root == "workspace":
            if (storage := await self._prepare_local_storage()) is not None:
                try:
                    entries = await storage.list_dir(rel)
                except FileNotFoundError:
                    if not (rel and rel in self._known_dirs):
                        raise FileNotFoundError(path) from None
                    entries = []
                return self._merge_known_dirs({e.name: e for e in entries}, rel)
            if not await self._has_materialized_remote_workspace():
                if rel and rel not in self._known_dirs:
                    raise FileNotFoundError(path)
                return self._merge_known_dirs({}, rel)
        elif root == "input":
            if (v_inputs := await self._resolve_virtual_inputs()) is not None:
                if rel:
                    if rel in v_inputs:
                        raise NotADirectoryError(path)
                    if not self._has_active_compute_sandbox():
                        raise FileNotFoundError(path)
                elif v_inputs or not self._has_active_compute_sandbox():
                    return [FileEntry(name=n, path=f"/input/{n}", is_dir=False, size=int(getattr(v_inputs[n], "byte_size", 0) or 0)) for n in sorted(v_inputs)]
        elif root == "skills":
            if (mounts := await self._resolve_skill_mounts()) is not None:
                if not rel:
                    if mounts or not self._has_active_compute_sandbox():
                        return [FileEntry(name=n, path=f"/skills/{n}", is_dir=True, size=None) for n in sorted(mounts)]
                else:
                    parts = rel.split("/", 1)
                    mount = mounts.get(parts[0])
                    if mount is not None and mount.host_dir.is_dir():
                        return await asyncio.to_thread(list_local_skill_dir_sync, mount.host_dir, parts[0], parts[1] if len(parts) > 1 else "")
                    if mount is None and not self._has_active_compute_sandbox():
                        raise FileNotFoundError(path)

        remote = await self._remote_storage()
        entries = await remote.list_entries(root)
        prefix = f"{rel}/" if rel else ""
        if rel:
            if any(e.path == rel for e in entries):
                raise NotADirectoryError(path)
            if not (
                any(e.path.startswith(prefix) for e in entries)
                or (root == "workspace" and rel in self._known_dirs)
                or self._local_dir_exists(remote, root, rel)
            ):
                raise FileNotFoundError(path)
        children: dict[str, FileEntry] = {}
        for entry in entries:
            if prefix and not entry.path.startswith(prefix):
                continue
            rem = entry.path[len(prefix) :]
            if not rem:
                continue
            if "/" in rem:
                dir_name = rem.split("/", 1)[0]
                children.setdefault(dir_name, FileEntry(name=dir_name, path=f"/{root}/{f'{rel}/{dir_name}' if rel else dir_name}", is_dir=True, size=None))
            else:
                children[rem] = FileEntry(name=rem, path=f"/{root}/{entry.path}", is_dir=False, size=entry.byte_size)
        return self._merge_known_dirs(children, rel) if root == "workspace" else [children[k] for k in sorted(children)]

    async def read_bytes(self, path: str) -> bytes:
        root, rel = parse_sandbox_virtual_path(path)
        if root == "root" or not rel:
            raise IsADirectoryError(path)
        if root == "workspace":
            if (storage := await self._prepare_local_storage()) is not None:
                try:
                    return await storage.read_bytes(rel)
                except PermissionError:
                    if not self._has_active_compute_sandbox():
                        raise
            elif not await self._has_materialized_remote_workspace():
                raise FileNotFoundError(path)
        elif root == "input":
            if (v_inputs := await self._resolve_virtual_inputs()) is not None:
                if (art := v_inputs.get(rel)) is not None:
                    limit = self._settings.code_sandbox.max_input_bytes
                    blob = await read_blob(str(art.storage_key), max_bytes=limit, settings=self._settings.artifact)
                    if (sha := getattr(art, "sha256", None)) and (
                        len(blob) != int(getattr(art, "byte_size", 0) or 0) or hashlib.sha256(blob).hexdigest() != sha
                    ):
                        raise ValueError(f"输入文件 {rel} 完整性校验失败")
                    return blob
                if not self._has_active_compute_sandbox():
                    raise FileNotFoundError(path)
        elif root == "skills":
            mount, _name, sub, has_mounts = await self._resolve_skill_mount(rel)
            if has_mounts:
                if mount is not None and mount.host_dir.is_dir():
                    if not sub:
                        raise IsADirectoryError(path)

                    def _read_skill() -> bytes:
                        fd, _ = open_local_skill_file_sync(mount.host_dir, mount.name, sub)
                        with os.fdopen(fd, "rb") as stream:
                            return stream.read()

                    return await asyncio.to_thread(_read_skill)
                if mount is None and not self._has_active_compute_sandbox():
                    raise FileNotFoundError(path)
        return await (await self._remote_storage()).read_bytes(rel, root=root)

    @asynccontextmanager
    async def open_readable_file(self, path: str, *, max_bytes: int | None = None) -> AsyncGenerator[Path, None]:
        root, rel = parse_sandbox_virtual_path(path)
        if root == "root" or not rel:
            raise IsADirectoryError(path)
        if root == "workspace":
            if (storage := await self._prepare_local_storage()) is not None:
                try:
                    async with storage.open_readable_file(rel, max_bytes=max_bytes) as local_path:
                        yield local_path
                    return
                except PermissionError:
                    if not self._has_active_compute_sandbox():
                        raise
            elif not await self._has_materialized_remote_workspace():
                raise FileNotFoundError(path)
        elif root == "input":
            if (v_inputs := await self._resolve_virtual_inputs()) is not None:
                if (art := v_inputs.get(rel)) is not None:
                    async with self._open_virtual_input_file(rel, art, max_bytes=max_bytes) as tmp_path:
                        yield tmp_path
                    return
                if not self._has_active_compute_sandbox():
                    raise FileNotFoundError(path)
        elif root == "skills":
            mount, _name, sub, has_mounts = await self._resolve_skill_mount(rel)
            if has_mounts:
                if mount is not None and mount.host_dir.is_dir():
                    if not sub:
                        raise IsADirectoryError(path)

                    def _probe() -> Path:
                        fd, resolved = open_local_skill_file_sync(mount.host_dir, mount.name, sub, max_bytes=max_bytes)
                        os.close(fd)
                        return resolved

                    yield await asyncio.to_thread(_probe)
                    return
                if mount is None and not self._has_active_compute_sandbox():
                    raise FileNotFoundError(path)
        remote = await self._remote_storage()
        tmp_path = await asyncio.to_thread(_create_temp_read_file, Path(rel).suffix)
        try:
            await remote.copy_file_to_local(rel, tmp_path, root=root, max_bytes=max_bytes)
            yield tmp_path
        finally:
            await asyncio.to_thread(tmp_path.unlink, missing_ok=True)

    async def write_bytes(self, path: str, data: bytes, *, expected_base_version: int | None = None) -> None:
        root, rel = parse_sandbox_virtual_path(path)
        self._assert_workspace_writable(root, action="写入")
        if not rel:
            raise IsADirectoryError(path)
        if len(data) > MAX_WORKSPACE_TEXT_BYTES * 8:
            raise ValueError(f"写入文件超出容量上限：{path}")
        if (storage := await self._prepare_local_storage(for_write=True)) is not None:
            await storage.write_bytes(rel, data, expected_base_version=expected_base_version)
            await self._mark_storage_touched()
        else:
            await (await self._remote_storage()).write_bytes(rel, data, append=False, expected_base_version=expected_base_version)
        if rel.startswith("output/"):
            self._recorded_output_paths.add(rel)
        if "/" in rel and (parent := str(PurePosixPath(rel).parent)) not in ("", "."):
            self._known_dirs.add(parent)

    async def make_dir(self, path: str) -> None:
        root, rel = parse_sandbox_virtual_path(path)
        self._assert_workspace_writable(root, action="创建目录")
        if not rel:
            return
        parts = rel.split("/")
        self._known_dirs.update("/".join(parts[:i]) for i in range(1, len(parts) + 1))
        if (storage := await self._prepare_local_storage(for_write=True)) is not None:
            await storage.make_dir(rel)
            await self._mark_storage_touched()
            return
        await (await self._remote_storage()).make_dir(rel)

    async def remove(self, path: str, *, expected_base_version: int | None = None) -> None:
        root, rel = parse_sandbox_virtual_path(path)
        self._assert_workspace_writable(root, action="删除")
        if not rel:
            raise ValueError("不允许删除工作区根目录")
        prefix = f"{rel}/"
        if (storage := await self._prepare_local_storage(for_write=True)) is not None:
            await storage.remove(rel, expected_base_version=expected_base_version)
            await self._mark_storage_touched()
            self._known_dirs = {d for d in self._known_dirs if d != rel and not d.startswith(prefix)}
            self._recorded_output_paths.difference_update({p for p in self._recorded_output_paths if p == rel or p.startswith(prefix)})
            return
        remote = await self._remote_storage()
        try:
            await remote.delete_file(rel, expected_base_version=expected_base_version)
            self._recorded_output_paths.discard(rel)
        except (FileNotFoundError, ValueError):
            nested = [e.path for e in await remote.list_entries("workspace") if e.path.startswith(prefix)]
            if not nested and rel not in self._known_dirs and not self._local_dir_exists(remote, "workspace", rel):
                raise FileNotFoundError(path) from None
            for child in nested:
                await remote.delete_file(child)
            self._known_dirs = {d for d in self._known_dirs if d != rel and not d.startswith(prefix)}
            self._recorded_output_paths.difference_update({p for p in self._recorded_output_paths if p == rel or p.startswith(prefix)})

    async def move(self, src: str, dst: str, *, overwrite: bool = True, expected_base_version: int | None = None) -> None:
        src_root, src_rel = parse_sandbox_virtual_path(src)
        dst_root, dst_rel = parse_sandbox_virtual_path(dst)
        if src_root != "workspace" or dst_root != "workspace":
            raise WorkspaceReadOnlyError("仅允许在 /workspace 内移动文件")
        if self._mount_plan.workspace_mount.read_only:
            raise WorkspaceReadOnlyError("当前工作区为只读模式，禁止移动文件")
        if not src_rel or not dst_rel:
            raise ValueError("源路径或目标路径不能为根目录")
        if (storage := await self._prepare_local_storage(for_write=True)) is not None:
            await storage.move(src_rel, dst_rel, overwrite=overwrite, expected_base_version=expected_base_version)
            await self._mark_storage_touched()
        else:
            await (await self._remote_storage()).move_file(src_rel, dst_rel, overwrite=overwrite, expected_base_version=expected_base_version)
        self._recorded_output_paths.discard(src_rel)
        if dst_rel.startswith("output/"):
            self._recorded_output_paths.add(dst_rel)
        if "/" in dst_rel and (parent := str(PurePosixPath(dst_rel).parent)) not in ("", "."):
            self._known_dirs.add(parent)

    async def _run_command(self, command: WorkspaceCommand, *, cwd: str, shell: bool, env: Mapping[str, str] | None, timeout: float | None) -> CommandResult:
        if shell:
            if not isinstance(command, str):
                raise TypeError("shell=True requires a string command")
            cmdline = command
        else:
            if isinstance(command, (str, bytes)) or not isinstance(command, Sequence):
                raise TypeError("shell=False requires a sequence of arguments")
            if not command:
                raise ValueError("command argv cannot be empty")
            cmdline = shlex.join(str(part) for part in command)
        cwd_root, cwd_rel = parse_sandbox_virtual_path(cwd)
        if cwd_root != "workspace":
            raise WorkspaceReadOnlyError("命令工作目录必须位于 /workspace 内")
        if timeout is not None and (timeout <= 0 or timeout != timeout):
            raise ValueError("timeout must be a positive finite number")
        live = self._runtime_constraints_provider() if self._runtime_constraints_provider is not None else None
        eff_c = self._effective_execution_constraints(live)
        run_timeout = getattr(self._run, "tool_timeout_seconds", None)
        cap = max(1, int(self._settings.code_sandbox.timeout_seconds))
        max_timeout = min(max(1, int(run_timeout)), cap) if isinstance(run_timeout, int) and run_timeout > 0 else cap
        if eff_c.timeout_seconds is not None and eff_c.timeout_seconds > 0:
            max_timeout = min(max_timeout, int(eff_c.timeout_seconds))
        eff_timeout = min(max(1, int(timeout)), max_timeout) if timeout is not None else max_timeout
        handle = await self._acquire_handle(extra_constraints=eff_c, require_verified_contract=True)
        try:
            res = await handle.compute.execute(
                ComputeExecRequest(
                    language="bash",
                    source=cmdline,
                    cwd=f"/workspace/{cwd_rel}" if cwd_rel else "/workspace",
                    timeout_seconds=eff_timeout,
                    env=dict(env) if env else None,
                )
            )
        except TimeoutError as exc:
            supports_bg = bool(getattr(self._manager.backend, "supports_background_commands", self._manager.backend.backend_name != "bwrap"))
            hint = (
                "如需运行更长任务，请改用 start_command 后台启动并用 check_command 查询进度。"
                if supports_bg
                else "当前沙箱后端不支持后台命令，请拆分任务、缩小处理规模或优化命令耗时后重试。"
            )
            raise WorkspaceTimeoutError(
                f"沙箱命令执行超时（{eff_timeout}s；当前单次上限 {max_timeout}s）。{hint}",
                stdout=str(getattr(exc, "stdout", "") or ""),
                stderr=str(getattr(exc, "stderr", "") or ""),
            ) from exc
        return CommandResult(exit_code=res.exit_code, stdout=res.stdout, stderr=res.stderr)

    async def run(self, command: WorkspaceCommand, *, shell: bool = False, env: Mapping[str, str] | None = None, timeout: float | None = None) -> CommandResult:
        return await self._run_command(command, cwd="/workspace", shell=shell, env=env, timeout=timeout)

    async def run_in_directory(
        self, command: WorkspaceCommand, *, cwd: str, shell: bool = False, env: Mapping[str, str] | None = None, timeout: float | None = None
    ) -> CommandResult:
        return await self._run_command(command, cwd=cwd, shell=shell, env=env, timeout=timeout)


def wrap_run_workspace(
    backend: SandboxWorkspaceBackend, *, readonly: bool = False, skill_path_authority: Mapping[str, AuthorityLevel] | None = None
) -> Workspace:
    path_authority: dict[str, AuthorityLevel] = {"/input": "user", "/skills": "user", "/workspace": "none"}
    if skill_path_authority:
        path_authority.update(skill_path_authority)
    workspace: Workspace = AuthorityWorkspace(Workspace(backend), authority="operator", path_authority=path_authority)
    return ReadOnlyWorkspace(workspace) if readonly else workspace


class SandboxWorkspaceCapability(AbstractCapability[Any]):
    """将物理隔离的会话沙箱工作区注入 Agent 运行上下文（get_workspace）。"""

    def __init__(self, workspace: Workspace, *, backend: SandboxWorkspaceBackend | None = None) -> None:
        self._workspace = workspace
        self._backend = backend

    @property
    def workspace(self) -> Workspace:
        return self._workspace

    @property
    def is_writable(self) -> bool:
        return not isinstance(self._workspace, ReadOnlyWorkspace)

    @property
    def was_acquired(self) -> bool:
        return self._backend.was_acquired if self._backend is not None else True

    @property
    def is_persistent(self) -> bool:
        return self._backend.is_persistent if self._backend is not None else True

    @property
    def local_workspace_dir(self) -> Path | None:
        return self._backend.local_workspace_dir if self._backend is not None else None

    @property
    def mount_plan(self) -> MountPlan | None:
        return self._backend.mount_plan if self._backend is not None else None

    @property
    def manager(self) -> SandboxSessionManager | None:
        return self._backend.manager if self._backend is not None else None

    @property
    def recorded_output_paths(self) -> tuple[str, ...]:
        return self._backend.recorded_output_paths if self._backend is not None else ()

    async def commit(self, *, expected_base_version: int | None = None) -> WorkspaceCommitResult | None:
        return await self._backend.commit(expected_base_version=expected_base_version) if self._backend is not None else None

    async def committed_version(self) -> int:
        return await self._backend.committed_version() if self._backend is not None else 0

    async def commit_isolated_outputs(
        self,
        sessions: async_sessionmaker[AsyncSession] | None = None,
        *,
        declared_output_paths: Sequence[str] = (),
        conflict_policy: Literal["save_conflict_copy", "reject"] = "save_conflict_copy",
        expected_parent_base_version: int | None = None,
        expected_checkpoint_id: str | None = None,
        expected_lease_epoch: int | None = None,
    ) -> IsolatedWorkspaceCommitResult | None:
        if self._backend is None:
            return None
        return await self._backend.commit_isolated_outputs(
            sessions,
            declared_output_paths=declared_output_paths,
            conflict_policy=conflict_policy,
            expected_parent_base_version=expected_parent_base_version,
            expected_checkpoint_id=expected_checkpoint_id,
            expected_lease_epoch=expected_lease_epoch,
        )

    @asynccontextmanager
    async def open_readable_file(self, path: str, *, max_bytes: int | None = None) -> AsyncGenerator[Path, None]:
        if self._backend is not None:
            async with self._backend.open_readable_file(path, max_bytes=max_bytes) as local_path:
                yield local_path
            return
        data = await self._workspace.read_bytes(path)
        if max_bytes is not None and len(data) > max_bytes:
            raise ValueError(f"工作区文件超过大小上限（{max_bytes} B）：{path}")
        tmp_path = await asyncio.to_thread(_create_temp_read_file, PurePosixPath(path).suffix)
        try:
            await asyncio.to_thread(tmp_path.write_bytes, data)
            yield tmp_path
        finally:
            await asyncio.to_thread(tmp_path.unlink, missing_ok=True)

    def get_workspace(self, ctx: RunContext[Any], *, ref: WorkspaceRef | None) -> Workspace:
        del ctx, ref
        return self._workspace
