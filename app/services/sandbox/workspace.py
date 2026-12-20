# -*- coding: utf-8 -*-
"""基于 pydantic_ai.workspaces 的会话沙箱工作区适配器（存储/计算平面解耦、物理隔离、只读隔离与内容权威分级）。"""

import asyncio
from collections.abc import AsyncGenerator, Awaitable, Callable, Mapping, Sequence
from contextlib import asynccontextmanager, suppress
from dataclasses import replace
from datetime import datetime, timedelta
import hashlib
import os
import posixpath
from pathlib import Path, PurePosixPath
import re
import shlex
import tempfile
import time
from typing import Any, Literal
from uuid import uuid4

from loguru import logger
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
    SandboxFileEntry,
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
    lookup_applied_merge_receipt_sync,
    commit_deliverable_blobs_to_parent_workspace,
    list_local_skill_dir_sync,
    open_local_skill_file_sync,
    read_workspace_commit_snapshot_sync,
    stat_local_skill_entry_sync,
)

_HANDLE_CACHE_TTL_SECONDS = 30.0
_INPUT_STREAM_CHUNK_BYTES = 65536
_CONFLICT_TAG_RE = re.compile(r"[^a-zA-Z0-9_-]+")


def _compute_files_manifest_sha256(files: Mapping[str, bytes]) -> str:
    digest = hashlib.sha256()
    for rel_path in sorted(files):
        payload = files[rel_path]
        file_sha = hashlib.sha256(payload).hexdigest()
        digest.update(f"{rel_path}:{len(payload)}:{file_sha}\n".encode("utf-8"))
    return digest.hexdigest()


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
    """在单数据库事务内原子提交无持久卷父工作区快照元数据与 WorkspaceMergeIntent 终态。"""
    now = shanghai_now(naive=True)
    parent_scope_key = parent_scope.scope_key
    declared_val = (
        _encode_declared_and_frozen_manifest(declared_output_paths)
        if declared_output_paths
        else None
    )
    with tenant_scope(parent_scope.tenant_id):
        async with sessions.begin() as db:
            prev_intent_state: str | None = None
            if intent_id:
                existing_intent = await db.scalar(
                    select(WorkspaceMergeIntent).where(
                        WorkspaceMergeIntent.id == intent_id,
                        WorkspaceMergeIntent.is_deleted == 0,
                    )
                )
                if existing_intent is not None:
                    prev_intent_state = existing_intent.state
            lease_row, intent_row = await commit_workspace_merge_outcome_in_tx(
                db,
                scope_key=parent_scope_key,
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
                now=now,
            )
            if intent_row is not None:
                await _sync_delivery_event_merge_projection_in_tx(
                    db,
                    child_run.id,
                    _intent_to_merge_metadata(intent_row),
                )
                if prev_intent_state == MERGE_INTENT_STATE_MERGED:
                    return False, _intent_to_commit_result(intent_row)
                if (
                    expected_attempt_token is not None
                    and intent_row.state != MERGE_INTENT_STATE_MERGED
                ):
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


async def _check_intent_still_owned_before_live_write(
    sessions: async_sessionmaker[AsyncSession],
    *,
    tenant_id: int,
    intent_id: str | None,
    expected_attempt_token: str | None,
) -> IsolatedWorkspaceCommitResult | None:
    """在写入活跃无卷容器前复核合并意图未被其他并发者抢先终结或接管，避免陈旧尝试污染容器文件。"""
    if not intent_id:
        return None
    with tenant_scope(tenant_id):
        async with sessions() as db:
            intent = await db.scalar(
                select(WorkspaceMergeIntent).where(
                    WorkspaceMergeIntent.id == intent_id,
                    WorkspaceMergeIntent.is_deleted == 0,
                )
            )
    if intent is None:
        return None
    if intent.state == MERGE_INTENT_STATE_MERGED:
        return _intent_to_commit_result(intent)
    if expected_attempt_token is not None and (
        intent.state != MERGE_INTENT_STATE_MERGING
        or intent.merge_attempt_token != expected_attempt_token
    ):
        return _intent_to_commit_result(intent)
    return None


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
    """无共享持久卷模式下的隔离子运行交付物合并：
    无论父工作区处于活跃容器还是休眠态，都在对外确认 merged 前先落盘并校验完整不可变快照，
    随后在同一数据库事务内原子提交 SandboxLease 快照版本与 WorkspaceMergeIntent 终态。
    """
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
            blob.storage_key,
            expected_sha256=blob.sha256,
            expected_size=int(blob.byte_size),
            max_bytes=max_ws_bytes,
            settings=settings.artifact,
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
                merged_paths=(),
                conflict_paths=(),
                skipped_paths=skipped_paths,
                artifact_ids=(),
                declared_output_paths=declared_output_paths,
                committed=False,
                increment_attempts=False,
                expected_attempt_token=expected_attempt_token,
            )
        return IsolatedWorkspaceCommitResult(
            run_id=child_run.id,
            parent_run_id=child_run.parent_run_id,
            committed_paths=(),
            skipped_paths=tuple(sorted(set(skipped_paths))),
            committed=False,
            artifact_ids=(),
            merge_status="merged",
        )

    parent_scope_key = parent_scope.scope_key
    async with active_manager._acquire_scope_lock(parent_scope_key, redis_enabled=settings.run.redis_enabled):
        with tenant_scope(parent_scope.tenant_id):
            async with sessions() as db:
                parent_lease = await db.scalar(
                    select(SandboxLease).where(SandboxLease.scope_key == parent_scope_key)
                )

        if parent_lease is not None and parent_lease.state in (
            SandboxLeaseState.HIBERNATING,
            SandboxLeaseState.PROVISIONING,
        ):
            raise SandboxExecutionError(
                RunCallFailure.REMOTE_ERROR,
                "父工作区沙箱正在休眠或创建中，请稍后重试合并",
            )

        actual_version = int(parent_lease.workspace_version or 0) if parent_lease is not None else 0
        if expected_parent_base_version is not None and actual_version != int(expected_parent_base_version):
            raise WorkspaceVersionConflictError(
                f"父工作区版本冲突：期望 {expected_parent_base_version}，实际 {actual_version}",
                expected_version=int(expected_parent_base_version),
                actual_version=actual_version,
            )

        old_snapshot_key = parent_lease.snapshot_storage_key if parent_lease is not None else None

        # 分支 A：父工作区当前存在 ACTIVE 计算沙箱 -> 先构建并校验可脱离实例独立恢复的完整快照，再写入活跃容器并单事务提交
        active_compute = None
        active_storage: WorkspaceStorage | None = None
        connected_fresh = False
        if parent_lease is not None and parent_lease.state == SandboxLeaseState.ACTIVE and parent_lease.sandbox_id:
            for handle in active_manager._run_handles.values():
                if handle.scope.scope_key == parent_scope_key and handle.compute.instance_id == parent_lease.sandbox_id:
                    active_compute = handle.compute
                    active_storage = handle.storage
                    break
            if active_compute is None:
                existing_contract = ProvisionedSandboxContract.from_dict(
                    parent_lease.provisioned_contract_json
                    if isinstance(parent_lease.provisioned_contract_json, Mapping)
                    else None
                )
                active_compute = await connect_backend_instance(
                    active_manager.backend,
                    parent_lease.sandbox_id,
                    provisioned_contract=existing_contract,
                )
                if active_compute is not None:
                    connected_fresh = True
                    active_storage = open_backend_storage(
                        active_manager.backend,
                        active_compute,
                        scope_key=parent_scope_key,
                        lock_registry=active_manager.path_lock_registry,
                    )

        if active_compute is not None and active_storage is not None:
            new_snapshot_key: str | None = None
            persisted = False
            try:
                existing_entries = await active_storage.list_entries("workspace")
                if len(existing_entries) > max_ws_files or sum(int(entry.byte_size) for entry in existing_entries) > max_ws_bytes:
                    raise WorkspaceQuotaExceededError("合并前父工作区文件数或容量已超出上限")

                parent_files: dict[str, bytes] = {}
                loaded_total_bytes = 0
                for entry in existing_entries:
                    clean_existing = normalize_workspace_relpath(entry.path, allow_root=False, strip_prefix=False)
                    raw_bytes = await active_storage.read_bytes(clean_existing, root="workspace", max_bytes=max_ws_bytes)
                    loaded_total_bytes += len(raw_bytes)
                    if loaded_total_bytes > max_ws_bytes:
                        raise WorkspaceQuotaExceededError("合并前父工作区容量超出上限")
                    parent_files[clean_existing] = raw_bytes

                planned_active: list[tuple[bool, str, str, CommittedDeliverableBlob, bytes, int | None]] = []
                detected_conflicts: list[str] = []
                for rel, blob, data in loaded_blobs:
                    parent_bytes = parent_files.get(rel)
                    if parent_bytes is not None:
                        if hashlib.sha256(parent_bytes).hexdigest() == blob.sha256:
                            planned_active.append((True, rel, rel, blob, data, len(parent_bytes)))
                        else:
                            detected_conflicts.append(rel)
                            conflict_rel = f"output/conflict-{safe_tag}/{rel}"
                            existing_conflict = parent_files.get(conflict_rel)
                            planned_active.append(
                                (
                                    False,
                                    rel,
                                    conflict_rel,
                                    blob,
                                    data,
                                    len(existing_conflict) if existing_conflict is not None else None,
                                )
                            )
                    else:
                        planned_active.append((True, rel, rel, blob, data, None))

                if detected_conflicts and conflict_policy == "reject":
                    raise WorkspaceOutputConflictError(
                        f"隔离子工作区提交检测到 {len(detected_conflicts)} 个写写冲突：{', '.join(detected_conflicts[:5])}",
                        conflict_paths=detected_conflicts,
                    )

                merged_files = dict(parent_files)
                committed_paths: list[str] = []
                conflict_pairs: list[tuple[str, str]] = []
                committed_art_ids: list[str] = []
                for is_clean, orig_rel, target_rel, blob, data, _prev_size in planned_active:
                    merged_files[target_rel] = data
                    committed_paths.append(target_rel)
                    committed_art_ids.append(blob.artifact_id)
                    if not is_clean:
                        conflict_pairs.append((orig_rel, target_rel))

                total_merged_bytes = sum(len(v) for v in merged_files.values())
                if len(merged_files) > max_ws_files or total_merged_bytes > max_ws_bytes:
                    raise WorkspaceQuotaExceededError("合并交付物后父工作区文件数或容量超出上限")

                short_circuit = await _check_intent_still_owned_before_live_write(
                    sessions,
                    tenant_id=parent_scope.tenant_id,
                    intent_id=intent_id,
                    expected_attempt_token=expected_attempt_token,
                )
                if short_circuit is not None:
                    return short_circuit

                tar_bytes = await asyncio.to_thread(build_safe_tar_gz, merged_files)
                new_snapshot_key = uuid4().hex
                new_snapshot_sha = hashlib.sha256(tar_bytes).hexdigest()
                manifest_sha = _compute_files_manifest_sha256(merged_files)
                await write_bytes_blob(
                    new_snapshot_key,
                    tar_bytes,
                    namespace=SANDBOX_BLOB_NAMESPACE,
                    settings=settings.artifact,
                )
                await verify_blob_integrity(
                    new_snapshot_key,
                    expected_sha256=new_snapshot_sha,
                    expected_size=len(tar_bytes),
                    namespace=SANDBOX_BLOB_NAMESPACE,
                    settings=settings.artifact,
                )

                for is_clean, orig_rel, target_rel, _blob, data, prev_size in planned_active:
                    if not (is_clean and prev_size is not None and orig_rel == target_rel):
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
                    hibernate_lease=False,
                )
                if persisted and old_snapshot_key and old_snapshot_key != new_snapshot_key:
                    with suppress(Exception):
                        await delete_blob(
                            old_snapshot_key,
                            namespace=SANDBOX_BLOB_NAMESPACE,
                            settings=settings.artifact,
                        )
                return commit_res
            finally:
                if new_snapshot_key and not persisted:
                    with suppress(Exception):
                        await delete_blob(
                            new_snapshot_key,
                            namespace=SANDBOX_BLOB_NAMESPACE,
                            settings=settings.artifact,
                        )
                if connected_fresh:
                    await release_backend_client(active_manager.backend, active_compute)

        # 分支 B：父无活跃计算容器（休眠快照或空工作区）-> 零冷启动直接合并写入父 S3 快照并单事务登记 HIBERNATED 租约与意图终态
        parent_files = {}
        if old_snapshot_key:
            snap_bytes = await read_blob(
                old_snapshot_key,
                namespace=SANDBOX_BLOB_NAMESPACE,
                expected_sha256=parent_lease.snapshot_sha256 if parent_lease is not None else None,
                max_bytes=max_ws_bytes,
                settings=settings.artifact,
            )
            parent_files = await asyncio.to_thread(extract_safe_tar_gz, snap_bytes)

        planned_snap: list[tuple[bool, str, str, CommittedDeliverableBlob, bytes]] = []
        detected_conflicts_snap: list[str] = []
        for rel, blob, data in loaded_blobs:
            existing_bytes = parent_files.get(rel)
            if existing_bytes is None:
                planned_snap.append((True, rel, rel, blob, data))
            elif hashlib.sha256(existing_bytes).hexdigest() == blob.sha256:
                planned_snap.append((True, rel, rel, blob, data))
            else:
                detected_conflicts_snap.append(rel)
                conflict_rel = f"output/conflict-{safe_tag}/{rel}"
                planned_snap.append((False, rel, conflict_rel, blob, data))

        if detected_conflicts_snap and conflict_policy == "reject":
            raise WorkspaceOutputConflictError(
                f"隔离子工作区提交检测到 {len(detected_conflicts_snap)} 个写写冲突：{', '.join(detected_conflicts_snap[:5])}",
                conflict_paths=detected_conflicts_snap,
            )

        merged_files = dict(parent_files)
        committed_paths_snap: list[str] = []
        conflict_pairs_snap: list[tuple[str, str]] = []
        committed_art_ids_snap: list[str] = []
        for is_clean, orig_rel, target_rel, blob, data in planned_snap:
            merged_files[target_rel] = data
            committed_paths_snap.append(target_rel)
            committed_art_ids_snap.append(blob.artifact_id)
            if not is_clean:
                conflict_pairs_snap.append((orig_rel, target_rel))

        total_merged_bytes = sum(len(v) for v in merged_files.values())
        if len(merged_files) > max_ws_files or total_merged_bytes > max_ws_bytes:
            raise WorkspaceQuotaExceededError("合并交付物后父工作区文件数或容量超出上限")

        tar_bytes = await asyncio.to_thread(build_safe_tar_gz, merged_files)
        new_snapshot_key = uuid4().hex
        new_snapshot_sha = hashlib.sha256(tar_bytes).hexdigest()
        manifest_sha = _compute_files_manifest_sha256(merged_files)
        await write_bytes_blob(
            new_snapshot_key,
            tar_bytes,
            namespace=SANDBOX_BLOB_NAMESPACE,
            settings=settings.artifact,
        )
        persisted = False
        try:
            await verify_blob_integrity(
                new_snapshot_key,
                expected_sha256=new_snapshot_sha,
                expected_size=len(tar_bytes),
                namespace=SANDBOX_BLOB_NAMESPACE,
                settings=settings.artifact,
            )
            persisted, commit_res = await _commit_no_volume_merge_atomically(
                sessions,
                child_run=child_run,
                parent_scope=parent_scope,
                active_manager=active_manager,
                intent_id=intent_id,
                expected_attempt_token=expected_attempt_token,
                declared_output_paths=declared_output_paths,
                committed_paths=committed_paths_snap,
                conflict_pairs=conflict_pairs_snap,
                skipped_paths=skipped_paths,
                committed_art_ids=committed_art_ids_snap,
                expected_workspace_version=actual_version,
                new_version=actual_version + 1,
                manifest_sha=manifest_sha,
                new_snapshot_key=new_snapshot_key,
                new_snapshot_sha=new_snapshot_sha,
                new_snapshot_bytes=len(tar_bytes),
                hibernate_lease=True,
            )
        finally:
            if not persisted:
                with suppress(Exception):
                    await delete_blob(
                        new_snapshot_key,
                        namespace=SANDBOX_BLOB_NAMESPACE,
                        settings=settings.artifact,
                    )

        if old_snapshot_key and old_snapshot_key != new_snapshot_key:
            with suppress(Exception):
                await delete_blob(
                    old_snapshot_key,
                    namespace=SANDBOX_BLOB_NAMESPACE,
                    settings=settings.artifact,
                )

        return commit_res

VirtualRoot = Literal["root", "workspace", "input", "skills"]
AuthorityLevel = Literal["operator", "user", "none"]
SkillAuthorityLoader = Callable[[AsyncSession, AgentRun], Awaitable[Mapping[str, AuthorityLevel]]]
_SKILL_AUTHORITY_LOADER: PluginSlot[SkillAuthorityLoader] = PluginSlot("sandbox.workspace.skill_authority_loader")


def register_skill_authority_loader(loader: SkillAuthorityLoader) -> None:
    _SKILL_AUTHORITY_LOADER.set(loader)


async def resolve_run_skill_path_authority(
    db: AsyncSession,
    run: AgentRun,
) -> dict[str, AuthorityLevel]:
    loader = _SKILL_AUTHORITY_LOADER.get()
    if loader is None:
        return {}
    return dict(await loader(db, run))


_ROOT_PREFIXES: tuple[tuple[str, VirtualRoot], ...] = (
    ("/workspace", "workspace"),
    ("/input", "input"),
    ("/skills", "skills"),
)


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
    with tempfile.NamedTemporaryFile(
        mode="wb",
        prefix="yp-ws-read-",
        suffix=suffix,
        delete=False,
    ) as tmp:
        return Path(tmp.name)


MERGE_INTENT_STATE_PENDING = "pending"
MERGE_INTENT_STATE_MERGING = "merging"
MERGE_INTENT_STATE_RETRYABLE = "retryable"
MERGE_INTENT_STATE_FAILED = "failed"
MERGE_INTENT_STATE_MERGED = "merged"
_MERGE_STALE_SECONDS = MERGE_STALE_SECONDS
_FROZEN_MANIFEST_SCHEMA_VERSION = 2
_FROZEN_DELIVERABLE_KIND = "expected_deliverable"
_FROZEN_MANIFEST_SENTINEL_KIND = "expected_manifest_frozen"


def _parse_declared_and_frozen_manifest(
    raw: Any,
) -> tuple[list[str], bool, tuple[FrozenExpectedDeliverable, ...]]:
    """Fail-closed 解析 WorkspaceMergeIntent.declared_output_paths（支持 v2 结构化字典、旧版 list[str] 与合法 v1 列表）。

    不变量：必须先逐条校验全部交付条目合法后才允许返回 frozen=True；任何结构或条目损坏均抛出 WorkspaceUnrecoverableError，
    严禁静默丢弃损坏条目并退化为空清单。
    """
    if raw is None:
        return [], False, ()

    if isinstance(raw, Mapping):
        schema_ver = raw.get("schema_version")
        if not isinstance(schema_ver, int) or isinstance(schema_ver, bool) or schema_ver != _FROZEN_MANIFEST_SCHEMA_VERSION:
            raise WorkspaceUnrecoverableError(
                f"冻结交付清单 schema_version 非法（期望 {_FROZEN_MANIFEST_SCHEMA_VERSION}，实际 {schema_ver!r}）"
            )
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
            if kind == _FROZEN_DELIVERABLE_KIND:
                if isinstance(item.get("byte_size"), bool):
                    raise WorkspaceUnrecoverableError(f"历史冻结交付清单第 {idx} 项字节数非法，拒绝静默忽略")
                parsed = FrozenExpectedDeliverable.from_dict(item)
                if parsed is None:
                    raise WorkspaceUnrecoverableError(f"历史冻结交付清单第 {idx} 项已损坏，拒绝静默忽略")
                by_path_v1[parsed.path] = parsed
                continue
            raise WorkspaceUnrecoverableError(f"历史冻结交付清单第 {idx} 项包含未知字典标记 {kind!r}，拒绝静默忽略")
        is_frozen = bool(saw_sentinel or by_path_v1)
        return declared_paths, is_frozen, tuple(by_path_v1[p] for p in sorted(by_path_v1))

    raise WorkspaceUnrecoverableError(f"冻结交付清单顶层类型非法：{type(raw).__name__}")


def _extract_declared_output_paths(raw: Any) -> list[str]:
    declared_paths, _, _ = _parse_declared_and_frozen_manifest(raw)
    return declared_paths


def _extract_expected_deliverables(raw: Any) -> tuple[bool, tuple[FrozenExpectedDeliverable, ...]]:
    """从 WorkspaceMergeIntent.declared_output_paths JSON 列 fail-closed 提取不可变冻结交付清单。"""
    _, is_frozen, deliverables = _parse_declared_and_frozen_manifest(raw)
    return is_frozen, deliverables


def extract_expected_deliverables_from_intent(intent: WorkspaceMergeIntent) -> tuple[FrozenExpectedDeliverable, ...]:
    """读取持久化在 WorkspaceMergeIntent 上的不可变预期交付清单。"""
    _, items = _extract_expected_deliverables(intent.declared_output_paths)
    return items


def _encode_declared_and_frozen_manifest(
    declared_paths: Sequence[str],
    *,
    existing_raw: Any = None,
    frozen_deliverables: Sequence[FrozenExpectedDeliverable] | None = None,
    mark_frozen: bool = False,
) -> dict[str, Any]:
    """将声明路径与不可变冻结交付清单编码为 v2 结构化字典（绝不覆盖已冻结非空清单）。"""
    existing_paths, already_frozen, existing_frozen = _parse_declared_and_frozen_manifest(existing_raw)
    cleaned_paths: list[str] = []
    seen_paths: set[str] = set()
    for p in (declared_paths if declared_paths else existing_paths):
        if isinstance(p, str) and p not in seen_paths:
            seen_paths.add(p)
            cleaned_paths.append(p)

    # 已冻结的非空清单严格不可变；仅当尚未冻结或此前为空冻结且传入新条目时才初始化
    if existing_frozen:
        effective_frozen: Sequence[FrozenExpectedDeliverable] = existing_frozen
        effective_mark_frozen = True
    elif frozen_deliverables is not None and len(frozen_deliverables) > 0:
        effective_frozen = tuple(sorted(frozen_deliverables, key=lambda d: (d.path, d.artifact_id)))
        effective_mark_frozen = True
    else:
        effective_frozen = ()
        effective_mark_frozen = bool(already_frozen or mark_frozen)

    return {
        "schema_version": _FROZEN_MANIFEST_SCHEMA_VERSION,
        "declared_paths": cleaned_paths,
        "frozen": effective_mark_frozen,
        "deliverables": [item.to_dict() for item in effective_frozen],
    }


async def _load_frozen_expected_deliverables_in_tx(
    db: AsyncSession,
    *,
    run_id: str,
    owner_id: int,
) -> list[FrozenExpectedDeliverable]:
    ready_map = await list_run_ready_deliverables_by_source(
        db,
        run_id=run_id,
        owner_id=owner_id,
    )
    artifact_ids = [str(item["artifact_id"]) for item in ready_map.values() if item.get("artifact_id")]
    artifacts_by_id = await load_owned_ready_artifacts_map(db, owner_id, artifact_ids)
    by_rel: dict[str, FrozenExpectedDeliverable] = {}
    for (source_path, sha256_hex), meta in ready_map.items():
        art_id = str(meta.get("artifact_id") or "")
        art = artifacts_by_id.get(art_id)
        if art is None or not art.storage_key or not art.sha256:
            continue
        try:
            clean_rel = normalize_workspace_relpath(source_path, allow_root=False, strip_prefix=True)
        except ValueError:
            continue
        byte_size = int(art.byte_size or 0)
        if byte_size <= 0:
            continue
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
    """核验实时 READY 交付物是否完整满足合并意图冻结的预期清单；任何过期、缺失或摘要失配立即 fail-closed。"""
    if not frozen_expected:
        return
    live_by_path = {blob.source_path: blob for blob in blobs}
    live_by_id = {blob.artifact_id: blob for blob in blobs}
    missing_items: list[dict[str, Any]] = []
    for exp in frozen_expected:
        live = live_by_path.get(exp.path)
        if live is None:
            by_id = live_by_id.get(exp.artifact_id)
            reason = "path_mismatch" if by_id is not None else "missing_or_expired"
            missing_items.append(
                {
                    "path": exp.path,
                    "artifact_id": exp.artifact_id,
                    "expected_sha256": exp.sha256,
                    "expected_byte_size": exp.byte_size,
                    "reason": reason,
                }
            )
            continue
        if live.artifact_id != exp.artifact_id:
            missing_items.append(
                {
                    "path": exp.path,
                    "artifact_id": exp.artifact_id,
                    "actual_artifact_id": live.artifact_id,
                    "expected_sha256": exp.sha256,
                    "expected_byte_size": exp.byte_size,
                    "reason": "artifact_id_mismatch",
                }
            )
        elif live.sha256 != exp.sha256:
            missing_items.append(
                {
                    "path": exp.path,
                    "artifact_id": exp.artifact_id,
                    "expected_sha256": exp.sha256,
                    "actual_sha256": live.sha256,
                    "expected_byte_size": exp.byte_size,
                    "reason": "sha256_mismatch",
                }
            )
        elif int(live.byte_size) != int(exp.byte_size):
            missing_items.append(
                {
                    "path": exp.path,
                    "artifact_id": exp.artifact_id,
                    "expected_sha256": exp.sha256,
                    "expected_byte_size": exp.byte_size,
                    "actual_byte_size": int(live.byte_size),
                    "reason": "byte_size_mismatch",
                }
            )
        elif not live.storage_key:
            missing_items.append(
                {
                    "path": exp.path,
                    "artifact_id": exp.artifact_id,
                    "expected_sha256": exp.sha256,
                    "expected_byte_size": exp.byte_size,
                    "reason": "missing_storage_key",
                }
            )
    if missing_items:
        summary = ", ".join(f"{item['path']}(artifact={item['artifact_id']},reason={item['reason']})" for item in missing_items[:5])
        raise WorkspaceDeliverableUnavailableError(
            f"子运行 {run_id} 预期交付物不可用或已过期，拒绝按空交付标记 merged：{summary}",
            missing_items=missing_items,
        )


def _canonical_merge_checkpoint_key(checkpoint_id: str | None) -> str:
    cleaned = (checkpoint_id or "").strip()
    return cleaned[:128] if cleaned else "__completed__"


def _intent_to_merge_metadata(intent: WorkspaceMergeIntent) -> dict[str, Any]:
    pub_status = normalize_public_merge_status(intent.state)
    raw_conflicts = intent.conflict_paths if isinstance(intent.conflict_paths, list) else []
    conflicts_seq = [
        (str(pair[0]), str(pair[1]))
        for pair in raw_conflicts
        if isinstance(pair, (list, tuple)) and len(pair) >= 2
    ]
    ts = intent.merged_at or intent.update_time or shanghai_now(naive=True)
    _, frozen_expected = _extract_expected_deliverables(intent.declared_output_paths)
    meta = build_isolated_merge_metadata(
        status=pub_status,
        parent_run_id=intent.parent_run_id,
        checkpoint_id=None if intent.checkpoint_id == "__completed__" else intent.checkpoint_id,
        lease_epoch=int(intent.child_lease_epoch or 0),
        merged_paths=[str(p) for p in (intent.merged_paths or ()) if isinstance(p, str)],
        conflict_paths=conflicts_seq,
        artifact_ids=[str(a) for a in (intent.artifact_ids or ()) if isinstance(a, str)],
        declared_output_paths=_extract_declared_output_paths(intent.declared_output_paths),
        expected_deliverables=[item.to_dict() for item in frozen_expected] if frozen_expected else None,
        parent_version=intent.result_parent_version,
        attempts=int(intent.attempts or 0),
        last_error=None if intent.state == MERGE_INTENT_STATE_MERGED else intent.last_error,
        updated_at=ts.isoformat(),
    )
    meta["state"] = intent.state
    meta["intent_id"] = intent.id
    meta["committed"] = bool(intent.committed)
    meta["parent_manifest_sha256"] = intent.result_parent_manifest_sha256
    return meta


def _intent_to_commit_result(intent: WorkspaceMergeIntent) -> IsolatedWorkspaceCommitResult:
    raw_conflicts = intent.conflict_paths if isinstance(intent.conflict_paths, list) else []
    conflicts_tuple = tuple(
        (str(pair[0]), str(pair[1]))
        for pair in raw_conflicts
        if isinstance(pair, (list, tuple)) and len(pair) >= 2
    )
    return IsolatedWorkspaceCommitResult(
        run_id=intent.child_run_id,
        parent_run_id=intent.parent_run_id,
        committed_paths=tuple(str(p) for p in (intent.merged_paths or ()) if isinstance(p, str)),
        conflict_paths=conflicts_tuple,
        skipped_paths=tuple(str(p) for p in (intent.skipped_paths or ()) if isinstance(p, str)),
        parent_version=intent.result_parent_version,
        parent_manifest_sha256=intent.result_parent_manifest_sha256,
        committed=bool(intent.committed),
        artifact_ids=tuple(str(a) for a in (intent.artifact_ids or ()) if isinstance(a, str)),
        merge_status="merged" if intent.state == MERGE_INTENT_STATE_MERGED else normalize_public_merge_status(intent.state),
        last_error=None if intent.state == MERGE_INTENT_STATE_MERGED else intent.last_error,
    )


async def _sync_delivery_event_merge_projection_in_tx(
    db: AsyncSession,
    run_id: str,
    payload: Mapping[str, Any],
) -> None:
    """单向将 WorkspaceMergeIntent 权威状态同步投影至 DELIVERY_COMPLETED 事件 details（仅供审计与事件流读取）。"""
    ev = await db.scalar(
        select(AgentRunEvent)
        .where(
            AgentRunEvent.run_id == run_id,
            AgentRunEvent.event_type == RunEventType.DELIVERY_COMPLETED,
            AgentRunEvent.is_deleted == 0,
        )
        .order_by(AgentRunEvent.sequence.desc())
        .limit(1)
        .with_for_update()
    )
    if ev is None:
        return
    prev_details = dict(ev.details) if isinstance(ev.details, Mapping) else {"version": 1}
    ev.details = {**prev_details, "isolated_workspace_merge": dict(payload)}
    await db.flush()


async def ensure_workspace_merge_intent_in_tx(
    db: AsyncSession,
    child_run: AgentRun,
    *,
    declared_output_paths: Sequence[str] = (),
    now: datetime | None = None,
) -> dict[str, Any] | None:
    """在子运行完成提交同一数据库事务内幂等创建待执行合并意图（WorkspaceMergeIntent 唯一建账入口）。"""
    if (
        child_run.parent_run_id is None
        or child_run.workspace_mode != AgentWorkspaceMode.ISOLATED.value
        or child_run.space_id is not None
    ):
        return None
    ckpt_key = _canonical_merge_checkpoint_key(child_run.checkpoint_id)
    existing = await db.scalar(
        select(WorkspaceMergeIntent)
        .where(
            WorkspaceMergeIntent.child_run_id == child_run.id,
            WorkspaceMergeIntent.checkpoint_id == ckpt_key,
            WorkspaceMergeIntent.is_deleted == 0,
        )
        .with_for_update()
    )
    if existing is None and ckpt_key != "__completed__":
        placeholder = await db.scalar(
            select(WorkspaceMergeIntent)
            .where(
                WorkspaceMergeIntent.child_run_id == child_run.id,
                WorkspaceMergeIntent.checkpoint_id == "__completed__",
                WorkspaceMergeIntent.is_deleted == 0,
            )
            .with_for_update()
        )
        if placeholder is not None:
            placeholder.checkpoint_id = ckpt_key
            await db.flush()
            existing = placeholder
    frozen_deliverables = await _load_frozen_expected_deliverables_in_tx(
        db,
        run_id=child_run.id,
        owner_id=int(child_run.owner_id),
    )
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
    effective_declared_paths = (
        [str(p) for p in declared_output_paths if isinstance(p, str)]
        if declared_output_paths
        else [d.path for d in frozen_deliverables]
    )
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
        declared_output_paths=_encode_declared_and_frozen_manifest(
            effective_declared_paths,
            frozen_deliverables=frozen_deliverables,
            mark_frozen=True,
        ),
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


async def read_isolated_workspace_merge_state(
    db: AsyncSession,
    run_id: str,
    *,
    checkpoint_id: str | None = None,
) -> dict[str, Any] | None:
    """从权威账本 WorkspaceMergeIntent 读取隔离子运行合并状态（旧历史记录只读回退 DELIVERY_COMPLETED 事件）。"""
    conds: list[Any] = [
        WorkspaceMergeIntent.child_run_id == run_id,
        WorkspaceMergeIntent.is_deleted == 0,
    ]
    if checkpoint_id is not None:
        conds.append(WorkspaceMergeIntent.checkpoint_id == _canonical_merge_checkpoint_key(checkpoint_id))
    intent = await db.scalar(
        select(WorkspaceMergeIntent)
        .where(*conds)
        .order_by(WorkspaceMergeIntent.create_time.desc(), WorkspaceMergeIntent.id.desc())
        .limit(1)
    )
    if intent is not None:
        return _intent_to_merge_metadata(intent)

    ev = await db.scalar(
        select(AgentRunEvent)
        .where(
            AgentRunEvent.run_id == run_id,
            AgentRunEvent.event_type == RunEventType.DELIVERY_COMPLETED,
            AgentRunEvent.is_deleted == 0,
        )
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
    """隔离子工作区合并状态机唯一写入入口（终态 merged 统一收敛至 lifecycle.commit_workspace_merge_outcome_in_tx）。

    业务不变量：
    - `MERGED` 为严格不可逆终态，任何迟到的 `pending` / `retryable` / `pending_retry` / `merging` 回执均拒绝覆盖并返回已有 `MERGED` 结果；
    - 当传入 `expected_attempt_token` 时，仅当记录仍处于 `MERGING` 且令牌精确匹配当前持有者时才允许写回成功或失败。
    """
    target_internal_state = (
        MERGE_INTENT_STATE_MERGED
        if status == "merged"
        else (
            MERGE_INTENT_STATE_MERGING
            if status == "merging"
            else (
                MERGE_INTENT_STATE_FAILED
                if status == "failed"
                else (
                    MERGE_INTENT_STATE_RETRYABLE
                    if status in ("retryable", "pending_retry")
                    else MERGE_INTENT_STATE_PENDING
                )
            )
        )
    )

    async def _do_update() -> dict[str, Any] | None:
        async with sessions.begin() as db:
            now = shanghai_now(naive=True)
            child = await db.get(AgentRun, run_id)
            eff_ckpt_raw = checkpoint_id if checkpoint_id is not None else (child.checkpoint_id if child is not None else None)
            ckpt_key = _canonical_merge_checkpoint_key(eff_ckpt_raw)
            intent: WorkspaceMergeIntent | None = None
            cleaned_intent_id = (intent_id or "").strip()
            if cleaned_intent_id:
                intent = await db.scalar(
                    select(WorkspaceMergeIntent)
                    .where(
                        WorkspaceMergeIntent.id == cleaned_intent_id,
                        WorkspaceMergeIntent.is_deleted == 0,
                    )
                    .with_for_update()
                )
            if intent is None:
                intent = await db.scalar(
                    select(WorkspaceMergeIntent)
                    .where(
                        WorkspaceMergeIntent.child_run_id == run_id,
                        WorkspaceMergeIntent.checkpoint_id == ckpt_key,
                        WorkspaceMergeIntent.is_deleted == 0,
                    )
                    .with_for_update()
                )
            if intent is None and ckpt_key != "__completed__":
                placeholder = await db.scalar(
                    select(WorkspaceMergeIntent)
                    .where(
                        WorkspaceMergeIntent.child_run_id == run_id,
                        WorkspaceMergeIntent.checkpoint_id == "__completed__",
                        WorkspaceMergeIntent.is_deleted == 0,
                    )
                    .with_for_update()
                )
                if placeholder is not None:
                    placeholder.checkpoint_id = ckpt_key
                    await db.flush()
                    intent = placeholder
            if intent is None and child is not None and child.state == RunState.COMPLETED:
                await ensure_workspace_merge_intent_in_tx(
                    db,
                    child,
                    declared_output_paths=declared_output_paths,
                    now=now,
                )
                intent = await db.scalar(
                    select(WorkspaceMergeIntent)
                    .where(
                        WorkspaceMergeIntent.child_run_id == run_id,
                        WorkspaceMergeIntent.checkpoint_id == ckpt_key,
                        WorkspaceMergeIntent.is_deleted == 0,
                    )
                    .with_for_update()
                )
            if intent is None:
                return None

            if target_internal_state == MERGE_INTENT_STATE_MERGED:
                encoded_declared = (
                    _encode_declared_and_frozen_manifest(
                        declared_output_paths,
                        existing_raw=intent.declared_output_paths,
                    )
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
                final_intent = committed_intent or intent
                payload = _intent_to_merge_metadata(final_intent)
                await _sync_delivery_event_merge_projection_in_tx(db, run_id, payload)
                return payload

            # 终态守卫：MERGED 一旦达成永不倒退、永不被迟到失败或重复重放覆盖
            if intent.state == MERGE_INTENT_STATE_MERGED:
                payload = _intent_to_merge_metadata(intent)
                await _sync_delivery_event_merge_projection_in_tx(db, run_id, payload)
                return payload

            # 尝试令牌围栏：非当前活跃合并持有者的迟到失败/结果直接静默忽略
            if expected_attempt_token is not None:
                if intent.state != MERGE_INTENT_STATE_MERGING or intent.merge_attempt_token != expected_attempt_token:
                    return _intent_to_merge_metadata(intent)
            elif target_internal_state in (MERGE_INTENT_STATE_RETRYABLE, MERGE_INTENT_STATE_FAILED) and intent.state == MERGE_INTENT_STATE_MERGING:
                # 另有活跃合并尝试正在执行且调用方未持其 attempt_token 时，不越权打断在途 MERGING
                stale_cutoff = now - timedelta(seconds=_MERGE_STALE_SECONDS)
                if intent.merging_started_at is not None and intent.merging_started_at > stale_cutoff:
                    return _intent_to_merge_metadata(intent)

            if parent_run_id is not None:
                intent.parent_run_id = str(parent_run_id)
            if lease_epoch is not None:
                intent.child_lease_epoch = int(lease_epoch)
            if declared_output_paths:
                intent.declared_output_paths = _encode_declared_and_frozen_manifest(
                    declared_output_paths,
                    existing_raw=intent.declared_output_paths,
                )
            if increment_attempts:
                intent.attempts = max(0, int(intent.attempts or 0)) + 1

            if target_internal_state == MERGE_INTENT_STATE_FAILED:
                intent.state = MERGE_INTENT_STATE_FAILED
                intent.merge_attempt_token = None
                intent.merging_started_at = None
                intent.next_retry_at = None
                intent.committed = False
                intent.last_error = str(last_error)[:500] if last_error else "isolated_workspace_deliverable_unavailable"
            elif target_internal_state == MERGE_INTENT_STATE_RETRYABLE:
                intent.state = MERGE_INTENT_STATE_RETRYABLE
                intent.merge_attempt_token = None
                intent.merging_started_at = None
                backoff_s = min(60.0, float(2 ** min(5, max(0, int(intent.attempts or 1) - 1))))
                intent.next_retry_at = now + timedelta(seconds=backoff_s)
                intent.last_error = str(last_error)[:500] if last_error else "isolated_workspace_merge_failed"
            elif target_internal_state == MERGE_INTENT_STATE_PENDING:
                if intent.state not in (MERGE_INTENT_STATE_RETRYABLE, MERGE_INTENT_STATE_FAILED):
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
    """将可重试的后置父目录合并失败受控标记为 retryable（若终态已达 MERGED 或令牌失配则拒绝覆盖）。"""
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
    """将预期 READY 交付物缺失/过期/篡改等不可自动恢复失败受控标记为 failed（保留诊断，严禁误标 merged）。"""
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
    """按异常类型分流合并失败状态：预期 READY 交付物不可用/过期/篡改归入 failed，瞬时存储/卷异常归入 retryable。"""
    if isinstance(exc, WorkspaceDeliverableUnavailableError):
        return "failed"
    return "retryable"


async def load_committed_run_deliverable_blobs(
    db: AsyncSession,
    *,
    run_id: str,
    owner_id: int,
    declared_output_paths: Sequence[str] = (),
) -> tuple[list[CommittedDeliverableBlob], list[str]]:
    """从数据库加载子运行已提交的不可变 READY 交付物清单（唯一真相源，绝不回读可变磁盘）。"""
    ready_map = await list_run_ready_deliverables_by_source(
        db,
        run_id=run_id,
        owner_id=owner_id,
    )
    artifact_ids = [str(item["artifact_id"]) for item in ready_map.values() if item.get("artifact_id")]
    artifacts_by_id = await load_owned_ready_artifacts_map(db, owner_id, artifact_ids)

    by_rel: dict[str, CommittedDeliverableBlob] = {}
    for (source_path, sha256_hex), meta in ready_map.items():
        art_id = str(meta.get("artifact_id") or "")
        art = artifacts_by_id.get(art_id)
        if art is None or not art.storage_key or not art.sha256:
            raise BlobIntegrityError(
                f"子运行交付物元数据不可用或缺失存储指针（run_id={run_id}, artifact_id={art_id or 'unknown'}, path={source_path}）"
            )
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

    ordered_blobs = [by_rel[rel] for rel in sorted(by_rel)]
    return ordered_blobs, sorted(set(skipped))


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
    """隔离子工作区唯一受控终态提交入口：严格从已提交 READY Artifact 不可变对象流式核验并合入直接父工作区。

    - 绝不读取可变子工作区磁盘正文（即使暂存后磁盘被覆写或删除，父工作区仍接收经 `artifact.sha256` 校验的不可变字节）。
    - 任何 RUNNING、CANCEL_REQUESTED、CANCELLED、FAILED、检查点不匹配或失权 Attempt 均拒绝提交且零污染。
    - 合并成功落盘 `isolated_workspace_merge.status="merged"`；异常时落盘 `status="pending_retry"` + `last_error` 后重抛。
    """
    active = settings if settings is not None else AppSettings()

    async def _preflight_load() -> tuple[
        AgentRun | None,
        AgentRun | None,
        SandboxScope | None,
        SandboxScope | None,
        list[CommittedDeliverableBlob],
        list[str],
        tuple[FrozenExpectedDeliverable, ...],
        IsolatedWorkspaceCommitResult | None,
    ]:
        async with sessions() as db:
            now = shanghai_now(naive=True)
            child = await db.get(AgentRun, run_id)
            if child is None or child.is_deleted != 0:
                return None, None, None, None, [], [], (), None
            if (
                child.parent_run_id is None
                or child.workspace_mode != AgentWorkspaceMode.ISOLATED.value
                or child.space_id is not None
            ):
                return child, None, None, None, [], [], (), None
            parent = await db.get(AgentRun, child.parent_run_id)
            if parent is None or parent.is_deleted != 0 or int(child.tenant_id) != int(parent.tenant_id):
                return child, None, None, None, [], [], (), None
            c_scope = await resolve_sandbox_scope_from_db(db, child)
            p_scope = await resolve_sandbox_scope_from_db(db, parent)
            blobs, skipped = await load_committed_run_deliverable_blobs(
                db,
                run_id=child.id,
                owner_id=child.owner_id,
                declared_output_paths=declared_output_paths,
            )
            if child.state != RunState.COMPLETED:
                return child, parent, c_scope, p_scope, blobs, skipped, (), None
            if expected_checkpoint_id is not None and child.checkpoint_id != expected_checkpoint_id:
                return child, parent, c_scope, p_scope, blobs, skipped, (), None
            eff_epoch = expected_lease_epoch
            if attempt is not None:
                if (
                    attempt.run_id != child.id
                    or attempt.tenant_id != int(child.tenant_id)
                    or int(child.lease_epoch or 0) != attempt.epoch
                ):
                    return child, parent, c_scope, p_scope, blobs, skipped, (), None
                eff_epoch = attempt.epoch
            elif eff_epoch is not None and int(child.lease_epoch or 0) != int(eff_epoch):
                return child, parent, c_scope, p_scope, blobs, skipped, (), None

            ckpt_key = _canonical_merge_checkpoint_key(child.checkpoint_id)
            intent = await db.scalar(
                select(WorkspaceMergeIntent)
                .where(
                    WorkspaceMergeIntent.child_run_id == child.id,
                    WorkspaceMergeIntent.checkpoint_id == ckpt_key,
                    WorkspaceMergeIntent.is_deleted == 0,
                )
                .limit(1)
            )
            frozen_expected: tuple[FrozenExpectedDeliverable, ...] = ()
            if intent is not None:
                _, frozen_expected = _extract_expected_deliverables(intent.declared_output_paths)
                if intent.state == MERGE_INTENT_STATE_MERGED:
                    return child, parent, c_scope, p_scope, blobs, skipped, frozen_expected, _intent_to_commit_result(intent)
                stale_cutoff = now - timedelta(seconds=_MERGE_STALE_SECONDS)
                if (
                    intent.state == MERGE_INTENT_STATE_MERGING
                    and intent.merging_started_at is not None
                    and intent.merging_started_at > stale_cutoff
                ):
                    return (
                        child,
                        parent,
                        c_scope,
                        p_scope,
                        blobs,
                        skipped,
                        frozen_expected,
                        IsolatedWorkspaceCommitResult(
                            run_id=child.id,
                            parent_run_id=child.parent_run_id,
                            committed_paths=(),
                            skipped_paths=tuple(skipped),
                            committed=False,
                            merge_status="merging",
                        ),
                    )
            return child, parent, c_scope, p_scope, blobs, skipped, frozen_expected, None

    if get_tenant_scope().mode == TenantScopeMode.UNSET:
        with system_cross_tenant_scope("sandbox_commit_isolated_deliverables"):
            child_run, parent_run, scope, parent_scope, blobs, skipped_paths, frozen_expected, short_circuit = await _preflight_load()
    else:
        child_run, parent_run, scope, parent_scope, blobs, skipped_paths, frozen_expected, short_circuit = await _preflight_load()

    if short_circuit is not None:
        return short_circuit

    if (
        child_run is None
        or child_run.parent_run_id is None
        or child_run.workspace_mode != AgentWorkspaceMode.ISOLATED.value
        or child_run.space_id is not None
    ):
        return None

    if parent_run is None or scope is None or parent_scope is None:
        return IsolatedWorkspaceCommitResult(
            run_id=run_id,
            parent_run_id=child_run.parent_run_id,
            committed_paths=(),
            skipped_paths=tuple(skipped_paths),
            committed=False,
        )

    if child_run.state != RunState.COMPLETED:
        return IsolatedWorkspaceCommitResult(
            run_id=run_id,
            parent_run_id=child_run.parent_run_id,
            committed_paths=(),
            skipped_paths=tuple(skipped_paths),
            committed=False,
        )
    if expected_checkpoint_id is not None and child_run.checkpoint_id != expected_checkpoint_id:
        return IsolatedWorkspaceCommitResult(
            run_id=run_id,
            parent_run_id=child_run.parent_run_id,
            committed_paths=(),
            skipped_paths=tuple(skipped_paths),
            committed=False,
        )
    effective_lease_epoch: int | None = expected_lease_epoch
    if attempt is not None:
        if (
            attempt.run_id != child_run.id
            or attempt.tenant_id != int(child_run.tenant_id)
            or int(child_run.lease_epoch or 0) != attempt.epoch
        ):
            return IsolatedWorkspaceCommitResult(
                run_id=run_id,
                parent_run_id=child_run.parent_run_id,
                committed_paths=(),
                skipped_paths=tuple(skipped_paths),
                committed=False,
            )
        effective_lease_epoch = attempt.epoch
    elif effective_lease_epoch is not None and int(child_run.lease_epoch or 0) != int(effective_lease_epoch):
        return IsolatedWorkspaceCommitResult(
            run_id=child_run.id,
            parent_run_id=child_run.parent_run_id,
            committed_paths=(),
            skipped_paths=tuple(skipped_paths),
            committed=False,
        )

    target_parent_scope_key: str | None = None
    effective_parent_scope: SandboxScope | None = None
    active_manager: SandboxSessionManager | None = None
    parent_dir: Path | None = None
    child_dir: Path | None = None
    parent_ledger_version: int | None = None
    parent_ledger_manifest: str | None = None

    if blobs or frozen_expected:
        target_parent_scope_key = scope.parent_scope_key or parent_scope.readonly_source_scope_key or parent_scope.scope_key
        if not target_parent_scope_key or target_parent_scope_key == scope.scope_key:
            return IsolatedWorkspaceCommitResult(
                run_id=child_run.id,
                parent_run_id=child_run.parent_run_id,
                committed_paths=(),
                skipped_paths=tuple(skipped_paths),
                committed=False,
            )

        active_manager = (
            manager
            if manager is not None
            else SandboxSessionManager(
                backend=get_shared_sandbox_backend(active),
                settings=active,
                owns_backend=False,
            )
        )
        resolver = getattr(active_manager.backend, "resolve_workspace_host_dir", None)
        parent_dir_raw = resolver(target_parent_scope_key) if callable(resolver) else None
        child_dir_raw = resolver(scope.scope_key) if callable(resolver) else None
        parent_dir = parent_dir_raw if isinstance(parent_dir_raw, Path) else None
        child_dir = child_dir_raw if isinstance(child_dir_raw, Path) else None
        effective_parent_scope = (
            replace(parent_scope, scope_key=target_parent_scope_key, workspace_readonly=False)
            if (parent_scope.scope_key != target_parent_scope_key or parent_scope.workspace_readonly)
            else parent_scope
        )
        # 持久卷模式：在将 WorkspaceMergeIntent 推进为 MERGING 以及任何 staging mkdir 之前，先严格核验父持久卷可恢复性并前滚未结清 WAL
        if parent_dir is not None:
            try:
                with tenant_scope(effective_parent_scope.tenant_id):
                    await active_manager.verify_persistent_volume_recoverable(
                        sessions,
                        effective_parent_scope,
                        allow_snapshot_restore=False,
                    )
                    async with sessions() as db:
                        p_lease = await db.scalar(
                            select(SandboxLease).where(SandboxLease.scope_key == target_parent_scope_key)
                        )
                        if p_lease is not None and p_lease.state == SandboxLeaseState.HIBERNATED:
                            parent_ledger_version = int(p_lease.workspace_version or 0)
                            parent_ledger_manifest = p_lease.workspace_manifest_sha256
            except Exception as exc:
                with suppress(Exception):
                    await mark_isolated_workspace_merge_pending_retry(
                        sessions,
                        child_run.id,
                        parent_run_id=child_run.parent_run_id,
                        checkpoint_id=child_run.checkpoint_id,
                        lease_epoch=int(child_run.lease_epoch or 0),
                        declared_output_paths=declared_output_paths or [b.source_path for b in blobs] or [d.path for d in frozen_expected],
                        error=exc,
                        expected_attempt_token=None,
                    )
                raise

            # 若父磁盘已存在回执（或刚由未结清 WAL 前滚落盘），即使此后产物过期/S3 离线也直接幂等收敛至 merged
            disk_receipt = await asyncio.to_thread(
                lookup_applied_merge_receipt_sync,
                parent_dir,
                run_id=child_run.id,
                parent_run_id=child_run.parent_run_id,
                checkpoint_id=child_run.checkpoint_id,
                skipped_paths=skipped_paths,
                artifact_ids=[b.artifact_id for b in blobs] or [d.artifact_id for d in frozen_expected],
                committed_ver=int(parent_ledger_version or 0),
                recorded_manifest=parent_ledger_manifest,
            )
            if disk_receipt is not None:
                disk_node_id: str | None = None
                if disk_receipt.committed:
                    commit_res = await asyncio.to_thread(read_workspace_commit_snapshot_sync, parent_dir)
                    disk_node_id = commit_res.node_id
                    with tenant_scope(effective_parent_scope.tenant_id):
                        await active_manager.ensure_storage_lease(sessions, effective_parent_scope, commit_result=commit_res)
                await persist_isolated_workspace_merge_state(
                    sessions,
                    child_run.id,
                    status="merged",
                    scope_key=target_parent_scope_key,
                    parent_run_id=child_run.parent_run_id,
                    checkpoint_id=child_run.checkpoint_id,
                    lease_epoch=int(child_run.lease_epoch or 0),
                    merged_paths=disk_receipt.committed_paths,
                    conflict_paths=disk_receipt.conflict_paths,
                    skipped_paths=disk_receipt.skipped_paths,
                    artifact_ids=disk_receipt.artifact_ids,
                    declared_output_paths=declared_output_paths or [d.path for d in frozen_expected] or [b.source_path for b in blobs],
                    parent_version=disk_receipt.parent_version,
                    parent_manifest_sha256=disk_receipt.parent_manifest_sha256,
                    node_id=disk_node_id,
                    create_lease_scope=effective_parent_scope if disk_receipt.committed else None,
                    lease_provider=active_manager.backend.backend_name if disk_receipt.committed else None,
                    committed=disk_receipt.committed,
                    increment_attempts=False,
                    expected_attempt_token=None,
                )
                return disk_receipt

    # 冻结清单核验：若预期必需的 READY Artifact 已过期、缺失或摘要失配，严禁当作空交付标为 merged
    if frozen_expected:
        try:
            _validate_live_blobs_against_frozen_manifest(
                run_id=child_run.id,
                blobs=blobs,
                frozen_expected=frozen_expected,
            )
        except WorkspaceDeliverableUnavailableError as exc:
            with suppress(Exception):
                await mark_isolated_workspace_merge_failed(
                    sessions,
                    child_run.id,
                    parent_run_id=child_run.parent_run_id,
                    checkpoint_id=child_run.checkpoint_id,
                    lease_epoch=int(child_run.lease_epoch or 0),
                    declared_output_paths=declared_output_paths or [d.path for d in frozen_expected],
                    error=exc,
                    expected_attempt_token=None,
                )
            raise

    async def _claim_intent_for_merge() -> tuple[
        IsolatedWorkspaceCommitResult | None,
        str | None,
        tuple[FrozenExpectedDeliverable, ...],
        str | None,
    ]:
        async with sessions.begin() as db:
            now = shanghai_now(naive=True)
            child = await db.get(AgentRun, child_run.id)
            if child is None or child.is_deleted != 0 or child.state != RunState.COMPLETED:
                return (
                    IsolatedWorkspaceCommitResult(
                        run_id=child_run.id,
                        parent_run_id=child_run.parent_run_id,
                        committed_paths=(),
                        skipped_paths=tuple(skipped_paths),
                        committed=False,
                    ),
                    None,
                    (),
                    None,
                )
            ckpt_key = _canonical_merge_checkpoint_key(child.checkpoint_id)
            await ensure_workspace_merge_intent_in_tx(
                db,
                child,
                declared_output_paths=declared_output_paths or [b.source_path for b in blobs],
                now=now,
            )
            intent = await db.scalar(
                select(WorkspaceMergeIntent)
                .where(
                    WorkspaceMergeIntent.child_run_id == child.id,
                    WorkspaceMergeIntent.checkpoint_id == ckpt_key,
                    WorkspaceMergeIntent.is_deleted == 0,
                )
                .with_for_update()
            )
            if intent is None:
                return None, None, (), None
            _, claimed_frozen = _extract_expected_deliverables(intent.declared_output_paths)
            # 终态幂等短路：相同业务提交身份已达 MERGED 时直接返回持久化结果，零重复写盘、零递增版本
            if intent.state == MERGE_INTENT_STATE_MERGED:
                return _intent_to_commit_result(intent), None, claimed_frozen, intent.id
            stale_cutoff = now - timedelta(seconds=_MERGE_STALE_SECONDS)
            if (
                intent.state == MERGE_INTENT_STATE_MERGING
                and intent.merging_started_at is not None
                and intent.merging_started_at > stale_cutoff
            ):
                return (
                    IsolatedWorkspaceCommitResult(
                        run_id=child.id,
                        parent_run_id=child.parent_run_id,
                        committed_paths=(),
                        skipped_paths=tuple(skipped_paths),
                        committed=False,
                        merge_status="merging",
                    ),
                    None,
                    claimed_frozen,
                    intent.id,
                )
            claim_token = str(uuid4())
            intent.state = MERGE_INTENT_STATE_MERGING
            intent.merge_attempt_token = claim_token
            intent.merging_started_at = now
            intent.attempts = max(0, int(intent.attempts or 0)) + 1
            if declared_output_paths:
                intent.declared_output_paths = _encode_declared_and_frozen_manifest(
                    declared_output_paths,
                    existing_raw=intent.declared_output_paths,
                )
            intent.version = max(1, int(intent.version or 1)) + 1
            intent.update_time = now
            await db.flush()
            return None, claim_token, claimed_frozen, intent.id

    if get_tenant_scope().mode == TenantScopeMode.UNSET:
        with system_cross_tenant_scope("sandbox_commit_isolated_deliverables"):
            claimed_short_circuit, attempt_token, claimed_frozen, claimed_intent_id = await _claim_intent_for_merge()
    else:
        claimed_short_circuit, attempt_token, claimed_frozen, claimed_intent_id = await _claim_intent_for_merge()

    if claimed_short_circuit is not None:
        return claimed_short_circuit

    effective_frozen = claimed_frozen or frozen_expected
    if effective_frozen:
        try:
            _validate_live_blobs_against_frozen_manifest(
                run_id=child_run.id,
                blobs=blobs,
                frozen_expected=effective_frozen,
            )
        except WorkspaceDeliverableUnavailableError as exc:
            with suppress(Exception):
                await mark_isolated_workspace_merge_failed(
                    sessions,
                    child_run.id,
                    parent_run_id=child_run.parent_run_id,
                    checkpoint_id=child_run.checkpoint_id,
                    lease_epoch=int(child_run.lease_epoch or 0),
                    declared_output_paths=declared_output_paths or [d.path for d in effective_frozen],
                    error=exc,
                    expected_attempt_token=attempt_token,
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
            merged_paths=(),
            conflict_paths=(),
            skipped_paths=skipped_paths,
            artifact_ids=(),
            declared_output_paths=declared_output_paths,
            committed=False,
            increment_attempts=False,
            expected_attempt_token=attempt_token,
        )
        return IsolatedWorkspaceCommitResult(
            run_id=child_run.id,
            parent_run_id=child_run.parent_run_id,
            committed_paths=(),
            skipped_paths=tuple(skipped_paths),
            committed=False,
            artifact_ids=(),
            merge_status="merged",
        )

    assert target_parent_scope_key is not None
    assert effective_parent_scope is not None
    assert active_manager is not None

    try:
        commit_node_id: str | None = None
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
                intent_id=claimed_intent_id,
                checkpoint_id=child_run.checkpoint_id,
                merge_attempt_token=attempt_token,
                conflict_policy=conflict_policy,
                expected_parent_base_version=expected_parent_base_version,
                expected_parent_ledger_version=parent_ledger_version,
                expected_parent_manifest_sha256=parent_ledger_manifest,
                max_workspace_bytes=active.code_sandbox.workspace_max_bytes,
                max_workspace_files=active.code_sandbox.workspace_max_files,
                artifact_settings=active.artifact,
            )
            if result.committed:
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
                create_lease_scope=effective_parent_scope if result.committed else None,
                lease_provider=active_manager.backend.backend_name if result.committed else None,
                committed=result.committed,
                increment_attempts=False,
                expected_attempt_token=attempt_token,
            )
            return result
        else:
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
        failure_status = _classify_merge_failure_status(exc)
        with suppress(Exception):
            if failure_status == "failed":
                await mark_isolated_workspace_merge_failed(
                    sessions,
                    child_run.id,
                    parent_run_id=child_run.parent_run_id,
                    checkpoint_id=child_run.checkpoint_id,
                    lease_epoch=int(child_run.lease_epoch or 0),
                    declared_output_paths=declared_output_paths or [b.source_path for b in blobs],
                    error=exc,
                    expected_attempt_token=attempt_token,
                )
            else:
                await mark_isolated_workspace_merge_pending_retry(
                    sessions,
                    child_run.id,
                    parent_run_id=child_run.parent_run_id,
                    checkpoint_id=child_run.checkpoint_id,
                    lease_epoch=int(child_run.lease_epoch or 0),
                    declared_output_paths=declared_output_paths or [b.source_path for b in blobs],
                    error=exc,
                    expected_attempt_token=attempt_token,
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
    """基于 WorkspaceMergeIntent 部分索引直接查询未完成合并集合（复杂度 O(U)，与历史已完成子任务总数无关）。"""
    active_states = (
        (MERGE_INTENT_STATE_PENDING, MERGE_INTENT_STATE_RETRYABLE, MERGE_INTENT_STATE_MERGING)
        if include_pending
        else (MERGE_INTENT_STATE_RETRYABLE, MERGE_INTENT_STATE_MERGING)
    )

    async def _find_candidates() -> list[tuple[str, str | None, str | None, int, list[str]]]:
        async with sessions() as db:
            now = shanghai_now(naive=True)
            stale_cutoff = now - timedelta(seconds=_MERGE_STALE_SECONDS)
            eff_parent_run_id = parent_run_id or (parent_run.id if parent_run is not None else None)
            eff_session_id = session_id
            effective_target_scope_key = parent_scope_key

            if parent_run is not None and effective_target_scope_key is None:
                resolved_parent_scope = await resolve_sandbox_scope_from_db(db, parent_run)
                effective_target_scope_key = (
                    resolved_parent_scope.readonly_source_scope_key or resolved_parent_scope.scope_key
                )
                uses_session_persistent_ws = bool(
                    parent_run.session_id is not None
                    and parent_run.space_id is None
                    and (
                        parent_run.parent_run_id is None
                        or parent_run.workspace_mode != AgentWorkspaceMode.ISOLATED.value
                    )
                )
                if eff_session_id is None and uses_session_persistent_ws:
                    eff_session_id = parent_run.session_id

            state_cond = or_(
                WorkspaceMergeIntent.state.in_(
                    (MERGE_INTENT_STATE_PENDING, MERGE_INTENT_STATE_RETRYABLE)
                    if include_pending
                    else (MERGE_INTENT_STATE_RETRYABLE,)
                ),
                and_(
                    WorkspaceMergeIntent.state == MERGE_INTENT_STATE_MERGING,
                    or_(
                        WorkspaceMergeIntent.merging_started_at.is_(None),
                        WorkspaceMergeIntent.merging_started_at <= stale_cutoff,
                    ),
                ),
            )
            conds: list[Any] = [
                WorkspaceMergeIntent.is_deleted == 0,
                WorkspaceMergeIntent.state.in_(active_states),
                state_cond,
            ]
            if respect_retry_schedule:
                conds.append(
                    or_(
                        WorkspaceMergeIntent.next_retry_at.is_(None),
                        WorkspaceMergeIntent.next_retry_at <= now,
                    )
                )
            if run_id is not None:
                conds.append(WorkspaceMergeIntent.child_run_id == run_id)
            elif effective_target_scope_key is not None:
                conds.append(WorkspaceMergeIntent.target_scope_key == effective_target_scope_key)
            elif eff_parent_run_id is not None and eff_session_id is not None:
                conds.append(
                    or_(
                        WorkspaceMergeIntent.parent_run_id == eff_parent_run_id,
                        WorkspaceMergeIntent.session_id == eff_session_id,
                    )
                )
            elif eff_parent_run_id is not None:
                conds.append(WorkspaceMergeIntent.parent_run_id == eff_parent_run_id)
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
                    row.child_run_id,
                    row.parent_run_id,
                    None if row.checkpoint_id == "__completed__" else row.checkpoint_id,
                    int(row.child_lease_epoch or 0),
                    _extract_declared_output_paths(row.declared_output_paths),
                )
                for row in rows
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
            logger.opt(exception=exc).warning(
                "隔离子工作区合并重试失败，分流状态={} run_id={} parent_run_id={} err={}",
                failure_status,
                child_id,
                p_run_id,
                type(exc).__name__,
            )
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


class SandboxWorkspaceBackend(
    WorkspaceBackend,
    SupportsFilesystem,
    SupportsCommands,
    SupportsMove,
    SupportsRealpath,
    SupportsRunInDirectory,
):
    """将 SandboxSessionManager（存储平面 LocalPosix + 计算平面 bwrap/OpenSandbox）适配为原生 pydantic_ai WorkspaceBackend。"""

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
        self._scope = (
            scope
            if scope is not None
            else resolve_sandbox_scope(run, delegation_workspace_mode=delegation_workspace_mode)
        )
        self._ancestor_scopes: tuple[SandboxScope, ...] = tuple(ancestor_scopes)
        self._scope_resolved = scope is not None or run.parent_run_id is None
        self._mount_plan = mount_plan if mount_plan is not None else self._build_mount_plan(self._scope)
        self._ref = WorkspaceRef(provider=manager.backend.backend_name, id=self._scope.scope_key)
        self._known_dirs: set[str] = {"output"}
        shared_outputs_fn = getattr(manager, "recorded_output_paths_for_run", None)
        self._recorded_output_paths: set[str] = (
            shared_outputs_fn(run.id) if callable(shared_outputs_fn) else set()
        )
        self._acquired = False
        self._storage_touched = False
        self._storage_lease_ensured = False
        self._volume_recovery_checked = False
        self._isolated_fork_ensured = False
        self._cached_handle: ManagedSandboxHandle | None = None
        self._cached_at: float = 0.0
        self._cached_skill_revision: int = -1
        self._storage: LocalPosixWorkspaceStorage | None = None
        self._storage_dir: Path | None = None
        self._virtual_inputs_cache: dict[str, Any] | None = None
        self._skill_mounts_cache: dict[str, SandboxSkillMount] | None = None
        self._skill_mounts_revision: int = -1

    def _build_mount_plan(self, scope: SandboxScope) -> MountPlan:
        if callable(getattr(self._manager, "resolve_run_mount_plan", None)):
            return self._manager.resolve_run_mount_plan(
                self._run,
                self._settings,
                delegation_workspace_mode=self._delegation_workspace_mode,
                scope=scope,
            )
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
        chain = await resolve_sandbox_scope_chain_for_run(
            self._sessions,
            self._run,
            delegation_workspace_mode=self._delegation_workspace_mode,
        )
        resolved = chain[-1]
        self._ancestor_scopes = chain[:-1]
        if (
            resolved.scope_key != self._scope.scope_key
            or resolved.parent_scope_key != self._scope.parent_scope_key
            or resolved.readonly_source_scope_key != self._scope.readonly_source_scope_key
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
        return (
            self._acquired
            or self._storage_touched
            or self._manager.has_active_run(self._run.id)
            or self._manager.has_storage_run(self._run.id)
        )

    @property
    def is_persistent(self) -> bool:
        return self._scope.persistent

    @property
    def local_workspace_dir(self) -> Path | None:
        if self._cached_handle is not None:
            ws_dir = self._cached_handle.storage.workspace_dir
            if isinstance(ws_dir, Path):
                return ws_dir
        resolver = getattr(self._manager.backend, "resolve_workspace_host_dir", None)
        if callable(resolver):
            ws_dir = resolver(self._scope.readonly_source_scope_key or self._scope.scope_key)
            if isinstance(ws_dir, Path):
                return ws_dir
        return None

    async def working_dir(self) -> str:
        return "/workspace"

    def _invalidate_handle_cache(self) -> None:
        self._cached_handle = None
        self._cached_at = 0.0

    def _has_active_compute_sandbox(self) -> bool:
        checker = getattr(self._manager, "has_active_compute_sandbox", None)
        if callable(checker):
            if checker(self._scope.scope_key):
                return True
            if self._scope.readonly_source_scope_key and checker(self._scope.readonly_source_scope_key):
                return True
            return False
        return self._manager.has_active_run(self._run.id)

    async def _has_materialized_remote_workspace(self) -> bool:
        """无共享持久卷模式下判断工作区是否已存在活跃沙箱或 S3 休眠快照；纯空工作区只读零冷启动。"""
        if self._has_active_compute_sandbox():
            return True
        if self._sessions is None:
            return True
        await self._ensure_scope_resolved()
        candidate_keys: set[str] = {self._scope.scope_key}
        if self._scope.readonly_source_scope_key:
            candidate_keys.add(self._scope.readonly_source_scope_key)
        if self._scope.parent_scope_key:
            candidate_keys.add(self._scope.parent_scope_key)
        for anc in self._ancestor_scopes:
            candidate_keys.add(anc.readonly_source_scope_key or anc.scope_key)

        async def _check() -> bool:
            async with self._sessions() as db:
                rows = (
                    await db.execute(
                        select(SandboxLease.state, SandboxLease.snapshot_storage_key).where(
                            SandboxLease.scope_key.in_(sorted(candidate_keys))
                        )
                    )
                ).all()
            for state, snap_key in rows:
                if state in (
                    SandboxLeaseState.ACTIVE,
                    SandboxLeaseState.PROVISIONING,
                    SandboxLeaseState.HIBERNATING,
                ):
                    return True
                if snap_key:
                    return True
            return False

        if get_tenant_scope().mode == TenantScopeMode.UNSET:
            with tenant_scope(self._scope.tenant_id):
                return await _check()
        return await _check()

    def _get_local_storage(self) -> LocalPosixWorkspaceStorage | None:
        ws_dir = self.local_workspace_dir
        if ws_dir is None:
            return None
        if self._storage is None or self._storage_dir != ws_dir:
            lock_registry = getattr(self._manager, "path_lock_registry", None)
            if not isinstance(lock_registry, WorkspacePathLockRegistry):
                lock_registry = WorkspacePathLockRegistry()
            self._storage = LocalPosixWorkspaceStorage(
                scope_key=self._scope.scope_key,
                workspace_dir=ws_dir,
                max_workspace_bytes=self._settings.code_sandbox.workspace_max_bytes,
                max_workspace_files=self._settings.code_sandbox.workspace_max_files,
                lock_registry=lock_registry,
            )
            self._storage_dir = ws_dir
        return self._storage

    async def _resolve_local_storage(self) -> LocalPosixWorkspaceStorage | None:
        await self._ensure_scope_resolved()
        return self._get_local_storage()

    async def _ensure_volume_recoverable_if_needed(self) -> None:
        if self._volume_recovery_checked or self._sessions is None:
            return
        await self._ensure_scope_resolved()
        verify_fn = getattr(self._manager, "verify_persistent_volume_recoverable", None)
        if callable(verify_fn):
            await verify_fn(self._sessions, self._scope)
        self._volume_recovery_checked = True

    async def _ensure_isolated_fork_if_needed(self) -> None:
        if self._isolated_fork_ensured:
            return
        await self._ensure_scope_resolved()
        if not self._scope.parent_scope_key:
            return
        fork_fn = getattr(self._manager, "ensure_isolated_workspace_forked", None)
        if callable(fork_fn):
            await fork_fn(self._scope, self._settings, ancestor_scopes=self._ancestor_scopes)
        self._isolated_fork_ensured = True

    async def _mark_storage_touched(self, *, commit_result: WorkspaceCommitResult | None = None) -> None:
        self._storage_touched = True
        if self._sessions is None:
            return
        reg_fn = getattr(self._manager, "register_storage_run", None)
        if callable(reg_fn):
            reg_fn(self._run, sessions=self._sessions, settings=self._settings, scope=self._scope)
        if not self._storage_lease_ensured or commit_result is not None:
            ensure_fn = getattr(self._manager, "ensure_storage_lease", None)
            if callable(ensure_fn):
                await ensure_fn(self._sessions, self._scope, commit_result=commit_result)
            self._storage_lease_ensured = True

    async def committed_version(self) -> int:
        """读取工作区当前已提交版本号（纯本地存储零计算实例）。"""
        storage = await self._resolve_local_storage()
        if storage is not None:
            await self._ensure_volume_recoverable_if_needed()
            await self._ensure_isolated_fork_if_needed()
            return await storage.read_version()
        return 0

    async def commit(self, *, expected_base_version: int | None = None) -> WorkspaceCommitResult:
        """显式提交工作区当前内容：执行跨进程版本检查、记录输出清单并同步账本版本。"""
        if self._mount_plan.workspace_mount.read_only:
            raise WorkspaceReadOnlyError("当前工作区为只读模式，禁止提交修改")
        storage = await self._resolve_local_storage()
        if storage is not None:
            await self._ensure_volume_recoverable_if_needed()
            await self._ensure_isolated_fork_if_needed()
            result = await storage.commit(expected_base_version=expected_base_version)
            self._recorded_output_paths.update(result.output_paths)
            await self._mark_storage_touched(commit_result=result)
            return result
        handle = await self._acquire_handle()
        entries = await handle.storage.list_entries("workspace")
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
        parent_run_id = getattr(self._run, "parent_run_id", None)
        if not parent_run_id:
            return None
        active_sessions = sessions or self._sessions
        if active_sessions is None:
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
        """显式一致性屏障（仅供父任务恢复或后台补偿显式调用，绝不在普通文件读取/查询路径隐式触发）。"""
        if self._sessions is None or self._run.space_id is not None:
            return []
        await self._ensure_scope_resolved()
        target_scope_key = self._scope.readonly_source_scope_key or self._scope.scope_key
        return await reconcile_pending_isolated_workspace_commits(
            self._sessions,
            parent_run=self._run,
            parent_scope_key=target_scope_key,
            manager=self._manager,
            settings=self._settings,
            include_pending=True,
        )

    async def _resolve_virtual_inputs(self) -> dict[str, Any] | None:
        if self._sessions is None:
            return None
        if self._virtual_inputs_cache is not None:
            return self._virtual_inputs_cache
        resolver = getattr(self._manager, "resolve_virtual_inputs", None)
        if not callable(resolver):
            return None
        resolved = await resolver(self._sessions, self._run, self._settings)
        if isinstance(resolved, dict):
            self._virtual_inputs_cache = resolved
            return resolved
        return None

    async def _resolve_skill_mounts(self) -> dict[str, SandboxSkillMount] | None:
        if self._sessions is None:
            return None
        skill_rev = self._manager.run_skill_revision(self._run.id)
        if self._skill_mounts_cache is not None and self._skill_mounts_revision == skill_rev:
            return self._skill_mounts_cache
        resolver = getattr(self._manager, "resolve_skill_mounts", None)
        if not callable(resolver):
            return None
        resolved = await resolver(self._sessions, self._run, self._settings)
        if isinstance(resolved, dict):
            self._skill_mounts_cache = resolved
            self._skill_mounts_revision = skill_rev
            return resolved
        return None

    def _effective_execution_constraints(
        self,
        extra_constraints: SandboxExecutionConstraints | None = None,
    ) -> SandboxExecutionConstraints:
        if self._base_constraints is not None:
            plan_cpu_ceiling = (
                float(self._base_constraints.max_cpu_cores)
                if self._base_constraints.max_cpu_cores is not None and float(self._base_constraints.max_cpu_cores) > 0
                else float(self._settings.code_sandbox.platform_max_cpus)
            )
            plan_mem_ceiling = (
                int(self._base_constraints.max_memory_mb)
                if self._base_constraints.max_memory_mb is not None and int(self._base_constraints.max_memory_mb) > 0
                else int(self._settings.code_sandbox.platform_max_memory_mib)
            )
        else:
            plan_cpu_ceiling = (
                float(self._mount_plan.limits.cpus)
                if self._mount_plan_explicit
                else float(self._settings.code_sandbox.platform_max_cpus)
            )
            plan_mem_ceiling = (
                int(self._mount_plan.limits.memory_mib)
                if self._mount_plan_explicit
                else int(self._settings.code_sandbox.platform_max_memory_mib)
            )
        plan_constraints = SandboxExecutionConstraints(
            timeout_seconds=max(1, int(self._mount_plan.limits.timeout_seconds)),
            network_enabled=not bool(self._mount_plan.network_deny),
            max_cpu_cores=plan_cpu_ceiling,
            max_memory_mb=plan_mem_ceiling,
            workspace_mode=self._delegation_workspace_mode,
        )
        if self._base_constraints is not None:
            plan_constraints = (
                intersect_sandbox_execution_constraints(plan_constraints, self._base_constraints) or plan_constraints
            )
        live = extra_constraints
        if live is None and self._runtime_constraints_provider is not None:
            live = self._runtime_constraints_provider()
        merged = intersect_sandbox_execution_constraints(plan_constraints, live)
        return merged if merged is not None else plan_constraints

    async def _acquire_handle(
        self,
        *,
        extra_constraints: SandboxExecutionConstraints | None = None,
        require_verified_contract: bool = False,
    ) -> ManagedSandboxHandle:
        await self._ensure_scope_resolved()
        eff_constraints = self._effective_execution_constraints(extra_constraints)
        eff_cs = narrow_code_sandbox_settings(self._settings.code_sandbox, eff_constraints)
        eff_settings = replace(self._settings, code_sandbox=eff_cs)
        eff_delegation_ws = eff_constraints.workspace_mode or self._delegation_workspace_mode
        effective_ws_mode = resolve_effective_workspace_mode(
            getattr(self._run, "workspace_mode", None),
            delegation_workspace_mode=eff_delegation_ws,
        )
        required_readonly = bool(
            self._scope.workspace_readonly or effective_ws_mode == AgentWorkspaceMode.READONLY.value
        )
        req_spec = resolve_sandbox_resource_spec(eff_cs, input_bytes=0)
        required_contract = ProvisionedSandboxContract(
            tenant_id=int(self._scope.tenant_id),
            owner_id=int(self._scope.owner_id),
            scope_key=str(self._scope.scope_key),
            workspace_readonly=required_readonly,
            network_deny=bool(eff_cs.enable_network_deny_policy),
            cpus=float(req_spec.cpus),
            memory_mib=int(req_spec.memory_mib),
        )
        now_mono = time.monotonic()
        skill_rev = self._manager.run_skill_revision(self._run.id)
        if (
            self._cached_handle is not None
            and self._manager.has_active_run(self._run.id)
            and (now_mono - self._cached_at) < _HANDLE_CACHE_TTL_SECONDS
            and skill_rev == self._cached_skill_revision
        ):
            handle = self._cached_handle
            cached_contract = handle.provisioned_contract
            cached_net_ok = (
                True
                if not eff_cs.enable_network_deny_policy
                else await check_compute_network_deny_satisfied(handle.compute)
            )
            enforce_verified = bool(
                require_verified_contract
                or extra_constraints is not None
                or self._runtime_constraints_provider is not None
                or isinstance(self._manager, SandboxSessionManager)
            )
            contract_ok = (
                cached_contract.is_reusable_for(
                    required_contract,
                    max_allowed_cpus=float(eff_cs.platform_max_cpus),
                    max_allowed_memory_mib=int(eff_cs.platform_max_memory_mib),
                    check_skill_mounts=False,
                )
                if cached_contract is not None
                else (not enforce_verified)
            )
            if contract_ok and cached_net_ok:
                return handle
            self._invalidate_handle_cache()
        handle = await self._manager.acquire_for_run(
            self._sessions,
            self._run,
            eff_settings,
            delegation_workspace_mode=eff_delegation_ws,
        )
        if eff_cs.enable_network_deny_policy:
            await assert_compute_network_deny_satisfied(handle.compute)
        self._acquired = True
        self._cached_handle = handle
        self._cached_at = time.monotonic()
        self._cached_skill_revision = self._manager.run_skill_revision(self._run.id)
        return handle

    async def _remote_storage(self) -> WorkspaceStorage:
        return (await self._acquire_handle()).storage

    async def _entries_for(self, storage: WorkspaceStorage, root: VirtualRoot) -> list[SandboxFileEntry]:
        if root in ("workspace", "input", "skills"):
            return await storage.list_entries(root)
        return []

    def _local_dir_exists(self, storage: WorkspaceStorage, root: VirtualRoot, rel: str) -> bool:
        if root != "workspace":
            return False
        base = storage.workspace_dir
        if not isinstance(base, Path):
            return False
        candidate = base / rel if rel else base
        return candidate.is_dir() and not candidate.is_symlink()

    async def realpath(self, path: str) -> str:
        raw = (path or "/workspace").strip()
        if not raw.startswith("/"):
            raw = f"/workspace/{raw}"
        return posixpath.normpath(raw)

    async def _stat_via_storage(self, storage: WorkspaceStorage, root: StorageRoot, rel: str) -> tuple[bool, int | None] | None:
        try:
            return await storage.stat_entry(root, rel)
        except Exception:
            self._invalidate_handle_cache()
            raise

    async def _read_virtual_input_bytes(self, rel: str, art: Any, *, max_bytes: int | None = None) -> bytes:
        limit = self._settings.code_sandbox.max_input_bytes
        if max_bytes is not None:
            limit = min(limit, max_bytes)
        byte_size = int(getattr(art, "byte_size", 0) or 0)
        if max_bytes is not None and byte_size > max_bytes:
            raise ValueError(f"输入文件超过大小上限（{max_bytes} B）：{rel}")
        blob = await read_blob(
            str(art.storage_key),
            max_bytes=limit,
            settings=self._settings.artifact,
        )
        expected_sha = getattr(art, "sha256", None)
        if expected_sha and (len(blob) != byte_size or hashlib.sha256(blob).hexdigest() != expected_sha):
            raise ValueError(f"输入文件 {rel} 完整性校验失败")
        return blob

    @asynccontextmanager
    async def _open_virtual_input_file(self, rel: str, art: Any, *, max_bytes: int | None = None) -> AsyncGenerator[Path, None]:
        limit = self._settings.code_sandbox.max_input_bytes
        if max_bytes is not None:
            limit = min(limit, max_bytes)
        byte_size = int(getattr(art, "byte_size", 0) or 0)
        if max_bytes is not None and byte_size > max_bytes:
            raise ValueError(f"输入文件超过大小上限（{max_bytes} B）：{rel}")
        tmp_path = await asyncio.to_thread(_create_temp_read_file, Path(rel).suffix)
        try:
            blob_stream = await open_blob_stream(
                str(art.storage_key),
                chunk_size=_INPUT_STREAM_CHUNK_BYTES,
                max_bytes=limit,
                settings=self._settings.artifact,
            )
            digest = hashlib.sha256()
            total = 0
            aclose = getattr(blob_stream.chunks, "aclose", None)
            try:
                with tmp_path.open("wb") as out:
                    async for chunk in blob_stream.chunks:
                        if not chunk:
                            continue
                        total += len(chunk)
                        if total > limit:
                            raise ValueError(f"输入文件超过大小上限（{limit} B）：{rel}")
                        digest.update(chunk)
                        await asyncio.to_thread(out.write, chunk)
            finally:
                if callable(aclose):
                    with suppress(Exception):
                        await aclose()
            expected_sha = getattr(art, "sha256", None)
            if expected_sha and (total != byte_size or digest.hexdigest() != expected_sha):
                raise ValueError(f"输入文件 {rel} 完整性校验失败")
            yield tmp_path
        finally:
            await asyncio.to_thread(tmp_path.unlink, missing_ok=True)

    async def _read_local_skill_bytes(self, mount: SandboxSkillMount, sub_rel: str, *, max_bytes: int | None = None) -> bytes:
        def _do() -> bytes:
            leaf_fd, _ = open_local_skill_file_sync(mount.host_dir, mount.name, sub_rel, max_bytes=max_bytes)
            with os.fdopen(leaf_fd, "rb") as stream:
                if max_bytes is not None:
                    data = stream.read(max_bytes + 1)
                    if len(data) > max_bytes:
                        raise ValueError(f"技能文件超过大小上限（{max_bytes} B）：{mount.name}/{sub_rel}")
                    return data
                return stream.read()

        return await asyncio.to_thread(_do)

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
            storage = await self._resolve_local_storage()
            if storage is not None:
                await self._ensure_isolated_fork_if_needed()
                return await storage.exists(rel)
            if not await self._has_materialized_remote_workspace():
                return False
        elif root == "input":
            v_inputs = await self._resolve_virtual_inputs()
            if v_inputs is not None:
                if rel in v_inputs:
                    return True
                if not self._has_active_compute_sandbox():
                    return False
        elif root == "skills":
            mounts = await self._resolve_skill_mounts()
            if mounts is not None:
                parts = rel.split("/", 1)
                skill_name = parts[0]
                sub_rel = parts[1] if len(parts) > 1 else ""
                mount = mounts.get(skill_name)
                if mount is not None and mount.host_dir.is_dir():
                    try:
                        entry = await asyncio.to_thread(stat_local_skill_entry_sync, mount.host_dir, skill_name, sub_rel)
                        return entry is not None
                    except ValueError:
                        return False
                if mount is None and not self._has_active_compute_sandbox():
                    return False

        remote = await self._remote_storage()
        if callable(getattr(remote, "stat_entry", None)):
            if await self._stat_via_storage(remote, root, rel) is not None:
                return True
            return self._local_dir_exists(remote, root, rel)
        entries = await self._entries_for(remote, root)
        prefix = f"{rel}/"
        if any(e.path == rel or e.path.startswith(prefix) for e in entries):
            return True
        return self._local_dir_exists(remote, root, rel)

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
            storage = await self._resolve_local_storage()
            if storage is not None:
                await self._ensure_isolated_fork_if_needed()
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
            v_inputs = await self._resolve_virtual_inputs()
            if v_inputs is not None:
                art = v_inputs.get(rel)
                if art is not None:
                    return FileEntry(
                        name=rel,
                        path=f"/input/{rel}",
                        is_dir=False,
                        size=int(getattr(art, "byte_size", 0) or 0),
                    )
                if not self._has_active_compute_sandbox():
                    raise FileNotFoundError(path)
        elif root == "skills":
            mounts = await self._resolve_skill_mounts()
            if mounts is not None:
                parts = rel.split("/", 1)
                skill_name = parts[0]
                sub_rel = parts[1] if len(parts) > 1 else ""
                mount = mounts.get(skill_name)
                if mount is not None and mount.host_dir.is_dir():
                    entry = await asyncio.to_thread(stat_local_skill_entry_sync, mount.host_dir, skill_name, sub_rel)
                    if entry is not None:
                        return entry
                    raise FileNotFoundError(path)
                if mount is None and not self._has_active_compute_sandbox():
                    raise FileNotFoundError(path)

        remote = await self._remote_storage()
        if callable(getattr(remote, "stat_entry", None)):
            direct = await self._stat_via_storage(remote, root, rel)
            if direct is not None:
                is_dir, size = direct
                return FileEntry(
                    name=PurePosixPath(rel).name,
                    path=f"/{root}/{rel}",
                    is_dir=is_dir,
                    size=None if is_dir else size,
                )
            if (root == "workspace" and rel in self._known_dirs) or self._local_dir_exists(remote, root, rel):
                return FileEntry(name=PurePosixPath(rel).name, path=f"/{root}/{rel}", is_dir=True, size=None)
            raise FileNotFoundError(path)
        entries = await self._entries_for(remote, root)
        for entry in entries:
            if entry.path == rel:
                return FileEntry(
                    name=PurePosixPath(rel).name,
                    path=f"/{root}/{rel}",
                    is_dir=False,
                    size=entry.byte_size,
                )
        prefix = f"{rel}/"
        if (root == "workspace" and rel in self._known_dirs) or any(e.path.startswith(prefix) for e in entries) or self._local_dir_exists(remote, root, rel):
            return FileEntry(name=PurePosixPath(rel).name, path=f"/{root}/{rel}", is_dir=True, size=None)
        raise FileNotFoundError(path)

    async def list_dir(self, path: str) -> Sequence[FileEntry]:
        root, rel = parse_sandbox_virtual_path(path)
        if root == "root":
            return [FileEntry(name=r, path=p, is_dir=True, size=None) for p, r in _ROOT_PREFIXES]

        if root == "workspace":
            storage = await self._resolve_local_storage()
            if storage is not None:
                await self._ensure_isolated_fork_if_needed()
                try:
                    entries = await storage.list_dir(rel)
                except FileNotFoundError:
                    if rel and rel in self._known_dirs:
                        entries = []
                    else:
                        raise FileNotFoundError(path) from None
                children: dict[str, FileEntry] = {entry.name: entry for entry in entries}
                prefix = f"{rel}/" if rel else ""
                for known in self._known_dirs:
                    if prefix and not known.startswith(prefix):
                        continue
                    rem = known[len(prefix) :]
                    if rem:
                        top = rem.split("/", 1)[0]
                        dir_rel = f"{rel}/{top}" if rel else top
                        children.setdefault(top, FileEntry(name=top, path=f"/workspace/{dir_rel}", is_dir=True, size=None))
                return [children[name] for name in sorted(children)]
            if not await self._has_materialized_remote_workspace():
                if rel and rel not in self._known_dirs:
                    raise FileNotFoundError(path)
                children_empty: dict[str, FileEntry] = {}
                prefix = f"{rel}/" if rel else ""
                for known in self._known_dirs:
                    if prefix and not known.startswith(prefix):
                        continue
                    rem = known[len(prefix) :]
                    if rem:
                        top = rem.split("/", 1)[0]
                        dir_rel = f"{rel}/{top}" if rel else top
                        children_empty.setdefault(
                            top, FileEntry(name=top, path=f"/workspace/{dir_rel}", is_dir=True, size=None)
                        )
                return [children_empty[name] for name in sorted(children_empty)]
        elif root == "input":
            v_inputs = await self._resolve_virtual_inputs()
            if v_inputs is not None:
                if rel:
                    if rel in v_inputs:
                        raise NotADirectoryError(path)
                    if not self._has_active_compute_sandbox():
                        raise FileNotFoundError(path)
                elif v_inputs or not self._has_active_compute_sandbox():
                    return [
                        FileEntry(
                            name=name,
                            path=f"/input/{name}",
                            is_dir=False,
                            size=int(getattr(v_inputs[name], "byte_size", 0) or 0),
                        )
                        for name in sorted(v_inputs)
                    ]
        elif root == "skills":
            mounts = await self._resolve_skill_mounts()
            if mounts is not None:
                if not rel:
                    if mounts or not self._has_active_compute_sandbox():
                        return [FileEntry(name=name, path=f"/skills/{name}", is_dir=True, size=None) for name in sorted(mounts)]
                else:
                    parts = rel.split("/", 1)
                    skill_name = parts[0]
                    sub_rel = parts[1] if len(parts) > 1 else ""
                    mount = mounts.get(skill_name)
                    if mount is not None and mount.host_dir.is_dir():
                        return await asyncio.to_thread(list_local_skill_dir_sync, mount.host_dir, skill_name, sub_rel)
                    if mount is None and not self._has_active_compute_sandbox():
                        raise FileNotFoundError(path)

        remote = await self._remote_storage()
        entries = await self._entries_for(remote, root)
        prefix = f"{rel}/" if rel else ""
        if rel:
            if any(e.path == rel for e in entries):
                raise NotADirectoryError(path)
            has_children = (
                any(e.path.startswith(prefix) for e in entries)
                or (root == "workspace" and rel in self._known_dirs)
                or self._local_dir_exists(remote, root, rel)
            )
            if not has_children:
                raise FileNotFoundError(path)

        children_map: dict[str, FileEntry] = {}
        for entry in entries:
            if prefix and not entry.path.startswith(prefix):
                continue
            remainder = entry.path[len(prefix) :]
            if not remainder:
                continue
            if "/" in remainder:
                dir_name = remainder.split("/", 1)[0]
                dir_rel = f"{rel}/{dir_name}" if rel else dir_name
                children_map.setdefault(dir_name, FileEntry(name=dir_name, path=f"/{root}/{dir_rel}", is_dir=True, size=None))
            else:
                children_map[remainder] = FileEntry(name=remainder, path=f"/{root}/{entry.path}", is_dir=False, size=entry.byte_size)

        if root == "workspace":
            for known in self._known_dirs:
                if prefix and not known.startswith(prefix):
                    continue
                rem = known[len(prefix) :]
                if rem:
                    top = rem.split("/", 1)[0]
                    dir_rel = f"{rel}/{top}" if rel else top
                    children_map.setdefault(top, FileEntry(name=top, path=f"/workspace/{dir_rel}", is_dir=True, size=None))

        return [children_map[name] for name in sorted(children_map)]

    async def read_bytes(self, path: str) -> bytes:
        root, rel = parse_sandbox_virtual_path(path)
        if root == "root" or not rel:
            raise IsADirectoryError(path)

        if root == "workspace":
            storage = await self._resolve_local_storage()
            if storage is not None:
                await self._ensure_isolated_fork_if_needed()
                try:
                    return await storage.read_bytes(rel)
                except PermissionError:
                    if not self._has_active_compute_sandbox():
                        raise
            elif not await self._has_materialized_remote_workspace():
                raise FileNotFoundError(path)
        elif root == "input":
            v_inputs = await self._resolve_virtual_inputs()
            if v_inputs is not None:
                art = v_inputs.get(rel)
                if art is not None:
                    return await self._read_virtual_input_bytes(rel, art)
                if not self._has_active_compute_sandbox():
                    raise FileNotFoundError(path)
        elif root == "skills":
            mounts = await self._resolve_skill_mounts()
            if mounts is not None:
                parts = rel.split("/", 1)
                skill_name = parts[0]
                sub_rel = parts[1] if len(parts) > 1 else ""
                mount = mounts.get(skill_name)
                if mount is not None and mount.host_dir.is_dir():
                    if not sub_rel:
                        raise IsADirectoryError(path)
                    return await self._read_local_skill_bytes(mount, sub_rel)
                if mount is None and not self._has_active_compute_sandbox():
                    raise FileNotFoundError(path)

        remote = await self._remote_storage()
        return await remote.read_bytes(rel, root=root)

    @asynccontextmanager
    async def open_readable_file(
        self,
        path: str,
        *,
        max_bytes: int | None = None,
    ) -> AsyncGenerator[Path, None]:
        root, rel = parse_sandbox_virtual_path(path)
        if root == "root" or not rel:
            raise IsADirectoryError(path)

        if root == "workspace":
            storage = await self._resolve_local_storage()
            if storage is not None:
                await self._ensure_isolated_fork_if_needed()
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
            v_inputs = await self._resolve_virtual_inputs()
            if v_inputs is not None:
                art = v_inputs.get(rel)
                if art is not None:
                    async with self._open_virtual_input_file(rel, art, max_bytes=max_bytes) as tmp_path:
                        yield tmp_path
                    return
                if not self._has_active_compute_sandbox():
                    raise FileNotFoundError(path)
        elif root == "skills":
            mounts = await self._resolve_skill_mounts()
            if mounts is not None:
                parts = rel.split("/", 1)
                skill_name = parts[0]
                sub_rel = parts[1] if len(parts) > 1 else ""
                mount = mounts.get(skill_name)
                if mount is not None and mount.host_dir.is_dir():
                    if not sub_rel:
                        raise IsADirectoryError(path)

                    def _probe_skill() -> Path:
                        leaf_fd, resolved = open_local_skill_file_sync(
                            mount.host_dir,
                            mount.name,
                            sub_rel,
                            max_bytes=max_bytes,
                        )
                        os.close(leaf_fd)
                        return resolved

                    resolved_skill = await asyncio.to_thread(_probe_skill)
                    yield resolved_skill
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
        if root != "workspace":
            raise WorkspaceReadOnlyError(f"/{root} 为只读目录，请将文件写入 /workspace")
        if self._mount_plan.workspace_mount.read_only:
            raise WorkspaceReadOnlyError("当前工作区为只读模式，禁止写入")
        if not rel:
            raise IsADirectoryError(path)
        if len(data) > MAX_WORKSPACE_TEXT_BYTES * 8:
            raise ValueError(f"写入文件超出容量上限：{path}")

        storage = await self._resolve_local_storage()
        if storage is not None:
            await self._ensure_volume_recoverable_if_needed()
            await self._ensure_isolated_fork_if_needed()
            await storage.write_bytes(rel, data, expected_base_version=expected_base_version)
            await self._mark_storage_touched()
        else:
            remote = await self._remote_storage()
            await remote.write_bytes(rel, data, append=False, expected_base_version=expected_base_version)
        if rel.startswith("output/"):
            self._recorded_output_paths.add(rel)
        if "/" in rel:
            parent = str(PurePosixPath(rel).parent)
            if parent and parent != ".":
                self._known_dirs.add(parent)

    async def make_dir(self, path: str) -> None:
        root, rel = parse_sandbox_virtual_path(path)
        if root != "workspace":
            raise WorkspaceReadOnlyError(f"/{root} 为只读目录，禁止创建目录")
        if self._mount_plan.workspace_mount.read_only:
            raise WorkspaceReadOnlyError("当前工作区为只读模式，禁止创建目录")
        if not rel:
            return
        parts = rel.split("/")
        for idx in range(1, len(parts) + 1):
            self._known_dirs.add("/".join(parts[:idx]))

        storage = await self._resolve_local_storage()
        if storage is not None:
            await self._ensure_volume_recoverable_if_needed()
            await self._ensure_isolated_fork_if_needed()
            await storage.make_dir(rel)
            await self._mark_storage_touched()
            return

        remote = await self._remote_storage()
        await remote.make_dir(rel)

    async def remove(self, path: str, *, expected_base_version: int | None = None) -> None:
        root, rel = parse_sandbox_virtual_path(path)
        if root != "workspace":
            raise WorkspaceReadOnlyError(f"/{root} 为只读目录，禁止删除")
        if self._mount_plan.workspace_mount.read_only:
            raise WorkspaceReadOnlyError("当前工作区为只读模式，禁止删除")
        if not rel:
            raise ValueError("不允许删除工作区根目录")

        storage = await self._resolve_local_storage()
        if storage is not None:
            await self._ensure_volume_recoverable_if_needed()
            await self._ensure_isolated_fork_if_needed()
            await storage.remove(rel, expected_base_version=expected_base_version)
            await self._mark_storage_touched()
            prefix = f"{rel}/"
            self._known_dirs = {d for d in self._known_dirs if d != rel and not d.startswith(prefix)}
            self._recorded_output_paths.difference_update(
                {p for p in self._recorded_output_paths if p == rel or p.startswith(prefix)}
            )
            return

        remote = await self._remote_storage()
        try:
            await remote.delete_file(rel, expected_base_version=expected_base_version)
            self._recorded_output_paths.discard(rel)
            return
        except (FileNotFoundError, ValueError):
            entries = await remote.list_entries("workspace")
            prefix = f"{rel}/"
            nested = [e.path for e in entries if e.path.startswith(prefix)]
            if not nested and rel not in self._known_dirs and not self._local_dir_exists(remote, "workspace", rel):
                raise FileNotFoundError(path) from None
            for child in nested:
                await remote.delete_file(child)
            self._known_dirs = {d for d in self._known_dirs if d != rel and not d.startswith(prefix)}
            self._recorded_output_paths.difference_update(
                {p for p in self._recorded_output_paths if p == rel or p.startswith(prefix)}
            )

    async def move(
        self,
        src: str,
        dst: str,
        *,
        overwrite: bool = True,
        expected_base_version: int | None = None,
    ) -> None:
        src_root, src_rel = parse_sandbox_virtual_path(src)
        dst_root, dst_rel = parse_sandbox_virtual_path(dst)
        if src_root != "workspace" or dst_root != "workspace":
            raise WorkspaceReadOnlyError("仅允许在 /workspace 内移动文件")
        if self._mount_plan.workspace_mount.read_only:
            raise WorkspaceReadOnlyError("当前工作区为只读模式，禁止移动文件")
        if not src_rel or not dst_rel:
            raise ValueError("源路径或目标路径不能为根目录")

        storage = await self._resolve_local_storage()
        if storage is not None:
            await self._ensure_volume_recoverable_if_needed()
            await self._ensure_isolated_fork_if_needed()
            await storage.move(src_rel, dst_rel, overwrite=overwrite, expected_base_version=expected_base_version)
            await self._mark_storage_touched()
        else:
            remote = await self._remote_storage()
            await remote.move_file(src_rel, dst_rel, overwrite=overwrite, expected_base_version=expected_base_version)
        self._recorded_output_paths.discard(src_rel)
        if dst_rel.startswith("output/"):
            self._recorded_output_paths.add(dst_rel)
        if "/" in dst_rel:
            parent = str(PurePosixPath(dst_rel).parent)
            if parent and parent != ".":
                self._known_dirs.add(parent)

    async def _run_command(
        self,
        command: WorkspaceCommand,
        *,
        cwd: str,
        shell: bool,
        env: Mapping[str, str] | None,
        timeout: float | None,
    ) -> CommandResult:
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
        safe_cwd = f"/workspace/{cwd_rel}" if cwd_rel else "/workspace"

        if timeout is not None and (timeout <= 0 or timeout != timeout):
            raise ValueError("timeout must be a positive finite number")
        live_constraints = self._runtime_constraints_provider() if self._runtime_constraints_provider is not None else None
        eff_constraints = self._effective_execution_constraints(live_constraints)
        run_timeout = getattr(self._run, "tool_timeout_seconds", None)
        sandbox_cap = max(1, int(self._settings.code_sandbox.timeout_seconds))
        max_timeout = min(max(1, int(run_timeout)), sandbox_cap) if isinstance(run_timeout, int) and run_timeout > 0 else sandbox_cap
        if eff_constraints.timeout_seconds is not None and eff_constraints.timeout_seconds > 0:
            max_timeout = min(max_timeout, int(eff_constraints.timeout_seconds))
        eff_timeout = min(max(1, int(timeout)), max_timeout) if timeout is not None else max_timeout
        handle = await self._acquire_handle(extra_constraints=eff_constraints, require_verified_contract=True)
        try:
            res = await handle.compute.execute(
                ComputeExecRequest(
                    language="bash",
                    source=cmdline,
                    cwd=safe_cwd,
                    timeout_seconds=eff_timeout,
                    env=dict(env) if env else None,
                )
            )
        except TimeoutError as exc:
            partial_stdout = str(getattr(exc, "stdout", "") or "")
            partial_stderr = str(getattr(exc, "stderr", "") or "")
            supports_bg = bool(
                getattr(
                    self._manager.backend,
                    "supports_background_commands",
                    self._manager.backend.backend_name != "bwrap",
                )
            )
            timeout_hint = (
                "如需运行更长任务，请改用 start_command 后台启动并用 check_command 查询进度。"
                if supports_bg
                else "当前沙箱后端不支持后台命令，请拆分任务、缩小处理规模或优化命令耗时后重试。"
            )
            raise WorkspaceTimeoutError(
                f"沙箱命令执行超时（{eff_timeout}s；当前单次上限 {max_timeout}s）。{timeout_hint}",
                stdout=partial_stdout,
                stderr=partial_stderr,
            ) from exc
        return CommandResult(exit_code=res.exit_code, stdout=res.stdout, stderr=res.stderr)

    async def run(
        self,
        command: WorkspaceCommand,
        *,
        shell: bool = False,
        env: Mapping[str, str] | None = None,
        timeout: float | None = None,
    ) -> CommandResult:
        return await self._run_command(command, cwd="/workspace", shell=shell, env=env, timeout=timeout)

    async def run_in_directory(
        self,
        command: WorkspaceCommand,
        *,
        cwd: str,
        shell: bool = False,
        env: Mapping[str, str] | None = None,
        timeout: float | None = None,
    ) -> CommandResult:
        return await self._run_command(command, cwd=cwd, shell=shell, env=env, timeout=timeout)


def wrap_run_workspace(
    backend: SandboxWorkspaceBackend,
    *,
    readonly: bool = False,
    skill_path_authority: Mapping[str, AuthorityLevel] | None = None,
) -> Workspace:
    """将 SandboxWorkspaceBackend 包装为 AuthorityWorkspace + 可选 ReadOnlyWorkspace。"""
    path_authority: dict[str, AuthorityLevel] = {
        "/input": "user",
        "/skills": "user",
        "/workspace": "none",
    }
    if skill_path_authority:
        path_authority.update(skill_path_authority)
    workspace: Workspace = AuthorityWorkspace(
        Workspace(backend),
        authority="operator",
        path_authority=path_authority,
    )
    if readonly:
        workspace = ReadOnlyWorkspace(workspace)
    return workspace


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
        if self._backend is None:
            return None
        return await self._backend.commit(expected_base_version=expected_base_version)

    async def committed_version(self) -> int:
        if self._backend is None:
            return 0
        return await self._backend.committed_version()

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
    async def open_readable_file(
        self,
        path: str,
        *,
        max_bytes: int | None = None,
    ) -> AsyncGenerator[Path, None]:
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
