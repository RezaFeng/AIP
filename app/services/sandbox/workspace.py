# -*- coding: utf-8 -*-
"""基于 pydantic_ai.workspaces 的会话沙箱工作区适配器与无冲突子代理交付发布。"""

from __future__ import annotations
import asyncio
from collections.abc import AsyncGenerator, Awaitable, Callable, Mapping, Sequence
from contextlib import asynccontextmanager, nullcontext, suppress
from dataclasses import replace
from datetime import datetime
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
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker
from app.core.enums.agent import AgentWorkspaceMode, resolve_effective_workspace_mode
from app.core.enums.run import RunCallFailure, RunState
from app.core.enums.tool import SandboxLeaseState
from app.core.execution import AttemptRef
from app.core.registry import PluginSlot
from app.core.settings import AppSettings
from app.core.tenant import TenantScopeMode, get_tenant_scope, system_cross_tenant_scope, tenant_scope
from app.models.base import shanghai_now
from app.models.run import AgentRun
from app.models.sandbox import SandboxLease
from app.services.artifacts.access import load_owned_ready_artifacts_map
from app.services.artifacts.blob import SANDBOX_BLOB_NAMESPACE, BlobIntegrityError, read_blob, store_blob
from app.services.artifacts.store import list_run_ready_deliverables_by_source
from app.services.sandbox.compute import ComputeExecRequest
import app.services.sandbox.lifecycle as _sl
import app.services.sandbox.mounts as _sm
from app.services.sandbox.storage import list_local_skill_dir_sync, open_local_skill_file_sync, stat_local_skill_entry_sync

_L, _LS, _R, _RS, _WM, _RF = SandboxLease, SandboxLeaseState, AgentRun, RunState, AgentWorkspaceMode, RunCallFailure
_HANDLE_CACHE_TTL, _SAFE_TAG_RE = 30.0, re.compile(r"[^a-zA-Z0-9_-]+")
VirtualRoot = Literal["root", "workspace", "input", "skills"]
AuthorityLevel = Literal["operator", "user", "none"]
SkillAuthorityLoader = Callable[[AsyncSession, AgentRun], Awaitable[Mapping[str, AuthorityLevel]]]
_SKILL_AUTHORITY_LOADER: PluginSlot[SkillAuthorityLoader] = PluginSlot("sandbox.workspace.skill_authority_loader")
_VROOTS = (
    ("/workspace", "workspace", _sm.normalize_workspace_relpath),
    ("/input", "input", _sm.normalize_input_relpath),
    ("/skills", "skills", _sm.normalize_skill_relpath),
)
register_skill_authority_loader = _SKILL_AUTHORITY_LOADER.set


async def resolve_run_skill_path_authority(db: AsyncSession, run: AgentRun) -> dict[str, AuthorityLevel]:
    return dict(await loader(db, run)) if (loader := _SKILL_AUTHORITY_LOADER.get()) else {}


def parse_sandbox_virtual_path(raw_path: str) -> tuple[VirtualRoot, str]:
    norm = posixpath.normpath((raw_path or "/workspace").strip())
    norm = norm if norm.startswith("/") else posixpath.normpath(f"/workspace/{norm}")
    if norm == "/":
        return "root", ""
    for pre, root, fn in _VROOTS:
        if norm == pre or norm.startswith(f"{pre}/"):
            return root, ("" if norm == pre else fn(norm))  # type: ignore[return-value]
    raise PermissionError(f"路径超出沙箱允许边界：{raw_path}")


def isolated_subagent_output_path(child_run_id: str, rel_path: str) -> str:
    clean = _sm.normalize_workspace_relpath(rel_path, allow_root=False, strip_prefix=True)
    return f"output/subagents/{_SAFE_TAG_RE.sub('', child_run_id)[:8] or 'subagent'}/{clean.removeprefix('output/')}"


def _tmp_read(suffix: str) -> Path:
    with tempfile.NamedTemporaryFile(mode="wb", prefix="yp-ws-read-", suffix=suffix, delete=False) as tmp:
        return Path(tmp.name)


def _tar_manifest_sync(tar_path: Path, max_f: int, max_b: int) -> tuple[str, tuple[str, ...]]:
    ms = list(_sm.iter_tar_gz_members_sync(tar_path, max_files=max_f, max_bytes=max_b))
    m_sha = _sm.compute_manifest_sha256((c, hashlib.sha256(d).hexdigest(), sz) for c, sz, d in ms)
    return m_sha, tuple(sorted(c for c, _, _ in ms if c.startswith("output/")))


def _tenant_ctx(tid: int) -> Any:
    return tenant_scope(tid) if get_tenant_scope().mode == TenantScopeMode.UNSET else nullcontext()


async def _upload_tar_and_advance_version(
    sessions: async_sessionmaker[AsyncSession],
    *,
    scope: _sl.SandboxScope,
    provider: str,
    expected_version: int | None,
    manifest_sha256: str,
    tar_path: Path | None,
    settings: AppSettings,
    hibernate: bool = False,
    node_id: str | None = None,
) -> int:
    new_key, s_sha, s_bytes, saved = None, None, 0, False
    try:
        if tar_path is not None:
            s_sha, s_bytes = await asyncio.to_thread(_sm.hash_file_sync, tar_path)
            await store_blob((new_key := uuid4().hex), tar_path, namespace=SANDBOX_BLOB_NAMESPACE, settings=settings.artifact)
        with _tenant_ctx(scope.tenant_id):
            async with sessions.begin() as db:
                new_ver, old_snap = await _sl.advance_workspace_version_in_tx(
                    db,
                    scope=scope,
                    provider=provider,
                    expected_version=expected_version,
                    manifest_sha256=manifest_sha256,
                    snapshot_key=new_key,
                    snapshot_sha256=s_sha,
                    snapshot_bytes=s_bytes,
                    hibernate=hibernate,
                    node_id=node_id,
                )
        saved = True
        if old_snap != new_key:
            await _sl.delete_blob_quiet(old_snap, settings.artifact)
        return new_ver
    finally:
        if not saved:
            await _sl.delete_blob_quiet(new_key, settings.artifact)


async def load_committed_run_deliverable_blobs(
    db: AsyncSession, *, run_id: str, owner_id: int, declared_output_paths: Sequence[str] = ()
) -> tuple[list[_sm.CommittedDeliverableBlob], list[str]]:
    rmap = await list_run_ready_deliverables_by_source(db, run_id=run_id, owner_id=owner_id)
    arts = await load_owned_ready_artifacts_map(db, owner_id, [str(m["artifact_id"]) for m in rmap.values() if m.get("artifact_id")])
    by_rel: dict[str, _sm.CommittedDeliverableBlob] = {}
    for (src, sha), meta in rmap.items():
        if (art := arts.get(aid := str(meta.get("artifact_id") or ""))) is None or not art.storage_key or not art.sha256:
            raise BlobIntegrityError(f"子运行交付物元数据不可用（run_id={run_id}, artifact_id={aid or 'unknown'}）")
        with suppress(ValueError):
            c = _sm.normalize_workspace_relpath(src, allow_root=False, strip_prefix=True)
            by_rel[c] = _sm.CommittedDeliverableBlob(art.id, c, str(art.storage_key), str(art.sha256 or sha), int(art.byte_size or 0))
    skipped = []
    for raw in (r for r in declared_output_paths if isinstance(r, str) and r.strip()):
        try:
            if (c := _sm.normalize_workspace_relpath(raw, allow_root=False, strip_prefix=True)) not in by_rel:
                skipped.append(c)
        except ValueError:
            skipped.append(raw)
    return [by_rel[k] for k in sorted(by_rel)], sorted(set(skipped))


async def ensure_workspace_merge_intent_in_tx(
    db: AsyncSession, child_run: AgentRun, *, declared_output_paths: Sequence[str] = (), now: datetime | None = None
) -> dict[str, Any] | None:
    del db
    if not (child_run.parent_run_id and child_run.workspace_mode == _WM.ISOLATED.value and child_run.space_id is None):
        return None
    return _sm.build_isolated_merge_metadata(
        status="pending",
        parent_run_id=child_run.parent_run_id,
        checkpoint_id=child_run.checkpoint_id,
        lease_epoch=int(child_run.lease_epoch or 0),
        declared_output_paths=declared_output_paths,
        updated_at=(now or shanghai_now(naive=True)).isoformat(),
    )


async def read_isolated_workspace_merge_state(db: AsyncSession, run_id: str, *, checkpoint_id: str | None = None) -> dict[str, Any] | None:
    if not ((child := await db.get(_R, run_id)) and child.parent_run_id and child.workspace_mode == _WM.ISOLATED.value):
        return None
    rmap = await list_run_ready_deliverables_by_source(db, run_id=child.id, owner_id=int(child.owner_id))
    return _sm.build_isolated_merge_metadata(
        status="merged" if child.state == _RS.COMPLETED else "pending",
        parent_run_id=child.parent_run_id,
        checkpoint_id=checkpoint_id or child.checkpoint_id,
        lease_epoch=int(child.lease_epoch or 0),
        merged_paths=sorted({isolated_subagent_output_path(child.id, p) for p, _ in rmap}),
        artifact_ids=sorted({str(m["artifact_id"]) for m in rmap.values() if m.get("artifact_id")}),
        updated_at=(child.update_time or shanghai_now(naive=True)).isoformat(),
    )


async def mark_isolated_workspace_merge_pending_retry(
    sessions: async_sessionmaker[AsyncSession],
    run_id: str,
    *,
    parent_run_id: str | None = None,
    checkpoint_id: str | None = None,
    lease_epoch: int | None = None,
    declared_output_paths: Sequence[str] = (),
    error: BaseException | str = "",
    expected_attempt_token: str | None = None,
) -> dict[str, Any] | None:
    del sessions, run_id, expected_attempt_token
    err = f"{type(error).__name__}: {error}" if isinstance(error, BaseException) else str(error)
    return _sm.build_isolated_merge_metadata(
        status="pending_retry",
        parent_run_id=parent_run_id,
        checkpoint_id=checkpoint_id,
        lease_epoch=lease_epoch,
        declared_output_paths=declared_output_paths,
        last_error=err,
        updated_at=shanghai_now(naive=True).isoformat(),
    )


async def commit_isolated_run_deliverables_to_parent(
    sessions: async_sessionmaker[AsyncSession],
    run_id: str,
    *,
    manager: _sl.SandboxSessionManager | None = None,
    expected_checkpoint_id: str | None = None,
    declared_output_paths: Sequence[str] = (),
    attempt: AttemptRef | None = None,
    settings: AppSettings | None = None,
    conflict_policy: Literal["save_conflict_copy", "reject"] = "save_conflict_copy",
    expected_parent_base_version: int | None = None,
    expected_lease_epoch: int | None = None,
) -> _sm.IsolatedWorkspaceCommitResult | None:
    del conflict_policy
    active, child, parent, c_sc, p_sc, blobs, skipped = settings or AppSettings(), None, None, None, None, [], []
    with system_cross_tenant_scope("sandbox_commit_isolated_deliverables") if get_tenant_scope().mode == TenantScopeMode.UNSET else nullcontext():
        async with sessions() as db:
            row = await db.get(_R, run_id)
            if row and row.is_deleted == 0 and row.parent_run_id and row.workspace_mode == _WM.ISOLATED.value and row.space_id is None:
                child = row
                if (pr := await db.get(_R, row.parent_run_id)) and pr.is_deleted == 0 and int(row.tenant_id) == int(pr.tenant_id):
                    parent = pr
                    c_sc = (await _sl.resolve_sandbox_scope_chain_from_db(db, row))[-1]
                    p_sc = (await _sl.resolve_sandbox_scope_chain_from_db(db, pr))[-1]
                    blobs, skipped = await load_committed_run_deliverable_blobs(
                        db, run_id=row.id, owner_id=row.owner_id, declared_output_paths=declared_output_paths
                    )
    if child is None or child.parent_run_id is None:
        return None
    ok_ep = (
        (attempt.run_id == child.id and attempt.tenant_id == int(child.tenant_id) and int(child.lease_epoch or 0) == attempt.epoch)
        if attempt
        else (expected_lease_epoch is None or int(child.lease_epoch or 0) == int(expected_lease_epoch))
    )
    bad_ckpt = expected_checkpoint_id is not None and child.checkpoint_id != expected_checkpoint_id
    if child.state != _RS.COMPLETED or bad_ckpt or not (ok_ep and parent and c_sc and p_sc):
        return _sm.IsolatedWorkspaceCommitResult(run_id, child.parent_run_id, (), skipped_paths=tuple(skipped))
    if not blobs:
        return _sm.IsolatedWorkspaceCommitResult(run_id, child.parent_run_id, (), skipped_paths=tuple(skipped), merge_status="merged")
    if not (target_k := c_sc.parent_scope_key or p_sc.readonly_source_scope_key or p_sc.scope_key) or target_k == c_sc.scope_key:
        return _sm.IsolatedWorkspaceCommitResult(run_id, child.parent_run_id, (), skipped_paths=tuple(skipped))
    p_scope = replace(p_sc, scope_key=target_k, workspace_readonly=False)
    mgr = manager or _sl.SandboxSessionManager(backend=_sl.get_shared_sandbox_backend(active), settings=active, owns_backend=False)
    max_b, max_f = max(1, int(active.code_sandbox.workspace_max_bytes)), max(1, int(active.code_sandbox.workspace_max_files))
    target_files = {
        isolated_subagent_output_path(child.id, b.source_path): await read_blob(
            b.storage_key, expected_sha256=b.sha256, expected_size=int(b.byte_size), max_bytes=max_b, settings=active.artifact
        )
        for b in blobs
    }
    async with mgr.acquire_scope_lock(target_k):
        with tenant_scope(p_scope.tenant_id):
            async with sessions() as db:
                pl = await db.scalar(select(_L).where(_L.scope_key == target_k))
        if pl and pl.state in (_LS.HIBERNATING, _LS.PROVISIONING):
            raise _sm.SandboxExecutionError(_RF.REMOTE_ERROR, "父工作区沙箱正在休眠或创建中，请稍后重试")
        cur_ver = int(pl.workspace_version or 0) if pl else 0
        if expected_parent_base_version is not None and cur_ver != (exp_v := int(expected_parent_base_version)):
            raise _sm.WorkspaceVersionConflictError(f"父工作区版本冲突：期望 {exp_v}，实际 {cur_ver}", expected_version=exp_v, actual_version=cur_ver)
        comp, store, fresh = None, None, False
        if pl and pl.state == _LS.ACTIVE and pl.sandbox_id:
            if (h := mgr.find_active_handle(target_k, pl.sandbox_id)) is not None:
                comp, store = h.compute, h.storage
            else:
                con = _sm.ProvisionedSandboxContract.from_dict(pl.provisioned_contract_json if isinstance(pl.provisioned_contract_json, Mapping) else None)
                if (comp := await mgr.backend.connect(pl.sandbox_id, provisioned_contract=con)) is not None:
                    fresh, store = True, _sl.open_backend_storage(mgr.backend, comp, scope_key=target_k, lock_registry=mgr.path_lock_registry)
        base_tmp, out_tmp = None, await asyncio.to_thread(_sl.new_snapshot_temp_path)
        try:
            if store is not None:
                for rel, data in sorted(target_files.items()):
                    await store.write_bytes(rel, data, append=False)
                await store.export_snapshot_tar_to_file(out_tmp)
                m_sha, _ = await asyncio.to_thread(_tar_manifest_sync, out_tmp, max_f, max_b)
            else:
                if pl and pl.snapshot_storage_key:
                    base_tmp = await _sl.download_snapshot_to_temp(pl.snapshot_storage_key, snapshot_sha=pl.snapshot_sha256, max_bytes=max_b, settings=active)
                _, m_sha, _ = await asyncio.to_thread(_sm.merge_tar_gz_files_sync, base_tmp, target_files, out_tmp, max_files=max_f, max_bytes=max_b)
            new_ver = await _upload_tar_and_advance_version(
                sessions,
                scope=p_scope,
                provider=mgr.backend.backend_name,
                expected_version=cur_ver,
                manifest_sha256=m_sha,
                tar_path=out_tmp,
                settings=active,
                hibernate=(store is None),
            )
            return _sm.IsolatedWorkspaceCommitResult(
                child.id,
                child.parent_run_id,
                tuple(sorted(target_files)),
                skipped_paths=tuple(skipped),
                parent_version=new_ver,
                parent_manifest_sha256=m_sha,
                committed=True,
                artifact_ids=tuple(b.artifact_id for b in blobs),
                merge_status="merged",
            )
        finally:
            await _sl.unlink_quiet(base_tmp)
            await _sl.unlink_quiet(out_tmp)
            if fresh and comp is not None:
                await _sl.release_backend_client(mgr.backend, comp)


async def reconcile_pending_isolated_workspace_commits(*args: Any, **kwargs: Any) -> list[_sm.IsolatedWorkspaceCommitResult]:
    del args, kwargs
    return []


class SandboxWorkspaceBackend(WorkspaceBackend, SupportsFilesystem, SupportsCommands, SupportsMove, SupportsRealpath, SupportsRunInDirectory):
    def __init__(
        self,
        *,
        manager: _sl.SandboxSessionManager,
        sessions: async_sessionmaker[AsyncSession],
        run: AgentRun,
        settings: AppSettings,
        delegation_workspace_mode: str | None = None,
        mount_plan: _sm.MountPlan | None = None,
        scope: _sl.SandboxScope | None = None,
        ancestor_scopes: Sequence[_sl.SandboxScope] = (),
        base_constraints: _sm.SandboxExecutionConstraints | None = None,
        runtime_constraints_provider: Callable[[], _sm.SandboxExecutionConstraints | None] | None = None,
    ) -> None:
        self.manager, self._sessions, self._run, self._settings = manager, sessions, run, settings
        self._del_mode, self._plan_explicit = delegation_workspace_mode, mount_plan is not None
        self._base_c, self._rt_c_provider = base_constraints, runtime_constraints_provider
        self._scope = scope or _sl.resolve_sandbox_scope(run, delegation_workspace_mode=delegation_workspace_mode)
        self._ancestors, self._scope_resolved = tuple(ancestor_scopes), (scope is not None or run.parent_run_id is None)
        self.mount_plan = mount_plan or self._plan_for(self._scope)
        self._known_dirs: set[str] = {"output"}
        self._recorded_outputs: set[str] = manager.recorded_outputs.setdefault(run.id, set()) if isinstance(manager, _sl.SandboxSessionManager) else set()
        self._acquired, self._cached_handle, self._cached_at, self._cached_sk_rev = False, None, 0.0, -1
        self._v_inputs: dict[str, Any] | None = None
        self._sk_mounts: dict[str, _sm.SandboxSkillMount] | None = None
        self._sk_mounts_rev, self._local_ver = -1, 0

    def _plan_for(self, scope: _sl.SandboxScope) -> _sm.MountPlan:
        if isinstance(self.manager, _sl.SandboxSessionManager):
            return self.manager.resolve_run_mount_plan(self._run, self._settings, delegation_workspace_mode=self._del_mode, scope=scope)
        caps = getattr(getattr(self.manager, "backend", None), "capabilities", None)
        return _sm.resolve_mount_plan(
            tenant_id=scope.tenant_id,
            scope_key=scope.scope_key,
            workspace_mode=getattr(self._run, "workspace_mode", None),
            delegation_workspace_mode=self._del_mode,
            settings=self._settings.code_sandbox,
            workspace_source_scope_key=scope.readonly_source_scope_key,
            run_timeout_seconds=getattr(self._run, "tool_timeout_seconds", None),
            persistent=scope.persistent,
            has_parent_fork=scope.parent_scope_key is not None,
            backend_capabilities=caps if isinstance(caps, _sm.BackendCapabilities) else None,
        )

    async def _ensure_scope(self) -> _sl.SandboxScope:
        if not (self._scope_resolved or self._sessions is None or self._run.parent_run_id is None):
            chain = await _sl.resolve_sandbox_scope_chain_for_run(self._sessions, self._run, delegation_workspace_mode=self._del_mode)
            res, self._ancestors = chain[-1], chain[:-1]
            if (res.scope_key, res.parent_scope_key, res.readonly_source_scope_key) != (
                self._scope.scope_key,
                self._scope.parent_scope_key,
                self._scope.readonly_source_scope_key,
            ):
                self._scope = res
                if not self._plan_explicit:
                    self.mount_plan = self._plan_for(res)
            self._scope_resolved = True
        return self._scope

    @property
    def ref(self) -> WorkspaceRef | None:
        return WorkspaceRef(provider=self.manager.backend.backend_name, id=self._scope.scope_key)

    @property
    def recorded_output_paths(self) -> tuple[str, ...]:
        return tuple(sorted(self._recorded_outputs))

    @property
    def was_acquired(self) -> bool:
        return (
            self._acquired
            or self.manager.has_active_run(self._run.id)
            or (isinstance(self.manager, _sl.SandboxSessionManager) and self._run.id in self.manager.registered_contexts)
        )

    @property
    def is_persistent(self) -> bool:
        return self._scope.persistent

    async def working_dir(self) -> str:
        return "/workspace"

    async def realpath(self, path: str) -> str:
        raw = (path or "/workspace").strip()
        return posixpath.normpath(raw if raw.startswith("/") else f"/workspace/{raw}")

    def _assert_writable(self, root: VirtualRoot, action: str) -> None:
        if root != "workspace" or self.mount_plan.workspace_mount.read_only:
            raise WorkspaceReadOnlyError(f"/{root} 为只读目录或当前工作区为只读模式，禁止{action}")

    def _active_sbx(self) -> bool:
        if not isinstance(self.manager, _sl.SandboxSessionManager):
            return self.manager.has_active_run(self._run.id)
        return self.manager.has_active_scope(self._scope.scope_key, self._scope.readonly_source_scope_key)

    async def _has_ws(self) -> bool:
        if self._active_sbx() or self._sessions is None:
            return True
        await self._ensure_scope()
        keys = {k for k in (self._scope.scope_key, self._scope.readonly_source_scope_key, self._scope.parent_scope_key) if k} | {
            a.readonly_source_scope_key or a.scope_key for a in self._ancestors
        }
        with _tenant_ctx(self._scope.tenant_id):
            async with self._sessions() as db:
                rows = (await db.execute(select(_L.state, _L.snapshot_storage_key).where(_L.scope_key.in_(sorted(keys))))).all()
        return any(st in (_LS.ACTIVE, _LS.PROVISIONING, _LS.HIBERNATING) or bool(snap) for st, snap in rows)

    async def commit(self, *, expected_base_version: int | None = None) -> _sm.WorkspaceCommitResult:
        self._assert_writable("workspace", "提交修改")
        handle, cs = await self._acquire_handle(), self._settings.code_sandbox
        max_f, max_b = max(1, int(cs.workspace_max_files)), max(1, int(cs.workspace_max_bytes))
        async with self.manager.acquire_scope_lock(self._scope.scope_key) if isinstance(self.manager, _sl.SandboxSessionManager) else nullcontext():
            tmp = await asyncio.to_thread(_sl.new_snapshot_temp_path)
            try:
                await handle.storage.export_snapshot_tar_to_file(tmp)
                has_tar = await asyncio.to_thread(lambda: tmp.is_file() and tmp.stat().st_size > 0)
                m_sha, outputs = await asyncio.to_thread(_tar_manifest_sync, tmp, max_f, max_b) if has_tar else (hashlib.sha256(b"").hexdigest(), ())
                self._recorded_outputs.update(outputs)
                if self._sessions is None:
                    if expected_base_version is not None and self._local_ver != (exp_v := int(expected_base_version)):
                        raise _sm.WorkspaceVersionConflictError(
                            f"工作区版本冲突：期望 {exp_v}，实际 {self._local_ver}", expected_version=exp_v, actual_version=self._local_ver
                        )
                    self._local_ver += 1
                    return _sm.WorkspaceCommitResult(self._local_ver, m_sha, outputs, self.mount_plan.node_affinity)
                new_ver = await _upload_tar_and_advance_version(
                    self._sessions,
                    scope=self._scope,
                    provider=self.manager.backend.backend_name,
                    expected_version=expected_base_version,
                    manifest_sha256=m_sha,
                    tar_path=tmp if has_tar else None,
                    settings=self._settings,
                    node_id=self.mount_plan.node_affinity,
                )
                return _sm.WorkspaceCommitResult(new_ver, m_sha, outputs, self.mount_plan.node_affinity)
            finally:
                await _sl.unlink_quiet(tmp)

    async def synchronize_pending_child_merges(self) -> list[_sm.IsolatedWorkspaceCommitResult]:
        return []

    def _eff_constraints(self, extra: _sm.SandboxExecutionConstraints | None = None) -> _sm.SandboxExecutionConstraints:
        cs, bc, lim = self._settings.code_sandbox, self._base_c, self.mount_plan.limits
        cpu_d, mem_d = (float(lim.cpus), int(lim.memory_mib)) if self._plan_explicit else (float(cs.platform_max_cpus), int(cs.platform_max_memory_mib))
        base = _sm.SandboxExecutionConstraints(
            max(1, int(lim.timeout_seconds)),
            not bool(self.mount_plan.network_deny),
            float(bc.max_cpu_cores) if (bc and bc.max_cpu_cores and bc.max_cpu_cores > 0) else cpu_d,
            int(bc.max_memory_mb) if (bc and bc.max_memory_mb and bc.max_memory_mb > 0) else mem_d,
            self._del_mode,
        )
        base = _sm.intersect_sandbox_execution_constraints(base, bc) or base
        return (
            _sm.intersect_sandbox_execution_constraints(base, extra if extra is not None else (self._rt_c_provider() if self._rt_c_provider else None)) or base
        )

    async def _acquire_handle(
        self, *, extra_constraints: _sm.SandboxExecutionConstraints | None = None, require_verified_contract: bool = False
    ) -> _sl.ManagedSandboxHandle:
        await self._ensure_scope()
        eff_c = self._eff_constraints(extra_constraints)
        eff_cs, eff_ws = _sm.narrow_code_sandbox_settings(self._settings.code_sandbox, eff_c), eff_c.workspace_mode or self._del_mode
        ws_eff = resolve_effective_workspace_mode(getattr(self._run, "workspace_mode", None), delegation_workspace_mode=eff_ws)
        spec = _sm.resolve_sandbox_resource_spec(eff_cs)
        req_c = _sm.ProvisionedSandboxContract(
            int(self._scope.tenant_id),
            int(self._scope.owner_id),
            str(self._scope.scope_key),
            bool(self._scope.workspace_readonly or ws_eff == _WM.READONLY.value),
            bool(eff_cs.enable_network_deny_policy),
            float(spec.cpus),
            int(spec.memory_mib),
        )
        if (
            (h := self._cached_handle)
            and self.manager.has_active_run(self._run.id)
            and (time.monotonic() - self._cached_at) < _HANDLE_CACHE_TTL
            and self.manager.run_skill_revision(self._run.id) == self._cached_sk_rev
        ):
            net_ok = (not eff_cs.enable_network_deny_policy) or await _sl.check_compute_network_deny_satisfied(h.compute)
            enf = bool(require_verified_contract or extra_constraints or self._rt_c_provider or isinstance(self.manager, _sl.SandboxSessionManager))
            c_ok = (
                h.provisioned_contract.is_reusable_for(
                    req_c,
                    max_allowed_cpus=float(eff_cs.platform_max_cpus),
                    max_allowed_memory_mib=int(eff_cs.platform_max_memory_mib),
                    check_skill_mounts=False,
                )
                if h.provisioned_contract
                else (not enf)
            )
            if c_ok and net_ok:
                return h
            self._cached_handle, self._cached_at = None, 0.0
        h = await self.manager.acquire_for_run(self._sessions, self._run, replace(self._settings, code_sandbox=eff_cs), delegation_workspace_mode=eff_ws)
        if eff_cs.enable_network_deny_policy:
            await _sl.assert_compute_network_deny_satisfied(h.compute)
        self._acquired, self._cached_handle, self._cached_at, self._cached_sk_rev = True, h, time.monotonic(), self.manager.run_skill_revision(self._run.id)
        return h

    async def _resolve_virtual_target(self, path: str) -> tuple[VirtualRoot, str, Any]:
        root, rel = parse_sandbox_virtual_path(path)
        if root == "root":
            return root, "", "root"
        if root == "input" and self._sessions and isinstance(self.manager, _sl.SandboxSessionManager):
            if self._v_inputs is None:
                self._v_inputs = dict(
                    await _sl.resolve_sandbox_input_artifacts(self._sessions, self._run, max_input_bytes=self._settings.code_sandbox.max_input_bytes)
                )
            if not rel:
                return (root, "", self._v_inputs) if (self._v_inputs or not self._active_sbx()) else (root, "", None)
            if (art := self._v_inputs.get(rel)) is not None:
                return root, rel, art
            if not self._active_sbx():
                raise FileNotFoundError(path)
        elif root == "skills" and self._sessions and isinstance(self.manager, _sl.SandboxSessionManager):
            rev = self.manager.run_skill_revision(self._run.id)
            if self._sk_mounts is None or self._sk_mounts_rev != rev:
                self._sk_mounts, self._sk_mounts_rev = await self.manager.load_skill_mounts(self._sessions, self._run, self._settings), rev
            if not rel:
                return (root, "", self._sk_mounts) if (self._sk_mounts or not self._active_sbx()) else (root, "", None)
            p0, sub = (rel.split("/", 1) + [""])[:2]
            if (m := self._sk_mounts.get(p0)) is not None and m.host_dir.is_dir():
                return root, rel, (m, sub)
            if m is None and not self._active_sbx():
                raise FileNotFoundError(path)
        elif root == "workspace" and not await self._has_ws():
            return root, rel, "empty_ws"
        return root, rel, None

    def _merge_dirs(self, entries: Mapping[str, FileEntry], rel: str) -> list[FileEntry]:
        merged, pre = dict(entries), (f"{rel}/" if rel else "")
        for k in self._known_dirs:
            if (not pre or k.startswith(pre)) and (rem := k[len(pre) :]):
                top = rem.split("/", 1)[0]
                merged.setdefault(top, FileEntry(name=top, path=f"/workspace/{f'{rel}/{top}' if rel else top}", is_dir=True, size=None))
        return [merged[k] for k in sorted(merged)]

    async def exists(self, path: str) -> bool:
        try:
            await self.stat(path)
            return True
        except (FileNotFoundError, PermissionError, ValueError):
            return False

    async def stat(self, path: str) -> FileEntry:
        try:
            root, rel, hit = await self._resolve_virtual_target(path)
        except ValueError as exc:
            raise FileNotFoundError(str(exc)) from None
        if root == "root" or not rel:
            return FileEntry(name="/" if root == "root" else root, path="/" if root == "root" else f"/{root}", is_dir=True, size=None)
        if hit == "empty_ws":
            if rel in self._known_dirs:
                return FileEntry(name=PurePosixPath(rel).name, path=f"/workspace/{rel}", is_dir=True, size=None)
            raise FileNotFoundError(path)
        if root == "input" and hit is not None:
            return FileEntry(name=rel, path=f"/input/{rel}", is_dir=False, size=int(getattr(hit, "byte_size", 0) or 0))
        if root == "skills" and hit is not None:
            if (e := await asyncio.to_thread(stat_local_skill_entry_sync, hit[0].host_dir, hit[0].name, hit[1])) is not None:
                return e
            raise FileNotFoundError(path)
        try:
            direct = await (await self._acquire_handle()).storage.stat_entry(root, rel)
        except Exception:
            self._cached_handle, self._cached_at = None, 0.0
            raise
        if direct is not None:
            return FileEntry(name=PurePosixPath(rel).name, path=f"/{root}/{rel}", is_dir=direct[0], size=None if direct[0] else direct[1])
        if rel in self._known_dirs:
            return FileEntry(name=PurePosixPath(rel).name, path=f"/{root}/{rel}", is_dir=True, size=None)
        raise FileNotFoundError(path)

    async def list_dir(self, path: str) -> Sequence[FileEntry]:
        root, rel, hit = await self._resolve_virtual_target(path)
        if root == "root":
            return [FileEntry(name=r, path=f"/{r}", is_dir=True, size=None) for r in ("workspace", "input", "skills")]
        if hit == "empty_ws":
            if not rel or rel in self._known_dirs:
                return self._merge_dirs({}, rel)
            raise FileNotFoundError(path)
        if root == "input" and hit is not None:
            if rel:
                raise NotADirectoryError(path)
            return [FileEntry(name=n, path=f"/input/{n}", is_dir=False, size=int(getattr(hit[n], "byte_size", 0) or 0)) for n in sorted(hit)]
        if root == "skills" and hit is not None:
            return (
                [FileEntry(name=n, path=f"/skills/{n}", is_dir=True, size=None) for n in sorted(hit)]
                if not rel
                else await asyncio.to_thread(list_local_skill_dir_sync, hit[0].host_dir, hit[0].name, hit[1])
            )
        remote = (await self._acquire_handle()).storage
        entries, pre = await remote.list_entries(root), (f"{rel}/" if rel else "")
        if rel:
            if any(e.path == rel for e in entries):
                raise NotADirectoryError(path)
            if not (any(e.path.startswith(pre) for e in entries) or rel in self._known_dirs or (await remote.stat_entry(root, rel) or (False,))[0]):
                raise FileNotFoundError(path)
        ch: dict[str, FileEntry] = {}
        for e in entries:
            if (not pre or e.path.startswith(pre)) and (rem := e.path[len(pre) :]):
                if "/" in rem:
                    d = rem.split("/", 1)[0]
                    ch.setdefault(d, FileEntry(name=d, path=f"/{root}/{f'{rel}/{d}' if rel else d}", is_dir=True, size=None))
                else:
                    ch[rem] = FileEntry(name=rem, path=f"/{root}/{e.path}", is_dir=False, size=e.byte_size)
        return self._merge_dirs(ch, rel) if root == "workspace" else [ch[k] for k in sorted(ch)]

    async def read_bytes(self, path: str) -> bytes:
        async with self.open_readable_file(path) as local_p:
            return await asyncio.to_thread(local_p.read_bytes)

    @asynccontextmanager
    async def open_readable_file(self, path: str, *, max_bytes: int | None = None) -> AsyncGenerator[Path, None]:
        root, rel, hit = await self._resolve_virtual_target(path)
        if root == "root" or not rel:
            raise IsADirectoryError(path)
        if hit == "empty_ws":
            raise FileNotFoundError(path)
        if root == "skills" and hit is not None:
            if not hit[1]:
                raise IsADirectoryError(path)

            def _probe() -> Path:
                fd, res = open_local_skill_file_sync(hit[0].host_dir, hit[0].name, hit[1], max_bytes=max_bytes)
                os.close(fd)
                return res

            yield await asyncio.to_thread(_probe)
            return
        tmp = await asyncio.to_thread(_tmp_read, Path(rel).suffix)
        try:
            if root == "input" and hit is not None:
                lim = min(self._settings.code_sandbox.max_input_bytes, max_bytes) if max_bytes is not None else self._settings.code_sandbox.max_input_bytes
                bsz, sha = int(getattr(hit, "byte_size", 0) or 0), getattr(hit, "sha256", None)
                if max_bytes is not None and bsz > max_bytes:
                    raise ValueError(f"输入文件超过大小上限（{max_bytes} B）：{rel}")
                await _sl.stream_blob_to_file(
                    str(hit.storage_key),
                    tmp,
                    max_bytes=lim,
                    expected_sha256=sha,
                    expected_size=bsz if sha else None,
                    settings=self._settings.artifact,
                    label=f"输入文件 {rel}",
                )
            else:
                await (await self._acquire_handle()).storage.copy_file_to_local(rel, tmp, root=root, max_bytes=max_bytes)
            yield tmp
        finally:
            await _sl.unlink_quiet(tmp)

    def _track_ws_write(self, rel: str) -> None:
        if rel.startswith("output/"):
            self._recorded_outputs.add(rel)
        if "/" in rel and (p := str(PurePosixPath(rel).parent)) not in ("", "."):
            self._known_dirs.add(p)

    async def write_bytes(self, path: str, data: bytes) -> None:
        root, rel = parse_sandbox_virtual_path(path)
        self._assert_writable(root, "写入")
        if not rel:
            raise IsADirectoryError(path)
        if len(data) > _sm.MAX_WORKSPACE_TEXT_BYTES * 8:
            raise ValueError(f"写入文件超出容量上限：{path}")
        await (await self._acquire_handle()).storage.write_bytes(rel, data, append=False)
        self._track_ws_write(rel)

    async def make_dir(self, path: str) -> None:
        root, rel = parse_sandbox_virtual_path(path)
        self._assert_writable(root, "创建目录")
        if rel:
            parts = rel.split("/")
            self._known_dirs.update("/".join(parts[:i]) for i in range(1, len(parts) + 1))
            await (await self._acquire_handle()).storage.make_dir(rel)

    async def remove(self, path: str) -> None:
        root, rel = parse_sandbox_virtual_path(path)
        self._assert_writable(root, "删除")
        if not rel:
            raise ValueError("不允许删除工作区根目录")
        pre, remote = f"{rel}/", (await self._acquire_handle()).storage
        try:
            await remote.delete_file(rel)
            self._recorded_outputs.discard(rel)
        except (FileNotFoundError, ValueError):
            nested = [e.path for e in await remote.list_entries("workspace") if e.path.startswith(pre)]
            if not nested and rel not in self._known_dirs and not (await remote.stat_entry("workspace", rel) or (False,))[0]:
                raise FileNotFoundError(path) from None
            for child in nested:
                await remote.delete_file(child)
            self._known_dirs = {d for d in self._known_dirs if d != rel and not d.startswith(pre)}
            self._recorded_outputs.difference_update({p for p in self._recorded_outputs if p == rel or p.startswith(pre)})

    async def move(self, src: str, dst: str, *, overwrite: bool = True) -> None:
        (sr, srel), (dr, drel) = parse_sandbox_virtual_path(src), parse_sandbox_virtual_path(dst)
        if sr != "workspace" or dr != "workspace":
            raise WorkspaceReadOnlyError("仅允许在 /workspace 内移动文件")
        self._assert_writable("workspace", "移动文件")
        if not srel or not drel:
            raise ValueError("源路径或目标路径不能为根目录")
        await (await self._acquire_handle()).storage.move_file(srel, drel, overwrite=overwrite)
        self._recorded_outputs.discard(srel)
        self._track_ws_write(drel)

    async def _run_command(self, command: WorkspaceCommand, *, cwd: str, shell: bool, env: Mapping[str, str] | None, timeout: float | None) -> CommandResult:
        if shell:
            if not isinstance(command, str):
                raise TypeError("shell=True requires a string command")
            cmdline = command
        else:
            if isinstance(command, (str, bytes)) or not isinstance(command, Sequence) or not command:
                raise (TypeError if isinstance(command, (str, bytes)) or not isinstance(command, Sequence) else ValueError)("invalid command argv")
            cmdline = shlex.join(str(p) for p in command)
        croot, crel = parse_sandbox_virtual_path(cwd)
        if croot != "workspace":
            raise WorkspaceReadOnlyError("命令工作目录必须位于 /workspace 内")
        if timeout is not None and (timeout <= 0 or timeout != timeout):
            raise ValueError("timeout must be a positive finite number")
        eff_c, cap = self._eff_constraints(), max(1, int(self._settings.code_sandbox.timeout_seconds))
        run_t = getattr(self._run, "tool_timeout_seconds", None)
        max_t = min(max(1, int(run_t)), cap) if isinstance(run_t, int) and run_t > 0 else cap
        max_t = min(max_t, int(eff_c.timeout_seconds)) if eff_c.timeout_seconds and eff_c.timeout_seconds > 0 else max_t
        eff_t = min(max(1, int(timeout)), max_t) if timeout is not None else max_t
        h = await self._acquire_handle(extra_constraints=eff_c, require_verified_contract=True)
        try:
            res = await h.compute.execute(
                ComputeExecRequest("bash", cmdline, f"/workspace/{crel}" if crel else "/workspace", eff_t, dict(env) if env else None)
            )
        except TimeoutError as exc:
            bg, be_name = getattr(self.manager.backend, "supports_background_commands", None), getattr(self.manager.backend, "backend_name", "")
            allow_bg = bool(bg) if bg is not None else (self.mount_plan.allow_background_commands or be_name == "opensandbox")
            hint = (
                "如需运行更长任务，请改用 start_command 后台启动并用 check_command 查询进度。"
                if allow_bg
                else "当前沙箱后端不支持后台命令，请拆分任务或优化耗时后重试。"
            )
            raise WorkspaceTimeoutError(
                f"沙箱命令执行超时（{eff_t}s；当前单次上限 {max_t}s）。{hint}",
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
    ws: Workspace = AuthorityWorkspace(
        Workspace(backend), authority="operator", path_authority={"/input": "user", "/skills": "user", "/workspace": "none", **(skill_path_authority or {})}
    )
    return ReadOnlyWorkspace(ws) if readonly else ws


class SandboxWorkspaceCapability(AbstractCapability[Any]):
    def __init__(self, workspace: Workspace, *, backend: SandboxWorkspaceBackend | None = None) -> None:
        self.workspace, self._backend = workspace, backend

    @property
    def is_writable(self) -> bool:
        return not isinstance(self.workspace, ReadOnlyWorkspace)

    @property
    def was_acquired(self) -> bool:
        return self._backend.was_acquired if self._backend else True

    @property
    def is_persistent(self) -> bool:
        return self._backend.is_persistent if self._backend else True

    @property
    def mount_plan(self) -> _sm.MountPlan | None:
        return self._backend.mount_plan if self._backend else None

    @property
    def manager(self) -> _sl.SandboxSessionManager | None:
        return self._backend.manager if self._backend else None

    @property
    def recorded_output_paths(self) -> tuple[str, ...]:
        return self._backend.recorded_output_paths if self._backend else ()

    async def commit(self, *, expected_base_version: int | None = None) -> _sm.WorkspaceCommitResult | None:
        return await self._backend.commit(expected_base_version=expected_base_version) if self._backend else None

    async def synchronize_pending_child_merges(self) -> list[_sm.IsolatedWorkspaceCommitResult]:
        return []

    @asynccontextmanager
    async def open_readable_file(self, path: str, *, max_bytes: int | None = None) -> AsyncGenerator[Path, None]:
        if self._backend is None:
            raise ValueError("未绑定沙箱工作区后端")
        async with self._backend.open_readable_file(path, max_bytes=max_bytes) as local_p:
            yield local_p

    def get_workspace(self, ctx: RunContext[Any], *, ref: WorkspaceRef | None = None) -> Workspace:
        del ctx, ref
        return self.workspace
