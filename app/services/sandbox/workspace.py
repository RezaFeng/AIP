"""基于 pydantic_ai.workspaces 的会话沙箱工作区适配器与无冲突子代理交付发布。"""

from __future__ import annotations
import asyncio
from collections.abc import AsyncGenerator, Awaitable, Callable, Generator, Mapping, Sequence
from contextlib import asynccontextmanager, contextmanager, nullcontext, suppress
from contextvars import ContextVar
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
from loguru import logger
from pydantic_ai.capabilities import AbstractCapability
from pydantic_ai.tools import RunContext
import pydantic_ai.workspaces as _pw
from sqlalchemy import select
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
from app.models.sandbox import SandboxLease
from app.services.artifacts.access import load_owned_ready_artifacts_map
from app.services.artifacts.blob import BlobIntegrityError, read_blob
from app.services.artifacts.store import list_run_ready_deliverables_by_source
from app.services.sandbox.compute import ComputeExecRequest
import app.services.sandbox.lifecycle as _sl
import app.services.sandbox.mounts as _sm
from app.services.sandbox.storage import list_local_skill_dir_sync, open_local_skill_file_sync, stat_local_skill_entry_sync

_L, _LS, _R, _RS, _WM, _RF = SandboxLease, SandboxLeaseState, AgentRun, RunState, AgentWorkspaceMode, RunCallFailure
type _SESSIONS = async_sessionmaker[AsyncSession]
type _DB = AsyncSession
type _CFG = AppSettings
_HANDLE_CACHE_TTL, _SAFE_TAG_RE = 30.0, re.compile(r"[^a-zA-Z0-9_-]+")
VirtualRoot = Literal["root", "workspace", "input", "skills"]
AuthorityLevel = Literal["operator", "user", "none"]
SkillAuthorityLoader = Callable[[_DB, AgentRun], Awaitable[Mapping[str, AuthorityLevel]]]
_SKILL_AUTHORITY_LOADER: PluginSlot[SkillAuthorityLoader] = PluginSlot("sandbox.workspace.skill_authority_loader")
_VROOTS = (
    ("/workspace", "workspace", _sm.normalize_workspace_relpath),
    ("/input", "input", _sm.normalize_input_relpath),
    ("/skills", "skills", _sm.normalize_skill_relpath),
)
register_skill_authority_loader = _SKILL_AUTHORITY_LOADER.set


_FILE_READ: ContextVar[Callable[[bytes], None] | None] = ContextVar("file_read", default=None)
_TEXT_WRITE: ContextVar[Callable[[bytes], None] | None] = ContextVar("text_write", default=None)


@contextmanager
def observe_file_io(read: Callable[[bytes], None], callback: Callable[[bytes], None]) -> Generator[None]:
    """仅观察当前 SDK 调用已读取和成功写入的字节。"""
    read_token = _FILE_READ.set(read)
    token = _TEXT_WRITE.set(callback)
    try:
        yield
    finally:
        _TEXT_WRITE.reset(token)
        _FILE_READ.reset(read_token)


_COMMAND_INPUTS: ContextVar[tuple[str, ...]] = ContextVar("command_inputs", default=())


@contextmanager
def command_inputs(ids: Sequence[str] | None) -> Generator[None]:
    """Scope explicit input selection to this SDK command, including its workspace callbacks."""
    token = _COMMAND_INPUTS.set(tuple(ids or ()))
    try:
        yield
    finally:
        _COMMAND_INPUTS.reset(token)


async def resolve_run_skill_path_authority(db: _DB, run: AgentRun) -> dict[str, AuthorityLevel]:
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


def _tar_manifest_sync(tar_path: Path, max_f: int, max_b: int) -> tuple[str, tuple[str, ...]]:
    ms = list(_sm.iter_tar_gz_members_sync(tar_path, max_files=max_f, max_bytes=max_b))
    m_sha = _sm.compute_manifest_sha256((c, hashlib.sha256(d).hexdigest(), sz) for c, sz, d in ms)
    return m_sha, tuple(sorted(c for c, _, _ in ms if c.startswith("output/")))


def _dentry(name: str, path: str) -> _pw.FileEntry:
    return _pw.FileEntry(name=name, path=path, is_dir=True, size=None)


async def load_committed_run_deliverable_blobs(
    db: _DB, *, run_id: str, owner_id: int, declared_output_paths: Sequence[str] = ()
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
    db: _DB, child_run: AgentRun, *, declared_output_paths: Sequence[str] = (), now: datetime | None = None
) -> dict[str, Any] | None:
    if not (child_run.parent_run_id and child_run.workspace_mode == _WM.ISOLATED.value and child_run.space_id is None):
        return None
    target_scope_key: str | None = None
    if (parent_run := await db.get(_R, child_run.parent_run_id)) and parent_run.is_deleted == 0 and int(parent_run.tenant_id) == int(child_run.tenant_id):
        c_sc = (await _sl.resolve_sandbox_scope_chain_from_db(db, child_run))[-1]
        p_sc = (await _sl.resolve_sandbox_scope_chain_from_db(db, parent_run))[-1]
        cand_k = c_sc.parent_scope_key or p_sc.readonly_source_scope_key or p_sc.scope_key
        if cand_k and cand_k != c_sc.scope_key:
            target_scope_key = cand_k
    rmap = await list_run_ready_deliverables_by_source(db, run_id=child_run.id, owner_id=int(child_run.owner_id))
    artifact_ids = sorted({str(m["artifact_id"]) for m in rmap.values() if m.get("artifact_id")})
    eff_declared = [str(p) for p in declared_output_paths if isinstance(p, str) and p.strip()] or sorted(p for p, _ in rmap)
    upd = (now or shanghai_now(naive=True)).isoformat()
    ep, cp, pr = int(child_run.lease_epoch or 0), child_run.checkpoint_id, child_run.parent_run_id
    return _sm.build_isolated_merge_metadata(
        status="pending",
        parent_run_id=pr,
        checkpoint_id=cp,
        lease_epoch=ep,
        target_scope_key=target_scope_key,
        artifact_ids=artifact_ids,
        declared_output_paths=eff_declared,
        attempts=0,
        updated_at=upd,
    )


async def _latest_delivery_event(db: _DB, run_id: str, *, for_update: bool = False) -> AgentRunEvent | None:
    stmt = (
        select(AgentRunEvent)
        .where(AgentRunEvent.run_id == run_id, AgentRunEvent.event_type == RunEventType.DELIVERY_COMPLETED, AgentRunEvent.is_deleted == 0)
        .order_by(AgentRunEvent.sequence.desc())
        .limit(1)
    )
    return await db.scalar(stmt.with_for_update() if for_update else stmt)


async def _persist_merge_event_meta(sessions: _SESSIONS, run_id: str, updater: Callable[[dict[str, Any]], dict[str, Any]]) -> dict[str, Any] | None:
    with system_cross_tenant_scope("sandbox_persist_merge_event") if get_tenant_scope().mode == TenantScopeMode.UNSET else nullcontext():
        async with sessions.begin() as db:
            if (ev := await _latest_delivery_event(db, run_id, for_update=True)) is None:
                return None
            details = dict(ev.details) if isinstance(ev.details, Mapping) else {}
            prev = dict(raw) if isinstance((raw := details.get("isolated_workspace_merge")), Mapping) else {}
            new_meta = updater(prev)
            ev.details = {**details, "isolated_workspace_merge": new_meta}
            await db.flush()
            return new_meta


async def read_isolated_workspace_merge_state(db: _DB, run_id: str, *, checkpoint_id: str | None = None) -> dict[str, Any] | None:
    if (ev := await _latest_delivery_event(db, run_id)) is not None and isinstance(ev.details, Mapping):
        if isinstance((raw := ev.details.get("isolated_workspace_merge")), Mapping):
            return dict(raw)
    if not ((child := await db.get(_R, run_id)) and child.parent_run_id and child.workspace_mode == _WM.ISOLATED.value):
        return None
    rmap = await list_run_ready_deliverables_by_source(db, run_id=child.id, owner_id=int(child.owner_id))
    paths = sorted({p for p, _ in rmap})
    aids = sorted({str(m["artifact_id"]) for m in rmap.values() if m.get("artifact_id")})
    st, upd = ("merged" if child.state == _RS.COMPLETED else "pending"), (child.update_time or shanghai_now(naive=True)).isoformat()
    cp, ep, pr = checkpoint_id or child.checkpoint_id, int(child.lease_epoch or 0), child.parent_run_id
    return _sm.build_isolated_merge_metadata(
        status=st, parent_run_id=pr, checkpoint_id=cp, lease_epoch=ep, merged_paths=paths, artifact_ids=aids, updated_at=upd
    )


async def mark_isolated_workspace_merge_pending_retry(
    sessions: _SESSIONS,
    run_id: str,
    *,
    parent_run_id: str | None = None,
    checkpoint_id: str | None = None,
    lease_epoch: int | None = None,
    target_scope_key: str | None = None,
    declared_output_paths: Sequence[str] = (),
    error: BaseException | str = "",
    expected_attempt_token: str | None = None,
) -> dict[str, Any] | None:
    del expected_attempt_token
    err = f"{type(error).__name__}: {error}" if isinstance(error, BaseException) else str(error)
    upd = shanghai_now(naive=True).isoformat()

    def _update(prev: dict[str, Any]) -> dict[str, Any]:
        return _sm.build_isolated_merge_metadata(
            status="pending_retry",
            parent_run_id=parent_run_id or prev.get("parent_run_id"),
            checkpoint_id=checkpoint_id or prev.get("checkpoint_id"),
            lease_epoch=lease_epoch if lease_epoch is not None else prev.get("lease_epoch"),
            target_scope_key=target_scope_key or prev.get("target_scope_key"),
            artifact_ids=prev.get("artifact_ids") or (),
            declared_output_paths=declared_output_paths or prev.get("declared_output_paths") or (),
            attempts=int(prev.get("attempts") or 0) + 1,
            last_error=err,
            updated_at=upd,
        )

    persisted = await _persist_merge_event_meta(sessions, run_id, _update)
    if persisted is not None:
        return persisted
    return _update({})


async def _commit_deliverable_blobs_via_snapshot(
    sessions: _SESSIONS,
    *,
    child_run: AgentRun,
    parent_scope: _sl.SandboxScope,
    active_manager: _sl.SandboxSessionManager,
    blobs: Sequence[_sm.CommittedDeliverableBlob],
    skipped_paths: Sequence[str],
    conflict_policy: Literal["save_conflict_copy", "reject"],
    expected_parent_base_version: int | None,
    declared_output_paths: Sequence[str] = (),
    settings: _CFG,
) -> _sm.IsolatedWorkspaceCommitResult:
    del declared_output_paths
    max_b, max_f = max(1, int(settings.code_sandbox.workspace_max_bytes)), max(1, int(settings.code_sandbox.workspace_max_files))
    safe_tag = _SAFE_TAG_RE.sub("", child_run.thread_id or child_run.id)[:8] or "sub"
    loaded_blobs: list[tuple[str, _sm.CommittedDeliverableBlob, bytes]] = []
    seen_rels: set[str] = set()
    for blob in blobs:
        clean_rel = _sm.normalize_workspace_relpath(blob.source_path, allow_root=False, strip_prefix=True)
        if clean_rel in seen_rels:
            continue
        seen_rels.add(clean_rel)
        data = await read_blob(blob.storage_key, expected_sha256=blob.sha256, expected_size=int(blob.byte_size), max_bytes=max_b, settings=settings.artifact)
        loaded_blobs.append((clean_rel, blob, data))
    if not loaded_blobs:
        return _sm.IsolatedWorkspaceCommitResult(child_run.id, child_run.parent_run_id, (), skipped_paths=tuple(skipped_paths), merge_status="merged")
    target_k = parent_scope.scope_key

    def _resolve_dest(clean_rel: str, data: bytes, existing_bytes: bytes | None, cur_ver: int) -> tuple[str, tuple[str, str] | None]:
        dst = isolated_subagent_output_path(child_run.id, clean_rel)
        if existing_bytes is None or existing_bytes == data:
            return dst, None
        if conflict_policy == "reject":
            raise _sm.WorkspaceVersionConflictError(f"父工作区已存在不同内容的同名文件：{dst}", expected_version=cur_ver, actual_version=cur_ver)
        p = PurePosixPath(dst)
        cand = str(p.with_name(f"{p.stem}__subagent_{safe_tag}{p.suffix}"))
        return cand, (dst, cand)

    async with active_manager.acquire_scope_lock(target_k):
        with tenant_scope(parent_scope.tenant_id):
            async with sessions() as db:
                pl = await db.scalar(select(_L).where(_L.scope_key == target_k))
        if pl and pl.state in (_LS.HIBERNATING, _LS.PROVISIONING):
            raise _sm.SandboxExecutionError(_RF.REMOTE_ERROR, "父工作区沙箱正在休眠或创建中，请稍后重试")
        cur_ver = int(pl.workspace_version or 0) if pl else 0
        if expected_parent_base_version is not None and cur_ver != (exp_v := int(expected_parent_base_version)):
            raise _sm.WorkspaceVersionConflictError(f"父工作区版本冲突：期望 {exp_v}，实际 {cur_ver}", expected_version=exp_v, actual_version=cur_ver)
        comp, store, fresh = None, None, False
        if pl and pl.state == _LS.ACTIVE and pl.sandbox_id:
            if (h := active_manager.find_active_handle(target_k, pl.sandbox_id)) is not None:
                comp, store = h.compute, h.storage
            else:
                con = _sm.ProvisionedSandboxContract.from_dict(pl.provisioned_contract_json if isinstance(pl.provisioned_contract_json, Mapping) else None)
                if (comp := await active_manager.backend.connect(pl.sandbox_id, provisioned_contract=con)) is not None:
                    fresh, store = (
                        True,
                        _sl.open_backend_storage(active_manager.backend, comp, scope_key=target_k, lock_registry=active_manager.path_lock_registry),
                    )
        base_tmp, out_tmp = None, await asyncio.to_thread(_sl.new_snapshot_temp_path)
        committed_paths: list[str] = []
        conflict_paths: list[tuple[str, str]] = []
        try:
            if store is not None:
                existing_set = {e.path for e in await store.list_entries("workspace")}

                async def _read_existing(rel_p: str) -> bytes | None:
                    if rel_p not in existing_set:
                        return None
                    probe_tmp = await asyncio.to_thread(_sl.new_snapshot_temp_path)
                    try:
                        await store.copy_file_to_local(rel_p, probe_tmp, root="workspace", max_bytes=max_b)
                        return await asyncio.to_thread(probe_tmp.read_bytes)
                    finally:
                        await _sl.unlink_quiet(probe_tmp)

                for clean_rel, _, data in loaded_blobs:
                    if clean_rel in existing_set and await _read_existing(clean_rel) == data:
                        continue
                    dst_key = isolated_subagent_output_path(child_run.id, clean_rel)
                    existing_bytes = await _read_existing(dst_key)
                    dst, conflict = _resolve_dest(clean_rel, data, existing_bytes, cur_ver)
                    if existing_bytes != data or conflict is not None:
                        await store.write_bytes(dst, data, append=False)
                        committed_paths.append(dst)
                    if conflict is not None:
                        conflict_paths.append(conflict)
                await store.export_snapshot_tar_to_file(out_tmp)
                m_sha, _ = await asyncio.to_thread(_tar_manifest_sync, out_tmp, max_f, max_b)
            else:
                existing_map: dict[str, bytes] = {}
                if pl and pl.snapshot_storage_key:
                    base_tmp = await _sl.download_snapshot_to_temp(pl.snapshot_storage_key, snapshot_sha=pl.snapshot_sha256, max_bytes=max_b, settings=settings)
                    existing_map = {
                        c: d for c, _, d in await asyncio.to_thread(lambda p: list(_sm.iter_tar_gz_members_sync(p, max_files=max_f, max_bytes=max_b)), base_tmp)
                    }
                target_files: dict[str, bytes] = {}
                for clean_rel, _, data in loaded_blobs:
                    if existing_map.get(clean_rel) == data:
                        continue
                    dst_key = isolated_subagent_output_path(child_run.id, clean_rel)
                    existing_bytes = existing_map.get(dst_key)
                    dst, conflict = _resolve_dest(clean_rel, data, existing_bytes, cur_ver)
                    if existing_bytes != data or conflict is not None:
                        target_files[dst] = data
                        committed_paths.append(dst)
                    if conflict is not None:
                        conflict_paths.append(conflict)
                _, m_sha, _ = await asyncio.to_thread(_sm.merge_tar_gz_files_sync, base_tmp, target_files, out_tmp, max_files=max_f, max_bytes=max_b)
            nv = await _sl.upload_tar_and_advance_version(
                sessions, parent_scope, active_manager.backend.backend_name, cur_ver, m_sha, out_tmp, settings, hibernate=(store is None)
            )
            aids = tuple(b.artifact_id for _, b, _ in loaded_blobs)
            return _sm.IsolatedWorkspaceCommitResult(
                child_run.id,
                child_run.parent_run_id,
                tuple(sorted(committed_paths)),
                tuple(conflict_paths),
                tuple(skipped_paths),
                nv,
                m_sha,
                True,
                aids,
                "merged",
            )
        finally:
            await _sl.unlink_quiet(base_tmp)
            await _sl.unlink_quiet(out_tmp)
            if fresh and comp is not None:
                await _sl.release_backend_client(active_manager.backend, comp)


async def commit_isolated_run_deliverables_to_parent(
    sessions: _SESSIONS,
    run_id: str,
    *,
    manager: _sl.SandboxSessionManager | None = None,
    expected_checkpoint_id: str | None = None,
    declared_output_paths: Sequence[str] = (),
    attempt: AttemptRef | None = None,
    settings: _CFG | None = None,
    conflict_policy: Literal["save_conflict_copy", "reject"] = "save_conflict_copy",
    expected_parent_base_version: int | None = None,
    expected_lease_epoch: int | None = None,
) -> _sm.IsolatedWorkspaceCommitResult | None:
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
    if not (target_k := c_sc.parent_scope_key or p_sc.readonly_source_scope_key or p_sc.scope_key) or target_k == c_sc.scope_key:
        return _sm.IsolatedWorkspaceCommitResult(run_id, child.parent_run_id, (), skipped_paths=tuple(skipped))
    p_scope = replace(p_sc, scope_key=target_k, workspace_readonly=False)
    mgr = manager or _sl.SandboxSessionManager(backend=_sl.get_shared_sandbox_backend(active), settings=active, owns_backend=False)
    try:
        res = await _commit_deliverable_blobs_via_snapshot(
            sessions,
            child_run=child,
            parent_scope=p_scope,
            active_manager=mgr,
            blobs=blobs,
            skipped_paths=skipped,
            conflict_policy=conflict_policy,
            expected_parent_base_version=expected_parent_base_version,
            declared_output_paths=declared_output_paths,
            settings=active,
        )
    except Exception as exc:
        await mark_isolated_workspace_merge_pending_retry(
            sessions,
            child.id,
            parent_run_id=child.parent_run_id,
            checkpoint_id=expected_checkpoint_id or child.checkpoint_id,
            lease_epoch=int(child.lease_epoch or 0),
            target_scope_key=target_k,
            declared_output_paths=declared_output_paths,
            error=exc,
        )
        raise
    upd = shanghai_now(naive=True).isoformat()
    await _persist_merge_event_meta(
        sessions,
        child.id,
        lambda prev: _sm.build_isolated_merge_metadata(
            status="merged",
            parent_run_id=child.parent_run_id,
            checkpoint_id=expected_checkpoint_id or child.checkpoint_id,
            lease_epoch=int(child.lease_epoch or 0),
            target_scope_key=target_k,
            merged_paths=res.committed_paths,
            conflict_paths=res.conflict_paths,
            artifact_ids=res.artifact_ids,
            declared_output_paths=declared_output_paths or prev.get("declared_output_paths") or (),
            parent_version=res.parent_version,
            parent_manifest_sha256=res.parent_manifest_sha256,
            attempts=int(prev.get("attempts") or 0),
            last_error=None,
            updated_at=upd,
        ),
    )
    return res


async def reconcile_pending_isolated_workspace_commits(
    sessions: _SESSIONS,
    *,
    parent_run_id: str | None = None,
    parent_run: AgentRun | None = None,
    session_id: str | None = None,
    manager: _sl.SandboxSessionManager | None = None,
    settings: _CFG | None = None,
    include_pending: bool = False,
    limit: int = 50,
) -> list[_sm.IsolatedWorkspaceCommitResult]:
    active = settings or AppSettings()
    want_statuses = {"pending", "pending_retry", "retryable"} if (include_pending or parent_run_id is not None) else {"pending_retry", "retryable"}
    candidates: list[tuple[str, str | None, int, tuple[str, ...]]] = []
    with system_cross_tenant_scope("sandbox_reconcile_isolated_commits") if get_tenant_scope().mode == TenantScopeMode.UNSET else nullcontext():
        async with sessions() as db:
            p_run = parent_run
            if p_run is None and parent_run_id is not None:
                p_run = await db.get(_R, parent_run_id)
            if p_run is None or p_run.is_deleted != 0:
                return []
            p_sc = (await _sl.resolve_sandbox_scope_chain_from_db(db, p_run))[-1]
            parent_scope_key = p_sc.readonly_source_scope_key or p_sc.scope_key
            eff_sid = session_id or p_run.session_id
            conds: list[Any] = [
                _R.tenant_id == int(p_run.tenant_id),
                _R.is_deleted == 0,
                _R.parent_run_id.is_not(None),
                _R.workspace_mode == _WM.ISOLATED.value,
                _R.space_id.is_(None),
                _R.state == _RS.COMPLETED,
            ]
            conds.append((_R.session_id == eff_sid) if eff_sid else (_R.parent_run_id == p_run.id))
            rows = list((await db.scalars(select(_R).where(*conds).order_by(_R.create_time.asc(), _R.id.asc()).limit(max(1, int(limit))))).all())
            for child in rows:
                if (ev := await _latest_delivery_event(db, child.id)) is None or not isinstance(ev.details, Mapping):
                    continue
                if not isinstance((meta := ev.details.get("isolated_workspace_merge")), Mapping):
                    continue
                if str(meta.get("status") or "") not in want_statuses:
                    continue
                target_k = str(meta.get("target_scope_key") or "").strip()
                if not target_k:
                    c_sc = (await _sl.resolve_sandbox_scope_chain_from_db(db, child))[-1]
                    target_k = c_sc.parent_scope_key or ""
                if target_k != parent_scope_key:
                    continue
                decl = tuple(str(p) for p in (meta.get("declared_output_paths") or ()) if isinstance(p, str) and p.strip())
                candidates.append((child.id, meta.get("checkpoint_id") or child.checkpoint_id, int(child.lease_epoch or 0), decl))
    results: list[_sm.IsolatedWorkspaceCommitResult] = []
    for cid, ckpt, ep, decl in candidates:
        try:
            res = await commit_isolated_run_deliverables_to_parent(
                sessions,
                cid,
                manager=manager,
                expected_checkpoint_id=ckpt,
                declared_output_paths=decl,
                expected_lease_epoch=ep,
                settings=active,
            )
            if res is not None and res.committed:
                results.append(res)
        except Exception as exc:
            logger.warning("对账隔离子代理交付合并失败，已保留待重试状态 child_run_id={} err={}", cid, type(exc).__name__)
    return results


class SandboxWorkspaceBackend(
    _pw.WorkspaceBackend, _pw.SupportsFilesystem, _pw.SupportsCommands, _pw.SupportsMove, _pw.SupportsRealpath, _pw.SupportsRunInDirectory
):
    def __init__(
        self,
        *,
        manager: _sl.SandboxSessionManager,
        sessions: _SESSIONS,
        run: AgentRun,
        settings: _CFG,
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
        self._acquired, self._cached_handle, self._cached_at, self._cached_sk_rev, self._cached_hydrated = False, None, 0.0, -1, False
        self._v_inputs: dict[str, Any] | None = None
        self._sk_mounts: dict[str, _sm.SandboxSkillMount] | None = None
        self._sk_mounts_rev, self._local_ver = -1, 0

    def _plan_for(self, scope: _sl.SandboxScope) -> _sm.MountPlan:
        return _sl.resolve_scope_mount_plan(self.manager.backend, self._run, scope, self._settings.code_sandbox, delegation_workspace_mode=self._del_mode)

    async def _ensure_scope(self) -> _sl.SandboxScope:
        if not (self._scope_resolved or self._sessions is None or self._run.parent_run_id is None):
            chain = await _sl.resolve_sandbox_scope_chain_for_run(self._sessions, self._run, delegation_workspace_mode=self._del_mode)
            res, self._ancestors = chain[-1], chain[:-1]
            sc = self._scope
            if (res.scope_key, res.parent_scope_key, res.readonly_source_scope_key) != (sc.scope_key, sc.parent_scope_key, sc.readonly_source_scope_key):
                self._scope = res
                if not self._plan_explicit:
                    self.mount_plan = self._plan_for(res)
            self._scope_resolved = True
        return self._scope

    @property
    def ref(self) -> _pw.WorkspaceRef | None:
        return _pw.WorkspaceRef(provider=self.manager.backend.backend_name, id=self._scope.scope_key)

    @property
    def recorded_output_paths(self) -> tuple[str, ...]:
        return tuple(sorted(self._recorded_outputs))

    @property
    def was_acquired(self) -> bool:
        in_ctx = isinstance(self.manager, _sl.SandboxSessionManager) and self._run.id in self.manager.registered_contexts
        return self._acquired or self.manager.has_active_run(self._run.id) or in_ctx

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
            raise _pw.WorkspaceReadOnlyError(f"/{root} 为只读目录或当前工作区为只读模式，禁止{action}")

    def _parse_writable(self, path: str, action: str) -> str:
        root, rel = parse_sandbox_virtual_path(path)
        self._assert_writable(root, action)
        return rel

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
        with tenant_scope(self._scope.tenant_id) if get_tenant_scope().mode == TenantScopeMode.UNSET else nullcontext():
            async with self._sessions() as db:
                rows = (await db.execute(select(_L.state, _L.snapshot_storage_key).where(_L.scope_key.in_(sorted(keys))))).all()
        return any(st in (_LS.ACTIVE, _LS.PROVISIONING, _LS.HIBERNATING) or bool(snap) for st, snap in rows)

    async def commit(self, *, expected_base_version: int | None = None) -> _sm.WorkspaceCommitResult:
        self._assert_writable("workspace", "提交修改")
        handle, cs = await self._acquire_handle(hydrate=False), self._settings.code_sandbox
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
                tar = tmp if has_tar else None
                tar, na, bname = (tmp if has_tar else None), self.mount_plan.node_affinity, self.manager.backend.backend_name
                nv = await _sl.upload_tar_and_advance_version(self._sessions, self._scope, bname, expected_base_version, m_sha, tar, self._settings, node_id=na)
                return _sm.WorkspaceCommitResult(nv, m_sha, outputs, na)
            finally:
                await _sl.unlink_quiet(tmp)

    async def synchronize_pending_child_merges(self) -> list[_sm.IsolatedWorkspaceCommitResult]:
        if self._sessions is None or not isinstance(self.manager, _sl.SandboxSessionManager):
            return []
        return await reconcile_pending_isolated_workspace_commits(
            self._sessions, parent_run=self._run, manager=self.manager, settings=self._settings, include_pending=True
        )

    def _eff_constraints(self, extra: _sm.SandboxExecutionConstraints | None = None) -> _sm.SandboxExecutionConstraints:
        cs, bc, lim = self._settings.code_sandbox, self._base_c, self.mount_plan.limits
        cpu_d, mem_d = (float(lim.cpus), int(lim.memory_mib)) if self._plan_explicit else (float(cs.platform_max_cpus), int(cs.platform_max_memory_mib))
        cpu = float(bc.max_cpu_cores) if (bc and bc.max_cpu_cores and bc.max_cpu_cores > 0) else cpu_d
        mem = int(bc.max_memory_mb) if (bc and bc.max_memory_mb and bc.max_memory_mb > 0) else mem_d
        base = _sm.SandboxExecutionConstraints(max(1, int(lim.timeout_seconds)), not bool(self.mount_plan.network_deny), cpu, mem, self._del_mode)
        base = _sm.intersect_sandbox_execution_constraints(base, bc) or base
        return (
            _sm.intersect_sandbox_execution_constraints(base, extra if extra is not None else (self._rt_c_provider() if self._rt_c_provider else None)) or base
        )

    async def _acquire_handle(
        self, *, extra_constraints: _sm.SandboxExecutionConstraints | None = None, require_verified_contract: bool = False, hydrate: bool = False
    ) -> _sl.ManagedSandboxHandle:
        await self._ensure_scope()
        eff_c = self._eff_constraints(extra_constraints)
        eff_cs, eff_ws = _sm.narrow_code_sandbox_settings(self._settings.code_sandbox, eff_c), eff_c.workspace_mode or self._del_mode
        sc, wm = self._scope, getattr(self._run, "workspace_mode", None)
        ws_eff, spec = resolve_effective_workspace_mode(wm, delegation_workspace_mode=eff_ws), _sm.resolve_sandbox_resource_spec(eff_cs)
        ro, net_d = bool(sc.workspace_readonly or ws_eff == _WM.READONLY.value), bool(eff_cs.enable_network_deny_policy)
        req_c = _sm.ProvisionedSandboxContract(int(sc.tenant_id), int(sc.owner_id), str(sc.scope_key), ro, net_d, float(spec.cpus), int(spec.memory_mib))
        h = self._cached_handle
        fresh = h and self.manager.has_active_run(self._run.id) and (time.monotonic() - self._cached_at) < _HANDLE_CACHE_TTL
        rev_ok = self.manager.run_skill_revision(self._run.id) == self._cached_sk_rev
        extra_ids = _COMMAND_INPUTS.get() if hydrate else ()
        hyd_ok = not hydrate or (self._cached_hydrated and not extra_ids)
        if fresh and rev_ok and hyd_ok:
            net_ok = (not net_d) or await _sl.check_compute_network_deny_satisfied(h.compute)
            enf = bool(require_verified_contract or extra_constraints or self._rt_c_provider or isinstance(self.manager, _sl.SandboxSessionManager))
            max_c, max_m = float(eff_cs.platform_max_cpus), int(eff_cs.platform_max_memory_mib)
            c_ok = (
                (not enf)
                if not h.provisioned_contract
                else h.provisioned_contract.is_reusable_for(req_c, max_allowed_cpus=max_c, max_allowed_memory_mib=max_m, check_skill_mounts=False)
            )
            if c_ok and net_ok:
                return h
            self._cached_handle, self._cached_at, self._cached_hydrated = None, 0.0, False
        prev_h = self._cached_handle
        if extra_ids:
            # A one-off selection can change filenames and displace historical inputs.
            self._cached_hydrated = False
        h = await self.manager.acquire_for_run(
            self._sessions,
            self._run,
            replace(self._settings, code_sandbox=eff_cs),
            hydrate=hydrate,
            delegation_workspace_mode=eff_ws,
            extra_input_ids=extra_ids,
        )
        if eff_cs.enable_network_deny_policy:
            await _sl.assert_compute_network_deny_satisfied(h.compute)
        self._acquired, self._cached_handle, self._cached_at = True, h, time.monotonic()
        self._cached_hydrated = not extra_ids and (hydrate or (prev_h is h and self._cached_hydrated))
        self._cached_sk_rev = self.manager.run_skill_revision(self._run.id)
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

    def _merge_dirs(self, entries: Mapping[str, _pw.FileEntry], rel: str) -> list[_pw.FileEntry]:
        merged, pre = dict(entries), (f"{rel}/" if rel else "")
        for k in self._known_dirs:
            if (not pre or k.startswith(pre)) and (rem := k[len(pre) :]):
                top = rem.split("/", 1)[0]
                merged.setdefault(top, _dentry(top, f"/workspace/{f'{rel}/{top}' if rel else top}"))
        return [merged[k] for k in sorted(merged)]

    async def exists(self, path: str) -> bool:
        try:
            await self.stat(path)
            return True
        except (FileNotFoundError, PermissionError, ValueError):
            return False

    async def stat(self, path: str) -> _pw.FileEntry:
        try:
            root, rel, hit = await self._resolve_virtual_target(path)
        except ValueError as exc:
            raise FileNotFoundError(str(exc)) from None
        if root == "root" or not rel:
            return _dentry("/" if root == "root" else root, "/" if root == "root" else f"/{root}")
        if hit == "empty_ws":
            if rel in self._known_dirs:
                return _dentry(PurePosixPath(rel).name, f"/workspace/{rel}")
            raise FileNotFoundError(path)
        if root == "input" and hit is not None:
            return _pw.FileEntry(name=rel, path=f"/input/{rel}", is_dir=False, size=int(getattr(hit, "byte_size", 0) or 0))
        if root == "skills" and hit is not None:
            if (e := await asyncio.to_thread(stat_local_skill_entry_sync, hit[0].host_dir, hit[0].name, hit[1])) is not None:
                return e
            raise FileNotFoundError(path)
        try:
            direct = await (await self._acquire_handle(hydrate=(root != "workspace"))).storage.stat_entry(root, rel)
        except Exception:
            self._cached_handle, self._cached_at, self._cached_hydrated = None, 0.0, False
            raise
        if direct is not None:
            return _pw.FileEntry(name=PurePosixPath(rel).name, path=f"/{root}/{rel}", is_dir=direct[0], size=None if direct[0] else direct[1])
        if rel in self._known_dirs:
            return _dentry(PurePosixPath(rel).name, f"/{root}/{rel}")
        raise FileNotFoundError(path)

    async def list_dir(self, path: str) -> Sequence[_pw.FileEntry]:
        root, rel, hit = await self._resolve_virtual_target(path)
        if root == "root":
            return [_dentry(r, f"/{r}") for r in ("workspace", "input", "skills")]
        if hit == "empty_ws":
            if not rel or rel in self._known_dirs:
                return self._merge_dirs({}, rel)
            raise FileNotFoundError(path)
        if root == "input" and hit is not None:
            if rel:
                raise NotADirectoryError(path)
            return [_pw.FileEntry(name=n, path=f"/input/{n}", is_dir=False, size=int(getattr(hit[n], "byte_size", 0) or 0)) for n in sorted(hit)]
        if root == "skills" and hit is not None:
            return (
                [_dentry(n, f"/skills/{n}") for n in sorted(hit)]
                if not rel
                else await asyncio.to_thread(list_local_skill_dir_sync, hit[0].host_dir, hit[0].name, hit[1])
            )
        remote = (await self._acquire_handle(hydrate=(root != "workspace"))).storage
        entries, pre = await remote.list_entries(root), (f"{rel}/" if rel else "")
        if rel:
            if any(e.path == rel for e in entries):
                raise NotADirectoryError(path)
            if not (any(e.path.startswith(pre) for e in entries) or rel in self._known_dirs or (await remote.stat_entry(root, rel) or (False,))[0]):
                raise FileNotFoundError(path)
        ch: dict[str, _pw.FileEntry] = {}
        for e in entries:
            if (not pre or e.path.startswith(pre)) and (rem := e.path[len(pre) :]):
                if "/" in rem:
                    d = rem.split("/", 1)[0]
                    ch.setdefault(d, _dentry(d, f"/{root}/{f'{rel}/{d}' if rel else d}"))
                else:
                    ch[rem] = _pw.FileEntry(name=rem, path=f"/{root}/{e.path}", is_dir=False, size=e.byte_size)
        return self._merge_dirs(ch, rel) if root == "workspace" else [ch[k] for k in sorted(ch)]

    async def read_bytes(self, path: str) -> bytes:
        root, rel = parse_sandbox_virtual_path(path)
        if root == "workspace":
            if not rel:
                raise IsADirectoryError(path)
            if not await self._has_ws():
                raise FileNotFoundError(path)
            handle = await self._acquire_handle(hydrate=False)
            data = await handle.storage.read_bytes(rel)
            if observe := _FILE_READ.get():
                observe(data)
            return data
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
        fd, tmp_s = await asyncio.to_thread(tempfile.mkstemp, suffix=Path(rel).suffix, prefix="yp-ws-read-")
        os.close(fd)
        tmp = Path(os.fsdecode(tmp_s))
        try:
            if root == "input" and hit is not None:
                lim = min(self._settings.code_sandbox.max_input_bytes, max_bytes) if max_bytes is not None else self._settings.code_sandbox.max_input_bytes
                bsz, sha = int(getattr(hit, "byte_size", 0) or 0), getattr(hit, "sha256", None)
                if max_bytes is not None and bsz > max_bytes:
                    raise ValueError(f"输入文件超过大小上限（{max_bytes} B）：{rel}")
                exp_s, lbl, art_s = (bsz if sha else None), f"输入文件 {rel}", self._settings.artifact
                await _sl.stream_blob_to_file(str(hit.storage_key), tmp, max_bytes=lim, expected_sha256=sha, expected_size=exp_s, settings=art_s, label=lbl)
            else:
                await (await self._acquire_handle(hydrate=(root != "workspace"))).storage.copy_file_to_local(rel, tmp, root=root, max_bytes=max_bytes)
            yield tmp
        finally:
            await _sl.unlink_quiet(tmp)

    def _track_ws_write(self, rel: str) -> None:
        if rel.startswith("output/"):
            self._recorded_outputs.add(rel)
        if "/" in rel and (p := str(PurePosixPath(rel).parent)) not in ("", "."):
            self._known_dirs.add(p)

    async def write_bytes(self, path: str, data: bytes) -> None:
        if not (rel := self._parse_writable(path, "写入")):
            raise IsADirectoryError(path)
        if len(data) > _sm.MAX_WORKSPACE_TEXT_BYTES * 8:
            raise ValueError(f"写入文件超出容量上限：{path}")
        await (await self._acquire_handle(hydrate=False)).storage.write_bytes(rel, data, append=False)
        self._track_ws_write(rel)
        if observe := _TEXT_WRITE.get():
            observe(data)

    async def make_dir(self, path: str) -> None:
        if rel := self._parse_writable(path, "创建目录"):
            parts = rel.split("/")
            self._known_dirs.update("/".join(parts[:i]) for i in range(1, len(parts) + 1))
            await (await self._acquire_handle(hydrate=False)).storage.make_dir(rel)

    async def remove(self, path: str) -> None:
        if not (rel := self._parse_writable(path, "删除")):
            raise ValueError("不允许删除工作区根目录")
        pre, remote = f"{rel}/", (await self._acquire_handle(hydrate=False)).storage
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
            raise _pw.WorkspaceReadOnlyError("仅允许在 /workspace 内移动文件")
        self._assert_writable("workspace", "移动文件")
        if not srel or not drel:
            raise ValueError("源路径或目标路径不能为根目录")
        await (await self._acquire_handle(hydrate=False)).storage.move_file(srel, drel, overwrite=overwrite)
        self._recorded_outputs.discard(srel)
        self._track_ws_write(drel)

    async def _run_command(
        self, command: _pw.WorkspaceCommand, *, cwd: str, shell: bool, env: Mapping[str, str] | None, timeout: float | None
    ) -> _pw.CommandResult:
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
            raise _pw.WorkspaceReadOnlyError("命令工作目录必须位于 /workspace 内")
        if timeout is not None and (timeout <= 0 or timeout != timeout):
            raise ValueError("timeout must be a positive finite number")
        eff_c, cap = self._eff_constraints(), max(1, int(self._settings.code_sandbox.timeout_seconds))
        run_t = getattr(self._run, "tool_timeout_seconds", None)
        max_t = min(max(1, int(run_t)), cap) if isinstance(run_t, int) and run_t > 0 else cap
        max_t = min(max_t, int(eff_c.timeout_seconds)) if eff_c.timeout_seconds and eff_c.timeout_seconds > 0 else max_t
        eff_t = min(max(1, int(timeout)), max_t) if timeout is not None else max_t
        h = await self._acquire_handle(extra_constraints=eff_c, require_verified_contract=True, hydrate=True)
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
            so, se = str(getattr(exc, "stdout", "") or ""), str(getattr(exc, "stderr", "") or "")
            raise _pw.WorkspaceTimeoutError(f"沙箱命令执行超时（{eff_t}s；当前单次上限 {max_t}s）。{hint}", stdout=so, stderr=se) from exc
        return _pw.CommandResult(exit_code=res.exit_code, stdout=res.stdout, stderr=res.stderr)

    async def run(
        self, command: _pw.WorkspaceCommand, *, shell: bool = False, env: Mapping[str, str] | None = None, timeout: float | None = None
    ) -> _pw.CommandResult:
        return await self._run_command(command, cwd="/workspace", shell=shell, env=env, timeout=timeout)

    async def run_in_directory(
        self, command: _pw.WorkspaceCommand, *, cwd: str, shell: bool = False, env: Mapping[str, str] | None = None, timeout: float | None = None
    ) -> _pw.CommandResult:
        return await self._run_command(command, cwd=cwd, shell=shell, env=env, timeout=timeout)


def wrap_run_workspace(
    backend: SandboxWorkspaceBackend, *, readonly: bool = False, skill_path_authority: Mapping[str, AuthorityLevel] | None = None
) -> _pw.Workspace:
    pa: dict[str, AuthorityLevel] = {"/input": "user", "/skills": "user", "/workspace": "none", **(skill_path_authority or {})}
    ws: _pw.Workspace = _pw.AuthorityWorkspace(_pw.Workspace(backend), authority="operator", path_authority=pa)
    return _pw.ReadOnlyWorkspace(ws) if readonly else ws


# 沙箱中从固定副本渲染，核对摘要以防工作区在取件后发生变化。
_RENDER = """
import hashlib, os, pathlib, shutil, subprocess, sys, tempfile
with tempfile.TemporaryDirectory() as tmp:
    root = pathlib.Path(tmp)
    source = root / 'source.docx'
    shutil.copyfile(sys.argv[1], source)
    with source.open('rb') as stream:
        if hashlib.file_digest(stream, 'sha256').hexdigest() != sys.argv[2]:
            sys.exit(2)
    subprocess.run(['libreoffice', '-env:UserInstallation=' + (root / 'profile').as_uri(),
                    '--headless', '--convert-to', 'pdf', '--outdir', tmp, str(source)],
                   check=True, stdout=subprocess.DEVNULL)
    info = subprocess.check_output(['pdfinfo', str(source.with_suffix('.pdf'))], env=dict(os.environ, LC_ALL='C'))
    print(next(int(line.split()[1]) for line in info.splitlines() if line.startswith(b'Pages:')))
"""


async def render_docx_pages(ws: _pw.Workspace, source: str, digest: str) -> int:
    result = await ws.run(["python3", "-I", "-c", _RENDER, source, digest])
    if result.exit_code:
        raise ValueError("渲染失败或文件版本已变化")
    return int(result.stdout.strip())


class SandboxWorkspaceCapability(AbstractCapability[Any]):
    def __init__(self, workspace: _pw.Workspace, *, backend: SandboxWorkspaceBackend | None = None) -> None:
        self.workspace, self._backend = workspace, backend

    @property
    def is_writable(self) -> bool:
        return not isinstance(self.workspace, _pw.ReadOnlyWorkspace)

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
        return await self._backend.synchronize_pending_child_merges() if self._backend else []

    @asynccontextmanager
    async def open_readable_file(self, path: str, *, max_bytes: int | None = None) -> AsyncGenerator[Path, None]:
        if self._backend is None:
            raise ValueError("未绑定沙箱工作区后端")
        async with self._backend.open_readable_file(path, max_bytes=max_bytes) as local_p:
            yield local_p

    def get_workspace(self, ctx: RunContext[Any], *, ref: _pw.WorkspaceRef | None = None) -> _pw.Workspace:
        del ctx, ref
        return self.workspace
