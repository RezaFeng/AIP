# -*- coding: utf-8 -*-
"""Issue #42 验收测试：工作区文件提交崩溃一致性与可靠恢复。

覆盖全部 4 项验收条件：
1) WorkspaceMergeIntent 建账冻结不可变预期交付清单（path/artifact_id/sha256/byte_size），
   恢复期预期 READY Artifact 过期、缺失或对象存储离线严禁误标 merged，按异常分流 fail-closed；
2) .yp-merge-journal.json WAL 预写日志：合并前未授权磁盘篡改拦截、替换完成回执未写崩溃点
   经 verify_persistent_volume_recoverable 或重试恢复前滚补写 meta（版本仅递增一次）并同步租约与意图，
   且非 journal 路径变化或未授权新增文件一律抛 WorkspaceUnrecoverableError；
3) 多文件中途停止且父任务改写其中路径时，保留父修改并写唯一确定性冲突副本，重复重试不增加冲突副本；
4) 活跃暂存目录 .yp-merge-staging-* 持有 .yp-staging.lock 的 fcntl.flock(LOCK_EX | LOCK_NB)，
   可控时钟超过 120s 清理阈值时活跃传输不丢失，持有进程退出后遗留目录最终可回收。
"""

from __future__ import annotations

import asyncio
from datetime import timedelta
from decimal import Decimal
import errno
import hashlib
import os
from pathlib import Path
import subprocess
import sys
import time
from typing import Any
from uuid import uuid4

import pytest
from sqlalchemy import select
from sqlalchemy.ext.asyncio import async_sessionmaker

from app.core.enums.agent import AgentWorkspaceMode
from app.core.enums.model import ModelCapability
from app.core.enums.tool import BuiltinCapability, SandboxLeaseState
from app.core.settings import AppSettings, ArtifactStorageSettings, CodeSandboxSettings
from app.core.tenant import tenant_scope
from app.models.agent import AgentConfig
from app.models.artifact import Artifact
from app.models.auth import Admin
from app.models.base import shanghai_now
from app.models.provider import ModelCatalog, ProviderConnection
from app.models.run import AgentRun
from app.models.sandbox import SandboxLease, WorkspaceMergeIntent
from app.models.session import AgentSession
from app.models.tenant import Tenant, TenantMember
from app.services.harness.state import HarnessState
from app.services.runtime.attempts import attempt_from_run, claim_run
from app.services.runtime.finalization import complete_run
from app.services.runtime.lifecycle import create_run
from app.services.runtime.steps import save_step_snapshot
from app.services.sandbox.backends.bwrap import LocalBwrapBackend
from app.services.sandbox.lifecycle import (
    SandboxSessionManager,
    commit_workspace_merge_outcome_in_tx,
)
from app.services.sandbox.mounts import (
    WorkspaceDeliverableUnavailableError,
    WorkspaceUnrecoverableError,
)
import app.services.sandbox.storage as storage_mod
from app.services.sandbox.storage import (
    MERGE_JOURNAL_FILENAME,
    MERGE_STAGING_LOCK_FILENAME,
    MERGE_STALE_SECONDS,
    MergeJournalRecoveryResult,
    canonical_merge_intent_key,
    read_merge_journal_sync,
    read_workspace_meta_sync,
    sweep_stale_merge_staging_dirs_sync,
)
from app.services.sandbox.workspace import (
    MERGE_INTENT_STATE_FAILED,
    MERGE_INTENT_STATE_MERGED,
    MERGE_INTENT_STATE_PENDING,
    MERGE_INTENT_STATE_RETRYABLE,
    SandboxWorkspaceBackend,
    SandboxWorkspaceCapability,
    commit_isolated_run_deliverables_to_parent,
    extract_expected_deliverables_from_intent,
    read_isolated_workspace_merge_state,
    reconcile_pending_isolated_workspace_commits,
    wrap_run_workspace,
)
from app.services.tools.builtin.workspace import publish_workspace_output_deliverables
from tests.support.v2 import create_test_sqlite_engine


def _make_settings(tmp_path: Path) -> tuple[AppSettings, Path]:
    ws_root = tmp_path / "workspaces"
    ws_root.mkdir(parents=True, exist_ok=True)
    settings = AppSettings(
        artifact=ArtifactStorageSettings(generated_max_bytes=10 * 1024 * 1024),
        code_sandbox=CodeSandboxSettings(
            backend="bwrap",
            storage_dir=str(tmp_path / "bwrap-store"),
            workspace_dir=str(ws_root),
            timeout_seconds=60,
            enable_network_deny_policy=False,
        ),
    )
    return settings, ws_root


async def _seed_base(sessions: async_sessionmaker[Any]) -> None:
    async with sessions.begin() as db:
        db.add(Tenant(id=1, slug="default", name="Default"))
        db.add(Admin(id=1, username="tester", password="x", role="admin"))
        db.add(TenantMember(tenant_id=1, user_id=1))
        db.add(
            ProviderConnection(
                id=1,
                tenant_id=1,
                name="mock-openai",
                name_key="mock-openai",
                kind="openai_chat",
                base_url="http://127.0.0.1:1/v1",
                creator_id=1,
            )
        )
        db.add(
            ModelCatalog(
                id=1,
                tenant_id=1,
                provider_id=1,
                external_id="gpt-test",
                display_name="GPT Test",
                capability_overrides={ModelCapability.TEXT.value: True},
                context_window=32768,
                creator_id=1,
                published_version=1,
            )
        )
        db.add(
            AgentConfig(
                id=1,
                owner_id=1,
                name="Default",
                default_model_id=1,
                is_system_default=True,
                builtin_capabilities=[BuiltinCapability.CODE_EXECUTION.value],
            )
        )
        db.add(AgentSession(id="s-42", owner_id=1, thread_id="t-root", title="Issue42 Session", model_id=1, agent_id=1))


async def _seed_run(
    sessions: async_sessionmaker[Any],
    *,
    thread_id: str | None = None,
    parent_run_id: str | None = None,
    workspace_mode: str = AgentWorkspaceMode.SHARED.value,
) -> AgentRun:
    async with sessions.begin() as db:
        run = await create_run(
            db,
            1,
            agent_id=1,
            session_id="s-42",
            thread_id=thread_id,
            model_id=1,
            input_text="issue42 test",
            parent_run_id=parent_run_id,
            workspace_mode=workspace_mode,
            agent_config_version=1,
            agent_system_prompt="",
            agent_temperature=Decimal("1"),
            agent_max_output_tokens=None,
            agent_builtin_capabilities=[BuiltinCapability.CODE_EXECUTION.value],
        )
        return await claim_run(db, run.id, worker_id="w-42")


async def _complete_child_with_deliverables(
    sessions: async_sessionmaker[Any],
    manager: SandboxSessionManager,
    settings: AppSettings,
    parent: AgentRun,
    files: dict[str, bytes],
) -> tuple[AgentRun, str]:
    child = await _seed_run(
        sessions,
        parent_run_id=parent.id,
        workspace_mode=AgentWorkspaceMode.ISOLATED.value,
    )
    c_be = SandboxWorkspaceBackend(manager=manager, sessions=sessions, run=child, settings=settings)
    c_ws = wrap_run_workspace(c_be)
    c_cap = SandboxWorkspaceCapability(c_ws, backend=c_be)
    for rel_path, content in files.items():
        await c_ws.write_bytes(f"/workspace/{rel_path}", content)
    if files:
        await publish_workspace_output_deliverables(
            sessions,
            child,
            child.lease_token or "",
            [c_cap],
            settings=settings,
            publish_ready=False,
            replace_pending=True,
        )
    async with sessions.begin() as db:
        snap = await save_step_snapshot(
            db,
            thread_id=child.thread_id,
            run_id=child.id,
            owner_id=1,
            node_name="completed",
            step_index=1,
            state=HarnessState(),
            lease_token=child.lease_token or "",
            tenant_id=1,
        )
        row = await db.get(AgentRun, child.id)
        assert row is not None
        row.checkpoint_id = snap.id
        await db.flush()
        await complete_run(
            db,
            child.id,
            attempt_from_run(child),
            checkpoint_id=snap.id,
            final_text="done",
            artifact_settings=settings.artifact,
        )
        return row, snap.id


@pytest.mark.anyio
async def test_issue42_01_frozen_expected_deliverables_fail_closed_on_expired_missing_or_offline_storage(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """验收 1：WorkspaceMergeIntent 冻结不可变预期交付清单；恢复期 Artifact 过期/缺失或对象存储离线严禁误标 merged。"""
    engine = create_test_sqlite_engine(tmp_path / "i42-01.db")
    sessions = async_sessionmaker(engine, expire_on_commit=False)
    settings, _ws_root = _make_settings(tmp_path)
    backend = LocalBwrapBackend(settings.code_sandbox, allow_unsafe_fallback=True)
    backend._bwrap_mode = "none"
    manager = SandboxSessionManager(backend=backend, settings=settings, owns_backend=False)

    try:
        with tenant_scope(1):
            await _seed_base(sessions)
            parent = await _seed_run(sessions, thread_id="t-root", workspace_mode=AgentWorkspaceMode.SHARED.value)
            parent_be = SandboxWorkspaceBackend(manager=manager, sessions=sessions, run=parent, settings=settings)
            parent_ws = wrap_run_workspace(parent_be)
            await parent_ws.write_bytes("/workspace/base.md", b"parent-base-v0")
            await parent_be.commit()
            parent_dir = parent_be.local_workspace_dir
            assert parent_dir is not None

            # --- 场景 1A：READY Artifact 过期（expires_at <= now）---
            payload_a = b"expired-deliverable-content"
            child_exp, cp_exp = await _complete_child_with_deliverables(
                sessions,
                manager,
                settings,
                parent,
                {"output/exp.md": payload_a},
            )
            async with sessions() as db:
                intent_exp = await db.scalar(
                    select(WorkspaceMergeIntent).where(WorkspaceMergeIntent.child_run_id == child_exp.id)
                )
                assert intent_exp is not None
                assert intent_exp.state == MERGE_INTENT_STATE_PENDING
                frozen = extract_expected_deliverables_from_intent(intent_exp)
                assert len(frozen) == 1
                assert frozen[0].path == "output/exp.md"
                assert frozen[0].sha256 == hashlib.sha256(payload_a).hexdigest()
                assert frozen[0].byte_size == len(payload_a)
                art_exp_id = frozen[0].artifact_id

            # 让 Artifact 过期
            async with sessions.begin() as db:
                art_row = await db.get(Artifact, art_exp_id)
                assert art_row is not None
                art_row.expires_at = shanghai_now(naive=True) - timedelta(seconds=60)

            with pytest.raises(WorkspaceDeliverableUnavailableError) as exc_info:
                await commit_isolated_run_deliverables_to_parent(
                    sessions,
                    child_exp.id,
                    manager=manager,
                    expected_checkpoint_id=cp_exp,
                    settings=settings,
                )
            assert exc_info.value.missing_items[0]["path"] == "output/exp.md"
            assert exc_info.value.missing_items[0]["artifact_id"] == art_exp_id
            assert not (parent_dir / "output" / "exp.md").exists()

            async with sessions() as db:
                intent_after_exp = await db.scalar(
                    select(WorkspaceMergeIntent).where(WorkspaceMergeIntent.child_run_id == child_exp.id)
                )
                assert intent_after_exp is not None
                # 严禁误标 merged，必须按永久不可用分流至 failed 并保留诊断与冻结清单
                assert intent_after_exp.state == MERGE_INTENT_STATE_FAILED
                assert intent_after_exp.committed is False
                assert "output/exp.md" in str(intent_after_exp.last_error or "")
                assert art_exp_id in str(intent_after_exp.last_error or "")
                assert len(extract_expected_deliverables_from_intent(intent_after_exp)) == 1
                state_proj = await read_isolated_workspace_merge_state(db, child_exp.id, checkpoint_id=cp_exp)
                assert state_proj is not None and state_proj["status"] == "failed"

            # --- 场景 1B：READY Artifact 缺失（软删除）经 reconcile_pending_isolated_workspace_commits 恢复 ---
            payload_b = b"deleted-deliverable-content"
            child_del, cp_del = await _complete_child_with_deliverables(
                sessions,
                manager,
                settings,
                parent,
                {"output/missing.md": payload_b},
            )
            async with sessions.begin() as db:
                art_del = await db.scalar(select(Artifact).where(Artifact.run_id == child_del.id))
                assert art_del is not None
                art_del.is_deleted = 1

            reconciled_missing = await reconcile_pending_isolated_workspace_commits(
                sessions,
                run_id=child_del.id,
                manager=manager,
                settings=settings,
            )
            assert len(reconciled_missing) == 1
            assert reconciled_missing[0].merge_status == "failed"
            assert reconciled_missing[0].committed is False
            async with sessions() as db:
                intent_del = await db.scalar(
                    select(WorkspaceMergeIntent).where(WorkspaceMergeIntent.child_run_id == child_del.id)
                )
                assert intent_del is not None
                assert intent_del.state == MERGE_INTENT_STATE_FAILED
                assert intent_del.state != MERGE_INTENT_STATE_MERGED

            # --- 场景 1C：对象存储离线（瞬时故障 -> retryable，恢复上线后自动合并为 merged）---
            payload_c = b"offline-storage-deliverable"
            child_off, cp_off = await _complete_child_with_deliverables(
                sessions,
                manager,
                settings,
                parent,
                {"output/offline.md": payload_c},
            )
            orig_open_stream = storage_mod.open_blob_stream

            async def _offline_blob_stream(*_args: Any, **_kwargs: Any) -> Any:
                raise ConnectionError("s3_endpoint_unreachable")

            monkeypatch.setattr(storage_mod, "open_blob_stream", _offline_blob_stream)
            with pytest.raises(ConnectionError, match="s3_endpoint_unreachable"):
                await commit_isolated_run_deliverables_to_parent(
                    sessions,
                    child_off.id,
                    manager=manager,
                    expected_checkpoint_id=cp_off,
                    settings=settings,
                )
            async with sessions() as db:
                intent_off = await db.scalar(
                    select(WorkspaceMergeIntent).where(WorkspaceMergeIntent.child_run_id == child_off.id)
                )
                assert intent_off is not None
                assert intent_off.state == MERGE_INTENT_STATE_RETRYABLE
                assert "s3_endpoint_unreachable" in str(intent_off.last_error or "")
            assert not (parent_dir / "output" / "offline.md").exists()

            # 对象存储恢复上线 -> 对账成功收敛为 merged
            monkeypatch.setattr(storage_mod, "open_blob_stream", orig_open_stream)
            reconciled_ok = await reconcile_pending_isolated_workspace_commits(
                sessions,
                run_id=child_off.id,
                manager=manager,
                settings=settings,
            )
            assert len(reconciled_ok) == 1
            assert reconciled_ok[0].merge_status == "merged"
            assert reconciled_ok[0].committed is True
            assert (parent_dir / "output" / "offline.md").read_bytes() == payload_c

            # --- 场景 1D：真实无交付物子运行仍可正常标为 merged(committed=False) ---
            child_empty, cp_empty = await _complete_child_with_deliverables(
                sessions,
                manager,
                settings,
                parent,
                {},
            )
            res_empty = await commit_isolated_run_deliverables_to_parent(
                sessions,
                child_empty.id,
                manager=manager,
                expected_checkpoint_id=cp_empty,
                settings=settings,
            )
            assert res_empty is not None
            assert res_empty.merge_status == "merged"
            assert res_empty.committed is False
    finally:
        await manager.aclose()
        await engine.dispose()


@pytest.mark.anyio
async def test_issue42_02_wal_journal_rollforward_after_replace_crash_and_tamper_protection(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """验收 2：WAL .yp-merge-journal.json 解决“文件已替换、回执写入前崩溃”，同时保留全路径篡改防护。"""
    engine = create_test_sqlite_engine(tmp_path / "i42-02.db")
    sessions = async_sessionmaker(engine, expire_on_commit=False)
    settings, _ws_root = _make_settings(tmp_path)
    backend = LocalBwrapBackend(settings.code_sandbox, allow_unsafe_fallback=True)
    backend._bwrap_mode = "none"
    manager = SandboxSessionManager(backend=backend, settings=settings, owns_backend=False)

    try:
        with tenant_scope(1):
            await _seed_base(sessions)
            parent = await _seed_run(sessions, thread_id="t-root", workspace_mode=AgentWorkspaceMode.SHARED.value)
            parent_be = SandboxWorkspaceBackend(manager=manager, sessions=sessions, run=parent, settings=settings)
            parent_ws = wrap_run_workspace(parent_be)
            await parent_ws.write_bytes("/workspace/base.md", b"parent-v0")
            base_commit = await parent_be.commit()
            parent_dir = parent_be.local_workspace_dir
            assert parent_dir is not None

            # --- 子场景 2A：替换完成、.yp-workspace-meta.json 回执写入前崩溃 -> verify_persistent_volume_recoverable 前滚 ---
            child_a, cp_a = await _complete_child_with_deliverables(
                sessions,
                manager,
                settings,
                parent,
                {"output/wal_report.md": b"wal-report-v1"},
            )
            orig_write_meta = storage_mod._write_workspace_meta_sync

            def _crash_before_meta_write(*_args: Any, **_kwargs: Any) -> None:
                raise OSError("power_loss_before_meta_write")

            monkeypatch.setattr(storage_mod, "_write_workspace_meta_sync", _crash_before_meta_write)
            with pytest.raises(OSError, match="power_loss_before_meta_write"):
                await commit_isolated_run_deliverables_to_parent(
                    sessions,
                    child_a.id,
                    manager=manager,
                    expected_checkpoint_id=cp_a,
                    expected_parent_base_version=base_commit.version,
                    settings=settings,
                )

            # 崩溃现场核查：目标文件已落位、journal 仍存在、meta 版本尚未推进、intent 为 retryable
            assert (parent_dir / "output" / "wal_report.md").read_bytes() == b"wal-report-v1"
            journal_data = read_merge_journal_sync(parent_dir)
            assert journal_data is not None
            assert journal_data["intent_key"] == canonical_merge_intent_key(child_a.id, cp_a)
            assert journal_data["base_version"] == base_commit.version
            assert read_workspace_meta_sync(parent_dir)["version"] == base_commit.version

            # 恢复写 meta 能力，调用 verify_persistent_volume_recoverable -> 必须自动前滚补写 meta、删除 journal、同步租约与意图
            monkeypatch.setattr(storage_mod, "_write_workspace_meta_sync", orig_write_meta)
            ok = await manager.verify_persistent_volume_recoverable(sessions, parent_be._scope, allow_snapshot_restore=False)
            assert ok is True
            assert not (parent_dir / MERGE_JOURNAL_FILENAME).exists()

            meta_after = read_workspace_meta_sync(parent_dir)
            assert meta_after["version"] == base_commit.version + 1
            intent_key_a = canonical_merge_intent_key(child_a.id, cp_a)
            assert intent_key_a in meta_after["applied_merge_intents"]

            async with sessions() as db:
                lease_after = await db.scalar(select(SandboxLease).where(SandboxLease.scope_key == parent_be._scope.scope_key))
                assert lease_after is not None
                assert int(lease_after.workspace_version or 0) == base_commit.version + 1
                assert lease_after.workspace_manifest_sha256 == meta_after["manifest_sha256"]
                intent_after = await db.scalar(
                    select(WorkspaceMergeIntent).where(WorkspaceMergeIntent.child_run_id == child_a.id)
                )
                assert intent_after is not None
                assert intent_after.state == MERGE_INTENT_STATE_MERGED
                assert intent_after.result_parent_version == base_commit.version + 1

            # 再次重试必须幂等短路，版本号绝不二次递增，无冲突副本
            retry_a = await commit_isolated_run_deliverables_to_parent(
                sessions,
                child_a.id,
                manager=manager,
                expected_checkpoint_id=cp_a,
                expected_parent_base_version=base_commit.version,
                settings=settings,
            )
            assert retry_a is not None
            assert retry_a.merge_status == "merged"
            assert retry_a.parent_version == base_commit.version + 1
            assert read_workspace_meta_sync(parent_dir)["version"] == base_commit.version + 1
            assert not any(p.name.startswith("conflict-") for p in (parent_dir / "output").iterdir())

            # --- 子场景 2B：未结清 journal 期间篡改非 journal 路径或植入未授权文件 -> 一律抛 WorkspaceUnrecoverableError ---
            ver_before_b = read_workspace_meta_sync(parent_dir)["version"]
            child_b, cp_b = await _complete_child_with_deliverables(
                sessions,
                manager,
                settings,
                parent,
                {"output/wal_b.md": b"wal-b-bytes"},
            )
            monkeypatch.setattr(storage_mod, "_write_workspace_meta_sync", _crash_before_meta_write)
            with pytest.raises(OSError, match="power_loss_before_meta_write"):
                await commit_isolated_run_deliverables_to_parent(
                    sessions,
                    child_b.id,
                    manager=manager,
                    expected_checkpoint_id=cp_b,
                    settings=settings,
                )
            monkeypatch.setattr(storage_mod, "_write_workspace_meta_sync", orig_write_meta)
            assert (parent_dir / MERGE_JOURNAL_FILENAME).is_file()

            # 篡改非 journal 目标文件 base.md -> 必须抛 WorkspaceUnrecoverableError
            (parent_dir / "base.md").write_bytes(b"TAMPERED-BASE")
            with pytest.raises(WorkspaceUnrecoverableError, match="非目标路径"):
                await manager.verify_persistent_volume_recoverable(sessions, parent_be._scope, allow_snapshot_restore=False)

            # 恢复 base.md，但植入未授权新增文件 rogue.txt -> 同样抛 WorkspaceUnrecoverableError
            (parent_dir / "base.md").write_bytes(b"parent-v0")
            (parent_dir / "rogue.txt").write_bytes(b"unauthorized-file")
            with pytest.raises(WorkspaceUnrecoverableError, match="未授权新增文件"):
                await manager.verify_persistent_volume_recoverable(sessions, parent_be._scope, allow_snapshot_restore=False)

            # 移除未授权文件后，经重试恢复正常前滚，版本只递增一次
            (parent_dir / "rogue.txt").unlink()
            res_b = await commit_isolated_run_deliverables_to_parent(
                sessions,
                child_b.id,
                manager=manager,
                expected_checkpoint_id=cp_b,
                settings=settings,
            )
            assert res_b is not None and res_b.merge_status == "merged"
            assert read_workspace_meta_sync(parent_dir)["version"] == ver_before_b + 1
            assert not (parent_dir / MERGE_JOURNAL_FILENAME).exists()

            # --- 子场景 2C：合并开始前（无 journal）未授权修改磁盘 -> 在写 journal/替换任何文件前拦截 ---
            child_c, cp_c = await _complete_child_with_deliverables(
                sessions,
                manager,
                settings,
                parent,
                {"output/wal_c.md": b"wal-c-bytes"},
            )
            (parent_dir / "base.md").write_bytes(b"TAMPERED-BEFORE-MERGE")
            with pytest.raises(WorkspaceUnrecoverableError):
                await commit_isolated_run_deliverables_to_parent(
                    sessions,
                    child_c.id,
                    manager=manager,
                    expected_checkpoint_id=cp_c,
                    settings=settings,
                )
            assert not (parent_dir / "output" / "wal_c.md").exists()
            assert not (parent_dir / MERGE_JOURNAL_FILENAME).exists()
    finally:
        await manager.aclose()
        await engine.dispose()


@pytest.mark.anyio
async def test_issue42_03_multifile_partial_crash_with_parent_edit_preserves_parent_and_idempotent_conflict_copy(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """验收 3：多文件中途停止且父任务改写其中路径时，保留父修改并写唯一确定性冲突副本，重复重试不增加冲突副本。"""
    engine = create_test_sqlite_engine(tmp_path / "i42-03.db")
    sessions = async_sessionmaker(engine, expire_on_commit=False)
    settings, _ws_root = _make_settings(tmp_path)
    backend = LocalBwrapBackend(settings.code_sandbox, allow_unsafe_fallback=True)
    backend._bwrap_mode = "none"
    manager = SandboxSessionManager(backend=backend, settings=settings, owns_backend=False)

    try:
        with tenant_scope(1):
            await _seed_base(sessions)
            parent = await _seed_run(sessions, thread_id="t-root", workspace_mode=AgentWorkspaceMode.SHARED.value)
            parent_be = SandboxWorkspaceBackend(manager=manager, sessions=sessions, run=parent, settings=settings)
            parent_ws = wrap_run_workspace(parent_be)
            await parent_ws.write_bytes("/workspace/base.md", b"parent-base")
            base_commit = await parent_be.commit()
            parent_dir = parent_be.local_workspace_dir
            assert parent_dir is not None

            child, cp_id = await _complete_child_with_deliverables(
                sessions,
                manager,
                settings,
                parent,
                {
                    "output/a.md": b"child-a-payload",
                    "output/b.md": b"child-b-payload",
                },
            )

            # 注入中途崩溃：第 1 个目标文件 os.replace 成功，第 2 个目标文件 os.replace 抛错
            orig_os_replace = storage_mod.os.replace
            target_replaces = {"count": 0}

            def _crash_on_second_target_replace(src: Any, dst: Any, *args: Any, **kwargs: Any) -> None:
                if isinstance(dst, str) and not dst.startswith(".yp-"):
                    target_replaces["count"] += 1
                    if target_replaces["count"] == 2:
                        raise OSError("mid_merge_crash_on_second_file")
                orig_os_replace(src, dst, *args, **kwargs)

            monkeypatch.setattr(storage_mod.os, "replace", _crash_on_second_target_replace)
            with pytest.raises(OSError, match="mid_merge_crash_on_second_file"):
                await commit_isolated_run_deliverables_to_parent(
                    sessions,
                    child.id,
                    manager=manager,
                    expected_checkpoint_id=cp_id,
                    expected_parent_base_version=base_commit.version,
                    settings=settings,
                )

            # 恢复 os.replace，确认崩溃现场：a.md 已写入，b.md 未写入，WAL journal 保留
            monkeypatch.setattr(storage_mod.os, "replace", orig_os_replace)
            assert (parent_dir / "output" / "a.md").read_bytes() == b"child-a-payload"
            assert not (parent_dir / "output" / "b.md").exists()
            assert (parent_dir / MERGE_JOURNAL_FILENAME).is_file()

            # 崩溃后、重试前：父任务改写其中路径 output/b.md（也验证父改写通过正常 workspace 路径可安全执行）
            await parent_ws.write_bytes("/workspace/output/b.md", b"parent-edited-b")

            # 第 1 次重试（再模拟一次“写完冲突副本、写 meta 前崩溃”以验证冲突副本路径确定性且不倍增）
            orig_write_meta = storage_mod._write_workspace_meta_sync

            def _crash_meta_once(*_args: Any, **_kwargs: Any) -> None:
                raise OSError("crash_after_conflict_copy_before_meta")

            monkeypatch.setattr(storage_mod, "_write_workspace_meta_sync", _crash_meta_once)
            with pytest.raises(OSError, match="crash_after_conflict_copy_before_meta"):
                await commit_isolated_run_deliverables_to_parent(
                    sessions,
                    child.id,
                    manager=manager,
                    expected_checkpoint_id=cp_id,
                    expected_parent_base_version=base_commit.version,
                    settings=settings,
                )
            monkeypatch.setattr(storage_mod, "_write_workspace_meta_sync", orig_write_meta)

            # 第 2 次重试收敛成功
            res1 = await commit_isolated_run_deliverables_to_parent(
                sessions,
                child.id,
                manager=manager,
                expected_checkpoint_id=cp_id,
                expected_parent_base_version=base_commit.version,
                settings=settings,
            )
            assert res1 is not None and res1.merge_status == "merged"
            assert res1.committed is True
            assert "output/a.md" in res1.committed_paths
            assert len(res1.conflict_paths) == 1
            assert res1.conflict_paths[0][0] == "output/b.md"
            conflict_copy_rel = res1.conflict_paths[0][1]

            # 核验父修改完好保留、冲突副本为子任务内容、journal 已清扫
            assert (parent_dir / "output" / "b.md").read_bytes() == b"parent-edited-b"
            assert (parent_dir / "output" / "a.md").read_bytes() == b"child-a-payload"
            assert (parent_dir / conflict_copy_rel).read_bytes() == b"child-b-payload"
            assert not (parent_dir / MERGE_JOURNAL_FILENAME).exists()

            # 第 3 次重复重试：绝不增加冲突副本、不覆盖父修改、版本号不变
            ver_settled = read_workspace_meta_sync(parent_dir)["version"]
            res2 = await commit_isolated_run_deliverables_to_parent(
                sessions,
                child.id,
                manager=manager,
                expected_checkpoint_id=cp_id,
                expected_parent_base_version=base_commit.version,
                settings=settings,
            )
            assert res2 is not None and res2.merge_status == "merged"
            assert res2.conflict_paths == res1.conflict_paths
            assert read_workspace_meta_sync(parent_dir)["version"] == ver_settled
            conflict_dirs = [p for p in (parent_dir / "output").iterdir() if p.name.startswith("conflict-")]
            assert len(conflict_dirs) == 1
            conflict_files = list(conflict_dirs[0].rglob("*"))
            assert [p for p in conflict_files if p.is_file()] == [parent_dir / conflict_copy_rel]
    finally:
        await manager.aclose()
        await engine.dispose()


@pytest.mark.anyio
async def test_issue42_04_active_staging_dir_flock_protects_slow_transfer_beyond_stale_threshold(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """验收 4：活跃暂存目录 .yp-staging.lock 进程锁保护超过 120s 阈值的慢传输不被误删，退出后可回收。"""
    ws_dir = tmp_path / "ws-active-staging"
    ws_dir.mkdir(parents=True)

    # 1) 独立子进程持有 .yp-staging.lock 排他锁，可控时钟推进超过 MERGE_STALE_SECONDS
    active_stage = ws_dir / f".yp-merge-staging-{uuid4().hex[:8]}"
    active_stage.mkdir()
    staged_file = active_stage / "slow-transfer.part"
    staged_file.write_bytes(b"in-flight-large-blob")
    lock_file = active_stage / MERGE_STAGING_LOCK_FILENAME
    lock_file.write_bytes(b"")

    base_ts = time.time()
    old_mtime = base_ts - MERGE_STALE_SECONDS - 180
    os.utime(active_stage, (old_mtime, old_mtime))

    ready_marker = tmp_path / "lock-ready.flag"
    release_marker = tmp_path / "lock-release.flag"
    holder_code = (
        "import fcntl, os, pathlib, time\n"
        f"lock_path = {str(lock_file)!r}\n"
        f"ready = pathlib.Path({str(ready_marker)!r})\n"
        f"release = pathlib.Path({str(release_marker)!r})\n"
        "fd = os.open(lock_path, os.O_RDWR | os.O_CREAT, 0o644)\n"
        "fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)\n"
        "ready.write_text('locked')\n"
        "while not release.exists():\n"
        "    time.sleep(0.02)\n"
        "os.close(fd)\n"
    )
    proc = subprocess.Popen([sys.executable, "-c", holder_code])
    try:
        deadline = time.monotonic() + 5.0
        while not ready_marker.exists():
            assert time.monotonic() < deadline, "子进程未能及时获取 .yp-staging.lock"
            await asyncio.sleep(0.02)

        # 可控时钟远远超过 120s 阈值 -> 活跃传输暂存目录绝不被清扫
        swept_while_active = sweep_stale_merge_staging_dirs_sync(
            ws_dir,
            stale_seconds=MERGE_STALE_SECONDS,
            now_ts=base_ts + 600,
        )
        assert swept_while_active == 0
        assert active_stage.is_dir()
        assert staged_file.read_bytes() == b"in-flight-large-blob"

        # 释放锁并等待子进程退出 -> 遗留目录最终可被清扫回收
        release_marker.write_text("go")
        proc.wait(timeout=5)
        assert proc.returncode == 0

        swept_after_exit = sweep_stale_merge_staging_dirs_sync(
            ws_dir,
            stale_seconds=MERGE_STALE_SECONDS,
            now_ts=base_ts + 600,
        )
        assert swept_after_exit == 1
        assert not active_stage.exists()
    finally:
        if proc.poll() is None:
            proc.kill()
            proc.wait(timeout=5)

    # 2) 端到端验证：commit_deliverable_blobs_to_parent_workspace 慢流式传输中并发触发过期清扫仍零丢失完成合并
    engine = create_test_sqlite_engine(tmp_path / "i42-04.db")
    sessions = async_sessionmaker(engine, expire_on_commit=False)
    settings, _ws_root = _make_settings(tmp_path)
    backend = LocalBwrapBackend(settings.code_sandbox, allow_unsafe_fallback=True)
    backend._bwrap_mode = "none"
    manager = SandboxSessionManager(backend=backend, settings=settings, owns_backend=False)

    try:
        with tenant_scope(1):
            await _seed_base(sessions)
            parent = await _seed_run(sessions, thread_id="t-root", workspace_mode=AgentWorkspaceMode.SHARED.value)
            parent_be = SandboxWorkspaceBackend(manager=manager, sessions=sessions, run=parent, settings=settings)
            parent_ws = wrap_run_workspace(parent_be)
            await parent_ws.write_bytes("/workspace/base.md", b"v0")
            await parent_be.commit()
            parent_dir = parent_be.local_workspace_dir
            assert parent_dir is not None

            payload = b"slow-stream-protected-bytes"
            child, cp_id = await _complete_child_with_deliverables(
                sessions,
                manager,
                settings,
                parent,
                {"output/slow.md": payload},
            )

            orig_stream_fn = storage_mod._stream_verified_deliverable_blob_to_staging
            sweep_results: list[int] = []

            async def _slow_stream_with_concurrent_sweep(blob: Any, *, staging_dir: Path, **kwargs: Any) -> Any:
                # 模拟传输耗时已超过 120s：将暂存目录 mtime 回拨并用可控时钟在传输中途触发清扫
                stale_ts = time.time() - MERGE_STALE_SECONDS - 300
                os.utime(staging_dir, (stale_ts, stale_ts))
                assert (staging_dir / MERGE_STAGING_LOCK_FILENAME).is_file()
                # 从另一进程执行清扫以真实验证跨进程 fcntl.flock 互斥
                sweep_cmd = (
                    "from pathlib import Path; "
                    "from app.services.sandbox.storage import sweep_stale_merge_staging_dirs_sync, MERGE_STALE_SECONDS; "
                    f"print(sweep_stale_merge_staging_dirs_sync(Path({str(parent_dir)!r}), stale_seconds=MERGE_STALE_SECONDS, now_ts={time.time() + 600!r}))"
                )
                out = subprocess.check_output([sys.executable, "-c", sweep_cmd], text=True).strip()
                sweep_results.append(int(out.splitlines()[-1]))
                return await orig_stream_fn(blob, staging_dir=staging_dir, **kwargs)

            monkeypatch.setattr(storage_mod, "_stream_verified_deliverable_blob_to_staging", _slow_stream_with_concurrent_sweep)
            res = await commit_isolated_run_deliverables_to_parent(
                sessions,
                child.id,
                manager=manager,
                expected_checkpoint_id=cp_id,
                settings=settings,
            )
            assert res is not None and res.merge_status == "merged" and res.committed is True
            assert sweep_results == [0]
            assert (parent_dir / "output" / "slow.md").read_bytes() == payload
    finally:
        await manager.aclose()
        await engine.dispose()


@pytest.mark.anyio
async def test_issue42_05_delayed_v3_wal_recovery_against_v4_lease_preserves_indivisible_version_tuple(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """回归测试 (c)：迟到 v3 WAL 恢复或合并提交作用于 v4 租约时，(version, manifest_sha256, node_id) 元组保持 v4 不被撕裂。"""
    engine = create_test_sqlite_engine(tmp_path / "i42-05.db")
    sessions = async_sessionmaker(engine, expire_on_commit=False)
    settings, _ws_root = _make_settings(tmp_path)
    backend = LocalBwrapBackend(settings.code_sandbox, allow_unsafe_fallback=True)
    backend._bwrap_mode = "none"
    manager = SandboxSessionManager(backend=backend, settings=settings, owns_backend=False)

    try:
        with tenant_scope(1):
            await _seed_base(sessions)
            parent = await _seed_run(sessions, thread_id="t-root", workspace_mode=AgentWorkspaceMode.SHARED.value)
            parent_be = SandboxWorkspaceBackend(manager=manager, sessions=sessions, run=parent, settings=settings)
            parent_ws = wrap_run_workspace(parent_be)
            await parent_ws.write_bytes("/workspace/base.md", b"parent-v0")
            await parent_be.commit()
            parent_dir = parent_be.local_workspace_dir
            assert parent_dir is not None

            # 先验证 WAL 完整记录 (intent_id, child_run_id, checkpoint_id, merge_attempt_token, base_version, parent_version, manifest_sha256)
            child_wal, cp_wal = await _complete_child_with_deliverables(
                sessions,
                manager,
                settings,
                parent,
                {"output/wal_fields.md": b"wal-fields-payload"},
            )
            orig_write_meta = storage_mod._write_workspace_meta_sync

            def _crash_meta(*_args: Any, **_kwargs: Any) -> None:
                raise OSError("crash_to_inspect_wal_fields")

            monkeypatch.setattr(storage_mod, "_write_workspace_meta_sync", _crash_meta)
            with pytest.raises(OSError, match="crash_to_inspect_wal_fields"):
                await commit_isolated_run_deliverables_to_parent(
                    sessions,
                    child_wal.id,
                    manager=manager,
                    expected_checkpoint_id=cp_wal,
                    settings=settings,
                )
            monkeypatch.setattr(storage_mod, "_write_workspace_meta_sync", orig_write_meta)

            wal = read_merge_journal_sync(parent_dir)
            assert wal is not None
            async with sessions() as db:
                wal_intent = await db.scalar(
                    select(WorkspaceMergeIntent).where(WorkspaceMergeIntent.child_run_id == child_wal.id)
                )
                assert wal_intent is not None
                assert wal["intent_id"] == wal_intent.id
            assert wal["child_run_id"] == child_wal.id
            assert wal["checkpoint_id"] == cp_wal
            assert isinstance(wal["merge_attempt_token"], str) and wal["merge_attempt_token"]
            assert isinstance(wal["base_version"], int)
            assert wal["parent_version"] == wal["base_version"] + 1
            assert wal["manifest_sha256"] == wal["post_manifest_sha256"] and wal["manifest_sha256"]

            # 将 DB SandboxLease 推进至 (version=4, hash=v4_hash, node="node-v4")
            v4_hash = hashlib.sha256(b"authoritative-v4-manifest").hexdigest()
            v3_hash = hashlib.sha256(b"delayed-v3-manifest").hexdigest()
            async with sessions.begin() as db:
                lease = await db.scalar(
                    select(SandboxLease).where(SandboxLease.scope_key == parent_be._scope.scope_key)
                )
                assert lease is not None
                lease.workspace_version = 4
                lease.workspace_manifest_sha256 = v4_hash
                lease.workspace_node_id = "node-v4"

            # 1) 迟到的 v3 WAL 前滚同步（经 _sync_rolled_forward_merge_journal_to_db）作用于 v4 租约
            delayed_recovery = MergeJournalRecoveryResult(
                status="rolled_forward",
                intent_key=canonical_merge_intent_key(child_wal.id, cp_wal),
                intent_id=wal["intent_id"],
                run_id=child_wal.id,
                parent_run_id=parent.id,
                checkpoint_id=cp_wal,
                merge_attempt_token=wal["merge_attempt_token"],
                base_version=2,
                parent_version=3,
                manifest_sha256=v3_hash,
                receipt={
                    "merged_paths": ["output/wal_fields.md"],
                    "conflict_paths": [],
                    "skipped_paths": [],
                    "artifact_ids": [],
                    "parent_version": 3,
                    "manifest_sha256": v3_hash,
                    "committed": True,
                },
            )
            await manager._sync_rolled_forward_merge_journal_to_db(
                sessions,
                parent_be._scope,
                delayed_recovery,
                node_id="node-v3",
            )

            async with sessions() as db:
                lease_after = await db.scalar(
                    select(SandboxLease).where(SandboxLease.scope_key == parent_be._scope.scope_key)
                )
                assert lease_after is not None
                assert int(lease_after.workspace_version or 0) == 4
                assert lease_after.workspace_manifest_sha256 == v4_hash
                assert lease_after.workspace_node_id == "node-v4"
                intent_after = await db.scalar(
                    select(WorkspaceMergeIntent).where(WorkspaceMergeIntent.id == wal["intent_id"])
                )
                assert intent_after is not None
                assert intent_after.state == MERGE_INTENT_STATE_MERGED

            # 2) 同版本 (v4) 再次通过单一权威入口提交也绝不覆写 v4 哈希与节点；且不匹配 checkpoint_id 严禁回退 __completed__
            child_strict, _cp_strict = await _complete_child_with_deliverables(
                sessions,
                manager,
                settings,
                parent,
                {"output/strict.md": b"strict-ckpt"},
            )
            async with sessions.begin() as db:
                strict_intent = await db.scalar(
                    select(WorkspaceMergeIntent).where(WorkspaceMergeIntent.child_run_id == child_strict.id)
                )
                assert strict_intent is not None
                strict_intent.checkpoint_id = "__completed__"

            async with sessions.begin() as db:
                _, matched_intent = await commit_workspace_merge_outcome_in_tx(
                    db,
                    scope_key=parent_be._scope.scope_key,
                    child_run_id=child_strict.id,
                    checkpoint_id="non-matching-checkpoint-id",
                    parent_version=4,
                    manifest_sha256=v3_hash,
                    node_id="node-v4-stale",
                    committed=True,
                )
                assert matched_intent is None

            async with sessions() as db:
                lease_v4 = await db.scalar(
                    select(SandboxLease).where(SandboxLease.scope_key == parent_be._scope.scope_key)
                )
                assert lease_v4 is not None
                assert int(lease_v4.workspace_version or 0) == 4
                assert lease_v4.workspace_manifest_sha256 == v4_hash
                assert lease_v4.workspace_node_id == "node-v4"
                strict_check = await db.scalar(
                    select(WorkspaceMergeIntent).where(WorkspaceMergeIntent.child_run_id == child_strict.id)
                )
                assert strict_check is not None
                assert strict_check.state == MERGE_INTENT_STATE_PENDING

            # 3) DESTROYED 租约在 v4 时也不允许被低版本 v3 合并回退版本/摘要
            async with sessions.begin() as db:
                lease_d = await db.scalar(
                    select(SandboxLease).where(SandboxLease.scope_key == parent_be._scope.scope_key)
                )
                assert lease_d is not None
                lease_d.state = SandboxLeaseState.DESTROYED
            async with sessions.begin() as db:
                await commit_workspace_merge_outcome_in_tx(
                    db,
                    scope_key=parent_be._scope.scope_key,
                    parent_version=3,
                    manifest_sha256=v3_hash,
                    node_id="node-v3",
                    create_lease_scope=parent_be._scope,
                    lease_provider=backend.backend_name,
                    committed=True,
                )
            async with sessions() as db:
                lease_d_after = await db.scalar(
                    select(SandboxLease).where(SandboxLease.scope_key == parent_be._scope.scope_key)
                )
                assert lease_d_after is not None
                assert lease_d_after.state == SandboxLeaseState.DESTROYED
                assert int(lease_d_after.workspace_version or 0) == 4
                assert lease_d_after.workspace_manifest_sha256 == v4_hash
    finally:
        await manager.aclose()
        await engine.dispose()


@pytest.mark.anyio
async def test_issue42_06_wal_fsync_eio_aborts_merge_without_overwriting_target_files(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """回归测试 (d)：WAL 写入 os.fsync 抛出 OSError(EIO) 时必须 fail-closed 中止替换、清理临时文件且不覆写目标文件。"""
    engine = create_test_sqlite_engine(tmp_path / "i42-06.db")
    sessions = async_sessionmaker(engine, expire_on_commit=False)
    settings, _ws_root = _make_settings(tmp_path)
    backend = LocalBwrapBackend(settings.code_sandbox, allow_unsafe_fallback=True)
    backend._bwrap_mode = "none"
    manager = SandboxSessionManager(backend=backend, settings=settings, owns_backend=False)

    try:
        with tenant_scope(1):
            await _seed_base(sessions)
            parent = await _seed_run(sessions, thread_id="t-root", workspace_mode=AgentWorkspaceMode.SHARED.value)
            parent_be = SandboxWorkspaceBackend(manager=manager, sessions=sessions, run=parent, settings=settings)
            parent_ws = wrap_run_workspace(parent_be)
            await parent_ws.write_bytes("/workspace/output/report.md", b"original-parent-bytes")
            base_commit = await parent_be.commit()
            parent_dir = parent_be.local_workspace_dir
            assert parent_dir is not None

            child, cp_id = await _complete_child_with_deliverables(
                sessions,
                manager,
                settings,
                parent,
                {"output/report.md": b"child-overwrite-bytes"},
            )

            # 注入真实 EIO 磁盘错误到 WAL 文件 fsync
            def _fsync_eio(_fd: int) -> None:
                raise OSError(errno.EIO, "Input/output error on WAL fsync")

            monkeypatch.setattr(storage_mod.os, "fsync", _fsync_eio)

            with pytest.raises(OSError) as exc_info:
                await commit_isolated_run_deliverables_to_parent(
                    sessions,
                    child.id,
                    manager=manager,
                    expected_checkpoint_id=cp_id,
                    expected_parent_base_version=base_commit.version,
                    settings=settings,
                )
            assert exc_info.value.errno == errno.EIO

            # 目标文件完好保留，WAL 未落盘，无遗留 .yp-tmp-* 临时文件
            assert (parent_dir / "output" / "report.md").read_bytes() == b"original-parent-bytes"
            assert not (parent_dir / MERGE_JOURNAL_FILENAME).exists()
            assert not [p for p in parent_dir.iterdir() if p.name.startswith(".yp-tmp-")]
            assert read_workspace_meta_sync(parent_dir)["version"] == base_commit.version

            # 同时验证 _fsync_dir_sync 仅容忍 EINVAL/ENOTSUP，而真实 EIO 必须重抛
            for tolerated_err in (errno.EINVAL, errno.ENOTSUP):
                monkeypatch.setattr(
                    storage_mod.os,
                    "fsync",
                    lambda _fd, _err=tolerated_err: (_ for _ in ()).throw(OSError(_err, "unsupported")),
                )
                storage_mod._fsync_dir_sync(0)

            monkeypatch.setattr(storage_mod.os, "fsync", _fsync_eio)
            with pytest.raises(OSError) as dir_exc:
                storage_mod._fsync_dir_sync(0)
            assert dir_exc.value.errno == errno.EIO
    finally:
        await manager.aclose()
        await engine.dispose()


@pytest.mark.anyio
async def test_issue42_07_frozen_deliverable_v2_schema_and_corrupted_entry_fail_closed(
    tmp_path: Path,
) -> None:
    """回归测试 (e)：冻结交付清单采用 v2 结构化字典编码，任何损坏冻结条目必须 fail-closed 抛 WorkspaceUnrecoverableError。"""
    engine = create_test_sqlite_engine(tmp_path / "i42-07.db")
    sessions = async_sessionmaker(engine, expire_on_commit=False)
    settings, _ws_root = _make_settings(tmp_path)
    backend = LocalBwrapBackend(settings.code_sandbox, allow_unsafe_fallback=True)
    backend._bwrap_mode = "none"
    manager = SandboxSessionManager(backend=backend, settings=settings, owns_backend=False)

    try:
        with tenant_scope(1):
            await _seed_base(sessions)
            parent = await _seed_run(sessions, thread_id="t-root", workspace_mode=AgentWorkspaceMode.SHARED.value)
            parent_be = SandboxWorkspaceBackend(manager=manager, sessions=sessions, run=parent, settings=settings)
            parent_ws = wrap_run_workspace(parent_be)
            await parent_ws.write_bytes("/workspace/base.md", b"v0")
            await parent_be.commit()

            payload = b"v2-schema-deliverable"
            child, cp_id = await _complete_child_with_deliverables(
                sessions,
                manager,
                settings,
                parent,
                {"output/v2.md": payload},
            )

            # 1) 验证落盘格式为显式 v2 结构化字典
            async with sessions() as db:
                intent = await db.scalar(
                    select(WorkspaceMergeIntent).where(WorkspaceMergeIntent.child_run_id == child.id)
                )
                assert intent is not None
                raw_manifest = intent.declared_output_paths
                assert isinstance(raw_manifest, dict)
                assert raw_manifest["schema_version"] == 2
                assert raw_manifest["frozen"] is True
                assert raw_manifest["declared_paths"] == ["output/v2.md"]
                assert len(raw_manifest["deliverables"]) == 1

            # 2) 损坏 v2 冻结交付条目（缺失 sha256）-> fail-closed 抛 WorkspaceUnrecoverableError，绝不静默退化为空清单
            async with sessions.begin() as db:
                intent_row = await db.scalar(
                    select(WorkspaceMergeIntent).where(WorkspaceMergeIntent.child_run_id == child.id)
                )
                assert intent_row is not None
                intent_row.declared_output_paths = {
                    "schema_version": 2,
                    "declared_paths": ["output/v2.md"],
                    "frozen": True,
                    "deliverables": [
                        {
                            "path": "output/v2.md",
                            "artifact_id": "art-corrupt",
                            "sha256": "",
                            "byte_size": 10,
                        }
                    ],
                }

            async with sessions() as db:
                corrupt_intent = await db.scalar(
                    select(WorkspaceMergeIntent).where(WorkspaceMergeIntent.child_run_id == child.id)
                )
                assert corrupt_intent is not None
                with pytest.raises(WorkspaceUnrecoverableError):
                    extract_expected_deliverables_from_intent(corrupt_intent)

            with pytest.raises(WorkspaceUnrecoverableError):
                await commit_isolated_run_deliverables_to_parent(
                    sessions,
                    child.id,
                    manager=manager,
                    expected_checkpoint_id=cp_id,
                    settings=settings,
                )

            async with sessions() as db:
                still_unmerged = await db.scalar(
                    select(WorkspaceMergeIntent).where(WorkspaceMergeIntent.child_run_id == child.id)
                )
                assert still_unmerged is not None
                assert still_unmerged.state != MERGE_INTENT_STATE_MERGED

            # 3) 损坏历史 v1 列表条目 -> 同样 fail-closed，绝不静默跳过变成空清单
            async with sessions.begin() as db:
                intent_row = await db.scalar(
                    select(WorkspaceMergeIntent).where(WorkspaceMergeIntent.child_run_id == child.id)
                )
                assert intent_row is not None
                intent_row.declared_output_paths = [
                    "output/v2.md",
                    {"_kind": "expected_deliverable", "path": "output/v2.md", "byte_size": -1},
                ]  # type: ignore[assignment]

            async with sessions() as db:
                corrupt_v1 = await db.scalar(
                    select(WorkspaceMergeIntent).where(WorkspaceMergeIntent.child_run_id == child.id)
                )
                assert corrupt_v1 is not None
                with pytest.raises(WorkspaceUnrecoverableError):
                    extract_expected_deliverables_from_intent(corrupt_v1)

            # 4) 合法旧版 list[str] 与合法 v1 列表仍向后兼容
            async with sessions.begin() as db:
                intent_row = await db.scalar(
                    select(WorkspaceMergeIntent).where(WorkspaceMergeIntent.child_run_id == child.id)
                )
                assert intent_row is not None
                intent_row.declared_output_paths = ["output/legacy.md"]

            async with sessions() as db:
                legacy_intent = await db.scalar(
                    select(WorkspaceMergeIntent).where(WorkspaceMergeIntent.child_run_id == child.id)
                )
                assert legacy_intent is not None
                assert extract_expected_deliverables_from_intent(legacy_intent) == ()
    finally:
        await manager.aclose()
        await engine.dispose()
