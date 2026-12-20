# -*- coding: utf-8 -*-
"""A3 验收与对抗回归测试：
1) 父工作区 os.replace 后、WorkspaceMergeIntent DB MERGED 提交前崩溃的磁盘回执幂等恢复（含父后续编辑、旧版本校验、有界淘汰与 ensure_storage_lease 失败传播）；
2) 过期 .yp-merge-stage-* / .yp-merge-staging-* 跨进程 flock 清理与 finalization.py 单主重试计数；
3) 父卷缺失/版本回退在 MERGING 与 mkdir 前失败关闭、对象存储缺失失败关闭、受控沙箱重建快照导入失败关闭；
4) RunToolAction UNKNOWN 外部副作用守卫（同动作/同运行/跨运行同线程阻断、动态 WRITE 解析阻断、SQL 围栏迟到回执与人工核对解锁）；
5) 收件箱恢复后产物/租户权限实时复核（防越权/过期/删除/跨租户产物泄露）与可审计死信重放及崩溃边界恢复。
"""

from __future__ import annotations

import asyncio
from datetime import timedelta
from decimal import Decimal
import hashlib
import json
import os
from pathlib import Path
import shutil
import time
from typing import Any
from uuid import uuid4

from pydantic_ai.exceptions import ToolFailed
from pydantic_ai.messages import ModelResponse, TextPart, ToolCallPart
import pytest
from sqlalchemy import select
from sqlalchemy.ext.asyncio import async_sessionmaker

from app.core.enums.agent import AgentWorkspaceMode
from app.core.enums.artifact import ArtifactOrigin, ArtifactState, ArtifactVisibility
from app.core.enums.governance import TenantMemberStatus
from app.core.enums.model import ModelCapability
from app.core.enums.run import RunCallKind, RunState, ToolActionState, ToolFailureDisposition
from app.core.enums.tool import BuiltinCapability, RecoveryPolicy, SandboxLeaseState, ToolAuthOutcome, ToolAuthReason, ToolEffect, ToolKind
from app.core.execution import RunConflictError
from app.core.settings import AppSettings, ArtifactStorageSettings, CodeSandboxSettings
from app.core.tenant import tenant_scope
from app.models.agent import AgentConfig
from app.models.artifact import Artifact
from app.models.auth import Admin, AuditEvent
from app.models.base import shanghai_now
from app.models.provider import ModelCatalog, ProviderConnection
from app.models.run import AgentMessageAttachment, AgentRun, AgentRunMessage, RunToolAction
from app.models.sandbox import SandboxLease, WorkspaceMergeIntent
from app.models.session import AgentSession, SessionInboxEvent
from app.models.tenant import Tenant, TenantMember
from app.services.artifacts.blob import BlobNotFoundError, delete_blob, write_bytes_blob
from app.services.auth.approvals import canonicalize_tool_arguments
from app.services.auth.authorization import (
    ResourceAuthorizationFact,
    ToolAuthorizationDecision,
    ToolBinding,
    ToolDefinition,
    register_resource_fact_resolver,
    unregister_resource_fact_resolver,
)
from app.services.harness.decisions import LoopOutcome
from app.services.harness.state import HarnessState, RuntimeRunConfig
from app.services.runtime.attempts import attempt_from_run, claim_run
from app.services.runtime.finalization import complete_run, fail_run, finalize_run
from app.services.runtime.lifecycle import create_run
from app.services.runtime.steps import RunExecutionContext, save_step_snapshot
from app.services.sandbox.backends.bwrap import LocalBwrapBackend
from app.services.sandbox.compute import ComputeExecRequest, ComputeExecResult, ComputeInstanceStatus
from app.services.sandbox.lifecycle import SandboxSessionManager
from app.services.sandbox.mounts import (
    BackendCapabilities,
    MountPlan,
    ProvisioningIdentity,
    SandboxFileEntry,
    WorkspaceUnrecoverableError,
    build_safe_tar_gz,
)
from app.services.sandbox.storage import (
    MERGE_STALE_SECONDS,
    WorkspacePathLockRegistry,
    canonical_merge_intent_key,
    compute_workspace_manifest_sync,
    read_workspace_meta_sync,
    sweep_stale_merge_staging_dirs_sync,
    sync_workspace_meta_sync,
)
from app.services.sandbox.workspace import (
    MERGE_INTENT_STATE_MERGED,
    MERGE_INTENT_STATE_MERGING,
    MERGE_INTENT_STATE_RETRYABLE,
    SandboxWorkspaceBackend,
    SandboxWorkspaceCapability,
    commit_isolated_run_deliverables_to_parent,
    wrap_run_workspace,
)
from app.services.sessions.inbox import (
    INBOX_MAX_DELIVERY_ATTEMPTS,
    INBOX_SOURCE_SUBAGENT_TERMINAL,
    INBOX_STATE_CLAIMED,
    INBOX_STATE_CONSUMED,
    INBOX_STATE_DEAD_LETTER,
    INBOX_STATE_DISPATCHED,
    INBOX_STATE_EXPIRED,
    INBOX_STATE_PENDING,
    claim_due_session_inbox_batch,
    enqueue_session_inbox_event,
    execute_session_inbox_wakeup,
    list_dead_letter_inbox_events,
    peek_running_inbox_events,
    register_inbox_plugins,
    replay_dead_letter_inbox_events,
)
from app.services.tools.bindings import ToolSpec
from app.services.tools.builtin.workspace import publish_workspace_output_deliverables
from app.services.tools.invocation import (
    PlannedToolActionInput,
    acquire_action_dispatch,
    complete_action_dispatch,
    prepare_planned_tool_actions,
    reconcile_unknown_action,
    run_governed_tool_call,
)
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
        db.add(AgentSession(id="s-a3", owner_id=1, thread_id="t-root", title="A3 Session", model_id=1, agent_id=1))


async def _seed_run(
    sessions: async_sessionmaker[Any],
    *,
    thread_id: str | None = None,
    parent_run_id: str | None = None,
    workspace_mode: str = AgentWorkspaceMode.SHARED.value,
    session_id: str | None = "s-a3",
) -> AgentRun:
    async with sessions.begin() as db:
        run = await create_run(
            db,
            1,
            agent_id=1,
            session_id=session_id,
            thread_id=thread_id,
            model_id=1,
            input_text="a3 test",
            parent_run_id=parent_run_id,
            workspace_mode=workspace_mode,
            agent_config_version=1,
            agent_system_prompt="",
            agent_temperature=Decimal("1"),
            agent_max_output_tokens=None,
            agent_builtin_capabilities=[BuiltinCapability.CODE_EXECUTION.value],
        )
        claimed = await claim_run(db, run.id, worker_id="w-a3")
        return claimed


async def _complete_child_with_deliverable(
    sessions: async_sessionmaker[Any],
    manager: SandboxSessionManager,
    settings: AppSettings,
    parent: AgentRun,
    *,
    rel_path: str = "output/report.md",
    content: bytes = b"child-v1-bytes",
) -> tuple[AgentRun, str]:
    child = await _seed_run(
        sessions,
        parent_run_id=parent.id,
        workspace_mode=AgentWorkspaceMode.ISOLATED.value,
    )
    c_be = SandboxWorkspaceBackend(manager=manager, sessions=sessions, run=child, settings=settings)
    c_ws = wrap_run_workspace(c_be)
    c_cap = SandboxWorkspaceCapability(c_ws, backend=c_be)
    await c_ws.write_bytes(f"/workspace/{rel_path}", content)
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
async def test_a3_01_crash_after_disk_os_replace_before_db_merged_short_circuits_idempotently(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """崩溃边界 1：父目录 os.replace + .yp-workspace-meta.json 落盘后、ensure_storage_lease / DB MERGED 前崩溃：
    - ensure_storage_lease 报错不再静默吞掉，intent 转为 retryable；
    - 崩溃后父运行立即改写同一文件并推进版本号；
    - 重试时（即使携带旧 expected_parent_base_version 且对象存储已不可达）从磁盘回执幂等短路：
      零冲突副本、不覆盖父新修改、不二次升版、不触发 WorkspaceVersionConflictError，最终稳定落盘 MERGED。
    """
    engine = create_test_sqlite_engine(tmp_path / "a3-01.db")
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
            await parent_ws.write_bytes("/workspace/base.md", b"base-v0")
            base_commit = await parent_be.commit()
            parent_dir = parent_be.local_workspace_dir
            assert parent_dir is not None

            child, cp_id = await _complete_child_with_deliverable(
                sessions,
                manager,
                settings,
                parent,
                rel_path="output/report.md",
                content=b"child-v1-bytes",
            )

            # 注入崩溃：disk os.replace 已成功并落盘 applied_merge_intents，随后 ensure_storage_lease 抛错模拟 DB/租约写入崩溃
            orig_ensure_lease = manager.ensure_storage_lease

            async def _crash_on_lease(*_args: Any, **_kwargs: Any) -> int:
                raise RuntimeError("simulated_crash_after_disk_replace")

            monkeypatch.setattr(manager, "ensure_storage_lease", _crash_on_lease)
            with pytest.raises(RuntimeError, match="simulated_crash_after_disk_replace"):
                await commit_isolated_run_deliverables_to_parent(
                    sessions,
                    child.id,
                    manager=manager,
                    expected_checkpoint_id=cp_id,
                    declared_output_paths=["output/report.md"],
                    expected_parent_base_version=base_commit.version,
                    settings=settings,
                )

            # 1) 验证磁盘已落位 + 回执已持久化 + DB intent 停留在 retryable（未静默吞错！）
            assert (parent_dir / "output" / "report.md").read_bytes() == b"child-v1-bytes"
            meta_after_crash = read_workspace_meta_sync(parent_dir)
            ver_after_disk = int(meta_after_crash["version"])
            assert ver_after_disk == base_commit.version + 1
            intent_key = canonical_merge_intent_key(child.id, cp_id)
            assert intent_key in meta_after_crash["applied_merge_intents"]
            assert meta_after_crash["applied_merge_intents"][intent_key]["committed"] is True

            async with sessions() as db:
                intent = await db.scalar(
                    select(WorkspaceMergeIntent).where(WorkspaceMergeIntent.child_run_id == child.id)
                )
                assert intent is not None
                assert intent.state == MERGE_INTENT_STATE_RETRYABLE
                assert int(intent.attempts or 0) == 1
                assert "simulated_crash_after_disk_replace" in str(intent.last_error or "")

            # 2) 恢复 ensure_storage_lease；在重试到来之前，父运行直接编辑同一 output/report.md（推进父版本并保留回执）
            monkeypatch.setattr(manager, "ensure_storage_lease", orig_ensure_lease)
            await parent_ws.write_bytes("/workspace/output/report.md", b"parent-newer-edit")
            parent_newer_commit = await parent_be.commit()
            ver_after_parent_edit = int(read_workspace_meta_sync(parent_dir)["version"])
            assert ver_after_parent_edit == parent_newer_commit.version
            assert intent_key in read_workspace_meta_sync(parent_dir)["applied_merge_intents"]

            # 删除子产物底层对象存储 blob，证明磁盘回执短路甚至无需重读 S3
            async with sessions() as db:
                art = await db.scalar(select(Artifact).where(Artifact.run_id == child.id))
                assert art is not None and art.storage_key
                await delete_blob(art.storage_key, settings=settings.artifact)

            # 3) 重试（携带已过期的 expected_parent_base_version=base_commit.version）
            res_retry = await commit_isolated_run_deliverables_to_parent(
                sessions,
                child.id,
                manager=manager,
                expected_checkpoint_id=cp_id,
                declared_output_paths=["output/report.md"],
                expected_parent_base_version=base_commit.version,
                settings=settings,
            )
            assert res_retry is not None
            assert res_retry.committed is True
            assert res_retry.committed_paths == ("output/report.md",)
            assert res_retry.conflict_paths == ()
            assert res_retry.parent_version == ver_after_disk

            # 验证：无冲突副本、父新修改未被覆盖、父磁盘版本号未二次递增
            assert (parent_dir / "output" / "report.md").read_bytes() == b"parent-newer-edit"
            assert not any(p.name.startswith("conflict-") for p in (parent_dir / "output").iterdir())
            assert int(read_workspace_meta_sync(parent_dir)["version"]) == ver_after_parent_edit

            async with sessions() as db:
                intent_done = await db.scalar(
                    select(WorkspaceMergeIntent).where(WorkspaceMergeIntent.child_run_id == child.id)
                )
                assert intent_done is not None
                assert intent_done.state == MERGE_INTENT_STATE_MERGED
                assert intent_done.committed is True
                assert intent_done.merged_paths == ["output/report.md"]
                assert intent_done.conflict_paths == []
                assert intent_done.result_parent_version == ver_after_disk
                lease_row = await db.scalar(
                    select(SandboxLease).where(SandboxLease.scope_key == "t1:u1:session:s-a3")
                )
                assert lease_row is not None
                assert int(lease_row.workspace_version or 0) == ver_after_parent_edit

            # 4) 验证 applied_merge_intents 有界上限（<= 256 条，按 recorded_at_ns FIFO 淘汰最旧条目）
            meta_file = parent_dir / ".yp-workspace-meta.json"
            raw_meta = json.loads(meta_file.read_text(encoding="utf-8"))
            raw_meta["applied_merge_intents"] = {
                f"run-{i:04d}:ckpt": {
                    "merged_paths": [f"output/f-{i}.txt"],
                    "conflict_paths": [],
                    "skipped_paths": [],
                    "artifact_ids": [],
                    "parent_version": i + 1,
                    "manifest_sha256": "abc",
                    "committed": True,
                    "recorded_at_ns": 1000 + i,
                }
                for i in range(300)
            }
            meta_file.write_text(json.dumps(raw_meta, sort_keys=True), encoding="utf-8")
            bounded_meta = read_workspace_meta_sync(parent_dir)
            assert len(bounded_meta["applied_merge_intents"]) == 256
            assert "run-0000:ckpt" not in bounded_meta["applied_merge_intents"]
            assert "run-0043:ckpt" not in bounded_meta["applied_merge_intents"]
            assert "run-0044:ckpt" in bounded_meta["applied_merge_intents"]
            assert "run-0299:ckpt" in bounded_meta["applied_merge_intents"]
    finally:
        await manager.aclose()
        await engine.dispose()


@pytest.mark.anyio
async def test_a3_02_stale_merge_staging_sweep_and_finalization_single_retry_accounting(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """验证：
    1) 过期 .yp-merge-staging-* 与 .yp-merge-stage-* 目录在 flock 下被清理，未过期目录保留；
    2) finalization.py 不再无令牌二次调用 mark_isolated_workspace_merge_pending_retry（attempts 严格为 1）。
    """
    ws_dir = tmp_path / "ws-sweep"
    ws_dir.mkdir(parents=True)
    now_ts = time.time()

    stale_a = ws_dir / ".yp-merge-staging-stale1"
    stale_b = ws_dir / ".yp-merge-stage-stale2"
    fresh = ws_dir / ".yp-merge-staging-fresh"
    for d in (stale_a, stale_b, fresh):
        d.mkdir()
        (d / "part.bin").write_bytes(b"data")
    os.utime(stale_a, (now_ts - MERGE_STALE_SECONDS - 60, now_ts - MERGE_STALE_SECONDS - 60))
    os.utime(stale_b, (now_ts - MERGE_STALE_SECONDS - 30, now_ts - MERGE_STALE_SECONDS - 30))
    os.utime(fresh, (now_ts - 5, now_ts - 5))

    swept = sweep_stale_merge_staging_dirs_sync(ws_dir, now_ts=now_ts)
    assert swept == 2
    assert not stale_a.exists()
    assert not stale_b.exists()
    assert fresh.exists()

    # 验证 finalize_run 失败时 attempts 只递增 1 次（单主记账，无双重 mark_isolated_workspace_merge_pending_retry）
    engine = create_test_sqlite_engine(tmp_path / "a3-02.db")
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
            await parent_be.write_bytes("/workspace/base.md", b"v0")
            await parent_be.commit()

            child = await _seed_run(
                sessions,
                parent_run_id=parent.id,
                workspace_mode=AgentWorkspaceMode.ISOLATED.value,
            )
            c_be = SandboxWorkspaceBackend(manager=manager, sessions=sessions, run=child, settings=settings)
            c_ws = wrap_run_workspace(c_be)
            c_cap = SandboxWorkspaceCapability(c_ws, backend=c_be)
            await c_ws.write_bytes("/workspace/output/final_out.md", b"payload-from-finalize")

            async with sessions.begin() as db:
                snap = await save_step_snapshot(
                    db,
                    thread_id=child.thread_id,
                    run_id=child.id,
                    owner_id=1,
                    node_name="model",
                    step_index=1,
                    state=HarnessState(),
                    lease_token=child.lease_token or "",
                    tenant_id=1,
                )
                row = await db.get(AgentRun, child.id)
                assert row is not None
                row.checkpoint_id = snap.id
                await db.flush()
                cp_id = snap.id

            import app.services.sandbox.workspace as sandbox_ws_mod

            async def _fail_blob_merge(*_args: Any, **_kwargs: Any) -> Any:
                raise OSError("transient_io_failure")

            monkeypatch.setattr(sandbox_ws_mod, "commit_deliverable_blobs_to_parent_workspace", _fail_blob_merge)

            class _FakeResolvedToolset:
                capabilities = (c_cap,)

            ctx = RunExecutionContext(
                sessions=sessions,
                run=child,
                attempt=attempt_from_run(child),
                model=None,  # type: ignore[arg-type]
                catalog_model=None,
                resolved_toolset=_FakeResolvedToolset(),  # type: ignore[arg-type]
                interrupt=None,
                session_allowed_names=frozenset(),
                input_content="a3 test",
                runtime_config=RuntimeRunConfig(
                    run_id=child.id,
                    owner_id=1,
                    thread_id=child.thread_id,
                    model_id=1,
                    tool_names=(),
                    lease_token=child.lease_token,
                    context_window=32768,
                ),
                resume=False,
                resolve_tools=None,
                settings=settings,
            )
            outcome = LoopOutcome(
                messages=[ModelResponse(parts=[TextPart(content="已完成任务")])],
                state=HarnessState(),
                checkpoint_id=cp_id,
                step_index=1,
            )
            finalized = await finalize_run(ctx, outcome)
            assert finalized.state == RunState.COMPLETED

            async with sessions() as db:
                intent = await db.scalar(
                    select(WorkspaceMergeIntent).where(WorkspaceMergeIntent.child_run_id == child.id)
                )
                assert intent is not None
                assert intent.state == MERGE_INTENT_STATE_RETRYABLE
                assert int(intent.attempts or 0) == 1
                assert "transient_io_failure" in str(intent.last_error or "")
    finally:
        await manager.aclose()
        await engine.dispose()


@pytest.mark.anyio
async def test_a3_03_missing_parent_volume_blob_unavailable_and_rebuild_import_fail_closed(
    tmp_path: Path,
) -> None:
    """验证失败关闭边界：
    1) 父持久卷缺失时，verify_persistent_volume_recoverable 在 MERGING 和 staging mkdir 前即抛 WorkspaceUnrecoverableError，
       绝不悄悄创建 version=0 空父目录，且 intent 停在 retryable 而非卡死在 merging；
    2) 子交付物对象存储 blob 缺失时抛 BlobNotFoundError，父目录零污染且 intent 为 retryable；
    3) 受控沙箱重建中 rebuilt_workspace_file / rebuilt_workspace_archive 导入失败时抛 WorkspaceUnrecoverableError，
       绝不激活空工作区。
    """
    engine = create_test_sqlite_engine(tmp_path / "a3-03.db")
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
            await parent_be.write_bytes("/workspace/important.txt", b"must-not-be-wiped")
            await parent_be.commit()
            parent_dir = parent_be.local_workspace_dir
            assert parent_dir is not None and parent_dir.is_dir()

            child, cp_id = await _complete_child_with_deliverable(
                sessions,
                manager,
                settings,
                parent,
                rel_path="output/deliverable.md",
                content=b"child-deliverable",
            )

            # 1) 删除父持久卷目录（模拟卷卸载/跨节点丢失）
            shutil.rmtree(parent_dir)
            assert not parent_dir.exists()

            with pytest.raises(WorkspaceUnrecoverableError):
                await commit_isolated_run_deliverables_to_parent(
                    sessions,
                    child.id,
                    manager=manager,
                    expected_checkpoint_id=cp_id,
                    declared_output_paths=["output/deliverable.md"],
                    settings=settings,
                )

            # 严禁在校验前 mkdir 空父目录，且 intent 不得卡死在 MERGING
            assert not parent_dir.exists()
            async with sessions() as db:
                intent = await db.scalar(
                    select(WorkspaceMergeIntent).where(WorkspaceMergeIntent.child_run_id == child.id)
                )
                assert intent is not None
                assert intent.state == MERGE_INTENT_STATE_RETRYABLE
                assert intent.state != MERGE_INTENT_STATE_MERGING
                assert "WorkspaceUnrecoverableError" in str(intent.last_error or "")

            # 2) 恢复父卷并删除对象存储 blob -> 必须报 BlobNotFoundError 且不标记 MERGED
            parent_dir.mkdir(parents=True)
            await parent_be.write_bytes("/workspace/important.txt", b"must-not-be-wiped")
            # 将本地卷版本同步到账本版本以上以通过可恢复性检查
            async with sessions() as db:
                lease = await db.scalar(select(SandboxLease).where(SandboxLease.scope_key == "t1:u1:session:s-a3"))
                assert lease is not None
                target_ver = int(lease.workspace_version or 1) + 1

            new_manifest, new_outputs = compute_workspace_manifest_sync(parent_dir)
            sync_workspace_meta_sync(parent_dir, version=target_ver, manifest_sha256=new_manifest, output_paths=new_outputs)
            async with sessions.begin() as db:
                lease = await db.scalar(select(SandboxLease).where(SandboxLease.scope_key == "t1:u1:session:s-a3"))
                assert lease is not None
                lease.workspace_version = target_ver
                lease.workspace_manifest_sha256 = new_manifest

            async with sessions() as db:
                art = await db.scalar(select(Artifact).where(Artifact.run_id == child.id))
                assert art is not None and art.storage_key
                await delete_blob(art.storage_key, settings=settings.artifact)

            with pytest.raises(BlobNotFoundError):
                await commit_isolated_run_deliverables_to_parent(
                    sessions,
                    child.id,
                    manager=manager,
                    expected_checkpoint_id=cp_id,
                    declared_output_paths=["output/deliverable.md"],
                    settings=settings,
                )
            assert not (parent_dir / "output" / "deliverable.md").exists()
            async with sessions() as db:
                intent_blob = await db.scalar(
                    select(WorkspaceMergeIntent).where(WorkspaceMergeIntent.child_run_id == child.id)
                )
                assert intent_blob is not None
                assert intent_blob.state == MERGE_INTENT_STATE_RETRYABLE
    finally:
        await manager.aclose()
        await engine.dispose()

    # 3) 受控沙箱重建：rebuilt_workspace_file / rebuilt_workspace_archive 导入失败必须失败关闭（WorkspaceUnrecoverableError）
    class _EphemeralRebuildInstance:
        def __init__(self, instance_id: str, mount_plan: MountPlan, ws_dir: Path, *, fail_import: bool, use_file_api: bool) -> None:
            self.instance_id = instance_id
            self.mount_plan = mount_plan
            self.ws_dir = ws_dir
            self.fail_import = fail_import
            self.use_file_api = use_file_api
            self.destroyed = False

        async def exec(self, request: ComputeExecRequest) -> ComputeExecResult:
            del request
            return ComputeExecResult(exit_code=0, stdout="", stderr="")

        async def inspect(self) -> ComputeInstanceStatus:
            return ComputeInstanceStatus(alive=not self.destroyed, network_deny=True)

        async def destroy(self) -> None:
            self.destroyed = True

    class _FailImportStorage:
        def __init__(self, inst: _EphemeralRebuildInstance) -> None:
            self._inst = inst
            self.workspace_dir = inst.ws_dir

        async def list_entries(self, root: Any = "workspace") -> list[Any]:
            if root == "workspace" and not self._inst.fail_import:
                return [SandboxFileEntry(path="keep.txt", byte_size=len(b"must-survive"))]
            return []

        async def stat_entry(self, root: Any, rel_path: str) -> Any:
            if root == "workspace" and not self._inst.fail_import and rel_path == "keep.txt":
                return (False, len(b"must-survive"))
            return None

        async def read_bytes(self, rel_path: str, *, root: Any = "workspace", max_bytes: int | None = None) -> bytes:
            del max_bytes
            if root == "workspace" and not self._inst.fail_import and rel_path == "keep.txt":
                return b"must-survive"
            raise FileNotFoundError(rel_path)

        async def copy_file_to_local(self, rel_path: str, dest: Path, *, root: Any = "workspace", max_bytes: int | None = None) -> int:
            del rel_path, dest, root, max_bytes
            return 0

        async def write_bytes(self, rel_path: str, data: bytes, *, append: bool = False, expected_base_version: int | None = None) -> int:
            del rel_path, append, expected_base_version
            return len(data)

        async def make_dir(self, rel_path: str) -> None:
            del rel_path

        async def delete_file(self, rel_path: str, *, expected_base_version: int | None = None) -> None:
            del rel_path, expected_base_version

        async def move_file(self, src_rel_path: str, dst_rel_path: str, *, overwrite: bool = False, expected_base_version: int | None = None) -> int:
            del src_rel_path, dst_rel_path, overwrite, expected_base_version
            return 0

        async def write_input_file(self, filename: str, data: bytes) -> int:
            del filename
            return len(data)

        async def delete_input_file(self, filename: str) -> None:
            del filename

        async def write_skill_file(self, rel_path: str, data: bytes) -> int:
            del rel_path
            return len(data)

        async def delete_skill_file(self, rel_path: str) -> None:
            del rel_path

        async def export_snapshot_tar(self) -> bytes:
            return build_safe_tar_gz({"keep.txt": b"must-survive"})

        async def import_snapshot_tar(self, archive: bytes) -> None:
            del archive
            if self._inst.fail_import:
                raise OSError("corrupt_rebuild_archive")

    class _FailImportFileStorage(_FailImportStorage):
        async def export_snapshot_tar_to_file(self, dest: Path) -> int:
            data = build_safe_tar_gz({"keep.txt": b"must-survive"})
            dest.write_bytes(data)
            return len(data)

        async def import_snapshot_tar_from_file(self, src: Path) -> None:
            del src
            if self._inst.fail_import:
                raise OSError("corrupt_rebuild_file")

    class _RebuildMockBackend:
        backend_name = "mock-ephemeral"
        supports_persistent_workspace_volumes = False
        capabilities = BackendCapabilities(
            backend_name="mock-ephemeral",
            supports_network_deny=True,
            supports_readonly_workspace=True,
            supports_readonly_input=True,
            supports_native_skill_mounts=False,
            supports_persistent_workspace_volumes=False,
            supports_resource_limits=True,
            supports_background_commands=False,
            supports_pid_isolation=True,
        )

        def __init__(self, base_dir: Path, *, use_file_api: bool) -> None:
            self._base_dir = base_dir
            self._use_file_api = use_file_api
            self.created: list[_EphemeralRebuildInstance] = []

        async def provision(
            self,
            mount_plan: MountPlan,
            identity: ProvisioningIdentity | None = None,
            *,
            ttl_seconds: int = 300,
        ) -> _EphemeralRebuildInstance:
            del identity, ttl_seconds
            idx = len(self.created) + 1
            d = self._base_dir / f"inst-{idx}"
            d.mkdir(parents=True, exist_ok=True)
            inst = _EphemeralRebuildInstance(
                f"sbx-{idx}",
                mount_plan,
                d,
                fail_import=(idx >= 2),
                use_file_api=self._use_file_api,
            )
            self.created.append(inst)
            return inst

        async def connect(self, instance_id: str) -> _EphemeralRebuildInstance | None:
            for inst in self.created:
                if inst.instance_id == instance_id and not inst.destroyed:
                    return inst
            return None

        def open_workspace_storage(
            self,
            instance: _EphemeralRebuildInstance,
            *,
            scope_key: str | None = None,
            lock_registry: WorkspacePathLockRegistry | None = None,
        ) -> Any:
            del scope_key, lock_registry
            if self._use_file_api:
                return _FailImportFileStorage(instance)
            return _FailImportStorage(instance)

        async def aclose(self) -> None:
            return None

    for use_file_api in (True, False):
        sub_dir = tmp_path / f"rebuild-file-{use_file_api}"
        sub_dir.mkdir()
        eng2 = create_test_sqlite_engine(sub_dir / "rebuild.db")
        sess2 = async_sessionmaker(eng2, expire_on_commit=False)
        mock_be = _RebuildMockBackend(sub_dir, use_file_api=use_file_api)
        high_settings = AppSettings(
            code_sandbox=CodeSandboxSettings(
                backend="bwrap",
                storage_dir=str(sub_dir / "store"),
                workspace_dir=str(sub_dir / "ws"),
                cpus=2.0,
                memory_mib=2048,
                enable_network_deny_policy=False,
            )
        )
        tight_settings = AppSettings(
            code_sandbox=CodeSandboxSettings(
                backend="bwrap",
                storage_dir=str(sub_dir / "store"),
                workspace_dir=str(sub_dir / "ws"),
                cpus=1.0,
                memory_mib=1024,
                heavy_cpus=1.0,
                heavy_memory_mib=1024,
                enable_network_deny_policy=False,
            )
        )
        mgr2 = SandboxSessionManager(backend=mock_be, settings=high_settings, owns_backend=False)  # type: ignore[arg-type]
        try:
            with tenant_scope(1):
                await _seed_base(sess2)
                run = await _seed_run(sess2, thread_id="t-root")
                first_handle = await mgr2.acquire_for_run(sess2, run, high_settings, hydrate=False)
                assert first_handle.compute.instance_id == "sbx-1"

                # 收紧配额触发受控重建 -> 导入重建快照失败时必须抛 WorkspaceUnrecoverableError，绝不激活空实例
                with pytest.raises(WorkspaceUnrecoverableError, match="拒绝激活空工作区"):
                    await mgr2.acquire_for_run(sess2, run, tight_settings, hydrate=False)

                assert len(mock_be.created) == 2
                assert mock_be.created[1].destroyed is True
                assert not mgr2.has_active_run(run.id)
                async with sess2() as db:
                    lease = await db.scalar(select(SandboxLease).where(SandboxLease.scope_key == first_handle.scope.scope_key))
                    assert lease is not None
                    assert lease.state != SandboxLeaseState.ACTIVE
        finally:
            await mgr2.aclose()
            await eng2.dispose()


@pytest.mark.anyio
async def test_a3_04_unknown_external_side_effect_guard_cross_run_and_fenced_late_receipt(
    tmp_path: Path,
) -> None:
    """验证外部副作用 UNKNOWN 对账守卫：
    1) 同动作重放（UNKNOWN / DISPATCHING）、同运行新 call_id 重试、以及跨运行同线程重试均严禁静默重发；
    2) 即使 spec.effect 初始为 READ 但由 resource_fact_resolver 升级为 WRITE，也会被 UNKNOWN 守卫阻断；
    3) 人工 reconcile_unknown_action(confirm_not_executed) 确认未发生后，后续运行可合法执行；
    4) complete_action_dispatch 通过 SQL 围栏阻止失权旧 Attempt 覆盖 DISPATCHING，仅追加 late_receipts。
    """
    engine = create_test_sqlite_engine(tmp_path / "a3-04.db")
    sessions = async_sessionmaker(engine, expire_on_commit=False)
    settings, _ws_root = _make_settings(tmp_path)

    def _make_write_spec(name: str, *, effect: ToolEffect = ToolEffect.WRITE, resource_type: str = "") -> ToolSpec:
        defn = ToolDefinition(
            name=name,
            effect=effect,
            recovery=RecoveryPolicy.MANUAL,
            call_kind=RunCallKind.MCP,
            tool_kind=ToolKind.MCP,
        )
        decision = ToolAuthorizationDecision(outcome=ToolAuthOutcome.ALLOW, reason=ToolAuthReason.ALLOWED)
        binding = ToolBinding(tool_name=name, decision=decision, resource_type=resource_type)
        return ToolSpec(definition=defn, binding=binding, factory=None, enabled=lambda _r: True)

    try:
        with tenant_scope(1):
            await _seed_base(sessions)
            run1 = await _seed_run(sessions, thread_id="t-root")
            att1 = attempt_from_run(run1)
            _, args_digest, _ = canonicalize_tool_arguments({"order_id": "ord-999"})

            async with sessions.begin() as db:
                snap1 = await save_step_snapshot(
                    db,
                    thread_id=run1.thread_id,
                    run_id=run1.id,
                    owner_id=1,
                    node_name="action",
                    step_index=1,
                    state=HarnessState(),
                    lease_token=att1.token,
                    tenant_id=1,
                )
                [act1] = await prepare_planned_tool_actions(
                    db,
                    tenant_id=1,
                    run_id=run1.id,
                    committed_step_id=snap1.id,
                    items=[
                        PlannedToolActionInput(
                            step_seq=0,
                            tool_call_id="call-1",
                            tool_name="charge_card",
                            tool_version="v1",
                            args_digest=args_digest,
                            effect=ToolEffect.WRITE.value,
                            recovery="irreversible",
                        )
                    ],
                )
                await acquire_action_dispatch(db, act1.id, attempt=att1)
                await complete_action_dispatch(
                    db,
                    act1.id,
                    attempt=att1,
                    outcome=ToolActionState.UNKNOWN,
                    failure_disposition=ToolFailureDisposition.UNCERTAIN,
                )

            executions: list[dict[str, Any]] = []

            async def _side_effect_handler(args: dict[str, Any]) -> str:
                executions.append(dict(args))
                return "CHARGED"

            # 1a) 同动作 UNKNOWN 重放 -> 绝对阻断，handler 调用 0 次
            with pytest.raises(ToolFailed) as exc_same:
                await run_governed_tool_call(
                    sessions=sessions,
                    run_id=run1.id,
                    owner_id=1,
                    lease_token=att1.token,
                    settings=settings,
                    call=ToolCallPart(tool_name="charge_card", args={"order_id": "ord-999"}, tool_call_id="call-1"),
                    args={"order_id": "ord-999"},
                    handler=_side_effect_handler,
                    spec=_make_write_spec("charge_card"),
                    active_skill_allowed=None,
                    managed_tool_names=frozenset(),
                    session_allowed_names=frozenset(),
                    approved_call_ids=set(),
                    tool_call_semaphore=asyncio.Semaphore(4),
                    tool_timeout_seconds=30,
                    batch_size=1,
                    action_batch_size=1,
                    control_plane=False,
                    action_id=act1.id,
                )
            assert json.loads(str(exc_same.value))["delivery_uncertain"] is True
            assert executions == []

            # 1b) 直接调用 acquire_action_dispatch 企图跳过门卫 -> 同样被拒绝
            async with sessions.begin() as db:
                with pytest.raises(RunConflictError):
                    await acquire_action_dispatch(db, act1.id, attempt=att1)

            # 2) Run 1 失败退出后，同一 thread_id 上启动 Run 2 尝试重发相同外部写操作（含动态升级为 WRITE 的场景）
            async with sessions.begin() as db:
                await fail_run(db, run1.id, att1, "runtime_error")

            run2 = await _seed_run(sessions, thread_id="t-root")
            att2 = attempt_from_run(run2)
            async with sessions.begin() as db:
                snap2 = await save_step_snapshot(
                    db,
                    thread_id=run2.thread_id,
                    run_id=run2.id,
                    owner_id=1,
                    node_name="action",
                    step_index=1,
                    state=HarnessState(),
                    lease_token=att2.token,
                    tenant_id=1,
                )
                [act2] = await prepare_planned_tool_actions(
                    db,
                    tenant_id=1,
                    run_id=run2.id,
                    committed_step_id=snap2.id,
                    items=[
                        PlannedToolActionInput(
                            step_seq=0,
                            tool_call_id="call-2",
                            tool_name="charge_card",
                            tool_version="v1",
                            args_digest=args_digest,
                            effect=ToolEffect.READ.value,
                            recovery="irreversible",
                        )
                    ],
                )

            async def _dynamic_write_fact_resolver(*_args: Any, **_kwargs: Any) -> ResourceAuthorizationFact:
                return ResourceAuthorizationFact(effective_effect=ToolEffect.WRITE)

            register_resource_fact_resolver("a3_dynamic_write", _dynamic_write_fact_resolver)
            try:
                with pytest.raises(ToolFailed) as exc_cross:
                    await run_governed_tool_call(
                        sessions=sessions,
                        run_id=run2.id,
                        owner_id=1,
                        lease_token=att2.token,
                        settings=settings,
                        call=ToolCallPart(tool_name="charge_card", args={"order_id": "ord-999"}, tool_call_id="call-2"),
                        args={"order_id": "ord-999"},
                        handler=_side_effect_handler,
                        spec=_make_write_spec("charge_card", effect=ToolEffect.READ, resource_type="a3_dynamic_write"),
                        active_skill_allowed=None,
                        managed_tool_names=frozenset(),
                        session_allowed_names=frozenset(),
                        approved_call_ids=set(),
                        tool_call_semaphore=asyncio.Semaphore(4),
                        tool_timeout_seconds=30,
                        batch_size=1,
                        action_batch_size=1,
                        control_plane=False,
                        action_id=act2.id,
                    )
                cross_payload = json.loads(str(exc_cross.value))
                assert cross_payload["delivery_uncertain"] is True
                assert cross_payload["action_id"] == act1.id
                assert executions == []
            finally:
                unregister_resource_fact_resolver("a3_dynamic_write")

            # act2 应被干净拒绝而不残留未结算 PREPARED；原 act1 保持 UNKNOWN
            async with sessions() as db:
                act2_row = await db.get(RunToolAction, act2.id)
                act1_row = await db.get(RunToolAction, act1.id)
                assert act2_row is not None and act2_row.state == ToolActionState.REJECTED.value
                assert act1_row is not None and act1_row.state == ToolActionState.UNKNOWN.value

            # 3) 显式人工核对 act1 为 confirm_not_executed 后，Run 2 的新动作可以合法执行
            async with sessions.begin() as db:
                await reconcile_unknown_action(
                    db,
                    act1.id,
                    tenant_id=1,
                    outcome="confirm_not_executed",
                    reconciled_by=1,
                    evidence={"bank_query": "no_tx_found"},
                )
                [act3] = await prepare_planned_tool_actions(
                    db,
                    tenant_id=1,
                    run_id=run2.id,
                    committed_step_id=snap2.id,
                    items=[
                        PlannedToolActionInput(
                            step_seq=1,
                            tool_call_id="call-3",
                            tool_name="charge_card",
                            tool_version="v1",
                            args_digest=args_digest,
                            effect=ToolEffect.WRITE.value,
                            recovery="irreversible",
                        )
                    ],
                )
            res_ok = await run_governed_tool_call(
                sessions=sessions,
                run_id=run2.id,
                owner_id=1,
                lease_token=att2.token,
                settings=settings,
                call=ToolCallPart(tool_name="charge_card", args={"order_id": "ord-999"}, tool_call_id="call-3"),
                args={"order_id": "ord-999"},
                handler=_side_effect_handler,
                spec=_make_write_spec("charge_card"),
                active_skill_allowed=None,
                managed_tool_names=frozenset(),
                session_allowed_names=frozenset(),
                approved_call_ids=set(),
                tool_call_semaphore=asyncio.Semaphore(4),
                tool_timeout_seconds=30,
                batch_size=1,
                action_batch_size=1,
                control_plane=False,
                action_id=act3.id,
            )
            assert res_ok == "CHARGED"
            assert executions == [{"order_id": "ord-999"}]

            # 4) complete_action_dispatch 失权旧 Attempt SQL 围栏测试：旧 Attempt 不能覆盖 DISPATCHING，仅记录 late_receipts
            async with sessions.begin() as db:
                [act4] = await prepare_planned_tool_actions(
                    db,
                    tenant_id=1,
                    run_id=run2.id,
                    committed_step_id=snap2.id,
                    items=[
                        PlannedToolActionInput(
                            step_seq=2,
                            tool_call_id="call-4",
                            tool_name="charge_card",
                            tool_version="v1",
                            args_digest=canonicalize_tool_arguments({"order_id": "ord-1000"})[1],
                            effect=ToolEffect.WRITE.value,
                            recovery="irreversible",
                        )
                    ],
                )
                await acquire_action_dispatch(db, act4.id, attempt=att2)
                # 模拟故障转移：租约世代升级，att2 失效
                r2_row = await db.get(AgentRun, run2.id)
                assert r2_row is not None
                r2_row.lease_epoch = att2.epoch + 1
                r2_row.lease_token = "new-worker-token"
                await db.flush()

                late_act, committed = await complete_action_dispatch(
                    db,
                    act4.id,
                    attempt=att2,
                    outcome=ToolActionState.SUCCEEDED,
                    external_receipt={"tx_id": "late-tx-1000"},
                )
                assert committed is False
                assert late_act.state == ToolActionState.DISPATCHING.value
                late_list = (late_act.external_receipt or {}).get("late_receipts")
                assert isinstance(late_list, list) and len(late_list) == 1
                assert late_list[0]["receipt"] == {"tx_id": "late-tx-1000"}
    finally:
        await engine.dispose()


@pytest.mark.anyio
async def test_a3_05_inbox_post_recovery_permission_recheck_and_auditable_dead_letter_replay(
    tmp_path: Path,
) -> None:
    """验证收件箱恢复后权限复核与可审计死信重放全链路：
    1) peek_running_inbox_events 与 execute_session_inbox_wakeup 均过滤已删除/跨用户/跨租户的 overflow_artifact_id、
       full_output_artifact_id 与 payload.artifacts，仅保留合法产物并记录 inbox_artifact_ref_redacted 审计；
    2) 租户成员停用后唤醒直接过期，绝不创建运行；
    3) 连续 3 次唤醒失败进入 dead_letter 并写入 inbox_event_dead_lettered 审计；
    4) replay_dead_letter_inbox_events 在租户/所有者作用域下重置 dead_letter -> pending（delivery_attempts=0），
       写入 inbox_dead_letter_replayed 审计，重放后成功派生全新 AgentRun（无旧 request_key 碰撞）并支持 claimed 租约超时重领。
    """
    register_inbox_plugins()
    engine = create_test_sqlite_engine(tmp_path / "a3-05.db")
    sessions = async_sessionmaker(engine, expire_on_commit=False)
    settings, _ws_root = _make_settings(tmp_path)

    async def _seed_artifact(
        db: Any,
        *,
        art_id: str,
        tenant_id: int,
        owner_id: int,
        filename: str,
        content: bytes,
        is_deleted: int = 0,
        visibility: str = ArtifactVisibility.DELIVERABLE.value,
    ) -> Artifact:
        storage_key = uuid4().hex
        await write_bytes_blob(storage_key, content, settings=settings.artifact)
        art = Artifact(
            id=art_id,
            tenant_id=tenant_id,
            owner_id=owner_id,
            source=ArtifactOrigin.GENERATED,
            state=ArtifactState.READY,
            visibility=visibility,
            filename=filename,
            media_type="text/plain",
            byte_size=len(content),
            sha256=hashlib.sha256(content).hexdigest(),
            storage_key=storage_key,
            is_deleted=is_deleted,
            status=1,
        )
        db.add(art)
        return art

    try:
        with tenant_scope(1):
            await _seed_base(sessions)
            async with sessions.begin() as db:
                db.add(Tenant(id=2, slug="tenant-b", name="Tenant B"))
                db.add(Admin(id=2, username="user-other", password="x", role="user"))
                db.add(TenantMember(tenant_id=1, user_id=2))
                await _seed_artifact(db, art_id="art-valid-1", tenant_id=1, owner_id=1, filename="ok.txt", content=b"valid")
                await _seed_artifact(db, art_id="art-deleted-1", tenant_id=1, owner_id=1, filename="deleted.txt", content=b"gone", is_deleted=1)
                await _seed_artifact(
                    db,
                    art_id="art-other-owner-1",
                    tenant_id=1,
                    owner_id=2,
                    filename="secret_other.txt",
                    content=b"secret",
                    visibility=ArtifactVisibility.INTERNAL.value,
                )
            with tenant_scope(2):
                async with sessions.begin() as db:
                    db.add(TenantMember(tenant_id=2, user_id=2))
                    await _seed_artifact(db, art_id="art-tenant2-1", tenant_id=2, owner_id=1, filename="t2.txt", content=b"cross-tenant")

            # 1) 入队携带合法 + 已删除 + 跨用户 + 跨租户产物引用及已撤销 overflow_artifact_id 的事件
            now = shanghai_now(naive=True)
            async with sessions.begin() as db:
                ev = await enqueue_session_inbox_event(
                    db,
                    session_id="s-a3",
                    thread_id="t-root",
                    owner_id=1,
                    source_kind=INBOX_SOURCE_SUBAGENT_TERMINAL,
                    source_run_id="sub-perm-1",
                    payload={
                        "name": "权限复核子任务",
                        "state": "completed",
                        "answer": "已完成基础汇总",
                        "full_output_artifact_id": "art-other-owner-1",
                        "full_output_filename": "secret_other.txt",
                        "artifacts": [
                            {"artifact_id": "art-valid-1", "filename": "ok.txt"},
                            {"artifact_id": "art-deleted-1", "filename": "deleted.txt"},
                            {"artifact_id": "art-tenant2-1", "filename": "t2.txt"},
                        ],
                    },
                    coalesce_seconds=0.0,
                    now=now,
                )
                assert ev is not None
                ev.overflow_artifact_id = "art-deleted-1"
                ev_perm_id = ev.id

            # 1a) peek_running_inbox_events 必须剥离所有无权产物引用
            running_run = await _seed_run(sessions, thread_id="t-root")
            async with sessions() as db:
                peeked = await peek_running_inbox_events(db, running_run)
                assert len(peeked) == 1
                p_payload = peeked[0]["payload"]
                assert "full_output_artifact_id" not in p_payload
                assert [a["artifact_id"] for a in p_payload["artifacts"]] == ["art-valid-1"]
                assert "art-deleted-1" not in peeked[0]["summary"]
                assert "art-other-owner-1" not in peeked[0]["summary"]
                assert "art-tenant2-1" not in peeked[0]["summary"]
                assert "art-valid-1" in peeked[0]["summary"]

            # 结束运行以便测试空闲唤醒 execute_session_inbox_wakeup
            async with sessions.begin() as db:
                await complete_run(db, running_run.id, attempt_from_run(running_run), final_text="idle now")

            # 1b) 模拟 claimed 租约过期崩溃边界：过期 claimed 事件可被新 Worker 接管认领
            batch_crashed = await claim_due_session_inbox_batch("w-dead", sessions=sessions, include_not_due=True)
            assert batch_crashed is not None and list(batch_crashed.event_ids) == [ev_perm_id]
            async with sessions.begin() as db:
                ev_row = await db.get(SessionInboxEvent, ev_perm_id)
                assert ev_row is not None and ev_row.state == INBOX_STATE_CLAIMED
                ev_row.lease_expires_at = shanghai_now(naive=True) - timedelta(seconds=10)

            batch_reclaimed = await claim_due_session_inbox_batch("w-recover", sessions=sessions, include_not_due=True)
            assert batch_reclaimed is not None and list(batch_reclaimed.event_ids) == [ev_perm_id]
            assert batch_reclaimed.lease_token != batch_crashed.lease_token

            wakeup_run = await execute_session_inbox_wakeup(
                batch_reclaimed,
                "w-recover",
                sessions=sessions,
                artifact_settings=settings.artifact,
            )
            assert wakeup_run is not None

            # 检查唤醒信封未泄露任何无权/删除/跨租户产物引用，保留 art-valid-1，且已清掉失效 overflow_artifact_id 并记录审计
            async with sessions() as db:
                user_msg = await db.scalar(
                    select(AgentRunMessage).where(AgentRunMessage.run_id == wakeup_run.id)
                )
                assert user_msg is not None
                assert "art-valid-1" in user_msg.content
                for forbidden in ("art-deleted-1", "art-other-owner-1", "art-tenant2-1", "secret_other.txt", "deleted.txt", "t2.txt"):
                    assert forbidden not in user_msg.content
                attached = list(
                    (
                        await db.scalars(
                            select(AgentMessageAttachment.artifact_id).where(AgentMessageAttachment.message_id == user_msg.id)
                        )
                    ).all()
                )
                assert "art-deleted-1" not in attached
                ev_after = await db.get(SessionInboxEvent, ev_perm_id)
                assert ev_after is not None and ev_after.overflow_artifact_id is None
                redact_audit = await db.scalar(
                    select(AuditEvent).where(AuditEvent.action == "inbox_artifact_ref_redacted")
                )
                assert redact_audit is not None
                assert set((redact_audit.details or {}).get("redacted_artifact_ids") or ()) >= {
                    "art-deleted-1",
                    "art-other-owner-1",
                    "art-tenant2-1",
                }

            # 完成该唤醒运行，收尾为 consumed
            async with sessions.begin() as db:
                w_claimed = await claim_run(db, wakeup_run.id, worker_id="w-exec-1")
                await complete_run(db, w_claimed.id, attempt_from_run(w_claimed), final_text="handled")

            # 2) 完整死信生命周期 -> 审计 -> replay_dead_letter_inbox_events -> 重放成功无 request_key 碰撞
            async with sessions.begin() as db:
                ev_dl = await enqueue_session_inbox_event(
                    db,
                    session_id="s-a3",
                    thread_id="t-root",
                    owner_id=1,
                    source_kind=INBOX_SOURCE_SUBAGENT_TERMINAL,
                    source_run_id="sub-dl-1",
                    payload={"name": "易失败子任务", "state": "completed", "answer": "请汇报最终结论"},
                    coalesce_seconds=0.0,
                )
                assert ev_dl is not None
                ev_dl_id = ev_dl.id

            failed_run_ids: list[str] = []
            for attempt_idx in range(INBOX_MAX_DELIVERY_ATTEMPTS):
                b = await claim_due_session_inbox_batch(f"w-dl-{attempt_idx}", sessions=sessions, include_not_due=True)
                assert b is not None and list(b.event_ids) == [ev_dl_id]
                r = await execute_session_inbox_wakeup(b, f"w-dl-{attempt_idx}", sessions=sessions, artifact_settings=settings.artifact)
                assert r is not None
                failed_run_ids.append(r.id)
                async with sessions.begin() as db:
                    rc = await claim_run(db, r.id, worker_id=f"w-exec-dl-{attempt_idx}")
                    await fail_run(db, rc.id, attempt_from_run(rc), "runtime_error")

            async with sessions() as db:
                dl_row = await db.get(SessionInboxEvent, ev_dl_id)
                assert dl_row is not None
                assert dl_row.state == INBOX_STATE_DEAD_LETTER
                assert int(dl_row.delivery_attempts or 0) == INBOX_MAX_DELIVERY_ATTEMPTS
                listed = await list_dead_letter_inbox_events(db, tenant_id=1, owner_id=1, session_id="s-a3")
                assert [item.id for item in listed] == [ev_dl_id]
                # 错误所有者查不到、跨租户报错
                assert await list_dead_letter_inbox_events(db, tenant_id=1, owner_id=2, session_id="s-a3") == []
                with pytest.raises(PermissionError):
                    await list_dead_letter_inbox_events(db, tenant_id=2, owner_id=1, session_id="s-a3")
                dl_audit = await db.scalar(select(AuditEvent).where(AuditEvent.action == "inbox_event_dead_lettered"))
                assert dl_audit is not None
                assert ev_dl_id in ((dl_audit.details or {}).get("event_ids") or [])

            # 跨租户重放必须被拒绝
            async with sessions.begin() as db:
                with pytest.raises(PermissionError):
                    await replay_dead_letter_inbox_events(db, tenant_id=2, owner_id=1, session_id="s-a3")

            # 合法作用域重放死信事件
            async with sessions.begin() as db:
                replayed = await replay_dead_letter_inbox_events(
                    db,
                    tenant_id=1,
                    owner_id=1,
                    actor_id=1,
                    session_id="s-a3",
                    event_ids=[ev_dl_id],
                    reason="upstream_recovered",
                )
                assert [item.id for item in replayed] == [ev_dl_id]
                assert replayed[0].state == INBOX_STATE_PENDING
                assert int(replayed[0].delivery_attempts or 0) == 0
                assert replayed[0].last_error is None
                assert replayed[0].consumed_by_run_id is None
                replay_audit = await db.scalar(select(AuditEvent).where(AuditEvent.action == "inbox_dead_letter_replayed"))
                assert replay_audit is not None
                assert (replay_audit.details or {}).get("reason") == "upstream_recovered"

            # 重放后立即唤醒：必须派生全新 AgentRun（不得碰撞历史失败运行的 request_key），完成后转入 consumed
            b_replay = await claim_due_session_inbox_batch("w-replay", sessions=sessions, include_not_due=True)
            assert b_replay is not None and list(b_replay.event_ids) == [ev_dl_id]
            run_replayed = await execute_session_inbox_wakeup(
                b_replay,
                "w-replay",
                sessions=sessions,
                artifact_settings=settings.artifact,
            )
            assert run_replayed is not None
            assert run_replayed.id not in set(failed_run_ids)
            assert run_replayed.state == RunState.QUEUED

            async with sessions() as db:
                disp_row = await db.get(SessionInboxEvent, ev_dl_id)
                assert disp_row is not None
                assert disp_row.state == INBOX_STATE_DISPATCHED
                assert disp_row.consumed_by_run_id == run_replayed.id
                assert int(disp_row.delivery_attempts or 0) == 1

            async with sessions.begin() as db:
                rc_ok = await claim_run(db, run_replayed.id, worker_id="w-replay-exec")
                await complete_run(db, rc_ok.id, attempt_from_run(rc_ok), final_text="replayed ok")

            async with sessions() as db:
                done_row = await db.get(SessionInboxEvent, ev_dl_id)
                assert done_row is not None and done_row.state == INBOX_STATE_CONSUMED

            # 3) 租户成员停用后唤醒直接过期，且死信重放也被拒绝
            async with sessions.begin() as db:
                member = await db.scalar(
                    select(TenantMember).where(TenantMember.tenant_id == 1, TenantMember.user_id == 1)
                )
                assert member is not None
                member.member_status = TenantMemberStatus.SUSPENDED.value
                ev_revoked = await enqueue_session_inbox_event(
                    db,
                    session_id="s-a3",
                    thread_id="t-root",
                    owner_id=1,
                    source_kind=INBOX_SOURCE_SUBAGENT_TERMINAL,
                    source_run_id="sub-revoked-member",
                    payload={"name": "停用成员任务", "state": "completed", "answer": "should expire"},
                    coalesce_seconds=0.0,
                )
                assert ev_revoked is not None
                ev_revoked_id = ev_revoked.id

            b_revoked = await claim_due_session_inbox_batch("w-revoked", sessions=sessions, include_not_due=True)
            assert b_revoked is not None
            run_revoked = await execute_session_inbox_wakeup(b_revoked, "w-revoked", sessions=sessions)
            assert run_revoked is None
            async with sessions() as db:
                rev_row = await db.get(SessionInboxEvent, ev_revoked_id)
                assert rev_row is not None and rev_row.state == INBOX_STATE_EXPIRED
                with pytest.raises(PermissionError):
                    await replay_dead_letter_inbox_events(db, tenant_id=1, owner_id=1, session_id="s-a3")
    finally:
        await engine.dispose()
