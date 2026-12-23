# -*- coding: utf-8 -*-
"""P1-01、P1-10、P1-11 根因回归与边界验收测试：
- P1-01：隔离子代理终态交付物基于不可变 READY Artifact 对象提交（消除可变磁盘 TOCTOU）与可重试父合并状态机；
- P1-10：显式 present_files 与终态自动扫描共用单一发布配额 SSOT；
- P1-11：AuthorizedInvocation 沙箱能力约束（timeout_seconds / network_enabled=False）端到端透传至实际执行。
"""

from __future__ import annotations

import asyncio
from decimal import Decimal
import json
from pathlib import Path
from typing import Any

from pydantic_ai.exceptions import ModelRetry, ToolFailed
from pydantic_ai.messages import ToolCallPart
from pydantic_ai.models.test import TestModel
import pytest
from sqlalchemy import select
from sqlalchemy.ext.asyncio import async_sessionmaker

from app.core.enums.agent import AgentWorkspaceMode
from app.core.enums.artifact import ArtifactState
from app.core.enums.model import ModelCapability
from app.core.enums.run import RunEventType, RunState
from app.core.enums.tool import BuiltinCapability, CapabilityOperation, CapabilityResource, SandboxLeaseState, ToolAuthOutcome, ToolAuthReason
from app.core.security import build_execution_principal_from_run
from app.core.settings import AppSettings, ArtifactStorageSettings, CodeSandboxSettings
from app.core.tenant import tenant_scope
from app.models.agent import AgentConfig
from app.models.artifact import Artifact
from app.models.auth import Admin
from app.models.provider import ModelCatalog, ProviderConnection
from app.models.run import AgentRun, AgentRunEvent
from app.models.sandbox import SandboxLease
from app.models.session import AgentSession
from app.models.tenant import Tenant, TenantMember
from app.services.artifacts.blob import BlobIntegrityError, write_bytes_blob
from app.services.auth.delegation import (
    Capability,
    ToolAuthorizationDecision,
    ToolBinding,
    sandbox_capability,
)
from app.services.harness.state import HarnessState
from app.services.runtime.attempts import attempt_from_run, claim_run
from app.services.runtime.finalization import complete_run
from app.services.runtime.lifecycle import create_run
from app.services.runtime.steps import save_step_snapshot
from app.services.sandbox.backends.bwrap import LocalBwrapBackend
from app.services.sandbox.compute import (
    ComputeExecRequest,
    ComputeExecResult,
    ComputeInstanceStatus,
)
from app.services.sandbox.lifecycle import SandboxSessionManager
from app.services.sandbox.mounts import (
    BackendCapabilities,
    CommittedDeliverableBlob,
    MountPlan,
    ProvisioningIdentity,
)
from app.services.sandbox.storage import LocalPosixWorkspaceStorage, WorkspacePathLockRegistry
from app.services.sandbox.workspace import (
    SandboxWorkspaceBackend,
    SandboxWorkspaceCapability,
    commit_isolated_run_deliverables_to_parent,
    isolated_subagent_output_path,
    load_committed_run_deliverable_blobs,
    wrap_run_workspace,
)
from app.services.tools.bindings import (
    ToolContext,
    active_tool_context,
    bind_tool_context,
    make_worker_tool_resolver,
)
from app.services.tools.builtin import workspace as workspace_tools
from app.services.tools.builtin.code_execution import CodeExecutionToolSource, code_execution_tool
from app.services.tools.builtin.workspace import (
    WorkspaceToolSource,
    commit_completed_isolated_workspace_outputs,
    present_files_tool,
    publish_workspace_output_deliverables,
    resolve_effective_artifact_publish_limits,
)
from app.services.tools.definitions import (
    AuthorizedInvocation,
    ExecutionBudget,
    ToolExecutionRuntime,
)
from app.services.tools.invocation import run_governed_tool_call
from tests.support.models import invoke_tool
from tests.support.v2 import create_test_sqlite_engine


def _make_settings(
    tmp_path: Path,
    *,
    max_file_bytes: int = 10 * 1024 * 1024,
    sandbox_timeout: int = 60,
    network_deny: bool = False,
) -> tuple[AppSettings, Path]:
    ws_root = tmp_path / "workspaces"
    ws_root.mkdir(parents=True, exist_ok=True)
    settings = AppSettings(
        artifact=ArtifactStorageSettings(
            generated_max_bytes=max_file_bytes,
        ),
        code_sandbox=CodeSandboxSettings(
            backend="bwrap",
            storage_dir=str(tmp_path / "bwrap-store"),
            timeout_seconds=sandbox_timeout,
            enable_network_deny_policy=network_deny,
        ),
    )
    return settings, ws_root


async def _seed_base(
    sessions: async_sessionmaker[Any],
    *,
    quota_policy: dict[str, Any] | None = None,
    governance_policy: dict[str, Any] | None = None,
) -> None:
    async with sessions.begin() as db:
        db.add(
            Tenant(
                id=1,
                slug="default",
                name="Default",
                quota_policy=dict(quota_policy or {}),
                governance_policy=dict(governance_policy or {}),
            )
        )
        db.add(Admin(id=1, username="tester", password="x", role="admin"))
        db.add(TenantMember(tenant_id=1, user_id=1))
        db.add(
            ProviderConnection(
                id=1,
                tenant_id=1,
                name="p1",
                name_key="p1",
                kind="openai_chat",
                base_url="http://127.0.0.1:1",
                creator_id=1,
            )
        )
        db.add(
            ModelCatalog(
                id=1,
                tenant_id=1,
                provider_id=1,
                external_id="m1",
                display_name="m1",
                creator_id=1,
                capability_overrides={ModelCapability.TOOLS.value: True},
            )
        )
        db.add(AgentConfig(id=1, owner_id=1, name="agent", default_model_id=1))
        db.add(AgentSession(id="s-reg", owner_id=1, agent_id=1, thread_id="t-root", title="reg"))


async def _seed_run(
    sessions: async_sessionmaker[Any],
    *,
    parent_run_id: str | None = None,
    thread_id: str | None = None,
    workspace_mode: str = AgentWorkspaceMode.SHARED.value,
    tool_timeout_seconds: int = 60,
) -> AgentRun:
    async with sessions.begin() as db:
        run = await create_run(
            db,
            1,
            input_text="task",
            agent_id=1,
            model_id=1,
            session_id="s-reg",
            thread_id=thread_id,
            parent_run_id=parent_run_id,
            workspace_mode=workspace_mode,
            tool_timeout_seconds=tool_timeout_seconds,
            agent_config_version=1,
            agent_system_prompt="",
            agent_temperature=Decimal("1"),
            agent_max_output_tokens=None,
            agent_builtin_capabilities=[BuiltinCapability.CODE_EXECUTION.value],
        )
        return await claim_run(db, run.id)


async def _complete_run_with_snapshot(
    sessions: async_sessionmaker[Any],
    run: AgentRun,
    settings: AppSettings,
) -> str:
    attempt = attempt_from_run(run)
    async with sessions.begin() as db:
        snap = await save_step_snapshot(
            db,
            thread_id=run.thread_id,
            run_id=run.id,
            owner_id=1,
            node_name="completed",
            step_index=1,
            state=HarnessState(),
            lease_token=attempt.token,
            tenant_id=1,
        )
        row = await db.get(AgentRun, run.id)
        assert row is not None
        row.checkpoint_id = snap.id
        await db.flush()
        completed = await complete_run(
            db,
            run.id,
            attempt,
            checkpoint_id=snap.id,
            final_text="done",
            artifact_settings=settings.artifact,
        )
        assert completed.state == RunState.COMPLETED
        return snap.id


@pytest.mark.slow
@pytest.mark.anyio
async def test_p1_01_post_stage_mutable_overwrite_and_deletion_cannot_corrupt_parent_workspace(
    tmp_path: Path,
) -> None:
    """P1-01 核心反例回归：
    1) 子代理暂存 "child-report"（publish_ready=False）后、完成前将同一路径可变磁盘改写为 "UNPUBLISHED" -> 父工作区必须收到不可变已提交的 "child-report"；
    2) 子代理暂存 "child-report" 后、完成前删除磁盘文件 -> 父工作区仍收到不可变已提交的 "child-report"；
    3) 子代理通过 present_files 显式发布 "explicit-v1" 后改写同路径磁盘为 "UNPUBLISHED"，终态自动扫描不得覆写已发布交付物。
    """
    engine = create_test_sqlite_engine(tmp_path / "p1-01-toctou.db")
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
            await parent_ws.write_bytes("/workspace/shared.md", b"parent-base")
            await parent_be.commit()

            # --- 场景 1：暂存 "child-report" 后改写可变磁盘为 "UNPUBLISHED" ---
            child_overwrite = await _seed_run(
                sessions,
                parent_run_id=parent.id,
                workspace_mode=AgentWorkspaceMode.ISOLATED.value,
            )
            ov_be = SandboxWorkspaceBackend(manager=manager, sessions=sessions, run=child_overwrite, settings=settings)
            ov_ws = wrap_run_workspace(ov_be)
            ov_cap = SandboxWorkspaceCapability(ov_ws, backend=ov_be)
            await ov_ws.write_bytes("/workspace/output/report.md", b"child-report")

            staged_ov = await publish_workspace_output_deliverables(
                sessions,
                child_overwrite,
                child_overwrite.lease_token or "",
                [ov_cap],
                settings=settings,
                publish_ready=False,
                replace_pending=True,
            )
            assert [item["source_path"] for item in staged_ov] == ["output/report.md"]

            # 暂存后、完成前篡改可变磁盘内容，并写入未暂存的额外文件
            await ov_ws.write_bytes("/workspace/output/report.md", b"UNPUBLISHED")
            await ov_ws.write_bytes("/workspace/output/sneaky.md", b"UNSTAGED-LEAK")

            ov_cp = await _complete_run_with_snapshot(sessions, child_overwrite, settings)
            ov_commit = await commit_completed_isolated_workspace_outputs(
                sessions,
                child_overwrite.id,
                expected_checkpoint_id=ov_cp,
                declared_output_paths=["output/report.md", "output/sneaky.md"],
                workspace_or_caps=[ov_cap],
                attempt=attempt_from_run(child_overwrite),
                settings=settings,
            )
            assert ov_commit is not None and ov_commit.committed is True
            assert ov_commit.committed_paths == ("output/report.md",)
            assert "output/sneaky.md" in ov_commit.skipped_paths
            assert await parent_ws.read_bytes("/workspace/output/report.md") == b"child-report"
            assert not await parent_ws.exists("/workspace/output/sneaky.md")

            # --- 场景 2：暂存后、完成前删除磁盘文件 ---
            child_delete = await _seed_run(
                sessions,
                parent_run_id=parent.id,
                workspace_mode=AgentWorkspaceMode.ISOLATED.value,
            )
            del_be = SandboxWorkspaceBackend(manager=manager, sessions=sessions, run=child_delete, settings=settings)
            del_ws = wrap_run_workspace(del_be)
            del_cap = SandboxWorkspaceCapability(del_ws, backend=del_be)
            await del_ws.write_bytes("/workspace/output/deleted_after_stage.md", b"child-report-deleted-disk")

            staged_del = await publish_workspace_output_deliverables(
                sessions,
                child_delete,
                child_delete.lease_token or "",
                [del_cap],
                settings=settings,
                publish_ready=False,
                replace_pending=True,
            )
            assert "output/deleted_after_stage.md" in [item["source_path"] for item in staged_del]

            # 暂存后删除磁盘文件（同时删除整个子目录中该文件）
            await del_ws.remove("/workspace/output/deleted_after_stage.md")
            assert not await del_ws.exists("/workspace/output/deleted_after_stage.md")

            del_cp = await _complete_run_with_snapshot(sessions, child_delete, settings)
            del_commit = await commit_completed_isolated_workspace_outputs(
                sessions,
                child_delete.id,
                expected_checkpoint_id=del_cp,
                declared_output_paths=["output/deleted_after_stage.md"],
                workspace_or_caps=[del_cap],
                attempt=attempt_from_run(child_delete),
                settings=settings,
            )
            assert del_commit is not None and del_commit.committed is True
            assert await parent_ws.read_bytes("/workspace/output/deleted_after_stage.md") == b"child-report-deleted-disk"

            # --- 场景 3：显式 present_files 后磁盘被改写为 "UNPUBLISHED"，自动扫描不得覆写 ---
            child_explicit = await _seed_run(
                sessions,
                parent_run_id=parent.id,
                workspace_mode=AgentWorkspaceMode.ISOLATED.value,
            )
            ex_be = SandboxWorkspaceBackend(manager=manager, sessions=sessions, run=child_explicit, settings=settings)
            ex_ws = wrap_run_workspace(ex_be)
            ex_cap = SandboxWorkspaceCapability(ex_ws, backend=ex_be)
            await ex_ws.write_bytes("/workspace/output/explicit.md", b"explicit-v1")

            tctx = ToolContext(
                sessions=sessions,
                run_id=child_explicit.id,
                owner_id=1,
                lease_token=child_explicit.lease_token or "",
                settings=settings,
                sandbox_manager=manager,
            )
            presenter = present_files_tool(tctx)
            await invoke_tool(presenter, tctx, {"paths": ["/workspace/output/explicit.md"]})

            # 显式发布后篡改磁盘，再触发终态自动扫描
            await ex_ws.write_bytes("/workspace/output/explicit.md", b"UNPUBLISHED-AFTER-PRESENT")
            await publish_workspace_output_deliverables(
                sessions,
                child_explicit,
                child_explicit.lease_token or "",
                [ex_cap],
                settings=settings,
                publish_ready=False,
                replace_pending=True,
            )
            ex_cp = await _complete_run_with_snapshot(sessions, child_explicit, settings)
            ex_commit = await commit_completed_isolated_workspace_outputs(
                sessions,
                child_explicit.id,
                expected_checkpoint_id=ex_cp,
                declared_output_paths=["output/explicit.md"],
                workspace_or_caps=[ex_cap],
                attempt=attempt_from_run(child_explicit),
                settings=settings,
            )
            assert ex_commit is not None and ex_commit.committed is True
            assert await parent_ws.read_bytes("/workspace/output/explicit.md") == b"explicit-v1"
    finally:
        await manager.aclose()
        await engine.dispose()


@pytest.mark.slow
@pytest.mark.anyio
async def test_p1_01_transient_parent_merge_failure_records_pending_retry_and_reconciles(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """P1-01 状态机与恢复验收：
    1) complete_run 后提交父工作区发生瞬态 I/O 失败 -> DELIVERY_COMPLETED 持久化可观测 status="pending_retry" + last_error；
    2) 故障恢复后显式调用 reconcile_pending_isolated_workspace_commits -> 状态转为 "merged"（含 merged_paths/artifact_ids），
       父工作区收到经 sha256 校验的 "child-report"；
    3) 另一子任务进入 "pending_retry" 后，父工作区下次访问自动对账恢复，无需手动补偿。
    """
    engine = create_test_sqlite_engine(tmp_path / "p1-01-retry.db")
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
            await parent_ws.write_bytes("/workspace/base.md", b"base")
            await parent_be.commit()

            async def _setup_completed_child(filename: str, payload: bytes) -> tuple[AgentRun, SandboxWorkspaceCapability, str]:
                child = await _seed_run(
                    sessions,
                    parent_run_id=parent.id,
                    workspace_mode=AgentWorkspaceMode.ISOLATED.value,
                )
                c_be = SandboxWorkspaceBackend(manager=manager, sessions=sessions, run=child, settings=settings)
                c_ws = wrap_run_workspace(c_be)
                c_cap = SandboxWorkspaceCapability(c_ws, backend=c_be)
                await c_ws.write_bytes(f"/workspace/output/{filename}", payload)
                await publish_workspace_output_deliverables(
                    sessions,
                    child,
                    child.lease_token or "",
                    [c_cap],
                    settings=settings,
                    publish_ready=False,
                    replace_pending=True,
                )
                # 即使完成前磁盘被改写，重试恢复仍应写入不可变已提交内容
                await c_ws.write_bytes(f"/workspace/output/{filename}", b"MUTATED-BEFORE-RETRY")
                cp_id = await _complete_run_with_snapshot(sessions, child, settings)
                return child, c_cap, cp_id

            # --- 子任务 A：注入瞬态失败 -> 观测 pending_retry -> 显式 reconcile 恢复 ---
            child_a, cap_a, cp_a = await _setup_completed_child("retry_explicit.md", b"child-report-a")

            # 校验 complete_run 事务内已原子落盘初始 pending 合并状态
            async with sessions() as db:
                ev_before = await db.scalar(
                    select(AgentRunEvent).where(
                        AgentRunEvent.run_id == child_a.id,
                        AgentRunEvent.event_type == RunEventType.DELIVERY_COMPLETED,
                    )
                )
                assert ev_before is not None and isinstance(ev_before.details, dict)
                assert ev_before.details.get("isolated_workspace_merge", {}).get("status") == "pending"

            import app.services.sandbox.workspace as sandbox_ws_mod

            orig_commit_blobs = sandbox_ws_mod._commit_deliverable_blobs_via_snapshot

            async def _fail_once(*_args: Any, **_kwargs: Any) -> Any:
                raise OSError("parent storage temporarily busy")

            monkeypatch.setattr(sandbox_ws_mod, "_commit_deliverable_blobs_via_snapshot", _fail_once)
            with pytest.raises(OSError, match="parent storage temporarily busy"):
                await commit_completed_isolated_workspace_outputs(
                    sessions,
                    child_a.id,
                    expected_checkpoint_id=cp_a,
                    declared_output_paths=["output/retry_explicit.md"],
                    workspace_or_caps=[cap_a],
                    attempt=attempt_from_run(child_a),
                    settings=settings,
                )

            # 状态必须持久化为 pending_retry 且记录 last_error，父目录未被污染
            async with sessions() as db:
                ev_failed = await db.scalar(
                    select(AgentRunEvent).where(
                        AgentRunEvent.run_id == child_a.id,
                        AgentRunEvent.event_type == RunEventType.DELIVERY_COMPLETED,
                    )
                )
                assert ev_failed is not None and isinstance(ev_failed.details, dict)
                merge_meta = ev_failed.details.get("isolated_workspace_merge")
                assert isinstance(merge_meta, dict)
                assert merge_meta["status"] == "pending_retry"
                assert "parent storage temporarily busy" in str(merge_meta.get("last_error") or "")
                assert int(merge_meta.get("attempts") or 0) == 1

            # 恢复存储后显式调用 reconcile_pending_isolated_workspace_commits
            monkeypatch.setattr(sandbox_ws_mod, "_commit_deliverable_blobs_via_snapshot", orig_commit_blobs)
            reconciled = await workspace_tools.reconcile_pending_isolated_workspace_commits(
                sessions,
                parent_run_id=parent.id,
                manager=manager,
                settings=settings,
            )
            dst_a = isolated_subagent_output_path(child_a.id, "output/retry_explicit.md")
            assert len(reconciled) == 1
            assert reconciled[0].committed is True
            assert reconciled[0].committed_paths == (dst_a,)
            assert len(reconciled[0].artifact_ids) == 1
            assert await parent_ws.read_bytes(f"/workspace/{dst_a}") == b"child-report-a"

            async with sessions() as db:
                ev_merged = await db.scalar(
                    select(AgentRunEvent).where(
                        AgentRunEvent.run_id == child_a.id,
                        AgentRunEvent.event_type == RunEventType.DELIVERY_COMPLETED,
                    )
                )
                assert ev_merged is not None and isinstance(ev_merged.details, dict)
                merged_meta = ev_merged.details["isolated_workspace_merge"]
                assert merged_meta["status"] == "merged"
                assert merged_meta["merged_paths"] == [dst_a]
                assert len(merged_meta["artifact_ids"]) == 1
                assert merged_meta["last_error"] is None

            # 幂等重复对账不重复提交
            reconciled_again = await workspace_tools.reconcile_pending_isolated_workspace_commits(
                sessions,
                parent_run_id=parent.id,
                manager=manager,
                settings=settings,
            )
            assert reconciled_again == []

            # --- 子任务 B：进入 pending_retry 后，普通文件读取绝不隐式触发数据库历史补偿，须经显式一致性屏障或后台对账恢复 ---
            child_b, cap_b, cp_b = await _setup_completed_child("retry_auto.md", b"child-report-b")
            monkeypatch.setattr(sandbox_ws_mod, "_commit_deliverable_blobs_via_snapshot", _fail_once)
            with pytest.raises(OSError, match="parent storage temporarily busy"):
                await commit_completed_isolated_workspace_outputs(
                    sessions,
                    child_b.id,
                    expected_checkpoint_id=cp_b,
                    declared_output_paths=["output/retry_auto.md"],
                    workspace_or_caps=[cap_b],
                    attempt=attempt_from_run(child_b),
                    settings=settings,
                )
            monkeypatch.setattr(sandbox_ws_mod, "_commit_deliverable_blobs_via_snapshot", orig_commit_blobs)

            # 普通读取无隐式补偿副作用
            dst_b = isolated_subagent_output_path(child_b.id, "output/retry_auto.md")
            with pytest.raises(FileNotFoundError):
                await parent_ws.read_bytes(f"/workspace/{dst_b}")
            # 父运行恢复一致性屏障 / 后台补偿显式同步后，读到已提交的不可变内容
            await parent_be.synchronize_pending_child_merges()
            assert await parent_ws.read_bytes(f"/workspace/{dst_b}") == b"child-report-b"
            async with sessions() as db:
                ev_b = await db.scalar(
                    select(AgentRunEvent).where(
                        AgentRunEvent.run_id == child_b.id,
                        AgentRunEvent.event_type == RunEventType.DELIVERY_COMPLETED,
                    )
                )
                assert ev_b is not None and isinstance(ev_b.details, dict)
                assert ev_b.details["isolated_workspace_merge"]["status"] == "merged"

            # --- 子任务 C：不可变对象 SHA-256 篡改检测 -> 拒绝写入父目录并记录 pending_retry ---
            child_c, cap_c, cp_c = await _setup_completed_child("tampered.md", b"expected-good-bytes")
            from app.models.artifact import Artifact

            async with sessions() as db:
                art_c = await db.scalar(
                    select(Artifact).where(
                        Artifact.run_id == child_c.id,
                        Artifact.source_path == "output/tampered.md",
                    )
                )
                assert art_c is not None
                tampered_key = art_c.storage_key
            await write_bytes_blob(tampered_key, b"corrupted-evil-byte", settings=settings.artifact)

            with pytest.raises(BlobIntegrityError):
                await commit_completed_isolated_workspace_outputs(
                    sessions,
                    child_c.id,
                    expected_checkpoint_id=cp_c,
                    declared_output_paths=["output/tampered.md"],
                    workspace_or_caps=[cap_c],
                    attempt=attempt_from_run(child_c),
                    settings=settings,
                )
            assert not await parent_ws.exists("/workspace/output/tampered.md")
            async with sessions() as db:
                ev_c = await db.scalar(
                    select(AgentRunEvent).where(
                        AgentRunEvent.run_id == child_c.id,
                        AgentRunEvent.event_type == RunEventType.DELIVERY_COMPLETED,
                    )
                )
                assert ev_c is not None and isinstance(ev_c.details, dict)
                assert ev_c.details["isolated_workspace_merge"]["status"] == "pending_retry"
                assert "BlobIntegrityError" in str(ev_c.details["isolated_workspace_merge"]["last_error"])
    finally:
        await manager.aclose()
        await engine.dispose()


@pytest.mark.slow
@pytest.mark.anyio
async def test_p1_10_shared_publish_quota_ssot_enforced_by_present_files_and_auto_scan(
    tmp_path: Path,
) -> None:
    """P1-10 回归：显式 present_files 与终态自动扫描 publish_workspace_output_deliverables 共用同一配额 SSOT：
    1) 收窄租户配额（单文件 32 B、总额 48 B、文件数 2）后，64 B 的 /workspace/output/oversized.txt
       被显式 present_files 拒绝，且终态自动扫描同样拒绝将其晋升为 READY；
    2) 终态自动扫描同样严格拦截超出 max_total_bytes 与 max_file_count 的文件；
    3) 同轮先经 present_files 发布 28 B 文件后，终态自动扫描幂等复用已发布文件（不重复计费），
       但拦截令累计超过 48 B 的新文件、放行未超额的小文件。
    """
    engine = create_test_sqlite_engine(tmp_path / "p1-10-ssot.db")
    sessions = async_sessionmaker(engine, expire_on_commit=False)
    settings, _ws_root = _make_settings(tmp_path, max_file_bytes=10 * 1024 * 1024)
    backend = LocalBwrapBackend(settings.code_sandbox, allow_unsafe_fallback=True)
    backend._bwrap_mode = "none"
    manager = SandboxSessionManager(backend=backend, settings=settings, owns_backend=False)

    try:
        with tenant_scope(1):
            await _seed_base(
                sessions,
                quota_policy={
                    "artifact_max_file_bytes": 32,
                    "artifact_max_total_bytes": 48,
                    "artifact_max_file_count": 2,
                },
            )
            run = await _seed_run(sessions, thread_id="t-root", workspace_mode=AgentWorkspaceMode.SHARED.value)

            resolver = make_worker_tool_resolver(
                sessions,
                sources=(WorkspaceToolSource(),),
                sandbox_manager=manager,
                settings=settings,
            )
            async with sessions() as db:
                resolved = await resolver(db, run)
            present_spec = resolved.tool_specs["present_files"]
            present_tool = next(t for t in resolved.tools if t.name == "present_files")
            orig_handler = present_tool.function
            sem = asyncio.Semaphore(2)

            be = SandboxWorkspaceBackend(manager=manager, sessions=sessions, run=run, settings=settings)
            ws = wrap_run_workspace(be)
            cap = SandboxWorkspaceCapability(ws, backend=be)

            await ws.write_bytes("/workspace/output/oversized.txt", b"x" * 64)
            await ws.write_bytes("/workspace/output/a_ok1.txt", b"a" * 24)
            await ws.write_bytes("/workspace/output/b_over_total.txt", b"b" * 30)
            await ws.write_bytes("/workspace/output/c_ok2.txt", b"c" * 16)
            await ws.write_bytes("/workspace/output/d_over_count.txt", b"d" * 4)

            async def _invoke_present(call_id: str, paths: list[str]) -> Any:
                async def _handler(args_dict: dict[str, Any]) -> Any:
                    from pydantic_ai.tools import RunContext
                    from pydantic_ai.usage import RunUsage

                    bound_ctx = active_tool_context()
                    assert bound_ctx is not None
                    rc: Any = RunContext(deps=bound_ctx, model=TestModel(), usage=RunUsage())
                    return await orig_handler(rc, **args_dict)

                return await run_governed_tool_call(
                    sessions=sessions,
                    run_id=run.id,
                    owner_id=1,
                    lease_token=run.lease_token or "",
                    settings=settings,
                    call=ToolCallPart(tool_name="present_files", args={"paths": paths}, tool_call_id=call_id),
                    args={"paths": paths},
                    handler=_handler,
                    spec=present_spec,
                    active_skill_allowed=None,
                    managed_tool_names=frozenset(resolved.tool_specs.keys()),
                    session_allowed_names=frozenset(),
                    approved_call_ids=set(),
                    tool_call_semaphore=sem,
                    tool_timeout_seconds=30,
                    batch_size=1,
                    action_batch_size=1,
                    control_plane=False,
                )

            # 1) 显式 present_files 拒绝 64 B 超额文件
            with pytest.raises(ToolFailed, match="超过单交付物大小上限"):
                await _invoke_present("call-over-64", ["/workspace/output/oversized.txt"])

            # 2) 终态自动扫描同样走同一配额 SSOT：拒绝 oversized.txt / b_over_total.txt / d_over_count.txt
            skipped: list[dict[str, Any]] = []
            staged = await publish_workspace_output_deliverables(
                sessions,
                run,
                run.lease_token or "",
                [cap],
                settings=settings,
                skipped_out=skipped,
                publish_ready=False,
                replace_pending=True,
            )
            await _complete_run_with_snapshot(sessions, run, settings)

            staged_names = sorted(item["filename"] for item in staged)
            assert staged_names == ["a_ok1.txt", "c_ok2.txt"]
            skipped_by_name = {item["filename"]: item["reason"] for item in skipped}
            assert "oversized.txt" in skipped_by_name and "单交付物大小上限" in skipped_by_name["oversized.txt"]
            assert "b_over_total.txt" in skipped_by_name and "总大小" in skipped_by_name["b_over_total.txt"]
            assert "d_over_count.txt" in skipped_by_name and "数量" in skipped_by_name["d_over_count.txt"]

            async with sessions() as db:
                ready_arts = list(
                    (
                        await db.scalars(
                            select(Artifact).where(
                                Artifact.run_id == run.id,
                                Artifact.state == ArtifactState.READY,
                                Artifact.is_deleted == 0,
                            )
                        )
                    ).all()
                )
            assert sorted(a.filename for a in ready_arts) == ["a_ok1.txt", "c_ok2.txt"]
            assert sum(int(a.byte_size or 0) for a in ready_arts) == 40

            # 3) 跨入口累计：同轮显式 present_files 发 28 B，终态自动扫描复用不重复计费，并拒绝使总额超 48 B 的新文件
            run2 = await _seed_run(sessions, thread_id="t-root", workspace_mode=AgentWorkspaceMode.SHARED.value)
            be2 = SandboxWorkspaceBackend(manager=manager, sessions=sessions, run=run2, settings=settings)
            ws2 = wrap_run_workspace(be2)
            cap2 = SandboxWorkspaceCapability(ws2, backend=be2)
            # 清理前一轮遗留的 /workspace/output 文件，仅保留本轮测试文件
            for existing_entry in await ws2.list_dir("/workspace/output"):
                await ws2.remove(existing_entry.path)
            await ws2.write_bytes("/workspace/output/first.txt", b"1" * 28)
            await ws2.write_bytes("/workspace/output/second_over.txt", b"2" * 24)
            await ws2.write_bytes("/workspace/output/third_ok.txt", b"3" * 16)

            tctx2 = ToolContext(
                sessions=sessions,
                run_id=run2.id,
                owner_id=1,
                lease_token=run2.lease_token or "",
                settings=settings,
                sandbox_manager=manager,
            )
            pres2 = present_files_tool(tctx2)
            pres2_out = json.loads(await invoke_tool(pres2, tctx2, {"paths": ["/workspace/output/first.txt"]}))
            assert [item["filename"] for item in pres2_out["published"]] == ["first.txt"]

            skipped2: list[dict[str, Any]] = []
            staged2 = await publish_workspace_output_deliverables(
                sessions,
                run2,
                run2.lease_token or "",
                [cap2],
                settings=settings,
                skipped_out=skipped2,
                publish_ready=False,
                replace_pending=True,
            )
            await _complete_run_with_snapshot(sessions, run2, settings)

            assert sorted(item["filename"] for item in staged2) == ["first.txt", "third_ok.txt"]
            assert [item["filename"] for item in skipped2] == ["second_over.txt"]
            async with sessions() as db:
                ready_arts2 = list(
                    (
                        await db.scalars(
                            select(Artifact).where(
                                Artifact.run_id == run2.id,
                                Artifact.state == ArtifactState.READY,
                                Artifact.is_deleted == 0,
                            )
                        )
                    ).all()
                )
            assert sorted(a.filename for a in ready_arts2) == ["first.txt", "third_ok.txt"]
            assert sum(int(a.byte_size or 0) for a in ready_arts2) == 44
    finally:
        await manager.aclose()
        await engine.dispose()


class _SpyComputeInstance:
    def __init__(self, instance_id: str, mount_plan: MountPlan, root_dir: Path) -> None:
        self.instance_id = instance_id
        self.mount_plan = mount_plan
        self.root_dir = root_dir
        self.exec_requests: list[ComputeExecRequest] = []
        self.destroyed = False

    async def execute(self, request: ComputeExecRequest) -> ComputeExecResult:
        self.exec_requests.append(request)
        return ComputeExecResult(
            exit_code=0,
            stdout="ok\n",
            stderr="",
            stdout_truncated=False,
            stderr_truncated=False,
            duration_ms=5,
        )

    async def cancel(self, execution_id: str | None = None) -> bool:
        del execution_id
        return False

    async def inspect(self) -> ComputeInstanceStatus:
        return ComputeInstanceStatus(
            instance_id=self.instance_id,
            backend_name="spy",
            state="stopped" if self.destroyed else "running",
            workspace_readonly=self.mount_plan.workspace_mount.read_only,
            network_deny=self.mount_plan.network_deny,
            has_persistent_workspace=True,
        )

    async def destroy(self) -> None:
        self.destroyed = True


class _SpyComputeBackend:
    backend_name = "spy"
    supports_background_commands = False
    supports_persistent_workspace_volumes = True
    supports_native_skill_mounts = False

    def __init__(self, ws_root: Path) -> None:
        self._ws_root = ws_root
        self.provisioned_plans: list[MountPlan] = []
        self.instances: dict[str, _SpyComputeInstance] = {}
        self.all_exec_requests: list[ComputeExecRequest] = []

    @property
    def capabilities(self) -> BackendCapabilities:
        return BackendCapabilities(
            backend_name=self.backend_name,
            supports_readonly_workspace=True,
            supports_readonly_input=True,
            supports_network_deny=True,
            supports_native_skill_mounts=False,
            supports_persistent_workspace_volumes=True,
            supports_background_commands=False,
            supports_pid_isolation=True,
            supports_resource_limits=True,
            supports_mount_plan=True,
        )

    def resolve_workspace_host_dir(self, scope_key: str) -> Path:
        from app.services.sandbox.mounts import scope_workspace_subpath

        d = self._ws_root / scope_workspace_subpath(scope_key)
        d.mkdir(parents=True, exist_ok=True)
        return d

    async def provision(
        self,
        mount_plan: MountPlan,
        identity: ProvisioningIdentity | None = None,
        *,
        ttl_seconds: int = 1800,
    ) -> _SpyComputeInstance:
        del identity, ttl_seconds
        self.provisioned_plans.append(mount_plan)
        sid = f"spy-{len(self.provisioned_plans)}"
        root_dir = self.resolve_workspace_host_dir(mount_plan.scope_key)
        inst = _SpyComputeInstance(sid, mount_plan, root_dir)
        orig_exec = inst.execute

        async def _capture_exec(request: ComputeExecRequest) -> ComputeExecResult:
            self.all_exec_requests.append(request)
            return await orig_exec(request)

        inst.execute = _capture_exec
        self.instances[sid] = inst
        return inst

    async def connect(self, instance_id: str, **_kw: Any) -> _SpyComputeInstance | None:
        return self.instances.get(instance_id)

    def open_workspace_storage(
        self,
        instance: Any,
        *,
        scope_key: str | None = None,
        lock_registry: WorkspacePathLockRegistry | None = None,
    ) -> LocalPosixWorkspaceStorage:
        target_scope = scope_key or instance.mount_plan.scope_key
        return LocalPosixWorkspaceStorage(
            scope_key=target_scope,
            workspace_dir=self.resolve_workspace_host_dir(target_scope),
            workspace_readonly=instance.mount_plan.workspace_mount.read_only,
            lock_registry=lock_registry,
        )

    async def aclose(self) -> None:
        self.instances.clear()


@pytest.mark.slow
@pytest.mark.anyio
async def test_p1_11_sandbox_capability_constraints_propagate_to_compute_provision_and_execute(
    tmp_path: Path,
) -> None:
    """P1-11 回归：AuthorizedInvocation / Tenant 沙箱能力约束（timeout_seconds/max_timeout_seconds 与 network_enabled=False）
    必须严格求交并透传至实际 ComputeBackend.provision(mount_plan) 与 ComputeInstance.execute(request)：
    1) 经真实 CodeExecutionToolSource + make_worker_tool_resolver + run_governed_tool_call 调用 execute_python，
       租户收窄后的 timeout=11s、network_enabled=False、cpu=0.5、mem=256MiB 实际生效于 provision 与 execute；
    2) 经 AuthorizedInvocation 传入更窄约束（timeout_seconds=7 / allow_network=False）时，execute_python 与 Shell
       的 run_command 均实际收到收窄后的 timeout_seconds 与 network_deny=True；
    3) 若已复用网络放通的缓存实例，但新调用收紧为 network_enabled=False，必须 fail-closed 拒绝执行。
    """
    engine = create_test_sqlite_engine(tmp_path / "p1-11-sandbox.db")
    sessions = async_sessionmaker(engine, expire_on_commit=False)
    settings, ws_root = _make_settings(tmp_path, sandbox_timeout=120, network_deny=False)
    spy_backend = _SpyComputeBackend(ws_root)
    manager = SandboxSessionManager(backend=spy_backend, settings=settings, owns_backend=False)

    try:
        with tenant_scope(1):
            await _seed_base(
                sessions,
                governance_policy={
                    "sandbox_network_enabled": False,
                    "sandbox_max_timeout_seconds": 11,
                    "sandbox_max_cpu_cores": 0.5,
                    "sandbox_max_memory_mb": 256,
                },
            )
            run = await _seed_run(
                sessions,
                thread_id="t-root",
                workspace_mode=AgentWorkspaceMode.SHARED.value,
                tool_timeout_seconds=90,
            )

            resolver = make_worker_tool_resolver(
                sessions,
                sources=(WorkspaceToolSource(), CodeExecutionToolSource()),
                sandbox_manager=manager,
                settings=settings,
            )
            async with sessions() as db:
                resolved = await resolver(db, run)

            # 1) 真实生产装配：CodeExecutionToolSource 产生的 execute_python + run_governed_tool_call
            py_spec = resolved.tool_specs["execute_python"]
            py_tool = next(t for t in resolved.tools if t.name == "execute_python")
            orig_py_fn = py_tool.function
            sem = asyncio.Semaphore(2)

            async def _py_handler(args_dict: dict[str, Any]) -> Any:
                from pydantic_ai.tools import RunContext
                from pydantic_ai.usage import RunUsage

                bound_ctx = active_tool_context()
                assert bound_ctx is not None
                rc: Any = RunContext(deps=bound_ctx, model=TestModel(), usage=RunUsage())
                return await orig_py_fn(rc, **args_dict)

            out_raw = await run_governed_tool_call(
                sessions=sessions,
                run_id=run.id,
                owner_id=1,
                lease_token=run.lease_token or "",
                settings=settings,
                call=ToolCallPart(
                    tool_name="execute_python",
                    args={"code": "print('hello')"},
                    tool_call_id="call-py-1",
                ),
                args={"code": "print('hello')"},
                handler=_py_handler,
                spec=py_spec,
                active_skill_allowed=None,
                managed_tool_names=frozenset(resolved.tool_specs.keys()),
                session_allowed_names=frozenset(),
                approved_call_ids=set(),
                tool_call_semaphore=sem,
                tool_timeout_seconds=90,
                batch_size=1,
                action_batch_size=1,
                control_plane=False,
            )
            assert out_raw.metadata["exit_code"] == 0
            assert len(spy_backend.provisioned_plans) == 1
            plan_1 = spy_backend.provisioned_plans[0]
            assert plan_1.network_deny is True
            assert plan_1.require_network_deny_enforcement is True
            assert plan_1.limits.timeout_seconds == 11
            assert plan_1.limits.cpus == 0.5
            assert plan_1.limits.memory_mib == 256
            assert len(spy_backend.all_exec_requests) == 1
            assert spy_backend.all_exec_requests[0].language == "python"
            assert spy_backend.all_exec_requests[0].timeout_seconds == 11

            # 2) Shell 能力与 SandboxWorkspaceBackend._run_command 同样遵循收窄约束 + 实时 AuthorizedInvocation 收窄
            ws_cap = next(cap for cap in resolved.capabilities if isinstance(cap, SandboxWorkspaceCapability))
            # 即使调用方传入 timeout=60，也不得突破收窄上限 11s
            await ws_cap.workspace.run("echo hi", shell=True, timeout=60)
            assert spy_backend.all_exec_requests[-1].language == "bash"
            assert spy_backend.all_exec_requests[-1].timeout_seconds == 11

            # 若活跃 ToolContext 的 AuthorizedInvocation 进一步收窄为 timeout_seconds=5，run_command 实际传给 compute.execute 的超时为 5s
            tight_inv = AuthorizedInvocation(
                invocation_id="inv-shell-tight",
                principal=build_execution_principal_from_run(run),
                capability=Capability.of(
                    CapabilityResource.SANDBOX,
                    CapabilityOperation.EXECUTE,
                    timeout_seconds=5,
                    allow_network=False,
                ),
                verified_binding=ToolBinding(
                    tool_name="run_command",
                    decision=ToolAuthorizationDecision(outcome=py_spec.decision.outcome, reason=py_spec.decision.reason),
                ),
                execution_budget=ExecutionBudget(timeout_seconds=90),
                decision=py_spec.decision,
            )
            bound_shell_ctx = ToolContext(
                sessions=sessions,
                run_id=run.id,
                owner_id=1,
                lease_token=run.lease_token or "",
                settings=settings,
                sandbox_manager=manager,
                runtime=ToolExecutionRuntime(authorized_invocation=tight_inv),
            )
            with bind_tool_context(bound_shell_ctx):
                await ws_cap.workspace.run("echo tight", shell=True, timeout=60)
            assert spy_backend.all_exec_requests[-1].timeout_seconds == 5

            # 3) 另一独立运行：租户允许外网、平台允许外网，首次以 network_enabled=True 创建并缓存实例；
            #    随后调用通过 AuthorizedInvocation 收紧为 network_enabled=False -> 必须 fail-closed 拒绝复用到可出网实例！
            async with sessions.begin() as db:
                t = await db.get(Tenant, 1)
                assert t is not None
                t.governance_policy = {"sandbox_network_enabled": True, "sandbox_max_timeout_seconds": 60}

            run_net = await _seed_run(
                sessions,
                parent_run_id=run.id,
                workspace_mode=AgentWorkspaceMode.ISOLATED.value,
                tool_timeout_seconds=60,
            )
            open_inv = AuthorizedInvocation(
                invocation_id="inv-py-open",
                principal=build_execution_principal_from_run(run_net),
                capability=sandbox_capability(network_enabled=True, max_timeout_seconds=25),
                verified_binding=ToolBinding(
                    tool_name="execute_python",
                    decision=ToolAuthorizationDecision(outcome=py_spec.decision.outcome, reason=py_spec.decision.reason),
                ),
                execution_budget=ExecutionBudget(timeout_seconds=60),
                decision=py_spec.decision,
            )
            open_ctx = ToolContext(
                sessions=sessions,
                run_id=run_net.id,
                owner_id=1,
                lease_token=run_net.lease_token or "",
                settings=settings,
                sandbox_manager=manager,
                runtime=ToolExecutionRuntime(authorized_invocation=open_inv),
            )
            py_direct = code_execution_tool(open_ctx)
            with bind_tool_context(open_ctx):
                await invoke_tool(py_direct, open_ctx, {"code": "print(1)", "input_artifact_ids": None})
            assert spy_backend.provisioned_plans[-1].network_deny is False
            assert spy_backend.all_exec_requests[-1].timeout_seconds == 25
            old_open_inst = spy_backend.instances[f"spy-{len(spy_backend.provisioned_plans)}"]
            old_open_execs = len(old_open_inst.exec_requests)

            # 同一 run_net 已有 network_deny=False 活跃实例时，若新调用能力收紧为 network_enabled=False -> 销毁旧容器并安全重建
            deny_inv = AuthorizedInvocation(
                invocation_id="inv-py-deny",
                principal=build_execution_principal_from_run(run_net),
                capability=sandbox_capability(network_enabled=False, max_timeout_seconds=7),
                verified_binding=ToolBinding(
                    tool_name="execute_python",
                    decision=ToolAuthorizationDecision(outcome=py_spec.decision.outcome, reason=py_spec.decision.reason),
                ),
                execution_budget=ExecutionBudget(timeout_seconds=60),
                decision=py_spec.decision,
            )
            deny_ctx = ToolContext(
                sessions=sessions,
                run_id=run_net.id,
                owner_id=1,
                lease_token=run_net.lease_token or "",
                settings=settings,
                sandbox_manager=manager,
                runtime=ToolExecutionRuntime(authorized_invocation=deny_inv),
            )
            with bind_tool_context(deny_ctx):
                deny_out = await invoke_tool(py_direct, deny_ctx, {"code": "print(2)", "input_artifact_ids": None})
            assert deny_out.metadata["exit_code"] == 0
            assert len(old_open_inst.exec_requests) == old_open_execs
            assert old_open_inst.destroyed is True
            assert spy_backend.provisioned_plans[-1].network_deny is True
            assert spy_backend.all_exec_requests[-1].timeout_seconds == 7

            # 对全新的 isolated 运行直接以 allow_network=False + timeout_seconds=7 发起 -> 正常创建 network_deny=True 实例且 timeout=7s
            run_fresh_deny = await _seed_run(
                sessions,
                parent_run_id=run.id,
                workspace_mode=AgentWorkspaceMode.ISOLATED.value,
                tool_timeout_seconds=60,
            )
            fresh_inv = AuthorizedInvocation(
                invocation_id="inv-py-fresh",
                principal=build_execution_principal_from_run(run_fresh_deny),
                capability=Capability.of(
                    CapabilityResource.SANDBOX,
                    CapabilityOperation.EXECUTE,
                    timeout_seconds=7,
                    allow_network=False,
                ),
                verified_binding=ToolBinding(
                    tool_name="execute_python",
                    decision=ToolAuthorizationDecision(outcome=py_spec.decision.outcome, reason=py_spec.decision.reason),
                ),
                execution_budget=ExecutionBudget(timeout_seconds=60),
                decision=py_spec.decision,
            )
            fresh_ctx = ToolContext(
                sessions=sessions,
                run_id=run_fresh_deny.id,
                owner_id=1,
                lease_token=run_fresh_deny.lease_token or "",
                settings=settings,
                sandbox_manager=manager,
                runtime=ToolExecutionRuntime(authorized_invocation=fresh_inv),
            )
            py_fresh = code_execution_tool(fresh_ctx)
            with bind_tool_context(fresh_ctx):
                await invoke_tool(py_fresh, fresh_ctx, {"code": "print(3)", "input_artifact_ids": None})
            assert spy_backend.provisioned_plans[-1].network_deny is True
            assert spy_backend.all_exec_requests[-1].timeout_seconds == 7

            # 验证 CodeExecutionToolSource.capabilities 的 Shell default_timeout 与收窄上限一致
            async with sessions.begin() as db:
                t_check = await db.get(Tenant, 1)
                assert t_check is not None
                t_check.governance_policy = {"sandbox_network_enabled": False, "sandbox_max_timeout_seconds": 13}
            async with sessions() as db:
                resolved_shell = await resolver(db, run)
            from pydantic_ai_harness import Shell

            shell_cap = next(c for c in resolved_shell.capabilities if isinstance(c, Shell))
            assert shell_cap.default_timeout == 13.0
    finally:
        await manager.aclose()
        await engine.dispose()


@pytest.mark.slow
@pytest.mark.anyio
async def test_adv_defect1_reused_db_active_session_sandbox_fails_closed_on_network_deny(
    tmp_path: Path,
) -> None:
    """对抗回归（Defect #1 / P1-11）：
    Run 1 在持久化会话 S 中以 network_enabled=True 创建容器 C1（network_deny=False）并释放进程内 run 句柄，
    但 DB 中 SandboxLease(scope_key=..., state=ACTIVE, sandbox_id=C1) 保持活跃。
    随后策略收紧为 network_enabled=False，Run 2 在同一会话 S 中调用 execute_python 与 run_command：
    即便 manager.has_active_run(run2.id) 为 False，也必须对旧容器 C1 零新增执行并销毁重建 network_deny=True 的新容器 C2。
    """
    engine = create_test_sqlite_engine(tmp_path / "adv-defect1-net.db")
    sessions = async_sessionmaker(engine, expire_on_commit=False)
    settings, ws_root = _make_settings(tmp_path, sandbox_timeout=60, network_deny=False)
    spy_backend = _SpyComputeBackend(ws_root)
    manager = SandboxSessionManager(backend=spy_backend, settings=settings, owns_backend=False)

    try:
        with tenant_scope(1):
            await _seed_base(
                sessions,
                governance_policy={"sandbox_network_enabled": True, "sandbox_max_timeout_seconds": 60},
            )
            run1 = await _seed_run(sessions, thread_id="t-root", workspace_mode=AgentWorkspaceMode.SHARED.value)

            ctx1 = ToolContext(
                sessions=sessions,
                run_id=run1.id,
                owner_id=1,
                lease_token=run1.lease_token or "",
                settings=settings,
                sandbox_manager=manager,
            )
            py1 = code_execution_tool(ctx1)
            out1 = await invoke_tool(py1, ctx1, {"code": "print('run1')", "input_artifact_ids": None})
            assert out1.metadata["exit_code"] == 0
            assert len(spy_backend.provisioned_plans) == 1
            assert spy_backend.provisioned_plans[0].network_deny is False
            c1 = spy_backend.instances["spy-1"]
            assert len(c1.exec_requests) == 1

            # 释放 Run 1 进程内句柄（持久化会话沙箱容器 C1 与 DB ACTIVE 租约保留）
            await manager.close_run(run1.id)
            assert not manager.has_active_run(run1.id)
            async with sessions() as db:
                lease = await db.scalar(select(SandboxLease).where(SandboxLease.session_id == "s-reg"))
                assert lease is not None
                assert lease.state == SandboxLeaseState.ACTIVE
                assert lease.sandbox_id == c1.instance_id

            # 策略收紧为 network_enabled=False，且完成 Run 1 后启动同会话 Run 2
            await _complete_run_with_snapshot(sessions, run1, settings)
            async with sessions.begin() as db:
                tenant = await db.get(Tenant, 1)
                assert tenant is not None
                tenant.governance_policy = {"sandbox_network_enabled": False, "sandbox_max_timeout_seconds": 30}

            run2 = await _seed_run(sessions, thread_id="t-root", workspace_mode=AgentWorkspaceMode.SHARED.value)
            assert not manager.has_active_run(run2.id)

            # 1) execute_python 必须销毁旧容器 C1 并重建 network_deny=True 的新容器 C2（C1 零新增执行）
            ctx2 = ToolContext(
                sessions=sessions,
                run_id=run2.id,
                owner_id=1,
                lease_token=run2.lease_token or "",
                settings=settings,
                sandbox_manager=manager,
            )
            py2 = code_execution_tool(ctx2)
            out2 = await invoke_tool(py2, ctx2, {"code": "print('rebuilt-under-deny')", "input_artifact_ids": None})
            assert out2.metadata["exit_code"] == 0
            assert len(c1.exec_requests) == 1
            assert c1.destroyed is True
            assert len(spy_backend.provisioned_plans) == 2
            assert spy_backend.provisioned_plans[-1].network_deny is True

            # 2) run_command（经 SandboxWorkspaceBackend.run）复用重建后的 C2 正常执行
            resolver = make_worker_tool_resolver(
                sessions,
                sources=(WorkspaceToolSource(), CodeExecutionToolSource()),
                sandbox_manager=manager,
                settings=settings,
            )
            async with sessions() as db:
                resolved2 = await resolver(db, run2)
            ws_cap2 = next(cap for cap in resolved2.capabilities if isinstance(cap, SandboxWorkspaceCapability))
            res_cmd = await ws_cap2.workspace.run("echo rebuilt-under-deny", shell=True)
            assert res_cmd.exit_code == 0
            assert len(c1.exec_requests) == 1
            assert c1.destroyed is True
            assert len(spy_backend.provisioned_plans) == 2
            assert spy_backend.provisioned_plans[-1].network_deny is True
            async with sessions() as db:
                lease2 = await db.scalar(select(SandboxLease).where(SandboxLease.session_id == "s-reg"))
                assert lease2 is not None
                assert lease2.sandbox_id == "spy-2"
    finally:
        await manager.aclose()
        await engine.dispose()


@pytest.mark.slow
@pytest.mark.anyio
async def test_adv_defect2_present_files_republish_quota_bypass_aliases_and_fail_closed_policy(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """对抗回归（Defect #2 / P1-10 / P1-11）：
    1) max_single_bytes=1000, max_total_bytes=1000, max_files=2 别名约束生效并求交取最小；
    2) Call 1 发布 a.txt(10 B) + b.txt(900 B) = 910 B (count=2)；
       原内容重复 present_files(a.txt) 幂等复用既有 Artifact（+0 行/+0 字节）；
       覆写 a.txt 为 900 B 后 Call 2（新 action_id）必须被总大小/数量配额拒绝，零第 3 行插入；
       覆写 a.txt 为同体积 10 B 新内容后 Call 3 也因新摘要需新增行而被文件数上限拒绝；
    3) resolve_effective_artifact_publish_limits 策略事实加载失败时必须 fail-closed 抛错，不得静默退回宽平台上限。
    """
    engine = create_test_sqlite_engine(tmp_path / "adv-defect2-quota.db")
    sessions = async_sessionmaker(engine, expire_on_commit=False)
    settings, _ws_root = _make_settings(tmp_path, max_file_bytes=10 * 1024 * 1024)
    backend = LocalBwrapBackend(settings.code_sandbox, allow_unsafe_fallback=True)
    backend._bwrap_mode = "none"
    manager = SandboxSessionManager(backend=backend, settings=settings, owns_backend=False)

    try:
        with tenant_scope(1):
            await _seed_base(sessions)
            run = await _seed_run(sessions, thread_id="t-root", workspace_mode=AgentWorkspaceMode.SHARED.value)

            # 1) 验证 max_single_bytes 与 max_files 别名及与 max_file_bytes/max_file_count 求交取最小
            alias_cap = Capability.of(
                CapabilityResource.ARTIFACT,
                CapabilityOperation.PUBLISH,
                max_single_bytes=1000,
                max_total_bytes=1000,
                max_files=2,
            )
            alias_inv = AuthorizedInvocation(
                invocation_id="inv-alias",
                principal=build_execution_principal_from_run(run),
                capability=alias_cap,
                verified_binding=ToolBinding(
                    tool_name="present_files",
                    decision=ToolAuthorizationDecision(outcome=ToolAuthOutcome.ALLOW, reason=ToolAuthReason.ALLOWED),
                ),
                execution_budget=ExecutionBudget(timeout_seconds=30),
                decision=ToolAuthorizationDecision(outcome=ToolAuthOutcome.ALLOW, reason=ToolAuthReason.ALLOWED),
            )
            resolved_limits = await resolve_effective_artifact_publish_limits(
                sessions,
                run,
                settings=settings,
                authorized_invocation=alias_inv,
            )
            assert resolved_limits.max_single_bytes == 1000
            assert resolved_limits.max_total_bytes == 1000
            assert resolved_limits.max_file_count == 2

            both_keys_inv = AuthorizedInvocation(
                invocation_id="inv-both",
                principal=build_execution_principal_from_run(run),
                capability=Capability.of(
                    CapabilityResource.ARTIFACT,
                    CapabilityOperation.PUBLISH,
                    max_file_bytes=800,
                    max_single_bytes=400,
                    max_file_count=5,
                    max_files=2,
                    max_total_bytes=1200,
                ),
                verified_binding=alias_inv.verified_binding,
                execution_budget=alias_inv.execution_budget,
                decision=alias_inv.decision,
            )
            narrowed_both = await resolve_effective_artifact_publish_limits(
                sessions,
                run,
                settings=settings,
                authorized_invocation=both_keys_inv,
            )
            assert narrowed_both.max_single_bytes == 400
            assert narrowed_both.max_file_count == 2
            assert narrowed_both.max_total_bytes == 1200

            # 2) 反例复现：Call 1 发布 a.txt(10 B) + b.txt(900 B) = 910 B, count=2
            be = SandboxWorkspaceBackend(manager=manager, sessions=sessions, run=run, settings=settings)
            ws = wrap_run_workspace(be)
            await ws.write_bytes("/workspace/output/a.txt", b"a" * 10)
            await ws.write_bytes("/workspace/output/b.txt", b"b" * 900)

            def _make_ctx(action_id: str) -> ToolContext:
                return ToolContext(
                    sessions=sessions,
                    run_id=run.id,
                    owner_id=1,
                    lease_token=run.lease_token or "",
                    settings=settings,
                    sandbox_manager=manager,
                    runtime=ToolExecutionRuntime(authorized_invocation=alias_inv, action_id=action_id),
                )

            ctx_c1 = _make_ctx("c1")
            presenter = present_files_tool(ctx_c1)
            out_c1 = json.loads(
                await invoke_tool(
                    presenter,
                    ctx_c1,
                    {"paths": ["/workspace/output/a.txt", "/workspace/output/b.txt"]},
                )
            )
            assert sorted(item["filename"] for item in out_c1["published"]) == ["a.txt", "b.txt"]
            a_v1_id = next(item["artifact_id"] for item in out_c1["published"] if item["filename"] == "a.txt")

            # 同内容重复调用（即便换 action_id）：精准 (source_path, sha256) 幂等复用，不新增行、不超额
            ctx_idem = _make_ctx("c1-idem")
            out_idem = json.loads(await invoke_tool(presenter, ctx_idem, {"paths": ["/workspace/output/a.txt"]}))
            assert len(out_idem["published"]) == 1
            assert out_idem["published"][0]["artifact_id"] == a_v1_id

            # 覆写 a.txt 为 900 B（新摘要）并调用 Call 2 (action_id="c2") -> 必须被配额拒绝
            await ws.write_bytes("/workspace/output/a.txt", b"A" * 900)
            ctx_c2 = _make_ctx("c2")
            with pytest.raises(ModelRetry, match="总大小|数量"):
                await invoke_tool(presenter, ctx_c2, {"paths": ["/workspace/output/a.txt"]})

            # 覆写 a.txt 为与 v1 同体积 10 B 的新内容（不同 sha256）并调用 Call 3 -> 需新增第 3 行，被数量上限拒绝
            await ws.write_bytes("/workspace/output/a.txt", b"Z" * 10)
            ctx_c3 = _make_ctx("c3")
            with pytest.raises(ModelRetry, match="数量"):
                await invoke_tool(presenter, ctx_c3, {"paths": ["/workspace/output/a.txt"]})

            async with sessions() as db:
                ready_arts = list(
                    (
                        await db.scalars(
                            select(Artifact).where(
                                Artifact.run_id == run.id,
                                Artifact.state == ArtifactState.READY,
                                Artifact.is_deleted == 0,
                            )
                        )
                    ).all()
                )
            assert len(ready_arts) == 2
            assert sum(int(a.byte_size or 0) for a in ready_arts) == 910

            # 3) fail-closed：resolve_run_policy_facts 异常时禁止静默退回宽平台配额
            async def _boom_facts(*_args: Any, **_kwargs: Any) -> Any:
                raise RuntimeError("policy database unreachable")

            monkeypatch.setattr(workspace_tools, "resolve_run_policy_facts", _boom_facts)
            with pytest.raises(RuntimeError, match="policy database unreachable"):
                await resolve_effective_artifact_publish_limits(sessions, run, settings=settings)
    finally:
        await manager.aclose()
        await engine.dispose()


@pytest.mark.slow
@pytest.mark.anyio
async def test_adv_defect4_pending_crash_same_session_reconcile_python_and_manager_blob_commit(
    tmp_path: Path,
) -> None:
    """对抗回归（Defect #4 / P1-01）：
    1) complete_run 后进程崩溃导致 DELIVERY_COMPLETED 停留在 status="pending"（lease_token=None）：
       父工作区下次访问自动将 "pending" 对账合入为 "merged"（读取不可变已提交字节，不受磁盘篡改影响）；
    2) Run 1 的后台隔离子代理（pending / pending_retry）在 Run 1 完成后，同会话 Run 2 执行 execute_python
       或工作区读取时自动对账合入会话工作区，且不误合并深层孙代理（目标作用域严格匹配）；
    3) commit_isolated_run_deliverables_to_parent 在子目录已被删除时仍从不可变 READY 交付物对象存储成功合入父工作区，
       即使子目录已删除仍按不可变对象存储校验并落盘至父工作区。
    """
    engine = create_test_sqlite_engine(tmp_path / "adv-defect4-reconcile.db")
    sessions = async_sessionmaker(engine, expire_on_commit=False)
    settings, ws_root = _make_settings(tmp_path, sandbox_timeout=60, network_deny=False)
    spy_backend = _SpyComputeBackend(ws_root)
    manager = SandboxSessionManager(backend=spy_backend, settings=settings, owns_backend=False)

    try:
        with tenant_scope(1):
            await _seed_base(sessions)
            run1 = await _seed_run(sessions, thread_id="t-root", workspace_mode=AgentWorkspaceMode.SHARED.value)
            run1_be = SandboxWorkspaceBackend(manager=manager, sessions=sessions, run=run1, settings=settings)
            run1_ws = wrap_run_workspace(run1_be)
            await run1_ws.write_bytes("/workspace/root.md", b"root-init")
            await run1_be.commit()

            async def _create_crashed_pending_child(
                parent_run: AgentRun,
                filename: str,
                payload: bytes,
            ) -> tuple[AgentRun, SandboxWorkspaceBackend]:
                child = await _seed_run(
                    sessions,
                    parent_run_id=parent_run.id,
                    workspace_mode=AgentWorkspaceMode.ISOLATED.value,
                )
                c_be = SandboxWorkspaceBackend(manager=manager, sessions=sessions, run=child, settings=settings)
                c_ws = wrap_run_workspace(c_be)
                c_cap = SandboxWorkspaceCapability(c_ws, backend=c_be)
                await c_ws.write_bytes(f"/workspace/output/{filename}", payload)
                await publish_workspace_output_deliverables(
                    sessions,
                    child,
                    child.lease_token or "",
                    [c_cap],
                    settings=settings,
                    publish_ready=False,
                    replace_pending=True,
                )
                await c_ws.write_bytes(f"/workspace/output/{filename}", b"DIRTY-DISK-MUTATION")
                await _complete_run_with_snapshot(sessions, child, settings)
                return child, c_be

            # --- 场景 1：complete_run 后崩溃留在 status="pending"，父工作区直接读取自动对账恢复 ---
            child_crash, _ = await _create_crashed_pending_child(run1, "crash_pending.md", b"crash-safe-bytes")
            async with sessions() as db:
                c_row = await db.get(AgentRun, child_crash.id)
                assert c_row is not None and c_row.state == RunState.COMPLETED and c_row.lease_token is None
                ev = await db.scalar(
                    select(AgentRunEvent).where(
                        AgentRunEvent.run_id == child_crash.id,
                        AgentRunEvent.event_type == RunEventType.DELIVERY_COMPLETED,
                    )
                )
                assert ev is not None and isinstance(ev.details, dict)
                assert ev.details["isolated_workspace_merge"]["status"] == "pending"

            # 普通文件读取保持纯粹无副作用（不隐式扫描历史或改写父目录）
            dst_crash = isolated_subagent_output_path(child_crash.id, "output/crash_pending.md")
            with pytest.raises(FileNotFoundError):
                await run1_ws.read_bytes(f"/workspace/{dst_crash}")
            await run1_be.synchronize_pending_child_merges()
            assert await run1_ws.read_bytes(f"/workspace/{dst_crash}") == b"crash-safe-bytes"
            async with sessions() as db:
                ev_after = await db.scalar(
                    select(AgentRunEvent).where(
                        AgentRunEvent.run_id == child_crash.id,
                        AgentRunEvent.event_type == RunEventType.DELIVERY_COMPLETED,
                    )
                )
                assert ev_after is not None and isinstance(ev_after.details, dict)
                assert ev_after.details["isolated_workspace_merge"]["status"] == "merged"

            # --- 场景 2：Run 1 的后台隔离子代理（pending + retryable）经同会话 Run 2 显式恢复屏障 / 后台补偿对账（O(U) 部分索引） ---
            bg_pending, _ = await _create_crashed_pending_child(run1, "bg_from_run1_pending.md", b"bg-pending-payload")
            bg_retry, _ = await _create_crashed_pending_child(run1, "bg_from_run1_retry.md", b"bg-retry-payload")
            await workspace_tools.mark_isolated_workspace_merge_pending_retry(
                sessions,
                bg_retry.id,
                parent_run_id=run1.id,
                checkpoint_id=bg_retry.checkpoint_id,
                lease_epoch=int(bg_retry.lease_epoch or 0),
                declared_output_paths=["output/bg_from_run1_retry.md"],
                error="simulated background merge failure",
            )
            # 深层孙代理（目标父作用域为 bg_pending 的隔离子工作区，而非根会话工作区）不得被 Run 2 误合入根工作区
            grandchild, _ = await _create_crashed_pending_child(bg_pending, "grandchild_only.md", b"grandchild-secret")

            await _complete_run_with_snapshot(sessions, run1, settings)
            run2 = await _seed_run(sessions, thread_id="t-root", workspace_mode=AgentWorkspaceMode.SHARED.value)
            assert run2.id != run1.id

            # 普通 execute_python / read_bytes 不再隐式触发历史补偿；显式在父任务准备屏障调用 reconcile_pending_isolated_workspace_commits
            await workspace_tools.reconcile_pending_isolated_workspace_commits(
                sessions,
                parent_run=run2,
                manager=manager,
                settings=settings,
                include_pending=True,
            )
            py_ctx2 = ToolContext(
                sessions=sessions,
                run_id=run2.id,
                owner_id=1,
                lease_token=run2.lease_token or "",
                settings=settings,
                sandbox_manager=manager,
            )
            py_tool2 = code_execution_tool(py_ctx2)
            py_out = await invoke_tool(py_tool2, py_ctx2, {"code": "print('check')", "input_artifact_ids": None})
            assert py_out.metadata["exit_code"] == 0

            run2_ws_dir = spy_backend.resolve_workspace_host_dir("t1:u1:session:s-reg")
            dst_bg_pending = isolated_subagent_output_path(bg_pending.id, "output/bg_from_run1_pending.md")
            dst_bg_retry = isolated_subagent_output_path(bg_retry.id, "output/bg_from_run1_retry.md")
            dst_grandchild = isolated_subagent_output_path(grandchild.id, "output/grandchild_only.md")
            assert (run2_ws_dir / dst_bg_pending).read_bytes() == b"bg-pending-payload"
            assert (run2_ws_dir / dst_bg_retry).read_bytes() == b"bg-retry-payload"
            assert not (run2_ws_dir / dst_grandchild).exists()

            # 同会话后续完成的后台子代理经显式一致性屏障对账合入，普通读取不越界写盘
            bg_read, _ = await _create_crashed_pending_child(run1, "bg_from_run1_ws_read.md", b"bg-ws-read-payload")
            dst_bg_read = isolated_subagent_output_path(bg_read.id, "output/bg_from_run1_ws_read.md")
            run2_be = SandboxWorkspaceBackend(manager=manager, sessions=sessions, run=run2, settings=settings)
            run2_ws = wrap_run_workspace(run2_be)
            with pytest.raises(FileNotFoundError):
                await run2_ws.read_bytes(f"/workspace/{dst_bg_read}")
            await run2_be.synchronize_pending_child_merges()
            assert await run2_ws.read_bytes(f"/workspace/{dst_bg_read}") == b"bg-ws-read-payload"
            async with sessions() as db:
                ev_bg_read = await db.scalar(
                    select(AgentRunEvent).where(
                        AgentRunEvent.run_id == bg_read.id,
                        AgentRunEvent.event_type == RunEventType.DELIVERY_COMPLETED,
                    )
                )
                assert ev_bg_read is not None and isinstance(ev_bg_read.details, dict)
                assert ev_bg_read.details["isolated_workspace_merge"]["status"] == "merged"

            # --- 场景 3：子目录已删除后，commit_isolated_run_deliverables_to_parent 仍从不可变 READY 对象成功落盘 ---
            child_direct, child_direct_be = await _create_crashed_pending_child(
                run2,
                "manager_blob_direct.md",
                b"immutable-manager-blob",
            )
            async with sessions() as db:
                blobs, _ = await load_committed_run_deliverable_blobs(
                    db,
                    run_id=child_direct.id,
                    owner_id=1,
                )
            direct_blobs = [b for b in blobs if b.source_path == "output/manager_blob_direct.md"]
            assert len(direct_blobs) == 1
            assert isinstance(direct_blobs[0], CommittedDeliverableBlob)

            # 删除子目录后，直接调用 commit_isolated_run_deliverables_to_parent 仍成功落盘不可变对象
            child_dir = spy_backend.resolve_workspace_host_dir(child_direct_be._scope.scope_key)
            assert child_dir is not None and child_dir.is_dir()
            import shutil

            shutil.rmtree(child_dir)
            assert not child_dir.exists()

            direct_res = await commit_isolated_run_deliverables_to_parent(
                sessions,
                child_direct.id,
                manager=manager,
                expected_checkpoint_id=child_direct.checkpoint_id,
                expected_lease_epoch=int(child_direct.lease_epoch or 0),
                settings=settings,
            )
            dst_direct = isolated_subagent_output_path(child_direct.id, "output/manager_blob_direct.md")
            assert direct_res is not None and direct_res.committed is True
            assert direct_res.committed_paths == (dst_direct,)
            assert (run2_ws_dir / dst_direct).read_bytes() == b"immutable-manager-blob"
            # 确认孙代理仍未被合入根工作区，保持 pending（等待其直接父 bg_pending 处理）
            async with sessions() as db:
                ev_gc = await db.scalar(
                    select(AgentRunEvent).where(
                        AgentRunEvent.run_id == grandchild.id,
                        AgentRunEvent.event_type == RunEventType.DELIVERY_COMPLETED,
                    )
                )
                assert ev_gc is not None and isinstance(ev_gc.details, dict)
                assert ev_gc.details["isolated_workspace_merge"]["status"] == "pending"
    finally:
        await manager.aclose()
        await engine.dispose()
