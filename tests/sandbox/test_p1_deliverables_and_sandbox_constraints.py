# -*- coding: utf-8 -*-
"""P1-01、P1-10、P1-11 根因回归与边界验收测试：
- P1-01：隔离子代理终态交付物基于不可变 READY Artifact 对象提交（消除可变磁盘 TOCTOU）与可重试父合并状态机；
- P1-10：显式 present_files 与终态自动扫描共用单一发布配额 SSOT；
- P1-11：AuthorizedInvocation 沙箱能力约束（timeout_seconds / network_enabled=False）端到端透传至实际执行。
"""

from __future__ import annotations

from decimal import Decimal
from pathlib import Path
from typing import Any

import pytest
from sqlalchemy import select
from sqlalchemy.ext.asyncio import async_sessionmaker

from app.core.enums.agent import AgentWorkspaceMode
from app.core.enums.model import ModelCapability
from app.core.enums.run import RunEventType, RunState
from app.core.enums.tool import BuiltinCapability
from app.core.settings import AppSettings, ArtifactStorageSettings, CodeSandboxSettings
from app.core.tenant import tenant_scope
from app.models.agent import AgentConfig
from app.models.auth import Admin
from app.models.provider import ModelCatalog, ProviderConnection
from app.models.run import AgentRun, AgentRunEvent
from app.models.session import AgentSession
from app.models.tenant import Tenant, TenantMember
from app.services.artifacts.blob import BlobIntegrityError, write_bytes_blob
from app.services.harness.state import HarnessState
from app.services.runtime.attempts import attempt_from_run, claim_run
from app.services.runtime.finalization import complete_run
from app.services.runtime.lifecycle import create_run
from app.services.runtime.steps import save_step_snapshot
from app.services.sandbox.backends.bwrap import LocalBwrapBackend
from app.services.sandbox.lifecycle import SandboxSessionManager
from app.services.sandbox.workspace import (
    SandboxWorkspaceBackend,
    SandboxWorkspaceCapability,
    wrap_run_workspace,
)
from app.services.tools.bindings import ToolContext
from app.services.tools.builtin import workspace as workspace_tools
from app.services.tools.builtin.workspace import (
    commit_completed_isolated_workspace_outputs,
    present_files_tool,
    publish_workspace_output_deliverables,
)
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
            workspace_dir=str(ws_root),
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

            orig_commit_blobs = sandbox_ws_mod.commit_deliverable_blobs_to_parent_workspace

            async def _fail_once(*_args: Any, **_kwargs: Any) -> Any:
                raise OSError("parent storage temporarily busy")

            monkeypatch.setattr(sandbox_ws_mod, "commit_deliverable_blobs_to_parent_workspace", _fail_once)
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
            monkeypatch.setattr(sandbox_ws_mod, "commit_deliverable_blobs_to_parent_workspace", orig_commit_blobs)
            reconciled = await workspace_tools.reconcile_pending_isolated_workspace_commits(
                sessions,
                parent_run_id=parent.id,
                manager=manager,
                settings=settings,
            )
            assert len(reconciled) == 1
            assert reconciled[0].committed is True
            assert reconciled[0].committed_paths == ("output/retry_explicit.md",)
            assert len(reconciled[0].artifact_ids) == 1
            assert await parent_ws.read_bytes("/workspace/output/retry_explicit.md") == b"child-report-a"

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
                assert merged_meta["merged_paths"] == ["output/retry_explicit.md"]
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

            # --- 子任务 B：进入 pending_retry 后，父工作区下次读取自动对账恢复 ---
            child_b, cap_b, cp_b = await _setup_completed_child("retry_auto.md", b"child-report-b")
            monkeypatch.setattr(sandbox_ws_mod, "commit_deliverable_blobs_to_parent_workspace", _fail_once)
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
            monkeypatch.setattr(sandbox_ws_mod, "commit_deliverable_blobs_to_parent_workspace", orig_commit_blobs)

            # 父工作区下次读取直接触发自动对账并读到已提交的不可变内容
            assert await parent_ws.read_bytes("/workspace/output/retry_auto.md") == b"child-report-b"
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
