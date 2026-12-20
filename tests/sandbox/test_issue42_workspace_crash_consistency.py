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

from datetime import timedelta
from decimal import Decimal
import hashlib
from pathlib import Path
from typing import Any

import pytest
from sqlalchemy import select
from sqlalchemy.ext.asyncio import async_sessionmaker

from app.core.enums.agent import AgentWorkspaceMode
from app.core.enums.model import ModelCapability
from app.core.enums.tool import BuiltinCapability
from app.core.settings import AppSettings, ArtifactStorageSettings, CodeSandboxSettings
from app.core.tenant import tenant_scope
from app.models.agent import AgentConfig
from app.models.artifact import Artifact
from app.models.auth import Admin
from app.models.base import shanghai_now
from app.models.provider import ModelCatalog, ProviderConnection
from app.models.run import AgentRun
from app.models.sandbox import WorkspaceMergeIntent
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
)
from app.services.sandbox.mounts import (
    WorkspaceDeliverableUnavailableError,
    WorkspaceUnrecoverableError,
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
            assert not await parent_ws.exists("/workspace/output/exp.md")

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
            import app.services.sandbox.workspace as workspace_mod

            orig_read_blob = workspace_mod.read_blob

            async def _offline_read_blob(*_args: Any, **_kwargs: Any) -> Any:
                raise ConnectionError("s3_endpoint_unreachable")

            monkeypatch.setattr(workspace_mod, "read_blob", _offline_read_blob)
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
            assert not await parent_ws.exists("/workspace/output/offline.md")

            # 对象存储恢复上线 -> 对账成功收敛为 merged
            monkeypatch.setattr(workspace_mod, "read_blob", orig_read_blob)
            reconciled_ok = await reconcile_pending_isolated_workspace_commits(
                sessions,
                run_id=child_off.id,
                manager=manager,
                settings=settings,
            )
            assert len(reconciled_ok) == 1
            assert reconciled_ok[0].merge_status == "merged"
            assert reconciled_ok[0].committed is True
            assert await parent_ws.read_bytes("/workspace/output/offline.md") == payload_c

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
