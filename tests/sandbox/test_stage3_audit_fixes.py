# -*- coding: utf-8 -*-
"""阶段 3 联合复审回归：3-P1-01/S-03（远端超时 HIBERNATING 保底导出不误删）、
3-P1-02（本地非空旧卷版本/摘要/节点门禁）、3-P2-03（项目自动归档与 /input 挂载预算一致）。"""

from __future__ import annotations

from datetime import timedelta
import io
from pathlib import Path
import tarfile
from typing import Any

import pytest
from sqlalchemy import select
from sqlalchemy.ext.asyncio import async_sessionmaker

from app.core.enums.artifact import ArtifactOrigin, ArtifactState, ArtifactVisibility, WorkspaceFileSource
from app.core.enums.common import MessageRole, UserRole
from app.core.enums.tool import SandboxLeaseState
from app.core.settings import AppSettings, ArtifactStorageSettings, CodeSandboxSettings
from app.models.artifact import Artifact
from app.models.auth import Admin
from app.models.base import shanghai_now
from app.models.project import Project
from app.models.run import AgentMessageAttachment, AgentRun, AgentRunMessage
from app.models.sandbox import SandboxLease
from app.models.session import AgentSession
from app.services.artifacts.access import resolve_sandbox_input_artifacts, select_scoped_items_within_budget
from app.services.artifacts.blob import SANDBOX_BLOB_NAMESPACE, read_blob
from app.services.projects.files import archive_artifact_to_project, load_active_project_file_items
from app.services.projects.hooks import (
    _project_run_completion_hook,
    _project_run_context_provider,
    get_project_max_input_bytes,
    register_project_plugins,
    set_project_max_input_bytes,
)
from app.services.runtime.lifecycle import create_run
from app.services.sandbox.mounts import (
    BackendCapabilities,
    SandboxExecutionError,
    WorkspaceUnrecoverableError,
    current_sandbox_node_id,
)
import app.services.sandbox.lifecycle as sandbox_sessions_mod
from app.services.sandbox.lifecycle import (
    SandboxScope,
    SandboxSessionManager,
    _hibernate_single_lease,
    hibernate_expired_sandboxes,
    resolve_sandbox_scope,
)
from app.services.sandbox.storage import compute_workspace_manifest_sync, sync_workspace_meta_sync
from tests.support.v2 import create_test_sqlite_engine


def _make_sample_tar(filename: str, content: bytes) -> bytes:
    buf = io.BytesIO()
    with tarfile.open(fileobj=buf, mode="w:gz") as tf:
        info = tarfile.TarInfo(name=filename)
        info.size = len(content)
        tf.addfile(info, io.BytesIO(content))
    return buf.getvalue()


class _FakeRemoteInstance:
    def __init__(self, instance_id: str, *, export_bytes: bytes | None = None, fail_export: bool = False) -> None:
        self.instance_id = instance_id
        self.export_bytes = export_bytes
        self.fail_export = fail_export
        self.destroyed = False
        self.exported_calls = 0

    async def execute(self, request: Any) -> Any:
        del request
        raise NotImplementedError

    async def cancel(self, execution_id: str | None = None) -> bool:
        del execution_id
        return False

    async def inspect(self) -> Any:
        from app.services.sandbox.compute import ComputeInstanceStatus

        return ComputeInstanceStatus(self.instance_id, "opensandbox", "stopped" if self.destroyed else "running")

    async def destroy(self) -> None:
        self.destroyed = True


class _FakeRemoteStorage:
    workspace_dir: Path | None = None

    def __init__(self, inst: _FakeRemoteInstance) -> None:
        self._inst = inst

    async def export_snapshot_tar(self) -> bytes:
        self._inst.exported_calls += 1
        if self._inst.fail_export:
            raise RuntimeError("remote export timeout")
        return self._inst.export_bytes or b""


class _FakeRemoteBackend:
    backend_name = "opensandbox"
    supports_persistent_workspace_volumes = False
    supports_background_commands = True
    capabilities = BackendCapabilities(
        backend_name="opensandbox",
        supports_readonly_workspace=True,
        supports_readonly_input=True,
        supports_network_deny=True,
        supports_background_commands=True,
        supports_pid_isolation=True,
        supports_resource_limits=True,
        supports_native_skill_mounts=False,
        supports_persistent_workspace_volumes=False,
    )

    def __init__(self, instances: dict[str, _FakeRemoteInstance]) -> None:
        self._instances = instances

    async def connect(self, instance_id: str) -> Any:
        return self._instances.get(instance_id)

    def open_workspace_storage(self, instance: _FakeRemoteInstance, *, scope_key: str | None = None, lock_registry: Any = None) -> Any:
        del scope_key, lock_registry
        return _FakeRemoteStorage(instance)


class _FakeLocalVolumeBackend:
    backend_name = "bwrap"
    supports_persistent_workspace_volumes = True

    def __init__(self, root_dir: Path) -> None:
        self._root_dir = root_dir

    def resolve_workspace_host_dir(self, scope_key: str) -> Path:
        safe = scope_key.replace(":", "_")
        return self._root_dir / safe


def test_std2_select_scoped_items_within_budget_ssot_deducts_mandatory_and_dedups() -> None:
    """Std-2 纯函数单测：/input 预算划分单一真相源扣除必挂附件字节且不重复计费已直挂项目文件。"""
    items = [("p1", 9 * 1024 * 1024), ("p2", 2 * 1024 * 1024), ("att1", 3 * 1024 * 1024)]
    mounted, unmounted = select_scoped_items_within_budget(
        items,
        max_input_bytes=10 * 1024 * 1024,
        reserved_bytes=3 * 1024 * 1024,
        already_mounted_ids={"att1"},
        id_getter=lambda x: x[0],
        size_getter=lambda x: x[1],
    )
    assert [x[0] for x in mounted] == ["p2", "att1"]
    assert [x[0] for x in unmounted] == ["p1"]


@pytest.mark.slow
@pytest.mark.anyio
async def test_3_p1_01_stale_hibernating_remote_preserves_sole_copy_and_exports_before_destroy(tmp_path: Path) -> None:
    """3-P1-01 + S-03：远端非持久后端超时 HIBERNATING 回收必须走统一受守卫路径，导出失败保留唯一实例，导出成功校验后才销毁并清空回收标记。"""
    engine = create_test_sqlite_engine(tmp_path / "stage3-p1-01.db")
    sessions = async_sessionmaker(engine, expire_on_commit=False)
    settings = AppSettings(
        artifact=ArtifactStorageSettings(),
        code_sandbox=CodeSandboxSettings(enabled=True, storage_dir=str(tmp_path / "sbx")),
    )
    try:
        stale_ts = shanghai_now(naive=True) - timedelta(seconds=600)
        async with sessions.begin() as db:
            db.add(Admin(id=1, username="s3-u1", password="x", role=UserRole.ADMIN))
            lease = SandboxLease(
                tenant_id=1,
                scope_key="session:sess-remote-1",
                owner_id=1,
                session_id="sess-remote-1",
                provider="opensandbox",
                sandbox_id="remote-sbx-1",
                state=SandboxLeaseState.HIBERNATING,
                provisioning_generation=3,
                reclaim_token="crashed-worker-token",
                reclaim_started_at=stale_ts,
                resource_marker="marker-gen-3",
                snapshot_storage_key=None,
                workspace_version=0,
            )
            db.add(lease)
            await db.flush()
            lease_id = lease.id

        # 1) 导出失败场景：绝不可调用 destroy()，必须保留唯一远端工作拷贝并回滚至 ACTIVE，同时清空残留 reclaim_token
        failing_inst = _FakeRemoteInstance("remote-sbx-1", fail_export=True)
        backend_fail = _FakeRemoteBackend({"remote-sbx-1": failing_inst})
        counts_fail = await hibernate_expired_sandboxes(sessions, backend=backend_fail, settings=settings)
        assert counts_fail["export_failed"] == 1
        assert counts_fail["recovered_hibernating"] == 0
        assert failing_inst.exported_calls == 1
        assert failing_inst.destroyed is False
        async with sessions() as db:
            refreshed = await db.get(SandboxLease, lease_id)
            assert refreshed is not None
            assert refreshed.state == SandboxLeaseState.ACTIVE
            assert refreshed.sandbox_id == "remote-sbx-1"
            assert refreshed.reclaim_token is None
            assert refreshed.reclaim_started_at is None

        # 2) 重新置为超时 HIBERNATING，但这次导出成功：必须先导出并校验快照再销毁实例，且结算后清空全部回收与资源标记
        async with sessions.begin() as db:
            row = await db.get(SandboxLease, lease_id)
            assert row is not None
            row.state = SandboxLeaseState.HIBERNATING
            row.reclaim_token = "crashed-worker-token-2"
            row.reclaim_started_at = stale_ts
            row.resource_marker = "marker-gen-3"

        tar_payload = _make_sample_tar("output/final.txt", b"sole-working-copy")
        ok_inst = _FakeRemoteInstance("remote-sbx-1", export_bytes=tar_payload, fail_export=False)
        backend_ok = _FakeRemoteBackend({"remote-sbx-1": ok_inst})
        counts_ok = await hibernate_expired_sandboxes(sessions, backend=backend_ok, settings=settings)
        assert counts_ok["recovered_hibernating"] == 1
        assert counts_ok["export_failed"] == 0
        assert ok_inst.exported_calls == 1
        assert ok_inst.destroyed is True
        async with sessions() as db:
            settled = await db.get(SandboxLease, lease_id)
            assert settled is not None
            assert settled.state == SandboxLeaseState.HIBERNATED
            assert settled.sandbox_id is None
            assert settled.snapshot_storage_key is not None
            assert settled.snapshot_sha256 is not None
            assert settled.workspace_version == 1
            assert settled.reclaim_token is None
            assert settled.reclaim_started_at is None
            assert settled.resource_marker is None
    finally:
        await engine.dispose()


@pytest.mark.slow
@pytest.mark.anyio
async def test_3_p1_02_stale_nonempty_local_volume_rejected_before_write_preserving_ledger(tmp_path: Path) -> None:
    """3-P1-02：节点 B 上存在非空但旧版本（v2）本地卷时，对照账本节点 A 的 v5 记录必须在首次写入前立即拒绝且不得改写账本。"""
    engine = create_test_sqlite_engine(tmp_path / "stage3-p1-02.db")
    sessions = async_sessionmaker(engine, expire_on_commit=False)
    ws_root = tmp_path / "workspaces"
    backend = _FakeLocalVolumeBackend(ws_root)
    settings = AppSettings(code_sandbox=CodeSandboxSettings(enabled=True))
    mgr = SandboxSessionManager(backend=backend, settings=settings)
    scope = SandboxScope(
        scope_key="session:sess-local-stale",
        owner_id=1,
        tenant_id=1,
        session_id="sess-local-stale",
        persistent=True,
    )
    try:
        # 准备节点 B 上残留的非空旧版本 v2 本地目录
        ws_dir = backend.resolve_workspace_host_dir(scope.scope_key)
        ws_dir.mkdir(parents=True, exist_ok=True)
        (ws_dir / "old_v2.txt").write_text("stale content from v2", encoding="utf-8")
        v2_manifest, _ = compute_workspace_manifest_sync(ws_dir)
        sync_workspace_meta_sync(ws_dir, version=2, node_id="node-B", manifest_sha256=v2_manifest)

        # DB 账本记录节点 A 已提交到 v5 且无远端快照
        async with sessions.begin() as db:
            db.add(Admin(id=1, username="s3-u2", password="x", role=UserRole.ADMIN))
            lease = SandboxLease(
                tenant_id=1,
                scope_key=scope.scope_key,
                owner_id=1,
                session_id="sess-local-stale",
                provider="bwrap",
                sandbox_id=None,
                state=SandboxLeaseState.HIBERNATED,
                workspace_version=5,
                workspace_node_id="node-A",
                workspace_manifest_sha256="sha-v5-committed-authoritative",
                snapshot_storage_key=None,
            )
            db.add(lease)
            await db.flush()
            lease_id = lease.id

        # 1) verify_persistent_volume_recoverable 必须拒绝非空旧卷（禁止 has_local_files 绕过）
        with pytest.raises(WorkspaceUnrecoverableError):
            await mgr.verify_persistent_volume_recoverable(sessions, scope)

        # 2) ensure_storage_lease 也绝不可用 max() 吞掉版本倒退或改写节点/摘要
        with pytest.raises(WorkspaceUnrecoverableError):
            await mgr.ensure_storage_lease(sessions, scope)

        # 3) DB 账本必须保持原样（v5 / node-A / sha-v5 未被污染）
        async with sessions() as db:
            intact = await db.get(SandboxLease, lease_id)
            assert intact is not None
            assert intact.workspace_version == 5
            assert intact.workspace_node_id == "node-A"
            assert intact.workspace_manifest_sha256 == "sha-v5-committed-authoritative"

        # 4) 同节点、同版本 v5 但磁盘内容被篡改（manifest 不匹配）也必须拒绝
        cur_node = current_sandbox_node_id()
        sync_workspace_meta_sync(ws_dir, version=5, node_id=cur_node, manifest_sha256=v2_manifest)
        async with sessions.begin() as db:
            row = await db.get(SandboxLease, lease_id)
            assert row is not None
            row.workspace_node_id = cur_node
        with pytest.raises(WorkspaceUnrecoverableError):
            await mgr.verify_persistent_volume_recoverable(sessions, scope)
    finally:
        await engine.dispose()


@pytest.mark.slow
@pytest.mark.anyio
async def test_3_p2_03_project_auto_archive_and_context_match_max_input_bytes(tmp_path: Path) -> None:
    """3-P2-03：项目自动归档遵守 max_input_bytes 预算，且模型可见共享文件清单与实际 /input 挂载集合严格一致。"""
    engine = create_test_sqlite_engine(tmp_path / "stage3-p2-03.db")
    sessions = async_sessionmaker(engine, expire_on_commit=False)
    prev_limit = get_project_max_input_bytes()
    limit_10m = 10 * 1024 * 1024
    register_project_plugins(max_input_bytes=limit_10m)
    try:
        async with sessions.begin() as db:
            db.add(Admin(id=1, username="s3-u3", password="x", role=UserRole.ADMIN))
            proj = Project(id="proj-budget-1", tenant_id=1, owner_id=1, name="预算一致性项目")
            db.add(proj)
            await db.flush()

            # 先归档 1 个 9 MiB 活跃项目文件
            art_9m = Artifact(
                id="art-9m",
                tenant_id=1,
                owner_id=1,
                filename="base_9m.bin",
                media_type="application/octet-stream",
                byte_size=9 * 1024 * 1024,
                sha256="a" * 64,
                storage_key="k-9m",
                source=ArtifactOrigin.UPLOAD,
                state=ArtifactState.READY,
                visibility=ArtifactVisibility.DELIVERABLE.value,
            )
            db.add(art_9m)
            await db.flush()
            await archive_artifact_to_project(
                db,
                project_id=proj.id,
                owner_id=1,
                artifact_id=art_9m.id,
                filename=art_9m.filename,
                media_type=art_9m.media_type,
                byte_size=art_9m.byte_size,
                source_type=WorkspaceFileSource.USER_UPLOAD,
                pin_retention=False,
                project_locked=True,
            )

            # 创建一轮运行，产出 1 个 2 MiB（超预算）与 1 个 512 KiB（预算内）READY 交付物
            run = await create_run(
                db,
                1,
                project_id=proj.id,
                agent_system_prompt="",
                agent_max_output_tokens=None,
                input_text="生成两个交付物",
            )
            art_2m = Artifact(
                id="art-2m",
                tenant_id=1,
                owner_id=1,
                run_id=run.id,
                filename="oversize_2m.bin",
                media_type="application/octet-stream",
                byte_size=2 * 1024 * 1024,
                sha256="b" * 64,
                storage_key="k-2m",
                source=ArtifactOrigin.GENERATED,
                state=ArtifactState.READY,
                visibility=ArtifactVisibility.DELIVERABLE.value,
            )
            art_512k = Artifact(
                id="art-512k",
                tenant_id=1,
                owner_id=1,
                run_id=run.id,
                filename="fit_512k.csv",
                media_type="text/csv",
                byte_size=512 * 1024,
                sha256="c" * 64,
                storage_key="k-512k",
                source=ArtifactOrigin.GENERATED,
                state=ArtifactState.READY,
                visibility=ArtifactVisibility.DELIVERABLE.value,
            )
            db.add_all([art_2m, art_512k])
            await db.flush()

            await _project_run_completion_hook(db, run, shanghai_now(naive=True))

            active_items = await load_active_project_file_items(db, proj.id, 1)
            active_names = {item.filename for item in active_items}
            assert active_names == {"base_9m.bin", "fit_512k.csv"}
            assert "oversize_2m.bin" not in active_names

            # 即使历史原因（或运维调低 max_input_bytes 后）项目库内已存在超额文件，模型上下文也绝不可谎称超额文件已挂载在 /input
            await archive_artifact_to_project(
                db,
                project_id=proj.id,
                owner_id=1,
                artifact_id=art_2m.id,
                filename=art_2m.filename,
                media_type=art_2m.media_type,
                byte_size=art_2m.byte_size,
                source_type=WorkspaceFileSource.AGENT_GENERATED,
                run_id=run.id,
                pin_retention=False,
                project_locked=True,
            )
            next_run = await create_run(
                db,
                1,
                project_id=proj.id,
                agent_system_prompt="",
                agent_max_output_tokens=None,
                input_text="下一轮读取项目文件",
            )
            next_run_id = next_run.id

        # 事务提交后对比 resolve_sandbox_input_artifacts（实际挂载）与 _project_run_context_provider（模型可见清单）
        async with sessions() as db:
            loaded_next_run = await db.get(type(next_run), next_run_id)
            assert loaded_next_run is not None
            mounted_artifacts = await resolve_sandbox_input_artifacts(sessions, loaded_next_run, max_input_bytes=limit_10m)
            mounted_names = {a.filename for _mount_name, a in mounted_artifacts}

            contributions = await _project_run_context_provider(db, loaded_next_run, catalog_model=None, resume=False)
            assert len(contributions) == 1
            docs_by_source = {doc.source: doc for doc in contributions[0].documents}
            mounted_doc = docs_by_source.get("project_files")
            unmounted_doc = docs_by_source.get("project_files_unmounted")
            assert mounted_doc is not None
            assert unmounted_doc is not None
            assert len(mounted_names) > 0
            assert len({"base_9m.bin", "fit_512k.csv", "oversize_2m.bin"} - mounted_names) > 0
            for fname in mounted_names:
                assert fname in mounted_doc.content
            for fname in {"base_9m.bin", "fit_512k.csv", "oversize_2m.bin"} - mounted_names:
                assert fname not in mounted_doc.content
                assert fname in unmounted_doc.content

        # R8 + Std-2：10 MiB 限额下带 3 MiB 必挂消息附件 + 9 MiB 项目文件 -> 实际挂载不含 9 MiB，模型上下文亦必须标记为未挂载
        async with sessions.begin() as db:
            proj2 = Project(id="proj-budget-r8", tenant_id=1, owner_id=1, name="R8必挂附件扣除项目")
            db.add(proj2)
            art_proj_9m = Artifact(
                id="art-r8-proj-9m",
                tenant_id=1,
                owner_id=1,
                filename="shared_9m.parquet",
                media_type="application/octet-stream",
                byte_size=9 * 1024 * 1024,
                sha256="d" * 64,
                storage_key="k-r8-9m",
                source=ArtifactOrigin.UPLOAD,
                state=ArtifactState.READY,
                visibility=ArtifactVisibility.DELIVERABLE.value,
            )
            art_att_3m = Artifact(
                id="art-r8-att-3m",
                tenant_id=1,
                owner_id=1,
                filename="user_upload_3m.csv",
                media_type="text/csv",
                byte_size=3 * 1024 * 1024,
                sha256="e" * 64,
                storage_key="k-r8-3m",
                source=ArtifactOrigin.UPLOAD,
                state=ArtifactState.READY,
                visibility=ArtifactVisibility.INTERNAL.value,
            )
            db.add_all([art_proj_9m, art_att_3m])
            await db.flush()
            await archive_artifact_to_project(
                db,
                project_id=proj2.id,
                owner_id=1,
                artifact_id=art_proj_9m.id,
                filename=art_proj_9m.filename,
                media_type=art_proj_9m.media_type,
                byte_size=art_proj_9m.byte_size,
                source_type=WorkspaceFileSource.USER_UPLOAD,
                pin_retention=False,
                project_locked=True,
            )
            r8_run = await create_run(
                db,
                1,
                project_id=proj2.id,
                agent_system_prompt="",
                agent_max_output_tokens=None,
                input_text="带 3MiB 必挂附件读取项目文件",
            )
            msg = await db.scalar(
                select(AgentRunMessage).where(
                    AgentRunMessage.run_id == r8_run.id,
                    AgentRunMessage.role == MessageRole.USER.value,
                )
            )
            assert msg is not None
            db.add(
                AgentMessageAttachment(
                    tenant_id=1,
                    message_id=msg.id,
                    artifact_id=art_att_3m.id,
                    position=0,
                    filename=art_att_3m.filename,
                    media_type=art_att_3m.media_type,
                    byte_size=art_att_3m.byte_size,
                )
            )
            r8_run_id = r8_run.id

        async with sessions() as db:
            loaded_r8 = await db.get(AgentRun, r8_run_id)
            assert loaded_r8 is not None
            r8_mounted = await resolve_sandbox_input_artifacts(sessions, loaded_r8, max_input_bytes=limit_10m)
            r8_mounted_names = {a.filename for _n, a in r8_mounted}
            assert r8_mounted_names == {"user_upload_3m.csv"}
            assert "shared_9m.parquet" not in r8_mounted_names

            r8_contribs = await _project_run_context_provider(db, loaded_r8, catalog_model=None, resume=False)
            assert len(r8_contribs) == 1
            r8_docs = {doc.source: doc for doc in r8_contribs[0].documents}
            assert "project_files" not in r8_docs
            assert "project_files_unmounted" in r8_docs
            assert "shared_9m.parquet" in r8_docs["project_files_unmounted"].content
    finally:
        set_project_max_input_bytes(prev_limit)
        await engine.dispose()


@pytest.mark.slow
@pytest.mark.anyio
async def test_r3_crash_after_destroy_preserves_wal_snapshot_and_late_cas_never_deletes(tmp_path: Path) -> None:
    """R3：_hibernate_single_lease 必须在 destroy() 前将已校验快照 WAL 落库；destroy() 后崩溃可由接管恢复最新文件，迟到 CAS 失利绝不可删除已落库快照。"""
    engine = create_test_sqlite_engine(tmp_path / "stage3-r3-wal.db")
    sessions = async_sessionmaker(engine, expire_on_commit=False)
    settings = AppSettings(
        artifact=ArtifactStorageSettings(),
        code_sandbox=CodeSandboxSettings(enabled=True, storage_dir=str(tmp_path / "sbx")),
    )
    try:
        stale_ts = shanghai_now(naive=True) - timedelta(seconds=600)
        async with sessions.begin() as db:
            db.add(Admin(id=1, username="s3-r3", password="x", role=UserRole.ADMIN))
            lease = SandboxLease(
                tenant_id=1,
                scope_key="session:sess-r3-crash",
                owner_id=1,
                session_id="sess-r3-crash",
                provider="opensandbox",
                sandbox_id="remote-r3-1",
                state=SandboxLeaseState.ACTIVE,
                provisioning_generation=4,
                snapshot_storage_key=None,
                workspace_version=0,
                last_active_at=stale_ts,
                idle_expires_at=stale_ts,
            )
            db.add(lease)
            await db.flush()
            lease_id = lease.id

        # 1) 在 destroy() 之后立刻注入进程崩溃异常（模拟 destroy 后、最终 DB 结算前 SIGKILL 宕机）
        tar_payload = _make_sample_tar("output/latest.txt", b"wal-protected-content")
        wal_seen_before_destroy: list[str | None] = []

        class _SimulatedProcessCrash(BaseException):
            pass

        class _CrashAfterDestroyInstance(_FakeRemoteInstance):
            async def destroy(self) -> None:
                async with sessions() as check_db:
                    row = await check_db.get(SandboxLease, lease_id)
                    wal_seen_before_destroy.append(row.snapshot_storage_key if row is not None else None)
                self.destroyed = True
                raise _SimulatedProcessCrash("simulated worker crash right after destroy()")

        crash_inst = _CrashAfterDestroyInstance("remote-r3-1", export_bytes=tar_payload)
        backend_crash = _FakeRemoteBackend({"remote-r3-1": crash_inst})
        with pytest.raises(_SimulatedProcessCrash, match="simulated worker crash"):
            await _hibernate_single_lease(
                sessions,
                lease_id=lease_id,
                backend=backend_crash,
                settings=settings,
            )
        assert crash_inst.destroyed is True
        # 关键断言：destroy() 执行前，已校验快照引用已经 WAL 写入 DB！
        assert len(wal_seen_before_destroy) == 1 and wal_seen_before_destroy[0] is not None
        persisted_key = wal_seen_before_destroy[0]

        # 2) 崩溃后远端容器已不存在，超时接管必须看到 WAL 快照并完整结算为可恢复 HIBERNATED（绝不可出现空 snapshot_storage_key）
        async with sessions.begin() as db:
            row = await db.get(SandboxLease, lease_id)
            assert row is not None
            row.reclaim_started_at = stale_ts

        empty_backend = _FakeRemoteBackend({})
        counts = await hibernate_expired_sandboxes(sessions, backend=empty_backend, settings=settings)
        assert counts["recovered_hibernating"] == 1
        async with sessions() as db:
            settled = await db.get(SandboxLease, lease_id)
            assert settled is not None
            assert settled.state == SandboxLeaseState.HIBERNATED
            assert settled.sandbox_id is None
            assert settled.snapshot_storage_key == persisted_key
            assert settled.workspace_version == 1
        # 对象存储中的 WAL 快照文件必须完好可读
        blob_bytes = await read_blob(
            persisted_key,
            max_bytes=1024 * 1024,
            namespace=SANDBOX_BLOB_NAMESPACE,
            settings=settings.artifact,
        )
        assert blob_bytes == tar_payload

        # 3) 迟到 Worker 在 destroy() 后失去最终结算 CAS（另一接管方已推进 reclaim_token）：绝不可删除已 WAL 落库的唯一快照！
        async with sessions.begin() as db:
            row = await db.get(SandboxLease, lease_id)
            assert row is not None
            row.state = SandboxLeaseState.ACTIVE
            row.sandbox_id = "remote-r3-2"
            row.provisioning_generation = 5
            row.last_active_at = stale_ts
            row.idle_expires_at = stale_ts

        tar_v2 = _make_sample_tar("output/v2.txt", b"v2-wal-must-survive-cas-loss")

        class _StealTokenOnDestroyInstance(_FakeRemoteInstance):
            async def destroy(self) -> None:
                self.destroyed = True
                # 模拟 destroy() 完成瞬间，另一接管方抢先换掉了 reclaim_token（导致本 Worker 最终结算 CAS 失利）
                async with sessions.begin() as hijack_db:
                    hijacked = await hijack_db.get(SandboxLease, lease_id)
                    assert hijacked is not None
                    hijacked.reclaim_token = "other-worker-took-over"

        steal_inst = _StealTokenOnDestroyInstance("remote-r3-2", export_bytes=tar_v2)
        outcome = await _hibernate_single_lease(
            sessions,
            lease_id=lease_id,
            backend=_FakeRemoteBackend({"remote-r3-2": steal_inst}),
            settings=settings,
        )
        assert outcome == "skipped"
        async with sessions() as db:
            row_after = await db.get(SandboxLease, lease_id)
            assert row_after is not None and row_after.snapshot_storage_key is not None
            surviving_key = row_after.snapshot_storage_key
        assert (
            await read_blob(
                surviving_key,
                max_bytes=1024 * 1024,
                namespace=SANDBOX_BLOB_NAMESPACE,
                settings=settings.artifact,
            )
            == tar_v2
        )
    finally:
        await engine.dispose()


@pytest.mark.anyio
async def test_r7_ensure_sandbox_stale_hibernating_busy_respects_deadline_without_hot_loop(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """R7：ensure_sandbox 遇到超时 HIBERNATING 返回 skipped_busy 时必须执行退避并受 wait_deadline 约束，绝不无界自旋热循环。"""
    engine = create_test_sqlite_engine(tmp_path / "stage3-r7.db")
    sessions = async_sessionmaker(engine, expire_on_commit=False)
    settings = AppSettings(
        artifact=ArtifactStorageSettings(),
        code_sandbox=CodeSandboxSettings(enabled=True, storage_dir=str(tmp_path / "sbx")),
    )
    try:
        stale_ts = shanghai_now(naive=True) - timedelta(seconds=600)
        async with sessions.begin() as db:
            db.add(Admin(id=1, username="s3-r7", password="x", role=UserRole.ADMIN))
            db.add(AgentSession(id="sess-r7-busy", owner_id=1, thread_id="th-r7-busy", title="R7 会话"))
            await db.flush()
            r7_run = await create_run(
                db,
                1,
                session_id="sess-r7-busy",
                thread_id="th-r7-busy",
                agent_system_prompt="",
                agent_max_output_tokens=None,
                input_text="R7 busy loop guard",
            )
            r7_scope = resolve_sandbox_scope(r7_run)
            db.add(
                SandboxLease(
                    tenant_id=1,
                    scope_key=r7_scope.scope_key,
                    owner_id=1,
                    session_id="sess-r7-busy",
                    provider="opensandbox",
                    sandbox_id="remote-r7",
                    state=SandboxLeaseState.HIBERNATING,
                    provisioning_generation=2,
                    reclaim_token="busy-worker-token",
                    reclaim_started_at=stale_ts,
                )
            )
            r7_run_id = r7_run.id

        async with sessions() as db:
            loaded_r7_run = await db.get(AgentRun, r7_run_id)
            assert loaded_r7_run is not None

        hib_calls = 0

        async def _always_busy(*_args: Any, **_kwargs: Any) -> str:
            nonlocal hib_calls
            hib_calls += 1
            return "skipped_busy"

        fake_clock = [100.0]
        sleep_calls: list[float] = []

        def _fake_monotonic() -> float:
            return fake_clock[0]

        async def _fake_sleep(delay: float) -> None:
            sleep_calls.append(float(delay))
            fake_clock[0] += float(delay) + 5.0

        monkeypatch.setattr(sandbox_sessions_mod, "_hibernate_single_lease", _always_busy)
        monkeypatch.setattr(sandbox_sessions_mod.time, "monotonic", _fake_monotonic)
        monkeypatch.setattr(sandbox_sessions_mod.asyncio, "sleep", _fake_sleep)

        mgr = SandboxSessionManager(backend=_FakeRemoteBackend({}), settings=settings)
        with pytest.raises(SandboxExecutionError, match="休眠接管"):
            await mgr.acquire_for_run(sessions, loaded_r7_run, hydrate=False)
        assert 1 <= hib_calls <= 10
        assert len(sleep_calls) >= 2
        assert all(0.0 < d <= 1.0 for d in sleep_calls)
        assert sleep_calls[-1] >= sleep_calls[0]
    finally:
        await engine.dispose()
