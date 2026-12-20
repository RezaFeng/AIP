# -*- coding: utf-8 -*-
"""Issue #44 验收测试：沙箱契约核验与保护最后有效工作区的安全重建。

覆盖全部 4 项验收条件：
1) 历史无契约租约（provisioned_contract_json=None）Fail-Closed 核验：
   旧实例实际 4C/4096MiB 而当前上限 2C/2048MiB，后端无法证明或证明超限时严禁按默认标准档推测放行，
   必须在缓存命中与跨 Worker 重连路径均判定 reusable=False、阻止越权执行并进入安全重建；
2) 缓存命中 / 跨 Worker 重连 / 禁网收紧 / Skill 挂载变更 / 立即撤权隔离，以及高配 heavy 档（4C/4096MiB）在授权上限内正常生效且零误重建；
3) 8 步安全重建故障矩阵：导出失败、归档损坏、导入失败、恢复后摘要失配、重建中断（CancelledError），
   均严禁销毁旧实例（保护最后有效工作区）、无空工作区伪成功，半成品新实例必须回收；
4) 成功安全重建：严格按序执行导出校验 -> 新实例创建 -> 导入 -> 逐文件 SHA-256 核验 -> DB CAS 激活 -> 安全销毁旧实例。
"""

from __future__ import annotations

import asyncio
from datetime import timedelta
from decimal import Decimal
import hashlib
from pathlib import Path
from typing import Any
from uuid import uuid4

import pytest
from sqlalchemy import select
from sqlalchemy.ext.asyncio import async_sessionmaker

from app.core.enums.agent import AgentWorkspaceMode
from app.core.enums.artifact import ArtifactOrigin, ArtifactState
from app.core.enums.model import ModelCapability
from app.core.enums.tool import BuiltinCapability, SandboxLeaseState
from app.core.settings import AppSettings, ArtifactStorageSettings, CodeSandboxSettings
from app.core.tenant import tenant_scope
from app.models.agent import AgentConfig
from app.models.artifact import Artifact
from app.models.auth import Admin
from app.models.base import shanghai_now
from app.models.provider import ModelCatalog, ProviderConnection
from app.models.run import AgentMessageAttachment, AgentRun, AgentRunMessage
from app.models.sandbox import SandboxLease
from app.models.session import AgentSession
from app.models.tenant import Tenant, TenantMember
from app.services.artifacts.blob import SANDBOX_BLOB_NAMESPACE, read_blob, write_bytes_blob
from app.services.runtime.attempts import claim_run
from app.services.runtime.lifecycle import create_run
from app.services.sandbox.compute import ComputeExecRequest, ComputeExecResult, ComputeInstanceStatus
from app.services.sandbox.lifecycle import (
    SandboxSessionManager,
    reconcile_orphan_sandboxes,
    register_sandbox_skill_mount_loader,
)
from app.services.sandbox.mounts import (
    BackendCapabilities,
    MountPlan,
    ProvisionedSandboxContract,
    ProvisioningIdentity,
    SandboxExecutionConstraints,
    SandboxSkillMount,
    WorkspaceUnrecoverableError,
    build_safe_tar_gz,
    extract_safe_tar_gz,
)
from app.services.sandbox.storage import WorkspacePathLockRegistry
from app.services.sandbox.workspace import SandboxWorkspaceBackend
from tests.support.sandbox import InMemoryWorkspaceStorage
from tests.support.v2 import create_test_sqlite_engine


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
        db.add(AgentSession(id="s-44", owner_id=1, thread_id="t-44", title="Issue44 Session", model_id=1, agent_id=1))


async def _seed_run(sessions: async_sessionmaker[Any], *, session_id: str = "s-44") -> AgentRun:
    async with sessions.begin() as db:
        run = await create_run(
            db,
            1,
            agent_id=1,
            session_id=session_id,
            thread_id="t-44",
            model_id=1,
            input_text="issue44 test",
            workspace_mode=AgentWorkspaceMode.SHARED.value,
            agent_config_version=1,
            agent_system_prompt="",
            agent_temperature=Decimal("1"),
            agent_max_output_tokens=None,
            agent_builtin_capabilities=[BuiltinCapability.CODE_EXECUTION.value],
        )
        return await claim_run(db, run.id, worker_id="w-44")


class _ConfigurableStorage(InMemoryWorkspaceStorage):
    """支持注入导出失败、损坏归档、导入失败、恢复后摘要篡改与事件轨迹记录的内存存储。"""

    def __init__(
        self,
        instance_id: str,
        events: list[str],
        *,
        initial_files: dict[str, bytes] | None = None,
        fail_export: bool = False,
        corrupt_export: bool = False,
        drop_export_paths: set[str] | None = None,
        fail_import: bool = False,
        corrupt_after_import: bool = False,
        extra_files_after_import: dict[str, bytes] | None = None,
        cancel_on_import: bool = False,
    ) -> None:
        super().__init__()
        if initial_files:
            self.files.update(initial_files)
        self.instance_id = instance_id
        self.events = events
        self.fail_export = fail_export
        self.corrupt_export = corrupt_export
        self.drop_export_paths: set[str] = set(drop_export_paths or ())
        self.fail_import = fail_import
        self.corrupt_after_import = corrupt_after_import
        self.extra_files_after_import: dict[str, bytes] = dict(extra_files_after_import or {})
        self.cancel_on_import = cancel_on_import
        self.read_calls: list[str] = []

    async def export_snapshot_tar_to_file(self, dest: Path) -> int:
        self.events.append(f"export:{self.instance_id}")
        if self.fail_export:
            raise RuntimeError("remote_export_timeout")
        if self.corrupt_export:
            corrupt = b"NOT-A-VALID-GZIP-TAR-ARCHIVE"
            await asyncio.to_thread(dest.write_bytes, corrupt)
            return len(corrupt)
        exported_files = {k: v for k, v in self.files.items() if k not in self.drop_export_paths}
        archive = build_safe_tar_gz(exported_files) if exported_files else b""
        await asyncio.to_thread(dest.write_bytes, archive)
        return len(archive)

    async def export_snapshot_tar(self) -> bytes:
        self.events.append(f"export:{self.instance_id}")
        if self.fail_export:
            raise RuntimeError("remote_export_timeout")
        if self.corrupt_export:
            return b"NOT-A-VALID-GZIP-TAR-ARCHIVE"
        exported_files = {k: v for k, v in self.files.items() if k not in self.drop_export_paths}
        return build_safe_tar_gz(exported_files) if exported_files else b""

    async def import_snapshot_tar_from_file(self, src: Path) -> None:
        self.events.append(f"import:{self.instance_id}")
        if self.cancel_on_import:
            raise asyncio.CancelledError("rebuild_cancelled_mid_import")
        if self.fail_import:
            raise OSError("remote_import_io_error")
        data = await asyncio.to_thread(src.read_bytes)
        if data:
            self.files.update(extract_safe_tar_gz(data))
            if self.corrupt_after_import:
                for k in list(self.files):
                    self.files[k] = b"CORRUPTED-AFTER-IMPORT"
            if self.extra_files_after_import:
                self.files.update(self.extra_files_after_import)

    async def import_snapshot_tar(self, archive: bytes) -> None:
        self.events.append(f"import:{self.instance_id}")
        if self.cancel_on_import:
            raise asyncio.CancelledError("rebuild_cancelled_mid_import")
        if self.fail_import:
            raise OSError("remote_import_io_error")
        if archive:
            self.files.update(extract_safe_tar_gz(archive))
            if self.corrupt_after_import:
                for k in list(self.files):
                    self.files[k] = b"CORRUPTED-AFTER-IMPORT"
            if self.extra_files_after_import:
                self.files.update(self.extra_files_after_import)

    async def read_bytes(
        self,
        rel_path: str,
        *,
        root: Any = "workspace",
        max_bytes: int | None = None,
    ) -> bytes:
        if root == "workspace":
            self.read_calls.append(rel_path)
            self.events.append(f"verify_read:{self.instance_id}:{rel_path}")
        return await super().read_bytes(rel_path, root=root, max_bytes=max_bytes)


class _TrackedInstance:
    def __init__(
        self,
        instance_id: str,
        *,
        cpus: float,
        memory_mib: int,
        network_deny: bool,
        workspace_readonly: bool = False,
        expose_runtime_specs: bool = True,
        skill_mount_hashes: tuple[tuple[str, str], ...] | None = None,
        storage: _ConfigurableStorage,
        events: list[str],
    ) -> None:
        self.instance_id = instance_id
        self.actual_cpus = cpus
        self.actual_memory_mib = memory_mib
        self.actual_network_deny = network_deny
        self.actual_workspace_readonly = workspace_readonly
        self.expose_runtime_specs = expose_runtime_specs
        self.skill_mount_hashes = skill_mount_hashes
        self.storage = storage
        self.events = events
        self.destroyed = False
        self.destroy_calls = 0
        self.exec_calls = 0
        self.client_released = 0

    async def execute(self, request: ComputeExecRequest) -> ComputeExecResult:
        del request
        self.exec_calls += 1
        self.events.append(f"execute:{self.instance_id}")
        return ComputeExecResult(0, f"ran-on-{self.instance_id}", "", False, False, 1)

    async def cancel(self, execution_id: str | None = None) -> bool:
        del execution_id
        return False

    async def inspect(self) -> ComputeInstanceStatus:
        return ComputeInstanceStatus(
            instance_id=self.instance_id,
            backend_name="opensandbox",
            state="stopped" if self.destroyed else "running",
            workspace_readonly=self.actual_workspace_readonly,
            network_deny=self.actual_network_deny,
            cpus=self.actual_cpus if self.expose_runtime_specs else None,
            memory_mib=self.actual_memory_mib if self.expose_runtime_specs else None,
            skill_mount_hashes=self.skill_mount_hashes if self.expose_runtime_specs else None,
        )

    async def destroy(self) -> None:
        self.destroyed = True
        self.destroy_calls += 1
        self.events.append(f"destroy:{self.instance_id}")


class _MockRebuildBackend:
    backend_name = "opensandbox"
    supports_background_commands = True
    supports_persistent_workspace_volumes = False

    def __init__(self, *, native_skill_mounts: bool = False) -> None:
        self._native_skill_mounts = native_skill_mounts
        self.events: list[str] = []
        self.instances: dict[str, _TrackedInstance] = {}
        self.provisioned: list[tuple[str, float, int, bool, tuple[tuple[str, str], ...]]] = []
        self.next_fail_import = False
        self.next_corrupt_after_import = False
        self.next_extra_files_after_import: dict[str, bytes] | None = None
        self.next_cancel_on_import = False
        self.fail_provision = False
        self.on_provision_hook: Any = None

    @property
    def supports_native_skill_mounts(self) -> bool:
        return self._native_skill_mounts

    @property
    def capabilities(self) -> BackendCapabilities:
        return BackendCapabilities(
            backend_name="opensandbox",
            supports_readonly_workspace=True,
            supports_readonly_input=True,
            supports_network_deny=True,
            supports_native_skill_mounts=self._native_skill_mounts,
            supports_persistent_workspace_volumes=False,
            supports_background_commands=True,
            supports_pid_isolation=True,
            supports_resource_limits=True,
        )

    def register_legacy_instance(
        self,
        instance_id: str,
        *,
        cpus: float,
        memory_mib: int,
        network_deny: bool = False,
        expose_runtime_specs: bool = False,
        initial_files: dict[str, bytes] | None = None,
        fail_export: bool = False,
        corrupt_export: bool = False,
    ) -> _TrackedInstance:
        store = _ConfigurableStorage(
            instance_id,
            self.events,
            initial_files=initial_files,
            fail_export=fail_export,
            corrupt_export=corrupt_export,
        )
        inst = _TrackedInstance(
            instance_id,
            cpus=cpus,
            memory_mib=memory_mib,
            network_deny=network_deny,
            expose_runtime_specs=expose_runtime_specs,
            storage=store,
            events=self.events,
        )
        self.instances[instance_id] = inst
        return inst

    async def provision(
        self,
        mount_plan: MountPlan,
        identity: ProvisioningIdentity | None = None,
        *,
        ttl_seconds: int = 1800,
    ) -> _TrackedInstance:
        del identity, ttl_seconds
        if callable(self.on_provision_hook):
            await self.on_provision_hook(mount_plan)
        if self.fail_provision:
            raise RuntimeError("backend_provision_unavailable")
        iid = f"sbx-new-{len(self.provisioned) + 1}"
        skills = tuple(sorted((f"skill_mount:{m.name}", m.content_hash) for m in mount_plan.skill_mounts))
        self.provisioned.append(
            (iid, float(mount_plan.resource_spec.cpus), int(mount_plan.resource_spec.memory_mib), bool(mount_plan.network_deny), skills)
        )
        self.events.append(f"provision:{iid}")
        store = _ConfigurableStorage(
            iid,
            self.events,
            fail_import=self.next_fail_import,
            corrupt_after_import=self.next_corrupt_after_import,
            extra_files_after_import=self.next_extra_files_after_import,
            cancel_on_import=self.next_cancel_on_import,
        )
        self.next_fail_import = False
        self.next_corrupt_after_import = False
        self.next_extra_files_after_import = None
        self.next_cancel_on_import = False
        inst = _TrackedInstance(
            iid,
            cpus=float(mount_plan.resource_spec.cpus),
            memory_mib=int(mount_plan.resource_spec.memory_mib),
            network_deny=bool(mount_plan.network_deny),
            workspace_readonly=bool(mount_plan.workspace_mount.read_only),
            expose_runtime_specs=True,
            skill_mount_hashes=skills,
            storage=store,
            events=self.events,
        )
        self.instances[iid] = inst
        return inst

    async def connect(
        self,
        instance_id: str,
        *,
        provisioned_contract: ProvisionedSandboxContract | None = None,
        mount_plan: MountPlan | None = None,
    ) -> _TrackedInstance | None:
        del provisioned_contract, mount_plan
        inst = self.instances.get(instance_id)
        if inst is None or inst.destroyed:
            return None
        return inst

    def open_workspace_storage(
        self,
        instance: _TrackedInstance,
        *,
        scope_key: str | None = None,
        lock_registry: WorkspacePathLockRegistry | None = None,
    ) -> _ConfigurableStorage:
        del scope_key, lock_registry
        return instance.storage

    async def release_instance_client(self, instance: _TrackedInstance) -> None:
        instance.client_released += 1

    async def aclose(self) -> None:
        return None


@pytest.mark.anyio
async def test_issue44_01_legacy_missing_contract_fail_closed_blocks_4c_4096m_under_2c_2048m_ceiling(
    tmp_path: Path,
) -> None:
    """验收 1：历史无契约租约（provisioned_contract_json=None）实际为 4C/4096MiB 而当前上限 2C/2048MiB，
    严禁按默认标准档推测放行；在跨 Worker 重连与缓存命中路径均必须 fail-closed 重建。
    """
    engine = create_test_sqlite_engine(tmp_path / "i44-01.db")
    sessions = async_sessionmaker(engine, expire_on_commit=False)
    tight_settings = AppSettings(
        code_sandbox=CodeSandboxSettings(
            backend="opensandbox",
            service_url="http://127.0.0.1:18090",
            cpus=2.0,
            memory_mib=2048,
            heavy_cpus=2.0,
            heavy_memory_mib=2048,
            enable_network_deny_policy=False,
        )
    )
    ws_files = {
        "report.md": b"# confidential-4c-data",
        "sub/metrics.csv": b"a,b\n1,2\n",
    }

    backend = _MockRebuildBackend()
    try:
        with tenant_scope(1):
            await _seed_base(sessions)
            run = await _seed_run(sessions)

            # 场景 1A：跨 Worker DB ACTIVE 重连，provisioned_contract_json=None，后端无法通过 inspect() 证明真实资源
            legacy_unproven = backend.register_legacy_instance(
                "sbx-legacy-unproven-4c",
                cpus=4.0,
                memory_mib=4096,
                network_deny=False,
                expose_runtime_specs=False,
                initial_files=ws_files,
            )
            async with sessions.begin() as db:
                db.add(
                    SandboxLease(
                        tenant_id=1,
                        scope_key="t1:u1:session:s-44",
                        owner_id=1,
                        session_id="s-44",
                        provider="opensandbox",
                        sandbox_id=legacy_unproven.instance_id,
                        state=SandboxLeaseState.ACTIVE,
                        provisioned_contract_json=None,
                    )
                )

            mgr_worker = SandboxSessionManager(backend=backend, settings=tight_settings, owns_backend=False)
            handle = await mgr_worker.acquire_for_run(sessions, run, tight_settings, hydrate=False)
            assert handle.compute.instance_id != legacy_unproven.instance_id
            assert legacy_unproven.exec_calls == 0
            assert legacy_unproven.destroyed is True
            assert backend.provisioned[-1][1] == 2.0
            assert backend.provisioned[-1][2] == 2048
            # 验证文件完整迁移且 DB 已固化新契约
            for rel, expected in ws_files.items():
                assert await handle.storage.read_bytes(rel, root="workspace") == expected
            async with sessions() as db:
                lease = await db.scalar(select(SandboxLease).where(SandboxLease.scope_key == "t1:u1:session:s-44"))
                assert lease is not None
                assert lease.state == SandboxLeaseState.ACTIVE
                assert lease.sandbox_id == handle.compute.instance_id
                assert lease.provisioned_contract_json is not None
                assert lease.provisioned_contract_json["cpus"] == 2.0
                assert lease.provisioned_contract_json["memory_mib"] == 2048

            # 场景 1B：后端 inspect() 明确证明旧无契约实例实际为 4C/4096MiB（超 2C/2048MiB 上限）-> 同样 fail-closed 重建
            legacy_proven_4c = backend.register_legacy_instance(
                "sbx-legacy-proven-4c",
                cpus=4.0,
                memory_mib=4096,
                network_deny=False,
                expose_runtime_specs=True,
                initial_files={"keep.txt": b"proven-4c-data"},
            )
            async with sessions.begin() as db:
                lease_row = await db.scalar(select(SandboxLease).where(SandboxLease.scope_key == "t1:u1:session:s-44"))
                assert lease_row is not None
                lease_row.sandbox_id = legacy_proven_4c.instance_id
                lease_row.provisioned_contract_json = None

            mgr_worker2 = SandboxSessionManager(backend=backend, settings=tight_settings, owns_backend=False)
            handle2 = await mgr_worker2.acquire_for_run(sessions, run, tight_settings, hydrate=False)
            assert handle2.compute.instance_id != legacy_proven_4c.instance_id
            assert legacy_proven_4c.exec_calls == 0
            assert legacy_proven_4c.destroyed is True
            assert await handle2.storage.read_bytes("keep.txt", root="workspace") == b"proven-4c-data"

            # 场景 1C：缓存命中路径（SandboxWorkspaceBackend 30s 缓存 + SandboxSessionManager._run_handles）无契约时也必须 fail-closed
            handle2.provisioned_contract = None
            handle2.compute.expose_runtime_specs = False  # type: ignore[attr-defined]
            async with sessions.begin() as db:
                lease_row = await db.scalar(select(SandboxLease).where(SandboxLease.scope_key == "t1:u1:session:s-44"))
                assert lease_row is not None
                lease_row.provisioned_contract_json = None
            old_cached_id = handle2.compute.instance_id

            ws_be = SandboxWorkspaceBackend(manager=mgr_worker2, sessions=sessions, run=run, settings=tight_settings)
            ws_be._cached_handle = handle2
            ws_be._cached_at = 10**12  # 强行在 30s 缓存窗口内
            ws_be._cached_skill_revision = mgr_worker2.run_skill_revision(run.id)

            res = await ws_be.run("echo ok", shell=True)
            assert res.exit_code == 0
            assert old_cached_id not in res.stdout
            assert backend.instances[old_cached_id].exec_calls == 0
            assert backend.instances[old_cached_id].destroyed is True
            await mgr_worker.aclose()
            await mgr_worker2.aclose()
    finally:
        await engine.dispose()


@pytest.mark.anyio
async def test_issue44_02_network_deny_skill_mounts_revocation_and_heavy_profile_normal_operation(
    tmp_path: Path,
    fake_s3: Any,
) -> None:
    """验收 2：禁网收紧、Skill 挂载变更、缓存/跨 Worker 撤权隔离，以及高配 heavy 档（4C/4096MiB）正常生效。"""
    engine = create_test_sqlite_engine(tmp_path / "i44-02.db")
    sessions = async_sessionmaker(engine, expire_on_commit=False)
    art_settings = ArtifactStorageSettings(s3_bucket="test-i44-heavy", s3_prefix="y-point/artifacts/")
    fake_s3.create_bucket(Bucket=art_settings.s3_bucket)
    heavy_settings = AppSettings(
        artifact=art_settings,
        code_sandbox=CodeSandboxSettings(
            backend="opensandbox",
            service_url="http://127.0.0.1:18090",
            cpus=2.0,
            memory_mib=2048,
            heavy_cpus=4.0,
            heavy_memory_mib=4096,
            heavy_input_threshold_bytes=32,
            enable_network_deny_policy=False,
        ),
    )

    skill_dir_v1 = tmp_path / "skill-v1"
    skill_dir_v2 = tmp_path / "skill-v2"
    skill_dir_v1.mkdir()
    skill_dir_v2.mkdir()
    active_skill_hash = {"val": "hash-v1"}

    async def _skill_loader(_sess: Any, _run_id: str, _owner_id: int, _settings: AppSettings) -> list[SandboxSkillMount]:
        d = skill_dir_v1 if active_skill_hash["val"] == "hash-v1" else skill_dir_v2
        return [SandboxSkillMount(name="analytics", content_hash=active_skill_hash["val"], host_dir=d, volume_sub_path="a")]

    import app.services.sandbox.lifecycle as lifecycle_mod

    prev_loader = lifecycle_mod._SANDBOX_SKILL_MOUNT_LOADER.capture()
    register_sandbox_skill_mount_loader(_skill_loader)

    backend = _MockRebuildBackend(native_skill_mounts=True)
    mgr1 = SandboxSessionManager(backend=backend, settings=heavy_settings, owns_backend=False)
    mgr2 = SandboxSessionManager(backend=backend, settings=heavy_settings, owns_backend=False)
    try:
        with tenant_scope(1):
            await _seed_base(sessions)
            run = await _seed_run(sessions)

            # 注入大输入产物触发 heavy 档（4C/4096MiB）
            big_blob = b"H" * 128
            big_key = uuid4().hex
            await write_bytes_blob(big_key, big_blob, settings=art_settings)
            async with sessions.begin() as db:
                db.add(
                    Artifact(
                        id="art-i44-heavy",
                        owner_id=1,
                        filename="big.bin",
                        media_type="application/octet-stream",
                        byte_size=len(big_blob),
                        sha256=hashlib.sha256(big_blob).hexdigest(),
                        storage_key=big_key,
                        source=ArtifactOrigin.UPLOAD,
                        state=ArtifactState.READY,
                        status=1,
                        is_deleted=0,
                    )
                )
                msg = await db.scalar(select(AgentRunMessage).where(AgentRunMessage.run_id == run.id, AgentRunMessage.role == "user"))
                assert msg is not None
                db.add(
                    AgentMessageAttachment(
                        message_id=msg.id,
                        artifact_id="art-i44-heavy",
                        position=0,
                        filename="big.bin",
                        media_type="application/octet-stream",
                        byte_size=len(big_blob),
                    )
                )

            # 1) 高配 heavy 档正常生效（4.0 CPU / 4096 MiB），缓存命中与跨 Worker 重连均直接复用、零误重建
            h1 = await mgr1.acquire_for_run(sessions, run, heavy_settings, hydrate=True)
            assert backend.provisioned[-1][1] == 4.0
            assert backend.provisioned[-1][2] == 4096
            await h1.storage.write_bytes("model.bin", b"heavy-weights")

            h1_again = await mgr1.acquire_for_run(sessions, run, heavy_settings, hydrate=True)
            assert h1_again.compute.instance_id == h1.compute.instance_id
            h_cross = await mgr2.acquire_for_run(sessions, run, heavy_settings, hydrate=True)
            assert h_cross.compute.instance_id == h1.compute.instance_id
            assert len(backend.provisioned) == 1

            # 2) Skill 挂载变更 -> 触发安全重建并保留工作区文件
            active_skill_hash["val"] = "hash-v2"
            h_skill = await mgr2.acquire_for_run(sessions, run, heavy_settings, hydrate=True)
            assert h_skill.compute.instance_id != h1.compute.instance_id
            assert backend.instances[h1.compute.instance_id].destroyed is True
            assert await h_skill.storage.read_bytes("model.bin", root="workspace") == b"heavy-weights"

            # 3) 实时收紧禁网 + CPU/内存上限 -> 撤权隔离并安全重建，旧实例不再接受 execute
            ws_be = SandboxWorkspaceBackend(manager=mgr2, sessions=sessions, run=run, settings=heavy_settings)
            old_before_tighten = h_skill.compute.instance_id
            tight_constraints = SandboxExecutionConstraints(
                network_enabled=False,
                max_cpu_cores=2.0,
                max_memory_mb=2048,
            )
            h_tight = await ws_be._acquire_handle(extra_constraints=tight_constraints)
            assert h_tight.compute.instance_id != old_before_tighten
            assert backend.instances[old_before_tighten].exec_calls == 0
            assert backend.instances[old_before_tighten].destroyed is True
            assert (await h_tight.compute.inspect()).network_deny is True
            assert backend.provisioned[-1][1] <= 2.0
            assert backend.provisioned[-1][2] <= 2048
            assert await h_tight.storage.read_bytes("model.bin", root="workspace") == b"heavy-weights"
    finally:
        lifecycle_mod._SANDBOX_SKILL_MOUNT_LOADER.restore(prev_loader)
        await mgr1.aclose()
        await mgr2.aclose()
        await engine.dispose()


@pytest.mark.anyio
async def test_issue44_03_safe_rebuild_never_destroys_old_instance_on_export_corrupt_import_mismatch_or_cancel(
    tmp_path: Path,
    fake_s3: Any,
) -> None:
    """验收 3：导出失败、归档损坏、导入失败、恢复摘要失配、重建中断均严禁销毁旧实例，且无空工作区伪成功。"""
    art_settings = ArtifactStorageSettings(s3_bucket="test-i44-fail", s3_prefix="y-point/artifacts/")
    fake_s3.create_bucket(Bucket=art_settings.s3_bucket)
    high_settings = AppSettings(
        artifact=art_settings,
        code_sandbox=CodeSandboxSettings(
            backend="opensandbox",
            service_url="http://127.0.0.1:18090",
            cpus=4.0,
            memory_mib=4096,
            heavy_cpus=4.0,
            heavy_memory_mib=4096,
            enable_network_deny_policy=False,
        ),
    )
    tight_settings = AppSettings(
        artifact=art_settings,
        code_sandbox=CodeSandboxSettings(
            backend="opensandbox",
            service_url="http://127.0.0.1:18090",
            cpus=2.0,
            memory_mib=2048,
            heavy_cpus=2.0,
            heavy_memory_mib=2048,
            enable_network_deny_policy=False,
        ),
    )

    # --- 3A：缓存重建导出失败 -> 立即撤权摘除缓存，严禁调用 old_compute.destroy() ---
    eng_a = create_test_sqlite_engine(tmp_path / "i44-3a.db")
    sess_a = async_sessionmaker(eng_a, expire_on_commit=False)
    be_a = _MockRebuildBackend()
    mgr_a = SandboxSessionManager(backend=be_a, settings=high_settings, owns_backend=False)
    try:
        with tenant_scope(1):
            await _seed_base(sess_a)
            run_a = await _seed_run(sess_a)
            h_old = await mgr_a.acquire_for_run(sess_a, run_a, high_settings, hydrate=False)
            await h_old.storage.write_bytes("sole_copy.txt", b"do-not-lose-me")
            old_inst = be_a.instances[h_old.compute.instance_id]
            old_inst.storage.fail_export = True

            with pytest.raises(WorkspaceUnrecoverableError, match="已保留原实例"):
                await mgr_a.acquire_for_run(sess_a, run_a, tight_settings, hydrate=False)

            # 1) 旧实例立即从可用缓存摘除（撤权） 2) 严禁销毁旧实例 3) 未创建空新实例
            assert not mgr_a.has_active_run(run_a.id)
            assert old_inst.destroyed is False
            assert old_inst.destroy_calls == 0
            assert len(be_a.provisioned) == 1
            assert old_inst.storage.files["sole_copy.txt"] == b"do-not-lose-me"

            # --- 3B：重连重建导出归档损坏 -> 同样严禁调用 old_compute.destroy() ---
            old_inst.storage.fail_export = False
            old_inst.storage.corrupt_export = True
            with pytest.raises(WorkspaceUnrecoverableError, match="已保留原实例"):
                await mgr_a.acquire_for_run(sess_a, run_a, tight_settings, hydrate=False)

            assert old_inst.destroyed is False
            assert old_inst.destroy_calls == 0
            assert len(be_a.provisioned) == 1
            assert old_inst.client_released >= 1

            # --- 3C：导入失败 -> 仅销毁半成品新实例，保留旧实例且保留快照可供后续恢复 ---
            old_inst.storage.corrupt_export = False
            be_a.next_fail_import = True
            with pytest.raises(WorkspaceUnrecoverableError, match="拒绝激活空工作区"):
                await mgr_a.acquire_for_run(sess_a, run_a, tight_settings, hydrate=False)

            assert len(be_a.provisioned) == 2
            failed_new = be_a.instances[be_a.provisioned[1][0]]
            assert failed_new.destroyed is True
            assert old_inst.destroyed is False
            assert not mgr_a.has_active_run(run_a.id)
            async with sess_a() as db:
                lease_c = await db.scalar(select(SandboxLease).where(SandboxLease.scope_key == "t1:u1:session:s-44"))
                assert lease_c is not None
                assert lease_c.state == SandboxLeaseState.HIBERNATED
                assert lease_c.snapshot_storage_key is not None

            # 后续重试从已保存快照无缝恢复全部数据到新契约实例
            h_recovered = await mgr_a.acquire_for_run(sess_a, run_a, tight_settings, hydrate=False)
            assert await h_recovered.storage.read_bytes("sole_copy.txt", root="workspace") == b"do-not-lose-me"
    finally:
        await mgr_a.aclose()
        await eng_a.dispose()

    # --- 3D：恢复后文件摘要不一致 & 重建中断（CancelledError）---
    eng_d = create_test_sqlite_engine(tmp_path / "i44-3d.db")
    sess_d = async_sessionmaker(eng_d, expire_on_commit=False)
    be_d = _MockRebuildBackend()
    mgr_d = SandboxSessionManager(backend=be_d, settings=high_settings, owns_backend=False)
    try:
        with tenant_scope(1):
            await _seed_base(sess_d)
            run_d = await _seed_run(sess_d)
            h_old_d = await mgr_d.acquire_for_run(sess_d, run_d, high_settings, hydrate=False)
            await h_old_d.storage.write_bytes("critical.json", b'{"ok":true}')
            old_d = be_d.instances[h_old_d.compute.instance_id]

            # 恢复后摘要失配 -> 销毁半成品新实例，绝不销毁旧实例
            be_d.next_corrupt_after_import = True
            with pytest.raises(WorkspaceUnrecoverableError, match="摘要不一致"):
                await mgr_d.acquire_for_run(sess_d, run_d, tight_settings, hydrate=False)
            bad_digest_new = be_d.instances[be_d.provisioned[1][0]]
            assert bad_digest_new.destroyed is True
            assert old_d.destroyed is False

            # 重新模拟 ACTIVE 态被重建中断（CancelledError）-> 仅销毁半成品新实例，旧实例保留
            async with sess_d.begin() as db:
                row = await db.scalar(select(SandboxLease).where(SandboxLease.scope_key == "t1:u1:session:s-44"))
                assert row is not None
                row.state = SandboxLeaseState.ACTIVE
                row.sandbox_id = old_d.instance_id
                row.provisioned_contract_json = {
                    "tenant_id": 1,
                    "owner_id": 1,
                    "scope_key": "t1:u1:session:s-44",
                    "workspace_readonly": False,
                    "network_deny": False,
                    "cpus": 4.0,
                    "memory_mib": 4096,
                    "skill_mount_hashes": {},
                }
            be_d.next_cancel_on_import = True
            with pytest.raises(asyncio.CancelledError):
                await mgr_d.acquire_for_run(sess_d, run_d, tight_settings, hydrate=False)
            cancelled_new = be_d.instances[be_d.provisioned[2][0]]
            assert cancelled_new.destroyed is True
            assert old_d.destroyed is False
    finally:
        await mgr_d.aclose()
        await eng_d.dispose()


@pytest.mark.anyio
async def test_issue44_04_successful_safe_rebuild_verifies_digests_and_destroys_old_only_after_activation(
    tmp_path: Path,
) -> None:
    """验收 4：成功安全重建严格保证 导出校验 -> 创建新实例 -> 导入 -> 逐文件摘要核验 -> 激活 -> 销毁旧实例 的先后顺序。"""
    engine = create_test_sqlite_engine(tmp_path / "i44-04.db")
    sessions = async_sessionmaker(engine, expire_on_commit=False)
    high_settings = AppSettings(
        code_sandbox=CodeSandboxSettings(
            backend="opensandbox",
            service_url="http://127.0.0.1:18090",
            cpus=4.0,
            memory_mib=4096,
            heavy_cpus=4.0,
            heavy_memory_mib=4096,
            enable_network_deny_policy=False,
        )
    )
    tight_settings = AppSettings(
        code_sandbox=CodeSandboxSettings(
            backend="opensandbox",
            service_url="http://127.0.0.1:18090",
            cpus=2.0,
            memory_mib=2048,
            heavy_cpus=2.0,
            heavy_memory_mib=2048,
            enable_network_deny_policy=True,
        )
    )
    be = _MockRebuildBackend()
    mgr = SandboxSessionManager(backend=be, settings=high_settings, owns_backend=False)
    try:
        with tenant_scope(1):
            await _seed_base(sessions)
            run = await _seed_run(sessions)
            h_old = await mgr.acquire_for_run(sessions, run, high_settings, hydrate=False)
            expected_files = {
                "output/summary.md": b"summary-bytes-sha256",
                "nested/dir/table.csv": b"col1,col2\n10,20\n",
            }
            for rel, payload in expected_files.items():
                await h_old.storage.write_bytes(rel, payload)

            old_id = h_old.compute.instance_id
            be.events.clear()

            # 触发安全重建（4C/4096MiB 无禁网 -> 2C/2048MiB 禁网）
            h_new = await mgr.acquire_for_run(sessions, run, tight_settings, hydrate=False)
            new_id = h_new.compute.instance_id
            assert new_id != old_id

            # 验证严格先后顺序：export(old) < provision(new) < import(new) < verify_read(new) < destroy(old)
            idx_export = be.events.index(f"export:{old_id}")
            idx_prov = be.events.index(f"provision:{new_id}")
            idx_import = be.events.index(f"import:{new_id}")
            verify_indices = [i for i, e in enumerate(be.events) if e.startswith(f"verify_read:{new_id}:")]
            idx_destroy_old = be.events.index(f"destroy:{old_id}")

            assert idx_export < idx_prov < idx_import
            assert len(verify_indices) == len(expected_files)
            assert idx_import < min(verify_indices)
            assert max(verify_indices) < idx_destroy_old

            # 验证新实例文件摘要完全一致、旧实例已清理、DB 租约已固化新契约
            assert be.instances[old_id].destroyed is True
            assert be.instances[new_id].destroyed is False
            for rel, expected in expected_files.items():
                actual = await h_new.storage.read_bytes(rel, root="workspace")
                assert hashlib.sha256(actual).hexdigest() == hashlib.sha256(expected).hexdigest()
            async with sessions() as db:
                lease = await db.scalar(select(SandboxLease).where(SandboxLease.scope_key == "t1:u1:session:s-44"))
                assert lease is not None
                assert lease.state == SandboxLeaseState.ACTIVE
                assert lease.sandbox_id == new_id
                assert lease.provisioned_contract_json is not None
                assert lease.provisioned_contract_json["cpus"] == 2.0
                assert lease.provisioned_contract_json["memory_mib"] == 2048
                assert lease.provisioned_contract_json["network_deny"] is True
                # 激活成功后临时暂存重建快照必须自动清理
                assert lease.snapshot_storage_key is None
    finally:
        await mgr.aclose()
        await engine.dispose()


@pytest.mark.anyio
async def test_issue44_05_partial_valid_tar_missing_nested_file_and_extra_file_on_dst_fail_closed(
    tmp_path: Path,
) -> None:
    """回归测试 (a)：三方独立清单 M_src == M_arc == M_dst 拦截合法但漏文件的 tar（如缺 nested/dir/table.csv）以及目标多余文件。"""
    engine = create_test_sqlite_engine(tmp_path / "i44-05.db")
    sessions = async_sessionmaker(engine, expire_on_commit=False)
    high_settings = AppSettings(
        code_sandbox=CodeSandboxSettings(
            backend="opensandbox",
            service_url="http://127.0.0.1:18090",
            cpus=4.0,
            memory_mib=4096,
            heavy_cpus=4.0,
            heavy_memory_mib=4096,
            enable_network_deny_policy=False,
        )
    )
    tight_settings = AppSettings(
        code_sandbox=CodeSandboxSettings(
            backend="opensandbox",
            service_url="http://127.0.0.1:18090",
            cpus=2.0,
            memory_mib=2048,
            heavy_cpus=2.0,
            heavy_memory_mib=2048,
            enable_network_deny_policy=True,
        )
    )
    be = _MockRebuildBackend()
    mgr = SandboxSessionManager(backend=be, settings=high_settings, owns_backend=False)
    try:
        with tenant_scope(1):
            await _seed_base(sessions)
            run = await _seed_run(sessions)
            h_old = await mgr.acquire_for_run(sessions, run, high_settings, hydrate=False)
            await h_old.storage.write_bytes("output/summary.md", b"summary-content")
            await h_old.storage.write_bytes("nested/dir/table.csv", b"k,v\n1,2\n")
            old_inst = be.instances[h_old.compute.instance_id]

            # 1) 导出返回格式完全合法的 gzip tar，但漏掉 nested/dir/table.csv（仅包含 output/summary.md）
            old_inst.storage.drop_export_paths = {"nested/dir/table.csv"}
            with pytest.raises(WorkspaceUnrecoverableError, match="nested/dir/table.csv"):
                await mgr.acquire_for_run(sessions, run, tight_settings, hydrate=False)

            # 严禁销毁原实例、严禁新建实例、严禁修改 SandboxLease
            assert old_inst.destroyed is False
            assert old_inst.destroy_calls == 0
            assert len(be.provisioned) == 1
            async with sessions() as db:
                lease = await db.scalar(select(SandboxLease).where(SandboxLease.scope_key == "t1:u1:session:s-44"))
                assert lease is not None
                assert lease.state == SandboxLeaseState.ACTIVE
                assert lease.sandbox_id == old_inst.instance_id
                assert lease.snapshot_storage_key is None

            # 2) list_entries 返回空列表但 export_snapshot_tar 返回非空归档 -> 无法独立核验 M_src == M_arc，必须 fail-closed 保留原实例
            old_inst.storage.drop_export_paths = set()
            orig_list_entries = old_inst.storage.list_entries

            async def _empty_list_entries(root: Any = "workspace") -> list[Any]:
                del root
                return []

            old_inst.storage.list_entries = _empty_list_entries  # type: ignore[method-assign]
            with pytest.raises(WorkspaceUnrecoverableError, match="已保留原实例"):
                await mgr.acquire_for_run(sessions, run, tight_settings, hydrate=False)
            old_inst.storage.list_entries = orig_list_entries  # type: ignore[method-assign]

            assert old_inst.destroyed is False
            assert old_inst.destroy_calls == 0
            assert len(be.provisioned) == 1

            # 3) 导入新实例后出现意外多余文件 -> M_dst != M_src 立即中止、销毁半成品新实例且保留原实例
            be.next_extra_files_after_import = {"unexpected/rogue.txt": b"extra-junk"}
            with pytest.raises(WorkspaceUnrecoverableError, match="多余"):
                await mgr.acquire_for_run(sessions, run, tight_settings, hydrate=False)

            assert len(be.provisioned) == 2
            bad_extra_new = be.instances[be.provisioned[1][0]]
            assert bad_extra_new.destroyed is True
            assert old_inst.destroyed is False
    finally:
        await mgr.aclose()
        await engine.dispose()


@pytest.mark.anyio
async def test_issue44_06_sigkill_after_reserve_provisioning_lease_retains_verified_2file_snapshot(
    tmp_path: Path,
    fake_s3: Any,
) -> None:
    """回归测试 (b)：_reserve_provisioning_lease 提交后立即崩溃（模拟 SIGKILL），DB 已原子落盘含完整 2 文件的校验快照且零丢失恢复。"""
    engine = create_test_sqlite_engine(tmp_path / "i44-06.db")
    sessions = async_sessionmaker(engine, expire_on_commit=False)
    art_settings = ArtifactStorageSettings(s3_bucket="test-i44-sigkill", s3_prefix="y-point/artifacts/")
    fake_s3.create_bucket(Bucket=art_settings.s3_bucket)
    high_settings = AppSettings(
        artifact=art_settings,
        code_sandbox=CodeSandboxSettings(
            backend="opensandbox",
            service_url="http://127.0.0.1:18090",
            cpus=4.0,
            memory_mib=4096,
            heavy_cpus=4.0,
            heavy_memory_mib=4096,
            enable_network_deny_policy=False,
        ),
    )
    tight_settings = AppSettings(
        artifact=art_settings,
        code_sandbox=CodeSandboxSettings(
            backend="opensandbox",
            service_url="http://127.0.0.1:18090",
            cpus=2.0,
            memory_mib=2048,
            heavy_cpus=2.0,
            heavy_memory_mib=2048,
            enable_network_deny_policy=True,
        ),
    )
    expected_files = {
        "output/summary.md": b"summary-sigkill-durable",
        "nested/dir/table.csv": b"col1,col2\n42,99\n",
    }
    be = _MockRebuildBackend()
    mgr = SandboxSessionManager(backend=be, settings=high_settings, owns_backend=False)
    try:
        with tenant_scope(1):
            await _seed_base(sessions)
            run = await _seed_run(sessions)
            h_old = await mgr.acquire_for_run(sessions, run, high_settings, hydrate=False)
            for rel, payload in expected_files.items():
                await h_old.storage.write_bytes(rel, payload)
            old_inst = be.instances[h_old.compute.instance_id]

            observed_during_provisioning: dict[str, Any] = {}

            async def _inspect_right_after_reserve(_mount_plan: MountPlan) -> None:
                # 此回调在 _reserve_provisioning_lease 已提交、provision 尚未执行且无任何 rollback 运行前触发（等价 SIGKILL 瞬间快照）
                async with sessions() as db:
                    lease_snap = await db.scalar(
                        select(SandboxLease).where(SandboxLease.scope_key == "t1:u1:session:s-44")
                    )
                    assert lease_snap is not None
                    observed_during_provisioning["state"] = lease_snap.state
                    observed_during_provisioning["sandbox_id"] = lease_snap.sandbox_id
                    observed_during_provisioning["snapshot_storage_key"] = lease_snap.snapshot_storage_key
                    observed_during_provisioning["snapshot_sha256"] = lease_snap.snapshot_sha256
                    observed_during_provisioning["snapshot_bytes"] = lease_snap.snapshot_bytes
                raise RuntimeError("simulated_sigkill_after_reserve")

            be.on_provision_hook = _inspect_right_after_reserve
            with pytest.raises(RuntimeError, match="simulated_sigkill_after_reserve"):
                await mgr.acquire_for_run(sessions, run, tight_settings, hydrate=False)

            # 1) 验证 _reserve_provisioning_lease 刚提交那一刻（尚未进入 rollback）DB 就已经持久保存完整 2 文件校验快照
            assert observed_during_provisioning["state"] == SandboxLeaseState.PROVISIONING
            assert observed_during_provisioning["sandbox_id"] is None
            snap_key = observed_during_provisioning["snapshot_storage_key"]
            snap_sha = observed_during_provisioning["snapshot_sha256"]
            snap_bytes_len = observed_during_provisioning["snapshot_bytes"]
            assert isinstance(snap_key, str) and snap_key
            assert isinstance(snap_sha, str) and len(snap_sha) == 64
            assert snap_bytes_len > 0

            raw_archive = await read_blob(
                snap_key,
                expected_sha256=snap_sha,
                expected_size=snap_bytes_len,
                max_bytes=10 * 1024 * 1024,
                namespace=SANDBOX_BLOB_NAMESPACE,
                settings=art_settings,
            )
            extracted = extract_safe_tar_gz(raw_archive)
            assert extracted == expected_files
            assert old_inst.destroyed is False

            # 2) 模拟真实 SIGKILL（无 rollback，租约滞留在超时 PROVISIONING）-> 经对账 GC 恢复为 HIBERNATED 后新 Worker 零丢失接管
            be.on_provision_hook = None
            async with sessions.begin() as db:
                lease_row = await db.scalar(
                    select(SandboxLease).where(SandboxLease.scope_key == "t1:u1:session:s-44")
                )
                assert lease_row is not None
                lease_row.state = SandboxLeaseState.PROVISIONING
                lease_row.sandbox_id = None
                lease_row.provisioning_started_at = shanghai_now(naive=True) - timedelta(seconds=600)
                lease_row.snapshot_storage_key = snap_key
                lease_row.snapshot_sha256 = snap_sha
                lease_row.snapshot_bytes = snap_bytes_len

            gc_counts = await reconcile_orphan_sandboxes(sessions, backend=be, settings=tight_settings)
            assert gc_counts["stale_provisioning_recovered"] == 1
            async with sessions() as db:
                recovered_lease = await db.scalar(
                    select(SandboxLease).where(SandboxLease.scope_key == "t1:u1:session:s-44")
                )
                assert recovered_lease is not None
                assert recovered_lease.state == SandboxLeaseState.HIBERNATED
                assert recovered_lease.snapshot_storage_key == snap_key

            mgr_next = SandboxSessionManager(backend=be, settings=tight_settings, owns_backend=False)
            try:
                h_recovered = await mgr_next.acquire_for_run(sessions, run, tight_settings, hydrate=False)
                for rel, expected in expected_files.items():
                    assert await h_recovered.storage.read_bytes(rel, root="workspace") == expected
            finally:
                await mgr_next.aclose()
    finally:
        await mgr.aclose()
        await engine.dispose()
