# -*- coding: utf-8 -*-
"""回归验证：无共享持久卷活跃容器合并的崩溃一致性与单事务原子提交（#42）。"""

import hashlib
from pathlib import Path
from typing import Any
from uuid import uuid4

import pytest
from sqlalchemy import select
from sqlalchemy.ext.asyncio import async_sessionmaker

from app.core.enums.agent import AgentWorkspaceMode
from app.core.enums.artifact import ArtifactOrigin, ArtifactState, ArtifactVisibility
from app.core.enums.run import RunState
from app.core.settings import AppSettings, ArtifactStorageSettings, CodeSandboxSettings
from app.core.tenant import tenant_scope
from app.models.agent import AgentConfig
from app.models.artifact import Artifact
from app.models.auth import Admin
from app.models.run import AgentRun
from app.models.sandbox import SandboxLease, WorkspaceMergeIntent
from app.models.session import AgentSession
from app.services.artifacts.blob import write_bytes_blob
from app.services.runtime.attempts import claim_run
from app.services.runtime.lifecycle import create_run
from app.services.sandbox.compute import ComputeExecRequest, ComputeExecResult, ComputeInstanceStatus
from app.services.sandbox.lifecycle import SandboxSessionManager
from app.services.sandbox.mounts import BackendCapabilities, MountPlan, ProvisioningIdentity
from app.services.sandbox.workspace import (
    SandboxWorkspaceBackend,
    commit_isolated_run_deliverables_to_parent,
    ensure_workspace_merge_intent_in_tx,
)
from tests.support.sandbox import InMemorySandboxFiles
from tests.support.v2 import create_test_sqlite_engine


class _NoVolCompute:
    def __init__(self, iid: str, store: InMemorySandboxFiles) -> None:
        self.instance_id = iid
        self.store = store
        self.destroyed = False

    async def execute(self, request: ComputeExecRequest) -> ComputeExecResult:
        del request
        return ComputeExecResult(0, "", "", False, False, 1)

    async def cancel(self, execution_id: str | None = None) -> bool:
        del execution_id
        return False

    async def inspect(self) -> ComputeInstanceStatus:
        return ComputeInstanceStatus(
            self.instance_id,
            "opensandbox",
            "stopped" if self.destroyed else "running",
            False,
            False,
        )

    async def destroy(self) -> None:
        self.destroyed = True


class _NoVolBackend:
    backend_name = "opensandbox"
    supports_background_commands = True
    supports_native_skill_mounts = False
    supports_persistent_workspace_volumes = False

    def __init__(self) -> None:
        self.provision_calls = 0
        self.instances: dict[str, _NoVolCompute] = {}

    @property
    def capabilities(self) -> BackendCapabilities:
        return BackendCapabilities(
            backend_name="opensandbox",
            supports_readonly_workspace=True,
            supports_readonly_input=True,
            supports_network_deny=True,
            supports_native_skill_mounts=False,
            supports_persistent_workspace_volumes=False,
            supports_background_commands=True,
            supports_pid_isolation=True,
            supports_resource_limits=True,
        )

    def resolve_workspace_host_dir(self, scope_key: str) -> Path | None:
        del scope_key
        return None

    async def provision(
        self,
        mount_plan: MountPlan,
        identity: ProvisioningIdentity | None = None,
        *,
        ttl_seconds: int = 1800,
    ) -> _NoVolCompute:
        del mount_plan, identity, ttl_seconds
        self.provision_calls += 1
        iid = f"novol-{self.provision_calls}"
        inst = _NoVolCompute(iid, InMemorySandboxFiles())
        self.instances[iid] = inst
        return inst

    async def connect(self, instance_id: str, **_kw: Any) -> _NoVolCompute | None:
        inst = self.instances.get(instance_id)
        if inst is None or inst.destroyed:
            return None
        return inst

    def open_workspace_storage(self, instance: _NoVolCompute, **_kw: Any) -> InMemorySandboxFiles:
        return instance.store

    async def aclose(self) -> None:
        return None


@pytest.mark.anyio
async def test_no_volume_active_merge_survives_abrupt_instance_loss_and_retries_idempotently(
    tmp_path: Path,
    fake_s3: Any,
) -> None:
    """复现并回归验证：
    1) 子任务 1 交付 report1.md（Branch B 快照合并）；
    2) 父任务恢复活跃计算实例；
    3) 子任务 2 交付同名冲突 report1.md（Branch A 活跃实例合并 -> 保存冲突副本）；
    4) 跳过优雅休眠直接销毁活跃实例；
    5) 创建全新 SandboxSessionManager 恢复父工作区 -> 两个已提交文件必须全部可读；
    6) 重试子任务 2 合并 -> 严格幂等且 workspace_version 不再递增。
    """
    db_path = tmp_path / "novol_durability.db"
    engine = create_test_sqlite_engine(db_path)
    sessions = async_sessionmaker(engine, expire_on_commit=False)
    art_settings = ArtifactStorageSettings(s3_bucket="test-novol-durability", s3_prefix="y-point/artifacts/")
    fake_s3.create_bucket(Bucket=art_settings.s3_bucket)
    cs = CodeSandboxSettings(
        backend="opensandbox",
        service_url="http://sandbox:8090",
        idle_ttl_seconds=600,
        storage_dir=str(tmp_path / "sbx"),
        workspace_volume="",
        enable_network_deny_policy=False,
    )
    settings = AppSettings(artifact=art_settings, code_sandbox=cs)
    backend = _NoVolBackend()
    mgr1 = SandboxSessionManager(backend=backend, settings=settings, owns_backend=False)
    mgr2: SandboxSessionManager | None = None

    try:
        async with sessions.begin() as db:
            with tenant_scope(1):
                db.add(Admin(id=1, username="owner", password="x", role="admin"))
                db.add(AgentConfig(id=1, owner_id=1, name="agent", default_model_id=1))
                db.add(AgentSession(id="s-nv", owner_id=1, agent_id=1, thread_id="t-parent", title="nv"))

        with tenant_scope(1):
            async with sessions.begin() as db:
                parent = await create_run(
                    db,
                    1,
                    session_id="s-nv",
                    thread_id="t-parent",
                    model_id=1,
                    input_text="parent",
                    request_key=f"parent-{uuid4().hex}",
                    agent_system_prompt="",
                    agent_max_output_tokens=None,
                )
                parent = await claim_run(db, parent.id, worker_id="w1")
                child1 = await create_run(
                    db,
                    1,
                    session_id="s-nv",
                    parent_run_id=parent.id,
                    model_id=1,
                    input_text="child1",
                    request_key=f"child1-{uuid4().hex}",
                    workspace_mode=AgentWorkspaceMode.ISOLATED.value,
                )
                child1 = await claim_run(db, child1.id, worker_id="w1")
                child2 = await create_run(
                    db,
                    1,
                    session_id="s-nv",
                    parent_run_id=parent.id,
                    model_id=1,
                    input_text="child2",
                    request_key=f"child2-{uuid4().hex}",
                    workspace_mode=AgentWorkspaceMode.ISOLATED.value,
                )
                child2 = await claim_run(db, child2.id, worker_id="w1")

        payload1 = b"# Child 1 Report\n"
        payload2 = b"# Child 2 Conflict Report\n"
        key1 = "1" * 32
        key2 = "2" * 32
        await write_bytes_blob(key1, payload1, settings=art_settings)
        await write_bytes_blob(key2, payload2, settings=art_settings)

        with tenant_scope(1):
            async with sessions.begin() as db:
                db.add(
                    Artifact(
                        id="art-nv-1",
                        owner_id=1,
                        run_id=child1.id,
                        publication_key="auto:nv1",
                        filename="report1.md",
                        media_type="text/markdown",
                        byte_size=len(payload1),
                        sha256=hashlib.sha256(payload1).hexdigest(),
                        storage_key=key1,
                        source=ArtifactOrigin.GENERATED,
                        visibility=ArtifactVisibility.DELIVERABLE.value,
                        source_path="output/report1.md",
                        state=ArtifactState.READY,
                        status=1,
                        is_deleted=0,
                    )
                )
                c1 = await db.get(AgentRun, child1.id)
                assert c1 is not None
                c1.state = RunState.COMPLETED
                c1.checkpoint_id = "ckpt-nv-1"
                await ensure_workspace_merge_intent_in_tx(db, c1, declared_output_paths=["output/report1.md"])

        res1 = await commit_isolated_run_deliverables_to_parent(
            sessions,
            child1.id,
            manager=mgr1,
            declared_output_paths=["output/report1.md"],
            settings=settings,
        )
        assert res1 is not None and res1.committed is True and res1.merge_status == "merged"

        parent_be1 = SandboxWorkspaceBackend(manager=mgr1, sessions=sessions, run=parent, settings=settings)
        assert await parent_be1.read_bytes("/workspace/output/report1.md") == payload1
        assert backend.provision_calls == 1
        live_instance_id = next(iter(backend.instances))

        with tenant_scope(1):
            async with sessions.begin() as db:
                db.add(
                    Artifact(
                        id="art-nv-2",
                        owner_id=1,
                        run_id=child2.id,
                        publication_key="auto:nv2",
                        filename="report1.md",
                        media_type="text/markdown",
                        byte_size=len(payload2),
                        sha256=hashlib.sha256(payload2).hexdigest(),
                        storage_key=key2,
                        source=ArtifactOrigin.GENERATED,
                        visibility=ArtifactVisibility.DELIVERABLE.value,
                        source_path="output/report1.md",
                        state=ArtifactState.READY,
                        status=1,
                        is_deleted=0,
                    )
                )
                c2 = await db.get(AgentRun, child2.id)
                assert c2 is not None
                c2.state = RunState.COMPLETED
                c2.checkpoint_id = "ckpt-nv-2"
                await ensure_workspace_merge_intent_in_tx(db, c2, declared_output_paths=["output/report1.md"])

        res2 = await commit_isolated_run_deliverables_to_parent(
            sessions,
            child2.id,
            manager=mgr1,
            declared_output_paths=["output/report1.md"],
            conflict_policy="save_conflict_copy",
            settings=settings,
        )
        assert res2 is not None and res2.committed is True and res2.merge_status == "merged"
        assert res2.parent_version == 2
        assert len(res2.conflict_paths) == 1
        conflict_rel = res2.conflict_paths[0][1]
        assert await parent_be1.read_bytes(f"/workspace/{conflict_rel}") == payload2

        with tenant_scope(1):
            async with sessions() as db:
                lease = await db.scalar(select(SandboxLease).where(SandboxLease.session_id == "s-nv"))
                intent2 = await db.scalar(select(WorkspaceMergeIntent).where(WorkspaceMergeIntent.child_run_id == child2.id))
                assert lease is not None and intent2 is not None
                assert lease.snapshot_storage_key is not None
                assert lease.snapshot_sha256 is not None
                assert lease.workspace_version == 2
                assert intent2.state == "merged"
                assert intent2.result_parent_version == 2

        # 跳过优雅休眠，直接销毁活跃计算实例
        await backend.instances[live_instance_id].destroy()

        # 使用全新的 SandboxSessionManager 恢复父工作区
        mgr2 = SandboxSessionManager(backend=backend, settings=settings, owns_backend=False)
        parent_be2 = SandboxWorkspaceBackend(manager=mgr2, sessions=sessions, run=parent, settings=settings)
        assert await parent_be2.read_bytes("/workspace/output/report1.md") == payload1
        assert await parent_be2.read_bytes(f"/workspace/{conflict_rel}") == payload2
        assert backend.provision_calls == 2

        # 幂等重试子任务 2 合并：返回 merged 且不递增版本
        retry_res = await commit_isolated_run_deliverables_to_parent(
            sessions,
            child2.id,
            manager=mgr2,
            declared_output_paths=["output/report1.md"],
            conflict_policy="save_conflict_copy",
            settings=settings,
        )
        assert retry_res is not None
        assert retry_res.committed is True
        assert retry_res.merge_status == "merged"
        assert retry_res.parent_version == 2
        with tenant_scope(1):
            async with sessions() as db:
                lease_after = await db.scalar(select(SandboxLease).where(SandboxLease.session_id == "s-nv"))
                assert lease_after is not None
                assert lease_after.workspace_version == 2
    finally:
        await mgr1.aclose()
        if mgr2 is not None:
            await mgr2.aclose()
        await engine.dispose()
