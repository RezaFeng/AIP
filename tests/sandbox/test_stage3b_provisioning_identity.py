# -*- coding: utf-8 -*-
"""Stage 3B 演练测试：创建/激活/回滚/GC 统一资源身份、代次隔离、防误杀、条件回收权与休眠恢复保护。"""

from __future__ import annotations

import asyncio
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import pytest
from sqlalchemy.ext.asyncio import async_sessionmaker

from app.core.enums.run import RunCallFailure, RunState
from app.core.enums.tool import SandboxLeaseState
from app.core.settings import AppSettings, ArtifactStorageSettings, CodeSandboxSettings
from app.models.auth import Admin
from app.models.base import shanghai_now
from app.models.run import AgentRun
from app.models.sandbox import SandboxLease
from app.services.artifacts.blob import SANDBOX_BLOB_NAMESPACE, write_bytes_blob
from app.services.sandbox.compute import ComputeInstanceStatus, SandboxExecResult
from app.services.sandbox.mounts import (
    BackendCapabilities,
    MountPlan,
    ProvisioningIdentity,
    SandboxConfigurationError,
    SandboxExecutionError,
    WorkspaceUnrecoverableError,
    build_safe_tar_gz,
    resolve_mount_plan,
)
from app.services.sandbox.backends.opensandbox import OpenSandboxBackend
from app.services.sandbox.lifecycle import (
    SandboxSessionManager,
    _hibernate_single_lease,
    reconcile_orphan_sandboxes,
    resolve_sandbox_scope,
)
from tests.support.artifacts import InMemorySandboxFiles
from tests.support.v2 import create_test_sqlite_engine


class _ControlledRemoteInstance:
    def __init__(self, instance_id: str, backend: "_ControlledRemoteBackend", metadata: dict[str, str]) -> None:
        self.instance_id = instance_id
        self._backend = backend
        self.metadata = dict(metadata)
        self.destroyed = False

    async def execute(self, request) -> SandboxExecResult:
        del request
        return SandboxExecResult(0, "", "", False, False, 1)

    async def cancel(self, execution_id: str | None = None) -> bool:
        del execution_id
        return False

    async def inspect(self) -> ComputeInstanceStatus:
        return ComputeInstanceStatus(self.instance_id, "opensandbox", "stopped" if self.destroyed else "running")

    async def destroy(self) -> None:
        self.destroyed = True
        self._backend.remote_entries.pop(self.instance_id, None)
        self._backend.destroyed_ids.append(self.instance_id)


@dataclass
class _RemoteEntry:
    id: str
    state: str
    created_at: datetime
    metadata: dict[str, str]
    instance: _ControlledRemoteInstance | None = None
    storage: InMemorySandboxFiles | None = None


class _ControlledRemoteBackend:
    """可控远端后端：精确模拟 OpenSandbox 控制面元数据、超时无 ID 泄漏、延迟清理、预热池与 GC 交错。"""

    backend_name = "opensandbox"
    supports_background_commands = True
    supports_native_skill_mounts = False
    supports_persistent_workspace_volumes = False

    def __init__(self, *, deployment_id: str = "dep-prod-1") -> None:
        self.deployment_id = deployment_id
        self._seq = 0
        self.remote_entries: dict[str, _RemoteEntry] = {}
        self.destroyed_ids: list[str] = []
        self.killed_remote_ids: list[str] = []
        self.on_create: Any = None
        self.on_kill: Any = None
        self.cleanup_reports: list[dict[str, int]] = []

    @property
    def capabilities(self) -> BackendCapabilities:
        return BackendCapabilities(
            backend_name=self.backend_name,
            supports_readonly_workspace=True,
            supports_readonly_input=True,
            supports_network_deny=True,
            supports_native_skill_mounts=False,
            supports_persistent_workspace_volumes=bool(self.supports_persistent_workspace_volumes),
            supports_background_commands=True,
            supports_pid_isolation=True,
            supports_resource_limits=True,
        )

    async def provision(
        self,
        mount_plan: MountPlan,
        identity: ProvisioningIdentity | None = None,
        *,
        ttl_seconds: int = 1800,
    ) -> _ControlledRemoteInstance:
        del ttl_seconds
        self._seq += 1
        sid = f"sbx-ctrl-{self._seq}"
        scope_key = mount_plan.scope_key
        meta = (
            identity.remote_metadata(sanitized_scope=scope_key)
            if identity is not None
            else {"y_point_managed": "1", "y_point_deployment": self.deployment_id, "y_point_scope": scope_key}
        )
        inst = _ControlledRemoteInstance(sid, self, meta)
        storage = InMemorySandboxFiles()
        self.remote_entries[sid] = _RemoteEntry(
            id=sid,
            state="RUNNING",
            created_at=datetime.now(timezone.utc),
            metadata=dict(meta),
            instance=inst,
            storage=storage,
        )
        if self.on_create is not None:
            await self.on_create(sid=sid, identity=identity, instance=inst)
        return inst

    async def connect(self, instance_id: str) -> _ControlledRemoteInstance | None:
        entry = self.remote_entries.get(instance_id)
        if entry is None or entry.state in {"TERMINATED", "KILLED"}:
            return None
        return entry.instance

    def open_workspace_storage(self, instance: _ControlledRemoteInstance, *, scope_key=None, lock_registry=None) -> InMemorySandboxFiles:
        del scope_key, lock_registry
        entry = self.remote_entries.get(instance.instance_id)
        if entry is not None and entry.storage is not None:
            return entry.storage
        return InMemorySandboxFiles()

    async def list_managed_sandboxes(self) -> list[dict[str, Any]]:
        return [
            {
                "id": entry.id,
                "state": entry.state,
                "created_at": entry.created_at,
                "metadata": dict(entry.metadata),
            }
            for entry in list(self.remote_entries.values())
        ]

    async def kill_remote_sandbox(self, sandbox_id: str) -> None:
        if self.on_kill is not None:
            await self.on_kill(sandbox_id)
        self.killed_remote_ids.append(sandbox_id)
        entry = self.remote_entries.pop(sandbox_id, None)
        if entry is not None and entry.instance is not None:
            entry.instance.destroyed = True

    async def cleanup_provisioning_leak(
        self,
        *,
        identity: ProvisioningIdentity | None = None,
        active_sandbox_id: str | None = None,
    ) -> dict[str, int]:
        # 复用真实 OpenSandboxBackend.cleanup_provisioning_leak 的同源逻辑验证严格代次与标记过滤
        report = await OpenSandboxBackend.cleanup_provisioning_leak(
            self,  # type: ignore[arg-type]
            identity=identity,
            active_sandbox_id=active_sandbox_id,
        )
        self.cleanup_reports.append(report)
        return report

    async def aclose(self) -> None:
        return None


async def _setup_env(tmp_path: Path):
    engine = create_test_sqlite_engine(tmp_path / "stage3b.db")
    sessions = async_sessionmaker(engine, expire_on_commit=False)
    async with sessions.begin() as db:
        db.add(Admin(id=1, username="u1", password="x", role="admin"))
        db.add(Admin(id=2, username="u2", password="x", role="admin"))
    return engine, sessions


def _make_run(
    run_id: str,
    *,
    tenant_id: int = 1,
    owner_id: int = 1,
    session_id: str = "sess-3b",
    lease_epoch: int = 1,
    lease_token: str | None = "1:tok-a",
) -> AgentRun:
    return AgentRun(
        id=run_id,
        tenant_id=tenant_id,
        owner_id=owner_id,
        session_id=session_id,
        thread_id=f"th-{run_id}",
        state=RunState.RUNNING,
        lease_epoch=lease_epoch,
        lease_token=lease_token,
    )


@pytest.mark.anyio
async def test_attempt_a_timeout_b_reuses_row_and_activates_delayed_a_cleanup_leaves_b_intact(tmp_path: Path) -> None:
    """核心演练：A 远端创建成功但客户端超时未拿到 ID -> B 复用同一租约行并成功激活 -> A 延迟清理只杀 A 泄漏实例，B 仍可执行。"""
    engine, sessions = await _setup_env(tmp_path)
    settings = AppSettings(code_sandbox=CodeSandboxSettings(provisioning_stale_seconds=30))
    backend = _ControlledRemoteBackend(deployment_id="dep-alpha")
    mgr_a = SandboxSessionManager(backend=backend, settings=settings, owns_backend=False)
    mgr_b = SandboxSessionManager(backend=backend, settings=settings, owns_backend=False)

    run_a = _make_run("run-a", lease_epoch=1, lease_token="1:tok-a")
    run_b = _make_run("run-b", lease_epoch=1, lease_token="1:tok-b")
    async with sessions.begin() as db:
        db.add_all([run_a, run_b])

    scope = resolve_sandbox_scope(run_a)
    # 1. A 预留租约行（generation=1）
    lease_id_a, prov_tok_a, identity_a = await mgr_a._reserve_provisioning_lease(sessions, scope=scope, settings=settings)
    assert identity_a.generation == 1
    # 确认远端标记是不可逆摘要，绝不含原始 prov_token
    assert prov_tok_a not in identity_a.creation_marker

    # 2. A 在远端成功落地容器 sbx-ctrl-1，但客户端超时抛异常未拿到 instance 引用
    a_leaked_sid_holder: list[str] = []

    async def _a_timeout_after_remote_created(*, sid: str, identity: Any, instance: Any) -> None:
        del identity, instance
        if not a_leaked_sid_holder:
            a_leaked_sid_holder.append(sid)
            raise TimeoutError("client timed out before receiving sandbox id")

    backend.on_create = _a_timeout_after_remote_created
    plan_a = resolve_mount_plan(
        tenant_id=1,
        scope_key=scope.scope_key,
        workspace_mode="shared",
        settings=settings.code_sandbox,
        backend_capabilities=backend.capabilities,
    )
    with pytest.raises(TimeoutError):
        await backend.provision(plan_a, identity_a, ttl_seconds=300)
    a_leaked_sid = a_leaked_sid_holder[0]
    assert a_leaked_sid in backend.remote_entries

    # 3. 模拟 A 超时后，B 复用同一 SandboxLease 行并成功创建 + 激活（generation=2）
    backend.on_create = None
    async with sessions.begin() as db:
        row = await db.get(SandboxLease, lease_id_a)
        assert row is not None
        row.provisioning_started_at = shanghai_now(naive=True) - timedelta(seconds=600)

    handle_b = await mgr_b.acquire_for_run(sessions, run_b, settings, hydrate=False)
    assert handle_b.lease_id == lease_id_a
    b_active_sid = handle_b.compute.instance_id
    assert b_active_sid != a_leaked_sid
    async with sessions() as db:
        row = await db.get(SandboxLease, lease_id_a)
        assert row is not None
        assert row.state == SandboxLeaseState.ACTIVE
        assert row.sandbox_id == b_active_sid
        assert row.provisioning_generation == 2
        assert row.provisioning_token is None  # 临时 token 已清除
        assert row.resource_marker is not None  # 持久化资源标记仍保留

    # 4. A 延迟回滚清理触发（compute=None，靠 cleanup_provisioning_leak 扫描远端）
    await mgr_a._rollback_provisioning_lease(
        sessions,
        lease_id=lease_id_a,
        prov_token=prov_tok_a,
        identity=identity_a,
        scope=scope,
        compute=None,
        settings=settings,
    )

    # 5. 验证：A 泄漏实例被精确查杀，B 生效实例毫发无损且仍可执行！
    assert a_leaked_sid in backend.killed_remote_ids
    assert b_active_sid not in backend.killed_remote_ids
    assert b_active_sid in backend.remote_entries
    assert await handle_b.storage.write_bytes("still_alive.txt", b"ok-b") == 4
    assert await handle_b.storage.read_bytes("still_alive.txt") == b"ok-b"
    await engine.dispose()


@pytest.mark.anyio
async def test_post_activation_cleanup_error_never_destroys_activated_instance_and_attempt_ref_fences_stale_activation(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """激活后清理异常绝不销毁已生效实例；激活时 AttemptRef 失配则拒绝激活并安全回收未激活实例。"""
    engine, sessions = await _setup_env(tmp_path)
    settings = AppSettings(code_sandbox=CodeSandboxSettings(provisioning_stale_seconds=60))
    backend = _ControlledRemoteBackend(deployment_id="dep-post")
    mgr = SandboxSessionManager(backend=backend, settings=settings, owns_backend=False)

    # 场景 1：AttemptRef 失配（Run 的 lease_epoch 已推进）阻止旧尝试激活
    run_stale = _make_run("run-stale-act", session_id="sess-stale", lease_epoch=1, lease_token="1:old")
    async with sessions.begin() as db:
        db.add(run_stale)

    async def _rotate_run_attempt_during_create(*, sid: str, identity: Any, instance: Any) -> None:
        del sid, identity, instance
        async with sessions.begin() as db:
            r = await db.get(AgentRun, "run-stale-act")
            assert r is not None
            r.lease_epoch = 2
            r.lease_token = "2:new"

    backend.on_create = _rotate_run_attempt_during_create
    with pytest.raises(SandboxExecutionError, match="CAS 激活冲突"):
        await mgr.acquire_for_run(sessions, run_stale, settings, hydrate=False)
    # 未激活实例已被安全销毁
    assert len(backend.remote_entries) == 0
    assert len(backend.destroyed_ids) == 1

    # 场景 2：激活后清理旧快照失败，已生效实例必须保留且账本保持 ACTIVE
    backend.on_create = None
    backend.supports_persistent_workspace_volumes = True
    run_ok = _make_run("run-post-ok", session_id="sess-post-ok", lease_epoch=1, lease_token="1:ok")
    async with sessions.begin() as db:
        db.add(run_ok)
    scope_ok = resolve_sandbox_scope(run_ok)

    # 预置一个旧快照，并让 delete_blob 在激活后清理阶段抛异常，验证已激活实例绝不被回滚销毁
    archive = build_safe_tar_gz({"hello.txt": b"from-snap"})
    import hashlib

    snap_key = "a" * 32
    snap_sha = hashlib.sha256(archive).hexdigest()
    await write_bytes_blob(snap_key, archive, namespace=SANDBOX_BLOB_NAMESPACE, settings=settings.artifact)
    async with sessions.begin() as db:
        db.add(
            SandboxLease(
                tenant_id=1,
                scope_key=scope_ok.scope_key,
                owner_id=1,
                session_id="sess-post-ok",
                provider="opensandbox",
                sandbox_id=None,
                state=SandboxLeaseState.HIBERNATED,
                snapshot_storage_key=snap_key,
                snapshot_sha256=snap_sha,
                snapshot_bytes=len(archive),
                last_active_at=shanghai_now(naive=True),
            )
        )

    delete_called = {"count": 0}

    async def _boom_delete_blob(*args: Any, **kwargs: Any) -> None:
        delete_called["count"] += 1
        raise RuntimeError("transient S3 delete failure")

    monkeypatch.setattr("app.services.sandbox.lifecycle.delete_blob", _boom_delete_blob)
    handle = await mgr.acquire_for_run(sessions, run_ok, settings, hydrate=False)
    assert delete_called["count"] == 1
    assert handle.compute.instance_id in backend.remote_entries
    assert await handle.storage.read_bytes("hello.txt") == b"from-snap"
    async with sessions() as db:
        lease = await db.get(SandboxLease, handle.lease_id)
        assert lease is not None and lease.state == SandboxLeaseState.ACTIVE and lease.sandbox_id == handle.compute.instance_id
    await engine.dispose()


@pytest.mark.anyio
async def test_interleaved_gc_rounds_reclaim_right_pool_foreign_and_unproven_preservation(tmp_path: Path) -> None:
    """两轮交错 GC 通过条件回收权防踩踏；异部署、缺失标记、预热池在用与代次不符容器一律保留并报告。"""
    engine, sessions = await _setup_env(tmp_path)
    settings = AppSettings(code_sandbox=CodeSandboxSettings(provisioning_stale_seconds=60))
    backend = _ControlledRemoteBackend(deployment_id="dep-main")
    now = shanghai_now(naive=True)
    now_utc = datetime.now(timezone.utc)

    async with sessions.begin() as db:
        active_lease = SandboxLease(
            tenant_id=1,
            scope_key="t1:u1:session:gc-act",
            owner_id=1,
            session_id="gc-act",
            provider="opensandbox",
            sandbox_id="sbx-active-gen2",
            state=SandboxLeaseState.ACTIVE,
            provisioning_generation=2,
            resource_marker="marker-gen2",
            last_active_at=now,
            idle_expires_at=now + timedelta(minutes=10),
        )
        db.add(active_lease)
        await db.flush()
        active_id = active_lease.id

    backend.remote_entries = {
        # 合法活跃 gen=2
        "sbx-active-gen2": _RemoteEntry(
            id="sbx-active-gen2",
            state="RUNNING",
            created_at=now_utc - timedelta(minutes=2),
            metadata={
                "y_point_managed": "1",
                "y_point_deployment": "dep-main",
                "y_point_lease_id": str(active_id),
                "y_point_generation": "2",
                "y_point_marker": "marker-gen2",
            },
        ),
        # 同租约行的旧代次 gen=1 孤儿 -> 应当被回收
        "sbx-orphan-gen1": _RemoteEntry(
            id="sbx-orphan-gen1",
            state="RUNNING",
            created_at=now_utc - timedelta(minutes=5),
            metadata={
                "y_point_managed": "1",
                "y_point_deployment": "dep-main",
                "y_point_lease_id": str(active_id),
                "y_point_generation": "1",
                "y_point_marker": "marker-gen1",
            },
        ),
        # 异部署容器 -> 保留并报告 skipped_foreign
        "sbx-foreign-dep": _RemoteEntry(
            id="sbx-foreign-dep",
            state="RUNNING",
            created_at=now_utc - timedelta(minutes=5),
            metadata={
                "y_point_managed": "1",
                "y_point_deployment": "dep-other-cluster",
                "y_point_lease_id": "777",
                "y_point_generation": "1",
                "y_point_marker": "marker-foreign",
            },
        ),
        # 缺失标记（归属不明） -> 保留并报告 skipped_unproven
        "sbx-no-marker": _RemoteEntry(
            id="sbx-no-marker",
            state="RUNNING",
            created_at=now_utc - timedelta(minutes=5),
            metadata={"y_point_managed": "1"},
        ),
        # 预热池在用空闲容器 -> 保留并报告 skipped_pool
        "sbx-pool-idle": _RemoteEntry(
            id="sbx-pool-idle",
            state="RUNNING",
            created_at=now_utc - timedelta(minutes=1),
            metadata={"y_point_managed": "1", "y_point_deployment": "dep-main", "y_point_pool": "pool-a"},
        ),
        # 旧无代次标记指向已有新代次的租约 -> 绝不误杀新代次资源，报告 skipped_unproven
        "sbx-legacy-on-new-lease": _RemoteEntry(
            id="sbx-legacy-on-new-lease",
            state="RUNNING",
            created_at=now_utc - timedelta(minutes=5),
            metadata={"y_point_managed": "1", "y_point_lease_id": str(active_id)},
        ),
    }

    # 模拟两轮并发 GC 交错执行：第一轮在 kill 时暂停，第二轮并发进入应因条件回收权跳过同一租约
    kill_entered = asyncio.Event()
    release_kill = asyncio.Event()

    async def _slow_first_kill(sid: str) -> None:
        if sid == "sbx-orphan-gen1" and not kill_entered.is_set():
            kill_entered.set()
            await release_kill.wait()

    backend.on_kill = _slow_first_kill

    gc1_task = asyncio.create_task(reconcile_orphan_sandboxes(sessions, backend=backend, settings=settings))
    await kill_entered.wait()
    gc2_res = await reconcile_orphan_sandboxes(sessions, backend=backend, settings=settings)
    release_kill.set()
    gc1_res = await gc1_task

    assert gc1_res["orphans_killed"] == 1
    assert gc2_res["orphans_killed"] == 0
    assert gc2_res["skipped_claimed"] >= 1
    assert gc1_res["skipped_foreign"] == 1
    assert gc1_res["skipped_pool"] == 1
    assert gc1_res["skipped_unproven"] == 2
    assert backend.killed_remote_ids == ["sbx-orphan-gen1"]
    assert "sbx-active-gen2" in backend.remote_entries
    assert "sbx-foreign-dep" in backend.remote_entries
    assert "sbx-no-marker" in backend.remote_entries
    assert "sbx-pool-idle" in backend.remote_entries
    assert "sbx-legacy-on-new-lease" in backend.remote_entries
    await engine.dispose()


@pytest.mark.anyio
async def test_warm_pool_claim_binds_verifiable_ownership_and_fails_closed_if_unpatchable(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """预热池领取必须通过 patch_metadata 绑定部署/租约/代次/不可逆标记并清空池标签；无法绑定时 fail-closed 销毁。"""
    settings = CodeSandboxSettings(
        backend="opensandbox",
        service_url="http://127.0.0.1:8080",
        warm_pool_max_idle=1,
    )
    backend = OpenSandboxBackend(settings, deployment_id="dep-pool")
    patched: list[dict[str, str]] = []
    killed: list[str] = []

    class _PoolSandbox:
        def __init__(self, sid: str, *, with_patch: bool) -> None:
            self.id = sid
            self.files = SimpleNamespace(create_directories=self._create_dirs)
            if with_patch:
                self.patch_metadata = self._patch_meta

        async def _create_dirs(self, entries: Any) -> None:
            del entries

        async def _patch_meta(self, meta: dict[str, str]) -> None:
            patched.append(dict(meta))

        async def kill(self) -> None:
            killed.append(self.id)

        async def close(self) -> None:
            return None

    identity = ProvisioningIdentity(
        deployment_id="dep-pool",
        tenant_id=1,
        lease_id=99,
        generation=3,
        creation_marker="m" * 32,
        scope_key="t1:u1:session:pool-s",
    )

    # 1. 支持 patch_metadata -> 绑定完整归属并清空 y_point_pool
    class _FakePoolOk:
        async def acquire(self, **kwargs: Any) -> _PoolSandbox:
            del kwargs
            return _PoolSandbox("pool-sbx-1", with_patch=True)

    async def _fake_ensure_pool(**kwargs: Any) -> Any:
        del kwargs
        return _FakePoolOk()

    monkeypatch.setattr(backend, "_ensure_pool", _fake_ensure_pool)
    pool_plan = resolve_mount_plan(
        tenant_id=1,
        scope_key=identity.scope_key,
        workspace_mode="shared",
        settings=settings,
        backend_capabilities=backend.capabilities,
    )
    inst = await backend.provision(pool_plan, identity, ttl_seconds=300)
    assert inst.instance_id == "pool-sbx-1"
    assert len(patched) == 1
    assert patched[0]["y_point_deployment"] == "dep-pool"
    assert patched[0]["y_point_lease_id"] == "99"
    assert patched[0]["y_point_generation"] == "3"
    assert patched[0]["y_point_marker"] == "m" * 32
    assert patched[0]["y_point_pool"] == ""

    # 2. 预热池实例不支持 patch_metadata -> fail-closed 拒绝并清理该实例
    class _FakePoolNoPatch:
        async def acquire(self, **kwargs: Any) -> _PoolSandbox:
            del kwargs
            return _PoolSandbox("pool-sbx-bad", with_patch=False)

    async def _fake_ensure_pool_bad(**kwargs: Any) -> Any:
        del kwargs
        return _FakePoolNoPatch()

    monkeypatch.setattr(backend, "_ensure_pool", _fake_ensure_pool_bad)
    with pytest.raises(SandboxConfigurationError, match="归属绑定"):
        await backend.provision(pool_plan, identity, ttl_seconds=300)
    assert "pool-sbx-bad" in killed


@pytest.mark.anyio
async def test_tenant_switch_rejected_hibernate_verifies_digest_and_restore_failure_preserves_old_snapshot(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """租户切换冲突 fail-closed；休眠前先校验快照摘要再销毁计算；恢复失败保留旧快照不覆盖。"""
    engine, sessions = await _setup_env(tmp_path)
    settings = AppSettings(
        artifact=ArtifactStorageSettings(),
        code_sandbox=CodeSandboxSettings(
            service_url="http://127.0.0.1:8080",
            provisioning_stale_seconds=60,
        ),
    )
    backend = _ControlledRemoteBackend(deployment_id="dep-tenant")
    mgr = SandboxSessionManager(backend=backend, settings=settings, owns_backend=False)

    # 1. 租户隔离：同 scope_key 若已归属 tenant=1，tenant=2 尝试复用该行必须 fail-closed 拒绝
    async with sessions.begin() as db:
        db.add(
            SandboxLease(
                tenant_id=1,
                scope_key="shared-collision-scope",
                owner_id=1,
                session_id="s-col",
                provider="opensandbox",
                sandbox_id=None,
                state=SandboxLeaseState.HIBERNATED,
                last_active_at=shanghai_now(naive=True),
            )
        )
    from app.services.sandbox.lifecycle import SandboxScope

    with pytest.raises(SandboxExecutionError) as exc_info:
        await mgr._reserve_provisioning_lease(
            sessions,
            scope=SandboxScope(
                scope_key="shared-collision-scope",
                owner_id=2,
                session_id="s-col",
                persistent=True,
                tenant_id=2,
            ),
            settings=settings,
        )
    assert exc_info.value.failure_code == RunCallFailure.PERMISSION_DENIED

    # 2. 休眠前验证数据摘要失败 -> 保留计算实例不销毁、回退 ACTIVE
    run = _make_run("run-hib", session_id="sess-hib", lease_epoch=1, lease_token="1:hib")
    async with sessions.begin() as db:
        db.add(run)
    handle = await mgr.acquire_for_run(sessions, run, settings, hydrate=False)
    await handle.storage.write_bytes("important.txt", b"precious-data")

    async def _fail_verify(*args: Any, **kwargs: Any) -> None:
        raise ValueError("digest mismatch")

    monkeypatch.setattr("app.services.sandbox.lifecycle.verify_blob_integrity", _fail_verify)
    outcome = await _hibernate_single_lease(
        sessions,
        lease_id=handle.lease_id,
        backend=backend,
        settings=settings,
        exclude_run_id=run.id,
        compute_hint=handle.compute,
        storage_hint=handle.storage,
    )
    assert outcome == "export_failed"
    assert handle.compute.instance_id in backend.remote_entries
    async with sessions() as db:
        lease = await db.get(SandboxLease, handle.lease_id)
        assert lease is not None and lease.state == SandboxLeaseState.ACTIVE

    # 3. 恢复失败保留旧快照：模拟快照摘要损坏，重新激活时必须抛 WorkspaceUnrecoverableError 且保留旧快照指针
    good_snap_key = "b" * 32
    await write_bytes_blob(good_snap_key, b"corrupted-tar", namespace=SANDBOX_BLOB_NAMESPACE, settings=settings.artifact)
    async with sessions.begin() as db:
        lease = await db.get(SandboxLease, handle.lease_id)
        assert lease is not None
        lease.state = SandboxLeaseState.HIBERNATED
        lease.sandbox_id = None
        lease.snapshot_storage_key = good_snap_key
        lease.snapshot_sha256 = "f" * 64
        lease.snapshot_bytes = 13
    await mgr.close_run(run.id)

    with pytest.raises(WorkspaceUnrecoverableError, match="保留旧快照"):
        await mgr.acquire_for_run(sessions, run, settings, hydrate=False)

    async with sessions() as db:
        lease = await db.get(SandboxLease, handle.lease_id)
        assert lease is not None
        assert lease.state == SandboxLeaseState.HIBERNATED
        assert lease.snapshot_storage_key == good_snap_key
        assert lease.snapshot_sha256 == "f" * 64
    await engine.dispose()


@pytest.mark.anyio
async def test_gc_and_cleanup_preserve_active_owner_metadata_mismatch_and_tenant_mismatch(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """对账 GC 发现 ACTIVE/HIBERNATING 活跃租约的远端标签失配或租户失配时一律保留为 skipped_unproven；失败清理同样拦截跨租户失配。"""
    engine, sessions = await _setup_env(tmp_path)
    settings = AppSettings(
        artifact=ArtifactStorageSettings(),
        code_sandbox=CodeSandboxSettings(
            service_url="http://127.0.0.1:8080",
            provisioning_stale_seconds=60,
        ),
    )
    dep_id = "dep-gc-guard"

    now = shanghai_now(naive=True)
    async with sessions.begin() as db:
        active_lease = SandboxLease(
            tenant_id=1,
            scope_key="t1:u1:session:active-guard",
            owner_id=1,
            session_id="active-guard",
            provider="opensandbox",
            sandbox_id="sbx-active-mismatch",
            state=SandboxLeaseState.ACTIVE,
            provisioning_generation=2,
            resource_marker="a" * 32,
            last_active_at=now,
        )
        hib_lease = SandboxLease(
            tenant_id=1,
            scope_key="t1:u1:session:hib-tenant-guard",
            owner_id=1,
            session_id="hib-tenant-guard",
            provider="opensandbox",
            sandbox_id=None,
            state=SandboxLeaseState.HIBERNATED,
            provisioning_generation=3,
            resource_marker="b" * 32,
            last_active_at=now,
        )
        db.add_all([active_lease, hib_lease])
        await db.flush()
        active_id = int(active_lease.id)
        hib_id = int(hib_lease.id)

    killed_ids: list[str] = []

    class _FakeGcBackend:
        deployment_id = dep_id

        async def list_managed_sandboxes(self) -> list[dict[str, Any]]:
            return [
                # 1) 活跃租约指向 sbx-active-mismatch，但远端标签指向了不存在的 lease 或错误 generation -> 绝不能误杀，必须记 skipped_unproven
                {
                    "id": "sbx-active-mismatch",
                    "state": "RUNNING",
                    "metadata": {
                        "y_point_deployment": dep_id,
                        "y_point_tenant": "1",
                        "y_point_lease_id": str(active_id),
                        "y_point_generation": "999",
                        "y_point_marker": "x" * 32,
                    },
                    "created_at": now - timedelta(hours=2),
                },
                # 2) 非活跃租约 hib_lease，但远端 y_point_tenant=2 与账本 tenant_id=1 不一致 -> 必须记 skipped_unproven 不查杀
                {
                    "id": "sbx-tenant-mismatch",
                    "state": "RUNNING",
                    "metadata": {
                        "y_point_deployment": dep_id,
                        "y_point_tenant": "2",
                        "y_point_lease_id": str(hib_id),
                        "y_point_generation": "1",
                        "y_point_marker": "z" * 32,
                    },
                    "created_at": now - timedelta(hours=2),
                },
            ]

        async def kill_remote_sandbox(self, sandbox_id: str) -> None:
            killed_ids.append(sandbox_id)

    report = await reconcile_orphan_sandboxes(sessions, backend=_FakeGcBackend(), settings=settings)
    assert report["orphans_killed"] == 0
    assert report["skipped_unproven"] == 2
    assert killed_ids == []

    # 3) cleanup_provisioning_leak 遇到 y_point_tenant 失配时必须保留并报告 skipped_unproven
    os_backend = OpenSandboxBackend(settings.code_sandbox)
    cleanup_killed: list[str] = []

    async def _fake_list() -> list[dict[str, Any]]:
        return [
            {
                "id": "sbx-wrong-tenant",
                "state": "RUNNING",
                "metadata": {
                    "y_point_deployment": dep_id,
                    "y_point_tenant": "99",
                    "y_point_lease_id": str(active_id),
                    "y_point_generation": "2",
                    "y_point_marker": "a" * 32,
                },
            }
        ]

    async def _fake_kill(sid: str) -> None:
        cleanup_killed.append(sid)

    monkeypatch.setattr(os_backend, "list_managed_sandboxes", _fake_list)
    monkeypatch.setattr(os_backend, "kill_remote_sandbox", _fake_kill)
    cleanup_report = await os_backend.cleanup_provisioning_leak(
        identity=ProvisioningIdentity(
            deployment_id=dep_id,
            tenant_id=1,
            lease_id=active_id,
            generation=2,
            creation_marker="a" * 32,
            scope_key="t1:u1:session:active-guard",
        )
    )
    assert cleanup_report["killed"] == 0
    assert cleanup_report["skipped_unproven"] == 1
    assert cleanup_killed == []
    await engine.dispose()
