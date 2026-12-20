# -*- coding: utf-8 -*-
"""支柱一：Write-Ahead PROVISIONING 账本、硬并发闸门、ephemeral_compute 即刻释放、冷启动限流、预热池闭环与控制面对账 GC 测试。"""

from __future__ import annotations

import asyncio
from datetime import datetime, timedelta, timezone
from decimal import Decimal
import hashlib
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock
from uuid import uuid4

import pytest
from sqlalchemy import select
from sqlalchemy.ext.asyncio import async_sessionmaker

from app.core.enums.agent import AgentWorkspaceMode
from app.core.enums.artifact import ArtifactOrigin, ArtifactState, ArtifactVisibility
from app.core.enums.run import RunCallFailure, RunState
from app.core.enums.tool import BuiltinCapability, SandboxLeaseState
from app.core.settings import AppSettings, ArtifactStorageSettings, CodeSandboxSettings
from app.core.tenant import tenant_scope, unset_tenant_scope
from app.models.auth import Admin
from app.models.agent import AgentConfig
from app.models.artifact import Artifact
from app.models.base import shanghai_now
from app.models.run import AgentRun
from app.models.sandbox import SandboxLease
from app.models.session import AgentSession
from app.services.artifacts.blob import write_bytes_blob
from app.services.runtime.attempts import claim_run
from app.services.runtime.lifecycle import create_run
from app.services.sandbox.compute import ComputeInstanceStatus, SandboxExecResult
from app.services.sandbox.mounts import (
    ProvisioningIdentity,
    SandboxExecutionError,
    resolve_mount_plan,
)
from app.services.sandbox.backends.opensandbox import OpenSandboxBackend
from app.services.sandbox.lifecycle import (
    SandboxSessionManager,
    destroy_scope_sandbox,
    reconcile_orphan_sandboxes,
    resolve_sandbox_scope,
)
from app.services.sandbox.workspace import commit_isolated_run_deliverables_to_parent
from tests.support.artifacts import InMemorySandboxFiles
from tests.support.v2 import create_test_sqlite_engine


class _LedgerFakeInstance:
    def __init__(self, instance_id: str, registry: dict[str, "_LedgerFakeInstance"]) -> None:
        self.instance_id = instance_id
        self._registry = registry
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
        self._registry.pop(self.instance_id, None)


class _LedgerFakeBackend:
    backend_name = "opensandbox"
    supports_native_skill_mounts = False
    supports_persistent_workspace_volumes = True
    supports_background_commands = True

    def __init__(self, *, ws_root: Path, on_create=None) -> None:
        self._ws_root = ws_root
        self._on_create = on_create
        self._seq = 0
        self.instances: dict[str, _LedgerFakeInstance] = {}
        self.storages: dict[str, InMemorySandboxFiles] = {}
        self.created_lease_ids: list[int | None] = []
        self.cleanup_calls: list[tuple[int | None, str]] = []
        self.remote_sandboxes: list[dict] = []
        self.killed_remote_ids: list[str] = []

    def resolve_workspace_host_dir(self, scope_key: str) -> Path:
        from app.services.sandbox.mounts import scope_workspace_subpath

        return self._ws_root / scope_workspace_subpath(scope_key)

    @property
    def capabilities(self):
        from app.services.sandbox.mounts import BackendCapabilities

        return BackendCapabilities(
            backend_name=self.backend_name,
            supports_readonly_workspace=True,
            supports_readonly_input=True,
            supports_network_deny=True,
            supports_native_skill_mounts=bool(self.supports_native_skill_mounts),
            supports_persistent_workspace_volumes=bool(self.supports_persistent_workspace_volumes),
            supports_background_commands=True,
            supports_pid_isolation=True,
            supports_resource_limits=True,
        )

    async def provision(self, mount_plan, identity=None, *, ttl_seconds: int = 1800) -> _LedgerFakeInstance:
        del ttl_seconds
        lease_id = identity.lease_id if identity is not None else None
        self.created_lease_ids.append(lease_id)
        if self._on_create is not None:
            await self._on_create(scope_key=mount_plan.scope_key, lease_id=lease_id)
        self._seq += 1
        sid = f"sbx-led-{self._seq}"
        inst = _LedgerFakeInstance(sid, self.instances)
        self.instances[sid] = inst
        self.storages[sid] = InMemorySandboxFiles(workspace_dir=self.resolve_workspace_host_dir(mount_plan.scope_key))
        return inst

    async def connect(self, instance_id: str) -> _LedgerFakeInstance | None:
        inst = self.instances.get(instance_id)
        if inst is None or inst.destroyed:
            return None
        return inst

    def open_workspace_storage(self, instance: _LedgerFakeInstance, *, scope_key=None, lock_registry=None) -> InMemorySandboxFiles:
        del scope_key, lock_registry
        return self.storages[instance.instance_id]

    async def cleanup_provisioning_leak(
        self,
        *,
        identity=None,
        active_sandbox_id: str | None = None,
    ) -> dict[str, int]:
        del active_sandbox_id
        if identity is not None:
            self.cleanup_calls.append((identity.lease_id, identity.scope_key))
        return {"killed": 1}

    async def list_managed_sandboxes(self) -> list[dict]:
        return list(self.remote_sandboxes)

    async def kill_remote_sandbox(self, sandbox_id: str) -> None:
        self.killed_remote_ids.append(sandbox_id)

    async def aclose(self) -> None:
        return None


async def _setup_db(tmp_path: Path):
    engine = create_test_sqlite_engine(tmp_path / "ledger_gc.db")
    sessions = async_sessionmaker(engine, expire_on_commit=False)
    async with sessions.begin() as db:
        db.add(Admin(id=1, username="tester", password="x", role="admin"))
        db.add(AgentConfig(id=1, owner_id=1, name="agent", default_model_id=1))
    return engine, sessions


async def _make_run(
    sessions: async_sessionmaker,
    *,
    session_id: str,
    thread_id: str | None,
    parent_run_id: str | None = None,
    workspace_mode: str = AgentWorkspaceMode.SHARED.value,
    claim: bool = True,
    allow_thread_queue: bool = False,
) -> AgentRun:
    async with sessions.begin() as db:
        if await db.get(AgentSession, session_id) is None:
            db.add(
                AgentSession(
                    id=session_id,
                    owner_id=1,
                    agent_id=1,
                    thread_id=thread_id or f"t-{session_id}",
                    title=session_id,
                )
            )
        run = await create_run(
            db,
            1,
            input_text="run code",
            agent_id=1,
            session_id=session_id,
            thread_id=thread_id,
            parent_run_id=parent_run_id,
            workspace_mode=workspace_mode,
            allow_thread_queue=allow_thread_queue,
            agent_config_version=1,
            agent_system_prompt="",
            agent_temperature=Decimal("1"),
            agent_max_output_tokens=None,
            agent_builtin_capabilities=[BuiltinCapability.CODE_EXECUTION.value],
        )
        if claim:
            run = await claim_run(db, run.id)
    return run


@pytest.mark.anyio
async def test_write_ahead_provisioning_and_hard_admission_rejects_when_full(tmp_path: Path) -> None:
    """create_session_sandbox 前 DB 必已落盘 PROVISIONING 行；满额且无可驱逐空闲容器时硬拒绝（RATE_LIMITED）绝不软突发放行。"""
    engine, sessions = await _setup_db(tmp_path)
    observed_during_create: list[tuple[str, str | None]] = []

    async def _inspect_ledger(*, scope_key: str, lease_id: int | None) -> None:
        async with sessions() as db:
            row = await db.scalar(select(SandboxLease).where(SandboxLease.scope_key == scope_key))
            assert row is not None
            assert row.id == lease_id
            assert row.state == SandboxLeaseState.PROVISIONING
            assert row.provisioning_token is not None
            assert row.provisioning_started_at is not None
            observed_during_create.append((row.state, row.sandbox_id))

    ws_root = tmp_path / "ws"
    backend = _LedgerFakeBackend(ws_root=ws_root, on_create=_inspect_ledger)
    class _ShortWaitCodeSandboxSettings(CodeSandboxSettings):
        admission_wait_seconds: float = 0.1

    cs = _ShortWaitCodeSandboxSettings(
        backend="opensandbox",
        service_url="http://sandbox:8090",
        max_active_containers=1,
        workspace_volume="y-point-workspaces",
        workspace_dir=str(ws_root),
    )
    settings = AppSettings(artifact=ArtifactStorageSettings(), code_sandbox=cs)
    manager = SandboxSessionManager(backend=backend, settings=settings)
    try:
        run_a = await _make_run(sessions, session_id="s-a", thread_id="t-a")
        run_b = await _make_run(sessions, session_id="s-b", thread_id="t-b")

        handle_a = await manager.acquire_for_run(sessions, run_a, settings, hydrate=False)
        assert observed_during_create == [(SandboxLeaseState.PROVISIONING, None)]
        assert backend.created_lease_ids == [handle_a.lease_id]

        # run_a 正在运行且占用全部 1 个槽位 -> run_b 必须硬拒绝 RATE_LIMITED，不得调用第二次 create_session_sandbox
        with pytest.raises(SandboxExecutionError) as exc_info:
            await manager.acquire_for_run(sessions, run_b, settings, hydrate=False)
        assert exc_info.value.failure_code == RunCallFailure.RATE_LIMITED
        assert len(backend.created_lease_ids) == 1

        # 将 run_a 置为 COMPLETED，并新增一个 QUEUED 运行与一个 RUNNING 的 isolated 子运行：
        # _is_lease_busy 应判定父会话租约为空闲可驱逐，允许 run_b 驱逐 run_a 后顺利准入
        async with sessions.begin() as db:
            row_a = await db.get(AgentRun, run_a.id)
            assert row_a is not None
            row_a.state = RunState.COMPLETED
        await manager.close_run(run_a.id)
        await _make_run(sessions, session_id="s-a", thread_id="t-a", claim=False, allow_thread_queue=True)
        await _make_run(
            sessions,
            session_id="s-a",
            thread_id=None,
            parent_run_id=run_a.id,
            workspace_mode=AgentWorkspaceMode.ISOLATED.value,
            claim=True,
        )

        handle_b = await manager.acquire_for_run(sessions, run_b, settings, hydrate=False)
        assert handle_b.compute.instance_id == "sbx-led-2"
        assert handle_a.compute.destroyed is True
    finally:
        await manager.aclose()
        await engine.dispose()


@pytest.mark.anyio
async def test_provisioning_timeout_and_cancel_rollback_and_cleanup_leak(tmp_path: Path) -> None:
    """Sandbox.create 超时或协程被 CancelledError 中断时，PROVISIONING 账本在 shield 下回退且触发 cleanup_provisioning_leak。"""
    engine, sessions = await _setup_db(tmp_path)
    ws_root = tmp_path / "ws"
    settings = AppSettings(
        artifact=ArtifactStorageSettings(),
        code_sandbox=CodeSandboxSettings(
            backend="opensandbox",
            service_url="http://sandbox:8090",
            workspace_volume="y-point-workspaces",
            workspace_dir=str(ws_root),
        ),
    )

    # Case 1: 超时异常
    async def _raise_timeout(*, scope_key: str, lease_id: int | None) -> None:
        del scope_key, lease_id
        raise TimeoutError("opensandbox create timeout")

    backend1 = _LedgerFakeBackend(ws_root=ws_root, on_create=_raise_timeout)
    manager1 = SandboxSessionManager(backend=backend1, settings=settings)
    try:
        run1 = await _make_run(sessions, session_id="s-timeout", thread_id="t-timeout")
        with pytest.raises(TimeoutError):
            await manager1.acquire_for_run(sessions, run1, settings, hydrate=False)

        scope1 = resolve_sandbox_scope(run1)
        async with sessions() as db:
            row1 = await db.scalar(select(SandboxLease).where(SandboxLease.scope_key == scope1.scope_key))
            assert row1 is not None
            assert row1.state == SandboxLeaseState.DESTROYED
            assert row1.provisioning_token is None
            assert row1.sandbox_id is None
        assert len(backend1.cleanup_calls) == 1
        assert backend1.cleanup_calls[0][1] == scope1.scope_key
    finally:
        await manager1.aclose()

    # Case 2: CancelledError
    entered = asyncio.Event()

    async def _block_forever(*, scope_key: str, lease_id: int | None) -> None:
        del scope_key, lease_id
        entered.set()
        await asyncio.sleep(60)

    backend2 = _LedgerFakeBackend(ws_root=ws_root, on_create=_block_forever)
    manager2 = SandboxSessionManager(backend=backend2, settings=settings)
    try:
        run2 = await _make_run(sessions, session_id="s-cancel", thread_id="t-cancel")
        task = asyncio.create_task(manager2.acquire_for_run(sessions, run2, settings, hydrate=False))
        await entered.wait()
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task

        scope2 = resolve_sandbox_scope(run2)
        async with sessions() as db:
            row2 = await db.scalar(select(SandboxLease).where(SandboxLease.scope_key == scope2.scope_key))
            assert row2 is not None
            assert row2.state == SandboxLeaseState.DESTROYED
            assert row2.provisioning_token is None
        assert len(backend2.cleanup_calls) == 1
        assert backend2.cleanup_calls[0][1] == scope2.scope_key
    finally:
        await manager2.aclose()
        await engine.dispose()


@pytest.mark.anyio
async def test_isolated_ephemeral_compute_destroyed_immediately_on_close_run(tmp_path: Path) -> None:
    """isolated 子代理（ephemeral_compute=True）在 close_run 时 0 秒销毁远端容器释放槽位，而主会话容器保持 ACTIVE 复用。"""
    engine, sessions = await _setup_db(tmp_path)
    ws_root = tmp_path / "ws"
    backend = _LedgerFakeBackend(ws_root=ws_root)
    settings = AppSettings(
        artifact=ArtifactStorageSettings(),
        code_sandbox=CodeSandboxSettings(
            backend="opensandbox",
            service_url="http://sandbox:8090",
            workspace_volume="y-point-workspaces",
            workspace_dir=str(ws_root),
            idle_ttl_seconds=1200,
        ),
    )
    manager = SandboxSessionManager(backend=backend, settings=settings)
    try:
        parent = await _make_run(sessions, session_id="s-eph", thread_id="t-main")
        child = await _make_run(
            sessions,
            session_id="s-eph",
            thread_id=None,
            parent_run_id=parent.id,
            workspace_mode=AgentWorkspaceMode.ISOLATED.value,
        )

        parent_handle = await manager.acquire_for_run(sessions, parent, settings, hydrate=False)
        child_handle = await manager.acquire_for_run(sessions, child, settings, hydrate=False)
        assert parent_handle.scope.ephemeral_compute is False
        assert child_handle.scope.ephemeral_compute is True

        # 子代理进入 FAILED 后执行 close_run -> 立即销毁容器并置 HIBERNATED(sandbox_id=None)
        async with sessions.begin() as db:
            row = await db.get(AgentRun, child.id)
            assert row is not None
            row.state = RunState.FAILED
        await manager.close_run(child.id)

        assert child_handle.compute.destroyed is True
        async with sessions() as db:
            child_lease = await db.get(SandboxLease, child_handle.lease_id)
            assert child_lease is not None
            assert child_lease.state == SandboxLeaseState.HIBERNATED
            assert child_lease.sandbox_id is None
            assert child_lease.idle_expires_at is None

        # 主会话运行结束后执行 close_run -> 保持 ACTIVE 供后续轮次热复用
        async with sessions.begin() as db:
            row = await db.get(AgentRun, parent.id)
            assert row is not None
            row.state = RunState.COMPLETED
        await manager.close_run(parent.id)
        assert parent_handle.compute.destroyed is False
        async with sessions() as db:
            parent_lease = await db.get(SandboxLease, parent_handle.lease_id)
            assert parent_lease is not None and parent_lease.state == SandboxLeaseState.ACTIVE
    finally:
        await manager.aclose()
        await engine.dispose()


@pytest.mark.anyio
async def test_opensandbox_cold_start_semaphore_metadata_and_warm_pool_governance(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    """验证 OpenSandbox 冷启动信号量限制、y_point_managed/y_point_lease_id 元数据、卷模式关闭死预热池与无卷模式 patch_metadata 闭环。"""
    # 1) 持久化卷模式：关闭死预热池 + 并发信号量 <= 2 + metadata 带 y_point_managed & y_point_lease_id
    in_flight = 0
    max_in_flight = 0
    captured_metas: list[dict[str, str]] = []

    class _FakeSandbox:
        def __init__(self, sid: str) -> None:
            self.id = sid
            self.files = SimpleNamespace(create_directories=AsyncMock())

    async def _slow_create(*args: object, **kwargs: object) -> _FakeSandbox:
        nonlocal in_flight, max_in_flight
        del args
        in_flight += 1
        max_in_flight = max(max_in_flight, in_flight)
        captured_metas.append(dict(kwargs.get("metadata") or {}))  # type: ignore[arg-type]
        try:
            await asyncio.sleep(0.05)
            return _FakeSandbox(f"sbx-sem-{len(captured_metas)}")
        finally:
            in_flight -= 1

    monkeypatch.setattr("app.services.sandbox.backends.opensandbox.Sandbox.create", _slow_create)
    cs_vol = CodeSandboxSettings(
        backend="opensandbox",
        service_url="http://sandbox:8090",
        warm_pool_max_idle=2,
        workspace_volume="y-point-workspaces",
        workspace_dir=str(tmp_path / "ws-vol"),
    )
    backend_vol = OpenSandboxBackend(cs_vol)
    assert await backend_vol._ensure_pool(image=cs_vol.image, cpus=2.0, memory_mib=2048) is None

    await asyncio.gather(
        *(
            backend_vol.provision(
                resolve_mount_plan(
                    tenant_id=1,
                    scope_key=f"t1:u1:session:s-{i}",
                    workspace_mode="shared",
                    settings=cs_vol,
                    backend_capabilities=backend_vol.capabilities,
                ),
                ProvisioningIdentity(
                    deployment_id=backend_vol.deployment_id,
                    tenant_id=1,
                    lease_id=100 + i,
                    generation=1,
                    creation_marker=f"m{i:031d}",
                    scope_key=f"t1:u1:session:s-{i}",
                ),
                ttl_seconds=300,
            )
            for i in range(5)
        )
    )
    assert max_in_flight <= 2
    assert len(captured_metas) == 5
    for meta in captured_metas:
        assert meta["y_point_managed"] == "1"
        assert meta["y_point_lease_id"].isdigit()

    # 2) 无共享卷模式：预热池注入 y_point_pool 元数据，认领后 patch_metadata 清空 y_point_pool 并绑定 y_point_lease_id
    cs_novol = CodeSandboxSettings(
        backend="opensandbox",
        service_url="http://sandbox:8090",
        warm_pool_max_idle=1,
        workspace_volume="",
        workspace_dir="",
    )
    backend_novol = OpenSandboxBackend(cs_novol)
    patched: list[dict[str, str | None]] = []

    async def _fake_patch(patch: dict[str, str | None]) -> None:
        patched.append(dict(patch))

    pool_sbx = SimpleNamespace(
        id="sbx-warm-1",
        files=SimpleNamespace(create_directories=AsyncMock()),
        patch_metadata=_fake_patch,
    )
    fake_pool = SimpleNamespace(acquire=AsyncMock(return_value=pool_sbx))
    monkeypatch.setattr(backend_novol, "_ensure_pool", AsyncMock(return_value=fake_pool))

    spec_with_meta = backend_novol._creation_spec(
        image=cs_novol.image,
        cpus=2.0,
        memory_mib=2048,
        metadata={"y_point_managed": "1", "y_point_pool": "y-point-pool-1"},
    )
    assert spec_with_meta.metadata == {"y_point_managed": "1", "y_point_pool": "y-point-pool-1"}

    warm_plan = resolve_mount_plan(
        tenant_id=1,
        scope_key="t1:u1:session:warm-1",
        workspace_mode="shared",
        settings=cs_novol,
        backend_capabilities=backend_novol.capabilities,
    )
    warm_ident = ProvisioningIdentity(
        deployment_id=backend_novol.deployment_id,
        tenant_id=1,
        lease_id=777,
        generation=1,
        creation_marker="w" * 32,
        scope_key="t1:u1:session:warm-1",
    )
    inst = await backend_novol.provision(warm_plan, warm_ident, ttl_seconds=300)
    assert inst.instance_id == "sbx-warm-1"
    assert len(patched) == 1
    assert patched[0]["y_point_managed"] == "1"
    assert patched[0]["y_point_lease_id"] == "777"
    assert patched[0]["y_point_pool"] == ""


@pytest.mark.anyio
async def test_reconcile_orphan_sandboxes_recovers_stale_provisioning_and_kills_only_ghosts(tmp_path: Path) -> None:
    """控制面对账 GC：回收超时 PROVISIONING 租约，强杀幽灵与失配容器，豁免合法 ACTIVE、活跃预热池与未超时在建容器。"""
    engine, sessions = await _setup_db(tmp_path)
    ws_root = tmp_path / "ws"
    backend = _LedgerFakeBackend(ws_root=ws_root)
    settings = AppSettings(
        artifact=ArtifactStorageSettings(),
        code_sandbox=CodeSandboxSettings(
            backend="opensandbox",
            service_url="http://sandbox:8090",
            workspace_volume="y-point-workspaces",
            workspace_dir=str(ws_root),
        ),
    )
    now = shanghai_now(naive=True)
    now_utc = datetime.now(timezone.utc)

    async with sessions.begin() as db:
        active_lease = SandboxLease(
            scope_key="t1:u1:session:active-1",
            owner_id=1,
            session_id="active-1",
            provider="opensandbox",
            sandbox_id="sbx-active-ok",
            state=SandboxLeaseState.ACTIVE,
            last_active_at=now,
            idle_expires_at=now + timedelta(minutes=10),
        )
        fresh_prov = SandboxLease(
            scope_key="t1:u1:session:prov-fresh",
            owner_id=1,
            session_id="prov-fresh",
            provider="opensandbox",
            sandbox_id=None,
            state=SandboxLeaseState.PROVISIONING,
            provisioning_token="tok-fresh",
            provisioning_started_at=now - timedelta(seconds=10),
            last_active_at=now,
        )
        stale_prov = SandboxLease(
            scope_key="t1:u1:session:prov-stale",
            owner_id=1,
            session_id="prov-stale",
            provider="opensandbox",
            sandbox_id=None,
            state=SandboxLeaseState.PROVISIONING,
            provisioning_token="tok-stale",
            provisioning_started_at=now - timedelta(seconds=300),
            last_active_at=now - timedelta(seconds=300),
        )
        db.add_all([active_lease, fresh_prov, stale_prov])
        await db.flush()
        active_id = active_lease.id
        fresh_id = fresh_prov.id
        stale_id = stale_prov.id

    backend.remote_sandboxes = [
        # 1) 合法 ACTIVE 容器 -> 保留
        {
            "id": "sbx-active-ok",
            "state": "RUNNING",
            "created_at": now_utc - timedelta(minutes=5),
            "metadata": {"y_point_managed": "1", "y_point_lease_id": str(active_id)},
        },
        # 2) 活跃预热池空闲容器 -> 豁免
        {
            "id": "sbx-pool-idle",
            "state": "RUNNING",
            "created_at": now_utc - timedelta(minutes=3),
            "metadata": {"y_point_managed": "1", "y_point_pool": "y-point-default"},
        },
        # 3) 未超时 PROVISIONING 在建容器 -> 豁免
        {
            "id": "sbx-prov-fresh",
            "state": "PENDING",
            "created_at": now_utc - timedelta(seconds=10),
            "metadata": {"y_point_managed": "1", "y_point_lease_id": str(fresh_id)},
        },
        # 4) 对应超时 PROVISIONING 租约的幽灵容器 -> 强杀
        {
            "id": "sbx-prov-stale-ghost",
            "state": "RUNNING",
            "created_at": now_utc - timedelta(seconds=300),
            "metadata": {"y_point_managed": "1", "y_point_lease_id": str(stale_id)},
        },
        # 5) 账本外纯幽灵容器 -> 强杀
        {
            "id": "sbx-untracked-ghost",
            "state": "RUNNING",
            "created_at": now_utc - timedelta(minutes=2),
            "metadata": {"y_point_managed": "1", "y_point_lease_id": "999999"},
        },
        # 6) 与 ACTIVE 租约 sandbox_id 失配的旧重复容器 -> 强杀
        {
            "id": "sbx-active-dup-stale",
            "state": "RUNNING",
            "created_at": now_utc - timedelta(minutes=6),
            "metadata": {"y_point_managed": "1", "y_point_lease_id": str(active_id)},
        },
    ]

    try:
        res = await reconcile_orphan_sandboxes(sessions, backend=backend, settings=settings)
        assert res["stale_provisioning_recovered"] == 1
        assert res["skipped_pool"] == 1
        assert res["skipped_provisioning"] == 1
        assert res["orphans_killed"] == 3
        assert set(backend.killed_remote_ids) == {
            "sbx-prov-stale-ghost",
            "sbx-untracked-ghost",
            "sbx-active-dup-stale",
        }

        async with sessions() as db:
            row_stale = await db.get(SandboxLease, stale_id)
            assert row_stale is not None
            assert row_stale.state == SandboxLeaseState.DESTROYED
            assert row_stale.provisioning_token is None
            row_fresh = await db.get(SandboxLease, fresh_id)
            assert row_fresh is not None and row_fresh.state == SandboxLeaseState.PROVISIONING
    finally:
        await engine.dispose()


@pytest.mark.anyio
async def test_multi_tenant_sandbox_lease_preserves_tenant_id_across_full_lifecycle(tmp_path: Path) -> None:
    """多租户 RLS 回归：tenant_id=2 下预写建租约、续期、存储态登记、isolated 回流与会话销毁全程保留 tenant_id=2。"""
    engine, sessions = await _setup_db(tmp_path)
    ws_root = tmp_path / "ws-mt"
    backend = _LedgerFakeBackend(ws_root=ws_root)
    settings = AppSettings(
        artifact=ArtifactStorageSettings(),
        code_sandbox=CodeSandboxSettings(
            backend="opensandbox",
            service_url="http://sandbox:8090",
            workspace_volume="y-point-workspaces",
            workspace_dir=str(ws_root),
            max_active_containers=4,
        ),
    )
    manager = SandboxSessionManager(backend=backend, settings=settings, owns_backend=False)
    try:
        with tenant_scope(2):
            async with sessions.begin() as db:
                db.add(Admin(id=20, username="t2-user", password="x", role="admin"))
                db.add(AgentConfig(id=20, tenant_id=2, owner_id=20, name="t2-agent", default_model_id=1))
                db.add(AgentSession(id="s-t2", tenant_id=2, owner_id=20, agent_id=20, thread_id="t-t2", title="t2"))
                parent_run = await create_run(
                    db,
                    20,
                    input_text="tenant 2 parent",
                    agent_id=20,
                    session_id="s-t2",
                    thread_id="t-t2",
                    agent_config_version=1,
                    agent_system_prompt="",
                    agent_temperature=Decimal("1"),
                    agent_max_output_tokens=None,
                    agent_builtin_capabilities=[BuiltinCapability.CODE_EXECUTION.value],
                )
                parent_run = await claim_run(db, parent_run.id)

            parent_scope = resolve_sandbox_scope(parent_run)
            assert parent_scope.tenant_id == 2

            # 1) Write-Ahead 预写创建 -> ACTIVE，落库 tenant_id 必须为 2（严禁在 cross_tenant 下静默归 1）
            handle = await manager.acquire_for_run(sessions, parent_run, settings)
            async with sessions() as db:
                lease = await db.get(SandboxLease, handle.lease_id)
                assert lease is not None
                assert lease.tenant_id == 2
                assert lease.state == SandboxLeaseState.ACTIVE

            # 2) 同租户二次获取、续期与纯存储态登记幂等不冲突且保留 tenant_id=2
            await manager.save_synced_inputs(sessions, handle.lease_id, {"a.txt": {"size": 1}}, ttl_seconds=120)
            storage_lease_id = await manager.ensure_storage_lease(sessions, parent_scope)
            assert storage_lease_id == handle.lease_id

            # 3) isolated 子代理在 tenant_id=2 下写入文件并完成后，在 UNSET 作用域下 close_run 也能正确回流并登记父租约
            async with sessions.begin() as db:
                child_run = await create_run(
                    db,
                    20,
                    input_text="tenant 2 isolated child",
                    agent_id=20,
                    session_id="s-t2",
                    parent_run_id=parent_run.id,
                    workspace_mode=AgentWorkspaceMode.ISOLATED.value,
                    agent_config_version=1,
                    agent_system_prompt="",
                    agent_temperature=Decimal("1"),
                    agent_max_output_tokens=None,
                    agent_builtin_capabilities=[BuiltinCapability.CODE_EXECUTION.value],
                )
                child_run = await claim_run(db, child_run.id)
            child_scope = resolve_sandbox_scope(child_run)
            assert child_scope.tenant_id == 2
            child_dir = backend.resolve_workspace_host_dir(child_scope.scope_key)
            assert child_dir is not None
            (child_dir / "output").mkdir(parents=True, exist_ok=True)
            t2_payload = b"from tenant 2 child"
            (child_dir / "output" / "t2-note.md").write_bytes(t2_payload)
            t2_key = uuid4().hex
            await write_bytes_blob(t2_key, t2_payload, settings=settings.artifact)
            manager.register_storage_run(child_run, sessions=sessions, settings=settings, scope=child_scope)
            async with sessions.begin() as db:
                db.add(
                    Artifact(
                        id=str(uuid4()),
                        tenant_id=2,
                        owner_id=20,
                        run_id=child_run.id,
                        publication_key=f"auto:{child_run.id[:8]}:t2-note",
                        filename="t2-note.md",
                        media_type="text/markdown",
                        byte_size=len(t2_payload),
                        sha256=hashlib.sha256(t2_payload).hexdigest(),
                        storage_key=t2_key,
                        source=ArtifactOrigin.GENERATED,
                        visibility=ArtifactVisibility.DELIVERABLE.value,
                        source_path="output/t2-note.md",
                        state=ArtifactState.READY,
                        status=1,
                        is_deleted=0,
                    )
                )
                row = await db.get(AgentRun, child_run.id)
                assert row is not None
                row.state = RunState.COMPLETED

        with unset_tenant_scope():
            # close_run 绝不隐式回写父工作区；显式 commit_isolated_run_deliverables_to_parent 在 UNSET 作用域下也能按子运行 tenant_id=2 正确提交并登记父租约
            await manager.close_run(child_run.id)
            parent_dir = backend.resolve_workspace_host_dir(parent_scope.scope_key)
            assert parent_dir is not None
            assert not (parent_dir / "output" / "t2-note.md").exists()

            commit_res = await commit_isolated_run_deliverables_to_parent(
                sessions,
                child_run.id,
                manager=manager,
                declared_output_paths=["output/t2-note.md"],
                settings=settings,
            )
            assert commit_res is not None and commit_res.committed is True

        assert (parent_dir / "output" / "t2-note.md").read_text(encoding="utf-8") == "from tenant 2 child"

        # 4) 在 tenant_scope(2) 下销毁会话沙箱可精确命中并清理该租约
        await manager.close_run(parent_run.id)
        with tenant_scope(2):
            await destroy_scope_sandbox(sessions, session_id="s-t2", owner_id=20, backend=backend, settings=settings)
            async with sessions() as db:
                lease = await db.get(SandboxLease, handle.lease_id)
                assert lease is not None
                assert lease.tenant_id == 2
                assert lease.state == SandboxLeaseState.DESTROYED
    finally:
        await manager.aclose()
        await engine.dispose()
