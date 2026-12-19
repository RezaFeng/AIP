# -*- coding: utf-8 -*-
"""阶段 5 联合复审回归：5-P1-01（供应商凭据撤销永久阻断旧版重借与跨进程 API->Worker 广播）、5-P2-02/S-04（Worker 记忆投影周期巡检发现与可重复修复）。"""

from __future__ import annotations

from pathlib import Path
from typing import Any

import pytest
from sqlalchemy import delete, select
from sqlalchemy.ext.asyncio import async_sessionmaker

from app.core.enums.common import UserRole
from app.core.enums.memory import MemoryItemOrigin, MemoryKind, MemoryScopeKind, MemorySourceState, MemorySourceType
from app.core.enums.model import ProviderAuthType
from app.core.settings import AppSettings, CodeSandboxSettings, MemorySettings
from app.core.tenant import tenant_scope
from app.models.auth import Admin
from app.models.memory import MemoryEvidence, MemoryJob, MemoryProjection
from app.services.memory.hooks import build_memory_deps, build_memory_runtime_settings
from app.services.memory.jobs import drain_memory_jobs
from app.services.memory.protocols import NullMemoryModelResolver, ScopeKey
from app.services.memory.service import write_memory
from app.services.memory.store_pg import EvidenceRef, MemoryWriteCommand, get_or_create_scope
from app.services.providers.client_pool import ClientRevokedError, ProviderClientPool, TransportProfile
from app.services.runs.streaming.bus import WorkerWakeupSubscription, notify_provider_invalidation
from app.services.sandbox.sessions import SandboxSessionManager
from app.worker import _build_maintenance_tasks, run_periodic_memory_reconcile_tick
from tests.support.v2 import create_test_sqlite_engine


class _DummyAsyncClient:
    def __init__(self, label: str) -> None:
        self.label = label
        self.is_closed = False
        self.close_calls = 0

    async def aclose(self) -> None:
        self.is_closed = True
        self.close_calls += 1


@pytest.mark.anyio
async def test_5_p1_01_revoked_version_cannot_be_reborrowed_and_propagates_to_worker() -> None:
    """5-P1-01：普通变更优雅排空；凭据撤销立即中止旧版且永久拒绝重借旧版；跨进程控制流传播使 Worker 连接池同步生效。"""
    created: list[tuple[int, int, _DummyAsyncClient]] = []

    def _factory(profile: TransportProfile) -> Any:
        c = _DummyAsyncClient(f"p{profile.provider_id}:v{profile.provider_version}")
        created.append((profile.provider_id, profile.provider_version, c))
        return c

    pool = ProviderClientPool(client_factory=_factory)
    prof_v1 = TransportProfile(provider_id=42, base_url="https://api.example/v1", provider_version=1)
    prof_v2 = TransportProfile(provider_id=42, base_url="https://api.example/v1", provider_version=2)

    # 1) 普通配置变更（abort_active=False）：在途 v1 租约优雅排空，不被强行中止
    async with pool.borrow(prof_v1) as lease_v1:
        assert lease_v1.is_aborted is False
        await pool.invalidate_async(42, abort_active=False, reason="config_changed")
        assert lease_v1.is_aborted is False
        assert lease_v1.client.is_closed is False
        async with pool.borrow(prof_v2) as lease_v2:
            assert lease_v2.client is not lease_v1.client
            assert lease_v2.is_aborted is False
    # v1 释放后自动关闭
    assert created[0][2].is_closed is True

    # 2) 凭据撤销（abort_active=True）：在途 v2 立即中止并关闭，且同进程绝不可再次借出 v2 或更旧的 v1！
    aborted_reasons: list[str] = []
    async with pool.borrow(
        prof_v2,
        auth_type=ProviderAuthType.BEARER.value,
        auth_config={},
        encrypted_credentials=None,
    ) as active_v2:
        active_v2.register_abort_callback(aborted_reasons.append)
        await pool.invalidate_async(42, abort_active=True, reason="credentials_revoked")
        assert active_v2.is_aborted is True
        assert aborted_reasons == ["credentials_revoked"]
        assert active_v2.client.is_closed is True

    # 同进程尝试重借已撤销的 v2 / v1 客户端或签名器：必须立即抛出 ClientRevokedError，绝不重建旧客户端
    count_before = len(created)
    with pytest.raises(ClientRevokedError):
        async with pool.borrow(prof_v2):
            pass
    with pytest.raises(ClientRevokedError):
        async with pool.borrow(prof_v1):
            pass
    with pytest.raises(ClientRevokedError):
        pool.get_signer(42, ProviderAuthType.BEARER.value, {}, None, provider_version=2)
    assert len(created) == count_before

    # 新版本 v3 必须可以正常借用
    prof_v3 = TransportProfile(provider_id=42, base_url="https://api.example/v1", provider_version=3)
    async with pool.borrow(prof_v3) as lease_v3:
        assert lease_v3.is_aborted is False
        assert lease_v3.provider_version == 3

    # 3) 跨进程 API -> Worker 广播传播：独立 Worker 池经 WorkerWakeupSubscription 收到控制指令后同步阻断旧版
    worker_pool = ProviderClientPool(client_factory=_factory)
    w_prof_v1 = TransportProfile(provider_id=77, base_url="https://api.example/v1", provider_version=1)
    w_prof_v2 = TransportProfile(provider_id=77, base_url="https://api.example/v1", provider_version=2)
    worker_aborts: list[str] = []

    def _worker_on_invalidate(pid: int, abort: bool, reason: str, rev_ver: int | None) -> None:
        worker_pool.invalidate(pid, abort_active=abort, reason=reason, revoked_version=rev_ver)

    async with WorkerWakeupSubscription(redis_enabled=False, on_provider_invalidate=_worker_on_invalidate) as sub:
        async with worker_pool.borrow(w_prof_v1) as w_lease:
            w_lease.register_abort_callback(worker_aborts.append)
            # 模拟 API 进程触发本地/总线广播
            await notify_provider_invalidation(
                provider_id=77,
                abort_active=True,
                reason="credentials_revoked",
                revoked_version=1,
                redis_enabled=False,
            )
            assert w_lease.is_aborted is True
            assert worker_aborts == ["credentials_revoked"]

        # 亦验证 Redis 控制流字段解码路径（跨进程真实帧格式）
        sub._handle_control_fields(
            "1700000000000-0",
            {
                b"action": b"provider_invalidate",
                b"provider_id": b"77",
                b"abort_active": b"1",
                b"reason": b"provider_deactivated",
                b"revoked_version": b"2",
            },
        )

    with pytest.raises(ClientRevokedError):
        async with worker_pool.borrow(w_prof_v1):
            pass
    with pytest.raises(ClientRevokedError):
        async with worker_pool.borrow(w_prof_v2):
            pass


@pytest.mark.anyio
async def test_5_p2_02_worker_periodic_memory_reconcile_discovers_and_repairs_without_recall(tmp_path: Path) -> None:
    """5-P2-02 + S-04：Worker 周期巡检在零在线召回下发现整行缺失与反复漂移的记忆投影并修复，同时清理已撤回证据的孤儿投影。"""
    engine = create_test_sqlite_engine(tmp_path / "stage5-p2-02.db")
    sessions = async_sessionmaker(engine, expire_on_commit=False)
    try:
        mem_settings = build_memory_runtime_settings(MemorySettings(enabled=True))
        deps = build_memory_deps(
            sessions=sessions,
            dialect_name="sqlite",
            settings=mem_settings,
            model_resolver=NullMemoryModelResolver(),
        )

        # 1) 验证 Worker 生产维护任务清单已挂载 memory_projections_reconcile
        dummy_backend = type("_B", (), {"backend_name": "bwrap", "supports_persistent_workspace_volumes": False})()
        app_settings = AppSettings(
            memory=MemorySettings(enabled=True),
            code_sandbox=CodeSandboxSettings(enabled=False),
        )
        sbx_mgr = SandboxSessionManager(backend=dummy_backend, settings=app_settings)
        maint_tasks = _build_maintenance_tasks(settings=app_settings, sandbox_manager=sbx_mgr, memory_deps=deps)
        assert any(t.name == "memory_projections_reconcile" and t.scope == "cluster" for t in maint_tasks)

        # 2) 写入一条有效记忆并首次排空索引，生成正常投影
        with tenant_scope(1):
            async with sessions.begin() as db:
                db.add(Admin(id=1, username="s5-u1", password="x", role=UserRole.ADMIN))
                scope = await get_or_create_scope(
                    db,
                    1,
                    ScopeKey(MemoryScopeKind.PERSONAL, "user:1"),
                    owner_user_id=1,
                )
                written = await write_memory(
                    db,
                    scope,
                    MemoryWriteCommand(
                        kind=MemoryKind.PREFERENCE.value,
                        subject="输出语言",
                        content="用户偏好简洁中文回答，每次技术答复优先给结论再给步骤",
                        pref_key="lang",
                    ),
                    origin=MemoryItemOrigin.MANUAL,
                    long_term=True,
                    actor_user_id=1,
                    agent_id=None,
                    evidence=(EvidenceRef(MemorySourceType.MANUAL.value, "m-1", None),),
                    generation=mem_settings.index_generation,
                )
                assert written.item is not None
                item_id = written.item.id

        await drain_memory_jobs(deps)

        with tenant_scope(1):
            async with sessions() as db:
                proj = await db.scalar(select(MemoryProjection).where(MemoryProjection.item_id == item_id))
                assert proj is not None

        # 3) 人为删除整行投影并清空全部 MemoryJob，在零在线召回下触发 Worker 周期巡检 -> 必须发现并重建投影
        for _round in range(2):
            with tenant_scope(1):
                async with sessions.begin() as db:
                    await db.execute(delete(MemoryProjection).where(MemoryProjection.item_id == item_id))
                    await db.execute(delete(MemoryJob))

            summary = await run_periodic_memory_reconcile_tick(deps, max_tenants_per_tick=5, chunk_size=10, max_chunks_per_tenant=2)
            assert summary["tenants_scanned"] >= 1
            assert summary["enqueued_upserts"] >= 1

            await drain_memory_jobs(deps)
            with tenant_scope(1):
                async with sessions() as db:
                    rebuilt = await db.scalar(select(MemoryProjection).where(MemoryProjection.item_id == item_id))
                    assert rebuilt is not None

        # 4) 撤回该条目的全部证据 -> 周期巡检必须识别为孤儿投影并入队删除
        with tenant_scope(1):
            async with sessions.begin() as db:
                ev = await db.scalar(select(MemoryEvidence).where(MemoryEvidence.item_id == item_id))
                assert ev is not None
                ev.source_state = MemorySourceState.WITHDRAWN.value
                await db.execute(delete(MemoryJob))

        summary_orphan = await run_periodic_memory_reconcile_tick(deps, max_tenants_per_tick=5, chunk_size=10, max_chunks_per_tenant=2)
        assert summary_orphan["enqueued_deletes"] >= 1
        await drain_memory_jobs(deps)
        with tenant_scope(1):
            async with sessions() as db:
                deleted_proj = await db.scalar(
                    select(MemoryProjection).where(MemoryProjection.item_id == item_id, MemoryProjection.is_deleted == 0)
                )
                assert deleted_proj is None
    finally:
        await engine.dispose()
