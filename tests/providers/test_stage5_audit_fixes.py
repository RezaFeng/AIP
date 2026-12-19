# -*- coding: utf-8 -*-
"""阶段 5 联合复审回归：5-P1-01（供应商凭据撤销永久阻断旧版重借与跨进程 API->Worker 广播）、5-P2-02/S-04（Worker 记忆投影周期巡检发现与可重复修复）。"""

from __future__ import annotations

from pathlib import Path
from typing import Any
from uuid import uuid4

import pytest
from sqlalchemy import delete, select, text
from sqlalchemy.engine import make_url
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker, create_async_engine

from app.core.config import get_config
from app.core.enums.common import UserRole
from app.core.enums.memory import MemoryItemOrigin, MemoryKind, MemoryScopeKind, MemorySourceState, MemorySourceType
from app.core.enums.model import ProviderAuthType, ProviderKind
from app.core.settings import AppSettings, CodeSandboxSettings, MemorySettings
from app.core.tenant import tenant_scope
from app.models.auth import Admin
from app.models.base import Base
from app.models.memory import MemoryEvidence, MemoryJob, MemoryProjection
from app.models.provider import ProviderConnection
from app.services.memory.hooks import build_memory_deps, build_memory_runtime_settings
from app.services.memory.jobs import drain_memory_jobs
from app.services.memory.protocols import (
    EmbeddingBatch,
    NullMemoryModelResolver,
    ResolvedMemoryModels,
    ScopeKey,
)
from app.services.memory.service import write_memory
from app.services.memory.store_pg import EvidenceRef, MemoryWriteCommand, get_or_create_scope
from app.services.providers.client_pool import (
    ClientRevokedError,
    ProviderClientPool,
    TransportProfile,
    get_provider_client_pool,
)
from app.services.providers.gateway import (
    sync_provider_pool_versions_from_db,
    verify_provider_target_fresh,
)
from app.services.runtime.streaming.bus import WorkerWakeupSubscription, notify_provider_invalidation
from app.services.sandbox.lifecycle import SandboxSessionManager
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

    # 1) R6：普通配置变更（abort_active=False）必须在 v2 尚未首次借用前即永久阻断旧版 v1 的新借用与签名，同时允许已在途 v1 租约优雅排空
    async with pool.borrow(
        prof_v1,
        auth_type=ProviderAuthType.BEARER.value,
        auth_config={},
        encrypted_credentials=None,
    ) as lease_v1:
        assert lease_v1.is_aborted is False
        await pool.invalidate_async(42, abort_active=False, reason="config_changed")
        assert lease_v1.is_aborted is False
        assert lease_v1.client.is_closed is False

        # 在 v2 尚未借用前，尝试再次借用或签名旧版 v1 必须立即被阻断（ClientRevokedError），绝不重建旧版客户端
        count_before_reborrow = len(created)
        with pytest.raises(ClientRevokedError):
            async with pool.borrow(prof_v1):
                pass
        with pytest.raises(ClientRevokedError):
            pool.get_client(prof_v1)
        with pytest.raises(ClientRevokedError):
            pool.get_signer(42, ProviderAuthType.BEARER.value, {}, None, provider_version=1)
        assert len(created) == count_before_reborrow

        # 新版本 v2 正常借用；且迟到乱序的旧版本失效事件（revoked_version=1）绝不可误伤活跃 v2
        async with pool.borrow(prof_v2) as lease_v2:
            assert lease_v2.client is not lease_v1.client
            assert lease_v2.is_aborted is False
            await pool.invalidate_async(42, abort_active=True, reason="late_old_event", revoked_version=1)
            assert lease_v2.is_aborted is False
            assert lease_v2.client.is_closed is False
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


@pytest.mark.slow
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


@pytest.mark.slow
@pytest.mark.anyio
async def test_r11_worker_db_authority_reconciles_stale_provider_after_missed_redis_window(tmp_path: Path) -> None:
    """R11：Redis 控制流断连超窗（>60s 或 >64 条）或漏播时，Worker 借助 DB 权威版本对账与借前校验立即中止旧版并拒借陈旧目标。"""
    engine = create_test_sqlite_engine(tmp_path / "stage5-r11-db-sync.db")
    sessions = async_sessionmaker(engine, expire_on_commit=False)
    pool = get_provider_client_pool()
    pid = 9501
    try:
        async with sessions.begin() as db:
            db.add(Admin(id=1, username="s5-r11", password="x", role=UserRole.ADMIN))
            db.add(
                ProviderConnection(
                    id=pid,
                    tenant_id=1,
                    creator_id=1,
                    name="r11-provider",
                    name_key="r11-provider",
                    kind=ProviderKind.OPENAI_CHAT.value,
                    base_url="https://api.example/v1",
                    auth_type=ProviderAuthType.BEARER.value,
                    auth_config={},
                    status=1,
                    version=1,
                    is_deleted=0,
                )
            )

        prof_v1 = TransportProfile(provider_id=pid, base_url="https://api.example/v1", provider_version=1)
        prof_v2 = TransportProfile(provider_id=pid, base_url="https://api.example/v1", provider_version=2)

        # 1) Worker 池借用 v1 并模拟 API 进程直接把 DB 升到 v2（全程无 Redis 广播）
        aborted: list[str] = []
        async with pool.borrow(prof_v1) as active_v1:
            active_v1.register_abort_callback(aborted.append)
            async with sessions.begin() as db:
                row = await db.get(ProviderConnection, pid)
                assert row is not None
                row.version = 2

            # 控制流重连 / 周期对账触发 sync_provider_pool_versions_from_db -> 立即中止在途 v1 并抬升版本水位
            invalidated = await sync_provider_pool_versions_from_db(sessions)
            assert invalidated >= 1
            assert active_v1.is_aborted is True
            assert aborted == ["provider_version_db_sync"]

        with pytest.raises(ClientRevokedError):
            async with pool.borrow(prof_v1):
                pass
        # 新版本 v2 放行
        await verify_provider_target_fresh(pid, 2, sessions=sessions)
        async with pool.borrow(prof_v2) as lease_v2:
            assert lease_v2.provider_version == 2

        # 2) 冷 Worker 持有陈旧目标（DB 已被停用或升至 v3）：借前 verify_provider_target_fresh 立即拒绝
        async with sessions.begin() as db:
            row = await db.get(ProviderConnection, pid)
            assert row is not None
            row.version = 3
        with pytest.raises(ClientRevokedError):
            await verify_provider_target_fresh(pid, 2, sessions=sessions)

        # 3) 验证 WorkerWakeupSubscription 在断连重连时触发 on_control_resync 回调
        resync_hits: list[int] = []
        sub = WorkerWakeupSubscription(redis_enabled=False, on_control_resync=lambda: resync_hits.append(1))
        sub._dispatch_control_resync()
        assert resync_hits == [1]
    finally:
        await pool.close_all(drain_timeout_seconds=0.1)
        await engine.dispose()


def _pg_urls(db_name: str) -> tuple[str, str] | None:
    raw = get_config().database_url
    try:
        parsed = make_url(raw)
    except Exception:
        return None
    if not parsed.drivername.startswith("postgresql"):
        return None
    return (
        parsed.set(database="postgres").render_as_string(hide_password=False),
        parsed.set(database=db_name).render_as_string(hide_password=False),
    )


class _DeterministicEmbedder:
    embedding_key = "test-emb-v1:4"
    dimensions = 4

    async def embed(self, texts: Any, *, input_type: str = "document") -> EmbeddingBatch:
        del input_type
        vecs = tuple((0.25, 0.5, 0.75, 1.0) for _ in texts)
        return EmbeddingBatch(vectors=vecs, embedding_key=self.embedding_key)


class _StaticEmbedResolver:
    def __init__(self) -> None:
        self._embedder = _DeterministicEmbedder()

    async def resolve(self, tenant_id: int, *, background: bool = False) -> ResolvedMemoryModels:
        del tenant_id, background
        return ResolvedMemoryModels(embedder=self._embedder)


@pytest.mark.slow
@pytest.mark.anyio
async def test_pg16_r12_periodic_reconcile_repairs_null_native_pg_vector_column() -> None:
    """R12（真实 PG16 + pgvector）：当 embedding_json 与 embedding_key 完好但原生 vector 列 embedding 为 NULL 时，周期巡检必须零在线召回发现并修复。"""
    db_name = f"yp_r12_pgvec_{uuid4().hex[:10]}"
    urls = _pg_urls(db_name)
    if urls is None:
        pytest.skip("当前环境未配置 PostgreSQL 连接，跳过 PG16 原生 vector 巡检修复验证")
    admin_url, test_url = urls
    admin_engine = create_async_engine(admin_url, isolation_level="AUTOCOMMIT")
    async with admin_engine.connect() as conn:
        await conn.execute(text(f"CREATE DATABASE \"{db_name}\" TEMPLATE template0 ENCODING 'UTF8'"))
    test_engine = create_async_engine(test_url)
    sessions = async_sessionmaker(test_engine, expire_on_commit=False, class_=AsyncSession)
    try:
        async with test_engine.begin() as conn:
            await conn.execute(text("CREATE EXTENSION IF NOT EXISTS vector"))
            await conn.run_sync(Base.metadata.create_all)

        mem_settings = build_memory_runtime_settings(MemorySettings(enabled=True))
        deps = build_memory_deps(
            sessions=sessions,
            dialect_name="postgresql",
            settings=mem_settings,
            model_resolver=_StaticEmbedResolver(),
        )

        with tenant_scope(1):
            async with sessions.begin() as db:
                db.add(Admin(id=1, username="r12-pg-u1", password="x", role=UserRole.ADMIN))
                await db.flush()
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
                        subject="代码风格",
                        content="保持强类型约束与单一真相源，禁止重复实现",
                        pref_key="coding_style",
                    ),
                    origin=MemoryItemOrigin.MANUAL,
                    long_term=True,
                    actor_user_id=1,
                    agent_id=None,
                    evidence=(EvidenceRef(MemorySourceType.MANUAL.value, "m-r12", None),),
                    generation=mem_settings.index_generation,
                )
                assert written.item is not None
                item_id = written.item.id

        await drain_memory_jobs(deps)

        # 确认初始投影三列均完整，随后人为仅置空 PG 原生 vector 列 embedding（保留 embedding_json 与 embedding_key 完好）
        with tenant_scope(1):
            async with sessions.begin() as db:
                before_row = (
                    await db.execute(
                        text(
                            "SELECT embedding IS NOT NULL, embedding_json IS NOT NULL, embedding_key "
                            "FROM yp_memory_projection WHERE item_id = :iid"
                        ),
                        {"iid": item_id},
                    )
                ).one()
                assert before_row[0] is True
                assert before_row[1] is True
                assert before_row[2] == "test-emb-v1:4"

                await db.execute(
                    text("UPDATE yp_memory_projection SET embedding = NULL WHERE item_id = :iid"),
                    {"iid": item_id},
                )
                await db.execute(delete(MemoryJob))

        # 零在线召回，直接运行周期对账巡检 -> 必须发现原生 vector 列为 NULL 并入队修复
        summary = await run_periodic_memory_reconcile_tick(deps, max_tenants_per_tick=5, chunk_size=10, max_chunks_per_tenant=2)
        assert summary["enqueued_upserts"] >= 1

        await drain_memory_jobs(deps)
        with tenant_scope(1):
            async with sessions() as db:
                repaired = (
                    await db.execute(
                        text("SELECT embedding IS NOT NULL, embedding_key FROM yp_memory_projection WHERE item_id = :iid"),
                        {"iid": item_id},
                    )
                ).one()
                assert repaired[0] is True
                assert repaired[1] == "test-emb-v1:4"
    finally:
        await test_engine.dispose()
        async with admin_engine.connect() as conn:
            await conn.execute(
                text(
                    "SELECT pg_terminate_backend(pid) FROM pg_stat_activity "
                    "WHERE datname = :db_name AND pid <> pg_backend_pid()"
                ),
                {"db_name": db_name},
            )
            await conn.execute(text(f'DROP DATABASE IF EXISTS "{db_name}"'))
        await admin_engine.dispose()
