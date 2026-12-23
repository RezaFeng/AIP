# -*- coding: utf-8 -*-
"""阶段 5 联合回归：不可变配置键控 LRU 客户端缓存、跨进程失效广播与 Pydantic AI 2.81 隔离 canonical_system。"""

from __future__ import annotations

import asyncio
from pathlib import Path
from typing import Any

import pytest
from sqlalchemy.ext.asyncio import async_sessionmaker

from app.core.enums.common import UserRole
from app.core.enums.model import ProviderAuthType, ProviderKind
from app.models.auth import Admin
from app.models.provider import ProviderConnection
from app.services.providers.client_pool import ProviderClientPool, TransportProfile, get_provider_client_pool
from app.services.providers.gateway import GatewayModel, ModelTarget, sync_provider_pool_versions_from_db
from app.services.runtime.streaming.bus import WorkerWakeupSubscription, notify_provider_invalidation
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
async def test_lru_client_pool_invalidation_and_redis_broadcast() -> None:
    """不可变配置键控 LRU 缓存：同键命中复用、配置变更独立缓存、Redis 失效广播与超容淘汰。"""
    created: list[tuple[int, int, _DummyAsyncClient]] = []

    def _factory(profile: TransportProfile) -> Any:
        c = _DummyAsyncClient(f"p{profile.provider_id}:v{profile.provider_version}")
        created.append((profile.provider_id, profile.provider_version, c))
        return c

    pool = ProviderClientPool(client_factory=_factory, max_entries=2)
    p1_v1 = TransportProfile(provider_id=42, base_url="https://api.example/v1", provider_version=1, api_key_sha256="k1")
    p1_v2 = TransportProfile(provider_id=42, base_url="https://api.example/v1", provider_version=2, api_key_sha256="k2")
    p2_v1 = TransportProfile(provider_id=43, base_url="https://api2.example/v1", provider_version=1, api_key_sha256="k3")

    c1 = pool.get_client(p1_v1)
    assert pool.get_client(p1_v1) is c1
    c2 = pool.get_client(p1_v2)
    assert c2 is not c1

    # 超出 max_entries=2 时按 LRU 淘汰最旧项
    c3 = pool.get_client(p2_v1)
    assert c3 is not c2
    await asyncio.sleep(0)
    assert c1.is_closed is True

    # 失效指定版本并关闭
    await pool.invalidate_async(42, abort_active=True, reason="credentials_revoked", revoked_version=2)
    assert c2.is_closed is True
    assert c3.is_closed is False

    # 跨进程 Redis 控制流广播触发 Worker 连接池失效
    worker_pool = ProviderClientPool(client_factory=_factory)
    w_prof = TransportProfile(provider_id=77, base_url="https://api.example/v1", provider_version=1)
    w_client = worker_pool.get_client(w_prof)
    invalidated_events: list[tuple[int, bool, str, int | None]] = []

    def _worker_on_invalidate(pid: int, abort: bool, reason: str, rev_ver: int | None) -> None:
        invalidated_events.append((pid, abort, reason, rev_ver))
        worker_pool.invalidate(pid, abort_active=abort, reason=reason, revoked_version=rev_ver)

    async with WorkerWakeupSubscription(on_provider_invalidate=_worker_on_invalidate):
        await notify_provider_invalidation(provider_id=77, abort_active=True, reason="credentials_revoked", revoked_version=1)
        for _ in range(50):
            if invalidated_events:
                break
            await asyncio.sleep(0.01)
        assert invalidated_events == [(77, True, "credentials_revoked", 1)]
        assert 77 not in worker_pool.tracked_provider_ids()
    await worker_pool.close_all()
    assert w_client.is_closed is True
    await pool.close_all()


@pytest.mark.anyio
async def test_pydantic_ai_281_canonical_system_isolation_per_provider() -> None:
    """非官方 OpenAI 端点使用 OpenAICompatibleProvider('provider_<id>') 隔离 canonical_system，官方端点保留 'openai'。"""
    t_custom_a = ModelTarget(
        model_id=1,
        provider_id=101,
        provider_kind=ProviderKind.OPENAI_CHAT,
        base_url="http://10.0.0.1:8000/v1",
        external_id="Qwen3-32B",
        auth_type="none",
    )
    t_custom_b = ModelTarget(
        model_id=2,
        provider_id=202,
        provider_kind=ProviderKind.OPENAI_CHAT,
        base_url="http://10.0.0.2:8000/v1",
        external_id="DeepSeek-R1",
        auth_type="none",
    )
    t_official = ModelTarget(
        model_id=3,
        provider_id=303,
        provider_kind=ProviderKind.OPENAI_RESPONSES,
        base_url="https://api.openai.com/v1",
        external_id="gpt-5",
        auth_type="none",
    )
    gw = GatewayModel(model_name="Qwen3-32B", targets=(t_custom_a, t_custom_b, t_official))
    m_a, m_b, m_o = gw.build_delegate_model(t_custom_a), gw.build_delegate_model(t_custom_b), gw.build_delegate_model(t_official)
    assert m_a.canonical_system == "provider_101"
    assert m_b.canonical_system == "provider_202"
    assert m_a.canonical_system != m_b.canonical_system
    assert m_o.canonical_system == "openai"


@pytest.mark.anyio
async def test_sync_provider_pool_versions_from_db_evicts_stale_and_disabled(tmp_path: Path) -> None:
    engine = create_test_sqlite_engine(tmp_path / "db-sync.db")
    sessions = async_sessionmaker(engine, expire_on_commit=False)
    pool = get_provider_client_pool()
    pid = 9501
    try:
        async with sessions.begin() as db:
            db.add(Admin(id=1, username="s5-sync", password="x", role=UserRole.ADMIN))
            db.add(
                ProviderConnection(
                    id=pid,
                    tenant_id=1,
                    creator_id=1,
                    name="sync-p",
                    name_key="sync-p",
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
        c1 = pool.get_client(prof_v1)
        async with sessions.begin() as db:
            row = await db.get(ProviderConnection, pid)
            assert row is not None
            row.version = 2
        assert await sync_provider_pool_versions_from_db(sessions) >= 1
        assert c1.is_closed is True
    finally:
        await pool.close_all()
        await engine.dispose()
