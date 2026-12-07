# -*- coding: utf-8 -*-

"""验证出站域名解析单一策略、单次异步 DNS 校验以及锁外校验顺序。"""

import asyncio
from pathlib import Path

import httpx
import pytest
from cryptography.fernet import Fernet
from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine

from app.core.config import get_config
from app.core.security import get_current_admin
from app.db.session import get_db_session
from app.main import app
from app.models.auth import Admin
from app.models.base import Base
import app.services.mcp.connections as mcp_connections
from app.services.mcp.outbound_policy import McpEndpointDenied, async_resolve_mcp_endpoint, resolve_mcp_endpoint


def test_outbound_policy_private_network_and_cidr_rules(monkeypatch: pytest.MonkeyPatch) -> None:
    """出站策略默认放行内网地址、支持开关与 CIDR 过滤，且始终硬拒绝链路本地等危险网段。"""
    config = get_config()
    monkeypatch.setattr(config, "MCP_ALLOW_PRIVATE_NETWORKS", True)
    monkeypatch.setattr(config, "MCP_ALLOWED_PRIVATE_CIDRS", [])

    monkeypatch.setattr(
        "app.services.mcp.outbound_policy.socket.getaddrinfo",
        lambda host, port, type=0: [(0, 0, 0, "", ("169.254.169.254", port))],
    )
    with pytest.raises(McpEndpointDenied, match="禁止访问"):
        resolve_mcp_endpoint("https://metadata.example/mcp", settings=config.to_mcp_settings())

    monkeypatch.setattr(
        "app.services.mcp.outbound_policy.socket.getaddrinfo",
        lambda host, port, type=0: [(0, 0, 0, "", ("192.168.1.20", port))],
    )
    assert resolve_mcp_endpoint("http://internal.example/mcp", settings=config.to_mcp_settings()) == "192.168.1.20"
    assert asyncio.run(async_resolve_mcp_endpoint("http://internal.example/mcp", settings=config.to_mcp_settings())) == "192.168.1.20"

    monkeypatch.setattr(config, "MCP_ALLOW_PRIVATE_NETWORKS", False)
    with pytest.raises(McpEndpointDenied, match="内网访问未启用"):
        resolve_mcp_endpoint("http://internal.example/mcp", settings=config.to_mcp_settings())

    monkeypatch.setattr(config, "MCP_ALLOWED_PRIVATE_CIDRS", ["10.0.0.0/8"])
    with pytest.raises(McpEndpointDenied, match="允许的网段范围内"):
        resolve_mcp_endpoint("http://internal.example/mcp", settings=config.to_mcp_settings())

    monkeypatch.setattr(
        "app.services.mcp.outbound_policy.socket.getaddrinfo",
        lambda host, port, type=0: [(0, 0, 0, "", ("10.1.2.3", port))],
    )
    mcp_settings = config.to_mcp_settings()
    assert resolve_mcp_endpoint("https://internal.example/mcp", settings=mcp_settings) == "10.1.2.3"
    assert asyncio.run(async_resolve_mcp_endpoint("https://internal.example/mcp", settings=mcp_settings)) == "10.1.2.3"


def test_mcp_connection_api_resolves_dns_once_async_before_lock(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """创建和更新 MCP 连接时仅在线程池解析一次 DNS，且更新路由在加行锁前完成解析。"""
    events: list[str] = []
    threads_used: list[object] = []

    def fake_resolve(url: str, **_kwargs) -> str:
        import threading

        events.append("dns")
        threads_used.append(threading.get_ident())
        return "93.184.216.34"

    original_owned = mcp_connections.owned_connection

    async def tracked_owned(db, connection_id: int, owner_id: int, *, lock: bool = False):
        events.append(f"owned:lock={lock}")
        return await original_owned(db, connection_id, owner_id, lock=lock)

    monkeypatch.setattr(get_config(), "CREDENTIAL_ENCRYPTION_KEY", Fernet.generate_key().decode())
    monkeypatch.setattr("app.services.mcp.outbound_policy.resolve_mcp_endpoint", fake_resolve)
    monkeypatch.setattr("app.api.v1.mcp_connections.owned_connection", tracked_owned)

    async def exercise() -> None:
        engine = create_async_engine(f"sqlite+aiosqlite:///{tmp_path / 'outbound.db'}")
        sessions = async_sessionmaker(engine, expire_on_commit=False)
        actor = Admin(id=1, username="dns-owner", password="unused", role="user")

        async def session_override():
            async with sessions() as db:
                yield db

        app.dependency_overrides[get_current_admin] = lambda: actor
        app.dependency_overrides[get_db_session] = session_override
        try:
            async with engine.begin() as conn:
                await conn.run_sync(Base.metadata.create_all)
            async with sessions.begin() as db:
                db.add(actor)
            main_thread = __import__("threading").get_ident()
            async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://test") as client:
                created = await client.post(
                    "/api/v1/mcp-connections",
                    json={"name": "conn-a", "transport": "streamable_http", "url": "https://mcp.example.com/mcp"},
                )
                assert created.status_code == 201, created.text
                assert events == ["dns"]
                assert threads_used[0] != main_thread

                cid = created.json()["data"]["id"]
                events.clear()
                threads_used.clear()
                updated = await client.put(
                    f"/api/v1/mcp-connections/{cid}",
                    json={
                        "expected_version": 1,
                        "name": "conn-a-v2",
                        "transport": "streamable_http",
                        "url": "https://mcp.example.com/mcp",
                        "bearer_token": "tok-1",
                        "auth_type": "bearer",
                        "enabled": True,
                        "share_credentials": False,
                    },
                )
                assert updated.status_code == 200, updated.text
                assert events == ["owned:lock=False", "dns", "owned:lock=True"]
                assert threads_used[0] != main_thread
        finally:
            app.dependency_overrides.clear()
            await engine.dispose()

    asyncio.run(exercise())


def test_credentials_for_reuses_prebuilt_config_without_re_resolving(monkeypatch: pytest.MonkeyPatch) -> None:
    """credentials_for 传入已装配 config 时不会再次触发 DNS 解析。"""
    calls = 0

    def counting_validate(url: str, **_kwargs) -> str:
        nonlocal calls
        calls += 1
        return "93.184.216.34"

    monkeypatch.setattr(get_config(), "CREDENTIAL_ENCRYPTION_KEY", Fernet.generate_key().decode())
    monkeypatch.setattr("app.services.mcp.outbound_policy.resolve_mcp_endpoint", counting_validate)
    payload = {
        "transport": "streamable_http",
        "url": "https://mcp.example.com/mcp",
        "auth_type": "bearer",
        "bearer_token": "secret",
    }
    config = mcp_connections.connection_config(payload, validate_url=False)
    secret = mcp_connections.credentials_for(payload, config=config)
    assert secret is not None
    assert calls == 0
