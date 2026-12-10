# -*- coding: utf-8 -*-
"""进程级 HTTP/2 长连接池与认证签名器缓存（providers 域私有模块）。"""

import asyncio
from collections.abc import Mapping
from contextlib import suppress
from dataclasses import dataclass
from hashlib import sha256
import importlib.util
import json
import ssl
from typing import Any

import httpx

from app.services.providers.auth import AuthSigner, build_auth_signer

_HTTP2_AVAILABLE = importlib.util.find_spec("h2") is not None


@dataclass(frozen=True, slots=True)
class TransportProfile:
    provider_id: int
    base_url: str
    connect_timeout_seconds: int = 5
    first_token_timeout_seconds: int = 120
    stream_idle_timeout_seconds: int = 30
    verify_ssl: bool = True
    ca_bundle_path: str | None = None

    def digest(self) -> str:
        payload = json.dumps(
            {
                "base_url": self.base_url,
                "connect": self.connect_timeout_seconds,
                "first_token": self.first_token_timeout_seconds,
                "stream_idle": self.stream_idle_timeout_seconds,
                "verify_ssl": self.verify_ssl,
                "ca_bundle_path": self.ca_bundle_path or "",
            },
            sort_keys=True,
            separators=(",", ":"),
        )
        return sha256(payload.encode("utf-8")).hexdigest()[:16]


def _build_verify_option(verify_ssl: bool, ca_bundle_path: str | None) -> bool | ssl.SSLContext:
    if not verify_ssl:
        return False
    if ca_bundle_path and ca_bundle_path.strip():
        return ssl.create_default_context(cafile=ca_bundle_path.strip())
    return True


def _build_http_client(profile: TransportProfile) -> httpx.AsyncClient:
    timeout = httpx.Timeout(
        connect=float(profile.connect_timeout_seconds),
        read=float(max(profile.first_token_timeout_seconds, profile.stream_idle_timeout_seconds)),
        write=30.0,
        pool=10.0,
    )
    limits = httpx.Limits(
        max_connections=100,
        max_keepalive_connections=40,
        keepalive_expiry=60.0,
    )
    return httpx.AsyncClient(
        http2=_HTTP2_AVAILABLE,
        timeout=timeout,
        limits=limits,
        verify=_build_verify_option(profile.verify_ssl, profile.ca_bundle_path),
        follow_redirects=False,
        trust_env=False,
    )


class ProviderClientPool:
    """按 (provider_id, config_digest) 缓存复用连接池与解密后的 AuthSigner，支持热切换平滑排空。"""

    def __init__(self) -> None:
        self._clients: dict[int, tuple[str, httpx.AsyncClient]] = {}
        self._signers: dict[int, tuple[str, AuthSigner]] = {}
        self._retired: list[httpx.AsyncClient] = []

    def get_client(self, profile: TransportProfile) -> httpx.AsyncClient:
        digest = profile.digest()
        existing = self._clients.get(profile.provider_id)
        if existing is not None and existing[0] == digest and not existing[1].is_closed:
            return existing[1]
        client = _build_http_client(profile)
        self._clients[profile.provider_id] = (digest, client)
        if existing is not None and not existing[1].is_closed:
            self._retired.append(existing[1])
            self._schedule_drain()
        return client

    def get_signer(
        self,
        provider_id: int,
        auth_type: str,
        auth_config: Mapping[str, Any] | None,
        encrypted_credentials: str | None,
    ) -> AuthSigner:
        digest = sha256(
            json.dumps(
                {
                    "auth_type": auth_type,
                    "auth_config": dict(auth_config or {}),
                    "creds": encrypted_credentials or "",
                },
                sort_keys=True,
                ensure_ascii=False,
                separators=(",", ":"),
            ).encode("utf-8")
        ).hexdigest()[:16]
        existing = self._signers.get(provider_id)
        if existing is not None and existing[0] == digest:
            return existing[1]
        signer = build_auth_signer(auth_type, auth_config, encrypted_credentials)
        self._signers[provider_id] = (digest, signer)
        return signer

    def invalidate(self, provider_id: int) -> None:
        self._signers.pop(provider_id, None)
        removed = self._clients.pop(provider_id, None)
        if removed is not None and not removed[1].is_closed:
            self._retired.append(removed[1])
            self._schedule_drain()

    def _schedule_drain(self) -> None:
        try:
            loop = asyncio.get_running_loop()
        except RuntimeError:
            return
        loop.create_task(self.drain_retired())

    async def drain_retired(self) -> None:
        if not self._retired:
            return
        pending = list(self._retired)
        self._retired.clear()
        for client in pending:
            with suppress(Exception):
                await client.aclose()

    async def close_all(self) -> None:
        clients = [entry[1] for entry in self._clients.values()] + list(self._retired)
        self._clients.clear()
        self._signers.clear()
        self._retired.clear()
        for client in clients:
            if not client.is_closed:
                with suppress(Exception):
                    await client.aclose()


_POOL = ProviderClientPool()


def get_provider_client_pool() -> ProviderClientPool:
    return _POOL


async def close_all_provider_clients() -> None:
    await _POOL.close_all()
