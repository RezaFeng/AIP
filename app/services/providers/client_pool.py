# -*- coding: utf-8 -*-
"""进程级 HTTP/2 长连接池、认证签名器缓存与官方 AsyncOpenAI 客户端工厂（providers 域私有模块）。"""

import asyncio
from collections.abc import Awaitable, Callable, Mapping
from contextlib import suppress
from dataclasses import dataclass
from hashlib import sha256
import importlib.util
import json
from typing import Any

import httpx
import openai

from app.services.providers.auth import AuthSigner, ProviderHttpxAuth, RequestContext, build_auth_signer
from app.services.providers.resilience import get_resilience_registry

_HTTP2_AVAILABLE = importlib.util.find_spec("h2") is not None


@dataclass(frozen=True, slots=True)
class TransportProfile:
    provider_id: int
    base_url: str
    connect_timeout_seconds: int = 5
    first_token_timeout_seconds: int = 120
    stream_idle_timeout_seconds: int = 30

    def digest(self) -> str:
        payload = json.dumps(
            {
                "base_url": self.base_url,
                "connect": self.connect_timeout_seconds,
                "first_token": self.first_token_timeout_seconds,
                "stream_idle": self.stream_idle_timeout_seconds,
            },
            sort_keys=True,
            separators=(",", ":"),
        )
        return sha256(payload.encode("utf-8")).hexdigest()[:16]

    def build_timeout(self, *, read_seconds: float | None = None) -> httpx.Timeout:
        resolved_read = (
            float(read_seconds)
            if read_seconds is not None
            else float(max(self.first_token_timeout_seconds, self.stream_idle_timeout_seconds))
        )
        return httpx.Timeout(
            connect=float(self.connect_timeout_seconds),
            read=resolved_read,
            write=30.0,
            pool=10.0,
        )


def build_rate_limit_response_hook(provider_id: int) -> Callable[[httpx.Response], Awaitable[None]]:
    """构造 httpx response 事件钩子：统一观测成功与失败响应中的限流头并上报至 resilience 注册表。"""

    async def _on_response(response: httpx.Response) -> None:
        get_resilience_registry().observe_response_headers(
            provider_id,
            response.status_code,
            response.headers,
        )

    return _on_response


def _build_http_client(profile: TransportProfile) -> httpx.AsyncClient:
    limits = httpx.Limits(
        max_connections=100,
        max_keepalive_connections=40,
        keepalive_expiry=60.0,
    )
    return httpx.AsyncClient(
        http2=_HTTP2_AVAILABLE,
        timeout=profile.build_timeout(),
        limits=limits,
        verify=True,
        follow_redirects=False,
        trust_env=True,
        event_hooks={"response": [build_rate_limit_response_hook(profile.provider_id)]},
    )


class _GatewayAsyncOpenAI(openai.AsyncOpenAI):
    """复用进程级 httpx 连接池与 ProviderHttpxAuth 签名流水的轻量 AsyncOpenAI 封装。"""

    def __init__(self, *, custom_auth: httpx.Auth | None = None, **kwargs: Any) -> None:
        self._gateway_auth = custom_auth
        super().__init__(**kwargs)

    @property
    def custom_auth(self) -> httpx.Auth | None:  # ty: ignore[incompatible-property-override]
        return self._gateway_auth

    def _validate_headers(self, headers: Any, custom_headers: Any) -> None:
        del headers, custom_headers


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

    def get_openai_client(
        self,
        profile: TransportProfile,
        auth_signer: AuthSigner,
        *,
        request_context: RequestContext | None = None,
    ) -> openai.AsyncOpenAI:
        """构造共享底层长连接池与统一签名的轻量 AsyncOpenAI 客户端（max_retries=0，重试由 gateway 控制）。"""
        http_client = self.get_client(profile)
        auth_adapter = ProviderHttpxAuth(auth_signer, http_client=http_client, context=request_context)
        return _GatewayAsyncOpenAI(
            api_key="",
            _enforce_credentials=False,
            base_url=profile.base_url.rstrip("/"),
            http_client=http_client,
            timeout=profile.build_timeout(),
            max_retries=0,
            custom_auth=auth_adapter,
        )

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


def get_openai_client(
    profile: TransportProfile,
    auth_signer: AuthSigner,
    *,
    request_context: RequestContext | None = None,
) -> openai.AsyncOpenAI:
    return _POOL.get_openai_client(profile, auth_signer, request_context=request_context)


async def close_all_provider_clients() -> None:
    await _POOL.close_all()
