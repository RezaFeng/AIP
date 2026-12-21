# -*- coding: utf-8 -*-
"""进程级不可变配置键控有界 LRU HTTP/2 连接池与认证签名器缓存（providers 域私有模块）。"""

import asyncio
from collections import OrderedDict, namedtuple
from collections.abc import Callable, Mapping
from contextlib import suppress
from hashlib import sha256
import importlib.util
import json
from typing import Any, cast
import httpx
from loguru import logger
import openai
from app.services.providers.auth import AuthSigner, ProviderHttpxAuth, RequestContext, build_auth_signer

_HTTP2 = importlib.util.find_spec("h2") is not None


def _digest(payload: Mapping[str, Any]) -> str:
    return sha256(json.dumps(payload, sort_keys=True, ensure_ascii=False, separators=(",", ":")).encode()).hexdigest()[:16]


def credential_fingerprint(auth_type: str | None, encrypted_credentials: str | None) -> str:
    return _digest({"auth_type": str(auth_type or ""), "creds": str(encrypted_credentials or "")})


_TPBase = namedtuple(
    "_TPBase",
    "provider_id base_url connect_timeout_seconds first_token_timeout_seconds stream_idle_timeout_seconds provider_version api_key_sha256 proxy verify_ssl",
    defaults=(5, 120, 30, 0, "", None, True),
)


class TransportProfile(_TPBase):
    __slots__ = ()

    def cache_key(self) -> tuple[Any, ...]:
        t = (self.connect_timeout_seconds, self.first_token_timeout_seconds, self.stream_idle_timeout_seconds)
        return (self.provider_id, self.provider_version, self.base_url, self.api_key_sha256, self.proxy, self.verify_ssl, *t)

    def build_timeout(self, *, read_seconds: float | None = None) -> httpx.Timeout:
        read = float(read_seconds if read_seconds is not None else max(self.first_token_timeout_seconds, self.stream_idle_timeout_seconds))
        return httpx.Timeout(connect=float(self.connect_timeout_seconds), read=read, write=30.0, pool=10.0)


class _GatewayAsyncOpenAI(openai.AsyncOpenAI):
    def __init__(self, *, custom_auth: httpx.Auth | None = None, **kwargs: Any) -> None:
        self._gateway_auth = custom_auth
        kwargs["_enforce_credentials"] = False
        super().__init__(**kwargs)

    custom_auth = cast(Any, property(lambda self: self._gateway_auth))

    def copy(self, *args: Any, **kwargs: Any) -> "_GatewayAsyncOpenAI":
        kwargs.setdefault("_enforce_credentials", False)
        copied = cast(_GatewayAsyncOpenAI, super().copy(*args, **kwargs))
        copied._gateway_auth = self._gateway_auth
        return copied

    with_options = copy

    def _validate_headers(self, headers: Any, custom_headers: Any) -> None:
        del headers, custom_headers


class ProviderClientPool:
    def __init__(self, *, client_factory: Callable[[TransportProfile], httpx.AsyncClient] | None = None, max_entries: int = 128) -> None:
        limits = httpx.Limits(max_connections=100, max_keepalive_connections=40, keepalive_expiry=60.0)
        base: dict[str, Any] = dict(http2=_HTTP2, follow_redirects=False, trust_env=True, limits=limits)
        self._factory = client_factory or (lambda p: httpx.AsyncClient(timeout=p.build_timeout(), verify=p.verify_ssl, proxy=p.proxy, **base))
        self._max = max(1, int(max_entries))
        self._clients: OrderedDict[tuple[Any, ...], httpx.AsyncClient] = OrderedDict()
        self._signers: OrderedDict[tuple[Any, ...], AuthSigner] = OrderedDict()
        self._evicted: list[httpx.AsyncClient] = []

    async def _close(self, c: httpx.AsyncClient) -> Exception | None:
        with suppress(ValueError):
            self._evicted.remove(c)
        if not c.is_closed:
            try:
                await c.aclose()
            except Exception as exc:
                logger.warning("关闭淘汰供应商客户端失败: {}", type(exc).__name__)
                return exc
        return None

    def _lru_get(self, cache: OrderedDict[tuple[Any, ...], Any], key: tuple[Any, ...], make: Callable[[], Any], *, is_client: bool = False) -> Any:
        if (val := cache.get(key)) is not None and (not is_client or not val.is_closed):
            cache.move_to_end(key)
            return val
        cache[key] = val = make()
        while len(cache) > self._max:
            old = cache.popitem(last=False)[1]
            if is_client and not old.is_closed:
                self._evicted.append(old)
                with suppress(RuntimeError):
                    asyncio.get_running_loop().create_task(self._close(old))
        return val

    def get_client(self, profile: TransportProfile) -> httpx.AsyncClient:
        return self._lru_get(self._clients, profile.cache_key(), lambda: self._factory(profile), is_client=True)

    def get_signer(
        self, provider_id: int, auth_type: str, auth_config: Mapping[str, Any] | None, encrypted_credentials: str | None, *, provider_version: int = 0
    ) -> AuthSigner:
        key = (int(provider_id), int(provider_version), auth_type, _digest({"c": dict(auth_config or {}), "s": encrypted_credentials or ""}))
        return self._lru_get(self._signers, key, lambda: build_auth_signer(auth_type, auth_config, encrypted_credentials))

    def get_openai_client(self, profile: TransportProfile, signer: AuthSigner, *, request_context: RequestContext | None = None) -> openai.AsyncOpenAI:
        http = self.get_client(profile)
        auth = ProviderHttpxAuth(signer, http_client=http, context=request_context)
        kw: dict[str, Any] = dict(api_key="", _enforce_credentials=False, base_url=profile.base_url.rstrip("/"), http_client=http)
        return _GatewayAsyncOpenAI(**kw, timeout=profile.build_timeout(), max_retries=0, custom_auth=auth)

    def tracked_provider_ids(self) -> set[int]:
        return {int(k[0]) for k in (*self._clients, *self._signers)}

    def highest_known_version(self, provider_id: int) -> int | None:
        return max((int(k[1]) for k in (*self._clients, *self._signers) if int(k[0]) == int(provider_id)), default=None)

    def invalidate(self, provider_id: int, *, abort_active: bool = False, reason: str = "config_changed", revoked_version: int | None = None) -> int:
        del abort_active, reason
        pid, rv = int(provider_id), int(revoked_version) if revoked_version is not None else None
        drop = [k for k in self._clients if int(k[0]) == pid and (rv is None or int(k[1]) <= rv)]
        self._evicted.extend(self._clients.pop(k) for k in drop)
        [self._signers.pop(k, None) for k in list(self._signers) if int(k[0]) == pid and (rv is None or int(k[1]) <= rv)]
        return len(drop)

    async def invalidate_async(self, provider_id: int, **kw: Any) -> list[Exception]:
        kw.pop("drain_timeout_seconds", None)
        self.invalidate(provider_id, **kw)
        return [e for c in list(self._evicted) if (e := await self._close(c)) is not None]

    async def close_all(self, *, drain_timeout_seconds: float = 5.0) -> list[Exception]:
        del drain_timeout_seconds
        to_close = [*self._clients.values(), *self._evicted]
        self._signers, self._clients, self._evicted = OrderedDict(), OrderedDict(), []
        return [e for c in to_close if (e := await self._close(c)) is not None]


_POOL = ProviderClientPool()


def get_provider_client_pool() -> ProviderClientPool:
    return _POOL


async def close_all_provider_clients(*, drain_timeout_seconds: float = 5.0) -> list[Exception]:
    return await _POOL.close_all(drain_timeout_seconds=drain_timeout_seconds)
