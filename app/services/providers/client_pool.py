# -*- coding: utf-8 -*-
"""进程级引用计数 HTTP/2 长连接池、认证签名器缓存与平滑排空管理（providers 域私有模块）。"""

import asyncio
from collections.abc import AsyncGenerator, Awaitable, Callable, Mapping
from contextlib import asynccontextmanager, suppress
from dataclasses import dataclass, field
from hashlib import sha256
import importlib.util
import json
import time
from typing import Any

import httpx
from loguru import logger
import openai

from app.services.providers.auth import AuthSigner, ProviderHttpxAuth, RequestContext, build_auth_signer
from app.services.providers.resilience import get_resilience_registry

_HTTP2_AVAILABLE = importlib.util.find_spec("h2") is not None


class ClientRevokedError(RuntimeError):
    """供应商凭据撤销、停用或版本过期时中止受影响调用。"""

    def __init__(self, provider_id: int, reason: str) -> None:
        self.provider_id = provider_id
        self.reason = reason
        super().__init__(f"供应商 {provider_id} 客户端已中止：{reason}")


class ClientPoolShutdownError(RuntimeError):
    """连接池已进入停机排空阶段，拒绝新的客户端借用。"""


def _json_digest(payload: Mapping[str, Any]) -> str:
    return sha256(json.dumps(payload, sort_keys=True, ensure_ascii=False, separators=(",", ":")).encode("utf-8")).hexdigest()[:16]


@dataclass(frozen=True, slots=True)
class TransportProfile:
    provider_id: int
    base_url: str
    connect_timeout_seconds: int = 5
    first_token_timeout_seconds: int = 120
    stream_idle_timeout_seconds: int = 30
    provider_version: int = 0

    def digest(self) -> str:
        return _json_digest({
            "base_url": self.base_url, "connect": self.connect_timeout_seconds,
            "first_token": self.first_token_timeout_seconds, "stream_idle": self.stream_idle_timeout_seconds,
            "provider_version": self.provider_version,
        })

    def build_timeout(self, *, read_seconds: float | None = None) -> httpx.Timeout:
        read = float(read_seconds) if read_seconds is not None else float(max(self.first_token_timeout_seconds, self.stream_idle_timeout_seconds))
        return httpx.Timeout(connect=float(self.connect_timeout_seconds), read=read, write=30.0, pool=10.0)


def credential_fingerprint(auth_type: str | None, encrypted_credentials: str | None) -> str:
    """计算认证方式与加密凭据密文的不可逆指纹，用于漏播对账区分普通变更与凭据撤销。"""
    return _json_digest({"auth_type": str(auth_type or ""), "creds": str(encrypted_credentials or "")})


def _signer_digest(provider_version: int, auth_type: str, auth_config: Mapping[str, Any] | None, encrypted_credentials: str | None) -> str:
    return _json_digest({
        "provider_version": provider_version, "auth_type": auth_type,
        "auth_config": dict(auth_config or {}), "creds": encrypted_credentials or "",
    })


def build_rate_limit_response_hook(provider_id: int) -> Callable[[httpx.Response], Awaitable[None]]:
    """构造 httpx response 钩子，将成功与失败响应中的限流头统一上报至 resilience 注册表。"""

    async def _on_response(response: httpx.Response) -> None:
        get_resilience_registry().observe_response_headers(provider_id, response.status_code, response.headers)

    return _on_response


def _build_http_client(profile: TransportProfile) -> httpx.AsyncClient:
    limits = httpx.Limits(max_connections=100, max_keepalive_connections=40, keepalive_expiry=60.0)
    return httpx.AsyncClient(
        http2=_HTTP2_AVAILABLE, timeout=profile.build_timeout(), limits=limits, verify=True,
        follow_redirects=False, trust_env=True, event_hooks={"response": [build_rate_limit_response_hook(profile.provider_id)]},
    )


class _GatewayAsyncOpenAI(openai.AsyncOpenAI):
    """复用进程级 httpx 连接池与 ProviderHttpxAuth 的轻量 AsyncOpenAI 封装。"""

    def __init__(self, *, custom_auth: httpx.Auth | None = None, **kwargs: Any) -> None:
        self._gateway_auth = custom_auth
        super().__init__(**kwargs)

    @property
    def custom_auth(self) -> httpx.Auth | None:  # ty: ignore[incompatible-property-override]
        return self._gateway_auth

    def _validate_headers(self, headers: Any, custom_headers: Any) -> None:
        del headers, custom_headers


@dataclass(slots=True)
class _ManagedClientEntry:
    provider_id: int
    provider_version: int
    digest: str
    client: httpx.AsyncClient
    cred_fingerprint: str | None = None
    active_leases: int = 0
    retired: bool = False
    closed: bool = False
    closing: bool = False
    abort_reason: str | None = None
    zero_event: asyncio.Event = field(default_factory=asyncio.Event)
    abort_callbacks: dict[int, Callable[[str], None]] = field(default_factory=dict)

    def __post_init__(self) -> None:
        self.zero_event.set()


class ClientLease:
    """覆盖完整调用与响应流生命周期的客户端借用句柄；任意退出路径幂等归还一次。"""

    def __init__(
        self, pool: "ProviderClientPool", entry: _ManagedClientEntry | None, client: httpx.AsyncClient, *,
        provider_id: int, provider_version: int, signer: AuthSigner | None = None, openai_client: openai.AsyncOpenAI | None = None,
    ) -> None:
        self._pool, self._entry, self.client = pool, entry, client
        self.provider_id, self.provider_version, self.signer, self.openai_client = provider_id, provider_version, signer, openai_client
        self._released, self._cb_token = False, None

    @property
    def abort_reason(self) -> str | None:
        return self._entry.abort_reason if self._entry is not None else None

    @property
    def is_aborted(self) -> bool:
        return self.abort_reason is not None

    def register_abort_callback(self, callback: Callable[[str], None]) -> None:
        if self._entry is None or self._released:
            return
        if self._entry.abort_reason is not None:
            callback(self._entry.abort_reason)
            return
        self._cb_token = id(self)
        self._entry.abort_callbacks[self._cb_token] = callback

    async def release(self) -> None:
        if self._released:
            return
        self._released = True
        if (entry := self._entry) is None:
            return
        if self._cb_token is not None:
            entry.abort_callbacks.pop(self._cb_token, None)
            self._cb_token = None
        await self._pool._release_entry(entry)


class ProviderClientPool:
    """按 (provider_id, provider_version, transport_digest) 引用计数复用连接池与同版本签名器。"""

    def __init__(self, *, client_factory: Callable[[TransportProfile], httpx.AsyncClient] | None = None) -> None:
        self._client_factory = client_factory or _build_http_client
        self._clients: dict[int, _ManagedClientEntry] = {}
        self._signers: dict[int, tuple[int, str, AuthSigner]] = {}
        self._retired: list[_ManagedClientEntry] = []
        self._revoked_upto_version: dict[int, tuple[int, str]] = {}
        self._shutting_down = False

    def _assert_version_not_revoked(self, provider_id: int, provider_version: int) -> None:
        if (revoked := self._revoked_upto_version.get(provider_id)) is not None and int(provider_version) <= revoked[0]:
            raise ClientRevokedError(provider_id, revoked[1])

    def _record_revoked_version(self, provider_id: int, version: int, reason: str, *, overwrite_same: bool = False) -> None:
        prev = self._revoked_upto_version.get(provider_id)
        if prev is None or int(version) > prev[0] or (overwrite_same and int(version) == prev[0]):
            self._revoked_upto_version[provider_id] = (int(version), reason)

    def highest_known_version(self, provider_id: int) -> int | None:
        versions = [int(e.provider_version) for e in self._retired if e.provider_id == provider_id]
        if (cur := self._clients.get(provider_id)) is not None:
            versions.append(int(cur.provider_version))
        if (signer := self._signers.get(provider_id)) is not None:
            versions.append(int(signer[0]))
        return max(versions) if versions else None

    def tracked_provider_ids(self) -> set[int]:
        return set(self._clients) | set(self._signers) | set(self._revoked_upto_version) | {e.provider_id for e in self._retired}

    @property
    def active_entry_count(self) -> int:
        return len(self._clients)

    @property
    def retired_entry_count(self) -> int:
        return len(self._retired)

    @property
    def total_active_leases(self) -> int:
        return sum(e.active_leases for e in self._clients.values()) + sum(e.active_leases for e in self._retired)

    def _retire_entry(self, entry: _ManagedClientEntry, *, abort_active: bool = False, reason: str = "config_changed") -> None:
        if self._clients.get(entry.provider_id) is entry:
            self._clients.pop(entry.provider_id, None)
        if not entry.retired:
            entry.retired = True
            self._retired.append(entry)
        if abort_active and entry.abort_reason is None:
            entry.abort_reason = reason
            logger.warning(
                "供应商客户端触发立即中止 provider_id={} version={} active_leases={} reason={}",
                entry.provider_id, entry.provider_version, entry.active_leases, reason,
            )
            for cb in list(entry.abort_callbacks.values()):
                with suppress(Exception):
                    cb(reason)

    async def _close_entry(self, entry: _ManagedClientEntry) -> Exception | None:
        if entry.closed or entry.closing:
            return None
        entry.closing = True
        err: Exception | None = None
        try:
            if not entry.client.is_closed:
                await entry.client.aclose()
        except Exception as exc:
            err = exc
            logger.warning("关闭退役供应商客户端失败 provider_id={} version={}: {}", entry.provider_id, entry.provider_version, type(exc).__name__)
        finally:
            entry.closed, entry.closing = True, False
            if entry.active_leases == 0 and entry in self._retired:
                self._retired.remove(entry)
        return err

    async def _close_matching(self, predicate: Callable[[_ManagedClientEntry], bool]) -> list[Exception]:
        errors: list[Exception] = []
        for entry in [e for e in list(self._retired) if not e.closed and not e.closing and predicate(e)]:
            if (err := await self._close_entry(entry)) is not None:
                errors.append(err)
        return errors

    async def _release_entry(self, entry: _ManagedClientEntry) -> None:
        if entry.active_leases > 0:
            entry.active_leases -= 1
        if entry.active_leases == 0:
            entry.zero_event.set()
            if entry.retired:
                if not entry.closed:
                    await self._close_entry(entry)
                elif entry in self._retired:
                    self._retired.remove(entry)

    def _acquire_entry(self, profile: TransportProfile, *, cred_fingerprint: str | None = None) -> _ManagedClientEntry:
        if self._shutting_down:
            raise ClientPoolShutdownError("模型客户端连接池正在停机排空，拒绝新的借用")
        self._assert_version_not_revoked(profile.provider_id, profile.provider_version)
        digest = profile.digest()
        existing = self._clients.get(profile.provider_id)
        same_creds = existing is None or cred_fingerprint is None or existing.cred_fingerprint is None or existing.cred_fingerprint == cred_fingerprint
        if (
            existing is not None and not existing.retired and not existing.closed and not existing.client.is_closed
            and existing.digest == digest and existing.provider_version == profile.provider_version and same_creds
        ):
            if cred_fingerprint is not None and existing.cred_fingerprint is None:
                existing.cred_fingerprint = cred_fingerprint
            return existing
        if existing is not None and not existing.retired and not existing.closed and int(profile.provider_version) < int(existing.provider_version):
            raise ClientRevokedError(profile.provider_id, "stale_provider_version")
        # 先构造新客户端：初始化失败时不破坏在途连接
        new_entry = _ManagedClientEntry(profile.provider_id, profile.provider_version, digest, self._client_factory(profile), cred_fingerprint=cred_fingerprint)
        self._clients[profile.provider_id] = new_entry
        if existing is not None and not existing.closed:
            creds_changed = bool(cred_fingerprint and existing.cred_fingerprint and existing.cred_fingerprint != cred_fingerprint)
            newer = int(profile.provider_version) > int(existing.provider_version)
            reason = "credentials_revoked" if creds_changed else ("config_changed" if newer else "transport_changed")
            if newer:
                self._record_revoked_version(profile.provider_id, max(0, int(profile.provider_version) - 1), reason, overwrite_same=creds_changed)
            self._retire_entry(existing, abort_active=creds_changed, reason=reason)
            if newer and creds_changed:
                for retired in list(self._retired):
                    if (
                        retired.provider_id == profile.provider_id and not retired.closed
                        and int(retired.provider_version) < int(profile.provider_version)
                        and (retired.cred_fingerprint is None or retired.cred_fingerprint != cred_fingerprint)
                    ):
                        self._retire_entry(retired, abort_active=True, reason="credentials_revoked")
        return new_entry

    def _wrap_openai_client(
        self, profile: TransportProfile, http_client: httpx.AsyncClient, auth_signer: AuthSigner,
        request_context: RequestContext | None = None,
    ) -> openai.AsyncOpenAI:
        auth_adapter = ProviderHttpxAuth(auth_signer, http_client=http_client, context=request_context)
        return _GatewayAsyncOpenAI(
            api_key="", _enforce_credentials=False, base_url=profile.base_url.rstrip("/"),
            http_client=http_client, timeout=profile.build_timeout(), max_retries=0, custom_auth=auth_adapter,
        )

    def get_client(self, profile: TransportProfile) -> httpx.AsyncClient:
        return self._acquire_entry(profile).client

    def get_signer(
        self, provider_id: int, auth_type: str, auth_config: Mapping[str, Any] | None,
        encrypted_credentials: str | None, *, provider_version: int = 0,
    ) -> AuthSigner:
        self._assert_version_not_revoked(provider_id, provider_version)
        digest = _signer_digest(provider_version, auth_type, auth_config, encrypted_credentials)
        existing = self._signers.get(provider_id)
        if existing is not None and existing[0] == int(provider_version) and existing[1] == digest:
            return existing[2]
        if existing is not None and int(provider_version) < existing[0]:
            raise ClientRevokedError(provider_id, "stale_provider_version")
        signer = build_auth_signer(auth_type, auth_config, encrypted_credentials)
        self._signers[provider_id] = (int(provider_version), digest, signer)
        return signer

    def get_openai_client(
        self, profile: TransportProfile, auth_signer: AuthSigner, *, request_context: RequestContext | None = None,
    ) -> openai.AsyncOpenAI:
        return self._wrap_openai_client(profile, self.get_client(profile), auth_signer, request_context)

    @asynccontextmanager
    async def borrow(
        self, profile: TransportProfile, *, auth_type: str | None = None,
        auth_config: Mapping[str, Any] | None = None, encrypted_credentials: str | None = None,
    ) -> AsyncGenerator[ClientLease, None]:
        if self._shutting_down:
            raise ClientPoolShutdownError("模型客户端连接池正在停机排空，拒绝新的借用")
        # 兼容单测 monkeypatch `pool.get_client`
        custom_get = self.__dict__.get("get_client")
        if custom_get is not None and getattr(custom_get, "__func__", None) is not ProviderClientPool.get_client:
            signer = (
                self.get_signer(profile.provider_id, auth_type, auth_config, encrypted_credentials, provider_version=profile.provider_version)
                if auth_type is not None else None
            )
            yield ClientLease(self, None, self.get_client(profile), provider_id=profile.provider_id, provider_version=profile.provider_version, signer=signer)
            return

        signer: AuthSigner | None = None
        cred_fp: str | None = None
        if auth_type is not None:
            signer = self.get_signer(profile.provider_id, auth_type, auth_config, encrypted_credentials, provider_version=profile.provider_version)
            cred_fp = credential_fingerprint(auth_type, encrypted_credentials)
        entry = self._acquire_entry(profile, cred_fingerprint=cred_fp)
        entry.active_leases += 1
        entry.zero_event.clear()
        lease = ClientLease(self, entry, entry.client, provider_id=profile.provider_id, provider_version=profile.provider_version, signer=signer)
        try:
            await self._close_matching(lambda e: e.active_leases == 0 or e.abort_reason is not None)
            if entry.abort_reason is not None:
                raise ClientRevokedError(profile.provider_id, entry.abort_reason)
            self._assert_version_not_revoked(profile.provider_id, profile.provider_version)
            yield lease
        finally:
            await asyncio.shield(lease.release())

    @asynccontextmanager
    async def borrow_openai_client(
        self, profile: TransportProfile, *, auth_type: str, auth_config: Mapping[str, Any] | None,
        encrypted_credentials: str | None, request_context: RequestContext | None = None,
    ) -> AsyncGenerator[ClientLease, None]:
        async with self.borrow(profile, auth_type=auth_type, auth_config=auth_config, encrypted_credentials=encrypted_credentials) as lease:
            assert lease.signer is not None
            lease.openai_client = self._wrap_openai_client(profile, lease.client, lease.signer, request_context)
            yield lease

    def invalidate(
        self, provider_id: int, *, abort_active: bool = False, reason: str = "config_changed", revoked_version: int | None = None,
    ) -> int:
        cutoff = revoked_version if revoked_version is not None else self.highest_known_version(provider_id)
        if cutoff is not None:
            self._record_revoked_version(provider_id, cutoff, reason, overwrite_same=abort_active)
        if (signer := self._signers.get(provider_id)) is not None and (cutoff is None or signer[0] <= cutoff):
            self._signers.pop(provider_id, None)
        retired_count = 0
        if (active := self._clients.get(provider_id)) is not None and not active.closed and (cutoff is None or int(active.provider_version) <= cutoff):
            self._retire_entry(active, abort_active=abort_active, reason=reason)
            retired_count = 1
        if abort_active:
            for entry in list(self._retired):
                if entry.provider_id == provider_id and not entry.closed and (cutoff is None or int(entry.provider_version) <= cutoff):
                    self._retire_entry(entry, abort_active=True, reason=reason)
        return retired_count

    async def invalidate_async(
        self, provider_id: int, *, abort_active: bool = False, reason: str = "config_changed",
        revoked_version: int | None = None, drain_timeout_seconds: float | None = None,
    ) -> list[Exception]:
        self.invalidate(provider_id, abort_active=abort_active, reason=reason, revoked_version=revoked_version)
        errors = await self._close_matching(lambda e: e.active_leases == 0)
        if abort_active:
            revoked = self._revoked_upto_version.get(provider_id)
            cutoff = revoked[0] if revoked is not None else revoked_version
            errors.extend(await self._close_matching(lambda e: e.provider_id == provider_id and (cutoff is None or int(e.provider_version) <= cutoff)))
        elif drain_timeout_seconds is not None:
            errors.extend(await self.drain_retired(timeout_seconds=drain_timeout_seconds, provider_id=provider_id))
        return errors

    async def reconcile_provider_version_async(
        self, provider_id: int, *, db_version: int, db_cred_fingerprint: str | None,
        default_abort_reason: str = "provider_version_db_sync",
    ) -> int:
        """对照 DB 权威版本与凭据指纹对账：凭据未变优雅排空，凭据变更或指纹缺失立即中止。"""
        cutoff = max(0, int(db_version) - 1)
        older = [e for e in list(self._retired) if e.provider_id == provider_id and not e.closed and int(e.provider_version) < int(db_version)]
        if (
            (active := self._clients.get(provider_id)) is not None
            and not active.closed
            and int(active.provider_version) < int(db_version)
            and active not in older
        ):
            older.insert(0, active)
        stale_signer = (existing_signer := self._signers.get(provider_id)) is not None and int(existing_signer[0]) < int(db_version)
        if stale_signer:
            self._signers.pop(provider_id, None)
        if not older:
            known = self.highest_known_version(provider_id)
            if stale_signer or (known is not None and int(db_version) > int(known)):
                self._record_revoked_version(provider_id, cutoff, "config_changed")
                return 1
            return 0
        must_abort, graceful, cred_changed = [], [], False
        for entry in older:
            if db_cred_fingerprint is not None and entry.cred_fingerprint is not None and entry.cred_fingerprint == db_cred_fingerprint:
                graceful.append(entry)
            else:
                cred_changed = cred_changed or (db_cred_fingerprint is not None and entry.cred_fingerprint is not None)
                must_abort.append(entry)
        if must_abort:
            reason = "credentials_revoked" if cred_changed else default_abort_reason
            self._record_revoked_version(provider_id, cutoff, reason, overwrite_same=True)
            for entry in must_abort:
                self._retire_entry(entry, abort_active=True, reason=reason)
                await self._close_entry(entry)
        else:
            self._record_revoked_version(provider_id, cutoff, "config_changed")
        for entry in graceful:
            self._retire_entry(entry, abort_active=False, reason="config_changed")
        await self._close_matching(lambda e: e.active_leases == 0)
        return len(older)

    async def drain_retired(self, *, timeout_seconds: float | None = None, provider_id: int | None = None) -> list[Exception]:
        def _match(entry: _ManagedClientEntry) -> bool:
            return provider_id is None or entry.provider_id == provider_id

        errors = await self._close_matching(lambda e: e.active_leases == 0)
        pending = [e for e in list(self._retired) if not e.closed and _match(e)]
        if timeout_seconds is not None and timeout_seconds > 0 and pending:
            deadline = time.monotonic() + float(timeout_seconds)
            for entry in pending:
                if entry.active_leases > 0 and not entry.closed and (remaining := deadline - time.monotonic()) > 0:
                    with suppress(TimeoutError):
                        await asyncio.wait_for(entry.zero_event.wait(), timeout=remaining)
            errors.extend(await self._close_matching(lambda e: e.active_leases == 0))
        if timeout_seconds is not None:
            for entry in [e for e in list(self._retired) if not e.closed and _match(e)]:
                self._retire_entry(entry, abort_active=True, reason="drain_timeout")
                if (err := await self._close_entry(entry)) is not None:
                    errors.append(err)
        return errors

    async def close_all(self, *, drain_timeout_seconds: float = 5.0) -> list[Exception]:
        self._shutting_down = True
        errors: list[Exception] = []
        try:
            self._signers.clear()
            for entry in list(self._clients.values()):
                self._retire_entry(entry, abort_active=False, reason="shutdown")
            self._clients.clear()
            errors.extend(await self.drain_retired(timeout_seconds=max(0.0, float(drain_timeout_seconds))))
            errors.extend(await self._close_matching(lambda _e: True))
            self._retired.clear()
            self._revoked_upto_version.clear()
        finally:
            self._shutting_down = False
        return errors


_POOL = ProviderClientPool()


def get_provider_client_pool() -> ProviderClientPool:
    return _POOL


def get_openai_client(profile: TransportProfile, auth_signer: AuthSigner, *, request_context: RequestContext | None = None) -> openai.AsyncOpenAI:
    return _POOL.get_openai_client(profile, auth_signer, request_context=request_context)


async def close_all_provider_clients(*, drain_timeout_seconds: float = 5.0) -> list[Exception]:
    return await _POOL.close_all(drain_timeout_seconds=drain_timeout_seconds)
