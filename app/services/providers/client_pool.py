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
    """当供应商凭据被立即撤销或停用时，主动中止受影响的在途客户端调用并记录原因。"""

    def __init__(self, provider_id: int, reason: str) -> None:
        self.provider_id = provider_id
        self.reason = reason
        super().__init__(f"供应商 {provider_id} 客户端已中止：{reason}")


class ClientPoolShutdownError(RuntimeError):
    """连接池已进入停机排空阶段，拒绝新的客户端借用。"""


@dataclass(frozen=True, slots=True)
class TransportProfile:
    provider_id: int
    base_url: str
    connect_timeout_seconds: int = 5
    first_token_timeout_seconds: int = 120
    stream_idle_timeout_seconds: int = 30
    provider_version: int = 0

    def digest(self) -> str:
        payload = json.dumps(
            {
                "base_url": self.base_url,
                "connect": self.connect_timeout_seconds,
                "first_token": self.first_token_timeout_seconds,
                "stream_idle": self.stream_idle_timeout_seconds,
                "provider_version": self.provider_version,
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


def credential_fingerprint(
    auth_type: str | None,
    encrypted_credentials: str | None,
) -> str:
    """计算认证方式与加密凭据密文的不可逆指纹，用于漏播对账时区分普通配置变更与凭据撤销/轮换。"""
    return sha256(
        json.dumps(
            {
                "auth_type": str(auth_type or ""),
                "creds": str(encrypted_credentials or ""),
            },
            sort_keys=True,
            ensure_ascii=False,
            separators=(",", ":"),
        ).encode("utf-8")
    ).hexdigest()[:16]


def _signer_digest(
    provider_version: int,
    auth_type: str,
    auth_config: Mapping[str, Any] | None,
    encrypted_credentials: str | None,
) -> str:
    return sha256(
        json.dumps(
            {
                "provider_version": provider_version,
                "auth_type": auth_type,
                "auth_config": dict(auth_config or {}),
                "creds": encrypted_credentials or "",
            },
            sort_keys=True,
            ensure_ascii=False,
            separators=(",", ":"),
        ).encode("utf-8")
    ).hexdigest()[:16]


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


@dataclass(slots=True)
class _ManagedClientEntry:
    """带引用计数与排空信号的受管 HTTP 客户端槽位。"""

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
    """覆盖完整调用与响应流生命周期的客户端借用句柄；任意退出路径幂等归还恰好一次。"""

    def __init__(
        self,
        pool: "ProviderClientPool",
        entry: _ManagedClientEntry | None,
        client: httpx.AsyncClient,
        *,
        provider_id: int,
        provider_version: int,
        signer: AuthSigner | None = None,
        openai_client: openai.AsyncOpenAI | None = None,
    ) -> None:
        self._pool = pool
        self._entry = entry
        self.client = client
        self.provider_id = provider_id
        self.provider_version = provider_version
        self.signer = signer
        self.openai_client = openai_client
        self._released = False
        self._cb_token: int | None = None

    @property
    def abort_reason(self) -> str | None:
        return self._entry.abort_reason if self._entry is not None else None

    @property
    def is_aborted(self) -> bool:
        return self.abort_reason is not None

    def register_abort_callback(self, callback: Callable[[str], None]) -> None:
        """注册凭据立即撤销时的主动中止回调；若槽位已中止则立即触发。"""
        if self._entry is None or self._released:
            return
        if self._entry.abort_reason is not None:
            callback(self._entry.abort_reason)
            return
        token = id(self)
        self._cb_token = token
        self._entry.abort_callbacks[token] = callback

    async def release(self) -> None:
        """幂等归还客户端借用计数；若槽位已退役且计数归零则同步关闭客户端。"""
        if self._released:
            return
        self._released = True
        entry = self._entry
        if entry is None:
            return
        if self._cb_token is not None:
            entry.abort_callbacks.pop(self._cb_token, None)
            self._cb_token = None
        await self._pool._release_entry(entry)


class ProviderClientPool:
    """按 (provider_id, provider_version, transport_digest) 引用计数复用连接池与同版本签名器，支持有序排空与立即撤销中止。"""

    def __init__(self, *, client_factory: Callable[[TransportProfile], httpx.AsyncClient] | None = None) -> None:
        self._client_factory = client_factory or _build_http_client
        self._clients: dict[int, _ManagedClientEntry] = {}
        self._signers: dict[int, tuple[int, str, AuthSigner]] = {}
        self._retired: list[_ManagedClientEntry] = []
        self._revoked_upto_version: dict[int, tuple[int, str]] = {}
        self._shutting_down: bool = False

    def _assert_version_not_revoked(self, provider_id: int, provider_version: int) -> None:
        revoked = self._revoked_upto_version.get(provider_id)
        if revoked is not None and int(provider_version) <= revoked[0]:
            raise ClientRevokedError(provider_id, revoked[1])

    def _record_revoked_version(
        self,
        provider_id: int,
        version: int,
        reason: str,
        *,
        overwrite_same: bool = False,
    ) -> None:
        prev = self._revoked_upto_version.get(provider_id)
        if prev is None or int(version) > prev[0] or (overwrite_same and int(version) == prev[0]):
            self._revoked_upto_version[provider_id] = (int(version), reason)

    def _highest_known_version(self, provider_id: int) -> int | None:
        versions: list[int] = []
        cur = self._clients.get(provider_id)
        if cur is not None:
            versions.append(int(cur.provider_version))
        signer = self._signers.get(provider_id)
        if signer is not None:
            versions.append(int(signer[0]))
        for entry in self._retired:
            if entry.provider_id == provider_id:
                versions.append(int(entry.provider_version))
        return max(versions) if versions else None

    def highest_known_version(self, provider_id: int) -> int | None:
        """返回本池当前已知的指定供应商最高版本号（含活跃、签名器与待排空实例）。"""
        return self._highest_known_version(provider_id)

    def tracked_provider_ids(self) -> set[int]:
        """返回本池当前缓存或跟踪的全部供应商 ID 集合（用于控制面断连后的 DB 权威对账）。"""
        ids = set(self._clients.keys()) | set(self._signers.keys()) | set(self._revoked_upto_version.keys())
        for entry in self._retired:
            ids.add(entry.provider_id)
        return ids

    @property
    def active_entry_count(self) -> int:
        return len(self._clients)

    @property
    def retired_entry_count(self) -> int:
        return len(self._retired)

    @property
    def total_active_leases(self) -> int:
        return sum(e.active_leases for e in self._clients.values()) + sum(e.active_leases for e in self._retired)

    def _retire_entry(
        self,
        entry: _ManagedClientEntry,
        *,
        abort_active: bool = False,
        reason: str = "config_changed",
    ) -> None:
        if not entry.retired:
            entry.retired = True
            self._retired.append(entry)
        if abort_active and entry.abort_reason is None:
            entry.abort_reason = reason
            logger.warning(
                "供应商客户端触发立即中止 provider_id={} version={} active_leases={} reason={}",
                entry.provider_id,
                entry.provider_version,
                entry.active_leases,
                reason,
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
            logger.warning(
                "关闭退役供应商客户端失败 provider_id={} version={}: {}",
                entry.provider_id,
                entry.provider_version,
                type(exc).__name__,
            )
        finally:
            entry.closed = True
            entry.closing = False
            if entry.active_leases == 0 and entry in self._retired:
                self._retired.remove(entry)
        return err

    async def _close_idle_retired(self) -> list[Exception]:
        errors: list[Exception] = []
        idle = [entry for entry in list(self._retired) if entry.active_leases == 0 and not entry.closed and not entry.closing]
        for entry in idle:
            err = await self._close_entry(entry)
            if err is not None:
                errors.append(err)
        return errors

    async def _close_aborted_retired(self) -> list[Exception]:
        errors: list[Exception] = []
        aborted = [
            entry
            for entry in list(self._retired)
            if entry.abort_reason is not None and not entry.closed and not entry.closing
        ]
        for entry in aborted:
            err = await self._close_entry(entry)
            if err is not None:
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

    def _acquire_entry(
        self,
        profile: TransportProfile,
        *,
        cred_fingerprint: str | None = None,
    ) -> _ManagedClientEntry:
        if self._shutting_down:
            raise ClientPoolShutdownError("模型客户端连接池正在停机排空，拒绝新的借用")
        self._assert_version_not_revoked(profile.provider_id, profile.provider_version)
        digest = profile.digest()
        existing = self._clients.get(profile.provider_id)
        same_creds = (
            existing is None
            or cred_fingerprint is None
            or existing.cred_fingerprint is None
            or existing.cred_fingerprint == cred_fingerprint
        )
        if (
            existing is not None
            and not existing.retired
            and not existing.closed
            and existing.digest == digest
            and existing.provider_version == profile.provider_version
            and same_creds
            and not existing.client.is_closed
        ):
            if cred_fingerprint is not None and existing.cred_fingerprint is None:
                existing.cred_fingerprint = cred_fingerprint
            return existing
        # 防止陈旧版本覆盖已缓存的更新版本客户端
        if (
            existing is not None
            and not existing.retired
            and not existing.closed
            and int(profile.provider_version) < int(existing.provider_version)
        ):
            raise ClientRevokedError(profile.provider_id, "stale_provider_version")
        # 先构造新客户端：初始化失败时保留旧状态，绝不泄漏或破坏在途连接
        client = self._client_factory(profile)
        new_entry = _ManagedClientEntry(
            provider_id=profile.provider_id,
            provider_version=profile.provider_version,
            digest=digest,
            client=client,
            cred_fingerprint=cred_fingerprint,
        )
        self._clients[profile.provider_id] = new_entry
        if existing is not None and not existing.closed:
            creds_changed = bool(
                cred_fingerprint is not None
                and existing.cred_fingerprint is not None
                and existing.cred_fingerprint != cred_fingerprint
            )
            if int(profile.provider_version) > int(existing.provider_version):
                retire_reason = "credentials_revoked" if creds_changed else "config_changed"
                self._record_revoked_version(
                    profile.provider_id,
                    max(0, int(profile.provider_version) - 1),
                    retire_reason,
                    overwrite_same=creds_changed,
                )
                self._retire_entry(existing, abort_active=creds_changed, reason=retire_reason)
                if creds_changed:
                    for retired in list(self._retired):
                        if (
                            retired.provider_id == profile.provider_id
                            and not retired.closed
                            and int(retired.provider_version) < int(profile.provider_version)
                            and (retired.cred_fingerprint is None or retired.cred_fingerprint != cred_fingerprint)
                        ):
                            self._retire_entry(retired, abort_active=True, reason="credentials_revoked")
            else:
                self._retire_entry(
                    existing,
                    abort_active=creds_changed,
                    reason="credentials_revoked" if creds_changed else "transport_changed",
                )
        return new_entry

    def get_client(self, profile: TransportProfile) -> httpx.AsyncClient:
        """同步获取底层客户端（兼容既有只读/测试桩路径；生产流式调用应使用 borrow / borrow_openai_client）。"""
        return self._acquire_entry(profile).client

    def get_signer(
        self,
        provider_id: int,
        auth_type: str,
        auth_config: Mapping[str, Any] | None,
        encrypted_credentials: str | None,
        *,
        provider_version: int = 0,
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

    @asynccontextmanager
    async def borrow(
        self,
        profile: TransportProfile,
        *,
        auth_type: str | None = None,
        auth_config: Mapping[str, Any] | None = None,
        encrypted_credentials: str | None = None,
    ) -> AsyncGenerator[ClientLease, None]:
        """按传输配置与供应商版本引用计数借用客户端与同版本签名器；退出时保证幂等归还一次。"""
        if self._shutting_down:
            raise ClientPoolShutdownError("模型客户端连接池正在停机排空，拒绝新的借用")
        # 兼容单测在实例上 monkeypatch `pool.get_client` 的场景（不接管外部 mock 客户端关闭权；
        # 排除 pytest monkeypatch.undo() 回填到 __dict__ 的原始绑定方法，避免污染后续测试）
        _custom_get_client = self.__dict__.get("get_client")
        if _custom_get_client is not None and getattr(_custom_get_client, "__func__", None) is not ProviderClientPool.get_client:
            signer = (
                self.get_signer(
                    profile.provider_id,
                    auth_type,
                    auth_config,
                    encrypted_credentials,
                    provider_version=profile.provider_version,
                )
                if auth_type is not None
                else None
            )
            mock_client = self.get_client(profile)
            lease = ClientLease(
                self,
                None,
                mock_client,
                provider_id=profile.provider_id,
                provider_version=profile.provider_version,
                signer=signer,
            )
            yield lease
            return

        signer: AuthSigner | None = None
        cred_fp: str | None = None
        if auth_type is not None:
            # 先构建签名器，避免凭据/配置异常导致已增加的客户端引用泄漏
            signer = self.get_signer(
                profile.provider_id,
                auth_type,
                auth_config,
                encrypted_credentials,
                provider_version=profile.provider_version,
            )
            cred_fp = credential_fingerprint(auth_type, encrypted_credentials)
        entry = self._acquire_entry(profile, cred_fingerprint=cred_fp)
        entry.active_leases += 1
        entry.zero_event.clear()
        lease = ClientLease(
            self,
            entry,
            entry.client,
            provider_id=profile.provider_id,
            provider_version=profile.provider_version,
            signer=signer,
        )
        try:
            # 清理零引用退役客户端以及因凭据轮换被立即中止的旧客户端（纳入 try/finally 保护，避免取消泄漏引用计数）
            await self._close_idle_retired()
            await self._close_aborted_retired()
            if entry.abort_reason is not None:
                raise ClientRevokedError(profile.provider_id, entry.abort_reason)
            self._assert_version_not_revoked(profile.provider_id, profile.provider_version)
            yield lease
        finally:
            await asyncio.shield(lease.release())

    @asynccontextmanager
    async def borrow_openai_client(
        self,
        profile: TransportProfile,
        *,
        auth_type: str,
        auth_config: Mapping[str, Any] | None,
        encrypted_credentials: str | None,
        request_context: RequestContext | None = None,
    ) -> AsyncGenerator[ClientLease, None]:
        """借用同版本 HTTP 客户端与签名器并封装轻量 AsyncOpenAI 客户端，覆盖整个请求/响应流。"""
        async with self.borrow(
            profile,
            auth_type=auth_type,
            auth_config=auth_config,
            encrypted_credentials=encrypted_credentials,
        ) as lease:
            assert lease.signer is not None
            auth_adapter = ProviderHttpxAuth(lease.signer, http_client=lease.client, context=request_context)
            lease.openai_client = _GatewayAsyncOpenAI(
                api_key="",
                _enforce_credentials=False,
                base_url=profile.base_url.rstrip("/"),
                http_client=lease.client,
                timeout=profile.build_timeout(),
                max_retries=0,
                custom_auth=auth_adapter,
            )
            yield lease

    def invalidate(
        self,
        provider_id: int,
        *,
        abort_active: bool = False,
        reason: str = "config_changed",
        revoked_version: int | None = None,
    ) -> int:
        """同步失效指定供应商缓存：无论 abort_active 真假均单调推进最低可新借用版本水位，阻止旧版本被再次借用或签名；
        abort_active=False 仅允许已在途旧租约平滑排空，abort_active=True 同时立即中止在途旧租约。"""
        effective_revoked_ver = revoked_version
        if effective_revoked_ver is None:
            effective_revoked_ver = self._highest_known_version(provider_id)
        if effective_revoked_ver is not None:
            self._record_revoked_version(
                provider_id,
                effective_revoked_ver,
                reason,
                overwrite_same=abort_active,
            )

        existing_signer = self._signers.get(provider_id)
        if existing_signer is not None and (effective_revoked_ver is None or existing_signer[0] <= effective_revoked_ver):
            self._signers.pop(provider_id, None)

        retired_count = 0
        removed = self._clients.get(provider_id)
        if removed is not None and not removed.closed:
            if effective_revoked_ver is None or int(removed.provider_version) <= effective_revoked_ver:
                self._clients.pop(provider_id, None)
                self._retire_entry(removed, abort_active=abort_active, reason=reason)
                retired_count += 1
        if abort_active:
            for entry in list(self._retired):
                if entry.provider_id == provider_id and not entry.closed:
                    if effective_revoked_ver is None or int(entry.provider_version) <= effective_revoked_ver:
                        self._retire_entry(entry, abort_active=True, reason=reason)
        return retired_count

    async def invalidate_async(
        self,
        provider_id: int,
        *,
        abort_active: bool = False,
        reason: str = "config_changed",
        revoked_version: int | None = None,
        drain_timeout_seconds: float | None = None,
    ) -> list[Exception]:
        """异步失效指定供应商：立即阻断旧版本新借用，立即关闭零引用退役实例，并按需等待或强制关闭受影响实例。"""
        self.invalidate(
            provider_id,
            abort_active=abort_active,
            reason=reason,
            revoked_version=revoked_version,
        )
        errors = await self._close_idle_retired()
        if abort_active:
            # 凭据立即撤销：除通知回调外，立即关闭仍在途的旧客户端底层连接，确保撤销后不再继续使用旧凭证
            revoked = self._revoked_upto_version.get(provider_id)
            cutoff_ver = revoked[0] if revoked is not None else revoked_version
            targets = [
                e
                for e in list(self._retired)
                if e.provider_id == provider_id
                and not e.closed
                and (cutoff_ver is None or int(e.provider_version) <= cutoff_ver)
            ]
            for entry in targets:
                err = await self._close_entry(entry)
                if err is not None:
                    errors.append(err)
            return errors
        if drain_timeout_seconds is not None:
            errors.extend(await self.drain_retired(timeout_seconds=drain_timeout_seconds, provider_id=provider_id))
        return errors

    async def reconcile_provider_version_async(
        self,
        provider_id: int,
        *,
        db_version: int,
        db_cred_fingerprint: str | None,
        default_abort_reason: str = "provider_version_db_sync",
    ) -> int:
        """按数据库权威版本与凭据指纹对账本池所有活跃及待排空槽位：
        - 凭据未变（普通配置变更）：立即禁止新借旧版本，已活跃旧流保持优雅排空（不抛 ClientRevokedError）；
        - 凭据变更或旧槽位无凭据指纹（无法证明未变，失败关闭）：立即中止所有旧版本在途流并关闭旧客户端。
        """
        cutoff_ver = max(0, int(db_version) - 1)
        older_entries: list[_ManagedClientEntry] = []
        active = self._clients.get(provider_id)
        if active is not None and not active.closed and int(active.provider_version) < int(db_version):
            older_entries.append(active)
        for retired in list(self._retired):
            if retired.provider_id == provider_id and not retired.closed and int(retired.provider_version) < int(db_version):
                if retired not in older_entries:
                    older_entries.append(retired)

        existing_signer = self._signers.get(provider_id)
        stale_signer = existing_signer is not None and int(existing_signer[0]) < int(db_version)
        if stale_signer:
            self._signers.pop(provider_id, None)

        if not older_entries:
            known_ver = self._highest_known_version(provider_id)
            if stale_signer or (known_ver is not None and int(db_version) > int(known_ver)):
                self._record_revoked_version(provider_id, cutoff_ver, "config_changed", overwrite_same=False)
                return 1
            return 0

        must_abort: list[_ManagedClientEntry] = []
        graceful_drain: list[_ManagedClientEntry] = []
        explicit_cred_change = False
        for entry in older_entries:
            if db_cred_fingerprint is not None and entry.cred_fingerprint is not None:
                if entry.cred_fingerprint != db_cred_fingerprint:
                    explicit_cred_change = True
                    must_abort.append(entry)
                else:
                    graceful_drain.append(entry)
            else:
                must_abort.append(entry)

        if must_abort:
            reason = "credentials_revoked" if explicit_cred_change else default_abort_reason
            self._record_revoked_version(provider_id, cutoff_ver, reason, overwrite_same=True)
            for entry in must_abort:
                if self._clients.get(provider_id) is entry:
                    self._clients.pop(provider_id, None)
                self._retire_entry(entry, abort_active=True, reason=reason)
                await self._close_entry(entry)
            for entry in graceful_drain:
                if self._clients.get(provider_id) is entry:
                    self._clients.pop(provider_id, None)
                self._retire_entry(entry, abort_active=False, reason="config_changed")
            await self._close_idle_retired()
            return len(must_abort) + len(graceful_drain)

        # 所有旧槽位均验证凭据一致（普通配置变更）：立即封禁旧版本新借，但允许在途旧流自然排空关闭
        self._record_revoked_version(provider_id, cutoff_ver, "config_changed", overwrite_same=False)
        for entry in graceful_drain:
            if self._clients.get(provider_id) is entry:
                self._clients.pop(provider_id, None)
            self._retire_entry(entry, abort_active=False, reason="config_changed")
        await self._close_idle_retired()
        return len(graceful_drain)

    async def drain_retired(
        self,
        *,
        timeout_seconds: float | None = None,
        provider_id: int | None = None,
    ) -> list[Exception]:
        """等待退役客户端引用归零并关闭；超过期限时主动中止并强制关闭残余实例，收集关闭错误。"""
        errors: list[Exception] = []
        errors.extend(await self._close_idle_retired())
        pending = [
            entry
            for entry in list(self._retired)
            if not entry.closed and (provider_id is None or entry.provider_id == provider_id)
        ]
        if not pending:
            return errors
        if timeout_seconds is not None and timeout_seconds > 0:
            deadline = time.monotonic() + float(timeout_seconds)
            for entry in pending:
                if entry.active_leases == 0 or entry.closed:
                    continue
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    break
                with suppress(TimeoutError):
                    await asyncio.wait_for(entry.zero_event.wait(), timeout=remaining)
            errors.extend(await self._close_idle_retired())

        # 超时或无等待窗口时：仅在指定了 timeout_seconds（表示要求限时排空收尾）时强制中止剩余实例
        if timeout_seconds is not None:
            still_open = [
                entry
                for entry in list(self._retired)
                if not entry.closed and (provider_id is None or entry.provider_id == provider_id)
            ]
            for entry in still_open:
                self._retire_entry(entry, abort_active=True, reason="drain_timeout")
                err = await self._close_entry(entry)
                if err is not None:
                    errors.append(err)
        return errors

    async def close_all(self, *, drain_timeout_seconds: float = 5.0) -> list[Exception]:
        """停机排空：先阻止新借用，限时等待在途请求结束，强制关闭残余客户端并收集关闭错误。"""
        self._shutting_down = True
        errors: list[Exception] = []
        try:
            self._signers.clear()
            for entry in list(self._clients.values()):
                self._retire_entry(entry, abort_active=False, reason="shutdown")
            self._clients.clear()
            errors.extend(await self.drain_retired(timeout_seconds=max(0.0, float(drain_timeout_seconds))))
            # 兜底关闭任何剩余项
            for entry in list(self._retired):
                err = await self._close_entry(entry)
                if err is not None:
                    errors.append(err)
            self._retired.clear()
            self._revoked_upto_version.clear()
        finally:
            self._shutting_down = False
        return errors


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


async def close_all_provider_clients(*, drain_timeout_seconds: float = 5.0) -> list[Exception]:
    return await _POOL.close_all(drain_timeout_seconds=drain_timeout_seconds)
