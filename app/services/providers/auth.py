# -*- coding: utf-8 -*-
"""推理通道可插拔认证签名器、httpx.Auth 适配器与动态上下文头透传（providers 域私有模块）。"""

import asyncio
from collections.abc import AsyncGenerator, Callable, Mapping
from dataclasses import dataclass
from datetime import datetime, timezone
import hashlib
import hmac
import time
from typing import Any, Protocol
from urllib.parse import urlsplit
from uuid import uuid4

import httpx

from app.core.concurrency import QoSLane
from app.core.credentials import decrypt_provider_credentials
from app.core.custom_exception import CustomException
from app.core.enums.model import ModelCallRole, ProviderAuthType
from app.core.registry import PluginRegistry
from app.services.providers.dialects import validate_headers

_PASSTHROUGH_FIELDS = (
    "user_id", "username", "session_id", "thread_id", "run_id", "trace_id",
    "tenant_id", "tenant_slug", "employee_no", "org_code", "qos_lane",
)


@dataclass(frozen=True, slots=True)
class RequestContext:
    """随单次推理请求透传的审计与会话亲和上下文。"""

    user_id: int | None = None
    username: str | None = None
    session_id: str | None = None
    thread_id: str | None = None
    run_id: str | None = None
    trace_id: str | None = None
    tenant_id: int | None = None
    tenant_slug: str | None = None
    employee_no: str | None = None
    org_code: str | None = None
    qos_lane: QoSLane = QoSLane.P0_INTERACTIVE
    call_role: str = ModelCallRole.PRIMARY.value


class AuthSigner(Protocol):
    async def sign(
        self, method: str, url: str, headers: dict[str, str], body: bytes,
        *, client: httpx.AsyncClient | None = None, context: RequestContext | None = None,
    ) -> dict[str, str]: ...


HmacSignerFactory = Callable[[Mapping[str, Any], Mapping[str, Any]], AuthSigner]
_CUSTOM_HMAC_SIGNERS: PluginRegistry[str, HmacSignerFactory] = PluginRegistry("providers.auth.custom_hmac_signers")


def register_hmac_signer(profile_name: str, factory: HmacSignerFactory) -> None:
    _CUSTOM_HMAC_SIGNERS.register(profile_name.strip().lower(), factory)


def _sanitize_header_value(value: Any) -> str | None:
    if value is None:
        return None
    text = str(value).strip()
    return None if (not text or len(text) > 512 or any(ord(ch) < 32 or ord(ch) == 127 for ch in text)) else text


def apply_passthrough_headers(
    headers: dict[str, str], auth_config: Mapping[str, Any], context: RequestContext | None,
) -> dict[str, str]:
    """按 auth_config['passthrough_headers'] 将调用人/会话上下文安全注入请求头。"""
    if context is None:
        return headers
    mapping = auth_config.get("passthrough_headers")
    if not isinstance(mapping, Mapping):
        return headers
    for header_name, field_name in mapping.items():
        if isinstance(header_name, str) and isinstance(field_name, str) and field_name in _PASSTHROUGH_FIELDS:
            raw = context.qos_lane.value if field_name == "qos_lane" else getattr(context, field_name)
            if (safe := _sanitize_header_value(raw)) is not None:
                headers[header_name] = safe
    return headers


class _BaseHeaderSigner:
    def __init__(self, auth_config: Mapping[str, Any], secrets: Mapping[str, Any]) -> None:
        self._auth_config = dict(auth_config or {})
        self._secrets = dict(secrets or {})
        self._static_headers: dict[str, str] = {}
        for source in (self._auth_config.get("static_headers"), self._secrets.get("secret_headers")):
            if isinstance(source, Mapping):
                self._static_headers.update({str(k): str(v) for k, v in source.items()})

    def _base_headers(self, incoming: dict[str, str], context: RequestContext | None) -> dict[str, str]:
        return apply_passthrough_headers({**self._static_headers, **incoming}, self._auth_config, context)

    def _header_name(self, key: str, default: str) -> str:
        return str(self._auth_config.get(key) or default).strip() or default

    async def sign(
        self, method: str, url: str, headers: dict[str, str], body: bytes,
        *, client: httpx.AsyncClient | None = None, context: RequestContext | None = None,
    ) -> dict[str, str]:
        del method, url, body, client
        return self._base_headers(headers, context)


class NoneSigner(_BaseHeaderSigner):
    pass


class StaticHeadersSigner(_BaseHeaderSigner):
    pass


class BearerSigner(_BaseHeaderSigner):
    async def sign(
        self, method: str, url: str, headers: dict[str, str], body: bytes,
        *, client: httpx.AsyncClient | None = None, context: RequestContext | None = None,
    ) -> dict[str, str]:
        merged = await super().sign(method, url, headers, body, client=client, context=context)
        if api_key := self._secrets.get("api_key"):
            merged["Authorization"] = f"Bearer {api_key}"
        return merged


class ApiKeyHeaderSigner(_BaseHeaderSigner):
    async def sign(
        self, method: str, url: str, headers: dict[str, str], body: bytes,
        *, client: httpx.AsyncClient | None = None, context: RequestContext | None = None,
    ) -> dict[str, str]:
        merged = await super().sign(method, url, headers, body, client=client, context=context)
        if api_key := self._secrets.get("api_key"):
            merged[self._header_name("header_name", "X-Api-Key")] = f"{self._auth_config.get('value_prefix') or ''}{api_key}"
        return merged


class OAuth2ClientCredentialsSigner(_BaseHeaderSigner):
    """基于进程内单飞锁的 OAuth2 Client Credentials 令牌换取与自动续期签名器。"""

    def __init__(self, auth_config: Mapping[str, Any], secrets: Mapping[str, Any]) -> None:
        super().__init__(auth_config, secrets)
        self._lock = asyncio.Lock()
        self._cached_token: str | None = None
        self._expires_at = 0.0

    async def _fetch_token(self, client: httpx.AsyncClient | None) -> str:
        if self._cached_token and time.monotonic() < self._expires_at:
            return self._cached_token
        async with self._lock:
            if self._cached_token and time.monotonic() < self._expires_at:
                return self._cached_token
            token_url = str(self._auth_config.get("token_url") or "").strip()
            client_id = self._secrets.get("client_id") or self._auth_config.get("client_id")
            client_secret = self._secrets.get("client_secret")
            if not token_url or not client_id or not client_secret:
                raise CustomException(status_code=400, custom_code=10005, detail="OAuth2 认证缺少 token_url、client_id 或 client_secret")
            form = {"grant_type": "client_credentials", "client_id": str(client_id), "client_secret": str(client_secret)}
            if isinstance(scope := self._auth_config.get("scope"), str) and scope.strip():
                form["scope"] = scope.strip()
            active = client or httpx.AsyncClient(timeout=10.0, follow_redirects=False, trust_env=True)
            try:
                response = await active.post(token_url, data=form, headers={"Accept": "application/json"})
                if response.status_code != 200:
                    raise CustomException(status_code=502, custom_code=10005, detail="内网 OAuth2 令牌获取失败")
                data = response.json()
                token = data.get("access_token") if isinstance(data, dict) else None
                if not isinstance(token, str) or not token.strip():
                    raise CustomException(status_code=502, custom_code=10005, detail="内网 OAuth2 响应缺少 access_token")
                expires_in = data.get("expires_in", 300)
                ttl = max(30, int(expires_in) - 30) if isinstance(expires_in, (int, float)) else 270
                self._cached_token, self._expires_at = token.strip(), time.monotonic() + ttl
                return self._cached_token
            finally:
                if client is None:
                    await active.aclose()

    async def sign(
        self, method: str, url: str, headers: dict[str, str], body: bytes,
        *, client: httpx.AsyncClient | None = None, context: RequestContext | None = None,
    ) -> dict[str, str]:
        del method, url, body
        merged = self._base_headers(headers, context)
        token = await self._fetch_token(client)
        merged[self._header_name("header_name", "Authorization")] = f"{self._auth_config.get('value_prefix') or 'Bearer '}{token}"
        return merged


class CanonicalHmacAkSkSigner(_BaseHeaderSigner):
    """通用 Canonical HMAC-SHA256 AK/SK 签名模板，可通过 register_hmac_signer 替换为企业专用算法。"""

    async def sign(
        self, method: str, url: str, headers: dict[str, str], body: bytes,
        *, client: httpx.AsyncClient | None = None, context: RequestContext | None = None,
    ) -> dict[str, str]:
        del client
        merged = self._base_headers(headers, context)
        ak, sk = self._secrets.get("access_key"), self._secrets.get("secret_key")
        if not ak or not sk:
            raise CustomException(status_code=400, custom_code=10005, detail="HMAC/AK-SK 认证缺少 access_key 或 secret_key")
        parsed = urlsplit(url)
        timestamp = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
        nonce = uuid4().hex
        canonical = "\n".join((method.upper(), parsed.path or "/", parsed.query or "", timestamp, nonce, hashlib.sha256(body or b"").hexdigest()))
        signature = hmac.new(str(sk).encode("utf-8"), canonical.encode("utf-8"), hashlib.sha256).hexdigest()
        merged[self._header_name("ak_header", "X-Access-Key")] = str(ak)
        merged[self._header_name("timestamp_header", "X-Timestamp")] = timestamp
        merged[self._header_name("nonce_header", "X-Nonce")] = nonce
        merged[self._header_name("signature_header", "X-Signature")] = signature
        return merged


class ProviderHttpxAuth(httpx.Auth):
    """将异步 AuthSigner 与动态上下文头桥接为 httpx.Auth。"""

    requires_request_body = True

    def __init__(self, signer: AuthSigner, *, http_client: httpx.AsyncClient | None = None, context: RequestContext | None = None) -> None:
        self._signer, self._http_client, self._context = signer, http_client, context

    async def async_auth_flow(self, request: httpx.Request) -> AsyncGenerator[httpx.Request, httpx.Response]:
        incoming = dict(request.headers.items())
        if self._context is not None:
            for name, val in (("X-Session-Id", self._context.session_id), ("X-Thread-Id", self._context.thread_id), ("X-Run-Id", self._context.run_id)):
                if (safe := _sanitize_header_value(val)) is not None:
                    incoming[name] = safe
        signed = await self._signer.sign(
            request.method, str(request.url), incoming, request.content or b"",
            client=self._http_client, context=self._context,
        )
        request.headers.update(signed)
        yield request


_SIGNER_CLASSES: dict[ProviderAuthType, type[_BaseHeaderSigner]] = {
    ProviderAuthType.NONE: NoneSigner,
    ProviderAuthType.BEARER: BearerSigner,
    ProviderAuthType.API_KEY_HEADER: ApiKeyHeaderSigner,
    ProviderAuthType.STATIC_HEADERS: StaticHeadersSigner,
    ProviderAuthType.OAUTH2_CLIENT_CREDENTIALS: OAuth2ClientCredentialsSigner,
}


def build_auth_signer(auth_type: str, auth_config: Mapping[str, Any] | None, encrypted_credentials: str | None) -> AuthSigner:
    config = dict(auth_config or {})
    secrets = decrypt_provider_credentials(encrypted_credentials)
    for headers in (config.get("static_headers"), secrets.get("secret_headers")):
        if isinstance(headers, Mapping):
            validate_headers(headers)
    resolved = ProviderAuthType(auth_type or ProviderAuthType.NONE)
    if resolved == ProviderAuthType.HMAC_AK_SK:
        profile = str(config.get("hmac_profile") or "").strip().lower()
        if profile and profile in _CUSTOM_HMAC_SIGNERS:
            return _CUSTOM_HMAC_SIGNERS[profile](config, secrets)
        return CanonicalHmacAkSkSigner(config, secrets)
    if (cls := _SIGNER_CLASSES.get(resolved)) is not None:
        return cls(config, secrets)
    raise CustomException(status_code=400, custom_code=10005, detail="不支持的供应商认证方式")
