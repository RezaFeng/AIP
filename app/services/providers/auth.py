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
    """可插拔内网鉴权签名器协议。"""

    async def sign(
        self,
        method: str,
        url: str,
        headers: dict[str, str],
        body: bytes,
        *,
        client: httpx.AsyncClient | None = None,
        context: RequestContext | None = None,
    ) -> dict[str, str]: ...


HmacSignerFactory = Callable[[Mapping[str, Any], Mapping[str, Any]], AuthSigner]
_CUSTOM_HMAC_SIGNERS: PluginRegistry[str, HmacSignerFactory] = PluginRegistry("providers.auth.custom_hmac_signers")


def register_hmac_signer(profile_name: str, factory: HmacSignerFactory) -> None:
    """注册定制 HMAC/AK-SK 签名插件（企业规范到位后无需改核心网关代码）。"""
    _CUSTOM_HMAC_SIGNERS.register(profile_name.strip().lower(), factory)


def _sanitize_header_value(value: Any) -> str | None:
    if value is None:
        return None
    text = str(value).strip()
    if not text or len(text) > 512 or any(ord(ch) < 32 or ord(ch) == 127 for ch in text):
        return None
    return text


def apply_passthrough_headers(
    headers: dict[str, str],
    auth_config: Mapping[str, Any],
    context: RequestContext | None,
) -> dict[str, str]:
    """按 auth_config['passthrough_headers'] 映射表将调用人/会话上下文安全注入请求头。"""
    if context is None:
        return headers
    mapping = auth_config.get("passthrough_headers")
    if not isinstance(mapping, Mapping):
        return headers
    ctx_values = {
        "user_id": context.user_id,
        "username": context.username,
        "session_id": context.session_id,
        "thread_id": context.thread_id,
        "run_id": context.run_id,
        "trace_id": context.trace_id,
        "tenant_id": context.tenant_id,
        "tenant_slug": context.tenant_slug,
        "employee_no": context.employee_no,
        "org_code": context.org_code,
        "qos_lane": context.qos_lane.value,
    }
    for header_name, field_name in mapping.items():
        if not isinstance(header_name, str) or not isinstance(field_name, str):
            continue
        safe = _sanitize_header_value(ctx_values.get(field_name))
        if safe is not None:
            headers[header_name] = safe
    return headers


class _BaseHeaderSigner:
    def __init__(self, auth_config: Mapping[str, Any], secrets: Mapping[str, Any]) -> None:
        self._auth_config = dict(auth_config or {})
        self._secrets = dict(secrets or {})
        self._static_headers: dict[str, str] = {}
        raw_static = self._auth_config.get("static_headers")
        if isinstance(raw_static, Mapping):
            self._static_headers.update({str(k): str(v) for k, v in raw_static.items()})
        raw_secret = self._secrets.get("secret_headers")
        if isinstance(raw_secret, Mapping):
            self._static_headers.update({str(k): str(v) for k, v in raw_secret.items()})

    def _base_headers(self, incoming: dict[str, str], context: RequestContext | None) -> dict[str, str]:
        merged = dict(self._static_headers)
        merged.update(incoming)
        return apply_passthrough_headers(merged, self._auth_config, context)


class NoneSigner(_BaseHeaderSigner):
    async def sign(
        self,
        method: str,
        url: str,
        headers: dict[str, str],
        body: bytes,
        *,
        client: httpx.AsyncClient | None = None,
        context: RequestContext | None = None,
    ) -> dict[str, str]:
        del method, url, body, client
        return self._base_headers(headers, context)


class BearerSigner(_BaseHeaderSigner):
    async def sign(
        self,
        method: str,
        url: str,
        headers: dict[str, str],
        body: bytes,
        *,
        client: httpx.AsyncClient | None = None,
        context: RequestContext | None = None,
    ) -> dict[str, str]:
        del method, url, body, client
        merged = self._base_headers(headers, context)
        api_key = self._secrets.get("api_key")
        if api_key:
            merged["Authorization"] = f"Bearer {api_key}"
        return merged


class ApiKeyHeaderSigner(_BaseHeaderSigner):
    async def sign(
        self,
        method: str,
        url: str,
        headers: dict[str, str],
        body: bytes,
        *,
        client: httpx.AsyncClient | None = None,
        context: RequestContext | None = None,
    ) -> dict[str, str]:
        del method, url, body, client
        merged = self._base_headers(headers, context)
        header_name = str(self._auth_config.get("header_name") or "X-Api-Key").strip() or "X-Api-Key"
        prefix = str(self._auth_config.get("value_prefix") or "")
        api_key = self._secrets.get("api_key")
        if api_key:
            merged[header_name] = f"{prefix}{api_key}"
        return merged


class StaticHeadersSigner(_BaseHeaderSigner):
    async def sign(
        self,
        method: str,
        url: str,
        headers: dict[str, str],
        body: bytes,
        *,
        client: httpx.AsyncClient | None = None,
        context: RequestContext | None = None,
    ) -> dict[str, str]:
        del method, url, body, client
        return self._base_headers(headers, context)


class OAuth2ClientCredentialsSigner(_BaseHeaderSigner):
    """基于进程内单飞锁的 OAuth2 Client Credentials 令牌换取与自动续期签名器。"""

    def __init__(self, auth_config: Mapping[str, Any], secrets: Mapping[str, Any]) -> None:
        super().__init__(auth_config, secrets)
        # 仅保护单通道 OAuth2 access_token 缓存的惰性刷新，不包裹下游推理请求
        self._lock = asyncio.Lock()
        self._cached_token: str | None = None
        self._expires_at: float = 0.0

    async def _fetch_token(self, client: httpx.AsyncClient | None) -> str:
        now = time.monotonic()
        if self._cached_token and now < self._expires_at:
            return self._cached_token
        async with self._lock:
            now = time.monotonic()
            if self._cached_token and now < self._expires_at:
                return self._cached_token
            token_url = str(self._auth_config.get("token_url") or "").strip()
            client_id = self._secrets.get("client_id") or self._auth_config.get("client_id")
            client_secret = self._secrets.get("client_secret")
            if not token_url or not client_id or not client_secret:
                raise CustomException(status_code=400, custom_code=10005, detail="OAuth2 认证缺少 token_url、client_id 或 client_secret")
            form: dict[str, str] = {
                "grant_type": "client_credentials",
                "client_id": str(client_id),
                "client_secret": str(client_secret),
            }
            scope = self._auth_config.get("scope")
            if isinstance(scope, str) and scope.strip():
                form["scope"] = scope.strip()
            own_client = client is None
            active_client = client or httpx.AsyncClient(timeout=10.0, follow_redirects=False, trust_env=True)
            try:
                response = await active_client.post(token_url, data=form, headers={"Accept": "application/json"})
                if response.status_code != 200:
                    raise CustomException(status_code=502, custom_code=10005, detail="内网 OAuth2 令牌获取失败")
                data = response.json()
                token = data.get("access_token") if isinstance(data, dict) else None
                if not isinstance(token, str) or not token.strip():
                    raise CustomException(status_code=502, custom_code=10005, detail="内网 OAuth2 响应缺少 access_token")
                expires_in = data.get("expires_in", 300)
                ttl = max(30, int(expires_in) - 30) if isinstance(expires_in, (int, float)) else 270
                self._cached_token = token.strip()
                self._expires_at = time.monotonic() + ttl
                return self._cached_token
            finally:
                if own_client:
                    await active_client.aclose()

    async def sign(
        self,
        method: str,
        url: str,
        headers: dict[str, str],
        body: bytes,
        *,
        client: httpx.AsyncClient | None = None,
        context: RequestContext | None = None,
    ) -> dict[str, str]:
        del method, url, body
        merged = self._base_headers(headers, context)
        token = await self._fetch_token(client)
        header_name = str(self._auth_config.get("header_name") or "Authorization").strip() or "Authorization"
        prefix = str(self._auth_config.get("value_prefix") or "Bearer ")
        merged[header_name] = f"{prefix}{token}"
        return merged


class CanonicalHmacAkSkSigner(_BaseHeaderSigner):
    """通用 Canonical HMAC-SHA256 AK/SK 签名模板，可通过 register_hmac_signer 替换为企业专用算法。"""

    async def sign(
        self,
        method: str,
        url: str,
        headers: dict[str, str],
        body: bytes,
        *,
        client: httpx.AsyncClient | None = None,
        context: RequestContext | None = None,
    ) -> dict[str, str]:
        del client
        merged = self._base_headers(headers, context)
        ak = self._secrets.get("access_key")
        sk = self._secrets.get("secret_key")
        if not ak or not sk:
            raise CustomException(status_code=400, custom_code=10005, detail="HMAC/AK-SK 认证缺少 access_key 或 secret_key")
        parsed = urlsplit(url)
        timestamp = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
        nonce = uuid4().hex
        body_hash = hashlib.sha256(body or b"").hexdigest()
        canonical = "\n".join((method.upper(), parsed.path or "/", parsed.query or "", timestamp, nonce, body_hash))
        signature = hmac.new(str(sk).encode("utf-8"), canonical.encode("utf-8"), hashlib.sha256).hexdigest()

        ak_header = str(self._auth_config.get("ak_header") or "X-Access-Key").strip() or "X-Access-Key"
        ts_header = str(self._auth_config.get("timestamp_header") or "X-Timestamp").strip() or "X-Timestamp"
        nonce_header = str(self._auth_config.get("nonce_header") or "X-Nonce").strip() or "X-Nonce"
        sig_header = str(self._auth_config.get("signature_header") or "X-Signature").strip() or "X-Signature"
        merged[ak_header] = str(ak)
        merged[ts_header] = timestamp
        merged[nonce_header] = nonce
        merged[sig_header] = signature
        return merged


class ProviderHttpxAuth(httpx.Auth):
    """将异步 AuthSigner 与动态上下文头桥接为 httpx.Auth，供官方 OpenAI SDK 与直连请求共用。"""

    requires_request_body = True

    def __init__(
        self,
        signer: AuthSigner,
        *,
        http_client: httpx.AsyncClient | None = None,
        context: RequestContext | None = None,
    ) -> None:
        self._signer = signer
        self._http_client = http_client
        self._context = context

    async def async_auth_flow(self, request: httpx.Request) -> AsyncGenerator[httpx.Request, httpx.Response]:
        incoming = {key: value for key, value in request.headers.items()}
        if self._context is not None:
            for header_name, raw_val in (
                ("X-Session-Id", self._context.session_id),
                ("X-Thread-Id", self._context.thread_id),
                ("X-Run-Id", self._context.run_id),
            ):
                safe = _sanitize_header_value(raw_val)
                if safe is not None:
                    incoming[header_name] = safe
        signed = await self._signer.sign(
            request.method,
            str(request.url),
            incoming,
            request.content or b"",
            client=self._http_client,
            context=self._context,
        )
        for key, value in signed.items():
            request.headers[key] = value
        yield request


def build_auth_signer(
    auth_type: str,
    auth_config: Mapping[str, Any] | None,
    encrypted_credentials: str | None,
) -> AuthSigner:
    """根据连接认证类型与加密凭据构造对应的异步签名器实例。"""
    config = dict(auth_config or {})
    secrets = decrypt_provider_credentials(encrypted_credentials)
    if isinstance(config.get("static_headers"), Mapping):
        validate_headers(config["static_headers"])
    if isinstance(secrets.get("secret_headers"), Mapping):
        validate_headers(secrets["secret_headers"])

    resolved = ProviderAuthType(auth_type or ProviderAuthType.NONE)
    if resolved == ProviderAuthType.NONE:
        return NoneSigner(config, secrets)
    if resolved == ProviderAuthType.BEARER:
        return BearerSigner(config, secrets)
    if resolved == ProviderAuthType.API_KEY_HEADER:
        return ApiKeyHeaderSigner(config, secrets)
    if resolved == ProviderAuthType.STATIC_HEADERS:
        return StaticHeadersSigner(config, secrets)
    if resolved == ProviderAuthType.OAUTH2_CLIENT_CREDENTIALS:
        return OAuth2ClientCredentialsSigner(config, secrets)
    if resolved == ProviderAuthType.HMAC_AK_SK:
        profile = str(config.get("hmac_profile") or "").strip().lower()
        if profile and profile in _CUSTOM_HMAC_SIGNERS:
            return _CUSTOM_HMAC_SIGNERS[profile](config, secrets)
        return CanonicalHmacAkSkSigner(config, secrets)
    raise CustomException(status_code=400, custom_code=10005, detail="不支持的供应商认证方式")
