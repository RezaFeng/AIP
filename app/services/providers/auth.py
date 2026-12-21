# -*- coding: utf-8 -*-
"""推理通道可插拔认证签名器、httpx.Auth 适配器与动态上下文头透传（providers 域私有模块）。"""
import asyncio
from collections.abc import AsyncGenerator, Callable, Mapping
from dataclasses import dataclass
from datetime import datetime, timezone
import hashlib
import hmac
import time
from typing import Any, NoReturn
from urllib.parse import urlsplit
from uuid import uuid4
import httpx
from app.core.concurrency import QoSLane
from app.core.credentials import decrypt_provider_credentials
from app.core.custom_exception import CustomException
from app.core.enums.model import ModelCallRole, ProviderAuthType as _PAT
from app.core.registry import PluginRegistry
from app.services.providers.dialects import validate_headers

_PASSTHROUGH = frozenset({
    "user_id", "username", "session_id", "thread_id", "run_id", "trace_id", "tenant_id", "tenant_slug", "employee_no", "org_code", "qos_lane"})
AuthSigner = Any
HmacSignerFactory = Callable[[Mapping[str, Any], Mapping[str, Any]], AuthSigner]
_CUSTOM_HMAC_SIGNERS: PluginRegistry[str, HmacSignerFactory] = PluginRegistry("providers.auth.custom_hmac_signers")
def register_hmac_signer(profile_name: str, factory: HmacSignerFactory) -> None:
    _CUSTOM_HMAC_SIGNERS.register(profile_name.strip().lower(), factory)
def _safe(value: Any) -> str | None:
    t = str(value).strip() if value is not None else ""
    return None if (not t or len(t) > 512 or any(ord(c) < 32 or ord(c) == 127 for c in t)) else t
def _err(status: int, detail: str) -> NoReturn:
    raise CustomException(status_code=status, custom_code=10005, detail=detail)
@dataclass(frozen=True, slots=True)
class RequestContext:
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
class _HeaderSigner:
    def __init__(self, auth_type: _PAT, cfg: Mapping[str, Any], secrets: Mapping[str, Any]) -> None:
        self._type, self._cfg, self._sec, self._lock, self._tok, self._exp = auth_type, dict(cfg or {}), dict(secrets or {}), asyncio.Lock(), None, 0.0
        self._static = {str(k): str(v) for s in (self._cfg.get("static_headers"), self._sec.get("secret_headers"))
                        if isinstance(s, Mapping) for k, v in s.items()}
    def _h(self, key: str, default: str) -> str:
        return str(self._cfg.get(key) or default).strip() or default
    async def _oauth(self, client: httpx.AsyncClient | None) -> str:
        async with self._lock:
            if self._tok and time.monotonic() < self._exp:
                return self._tok
            url, cid = str(self._cfg.get("token_url") or "").strip(), self._sec.get("client_id") or self._cfg.get("client_id")
            if not (url and cid and (csec := self._sec.get("client_secret"))):
                _err(400, "OAuth2 认证缺少 token_url、client_id 或 client_secret")
            form = {"grant_type": "client_credentials", "client_id": str(cid), "client_secret": str(csec),
                    **({"scope": sc.strip()} if isinstance(sc := self._cfg.get("scope"), str) and sc.strip() else {})}
            active = client or httpx.AsyncClient(timeout=10.0, follow_redirects=False, trust_env=True)
            try:
                resp = await active.post(url, data=form, headers={"Accept": "application/json"})
                data = resp.json() if resp.status_code == 200 else _err(502, "内网 OAuth2 令牌获取失败")
                if not isinstance(tok := (data.get("access_token") if isinstance(data, dict) else None), str) or not tok.strip():
                    _err(502, "内网 OAuth2 响应缺少 access_token")
                exp = data.get("expires_in", 300)
                self._tok, self._exp = tok.strip(), time.monotonic() + (max(30, int(exp) - 30) if isinstance(exp, (int, float)) else 270)
                return self._tok
            finally:
                if client is None:
                    await active.aclose()
    async def sign(self, method: str, url: str, headers: dict[str, str], body: bytes, *, client: httpx.AsyncClient | None = None,
                   context: RequestContext | None = None) -> dict[str, str]:
        m = {**self._static, **headers}
        if context is not None and isinstance(pmap := self._cfg.get("passthrough_headers"), Mapping):
            m.update({hdr: v for hdr, fld in pmap.items() if isinstance(hdr, str) and isinstance(fld, str) and fld in _PASSTHROUGH
                      and (v := _safe(context.qos_lane.value if fld == "qos_lane" else getattr(context, fld))) is not None})
        if self._type == _PAT.BEARER and (key := self._sec.get("api_key")):
            m["Authorization"] = f"Bearer {key}"
        elif self._type == _PAT.API_KEY_HEADER and (key := self._sec.get("api_key")):
            m[self._h("header_name", "X-Api-Key")] = f"{self._cfg.get('value_prefix') or ''}{key}"
        elif self._type == _PAT.OAUTH2_CLIENT_CREDENTIALS:
            m[self._h("header_name", "Authorization")] = f"{self._cfg.get('value_prefix') or 'Bearer '}{await self._oauth(client)}"
        elif self._type == _PAT.HMAC_AK_SK:
            if not (ak := self._sec.get("access_key")) or not (sk := self._sec.get("secret_key")):
                _err(400, "HMAC/AK-SK 认证缺少 access_key 或 secret_key")
            p, ts, nonce = urlsplit(url), datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ"), uuid4().hex
            canon = "\n".join((method.upper(), p.path or "/", p.query or "", ts, nonce, hashlib.sha256(body or b"").hexdigest()))
            m.update({self._h("ak_header", "X-Access-Key"): str(ak), self._h("timestamp_header", "X-Timestamp"): ts,
                      self._h("nonce_header", "X-Nonce"): nonce,
                      self._h("signature_header", "X-Signature"): hmac.new(str(sk).encode(), canon.encode(), hashlib.sha256).hexdigest()})
        return m
class ProviderHttpxAuth(httpx.Auth):
    requires_request_body = True
    def __init__(self, signer: AuthSigner, *, http_client: httpx.AsyncClient | None = None, context: RequestContext | None = None) -> None:
        self._signer, self._http, self._ctx = signer, http_client, context
    async def async_auth_flow(self, request: httpx.Request) -> AsyncGenerator[httpx.Request, httpx.Response]:
        inc = dict(request.headers.items())
        if self._ctx is not None:
            inc.update({k: s for k, v in (("X-Session-Id", self._ctx.session_id), ("X-Thread-Id", self._ctx.thread_id), ("X-Run-Id", self._ctx.run_id))
                        if (s := _safe(v)) is not None})
        request.headers.update(await self._signer.sign(
            request.method, str(request.url), inc, request.content or b"", client=self._http, context=self._ctx))
        yield request
def build_auth_signer(auth_type: str, auth_config: Mapping[str, Any] | None, encrypted_credentials: str | None) -> AuthSigner:
    cfg, sec = dict(auth_config or {}), decrypt_provider_credentials(encrypted_credentials)
    for hdrs in (cfg.get("static_headers"), sec.get("secret_headers")):
        if isinstance(hdrs, Mapping):
            validate_headers(hdrs)
    resolved = _PAT(auth_type or _PAT.NONE)
    if resolved == _PAT.HMAC_AK_SK and (prof := str(cfg.get("hmac_profile") or "").strip().lower()) in _CUSTOM_HMAC_SIGNERS:
        return _CUSTOM_HMAC_SIGNERS[prof](cfg, sec)
    return _HeaderSigner(resolved, cfg, sec)
