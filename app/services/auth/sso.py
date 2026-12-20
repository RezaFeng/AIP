# -*- coding: utf-8 -*-
"""可插拔 4A / OIDC 单点登录（SSO）与上游 4A 令牌托管领域服务。"""

import asyncio
from collections import OrderedDict
from collections.abc import Mapping
from datetime import datetime, timedelta
import json
import math
import re
import secrets
import time
from typing import Any
from urllib.parse import urlsplit
from uuid import uuid4

from authlib.common.urls import add_params_to_uri
from authlib.jose import JsonWebKey, JsonWebToken
from authlib.jose.errors import JoseError
from authlib.oauth2.rfc7636 import create_s256_code_challenge
from authlib.oidc.core import CodeIDToken
import httpx
from loguru import logger
from redis.exceptions import RedisError
from sqlalchemy import func, or_, select
from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.credentials import decrypt_credentials, encrypt_credentials
from app.core.custom_exception import CustomException
from app.core.enums.common import UserRole
from app.core.enums.governance import BuiltinRoleCode, TenantMemberStatus
from app.core.security import ACCESS_TOKEN_SECONDS, make_access_token, utc_now
from app.core.tenant import system_cross_tenant_scope, tenant_scope
from app.db.redis_client import get_redis_pool
from app.models.auth import Admin, ExternalIdentity
from app.models.base import shanghai_now
from app.models.tenant import Tenant, TenantMember
from app.schemas.auth import (
    SsoAuthorizeIn,
    SsoAuthorizeOut,
    SsoCallbackIn,
    SsoCallbackOut,
    SsoIdpConfigIn,
    SsoIdpConfigOut,
    UserOut,
)
from app.services.auth.identity import audit, create_session, find_login_user
from app.services.auth.rbac import ensure_builtin_roles
from app.services.auth.tenants import enroll_tenant_member, ensure_default_tenant

_PLATFORM_IDP_KEY = "platform_4a"
_PLATFORM_IDP_SECRET_HEADER = "platform_4a_client_secret"
_STATE_TTL_SECONDS = 600
_STATE_REDIS_KEY_PREFIX = "ypoint:sso:state:"
_STATE_REDIS_TIMEOUT_SECONDS = 2.0
_CONSUMED_STATE_MAX = 4096
_CONSUMED_STATES: OrderedDict[str, float] = OrderedDict()
_USERNAME_SANITIZE_RE = re.compile(r"[^a-z0-9_]+")
_SENSITIVE_CLAIM_KEYS = frozenset({"access_token", "refresh_token", "id_token", "password", "secret", "client_secret"})


def _validate_http_url(url: str, *, label: str) -> str:
    cleaned = url.strip()
    parts = urlsplit(cleaned)
    if parts.scheme not in ("http", "https") or not parts.hostname:
        raise CustomException(status_code=422, error_code="INVALID_IDP_CONFIG", detail=f"{label}必须是有效的 HTTP/HTTPS 地址")
    return cleaned


def _prune_consumed_states(now_ts: float) -> None:
    while _CONSUMED_STATES:
        oldest_jti, exp_ts = next(iter(_CONSUMED_STATES.items()))
        if exp_ts <= now_ts or len(_CONSUMED_STATES) > _CONSUMED_STATE_MAX:
            _CONSUMED_STATES.pop(oldest_jti, None)
        else:
            break


def _consume_state_jti_local(jti: str, exp_ts: float, *, now_ts: float | None = None) -> None:
    current_ts = time.time() if now_ts is None else now_ts
    _prune_consumed_states(current_ts)
    if jti in _CONSUMED_STATES:
        raise CustomException(status_code=400, error_code="SSO_STATE_REPLAYED", detail="SSO 状态令牌已被使用，请重新发起登录")
    _CONSUMED_STATES[jti] = exp_ts
    _prune_consumed_states(current_ts)


async def _consume_state_jti(
    jti: str,
    exp_ts: float,
    *,
    redis_enabled: bool | None = None,
) -> None:
    """消费一次性 SSO state 随机数：Redis 启用时通过原子 SET NX EX 跨副本防重放，无 Redis 环境保留有界本地字典。"""
    now_ts = time.time()
    if redis_enabled is not False:
        redis = None
        try:
            redis = await get_redis_pool()
        except RuntimeError:
            if redis_enabled is True:
                logger.warning("SSO state 防重放已启用 Redis 但连接池未初始化，拒绝放行")
                raise CustomException(
                    status_code=503,
                    error_code="SSO_UNAVAILABLE",
                    detail="SSO 状态防重放服务暂时不可用，请稍后重试",
                ) from None
        if redis is None and redis_enabled is True:
            logger.warning("SSO state 防重放已启用 Redis 但连接池为空，拒绝放行")
            raise CustomException(
                status_code=503,
                error_code="SSO_UNAVAILABLE",
                detail="SSO 状态防重放服务暂时不可用，请稍后重试",
            )
        if redis is not None:
            ttl_seconds = max(1, math.ceil(exp_ts - now_ts))
            redis_key = f"{_STATE_REDIS_KEY_PREFIX}{jti}"
            try:
                acquired = await asyncio.wait_for(
                    redis.set(redis_key, "1", nx=True, ex=ttl_seconds),
                    timeout=_STATE_REDIS_TIMEOUT_SECONDS,
                )
            except (RedisError, TimeoutError, OSError) as exc:
                logger.warning("SSO state Redis 原子消费失败，拒绝放行 error_type={}", type(exc).__name__)
                raise CustomException(
                    status_code=503,
                    error_code="SSO_UNAVAILABLE",
                    detail="SSO 状态防重放服务暂时不可用，请稍后重试",
                ) from None
            if not acquired:
                raise CustomException(
                    status_code=400,
                    error_code="SSO_STATE_REPLAYED",
                    detail="SSO 状态令牌已被使用，请重新发起登录",
                )
            return

    _consume_state_jti_local(jti, exp_ts, now_ts=now_ts)


def _seal_sso_state(payload: dict[str, Any]) -> str:
    raw = json.dumps(payload, ensure_ascii=False, separators=(",", ":"))
    token = encrypt_credentials(raw, {})
    if not token:
        raise CustomException(status_code=503, error_code="SSO_UNAVAILABLE", detail="无法签发 SSO 状态令牌")
    return token


async def _unseal_sso_state(state: str, *, redis_enabled: bool | None = None) -> dict[str, Any]:
    try:
        raw, _ = decrypt_credentials(state)
        if not raw:
            raise ValueError("empty state")
        data = json.loads(raw)
        if not isinstance(data, dict):
            raise ValueError("invalid state shape")
    except (CustomException, ValueError, TypeError, json.JSONDecodeError):
        raise CustomException(status_code=400, error_code="INVALID_SSO_STATE", detail="SSO 状态令牌无效或已损坏") from None

    exp = data.get("exp")
    jti = data.get("jti")
    if not isinstance(exp, (int, float)) or exp <= time.time() or not isinstance(jti, str) or not jti:
        raise CustomException(status_code=400, error_code="SSO_STATE_EXPIRED", detail="SSO 登录状态已过期，请重新发起登录")
    await _consume_state_jti(jti, float(exp), redis_enabled=redis_enabled)
    return data


def _sanitize_claims_snapshot(claims: Mapping[str, Any]) -> dict[str, Any]:
    sanitized: dict[str, Any] = {}
    for key, value in claims.items():
        if str(key).lower() in _SENSITIVE_CLAIM_KEYS:
            continue
        if isinstance(value, (str, int, float, bool)) or value is None:
            sanitized[str(key)] = value
        elif isinstance(value, list):
            sanitized[str(key)] = [v for v in value[:32] if isinstance(v, (str, int, float, bool))]
    return sanitized


def _idp_config_to_out(cfg: Mapping[str, Any] | None, *, has_secret: bool) -> SsoIdpConfigOut:
    if not isinstance(cfg, Mapping) or not cfg:
        return SsoIdpConfigOut(enabled=False, has_client_secret=has_secret)
    return SsoIdpConfigOut(
        enabled=bool(cfg.get("enabled", False)),
        provider_key=cfg.get("provider_key"),
        issuer=cfg.get("issuer"),
        authorization_endpoint=cfg.get("authorization_endpoint"),
        token_endpoint=cfg.get("token_endpoint"),
        userinfo_endpoint=cfg.get("userinfo_endpoint"),
        jwks_uri=cfg.get("jwks_uri"),
        has_inline_jwks=bool(cfg.get("jwks")),
        client_id=cfg.get("client_id"),
        has_client_secret=has_secret,
        scopes=list(cfg.get("scopes") or ["openid", "profile", "email"]),
        allowed_redirect_uris=list(cfg.get("allowed_redirect_uris") or []),
        id_token_algs=list(cfg.get("id_token_algs") or ["RS256", "ES256"]),
        claim_mapping=dict(cfg.get("claim_mapping") or {}),
    )


def _normalize_idp_config_dict(body: SsoIdpConfigIn) -> dict[str, Any]:
    issuer = _validate_http_url(body.issuer, label="OIDC Issuer")
    auth_ep = _validate_http_url(body.authorization_endpoint, label="授权端点")
    token_ep = _validate_http_url(body.token_endpoint, label="令牌端点")
    userinfo_ep = _validate_http_url(body.userinfo_endpoint, label="UserInfo 端点") if body.userinfo_endpoint else None
    jwks_uri = _validate_http_url(body.jwks_uri, label="JWKS 地址") if body.jwks_uri else None
    redirect_uris = [_validate_http_url(uri, label="回调白名单地址") for uri in body.allowed_redirect_uris]
    scopes = [s.strip() for s in body.scopes if s and s.strip()]
    if "openid" not in scopes:
        scopes.insert(0, "openid")
    algs = [a.strip() for a in body.id_token_algs if a and a.strip()] or ["RS256", "ES256"]
    return {
        "enabled": bool(body.enabled),
        "provider_key": body.provider_key.strip().lower(),
        "issuer": issuer,
        "authorization_endpoint": auth_ep,
        "token_endpoint": token_ep,
        "userinfo_endpoint": userinfo_ep,
        "jwks_uri": jwks_uri,
        "jwks": dict(body.jwks) if isinstance(body.jwks, dict) else None,
        "client_id": body.client_id.strip(),
        "scopes": scopes,
        "allowed_redirect_uris": redirect_uris,
        "id_token_algs": algs,
        "claim_mapping": {str(k): str(v) for k, v in body.claim_mapping.items() if k and v},
    }


async def get_platform_idp_config(db: AsyncSession) -> SsoIdpConfigOut:
    """读取平台级统一 4A / OIDC IdP 配置（不回显密钥明文）。"""
    with system_cross_tenant_scope("sso_read_platform_idp"):
        tenant, _ = await ensure_default_tenant(db)
        raw_cfg = (tenant.idp_config or {}).get(_PLATFORM_IDP_KEY)
        _, secret_headers = decrypt_credentials(tenant.encrypted_idp_credentials)
        has_secret = bool(secret_headers.get(_PLATFORM_IDP_SECRET_HEADER))
    return _idp_config_to_out(raw_cfg if isinstance(raw_cfg, dict) else None, has_secret=has_secret)


async def update_platform_idp_config(
    db: AsyncSession,
    *,
    actor_id: int,
    body: SsoIdpConfigIn,
) -> SsoIdpConfigOut:
    """平台管理员配置平台级统一 4A / OIDC IdP（tenant_id=NULL，跨租户可信）。"""
    normalized = _normalize_idp_config_dict(body)
    with system_cross_tenant_scope("sso_update_platform_idp"):
        tenant, _ = await ensure_default_tenant(db)
        new_idp_map = dict(tenant.idp_config or {})
        new_idp_map[_PLATFORM_IDP_KEY] = normalized
        tenant.idp_config = new_idp_map

        existing_secret, existing_headers = decrypt_credentials(tenant.encrypted_idp_credentials)
        headers_copy = dict(existing_headers)
        if "client_secret" in body.model_fields_set:
            if body.client_secret:
                headers_copy[_PLATFORM_IDP_SECRET_HEADER] = body.client_secret
            else:
                headers_copy.pop(_PLATFORM_IDP_SECRET_HEADER, None)
        tenant.encrypted_idp_credentials = encrypt_credentials(existing_secret, headers_copy)
        tenant.version += 1
        audit(
            db,
            "sso.platform_idp_updated",
            actor_id=actor_id,
            tenant_id=None,
            resource_type="platform_idp",
            resource_id=normalized["provider_key"],
            details={"enabled": normalized["enabled"], "issuer": normalized["issuer"]},
        )
        await db.commit()
        has_secret = bool(headers_copy.get(_PLATFORM_IDP_SECRET_HEADER))
    return _idp_config_to_out(normalized, has_secret=has_secret)


async def update_tenant_idp_config(
    db: AsyncSession,
    *,
    tenant_id: int,
    actor_id: int,
    body: SsoIdpConfigIn,
) -> SsoIdpConfigOut:
    """配置指定租户的私有 OIDC IdP（登录会话严格锁定在该租户内）。"""
    normalized = _normalize_idp_config_dict(body)
    tenant = await db.scalar(select(Tenant).where(Tenant.id == tenant_id, Tenant.is_deleted == 0))
    if tenant is None:
        raise CustomException(status_code=404, error_code="TENANT_NOT_FOUND", detail="租户不存在")

    existing_map = dict(tenant.idp_config or {})
    # 保留默认租户可能挂载的平台级 4A IdP 配置，互不覆盖
    platform_section = existing_map.get(_PLATFORM_IDP_KEY) if tenant.id == 1 else None
    updated_map = dict(normalized)
    if platform_section is not None:
        updated_map[_PLATFORM_IDP_KEY] = platform_section
    tenant.idp_config = updated_map

    existing_secret, existing_headers = decrypt_credentials(tenant.encrypted_idp_credentials)
    new_secret = existing_secret
    if "client_secret" in body.model_fields_set:
        new_secret = body.client_secret or None
    tenant.encrypted_idp_credentials = encrypt_credentials(new_secret, existing_headers)
    tenant.version += 1
    with tenant_scope(tenant.id):
        audit(
            db,
            "sso.tenant_idp_updated",
            actor_id=actor_id,
            tenant_id=tenant.id,
            resource_type="tenant",
            resource_id=str(tenant.id),
            details={"provider_key": normalized["provider_key"], "enabled": normalized["enabled"]},
        )
        await db.commit()
    return _idp_config_to_out(normalized, has_secret=bool(new_secret))


async def _resolve_idp_runtime_config(
    db: AsyncSession,
    *,
    tenant_id: int | None = None,
    tenant_slug: str | None = None,
    expected_provider_key: str | None = None,
) -> tuple[int | None, dict[str, Any], str | None]:
    """解析平台级 4A IdP（tenant_id=None）或租户私有 IdP（tenant_id=T）的运行期配置与密钥。"""
    with system_cross_tenant_scope("sso_resolve_idp"):
        if tenant_id is None and not tenant_slug:
            tenant = await db.get(Tenant, 1)
            raw_cfg = (tenant.idp_config or {}).get(_PLATFORM_IDP_KEY) if tenant is not None else None
            if not isinstance(raw_cfg, dict) or not raw_cfg.get("enabled"):
                raise CustomException(status_code=404, error_code="SSO_IDP_NOT_CONFIGURED", detail="平台级统一 4A IdP 尚未启用或未配置")
            _, secret_headers = decrypt_credentials(tenant.encrypted_idp_credentials if tenant is not None else None)
            client_secret = secret_headers.get(_PLATFORM_IDP_SECRET_HEADER)
            resolved_tid: int | None = None
            cfg = raw_cfg
        else:
            if tenant_id is not None:
                tenant = await db.scalar(select(Tenant).where(Tenant.id == tenant_id, Tenant.is_deleted == 0, Tenant.status == 1))
            else:
                slug = (tenant_slug or "").strip().lower()
                tenant = await db.scalar(select(Tenant).where(Tenant.slug == slug, Tenant.is_deleted == 0, Tenant.status == 1))
            if tenant is None:
                raise CustomException(status_code=404, error_code="TENANT_NOT_FOUND", detail="目标租户不存在或已停用")
            raw_cfg = tenant.idp_config if isinstance(tenant.idp_config, dict) else {}
            if not raw_cfg.get("enabled") or not raw_cfg.get("issuer"):
                raise CustomException(status_code=404, error_code="SSO_IDP_NOT_CONFIGURED", detail="目标租户尚未启用私有 OIDC IdP")
            client_secret, _ = decrypt_credentials(tenant.encrypted_idp_credentials)
            resolved_tid = tenant.id
            cfg = raw_cfg

    provider_key = str(cfg.get("provider_key") or "").strip().lower()
    if not provider_key or not cfg.get("authorization_endpoint") or not cfg.get("token_endpoint") or not cfg.get("client_id"):
        raise CustomException(status_code=422, error_code="INVALID_IDP_CONFIG", detail="IdP 配置缺少必要端点或客户端标识")
    if expected_provider_key and expected_provider_key.strip().lower() != provider_key:
        raise CustomException(status_code=400, error_code="SSO_PROVIDER_MISMATCH", detail="请求的身份提供商标识与配置不匹配")
    return resolved_tid, cfg, client_secret


async def start_sso_authorize(
    db: AsyncSession,
    body: SsoAuthorizeIn,
) -> SsoAuthorizeOut:
    """生成包含 PKCE（S256）、nonce 与防篡改加密 state 的 OIDC/4A 授权跳转地址。"""
    redirect_uri = _validate_http_url(body.redirect_uri, label="回调地址")
    resolved_tid, cfg, _ = await _resolve_idp_runtime_config(
        db,
        tenant_slug=body.tenant_slug,
        expected_provider_key=body.provider_key,
    )
    allowed_redirects = list(cfg.get("allowed_redirect_uris") or [])
    if allowed_redirects and redirect_uri not in allowed_redirects:
        raise CustomException(status_code=400, error_code="INVALID_REDIRECT_URI", detail="回调地址不在 IdP 允许的白名单范围内")

    provider_key = str(cfg["provider_key"])
    nonce = secrets.token_urlsafe(24)
    code_verifier = secrets.token_urlsafe(64)
    code_challenge = create_s256_code_challenge(code_verifier)
    now_ts = int(time.time())
    state_payload = {
        "jti": str(uuid4()),
        "tenant_id": resolved_tid,
        "provider_key": provider_key,
        "nonce": nonce,
        "code_verifier": code_verifier,
        "redirect_uri": redirect_uri,
        "iat": now_ts,
        "exp": now_ts + _STATE_TTL_SECONDS,
    }
    state = _seal_sso_state(state_payload)

    scopes = list(cfg.get("scopes") or ["openid", "profile", "email"])
    params: list[tuple[str, str]] = [
        ("response_type", "code"),
        ("client_id", str(cfg["client_id"])),
        ("redirect_uri", redirect_uri),
        ("scope", " ".join(scopes)),
        ("state", state),
        ("nonce", nonce),
        ("code_challenge", code_challenge),
        ("code_challenge_method", "S256"),
    ]
    if body.login_hint and body.login_hint.strip():
        params.append(("login_hint", body.login_hint.strip()))

    authorization_url = add_params_to_uri(str(cfg["authorization_endpoint"]), params)
    return SsoAuthorizeOut(
        authorization_url=authorization_url,
        state=state,
        provider_key=provider_key,
        tenant_id=resolved_tid,
    )


async def _fetch_oidc_tokens_and_jwks(
    cfg: Mapping[str, Any],
    *,
    code: str,
    redirect_uri: str,
    code_verifier: str,
    client_secret: str | None,
    http_client: httpx.AsyncClient | None = None,
) -> tuple[dict[str, Any], Any]:
    """向 IdP 令牌端点换取 Token，并按需拉取 JWKS 公钥集（支持测试注入 AsyncClient）。"""
    token_form: dict[str, str] = {
        "grant_type": "authorization_code",
        "code": code,
        "redirect_uri": redirect_uri,
        "client_id": str(cfg["client_id"]),
        "code_verifier": code_verifier,
    }
    if client_secret:
        token_form["client_secret"] = client_secret

    owns_client = http_client is None
    client = http_client or httpx.AsyncClient(timeout=15.0, trust_env=False)
    try:
        resp = await client.post(
            str(cfg["token_endpoint"]),
            data=token_form,
            headers={"Accept": "application/json"},
        )
        if resp.status_code >= 400:
            raise CustomException(status_code=502, error_code="SSO_TOKEN_EXCHANGE_FAILED", detail="向身份提供商换取令牌失败")
        token_data = resp.json()
        if not isinstance(token_data, dict) or not token_data.get("id_token"):
            raise CustomException(status_code=502, error_code="SSO_TOKEN_EXCHANGE_FAILED", detail="身份提供商响应缺少 id_token")

        verification_key: Any = cfg.get("jwks")
        if verification_key is None:
            jwks_uri = cfg.get("jwks_uri")
            if jwks_uri:
                jwks_resp = await client.get(str(jwks_uri), headers={"Accept": "application/json"})
                if jwks_resp.status_code >= 400:
                    raise CustomException(status_code=502, error_code="SSO_JWKS_FETCH_FAILED", detail="拉取身份提供商公钥集（JWKS）失败")
                verification_key = jwks_resp.json()
            elif client_secret and any(str(a).startswith("HS") for a in (cfg.get("id_token_algs") or [])):
                verification_key = client_secret
            else:
                raise CustomException(status_code=502, error_code="SSO_JWKS_NOT_CONFIGURED", detail="未配置身份提供商 JWKS 公钥集")
        return token_data, verification_key
    except CustomException:
        raise
    except (httpx.HTTPError, ValueError, TypeError) as exc:
        raise CustomException(status_code=502, error_code="SSO_TOKEN_EXCHANGE_FAILED", detail="与身份提供商通信异常") from exc
    finally:
        if owns_client:
            await client.aclose()


def _verify_oidc_id_token(
    id_token: str,
    *,
    verification_key: Any,
    issuer: str,
    client_id: str,
    expected_nonce: str,
    allowed_algs: list[str],
) -> dict[str, Any]:
    """使用 Authlib 校验 ID Token 签名、iss、aud、exp、nbf 与 nonce。"""
    key_obj = JsonWebKey.import_key_set(verification_key) if isinstance(verification_key, dict) else verification_key
    codec = JsonWebToken(allowed_algs)
    try:
        claims = codec.decode(
            id_token,
            key=key_obj,
            claims_cls=CodeIDToken,
            claims_options={
                "iss": {"essential": True, "value": issuer},
                "aud": {"essential": True, "value": client_id},
                "sub": {"essential": True},
                "nonce": {"essential": True, "value": expected_nonce},
            },
            claims_params={"nonce": expected_nonce, "client_id": client_id},
        )
        claims.validate()
    except JoseError as exc:
        raise CustomException(status_code=401, error_code="INVALID_ID_TOKEN", detail="ID Token 验签或声明校验失败") from exc
    return dict(claims)


def _extract_mapped_claim(claims: Mapping[str, Any], mapping: Mapping[str, str], logical_key: str, default_keys: tuple[str, ...]) -> Any:
    mapped_name = mapping.get(logical_key)
    if mapped_name and mapped_name in claims:
        return claims[mapped_name]
    for key in default_keys:
        if key in claims and claims[key] is not None:
            return claims[key]
    return None


async def _generate_unique_sso_username(db: AsyncSession, preferred: str | None, fallback_seed: str) -> str:
    raw = (preferred or fallback_seed or "sso_user").strip().lower()
    if "@" in raw:
        raw = raw.split("@", 1)[0]
    cleaned = _USERNAME_SANITIZE_RE.sub("_", raw).strip("_")
    if not cleaned or not cleaned[0].isalpha():
        cleaned = f"u_{cleaned}" if cleaned else "u_sso"
    base = cleaned[:48]
    candidate = base
    for attempt in range(8):
        exists = await db.scalar(select(Admin.id).where(func.lower(Admin.username) == candidate, Admin.is_deleted == 0))
        if exists is None:
            return candidate
        candidate = f"{base[:40]}_{secrets.token_hex(3)}" if attempt < 7 else f"u_{uuid4().hex[:12]}"
    return f"u_{uuid4().hex[:12]}"


def _compute_upstream_expiry(token_data: Mapping[str, Any]) -> datetime | None:
    raw_exp = token_data.get("expires_in")
    if isinstance(raw_exp, (int, float)) and raw_exp > 0:
        return shanghai_now(naive=True) + timedelta(seconds=int(raw_exp))
    return None


async def _find_conflicting_user_for_tenant_idp(
    db: AsyncSession,
    *,
    tenant_id: int,
    email: str | None,
    username: str | None,
) -> Admin | None:
    """检查邮箱/用户名是否命中其他租户已有账号或平台管理员，防止租户私有 IdP 跨租户接管账号。"""
    candidates: list[Admin] = []
    for identifier in (email, username):
        if not identifier:
            continue
        found = await find_login_user(db, identifier)
        if found is not None and all(item.id != found.id for item in candidates):
            candidates.append(found)
    for user in candidates:
        if user.is_platform_admin or user.password is not None:
            return user
        other_tenant_member = await db.scalar(
            select(TenantMember.id).where(
                TenantMember.user_id == user.id,
                TenantMember.tenant_id != tenant_id,
                TenantMember.is_deleted == 0,
            ).limit(1)
        )
        if other_tenant_member is not None:
            return user
        platform_ext = await db.scalar(
            select(ExternalIdentity.id).where(
                ExternalIdentity.user_id == user.id,
                ExternalIdentity.tenant_id.is_(None),
                ExternalIdentity.is_deleted == 0,
            ).limit(1)
        )
        if platform_ext is not None:
            return user
    return None


async def _sync_platform_sso_memberships(
    db: AsyncSession,
    *,
    user: Admin,
    employee_no: str | None,
    claimed_tenants: Any,
) -> int:
    """平台级 4A 登录时同步工号与已授权租户成员身份，返回默认活动租户 ID。"""
    await ensure_builtin_roles(db)
    default_tenant, _ = await ensure_default_tenant(db)

    slugs: list[str] = []
    if isinstance(claimed_tenants, str) and claimed_tenants.strip():
        slugs = [s.strip().lower() for s in claimed_tenants.split(",") if s.strip()]
    elif isinstance(claimed_tenants, list):
        slugs = [str(s).strip().lower() for s in claimed_tenants if isinstance(s, str) and s.strip()]

    target_tenants: list[Tenant] = []
    if slugs:
        target_tenants = list(
            (
                await db.scalars(
                    select(Tenant)
                    .where(Tenant.slug.in_(slugs), Tenant.is_deleted == 0, Tenant.status == 1)
                    .order_by(Tenant.id.asc())
                )
            ).all()
        )
    if not target_tenants:
        existing_member_tids = list(
            (
                await db.scalars(
                    select(TenantMember.tenant_id)
                    .join(Tenant, Tenant.id == TenantMember.tenant_id)
                    .where(
                        TenantMember.user_id == user.id,
                        TenantMember.member_status == TenantMemberStatus.ACTIVE.value,
                        TenantMember.is_deleted == 0,
                        Tenant.is_deleted == 0,
                        Tenant.status == 1,
                    )
                    .order_by(TenantMember.tenant_id.asc())
                )
            ).all()
        )
        if existing_member_tids:
            if employee_no:
                for tid in existing_member_tids:
                    member = await db.scalar(
                        select(TenantMember).where(
                            TenantMember.tenant_id == tid,
                            TenantMember.user_id == user.id,
                            TenantMember.is_deleted == 0,
                        )
                    )
                    if member is not None and member.employee_no != employee_no:
                        member.employee_no = employee_no
            return 1 if 1 in existing_member_tids else int(existing_member_tids[0])
        target_tenants = [default_tenant]

    for tenant in target_tenants:
        member = await enroll_tenant_member(
            db,
            tenant_id=tenant.id,
            user_id=user.id,
            employee_no=employee_no,
            role_codes=(BuiltinRoleCode.MEMBER.value,),
        )
        if employee_no and member.employee_no != employee_no:
            member.employee_no = employee_no
    active_ids = [t.id for t in target_tenants]
    return 1 if 1 in active_ids else int(active_ids[0])


async def complete_sso_callback(
    db: AsyncSession,
    body: SsoCallbackIn,
    *,
    http_client: httpx.AsyncClient | None = None,
    redis_enabled: bool | None = None,
) -> SsoCallbackOut:
    """完成 OIDC/4A 回调：校验 state/PKCE/nonce/ID Token，执行账号防接管绑定并签发会话令牌。"""
    state_data = await _unseal_sso_state(body.state, redis_enabled=redis_enabled)
    expected_redirect_uri = str(state_data["redirect_uri"])
    if body.redirect_uri and body.redirect_uri.strip() != expected_redirect_uri:
        raise CustomException(status_code=400, error_code="INVALID_REDIRECT_URI", detail="回调地址与授权阶段不一致")

    state_tenant_id: int | None = state_data.get("tenant_id")
    provider_key = str(state_data["provider_key"])
    resolved_tid, cfg, client_secret = await _resolve_idp_runtime_config(
        db,
        tenant_id=state_tenant_id,
        expected_provider_key=provider_key,
    )

    token_data, verification_key = await _fetch_oidc_tokens_and_jwks(
        cfg,
        code=body.code,
        redirect_uri=expected_redirect_uri,
        code_verifier=str(state_data["code_verifier"]),
        client_secret=client_secret,
        http_client=http_client,
    )
    claims = _verify_oidc_id_token(
        str(token_data["id_token"]),
        verification_key=verification_key,
        issuer=str(cfg["issuer"]),
        client_id=str(cfg["client_id"]),
        expected_nonce=str(state_data["nonce"]),
        allowed_algs=list(cfg.get("id_token_algs") or ["RS256", "ES256"]),
    )

    sub = str(claims["sub"]).strip()
    raw_mapping = cfg.get("claim_mapping")
    mapping: dict[str, str] = {str(k): str(v) for k, v in raw_mapping.items()} if isinstance(raw_mapping, dict) else {}
    raw_email = _extract_mapped_claim(claims, mapping, "email", ("email", "mail"))
    email = str(raw_email).strip().lower() if isinstance(raw_email, str) and raw_email.strip() else None
    raw_username = _extract_mapped_claim(claims, mapping, "username", ("preferred_username", "username"))
    preferred_username = str(raw_username).strip().lower() if isinstance(raw_username, str) and raw_username.strip() else None
    raw_nickname = _extract_mapped_claim(claims, mapping, "nickname", ("name", "nickname", "preferred_username"))
    nickname = str(raw_nickname).strip()[:128] if isinstance(raw_nickname, str) and raw_nickname.strip() else None
    raw_emp = _extract_mapped_claim(claims, mapping, "employee_no", ("employee_no", "employeeNumber", "emp_no"))
    employee_no = str(raw_emp).strip()[:64] if isinstance(raw_emp, str) and raw_emp.strip() else None
    claimed_tenants = _extract_mapped_claim(claims, mapping, "tenants", ("tenants", "tenant_slugs"))

    upstream_access_token = token_data.get("access_token") if isinstance(token_data.get("access_token"), str) else None
    upstream_refresh_token = token_data.get("refresh_token") if isinstance(token_data.get("refresh_token"), str) else None
    enc_upstream_token = encrypt_credentials(upstream_access_token, {}) if upstream_access_token else None
    enc_upstream_refresh = encrypt_credentials(upstream_refresh_token, {}) if upstream_refresh_token else None
    upstream_expires_at = _compute_upstream_expiry(token_data)
    claims_snapshot = _sanitize_claims_snapshot(claims)

    with system_cross_tenant_scope("sso_callback_bind"):
        if resolved_tid is None:
            ext = await db.scalar(
                select(ExternalIdentity).where(
                    ExternalIdentity.tenant_id.is_(None),
                    ExternalIdentity.provider_key == provider_key,
                    ExternalIdentity.external_subject == sub,
                    ExternalIdentity.is_deleted == 0,
                )
            )
        else:
            ext = await db.scalar(
                select(ExternalIdentity).where(
                    ExternalIdentity.tenant_id == resolved_tid,
                    ExternalIdentity.provider_key == provider_key,
                    ExternalIdentity.external_subject == sub,
                    ExternalIdentity.is_deleted == 0,
                )
            )

        user: Admin | None = None
        if ext is not None:
            user = await db.get(Admin, ext.user_id)
            if user is None or user.is_deleted != 0 or user.status != 1:
                raise CustomException(status_code=403, error_code="USER_DISABLED", detail="该外部身份绑定的平台账号已停用或不存在")
            ext.raw_claims_snapshot = claims_snapshot
            if enc_upstream_token is not None:
                ext.encrypted_upstream_token = enc_upstream_token
                ext.upstream_token_expires_at = upstream_expires_at
            if enc_upstream_refresh is not None:
                ext.encrypted_upstream_refresh_token = enc_upstream_refresh
        else:
            if resolved_tid is None:
                # 平台级统一 4A IdP：可匹配既有用户或 JIT 创建纯 SSO 账号（password=None）
                for identifier in (email, preferred_username):
                    if identifier:
                        user = await find_login_user(db, identifier)
                        if user is not None:
                            break
                if user is not None and (user.is_deleted != 0 or user.status != 1):
                    raise CustomException(status_code=403, error_code="USER_DISABLED", detail="匹配的平台账号已停用")
                if user is None:
                    unique_username = await _generate_unique_sso_username(db, preferred_username or email, sub)
                    user = Admin(
                        username=unique_username,
                        mail=email,
                        nickname=nickname or unique_username,
                        password=None,
                        role=UserRole.USER,
                        status=1,
                        version=1,
                        is_deleted=0,
                    )
                    db.add(user)
                    try:
                        await db.flush()
                    except IntegrityError:
                        await db.rollback()
                        raise CustomException(status_code=409, error_code="IDENTITY_CONFLICT", detail="外部身份邮箱或用户名冲突") from None
            else:
                # P1-1 租户私有 IdP 防跨租户账号接管：绝不按邮箱/用户名自动合并跨租户或平台级已有账号
                conflict_user = await _find_conflicting_user_for_tenant_idp(
                    db,
                    tenant_id=resolved_tid,
                    email=email,
                    username=preferred_username,
                )
                if conflict_user is not None:
                    raise CustomException(
                        status_code=409,
                        error_code="IDENTITY_CONFLICT",
                        detail="该邮箱或用户名已归属其他租户或平台账号，租户私有 IdP 禁止跨租户自动合并",
                    )
                # 仅当同邮箱/用户名存在且完全属于当前租户且无密码时也不自动合并，直接 JIT 隔离建号或冲突拒绝
                for identifier in (email, preferred_username):
                    if identifier and (await find_login_user(db, identifier)) is not None:
                        raise CustomException(
                            status_code=409,
                            error_code="IDENTITY_CONFLICT",
                            detail="该邮箱或用户名已被其他账号占用，请联系租户管理员处理",
                        )
                unique_username = await _generate_unique_sso_username(db, preferred_username or email, f"t{resolved_tid}_{sub}")
                user = Admin(
                    username=unique_username,
                    mail=email,
                    nickname=nickname or unique_username,
                    password=None,
                    role=UserRole.USER,
                    status=1,
                    version=1,
                    is_deleted=0,
                )
                db.add(user)
                try:
                    await db.flush()
                except IntegrityError:
                    await db.rollback()
                    raise CustomException(status_code=409, error_code="IDENTITY_CONFLICT", detail="租户私有 IdP 账号创建冲突") from None

            ext = ExternalIdentity(
                tenant_id=resolved_tid,
                provider_key=provider_key,
                external_subject=sub,
                user_id=user.id,
                raw_claims_snapshot=claims_snapshot,
                encrypted_upstream_token=enc_upstream_token,
                encrypted_upstream_refresh_token=enc_upstream_refresh,
                upstream_token_expires_at=upstream_expires_at,
                status=1,
                is_deleted=0,
            )
            db.add(ext)
            await db.flush()

        if resolved_tid is None:
            active_tenant_id = await _sync_platform_sso_memberships(
                db,
                user=user,
                employee_no=employee_no,
                claimed_tenants=claimed_tenants,
            )
            locked_tenant_id: int | None = None
        else:
            await ensure_builtin_roles(db)
            member = await enroll_tenant_member(
                db,
                tenant_id=resolved_tid,
                user_id=user.id,
                employee_no=employee_no,
                role_codes=(BuiltinRoleCode.MEMBER.value,),
            )
            if employee_no and member.employee_no != employee_no:
                member.employee_no = employee_no
            if member.member_status != TenantMemberStatus.ACTIVE.value:
                raise CustomException(status_code=403, error_code="TENANT_MEMBER_INACTIVE", detail="当前账号在目标租户中已停用")
            active_tenant_id = resolved_tid
            locked_tenant_id = resolved_tid

        user.last_login_at = utc_now()
        session, refresh_token = await create_session(
            db,
            user,
            active_tenant_id=active_tenant_id,
            locked_tenant_id=locked_tenant_id,
        )
        audit(
            db,
            "auth.sso_login",
            actor_id=user.id,
            target_id=user.id,
            tenant_id=active_tenant_id,
            resource_type="external_identity",
            resource_id=str(ext.id),
            details={"provider_key": provider_key, "locked_tenant_id": locked_tenant_id},
        )
        await db.commit()
        await db.refresh(user)

    return SsoCallbackOut(
        access_token=make_access_token(user, session.id, tenant_id=active_tenant_id, expires_in=ACCESS_TOKEN_SECONDS),
        refresh_token=refresh_token,
        tenant_id=active_tenant_id,
        expires_in=ACCESS_TOKEN_SECONDS,
        session_id=session.id,
        locked_tenant_id=locked_tenant_id,
        provider_key=provider_key,
        user=UserOut.model_validate(user),
    )


async def get_valid_upstream_4a_token(
    db: AsyncSession,
    *,
    tenant_id: int,
    user_id: int,
) -> str | None:
    """获取用户在当前租户或平台级统一 4A IdP 下未过期的上游访问令牌（缺失或过期均 fail-closed 返回 None）。"""
    now = shanghai_now(naive=True)
    with system_cross_tenant_scope("sso_read_upstream_4a_token"):
        rows = (
            await db.scalars(
                select(ExternalIdentity)
                .where(
                    ExternalIdentity.user_id == user_id,
                    ExternalIdentity.is_deleted == 0,
                    ExternalIdentity.status == 1,
                    ExternalIdentity.encrypted_upstream_token.is_not(None),
                    or_(
                        ExternalIdentity.tenant_id == tenant_id,
                        ExternalIdentity.tenant_id.is_(None),
                    ),
                )
                .order_by(ExternalIdentity.update_time.desc(), ExternalIdentity.id.desc())
            )
        ).all()

    # 优先匹配当前租户身份，其次平台级统一 4A 身份
    ordered = sorted(rows, key=lambda r: (0 if r.tenant_id == tenant_id else 1))
    for row in ordered:
        if row.upstream_token_expires_at is None or row.upstream_token_expires_at <= now:
            continue
        try:
            token, _ = decrypt_credentials(row.encrypted_upstream_token)
        except CustomException:
            continue
        if token:
            return token
    return None
