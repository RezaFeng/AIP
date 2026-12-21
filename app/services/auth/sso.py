# -*- coding: utf-8 -*-
"""可插拔 4A / OIDC 单点登录（SSO）与上游 4A 令牌托管领域服务。"""

import asyncio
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
from app.schemas.auth import SsoAuthorizeIn, SsoAuthorizeOut, SsoCallbackIn, SsoCallbackOut, SsoIdpConfigIn, SsoIdpConfigOut, UserOut
from app.services.auth.identity import audit, create_session, find_login_user
from app.services.auth.rbac import ensure_builtin_roles
from app.services.auth.tenants import enroll_tenant_member, ensure_default_tenant

_PLAT_KEY, _PLAT_SEC_HDR = "platform_4a", "platform_4a_client_secret"
_STATE_TTL, _STATE_PREFIX, _STATE_TIMEOUT = 600, "ypoint:sso:state:", 2.0
_UNAME_RE = re.compile(r"[^a-z0-9_]+")
_SENSITIVE_CLAIMS = frozenset({"access_token", "refresh_token", "id_token", "password", "secret", "client_secret"})
_EI, _TM = ExternalIdentity, TenantMember


def _err(s: int, c: str, d: str) -> CustomException:
    return CustomException(status_code=s, error_code=c, detail=d)


def _http_url(url: str, *, label: str) -> str:
    s = url.strip()
    if (p := urlsplit(s)).scheme not in ("http", "https") or not p.hostname:
        raise _err(422, "INVALID_IDP_CONFIG", f"{label}必须是有效的 HTTP/HTTPS 地址")
    return s


async def _unseal_state(state: str) -> dict[str, Any]:
    try:
        raw, _ = decrypt_credentials(state)
        if not isinstance(data := (json.loads(raw) if raw else None), dict):
            raise ValueError("invalid")
    except (CustomException, ValueError, TypeError, json.JSONDecodeError):
        raise _err(400, "INVALID_SSO_STATE", "SSO 状态令牌无效或已损坏") from None
    exp, jti = data.get("exp"), data.get("jti")
    if not isinstance(exp, (int, float)) or exp <= time.time() or not isinstance(jti, str) or not jti:
        raise _err(400, "SSO_STATE_EXPIRED", "SSO 登录状态已过期，请重新发起登录")
    try:
        redis = await get_redis_pool()
    except RuntimeError:
        redis = None
    if redis is None:
        logger.warning("SSO state 防重放 Redis 连接池不可用，拒绝放行")
        raise _err(503, "SSO_UNAVAILABLE", "SSO 状态防重放服务暂时不可用，请稍后重试")
    try:
        ok = await asyncio.wait_for(redis.set(f"{_STATE_PREFIX}{jti}", "1", nx=True, ex=max(1, math.ceil(float(exp) - time.time()))), timeout=_STATE_TIMEOUT)
    except (RedisError, TimeoutError, OSError) as exc:
        logger.warning("SSO state Redis 原子消费失败，拒绝放行 error_type={}", type(exc).__name__)
        raise _err(503, "SSO_UNAVAILABLE", "SSO 状态防重放服务暂时不可用，请稍后重试") from None
    if not ok:
        raise _err(400, "SSO_STATE_REPLAYED", "SSO 状态令牌已被使用，请重新发起登录")
    return data


def _idp_out(cfg: Mapping[str, Any] | None, *, has_secret: bool) -> SsoIdpConfigOut:
    if not isinstance(cfg, Mapping) or not cfg:
        return SsoIdpConfigOut(enabled=False, has_client_secret=has_secret)
    keys = ("provider_key", "issuer", "authorization_endpoint", "token_endpoint", "userinfo_endpoint", "jwks_uri", "client_id")
    return SsoIdpConfigOut(
        enabled=bool(cfg.get("enabled", False)),
        has_inline_jwks=bool(cfg.get("jwks")),
        has_client_secret=has_secret,
        scopes=list(cfg.get("scopes") or ["openid", "profile", "email"]),
        allowed_redirect_uris=list(cfg.get("allowed_redirect_uris") or []),
        id_token_algs=list(cfg.get("id_token_algs") or ["RS256", "ES256"]),
        claim_mapping=dict(cfg.get("claim_mapping") or {}),
        **{k: cfg.get(k) for k in keys},
    )


def _norm_idp(body: SsoIdpConfigIn) -> dict[str, Any]:
    scopes = [s.strip() for s in body.scopes if s and s.strip()]
    if "openid" not in scopes:
        scopes.insert(0, "openid")
    return {
        "enabled": bool(body.enabled),
        "provider_key": body.provider_key.strip().lower(),
        "issuer": _http_url(body.issuer, label="OIDC Issuer"),
        "authorization_endpoint": _http_url(body.authorization_endpoint, label="授权端点"),
        "token_endpoint": _http_url(body.token_endpoint, label="令牌端点"),
        "userinfo_endpoint": _http_url(body.userinfo_endpoint, label="UserInfo 端点") if body.userinfo_endpoint else None,
        "jwks_uri": _http_url(body.jwks_uri, label="JWKS 地址") if body.jwks_uri else None,
        "jwks": dict(body.jwks) if isinstance(body.jwks, dict) else None,
        "client_id": body.client_id.strip(),
        "scopes": scopes,
        "allowed_redirect_uris": [_http_url(u, label="回调白名单地址") for u in body.allowed_redirect_uris],
        "id_token_algs": [a.strip() for a in body.id_token_algs if a and a.strip()] or ["RS256", "ES256"],
        "claim_mapping": {str(k): str(v) for k, v in body.claim_mapping.items() if k and v},
    }


async def get_platform_idp_config(db: AsyncSession) -> SsoIdpConfigOut:
    with system_cross_tenant_scope("sso_read_platform_idp"):
        t, _ = await ensure_default_tenant(db)
        raw, (_, hdrs) = (t.idp_config or {}).get(_PLAT_KEY), decrypt_credentials(t.encrypted_idp_credentials)
    return _idp_out(raw if isinstance(raw, dict) else None, has_secret=bool(hdrs.get(_PLAT_SEC_HDR)))


async def update_platform_idp_config(db: AsyncSession, *, actor_id: int, body: SsoIdpConfigIn) -> SsoIdpConfigOut:
    norm = _norm_idp(body)
    with system_cross_tenant_scope("sso_update_platform_idp"):
        t, _ = await ensure_default_tenant(db)
        t.idp_config = {**dict(t.idp_config or {}), _PLAT_KEY: norm}
        sec, hdrs = decrypt_credentials(t.encrypted_idp_credentials)
        hdrs = dict(hdrs)
        if "client_secret" in body.model_fields_set:
            if body.client_secret:
                hdrs[_PLAT_SEC_HDR] = body.client_secret
            else:
                hdrs.pop(_PLAT_SEC_HDR, None)
        t.encrypted_idp_credentials, t.version = encrypt_credentials(sec, hdrs), t.version + 1
        det = {"enabled": norm["enabled"], "issuer": norm["issuer"]}
        audit(db, "sso.platform_idp_updated", actor_id=actor_id, resource_type="platform_idp", resource_id=norm["provider_key"], details=det)
        await db.commit()
    return _idp_out(norm, has_secret=bool(hdrs.get(_PLAT_SEC_HDR)))


async def update_tenant_idp_config(db: AsyncSession, *, tenant_id: int, actor_id: int, body: SsoIdpConfigIn) -> SsoIdpConfigOut:
    norm = _norm_idp(body)
    if (t := await db.scalar(select(Tenant).where(Tenant.id == tenant_id, Tenant.is_deleted == 0))) is None:
        raise _err(404, "TENANT_NOT_FOUND", "租户不存在")
    updated = {**norm, **({_PLAT_KEY: t.idp_config[_PLAT_KEY]} if t.id == 1 and isinstance(t.idp_config, dict) and _PLAT_KEY in t.idp_config else {})}
    sec, hdrs = decrypt_credentials(t.encrypted_idp_credentials)
    new_sec = (body.client_secret or None) if "client_secret" in body.model_fields_set else sec
    t.idp_config, t.encrypted_idp_credentials, t.version = updated, encrypt_credentials(new_sec, hdrs), t.version + 1
    with tenant_scope(t.id):
        det = {"provider_key": norm["provider_key"], "enabled": norm["enabled"]}
        audit(db, "sso.tenant_idp_updated", actor_id=actor_id, tenant_id=t.id, resource_type="tenant", resource_id=str(t.id), details=det)
        await db.commit()
    return _idp_out(norm, has_secret=bool(new_sec))


async def _resolve_idp(
    db: AsyncSession, *, tenant_id: int | None = None, tenant_slug: str | None = None, expected_provider_key: str | None = None
) -> tuple[int | None, dict[str, Any], str | None]:
    with system_cross_tenant_scope("sso_resolve_idp"):
        if tenant_id is None and not tenant_slug:
            t = await db.get(Tenant, 1)
            cfg = (t.idp_config or {}).get(_PLAT_KEY) if t is not None else None
            if not isinstance(cfg, dict) or not cfg.get("enabled"):
                raise _err(404, "SSO_IDP_NOT_CONFIGURED", "平台级统一 4A IdP 尚未启用或未配置")
            _, hdrs = decrypt_credentials(t.encrypted_idp_credentials if t is not None else None)
            rtid, sec = None, hdrs.get(_PLAT_SEC_HDR)
        else:
            cond = Tenant.id == tenant_id if tenant_id is not None else Tenant.slug == (tenant_slug or "").strip().lower()
            if (t := await db.scalar(select(Tenant).where(cond, Tenant.is_deleted == 0, Tenant.status == 1))) is None:
                raise _err(404, "TENANT_NOT_FOUND", "目标租户不存在或已停用")
            cfg = t.idp_config if isinstance(t.idp_config, dict) else {}
            if not cfg.get("enabled") or not cfg.get("issuer"):
                raise _err(404, "SSO_IDP_NOT_CONFIGURED", "目标租户尚未启用私有 OIDC IdP")
            sec, _ = decrypt_credentials(t.encrypted_idp_credentials)
            rtid = t.id
    pkey = str(cfg.get("provider_key") or "").strip().lower()
    if not pkey or not cfg.get("authorization_endpoint") or not cfg.get("token_endpoint") or not cfg.get("client_id"):
        raise _err(422, "INVALID_IDP_CONFIG", "IdP 配置缺少必要端点或客户端标识")
    if expected_provider_key and expected_provider_key.strip().lower() != pkey:
        raise _err(400, "SSO_PROVIDER_MISMATCH", "请求的身份提供商标识与配置不匹配")
    return rtid, cfg, sec


async def start_sso_authorize(db: AsyncSession, body: SsoAuthorizeIn) -> SsoAuthorizeOut:
    redir = _http_url(body.redirect_uri, label="回调地址")
    rtid, cfg, _ = await _resolve_idp(db, tenant_slug=body.tenant_slug, expected_provider_key=body.provider_key)
    if (allowed := list(cfg.get("allowed_redirect_uris") or [])) and redir not in allowed:
        raise _err(400, "INVALID_REDIRECT_URI", "回调地址不在 IdP 允许的白名单范围内")
    pkey, nonce, verifier, now_ts = str(cfg["provider_key"]), secrets.token_urlsafe(24), secrets.token_urlsafe(64), int(time.time())
    payload = {"jti": str(uuid4()), "tenant_id": rtid, "provider_key": pkey, "nonce": nonce, "code_verifier": verifier, "redirect_uri": redir}
    payload |= {"iat": now_ts, "exp": now_ts + _STATE_TTL}
    if not (state := encrypt_credentials(json.dumps(payload, ensure_ascii=False, separators=(",", ":")), {})):
        raise _err(503, "SSO_UNAVAILABLE", "无法签发 SSO 状态令牌")
    scope = " ".join(cfg.get("scopes") or ["openid", "profile", "email"])
    params = [("response_type", "code"), ("client_id", str(cfg["client_id"])), ("redirect_uri", redir), ("scope", scope)]
    params += [("state", state), ("nonce", nonce), ("code_challenge", create_s256_code_challenge(verifier)), ("code_challenge_method", "S256")]
    if body.login_hint and body.login_hint.strip():
        params.append(("login_hint", body.login_hint.strip()))
    return SsoAuthorizeOut(authorization_url=add_params_to_uri(str(cfg["authorization_endpoint"]), params), state=state, provider_key=pkey, tenant_id=rtid)


async def _exchange_and_verify(
    cfg: Mapping[str, Any],
    *,
    code: str,
    redirect_uri: str,
    code_verifier: str,
    expected_nonce: str,
    client_secret: str | None,
    http_client: httpx.AsyncClient | None = None,
) -> tuple[dict[str, Any], dict[str, Any]]:
    form = {"grant_type": "authorization_code", "code": code, "redirect_uri": redirect_uri, "client_id": str(cfg["client_id"]), "code_verifier": code_verifier}
    if client_secret:
        form["client_secret"] = client_secret
    owns, client = http_client is None, http_client or httpx.AsyncClient(timeout=15.0, trust_env=False)
    try:
        resp = await client.post(str(cfg["token_endpoint"]), data=form, headers={"Accept": "application/json"})
        if resp.status_code >= 400 or not isinstance((tdata := resp.json()), dict) or not tdata.get("id_token"):
            raise _err(502, "SSO_TOKEN_EXCHANGE_FAILED", "向身份提供商换取令牌失败" if resp.status_code >= 400 else "身份提供商响应缺少 id_token")
        vkey: Any = cfg.get("jwks")
        if vkey is None:
            if jwks_uri := cfg.get("jwks_uri"):
                if (jr := await client.get(str(jwks_uri), headers={"Accept": "application/json"})).status_code >= 400:
                    raise _err(502, "SSO_JWKS_FETCH_FAILED", "拉取身份提供商公钥集（JWKS）失败")
                vkey = jr.json()
            elif client_secret and any(str(a).startswith("HS") for a in (cfg.get("id_token_algs") or [])):
                vkey = client_secret
            else:
                raise _err(502, "SSO_JWKS_NOT_CONFIGURED", "未配置身份提供商 JWKS 公钥集")
    except CustomException:
        raise
    except (httpx.HTTPError, ValueError, TypeError) as exc:
        raise _err(502, "SSO_TOKEN_EXCHANGE_FAILED", "与身份提供商通信异常") from exc
    finally:
        if owns:
            await client.aclose()
    key_obj, cid = (JsonWebKey.import_key_set(vkey) if isinstance(vkey, dict) else vkey), str(cfg["client_id"])
    try:
        opts = {
            "iss": {"essential": True, "value": str(cfg["issuer"])},
            "aud": {"essential": True, "value": cid},
            "sub": {"essential": True},
            "nonce": {"essential": True, "value": expected_nonce},
        }
        jwt = JsonWebToken(list(cfg.get("id_token_algs") or ["RS256", "ES256"]))
        claims = jwt.decode(
            str(tdata["id_token"]), key=key_obj, claims_cls=CodeIDToken, claims_options=opts, claims_params={"nonce": expected_nonce, "client_id": cid}
        )
        claims.validate()
    except JoseError as exc:
        raise _err(401, "INVALID_ID_TOKEN", "ID Token 验签或声明校验失败") from exc
    return tdata, dict(claims)


async def _jit_user(db: AsyncSession, *, preferred: str | None, seed: str, email: str | None, nickname: str | None, err_detail: str) -> Admin:
    cleaned = _UNAME_RE.sub("_", (preferred or seed or "sso_user").strip().lower().split("@", 1)[0]).strip("_")
    base = (cleaned if cleaned and cleaned[0].isalpha() else (f"u_{cleaned}" if cleaned else "u_sso"))[:48]
    uname = base
    for i in range(8):
        if await db.scalar(select(Admin.id).where(func.lower(Admin.username) == uname, Admin.is_deleted == 0)) is None:
            break
        uname = f"{base[:40]}_{secrets.token_hex(3)}" if i < 7 else f"u_{uuid4().hex[:12]}"
    user = Admin(username=uname, mail=email, nickname=nickname or uname, password=None, role=UserRole.USER, status=1, version=1, is_deleted=0)
    db.add(user)
    try:
        await db.flush()
    except IntegrityError:
        await db.rollback()
        raise _err(409, "IDENTITY_CONFLICT", err_detail) from None
    return user


async def _enroll_emp(db: AsyncSession, tid: int, uid: int, emp_no: str | None) -> TenantMember:
    m = await enroll_tenant_member(db, tenant_id=tid, user_id=uid, employee_no=emp_no, role_codes=(BuiltinRoleCode.MEMBER.value,))
    if emp_no and m.employee_no != emp_no:
        m.employee_no = emp_no
    return m


async def _sync_platform_memberships(db: AsyncSession, *, user: Admin, employee_no: str | None, claimed: Any) -> int:
    await ensure_builtin_roles(db)
    default_t, _ = await ensure_default_tenant(db)
    raw = claimed.split(",") if isinstance(claimed, str) else (claimed if isinstance(claimed, list) else [])
    slugs = [s.strip().lower() for s in raw if isinstance(s, str) and s.strip()]
    targets = (
        list((await db.scalars(select(Tenant).where(Tenant.slug.in_(slugs), Tenant.is_deleted == 0, Tenant.status == 1).order_by(Tenant.id.asc()))).all())
        if slugs
        else []
    )
    if not targets:
        q_ex = (
            select(_TM)
            .join(Tenant, Tenant.id == _TM.tenant_id)
            .where(
                _TM.user_id == user.id, _TM.member_status == TenantMemberStatus.ACTIVE.value, _TM.is_deleted == 0, Tenant.is_deleted == 0, Tenant.status == 1
            )
        )
        if existing := list((await db.scalars(q_ex.order_by(_TM.tenant_id.asc()))).all()):
            for m in existing:
                if employee_no:
                    m.employee_no = employee_no
            return 1 if 1 in (tids := [int(m.tenant_id) for m in existing]) else tids[0]
        targets = [default_t]
    for t in targets:
        await _enroll_emp(db, t.id, user.id, employee_no)
    return 1 if 1 in (ids := [t.id for t in targets]) else int(ids[0])


async def complete_sso_callback(db: AsyncSession, body: SsoCallbackIn, *, http_client: httpx.AsyncClient | None = None) -> SsoCallbackOut:
    st = await _unseal_state(body.state)
    exp_redir, pkey = str(st["redirect_uri"]), str(st["provider_key"])
    if body.redirect_uri and body.redirect_uri.strip() != exp_redir:
        raise _err(400, "INVALID_REDIRECT_URI", "回调地址与授权阶段不一致")
    rtid, cfg, sec = await _resolve_idp(db, tenant_id=st.get("tenant_id"), expected_provider_key=pkey)
    tdata, claims = await _exchange_and_verify(
        cfg,
        code=body.code,
        redirect_uri=exp_redir,
        code_verifier=str(st["code_verifier"]),
        expected_nonce=str(st["nonce"]),
        client_secret=sec,
        http_client=http_client,
    )
    sub = str(claims["sub"]).strip()
    cmap = {str(k): str(v) for k, v in cfg["claim_mapping"].items()} if isinstance(cfg.get("claim_mapping"), dict) else {}

    def _c(k: str, defs: tuple[str, ...]) -> Any:
        return claims[cmap[k]] if cmap.get(k) in claims else next((claims[x] for x in defs if x in claims and claims[x] is not None), None)

    def _sc(k: str, defs: tuple[str, ...], *, low: bool = False, lim: int | None = None) -> str | None:
        if not isinstance(v := _c(k, defs), str) or not v.strip():
            return None
        s = v.strip().lower() if low else v.strip()
        return s[:lim] if lim else s

    email, pref_u = _sc("email", ("email", "mail"), low=True), _sc("username", ("preferred_username", "username"), low=True)
    nick, emp_no = _sc("nickname", ("name", "nickname", "preferred_username"), lim=128), _sc("employee_no", ("employee_no", "employeeNumber", "emp_no"), lim=64)
    enc_up = encrypt_credentials(t, {}) if isinstance(t := tdata.get("access_token"), str) else None
    enc_ref = encrypt_credentials(r, {}) if isinstance(r := tdata.get("refresh_token"), str) else None
    raw_exp = tdata.get("expires_in")
    up_exp: datetime | None = shanghai_now(naive=True) + timedelta(seconds=int(raw_exp)) if isinstance(raw_exp, (int, float)) and raw_exp > 0 else None
    snap = {
        str(k): ([x for x in v[:32] if isinstance(x, (str, int, float, bool))] if isinstance(v, list) else v)
        for k, v in claims.items()
        if str(k).lower() not in _SENSITIVE_CLAIMS and (isinstance(v, (str, int, float, bool, list)) or v is None)
    }
    with system_cross_tenant_scope("sso_callback_bind"):
        tid_c = _EI.tenant_id.is_(None) if rtid is None else _EI.tenant_id == rtid
        ext = await db.scalar(select(_EI).where(tid_c, _EI.provider_key == pkey, _EI.external_subject == sub, _EI.is_deleted == 0))
        user: Admin | None = None
        if ext is not None:
            if (user := await db.get(Admin, ext.user_id)) is None or user.is_deleted != 0 or user.status != 1:
                raise _err(403, "USER_DISABLED", "该外部身份绑定的平台账号已停用或不存在")
            ext.raw_claims_snapshot = snap
            if enc_up is not None:
                ext.encrypted_upstream_token, ext.upstream_token_expires_at = enc_up, up_exp
            if enc_ref is not None:
                ext.encrypted_upstream_refresh_token = enc_ref
        else:
            if rtid is None:
                for ident in (email, pref_u):
                    if ident and (user := await find_login_user(db, ident)) is not None:
                        break
                if user is not None and (user.is_deleted != 0 or user.status != 1):
                    raise _err(403, "USER_DISABLED", "匹配的平台账号已停用")
                if user is None:
                    user = await _jit_user(db, preferred=pref_u or email, seed=sub, email=email, nickname=nick, err_detail="外部身份邮箱或用户名冲突")
            else:
                for ident in (email, pref_u):
                    if ident and (eu := await find_login_user(db, ident)) is not None:
                        other_t = await db.scalar(select(_TM.id).where(_TM.user_id == eu.id, _TM.tenant_id != rtid, _TM.is_deleted == 0).limit(1))
                        plat_e = await db.scalar(select(_EI.id).where(_EI.user_id == eu.id, _EI.tenant_id.is_(None), _EI.is_deleted == 0).limit(1))
                        cross = eu.is_platform_admin or eu.password is not None or other_t is not None or plat_e is not None
                        msg = (
                            "该邮箱或用户名已归属其他租户或平台账号，租户私有 IdP 禁止跨租户自动合并"
                            if cross
                            else "该邮箱或用户名已被其他账号占用，请联系租户管理员处理"
                        )
                        raise _err(409, "IDENTITY_CONFLICT", msg)
                user = await _jit_user(db, preferred=pref_u or email, seed=f"t{rtid}_{sub}", email=email, nickname=nick, err_detail="租户私有 IdP 账号创建冲突")
            ext = _EI(tenant_id=rtid, provider_key=pkey, external_subject=sub, user_id=user.id, raw_claims_snapshot=snap, status=1, is_deleted=0)
            ext.encrypted_upstream_token, ext.encrypted_upstream_refresh_token, ext.upstream_token_expires_at = enc_up, enc_ref, up_exp
            db.add(ext)
            await db.flush()
        if rtid is None:
            claimed_t = _c("tenants", ("tenants", "tenant_slugs"))
            active_tid, locked_tid = await _sync_platform_memberships(db, user=user, employee_no=emp_no, claimed=claimed_t), None
        else:
            await ensure_builtin_roles(db)
            if (await _enroll_emp(db, rtid, user.id, emp_no)).member_status != TenantMemberStatus.ACTIVE.value:
                raise _err(403, "TENANT_MEMBER_INACTIVE", "当前账号在目标租户中已停用")
            active_tid, locked_tid = rtid, rtid
        user.last_login_at = utc_now()
        session, refresh = await create_session(db, user, active_tenant_id=active_tid, locked_tenant_id=locked_tid)
        det = {"provider_key": pkey, "locked_tenant_id": locked_tid}
        audit(db, "auth.sso_login", user.id, user.id, tenant_id=active_tid, resource_type="external_identity", resource_id=str(ext.id), details=det)
        await db.commit()
        await db.refresh(user)
    tok = make_access_token(user, session.id, tenant_id=active_tid, expires_in=ACCESS_TOKEN_SECONDS)
    u_out = UserOut.model_validate(user)
    return SsoCallbackOut(
        access_token=tok,
        refresh_token=refresh,
        tenant_id=active_tid,
        expires_in=ACCESS_TOKEN_SECONDS,
        session_id=session.id,
        locked_tenant_id=locked_tid,
        provider_key=pkey,
        user=u_out,
    )


async def get_valid_upstream_4a_token(db: AsyncSession, *, tenant_id: int, user_id: int) -> str | None:
    now = shanghai_now(naive=True)
    with system_cross_tenant_scope("sso_read_upstream_4a_token"):
        q = select(_EI).where(_EI.user_id == user_id, _EI.is_deleted == 0, _EI.status == 1, _EI.encrypted_upstream_token.is_not(None))
        rows = (await db.scalars(q.where(or_(_EI.tenant_id == tenant_id, _EI.tenant_id.is_(None))).order_by(_EI.update_time.desc(), _EI.id.desc()))).all()
    for row in sorted(rows, key=lambda r: 0 if r.tenant_id == tenant_id else 1):
        if row.upstream_token_expires_at is None or row.upstream_token_expires_at <= now:
            continue
        try:
            if tok := decrypt_credentials(row.encrypted_upstream_token)[0]:
                return tok
        except CustomException:
            continue
    return None
