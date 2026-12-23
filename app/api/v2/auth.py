# -*- coding: utf-8 -*-
"""认证域路由：浏览器 HttpOnly Cookie 会话与程序化 API 令牌解耦。"""

from typing import Annotated

from fastapi import APIRouter, Depends, Request, Response
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.custom_exception import CustomException
from app.core.http import set_etag
from app.core.security import REFRESH_DAYS, RequestActorContext, get_current_actor, get_current_user, require_platform_admin
from app.core.tenant import tenant_scope
from app.db.session import get_db_session
from app.models.auth import Admin
from app.schemas.auth import (
    BrowserSessionOut,
    LoginIn,
    RefreshIn,
    SetupAdminIn,
    SetupStatusOut,
    SsoAuthorizeIn,
    SsoAuthorizeOut,
    SsoCallbackIn,
    SsoCallbackOut,
    SsoIdpConfigIn,
    SsoIdpConfigOut,
    TokenOut,
    UserOut,
)
from app.schemas.tenant import SwitchTenantIn, SwitchTenantOut, UserTenantMembershipOut
from app.services.agents.service import ensure_system_default_agent
import app.services.auth.identity as idn
import app.services.auth.sso as sso

router = APIRouter(prefix="/auth", tags=["auth"])
BROWSER_REFRESH_COOKIE = "loom_browser_refresh"
BROWSER_COOKIE_PATH = "/api/v2/auth/sessions"
_Db = Annotated[AsyncSession, Depends(get_db_session)]
_User = Annotated[Admin, Depends(get_current_user)]
_Actor = Annotated[RequestActorContext, Depends(get_current_actor)]
_PlatAdmin = Annotated[RequestActorContext, Depends(require_platform_admin)]


def _require_same_origin(request: Request) -> None:
    origin, expected = request.headers.get("origin", ""), f"{request.url.scheme}://{request.url.netloc}"
    if not origin or origin.lower() != expected.lower() or request.headers.get("sec-fetch-site", "same-origin") not in ("same-origin", "none", ""):
        raise CustomException(status_code=403, custom_code=403, error_code="FORBIDDEN", detail="浏览器会话请求来源无效")


def _no_store[T](response: Response, out: T) -> T:
    response.headers["Cache-Control"] = "no-store"
    return out


@router.get("/setup", response_model=SetupStatusOut, summary="检查系统是否需要初始化首位管理员")
async def read_setup_status(response: Response, db: _Db) -> SetupStatusOut:
    return _no_store(response, await idn.get_setup_status(db))


@router.post("/setup", response_model=UserOut, status_code=201, summary="首次初始化系统管理员账号")
async def setup_first_admin(body: SetupAdminIn, response: Response, db: _Db) -> UserOut:
    out = await idn.bootstrap_first_admin(db, body)
    with tenant_scope(1):
        await ensure_system_default_agent(db, fallback_owner_id=out.id, tenant_id=1)
        await db.commit()
    set_etag(response, out.version)
    return _no_store(response, out)


@router.post("/sessions", response_model=BrowserSessionOut, status_code=201, summary="浏览器登录并建立 HttpOnly Cookie 会话")
async def create_browser_session(body: LoginIn, request: Request, response: Response, db: _Db) -> BrowserSessionOut:
    _require_same_origin(request)
    ip = request.client.host if request.client else "unknown"
    out, rt = await idn.login_browser_session(
        db, identifier=body.identifier, password=body.password, client_ip=ip, prior_cookie=request.cookies.get(BROWSER_REFRESH_COOKIE) or ""
    )
    response.set_cookie(
        BROWSER_REFRESH_COOKIE,
        rt,
        max_age=REFRESH_DAYS * 86400,
        path=BROWSER_COOKIE_PATH,
        secure=request.url.scheme == "https",
        httponly=True,
        samesite="strict",
    )
    return _no_store(response, out)


@router.post("/sessions/current/refresh", response_model=BrowserSessionOut, summary="用浏览器 Cookie 换发短期访问令牌")
async def refresh_current_browser_session(request: Request, response: Response, db: _Db) -> BrowserSessionOut:
    _require_same_origin(request)
    return _no_store(response, await idn.refresh_browser_session(db, request.cookies.get(BROWSER_REFRESH_COOKIE, "")))


@router.post("/sessions/current/logout", status_code=204, response_class=Response, summary="撤销当前浏览器会话")
async def logout_current_browser_session(request: Request, db: _Db) -> Response:
    _require_same_origin(request)
    await idn.logout_browser_session(db, request.cookies.get(BROWSER_REFRESH_COOKIE, ""))
    out = Response(status_code=204)
    out.delete_cookie(BROWSER_REFRESH_COOKIE, path=BROWSER_COOKIE_PATH, secure=request.url.scheme == "https", httponly=True, samesite="strict")
    return _no_store(out, out)


@router.post("/tokens", response_model=TokenOut, status_code=201, summary="程序化登录并签发访问与刷新令牌")
async def issue_tokens(body: LoginIn, request: Request, response: Response, db: _Db) -> TokenOut:
    return _no_store(
        response,
        await idn.login_token_pair(db, identifier=body.identifier, password=body.password, client_ip=request.client.host if request.client else "unknown"),
    )


@router.post("/tokens/refresh", response_model=TokenOut, summary="原子轮换刷新令牌并签发新访问令牌")
async def refresh_tokens(body: RefreshIn, response: Response, db: _Db) -> TokenOut:
    return _no_store(response, await idn.rotate_refresh_token(db, body.refresh_token))


@router.post("/tokens/current/revoke", status_code=204, response_class=Response, summary="撤销当前访问令牌关联会话")
async def revoke_current_token(request: Request, actor: _User, db: _Db) -> Response:
    await idn.revoke_current_session(db, user_id=actor.id, session_id=request.state.auth_session_id)
    return Response(status_code=204)


@router.get("/tenants", response_model=list[UserTenantMembershipOut], summary="获取当前用户所属的全部有效租户列表")
async def get_my_tenants(actor: _Actor, db: _Db) -> list[UserTenantMembershipOut]:
    return await idn.list_user_tenants(db, user_id=actor.user_id, active_tenant_id=actor.tenant_id)


@router.post("/switch-tenant", response_model=SwitchTenantOut, summary="切换当前会话的活动租户并签发新访问令牌")
async def switch_tenant(body: SwitchTenantIn, response: Response, actor: _Actor, db: _Db) -> SwitchTenantOut:
    return _no_store(response, await idn.switch_active_tenant(db, user=actor.user, session_id=actor.session_id, target_tenant_id=body.tenant_id))


@router.get("/sso/platform-idp", response_model=SsoIdpConfigOut, summary="平台管理员查看平台级统一 4A/OIDC IdP 配置")
async def read_platform_idp_config(_: _PlatAdmin, db: _Db) -> SsoIdpConfigOut:
    return await sso.get_platform_idp_config(db)


@router.post("/sso/platform-idp", response_model=SsoIdpConfigOut, summary="平台管理员配置平台级统一 4A/OIDC IdP")
async def configure_platform_idp(body: SsoIdpConfigIn, actor: _PlatAdmin, db: _Db) -> SsoIdpConfigOut:
    return await sso.update_platform_idp_config(db, actor_id=actor.user_id, body=body)


@router.post("/sso/authorize", response_model=SsoAuthorizeOut, summary="发起 4A/OIDC 单点登录并生成 PKCE 授权跳转地址")
async def sso_authorize(body: SsoAuthorizeIn, response: Response, db: _Db) -> SsoAuthorizeOut:
    return _no_store(response, await sso.start_sso_authorize(db, body))


@router.post("/sso/callback", response_model=SsoCallbackOut, summary="完成 4A/OIDC 回调验签并签发平台登录令牌")
async def sso_callback(body: SsoCallbackIn, response: Response, db: _Db) -> SsoCallbackOut:
    return _no_store(response, await sso.complete_sso_callback(db, body))
