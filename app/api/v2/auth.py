# -*- coding: utf-8 -*-
"""认证域路由：浏览器 HttpOnly Cookie 会话与程序化 API 令牌解耦。"""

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
from app.services.auth.identity import (
    bootstrap_first_admin,
    get_setup_status,
    list_user_tenants,
    login_browser_session,
    login_token_pair,
    logout_browser_session,
    refresh_browser_session,
    revoke_current_session,
    rotate_refresh_token,
    switch_active_tenant,
)
from app.services.auth.sso import (
    complete_sso_callback,
    get_platform_idp_config,
    start_sso_authorize,
    update_platform_idp_config,
)

router = APIRouter(prefix="/auth", tags=["auth"])
BROWSER_REFRESH_COOKIE = "yp_browser_refresh"
BROWSER_COOKIE_PATH = "/api/v2/auth/sessions"


def _require_same_origin(request: Request) -> None:
    """浏览器 Cookie 会话入口仅接受同源请求，防止跨站 CSRF。"""
    origin = request.headers.get("origin", "")
    expected = f"{request.url.scheme}://{request.url.netloc}"
    sec_fetch_site = request.headers.get("sec-fetch-site", "same-origin")
    if not origin or origin.lower() != expected.lower():
        raise CustomException(status_code=403, custom_code=403, error_code="FORBIDDEN", detail="浏览器会话请求来源无效")
    if sec_fetch_site not in ("same-origin", "none", ""):
        raise CustomException(status_code=403, custom_code=403, error_code="FORBIDDEN", detail="浏览器会话请求来源无效")


@router.get("/setup", response_model=SetupStatusOut, summary="检查系统是否需要初始化首位管理员")
async def read_setup_status(
    response: Response,
    db: AsyncSession = Depends(get_db_session),
) -> SetupStatusOut:
    out = await get_setup_status(db)
    response.headers["Cache-Control"] = "no-store"
    return out


@router.post("/setup", response_model=UserOut, status_code=201, summary="首次初始化系统管理员账号")
async def setup_first_admin(
    body: SetupAdminIn,
    response: Response,
    db: AsyncSession = Depends(get_db_session),
) -> UserOut:
    out = await bootstrap_first_admin(db, body)
    with tenant_scope(1):
        await ensure_system_default_agent(db, fallback_owner_id=out.id, tenant_id=1)
        await db.commit()
    response.headers["Cache-Control"] = "no-store"
    set_etag(response, out.version)
    return out


@router.post("/sessions", response_model=BrowserSessionOut, status_code=201, summary="浏览器登录并建立 HttpOnly Cookie 会话")
async def create_browser_session(
    body: LoginIn,
    request: Request,
    response: Response,
    db: AsyncSession = Depends(get_db_session),
) -> BrowserSessionOut:
    _require_same_origin(request)
    client_ip = request.client.host if request.client else "unknown"
    prior_cookie = request.cookies.get(BROWSER_REFRESH_COOKIE) or ""
    session_out, refresh_token = await login_browser_session(
        db,
        identifier=body.identifier,
        password=body.password,
        client_ip=client_ip,
        prior_cookie=prior_cookie,
    )
    response.headers["Cache-Control"] = "no-store"
    response.set_cookie(
        BROWSER_REFRESH_COOKIE,
        refresh_token,
        max_age=REFRESH_DAYS * 86400,
        path=BROWSER_COOKIE_PATH,
        secure=request.url.scheme == "https",
        httponly=True,
        samesite="strict",
    )
    return session_out


@router.post("/sessions/current/refresh", response_model=BrowserSessionOut, summary="用浏览器 Cookie 换发短期访问令牌")
async def refresh_current_browser_session(
    request: Request,
    response: Response,
    db: AsyncSession = Depends(get_db_session),
) -> BrowserSessionOut:
    _require_same_origin(request)
    cookie_value = request.cookies.get(BROWSER_REFRESH_COOKIE, "")
    session_out = await refresh_browser_session(db, cookie_value)
    response.headers["Cache-Control"] = "no-store"
    return session_out


@router.post("/sessions/current/logout", status_code=204, response_class=Response, summary="撤销当前浏览器会话")
async def logout_current_browser_session(
    request: Request,
    response: Response,
    db: AsyncSession = Depends(get_db_session),
) -> Response:
    _require_same_origin(request)
    cookie_value = request.cookies.get(BROWSER_REFRESH_COOKIE, "")
    await logout_browser_session(db, cookie_value)
    out = Response(status_code=204)
    out.headers["Cache-Control"] = "no-store"
    out.delete_cookie(
        BROWSER_REFRESH_COOKIE,
        path=BROWSER_COOKIE_PATH,
        secure=request.url.scheme == "https",
        httponly=True,
        samesite="strict",
    )
    return out


@router.post("/tokens", response_model=TokenOut, status_code=201, summary="程序化登录并签发访问与刷新令牌")
async def issue_tokens(
    body: LoginIn,
    request: Request,
    response: Response,
    db: AsyncSession = Depends(get_db_session),
) -> TokenOut:
    client_ip = request.client.host if request.client else "unknown"
    token_out = await login_token_pair(db, identifier=body.identifier, password=body.password, client_ip=client_ip)
    response.headers["Cache-Control"] = "no-store"
    return token_out


@router.post("/tokens/refresh", response_model=TokenOut, summary="原子轮换刷新令牌并签发新访问令牌")
async def refresh_tokens(
    body: RefreshIn,
    response: Response,
    db: AsyncSession = Depends(get_db_session),
) -> TokenOut:
    token_out = await rotate_refresh_token(db, body.refresh_token)
    response.headers["Cache-Control"] = "no-store"
    return token_out


@router.post("/tokens/current/revoke", status_code=204, response_class=Response, summary="撤销当前访问令牌关联会话")
async def revoke_current_token(
    request: Request,
    actor: Admin = Depends(get_current_user),
    db: AsyncSession = Depends(get_db_session),
) -> Response:
    await revoke_current_session(db, user_id=actor.id, session_id=request.state.auth_session_id)
    return Response(status_code=204)


@router.get("/tenants", response_model=list[UserTenantMembershipOut], summary="获取当前用户所属的全部有效租户列表")
async def get_my_tenants(
    actor: RequestActorContext = Depends(get_current_actor),
    db: AsyncSession = Depends(get_db_session),
) -> list[UserTenantMembershipOut]:
    return await list_user_tenants(db, user_id=actor.user_id, active_tenant_id=actor.tenant_id)


@router.post("/switch-tenant", response_model=SwitchTenantOut, summary="切换当前会话的活动租户并签发新访问令牌")
async def switch_tenant(
    body: SwitchTenantIn,
    response: Response,
    actor: RequestActorContext = Depends(get_current_actor),
    db: AsyncSession = Depends(get_db_session),
) -> SwitchTenantOut:
    out = await switch_active_tenant(
        db,
        user=actor.user,
        session_id=actor.session_id,
        target_tenant_id=body.tenant_id,
    )
    response.headers["Cache-Control"] = "no-store"
    return out


@router.get("/sso/platform-idp", response_model=SsoIdpConfigOut, summary="平台管理员查看平台级统一 4A/OIDC IdP 配置")
async def read_platform_idp_config(
    _: RequestActorContext = Depends(require_platform_admin),
    db: AsyncSession = Depends(get_db_session),
) -> SsoIdpConfigOut:
    return await get_platform_idp_config(db)


@router.post("/sso/platform-idp", response_model=SsoIdpConfigOut, summary="平台管理员配置平台级统一 4A/OIDC IdP")
async def configure_platform_idp(
    body: SsoIdpConfigIn,
    actor: RequestActorContext = Depends(require_platform_admin),
    db: AsyncSession = Depends(get_db_session),
) -> SsoIdpConfigOut:
    return await update_platform_idp_config(db, actor_id=actor.user_id, body=body)


@router.post("/sso/authorize", response_model=SsoAuthorizeOut, summary="发起 4A/OIDC 单点登录并生成 PKCE 授权跳转地址")
async def sso_authorize(
    body: SsoAuthorizeIn,
    response: Response,
    db: AsyncSession = Depends(get_db_session),
) -> SsoAuthorizeOut:
    out = await start_sso_authorize(db, body)
    response.headers["Cache-Control"] = "no-store"
    return out


@router.post("/sso/callback", response_model=SsoCallbackOut, summary="完成 4A/OIDC 回调验签并签发平台登录令牌")
async def sso_callback(
    body: SsoCallbackIn,
    response: Response,
    db: AsyncSession = Depends(get_db_session),
) -> SsoCallbackOut:
    out = await complete_sso_callback(db, body)
    response.headers["Cache-Control"] = "no-store"
    return out
