# -*- coding: utf-8 -*-
"""用户域路由：当前用户资料、最小化用户目录与管理员用户管理。"""

from fastapi import APIRouter, Depends, Query, Response
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.enums.common import UserRole
from app.core.enums.governance import PermissionCode
from app.core.http import require_if_match, set_etag
from app.core.security import RequestActorContext, get_current_actor, get_current_user, require_admin_user
from app.db.session import get_db_session
from app.models.auth import Admin
from app.schemas.auth import (
    PasswordChangeIn,
    PasswordResetIn,
    ProfileUpdateIn,
    UserCreateIn,
    UserDirectoryItemOut,
    UserOut,
    UserPage,
    UserUpdateIn,
)
from app.services.auth.identity import (
    change_my_password,
    create_managed_user,
    delete_managed_user,
    force_revoke_user_sessions,
    get_managed_user,
    list_managed_users,
    reset_managed_user_password,
    search_user_directory,
    update_managed_user,
    update_my_profile,
)

router = APIRouter(prefix="/users", tags=["users"])


@router.get("/me", response_model=UserOut, summary="获取当前登录用户资料")
async def get_me(response: Response, actor: RequestActorContext = Depends(get_current_actor)) -> UserOut:
    permissions = (
        sorted(p.value for p in PermissionCode)
        if actor.is_platform_admin
        else sorted(actor.permissions)
    )
    out = UserOut.model_validate(actor.user).model_copy(
        update={
            "is_platform_admin": actor.is_platform_admin,
            "tenant_id": actor.tenant_id,
            "tenant_slug": actor.tenant_slug,
            "permissions": permissions,
        }
    )
    set_etag(response, out.version)
    return out


@router.post("/me/update", response_model=UserOut, summary="更新当前登录用户资料")
async def update_me(
    body: ProfileUpdateIn,
    response: Response,
    expected_version: int = Depends(require_if_match),
    actor: Admin = Depends(get_current_user),
    db: AsyncSession = Depends(get_db_session),
) -> UserOut:
    out = await update_my_profile(db, actor, body, expected_version=expected_version)
    set_etag(response, out.version)
    return out


@router.post("/me/password", status_code=204, response_class=Response, summary="修改当前用户密码")
async def change_password(
    body: PasswordChangeIn,
    actor: Admin = Depends(get_current_user),
    db: AsyncSession = Depends(get_db_session),
) -> Response:
    await change_my_password(db, actor, current_password=body.current_password, new_password=body.new_password)
    return Response(status_code=204)


@router.get("/directory", response_model=list[UserDirectoryItemOut], summary="检索当前租户可共享目标用户目录")
async def get_user_directory(
    q: str = Query(min_length=1, max_length=64, description="按用户名或昵称检索关键字"),
    limit: int = Query(default=20, ge=1, le=50, description="返回数量上限"),
    actor: RequestActorContext = Depends(get_current_actor),
    db: AsyncSession = Depends(get_db_session),
) -> list[UserDirectoryItemOut]:
    return await search_user_directory(db, actor_id=actor.user_id, tenant_id=actor.tenant_id, query=q, limit=limit)


@router.post("", response_model=UserOut, status_code=201, summary="管理员创建用户")
async def create_user(
    body: UserCreateIn,
    response: Response,
    actor: Admin = Depends(require_admin_user),
    db: AsyncSession = Depends(get_db_session),
) -> UserOut:
    out = await create_managed_user(db, actor=actor, body=body)
    set_etag(response, out.version)
    return out


@router.get("", response_model=UserPage, summary="管理员分页查询用户列表")
async def list_users(
    q: str | None = Query(default=None, max_length=64, description="按用户名、昵称或邮箱检索"),
    role: UserRole | None = Query(default=None, description="按角色筛选"),
    status: int | None = Query(default=None, ge=0, le=1, description="按状态筛选（1 启用 / 0 停用）"),
    page: int = Query(default=1, ge=1, description="页码"),
    page_size: int = Query(default=20, ge=1, le=100, description="每页数量"),
    _: Admin = Depends(require_admin_user),
    db: AsyncSession = Depends(get_db_session),
) -> UserPage:
    return await list_managed_users(db, q=q, role=role, status=status, page=page, page_size=page_size)


@router.get("/{user_id}", response_model=UserOut, summary="管理员查看用户详情")
async def get_user(
    user_id: int,
    response: Response,
    _: Admin = Depends(require_admin_user),
    db: AsyncSession = Depends(get_db_session),
) -> UserOut:
    out = await get_managed_user(db, user_id)
    set_etag(response, out.version)
    return out


@router.post("/{user_id}/update", response_model=UserOut, summary="管理员局部更新用户")
async def update_user(
    user_id: int,
    body: UserUpdateIn,
    response: Response,
    expected_version: int = Depends(require_if_match),
    actor: Admin = Depends(require_admin_user),
    db: AsyncSession = Depends(get_db_session),
) -> UserOut:
    out = await update_managed_user(db, user_id=user_id, actor=actor, body=body, expected_version=expected_version)
    set_etag(response, out.version)
    return out


@router.post("/{user_id}/delete", status_code=204, response_class=Response, summary="管理员软删除用户")
async def delete_user(
    user_id: int,
    expected_version: int = Depends(require_if_match),
    actor: Admin = Depends(require_admin_user),
    db: AsyncSession = Depends(get_db_session),
) -> Response:
    await delete_managed_user(db, user_id=user_id, actor=actor, expected_version=expected_version)
    return Response(status_code=204)


@router.post("/{user_id}/password-reset", status_code=204, response_class=Response, summary="管理员重置用户密码")
async def reset_password(
    user_id: int,
    body: PasswordResetIn,
    actor: Admin = Depends(require_admin_user),
    db: AsyncSession = Depends(get_db_session),
) -> Response:
    await reset_managed_user_password(db, user_id=user_id, actor=actor, new_password=body.new_password)
    return Response(status_code=204)


@router.post("/{user_id}/sessions/revoke", status_code=204, response_class=Response, summary="管理员强制踢出用户全部会话")
async def revoke_user_sessions(
    user_id: int,
    actor: Admin = Depends(require_admin_user),
    db: AsyncSession = Depends(get_db_session),
) -> Response:
    await force_revoke_user_sessions(db, user_id=user_id, actor=actor)
    return Response(status_code=204)
