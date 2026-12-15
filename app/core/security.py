# -*- coding: utf-8 -*-
"""认证凭据、请求级租户与 RBAC 上下文解析、权限门控依赖。"""

from collections.abc import AsyncGenerator, Callable
from dataclasses import dataclass, field
from datetime import datetime, timedelta, timezone
import hashlib
import secrets
from typing import Any
from uuid import uuid4

import jwt
from fastapi import Depends, Request
from fastapi.security import HTTPAuthorizationCredentials, HTTPBearer
from sqlalchemy import or_, select
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.config import get_config
from app.core.custom_exception import CustomException
from app.core.enums.common import UserRole
from app.core.enums.governance import PermissionCode, RoleSubjectType, TenantMemberStatus
from app.core.tenant import system_cross_tenant_scope, tenant_scope
from app.db.session import get_db_session
from app.models.auth import Admin, AuthSession
from app.models.governance import Role, RoleBinding
from app.models.tenant import MemberOrgAffiliation, OrgUnit, Tenant, TenantMember

ACCESS_TOKEN_SECONDS = 7 * 24 * 60 * 60
BROWSER_ACCESS_TOKEN_SECONDS = 15 * 60
REFRESH_DAYS = 30
bearer_scheme = HTTPBearer(auto_error=False, scheme_name="BearerAuth")


@dataclass(frozen=True, slots=True)
class RequestActorContext:
    """当前请求已鉴权主体的租户、组织归属与 RBAC 权限快照。"""

    user: Admin
    user_id: int
    tenant_id: int
    tenant_slug: str
    session_id: str
    is_platform_admin: bool
    employee_no: str | None = None
    primary_org_id: int | None = None
    primary_org_code: str | None = None
    direct_org_ids: frozenset[int] = frozenset()
    ancestor_org_ids: frozenset[int] = frozenset()
    role_ids: frozenset[int] = frozenset()
    permissions: frozenset[str] = frozenset()
    scoped_permissions: dict[str, frozenset[str]] = field(default_factory=dict)

    def has_permission(self, perm: PermissionCode | str, target_org_path: str | None = None) -> bool:
        """检查当前主体是否拥有指定权限；传入 target_org_path 时同时匹配组织作用域授权。"""
        if self.is_platform_admin:
            return True
        code = perm.value if isinstance(perm, PermissionCode) else str(perm)
        if code in self.permissions:
            return True
        if target_org_path:
            allowed_paths = self.scoped_permissions.get(code)
            if allowed_paths:
                return any(target_org_path.startswith(prefix) for prefix in allowed_paths)
        return False


def utc_now() -> datetime:
    return datetime.now(timezone.utc).replace(tzinfo=None)


def validate_password(password: str) -> None:
    if (
        len(password) < 12
        or len(password.encode()) > 72
        or not any(c.isupper() for c in password)
        or not any(c.islower() for c in password)
        or not any(c.isdigit() for c in password)
    ):
        raise CustomException(
            status_code=422,
            error_code="PASSWORD_POLICY_VIOLATION",
            detail="密码需为 12-72 位，且包含大小写字母和数字",
        )


def new_refresh_token() -> tuple[str, str]:
    token = secrets.token_urlsafe(48)
    return token, hashlib.sha256(token.encode()).hexdigest()


def make_access_token(
    user: Admin,
    session_id: str,
    *,
    tenant_id: int = 1,
    expires_in: int = ACCESS_TOKEN_SECONDS,
) -> str:
    now = datetime.now(timezone.utc)
    return jwt.encode(
        {
            "sub": str(user.id),
            "sid": session_id,
            "ver": user.token_version,
            "tid": tenant_id,
            "type": "access",
            "iat": now,
            "exp": now + timedelta(seconds=expires_in),
            "jti": str(uuid4()),
        },
        get_config().SECRET_KEY,
        algorithm="HS256",
    )


def unauthorized() -> CustomException:
    return CustomException(status_code=401, error_code="UNAUTHORIZED", detail="未授权或令牌已失效")


def parse_org_path_ids(path: str) -> set[int]:
    """解析物化路径（如 '/1/14/89/'）中的所有组织单元 ID。"""
    ids: set[int] = set()
    for part in path.strip("/").split("/"):
        if part.isdecimal():
            ids.add(int(part))
    return ids


async def is_active_tenant_member(db: AsyncSession, tenant_id: int, user_id: int) -> bool:
    """检查指定用户是否为指定有效租户的活跃成员（供 SSE / Worker 租约复核使用）。"""
    with tenant_scope(tenant_id):
        row = await db.scalar(
            select(TenantMember.id)
            .join(Tenant, Tenant.id == TenantMember.tenant_id)
            .where(
                TenantMember.tenant_id == tenant_id,
                TenantMember.user_id == user_id,
                TenantMember.member_status == TenantMemberStatus.ACTIVE.value,
                TenantMember.is_deleted == 0,
                Tenant.is_deleted == 0,
                Tenant.status == 1,
            )
            .limit(1)
        )
    return row is not None


async def build_actor_context(
    db: AsyncSession,
    user: Admin,
    tenant_id: int,
    session_id: str,
) -> RequestActorContext:
    """在指定租户内聚合用户成员身份、组织归属路径与有效 RBAC 权限集合。"""
    tenant = await db.scalar(
        select(Tenant).where(Tenant.id == tenant_id, Tenant.is_deleted == 0, Tenant.status == 1)
    )
    if tenant is None:
        raise CustomException(status_code=403, error_code="TENANT_INACTIVE", detail="目标租户不存在或已停用")

    member = await db.scalar(
        select(TenantMember).where(
            TenantMember.tenant_id == tenant_id,
            TenantMember.user_id == user.id,
            TenantMember.member_status == TenantMemberStatus.ACTIVE.value,
            TenantMember.is_deleted == 0,
        )
    )
    if member is None:
        raise CustomException(status_code=403, error_code="TENANT_MEMBER_INACTIVE", detail="当前账号在该租户中未激活或已被停用")

    aff_rows = (
        await db.execute(
            select(MemberOrgAffiliation, OrgUnit)
            .join(OrgUnit, OrgUnit.id == MemberOrgAffiliation.org_unit_id)
            .where(
                MemberOrgAffiliation.tenant_id == tenant_id,
                MemberOrgAffiliation.user_id == user.id,
                MemberOrgAffiliation.is_deleted == 0,
                OrgUnit.tenant_id == tenant_id,
                OrgUnit.is_deleted == 0,
            )
        )
    ).all()

    primary_org_id: int | None = None
    primary_org_code: str | None = None
    direct_org_ids: set[int] = set()
    ancestor_org_ids: set[int] = set()
    for aff, org in aff_rows:
        direct_org_ids.add(org.id)
        ancestor_org_ids.update(parse_org_path_ids(org.path))
        if aff.is_primary:
            primary_org_id = org.id
            primary_org_code = org.code

    subject_filters = [
        (RoleBinding.subject_type == RoleSubjectType.USER.value) & (RoleBinding.subject_id == user.id),
    ]
    if direct_org_ids:
        subject_filters.append(
            (RoleBinding.subject_type == RoleSubjectType.ORG_UNIT.value) & (RoleBinding.subject_id.in_(direct_org_ids))
        )
    if ancestor_org_ids:
        subject_filters.append(
            (RoleBinding.subject_type == RoleSubjectType.ORG_SUBTREE.value) & (RoleBinding.subject_id.in_(ancestor_org_ids))
        )

    binding_rows = (
        await db.execute(
            select(RoleBinding, Role)
            .join(Role, Role.id == RoleBinding.role_id)
            .where(
                RoleBinding.tenant_id == tenant_id,
                RoleBinding.is_deleted == 0,
                Role.is_deleted == 0,
                or_(Role.tenant_id == tenant_id, Role.tenant_id.is_(None)),
                or_(*subject_filters),
            )
        )
    ).all()

    role_ids: set[int] = set()
    tenant_wide_perms: set[str] = set()
    scoped_org_ids_by_perm: dict[str, set[int]] = {}
    needed_scope_org_ids: set[int] = set()

    for binding, role in binding_rows:
        role_ids.add(role.id)
        perms = [str(p) for p in (role.permissions or []) if p]
        if binding.scope_org_unit_id == 0:
            tenant_wide_perms.update(perms)
        else:
            needed_scope_org_ids.add(binding.scope_org_unit_id)
            for perm in perms:
                scoped_org_ids_by_perm.setdefault(perm, set()).add(binding.scope_org_unit_id)

    scoped_permissions: dict[str, frozenset[str]] = {}
    if needed_scope_org_ids:
        scope_org_paths = {
            int(oid): str(opath)
            for oid, opath in (
                await db.execute(
                    select(OrgUnit.id, OrgUnit.path).where(
                        OrgUnit.tenant_id == tenant_id,
                        OrgUnit.id.in_(needed_scope_org_ids),
                        OrgUnit.is_deleted == 0,
                    )
                )
            ).all()
        }
        for perm, oid_set in scoped_org_ids_by_perm.items():
            paths = frozenset(scope_org_paths[oid] for oid in oid_set if oid in scope_org_paths)
            if paths:
                scoped_permissions[perm] = paths

    return RequestActorContext(
        user=user,
        user_id=user.id,
        tenant_id=tenant.id,
        tenant_slug=tenant.slug,
        session_id=session_id,
        is_platform_admin=user.is_platform_admin,
        employee_no=member.employee_no,
        primary_org_id=primary_org_id,
        primary_org_code=primary_org_code,
        direct_org_ids=frozenset(direct_org_ids),
        ancestor_org_ids=frozenset(ancestor_org_ids),
        role_ids=frozenset(role_ids),
        permissions=frozenset(tenant_wide_perms),
        scoped_permissions=scoped_permissions,
    )


async def get_current_actor(
    request: Request,
    credentials: HTTPAuthorizationCredentials | None = Depends(bearer_scheme),
    db: AsyncSession = Depends(get_db_session),
) -> AsyncGenerator[RequestActorContext, None]:
    """解析 Bearer JWT、校验会话与活动租户一致性，并在严格租户作用域内产出 RequestActorContext。"""
    if credentials is None:
        raise unauthorized()
    try:
        payload = jwt.decode(
            credentials.credentials,
            get_config().SECRET_KEY,
            algorithms=["HS256"],
            options={
                "require": ["sub", "sid", "ver", "type", "iat", "exp"],
            },
        )
        if payload["type"] != "access" or type(payload["ver"]) is not int or type(payload["exp"]) is not int:
            raise unauthorized()
        user_id = int(payload["sub"])
        session_id = payload["sid"]
        if not isinstance(session_id, str) or not session_id:
            raise unauthorized()
        raw_tid = payload.get("tid", 1)
        if isinstance(raw_tid, bool) or not isinstance(raw_tid, int) or raw_tid <= 0:
            raise unauthorized()
        jwt_tid = raw_tid
    except (jwt.InvalidTokenError, ValueError, TypeError, KeyError):
        raise unauthorized() from None

    with system_cross_tenant_scope("auth_verify"):
        user = await db.get(Admin, user_id)
        auth_session = await db.get(AuthSession, session_id)
        if (
            user is None
            or user.status != 1
            or user.is_deleted != 0
            or user.token_version != payload["ver"]
            or auth_session is None
            or auth_session.admin_id != user_id
            or auth_session.revoked_at is not None
            or auth_session.expires_at <= utc_now()
        ):
            raise unauthorized()

    active_tid = int(auth_session.active_tenant_id)
    if jwt_tid != active_tid:
        raise CustomException(
            status_code=409,
            error_code="ACTIVE_TENANT_CHANGED",
            detail="当前会话的活动租户已切换，请刷新令牌后重试",
        )

    header_tid_raw = request.headers.get("X-Tenant-Id")
    if header_tid_raw is not None and header_tid_raw.strip():
        if not header_tid_raw.strip().isdecimal():
            raise CustomException(
                status_code=400,
                error_code="INVALID_TENANT_HEADER",
                detail="X-Tenant-Id 请求头格式无效",
            )
        if int(header_tid_raw.strip()) != active_tid:
            raise CustomException(
                status_code=409,
                error_code="ACTIVE_TENANT_CHANGED",
                detail="请求头中的租户与当前会话活动租户不一致",
            )

    with tenant_scope(active_tid):
        actor = await build_actor_context(db, user, active_tid, session_id)
        request.state.auth_session_id = session_id
        request.state.auth_token_version = payload["ver"]
        request.state.auth_token_expires_at = payload["exp"]
        request.state.tenant_id = active_tid
        request.state.actor = actor
        yield actor


async def get_current_user(actor: RequestActorContext = Depends(get_current_actor)) -> Admin:
    """兼容旧路由依赖：委托 get_current_actor 建立租户作用域并返回当前 Admin 实体。"""
    return actor.user


async def require_admin_user(user: Admin = Depends(get_current_user)) -> Admin:
    """要求平台级管理员身份（兼容现有平台管理路由）。"""
    if user.role != UserRole.ADMIN:
        raise CustomException(status_code=403, error_code="FORBIDDEN", detail="需要管理员权限")
    return user


async def require_platform_admin(actor: RequestActorContext = Depends(get_current_actor)) -> RequestActorContext:
    """要求平台级超级管理员并返回完整 RequestActorContext。"""
    if not actor.is_platform_admin:
        raise CustomException(status_code=403, error_code="FORBIDDEN", detail="需要平台管理员权限")
    return actor


def require_permission(perm: PermissionCode) -> Callable[..., Any]:
    """构造 FastAPI 权限门控依赖，要求当前租户主体拥有指定租户级权限（平台管理员自动放行）。"""

    async def _check(actor: RequestActorContext = Depends(get_current_actor)) -> RequestActorContext:
        if not actor.has_permission(perm):
            raise CustomException(
                status_code=403,
                error_code="PERMISSION_DENIED",
                detail=f"缺少所需权限：{perm.value}",
            )
        return actor

    return _check
