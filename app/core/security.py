"""认证凭据、请求级租户与 RBAC 上下文解析、权限门控依赖。"""

from collections.abc import AsyncGenerator, Callable
from dataclasses import dataclass, field
from datetime import datetime, timedelta, timezone
import hashlib
import secrets
from typing import Any, Literal
from uuid import uuid4

from fastapi import Depends, Request
from fastapi.security import HTTPAuthorizationCredentials, HTTPBearer
import jwt
from sqlalchemy import or_, select
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.config import get_config
from app.core.custom_exception import CustomException
from app.core.enums.agent import AgentWorkspaceMode
from app.core.enums.common import UserRole
from app.core.enums.governance import PermissionCode, RoleSubjectType, TenantMemberStatus
from app.core.tenant import system_cross_tenant_scope, tenant_scope
from app.db.session import get_db_session
from app.models.auth import Admin, AuthSession
from app.models.governance import Role, RoleBinding
from app.models.run import AgentRun
from app.models.tenant import MemberOrgAffiliation, OrgUnit, Tenant, TenantMember

ACCESS_TOKEN_SECONDS = 7 * 24 * 60 * 60
BROWSER_ACCESS_TOKEN_SECONDS = 15 * 60
REFRESH_DAYS = 30
bearer_scheme = HTTPBearer(auto_error=False, scheme_name="BearerAuth")


@dataclass(frozen=True, slots=True)
class RequestActorContext:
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
        if self.is_platform_admin:
            return True
        code = perm.value if isinstance(perm, PermissionCode) else str(perm)
        if code in self.permissions:
            return True
        return bool(target_org_path and any(target_org_path.startswith(p) for p in self.scoped_permissions.get(code, ())))


@dataclass(frozen=True, slots=True)
class PrincipalResourceScope:
    scope_kind: Literal["personal", "project", "space", "automation", "subagent"]
    space_id: str | None = None
    project_id: str | None = None
    session_id: str | None = None
    automation_id: str | None = None
    parent_run_id: str | None = None
    workspace_mode: str = AgentWorkspaceMode.SHARED.value


@dataclass(frozen=True, slots=True)
class ExecutionPrincipal:
    tenant_id: int
    initiator_user_id: int
    effective_principal_id: int
    run_owner_id: int
    delegated_agent_id: int | None
    delegation_chain: tuple[str, ...]
    trigger_source: str
    resource_scope: PrincipalResourceScope
    credential_actor_id: int | None = None
    publisher_user_id: int | None = None
    space_member_id: int | None = None
    delegator_user_id: int | None = None
    automation_approval_policy: str | None = None
    require_mcp_approval: bool = False

    def credential_subject_for(self, *, per_user: bool) -> int:
        if per_user:
            return self.initiator_user_id
        return self.credential_actor_id if self.credential_actor_id is not None else self.effective_principal_id

    @property
    def delegation_depth(self) -> int:
        return max(0, len(self.delegation_chain) - 1)

    def fingerprint(self) -> str:
        s = self.resource_scope
        raw = (
            f"t={self.tenant_id}|init={self.initiator_user_id}|eff={self.effective_principal_id}"
            f"|own={self.run_owner_id}|cred={self.credential_actor_id}|agent={self.delegated_agent_id}"
            f"|src={self.trigger_source}|kind={s.scope_kind}|sp={s.space_id or ''}"
            f"|pj={s.project_id or ''}|auto={s.automation_id or ''}|par={s.parent_run_id or ''}"
        )
        return hashlib.sha256(raw.encode("utf-8")).hexdigest()[:32]

    def to_audit_context(self) -> dict[str, Any]:
        s = self.resource_scope
        return {
            "tenant_id": self.tenant_id,
            "initiator_user_id": self.initiator_user_id,
            "effective_principal_id": self.effective_principal_id,
            "run_owner_id": self.run_owner_id,
            "credential_actor_id": self.credential_actor_id,
            "delegated_agent_id": self.delegated_agent_id,
            "publisher_user_id": self.publisher_user_id,
            "space_member_id": self.space_member_id,
            "delegator_user_id": self.delegator_user_id,
            "trigger_source": self.trigger_source,
            "scope_kind": s.scope_kind,
            "space_id": s.space_id,
            "project_id": s.project_id,
            "session_id": s.session_id,
            "automation_id": s.automation_id,
            "parent_run_id": s.parent_run_id,
            "workspace_mode": s.workspace_mode,
            "delegation_chain": list(self.delegation_chain),
            "delegation_depth": self.delegation_depth,
            "principal_fingerprint": self.fingerprint(),
        }


def build_execution_principal_from_run(
    run: AgentRun, *, delegation_chain: tuple[str, ...] | None = None, publisher_user_id: int | None = None, delegator_user_id: int | None = None
) -> ExecutionPrincipal:
    tenant_id = int(run.tenant_id) if run.tenant_id is not None else 1
    run_owner_id = int(run.owner_id) if run.owner_id is not None else 0
    initiator_id = int(run.triggered_by_user_id) if run.triggered_by_user_id is not None else run_owner_id
    cred_actor_id = int(run.credential_actor_id) if run.credential_actor_id is not None else None
    scope_kind: Literal["personal", "project", "space", "automation", "subagent"] = (
        "subagent"
        if (run.parent_run_id is not None or run.handoff_from_run_id is not None)
        else "automation"
        if run.automation_id is not None
        else "space"
        if run.space_id is not None
        else "project"
        if run.project_id is not None
        else "personal"
    )
    if delegation_chain is not None:
        chain = tuple(str(h) for h in delegation_chain if h)
    else:
        chain = tuple(dict.fromkeys(str(h) for h in (run.parent_run_id, run.handoff_from_run_id, run.id) if h))
    resolved_delegator = delegator_user_id if delegator_user_id is not None else cred_actor_id
    space_member_id = int(run.triggered_by_user_id) if (run.space_id is not None and run.triggered_by_user_id is not None) else None
    return ExecutionPrincipal(
        tenant_id=tenant_id,
        initiator_user_id=initiator_id,
        effective_principal_id=cred_actor_id if cred_actor_id is not None else run_owner_id,
        run_owner_id=run_owner_id,
        delegated_agent_id=int(run.agent_id) if run.agent_id is not None else None,
        delegation_chain=chain,
        trigger_source=str(run.trigger_source or "user"),
        resource_scope=PrincipalResourceScope(
            scope_kind=scope_kind,
            space_id=run.space_id,
            project_id=run.project_id,
            session_id=run.session_id,
            automation_id=run.automation_id,
            parent_run_id=run.parent_run_id,
            workspace_mode=str(run.workspace_mode or AgentWorkspaceMode.SHARED.value),
        ),
        credential_actor_id=cred_actor_id,
        publisher_user_id=int(publisher_user_id) if publisher_user_id is not None else None,
        space_member_id=space_member_id,
        delegator_user_id=int(resolved_delegator) if resolved_delegator is not None else None,
        automation_approval_policy=run.automation_approval_policy,
        require_mcp_approval=bool(run.require_mcp_approval),
    )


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
        raise CustomException(status_code=422, error_code="PASSWORD_POLICY_VIOLATION", detail="密码需为 12-72 位，且包含大小写字母和数字")


def new_refresh_token() -> tuple[str, str]:
    token = secrets.token_urlsafe(48)
    return token, hashlib.sha256(token.encode()).hexdigest()


def make_access_token(user: Admin, session_id: str, *, tenant_id: int = 1, expires_in: int = ACCESS_TOKEN_SECONDS) -> str:
    now = datetime.now(timezone.utc)
    payload = {
        "sub": str(user.id),
        "sid": session_id,
        "ver": user.token_version,
        "tid": tenant_id,
        "type": "access",
        "iat": now,
        "exp": now + timedelta(seconds=expires_in),
        "jti": str(uuid4()),
    }  # noqa: E501
    return jwt.encode(payload, get_config().SECRET_KEY, algorithm="HS256")


def unauthorized() -> CustomException:
    return CustomException(status_code=401, error_code="UNAUTHORIZED", detail="未授权或令牌已失效")


def parse_org_path_ids(path: str) -> set[int]:
    return {int(part) for part in path.strip("/").split("/") if part.isdecimal()}


async def is_active_tenant_member(db: AsyncSession, tenant_id: int, user_id: int) -> bool:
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


async def has_tenant_membership_records(db: AsyncSession, tenant_id: int) -> bool:
    with tenant_scope(tenant_id):
        return await db.scalar(select(TenantMember.id).where(TenantMember.tenant_id == tenant_id).limit(1)) is not None


async def build_actor_context(db: AsyncSession, user: Admin, tenant_id: int, session_id: str) -> RequestActorContext:
    tenant = await db.scalar(select(Tenant).where(Tenant.id == tenant_id, Tenant.is_deleted == 0, Tenant.status == 1))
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
    primary_org_id, primary_org_code = None, None
    direct_org_ids: set[int] = set()
    ancestor_org_ids: set[int] = set()
    for aff, org in aff_rows:
        direct_org_ids.add(org.id)
        ancestor_org_ids.update(parse_org_path_ids(org.path))
        if aff.is_primary:
            primary_org_id, primary_org_code = org.id, org.code
    subject_filters = [(RoleBinding.subject_type == RoleSubjectType.USER.value) & (RoleBinding.subject_id == user.id)]
    if direct_org_ids:
        subject_filters.append((RoleBinding.subject_type == RoleSubjectType.ORG_UNIT.value) & (RoleBinding.subject_id.in_(direct_org_ids)))
    if ancestor_org_ids:
        subject_filters.append((RoleBinding.subject_type == RoleSubjectType.ORG_SUBTREE.value) & (RoleBinding.subject_id.in_(ancestor_org_ids)))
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
    role_ids, tenant_wide_perms, needed_scope_oids = set(), set(), set()
    scoped_oids_by_perm: dict[str, set[int]] = {}
    for binding, role in binding_rows:
        role_ids.add(role.id)
        perms = [str(p) for p in (role.permissions or []) if p]
        if binding.scope_org_unit_id == 0:
            tenant_wide_perms.update(perms)
        else:
            needed_scope_oids.add(binding.scope_org_unit_id)
            for perm in perms:
                scoped_oids_by_perm.setdefault(perm, set()).add(binding.scope_org_unit_id)
    scoped_permissions: dict[str, frozenset[str]] = {}
    if needed_scope_oids:
        scope_paths = {
            int(oid): str(opath)
            for oid, opath in (
                await db.execute(
                    select(OrgUnit.id, OrgUnit.path).where(OrgUnit.tenant_id == tenant_id, OrgUnit.id.in_(needed_scope_oids), OrgUnit.is_deleted == 0)
                )
            ).all()  # noqa: E501
        }
        for perm, oids in scoped_oids_by_perm.items():
            if paths := frozenset(scope_paths[oid] for oid in oids if oid in scope_paths):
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


async def _verify_bearer_session(
    request: Request,
    credentials: HTTPAuthorizationCredentials | None,
    db: AsyncSession,
    *,
    verify_membership: bool = False,
) -> tuple[Admin, int, str, int, int]:
    """单次 SQL 校验 JWT、用户、浏览器会话，并在轻量鉴权路径顺带校验活动租户与成员状态。"""
    if credentials is None:
        raise unauthorized()
    try:
        payload = jwt.decode(
            credentials.credentials, get_config().SECRET_KEY, algorithms=["HS256"], options={"require": ["sub", "sid", "ver", "type", "iat", "exp"]}
        )
        if payload["type"] != "access" or type(payload["ver"]) is not int or type(payload["exp"]) is not int:
            raise unauthorized()
        user_id, session_id, raw_tid = int(payload["sub"]), payload["sid"], payload.get("tid", 1)
        if not isinstance(session_id, str) or not session_id or isinstance(raw_tid, bool) or not isinstance(raw_tid, int) or raw_tid <= 0:
            raise unauthorized()
        jwt_tid = raw_tid
    except (jwt.InvalidTokenError, ValueError, TypeError, KeyError):
        raise unauthorized() from None
    with system_cross_tenant_scope("auth_verify"):
        if verify_membership:
            tenant_subq = (
                select(Tenant.id).where(Tenant.id == AuthSession.active_tenant_id, Tenant.is_deleted == 0, Tenant.status == 1).limit(1).scalar_subquery()
            )
            member_subq = (
                select(TenantMember.id)
                .where(
                    TenantMember.tenant_id == AuthSession.active_tenant_id,
                    TenantMember.user_id == Admin.id,
                    TenantMember.member_status == TenantMemberStatus.ACTIVE.value,
                    TenantMember.is_deleted == 0,
                )
                .limit(1)
                .scalar_subquery()
            )
            row = (
                await db.execute(
                    select(Admin, AuthSession, tenant_subq, member_subq)
                    .join(AuthSession, AuthSession.admin_id == Admin.id)
                    .where(Admin.id == user_id, AuthSession.id == session_id)
                    .limit(1)
                )
            ).first()
            user, auth_session, tenant_ok, member_ok = (row[0], row[1], row[2], row[3]) if row is not None else (None, None, None, None)
        else:
            row = (
                await db.execute(
                    select(Admin, AuthSession)
                    .join(AuthSession, AuthSession.admin_id == Admin.id)
                    .where(Admin.id == user_id, AuthSession.id == session_id)
                    .limit(1)
                )
            ).first()
            user, auth_session, tenant_ok, member_ok = (row[0], row[1], None, None) if row is not None else (None, None, None, None)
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
        raise CustomException(status_code=409, error_code="ACTIVE_TENANT_CHANGED", detail="当前会话的活动租户已切换，请刷新令牌后重试")
    if (header_tid_raw := request.headers.get("X-Tenant-Id")) is not None and header_tid_raw.strip():
        if not header_tid_raw.strip().isdecimal():
            raise CustomException(status_code=400, error_code="INVALID_TENANT_HEADER", detail="X-Tenant-Id 请求头格式无效")
        if int(header_tid_raw.strip()) != active_tid:
            raise CustomException(status_code=409, error_code="ACTIVE_TENANT_CHANGED", detail="请求头中的租户与当前会话活动租户不一致")
    if verify_membership:
        if tenant_ok is None:
            raise CustomException(status_code=403, error_code="TENANT_INACTIVE", detail="目标租户不存在或已停用")
        if member_ok is None:
            raise CustomException(status_code=403, error_code="TENANT_MEMBER_INACTIVE", detail="当前账号在该租户中未激活或已被停用")
    return user, active_tid, session_id, int(payload["ver"]), int(payload["exp"])


async def get_current_actor(
    request: Request, credentials: HTTPAuthorizationCredentials | None = Depends(bearer_scheme), db: AsyncSession = Depends(get_db_session)
) -> AsyncGenerator[RequestActorContext, None]:
    user, active_tid, session_id, token_ver, token_exp = await _verify_bearer_session(request, credentials, db)
    with tenant_scope(active_tid):
        actor = await build_actor_context(db, user, active_tid, session_id)
        request.state.auth_session_id = session_id
        request.state.auth_token_version = token_ver
        request.state.auth_token_expires_at = token_exp
        request.state.tenant_id = active_tid
        request.state.actor = actor
        yield actor


async def get_current_user(
    request: Request, credentials: HTTPAuthorizationCredentials | None = Depends(bearer_scheme), db: AsyncSession = Depends(get_db_session)
) -> AsyncGenerator[Admin, None]:
    user, active_tid, session_id, token_ver, token_exp = await _verify_bearer_session(request, credentials, db, verify_membership=True)
    with tenant_scope(active_tid):
        request.state.auth_session_id = session_id
        request.state.auth_token_version = token_ver
        request.state.auth_token_expires_at = token_exp
        request.state.tenant_id = active_tid
        yield user


async def require_admin_user(user: Admin = Depends(get_current_user)) -> Admin:
    if user.role != UserRole.ADMIN:
        raise CustomException(status_code=403, error_code="FORBIDDEN", detail="需要管理员权限")
    return user


async def require_platform_admin(actor: RequestActorContext = Depends(get_current_actor)) -> RequestActorContext:
    if not actor.is_platform_admin:
        raise CustomException(status_code=403, error_code="FORBIDDEN", detail="需要平台管理员权限")
    return actor


def require_permission(perm: PermissionCode) -> Callable[..., Any]:
    async def _check(actor: RequestActorContext = Depends(get_current_actor)) -> RequestActorContext:
        if not actor.has_permission(perm):
            raise CustomException(status_code=403, error_code="PERMISSION_DENIED", detail=f"缺少所需权限：{perm.value}")
        return actor

    return _check
