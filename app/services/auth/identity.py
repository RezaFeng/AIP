# -*- coding: utf-8 -*-
"""身份认证、浏览器会话、用户目录、账号生命周期与全局审计领域服务。"""

from contextlib import nullcontext
from dataclasses import dataclass
from datetime import datetime, timedelta
import hashlib
from hmac import compare_digest
from typing import Any
from uuid import uuid4

from sqlalchemy import func, or_, select, text, update
from sqlalchemy.dialects.postgresql import insert as postgres_insert
from sqlalchemy.dialects.sqlite import insert as sqlite_insert
from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.custom_exception import CustomException
from app.core.enums.common import UserRole
from app.core.enums.governance import BuiltinRoleCode, TenantKind, TenantMemberStatus
from app.core.password import hash_password, verify_password
from app.core.security import (
    ACCESS_TOKEN_SECONDS,
    BROWSER_ACCESS_TOKEN_SECONDS,
    REFRESH_DAYS,
    ExecutionPrincipal,
    RequestActorContext,
    build_actor_context,
    build_execution_principal_from_run,
    has_tenant_membership_records,
    is_active_tenant_member,
    make_access_token,
    new_refresh_token,
    unauthorized,
    utc_now,
    validate_password,
)
from app.core.tenant import TenantScopeMode, get_tenant_scope, system_cross_tenant_scope, tenant_scope
from app.db.session import session_read_cache
from app.models.auth import Admin, AuditEvent, AuthAttempt, AuthSession
from app.models.run import AgentRun
from app.models.tenant import Tenant, TenantMember
from app.schemas.auth import (
    AuditEventPageOut,
    AuditOut,
    BrowserSessionOut,
    ProfileUpdateIn,
    SetupAdminIn,
    SetupStatusOut,
    TokenOut,
    UserCreateIn,
    UserDirectoryItemOut,
    UserOut,
    UserPage,
    UserUpdateIn,
)
from app.schemas.tenant import SwitchTenantOut, UserTenantMembershipOut
from app.services.auth.hooks import audit
from app.services.auth.rbac import ensure_builtin_roles
from app.services.auth.tenants import enroll_tenant_member, ensure_default_tenant

_BOOTSTRAP_LOCK = "loom:auth:bootstrap_first_admin"
_TM, _AS, _AA, _AT, _BT = TenantMember, AuthSession, AuthAttempt, ACCESS_TOKEN_SECONDS, BROWSER_ACCESS_TOKEN_SECONDS


def _err(s: int, c: str, d: str) -> CustomException:
    return CustomException(status_code=s, error_code=c, detail=d)


def _aids(ident: str, ip: str) -> list[str]:
    return [hashlib.sha256(k.encode()).hexdigest() for k in (f"account:{ident.lower()}", f"ip:{ip}")]


def _active_m(uid: int) -> tuple[Any, ...]:
    return (_TM.user_id == uid, _TM.member_status == TenantMemberStatus.ACTIVE.value, _TM.is_deleted == 0, Tenant.is_deleted == 0, Tenant.status == 1)


async def _admin_cnt(db: AsyncSession) -> int:
    return int(await db.scalar(select(func.count()).select_from(Admin).where(Admin.role == UserRole.ADMIN, Admin.status == 1, Admin.is_deleted == 0)) or 0)


async def find_login_user(db: AsyncSession, identifier: str) -> Admin | None:
    v = identifier.strip().lower()
    return (await db.scalars(select(Admin).where(or_(func.lower(Admin.username) == v, func.lower(Admin.mail) == v), Admin.is_deleted == 0))).first()


async def _unique_id(db: AsyncSession, *, username: str | None = None, mail: str | None = None, exclude_id: int | None = None) -> None:
    for v in (x.lower() for x in (username, mail) if x):
        q = select(Admin.id).where(or_(func.lower(Admin.username) == v, func.lower(Admin.mail) == v), Admin.is_deleted == 0)
        if exclude_id is not None:
            q = q.where(Admin.id != exclude_id)
        if (await db.scalar(q)) is not None:
            raise _err(409, "IDENTITY_CONFLICT", "用户名或邮箱已被使用")


async def _record_failure(db: AsyncSession, ident: str, ip: str) -> None:
    now, tbl = utc_now(), _AA.__table__
    assert db.bind is not None
    ins = postgres_insert if db.bind.dialect.name == "postgresql" else sqlite_insert
    for aid in _aids(ident, ip):
        await db.execute(ins(tbl).values(id=aid, failures=0, window_started_at=now).on_conflict_do_nothing(index_elements=[tbl.c.id]))  # ty: ignore[invalid-argument-type]
        att = await db.get(_AA, aid, with_for_update=True, populate_existing=True)
        assert att is not None
        if now - att.window_started_at >= timedelta(minutes=15):
            att.failures, att.window_started_at, att.locked_until = 0, now, None
        att.failures += 1
        if att.failures >= 5:
            att.locked_until = now + timedelta(minutes=15)
    with system_cross_tenant_scope("auth_login_failure"):
        audit(db, "auth.login_failed", subject=ident.lower())
        await db.commit()


async def _audit_commit(db: AsyncSession, action: str, actor_id: int | None, target_id: int | None = None, *, tenant_id: int | None = None, **kw: Any) -> None:
    audit(db, action, actor_id=actor_id, target_id=target_id, tenant_id=tenant_id, **kw)
    await db.commit()


async def create_session(db: AsyncSession, admin: Admin, *, active_tenant_id: int = 1, locked_tenant_id: int | None = None) -> tuple[AuthSession, str]:
    tok, h = new_refresh_token()
    s = _AS(id=str(uuid4()), admin_id=admin.id, refresh_hash=h, active_tenant_id=active_tenant_id, locked_tenant_id=locked_tenant_id)
    s.expires_at = utc_now() + timedelta(days=REFRESH_DAYS)
    db.add(s)
    return s, f"{s.id}.{tok}"


async def _revoke_all(db: AsyncSession, admin: Admin) -> None:
    admin.token_version += 1
    await db.execute(update(_AS).where(_AS.admin_id == admin.id, _AS.revoked_at.is_(None)).values(revoked_at=utc_now()))


def set_user_password(admin: Admin, password: str) -> None:
    validate_password(password)
    admin.password = hash_password(password)


def _check_pw(admin: Admin | None, password: str) -> bool:
    if not admin or not admin.password or len(password.encode()) > 72:
        return False
    try:
        return verify_password(password, admin.password)
    except (TypeError, ValueError):
        return False


async def _verify_cookie(db: AsyncSession, val: str) -> AuthSession | None:
    sid, sep, sec = (val or "").partition(".")
    if not sep or len(sid) != 36 or not sec or (s := await db.get(_AS, sid)) is None or s.revoked_at is not None or s.expires_at <= utc_now():
        return None
    return s if compare_digest(s.refresh_hash, hashlib.sha256(sec.encode()).hexdigest()) else None


async def _open_session(db: AsyncSession, identifier: str, password: str, client_ip: str, prior_cookie: str = "") -> tuple[Admin, AuthSession, str, int]:
    norm, now = identifier.strip().lower(), utc_now()
    for aid in _aids(norm, client_ip):
        if (att := await db.get(_AA, aid)) and att.locked_until and att.locked_until > now:
            raise _err(429, "RATE_LIMITED", "登录尝试过多，请稍后重试")
    user = await find_login_user(db, norm)
    if not user or user.status != 1 or not _check_pw(user, password):
        await _record_failure(db, norm, client_ip)
        raise _err(401, "INVALID_CREDENTIALS", "用户名或密码错误")
    await db.execute(update(_AA).where(_AA.id.in_(_aids(norm, client_ip))).values(failures=0, locked_until=None))
    user.last_login_at = utc_now()
    with system_cross_tenant_scope("auth_resolve_login_tenant"):
        tids = (await db.scalars(select(_TM.tenant_id).join(Tenant, Tenant.id == _TM.tenant_id).where(*_active_m(user.id)).order_by(_TM.tenant_id.asc()))).all()
    if not tids:
        raise _err(403, "NO_ACTIVE_TENANT", "当前账号在任何有效租户中均未激活")
    tid = 1 if 1 in tids else int(tids[0])
    if prior_cookie and (prior := await _verify_cookie(db, prior_cookie)) is not None:
        prior.revoked_at = utc_now()
    s, refresh = await create_session(db, user, active_tenant_id=tid)
    with tenant_scope(tid):
        await _audit_commit(db, "auth.login", user.id, user.id, tenant_id=tid)
    return user, s, refresh, tid


async def _require_session_user(db: AsyncSession, s: AuthSession | None) -> tuple[AuthSession, Admin]:
    if s is None or s.revoked_at is not None or s.expires_at <= utc_now():
        raise unauthorized()
    u = await db.get(Admin, s.admin_id)
    if u is None or u.status != 1 or u.is_deleted != 0 or not await is_active_tenant_member(db, s.active_tenant_id, u.id):
        raise unauthorized()
    return s, u


def _browser_out(u: Admin, sid: str, tid: int, *, include_user: bool = False) -> BrowserSessionOut:
    tok = make_access_token(u, sid, tenant_id=tid, expires_in=_BT)
    return BrowserSessionOut(access_token=tok, session_id=sid, tenant_id=tid, expires_in=_BT, user=UserOut.model_validate(u) if include_user else None)


async def login_browser_session(db: AsyncSession, *, identifier: str, password: str, client_ip: str, prior_cookie: str = "") -> tuple[BrowserSessionOut, str]:
    u, s, refresh, tid = await _open_session(db, identifier, password, client_ip, prior_cookie)
    await db.refresh(u)
    return _browser_out(u, s.id, tid, include_user=True), refresh


async def refresh_browser_session(db: AsyncSession, cookie_value: str) -> BrowserSessionOut:
    s, u = await _require_session_user(db, await _verify_cookie(db, cookie_value))
    return _browser_out(u, s.id, s.active_tenant_id)


async def logout_browser_session(db: AsyncSession, cookie_value: str) -> None:
    if (s := await _verify_cookie(db, cookie_value)) is not None:
        s.revoked_at = utc_now()
        with tenant_scope(s.active_tenant_id):
            await _audit_commit(db, "auth.logout", s.admin_id, s.admin_id, tenant_id=s.active_tenant_id)


def _tok_out(u: Admin, sid: str, tid: int, refresh: str) -> TokenOut:
    return TokenOut(access_token=make_access_token(u, sid, tenant_id=tid, expires_in=_AT), refresh_token=refresh, tenant_id=tid, expires_in=_AT)


async def login_token_pair(db: AsyncSession, *, identifier: str, password: str, client_ip: str) -> TokenOut:
    u, s, refresh, tid = await _open_session(db, identifier, password, client_ip)
    return _tok_out(u, s.id, tid, refresh)


async def rotate_refresh_token(db: AsyncSession, raw_refresh_token: str) -> TokenOut:
    sid, sep, sec = raw_refresh_token.partition(".")
    if not sep or not sid or not sec:
        raise unauthorized()
    s, u = await _require_session_user(db, await db.get(_AS, sid))
    new_sec, new_hash = new_refresh_token()
    q = update(_AS).where(_AS.id == sid, _AS.refresh_hash == hashlib.sha256(sec.encode()).hexdigest(), _AS.revoked_at.is_(None), _AS.expires_at > utc_now())
    if (await db.execute(q.values(refresh_hash=new_hash))).rowcount != 1:
        await db.rollback()
        raise unauthorized()
    with tenant_scope(s.active_tenant_id):
        await _audit_commit(db, "auth.refresh", u.id, u.id, tenant_id=s.active_tenant_id)
    return _tok_out(u, sid, s.active_tenant_id, f"{sid}.{new_sec}")


async def list_user_tenants(db: AsyncSession, *, user_id: int, active_tenant_id: int) -> list[UserTenantMembershipOut]:
    with system_cross_tenant_scope("auth_list_user_tenants"):
        rows = (await db.execute(select(_TM, Tenant).join(Tenant, Tenant.id == _TM.tenant_id).where(*_active_m(user_id)).order_by(Tenant.id.asc()))).all()
    return [
        UserTenantMembershipOut(
            tenant_id=t.id,
            tenant_slug=t.slug,
            tenant_name=t.name,
            tenant_kind=TenantKind(t.kind),
            **{"employee_no": m.employee_no, "member_status": TenantMemberStatus(m.member_status), "is_active": t.id == active_tenant_id},
        )
        for m, t in rows
    ]


async def switch_active_tenant(db: AsyncSession, *, user: Admin, session_id: str, target_tenant_id: int, expires_in: int = _AT) -> SwitchTenantOut:
    s = await db.get(_AS, session_id)
    if s is None or s.admin_id != user.id or s.revoked_at is not None or s.expires_at <= utc_now():
        raise unauthorized()
    if s.locked_tenant_id is not None and s.locked_tenant_id != target_tenant_id:
        raise _err(403, "TENANT_SWITCH_LOCKED", "当前会话已锁定租户，禁止跨租户切换")
    if (t := await db.scalar(select(Tenant).where(Tenant.id == target_tenant_id, Tenant.is_deleted == 0, Tenant.status == 1))) is None:
        raise _err(404, "TENANT_NOT_FOUND", "目标租户不存在或已停用")
    with tenant_scope(target_tenant_id):
        q_m = select(_TM).where(_TM.tenant_id == target_tenant_id, _TM.user_id == user.id, _TM.member_status == TenantMemberStatus.ACTIVE.value)
        if await db.scalar(q_m.where(_TM.is_deleted == 0)) is None:
            raise _err(403, "TENANT_MEMBER_INACTIVE", "当前账号不是目标租户的活跃成员")
        prev, s.active_tenant_id = s.active_tenant_id, target_tenant_id
        det = {"from_tenant_id": prev, "to_tenant_id": target_tenant_id}
        await _audit_commit(
            db, "auth.tenant_switched", user.id, user.id, tenant_id=target_tenant_id, resource_type="tenant", resource_id=str(target_tenant_id), details=det
        )
    tok = make_access_token(user, s.id, tenant_id=target_tenant_id, expires_in=expires_in)
    return SwitchTenantOut(access_token=tok, session_id=s.id, tenant_id=t.id, tenant_slug=t.slug, expires_in=expires_in)


async def revoke_current_session(db: AsyncSession, *, user_id: int, session_id: str) -> None:
    await db.execute(update(_AS).where(_AS.id == session_id, _AS.admin_id == user_id).values(revoked_at=utc_now()))
    await _audit_commit(db, "auth.logout", user_id, user_id)


async def _get_user(db: AsyncSession, uid: int, exp_ver: int | None = None, etag_msg: str = "用户版本已变化，请刷新后重试") -> Admin:
    if (u := await db.get(Admin, uid)) is None or u.is_deleted != 0:
        raise _err(404, "NOT_FOUND", "用户不存在")
    if exp_ver is not None and u.version != exp_ver:
        raise _err(412, "ETAG_MISMATCH", etag_msg)
    return u


async def _commit_user(db: AsyncSession) -> None:
    try:
        await db.commit()
    except IntegrityError:
        await db.rollback()
        raise _err(409, "IDENTITY_CONFLICT", "用户名或邮箱已被使用") from None


async def _apply_profile(db: AsyncSession, u: Admin, body: ProfileUpdateIn | UserUpdateIn) -> None:
    if "mail" in body.model_fields_set:
        mail = str(body.mail).lower() if body.mail else None
        await _unique_id(db, mail=mail, exclude_id=u.id)
        u.mail = mail
    if "nickname" in body.model_fields_set:
        u.nickname = body.nickname


async def update_my_profile(db: AsyncSession, user: Admin, body: ProfileUpdateIn, *, expected_version: int) -> UserOut:
    if user.version != expected_version:
        raise _err(412, "ETAG_MISMATCH", "用户资料版本已变化，请刷新后重试")
    await _apply_profile(db, user, body)
    user.version += 1
    audit(db, "user.profile_updated", actor_id=user.id, target_id=user.id)
    await _commit_user(db)
    await db.refresh(user)
    return UserOut.model_validate(user)


async def _revoke_and_commit(db: AsyncSession, u: Admin, actor_id: int, action: str, *, new_password: str | None = None) -> None:
    if new_password is not None:
        set_user_password(u, new_password)
        u.version += 1
    await _revoke_all(db, u)
    await _audit_commit(db, action, actor_id, u.id)


async def change_my_password(db: AsyncSession, user: Admin, *, current_password: str, new_password: str) -> None:
    if not _check_pw(user, current_password):
        raise _err(400, "INVALID_PASSWORD", "当前密码错误")
    await _revoke_and_commit(db, user, user.id, "auth.password_changed", new_password=new_password)


async def search_user_directory(db: AsyncSession, *, actor_id: int, query: str, tenant_id: int = 1, limit: int = 20) -> list[UserDirectoryItemOut]:
    if len(term := query.strip().lower()) < 2:
        return []
    pat = f"%{term}%"
    m_conds = (_TM.tenant_id == tenant_id, _TM.member_status == TenantMemberStatus.ACTIVE.value, _TM.is_deleted == 0)
    u_conds = (Admin.id != actor_id, Admin.is_deleted == 0, Admin.status == 1, or_(func.lower(Admin.username).like(pat), func.lower(Admin.nickname).like(pat)))
    q = select(Admin).join(_TM, _TM.user_id == Admin.id).where(*m_conds, *u_conds).order_by(Admin.username.asc(), Admin.id.asc()).limit(limit)
    return [UserDirectoryItemOut(id=i.id, username=i.username or f"user-{i.id}", nickname=i.nickname) for i in (await db.scalars(q)).all()]


async def get_setup_status(db: AsyncSession) -> SetupStatusOut:
    return SetupStatusOut(needs_setup=await _admin_cnt(db) == 0)


async def _create_and_enroll(
    db: AsyncSession, body: SetupAdminIn | UserCreateIn, *, role: UserRole, actor_id: int | None, action: str, scope_reason: str
) -> UserOut:
    uname, mail = body.username.lower(), str(body.mail).lower() if body.mail else None
    role_codes = (BuiltinRoleCode.TENANT_ADMIN.value,) if role == UserRole.ADMIN else (BuiltinRoleCode.BUILDER.value, BuiltinRoleCode.MEMBER.value)
    await _unique_id(db, username=uname, mail=mail)
    u = Admin(username=uname, mail=mail, nickname=body.nickname, role=role, status=1, version=1, is_deleted=0)
    set_user_password(u, body.password)
    db.add(u)
    try:
        await db.flush()
    except IntegrityError:
        await db.rollback()
        raise _err(409, "IDENTITY_CONFLICT", "用户名或邮箱已被使用") from None
    with system_cross_tenant_scope(scope_reason):
        t, root = await ensure_default_tenant(db)
        await ensure_builtin_roles(db)
        await enroll_tenant_member(db, tenant_id=t.id, user_id=u.id, primary_org_unit_id=root.id, role_codes=role_codes)
        audit(db, action, actor_id=actor_id if actor_id is not None else u.id, target_id=u.id, tenant_id=t.id)
        await _commit_user(db)
    await db.refresh(u)
    return UserOut.model_validate(u)


async def bootstrap_first_admin(db: AsyncSession, body: SetupAdminIn) -> UserOut:
    if db.bind is not None and db.bind.dialect.name == "postgresql":
        await db.execute(text("SELECT pg_advisory_xact_lock(hashtext(:lock_key))"), {"lock_key": _BOOTSTRAP_LOCK})
    if await _admin_cnt(db) > 0:
        raise _err(409, "ADMIN_ALREADY_INITIALIZED", "系统已完成管理员初始化，请直接登录或联系管理员创建账号")
    return await _create_and_enroll(db, body, role=UserRole.ADMIN, actor_id=None, action="user.bootstrap_admin", scope_reason="auth_bootstrap_admin")


async def create_managed_user(db: AsyncSession, *, actor: Admin, body: UserCreateIn) -> UserOut:
    return await _create_and_enroll(db, body, role=body.role, actor_id=actor.id, action="user.created", scope_reason="auth_create_managed_user")


async def list_managed_users(
    db: AsyncSession, *, page: int = 1, page_size: int = 20, q: str | None = None, role: UserRole | None = None, status: int | None = None
) -> UserPage:
    conds = [Admin.is_deleted == 0]
    if q and q.strip():
        pat = f"%{q.strip().lower()}%"
        conds.append(or_(func.lower(Admin.username).like(pat), func.lower(Admin.nickname).like(pat), func.lower(Admin.mail).like(pat)))
    conds.extend(c for c in (Admin.role == role if role is not None else None, Admin.status == status if status is not None else None) if c is not None)
    total = int(await db.scalar(select(func.count()).select_from(Admin).where(*conds)) or 0)
    users = (await db.scalars(select(Admin).where(*conds).order_by(Admin.id).offset((page - 1) * page_size).limit(page_size))).all()
    return UserPage(items=[UserOut.model_validate(u) for u in users], total=total, page=page, page_size=page_size)


async def get_managed_user(db: AsyncSession, user_id: int) -> UserOut:
    return UserOut.model_validate(await _get_user(db, user_id))


async def update_managed_user(db: AsyncSession, *, user_id: int, actor: Admin, body: UserUpdateIn, expected_version: int) -> UserOut:
    u = await _get_user(db, user_id, exp_ver=expected_version)
    await _apply_profile(db, u, body)
    fs = body.model_fields_set
    if "role" in fs or "status" in fs:
        nr, ns = (body.role if "role" in fs else u.role), (body.status if "status" in fs else u.status)
        if nr is None or ns is None:
            raise _err(422, "VALIDATION_ERROR", "角色和状态不能为空")
        if u.role == UserRole.ADMIN and u.status == 1 and (nr != UserRole.ADMIN or ns != 1) and await _admin_cnt(db) <= 1:
            raise _err(409, "LAST_ADMIN_PROTECTED", "不能停用或降级最后一位管理员")
        if nr != u.role or ns != u.status:
            u.role, u.status = nr, ns
            await _revoke_all(db, u)
    u.version += 1
    audit(db, "user.updated", actor_id=actor.id, target_id=u.id)
    await _commit_user(db)
    await db.refresh(u)
    return UserOut.model_validate(u)


async def delete_managed_user(db: AsyncSession, *, user_id: int, actor: Admin, expected_version: int) -> None:
    u = await _get_user(db, user_id, exp_ver=expected_version)
    if u.id == actor.id:
        raise _err(409, "SELF_DELETE_FORBIDDEN", "不能删除当前登录管理员自身")
    if u.role == UserRole.ADMIN and u.status == 1 and await _admin_cnt(db) <= 1:
        raise _err(409, "LAST_ADMIN_PROTECTED", "不能删除最后一位管理员")
    u.is_deleted, u.status, u.version, u.username, u.mail = u.id, 0, u.version + 1, f"deleted_{u.id}_{uuid4().hex[:8]}", None
    await _revoke_and_commit(db, u, actor.id, "user.deleted")


async def reset_managed_user_password(db: AsyncSession, *, user_id: int, actor: Admin, new_password: str) -> None:
    await _revoke_and_commit(db, await _get_user(db, user_id), actor.id, "auth.password_reset", new_password=new_password)


async def force_revoke_user_sessions(db: AsyncSession, *, user_id: int, actor: Admin) -> None:
    await _revoke_and_commit(db, await _get_user(db, user_id), actor.id, "auth.sessions_revoked")


async def list_audit_events(
    db: AsyncSession,
    *,
    cursor: str | None = None,
    limit: int = 50,
    tenant_id: int | None = None,
    action: str | None = None,
    actor_id: int | None = None,
    target_id: int | None = None,
    since: datetime | None = None,
    until: datetime | None = None,
) -> AuditEventPageOut:
    conds = [
        col == v
        for v, col in ((tenant_id, AuditEvent.tenant_id), (action, AuditEvent.action), (actor_id, AuditEvent.actor_id), (target_id, AuditEvent.target_id))
        if v is not None and v != ""
    ]
    if cursor is not None:
        if not cursor.isdecimal():
            raise _err(400, "INVALID_CURSOR", "游标格式无效")
        conds.append(AuditEvent.id < int(cursor))
    if since is not None:
        conds.append(AuditEvent.create_time >= since)
    if until is not None:
        conds.append(AuditEvent.create_time <= until)
    rows = list((await db.scalars(select(AuditEvent).where(*conds).order_by(AuditEvent.id.desc()).limit(limit + 1))).all())
    more, items = len(rows) > limit, rows[:limit]
    return AuditEventPageOut(items=[AuditOut.model_validate(i) for i in items], next_cursor=str(items[-1].id) if more and items else None, has_more=more)


@dataclass(frozen=True, slots=True)
class PrincipalVerificationResult:
    principal: ExecutionPrincipal
    active: bool
    inactive_reason: str | None = None
    inactive_message: str = ""


async def _live_member_active(db: AsyncSession, tid: int, uid: int) -> bool:
    cache = session_read_cache(db)
    cache_key = ("live_member_active", tid, uid)
    if (cached := cache.get(cache_key)) is not None:
        return bool(cached)
    m = await db.scalar(select(_TM).where(_TM.tenant_id == tid, _TM.user_id == uid, _TM.is_deleted == 0).execution_options(populate_existing=True))
    if m is not None:
        ok = m.status == 1 and m.member_status == TenantMemberStatus.ACTIVE.value
    else:
        ok = (await db.scalar(select(_TM.id).where(_TM.tenant_id == tid).limit(1).execution_options(populate_existing=True))) is None
    cache[cache_key] = ok
    return ok


async def resolve_run_execution_principal(
    db: AsyncSession,
    run: AgentRun,
    *,
    delegation_chain: tuple[str, ...] | None = None,
    publisher_user_id: int | None = None,
    delegator_user_id: int | None = None,
    live: bool = False,
) -> PrincipalVerificationResult:
    p = build_execution_principal_from_run(run, delegation_chain=delegation_chain, publisher_user_id=publisher_user_id, delegator_user_id=delegator_user_id)
    if run.automation_id is not None:
        reason = "automation_owner_inactive"
    else:
        reason = "space_delegator_inactive" if run.space_id is not None and run.credential_actor_id is not None else "principal_inactive"
    if live:
        cache = session_read_cache(db)
        admin_key = ("live_admin", int(p.effective_principal_id))
        if admin_key in cache:
            eu = cache[admin_key]
        else:
            with system_cross_tenant_scope("live_principal_status_check"):
                eu = await db.scalar(select(Admin).where(Admin.id == int(p.effective_principal_id)).execution_options(populate_existing=True))
            cache[admin_key] = eu
    else:
        eu = await db.get(Admin, p.effective_principal_id)
    if eu is None or eu.is_deleted != 0 or eu.status != 1:
        return PrincipalVerificationResult(principal=p, active=False, inactive_reason=reason, inactive_message="执行主体账号已停用或不存在")
    if live:
        with tenant_scope(int(p.tenant_id)) if get_tenant_scope().mode == TenantScopeMode.UNSET else nullcontext():
            ok = await _live_member_active(db, int(p.tenant_id), int(p.effective_principal_id))
    else:
        ok = await is_active_tenant_member(db, p.tenant_id, p.effective_principal_id) or not await has_tenant_membership_records(db, p.tenant_id)
    if not ok:
        return PrincipalVerificationResult(principal=p, active=False, inactive_reason=reason, inactive_message="执行主体在当前租户中未激活或已停用")
    return PrincipalVerificationResult(principal=p, active=True)


async def resolve_platform_admin_actor(db: AsyncSession, *, session_id: str = "ops") -> RequestActorContext:
    with system_cross_tenant_scope("resolve_platform_admin_actor"):
        row = (
            await db.execute(
                select(Admin, Tenant.id)
                .join(TenantMember, TenantMember.user_id == Admin.id)
                .join(Tenant, Tenant.id == TenantMember.tenant_id)
                .where(
                    Admin.role == UserRole.ADMIN,
                    Admin.is_deleted == 0,
                    Admin.status == 1,
                    TenantMember.member_status == TenantMemberStatus.ACTIVE.value,
                    TenantMember.is_deleted == 0,
                    Tenant.is_deleted == 0,
                    Tenant.status == 1,
                )
                .order_by(Admin.id.asc(), Tenant.id.asc())
                .limit(1)
            )
        ).first()
    if row is None:
        raise CustomException(status_code=409, custom_code=10005, detail="尚未初始化有效平台管理员，请先执行 create-admin")
    admin, tid = row
    with tenant_scope(int(tid)):
        return await build_actor_context(db, admin, int(tid), session_id)
