# -*- coding: utf-8 -*-
"""身份认证、浏览器会话、用户目录、账号生命周期与全局审计领域服务。"""

from datetime import datetime, timedelta
import hashlib
from hmac import compare_digest
from uuid import uuid4

from sqlalchemy import func, or_, select, text, update
from sqlalchemy.dialects.postgresql import insert as postgres_insert
from sqlalchemy.dialects.sqlite import insert as sqlite_insert
from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.custom_exception import CustomException
from app.core.enums.common import UserRole
from app.core.password import hash_password, verify_password
from app.core.security import (
    ACCESS_TOKEN_SECONDS,
    BROWSER_ACCESS_TOKEN_SECONDS,
    REFRESH_DAYS,
    make_access_token,
    new_refresh_token,
    unauthorized,
    utc_now,
    validate_password,
)
from app.models.auth import Admin, AuditEvent, AuthAttempt, AuthSession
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


def audit(db: AsyncSession, action: str, actor_id: int | None = None, target_id: int | None = None, subject: str | None = None) -> None:
    """在当前事务中记录不包含明文凭据的审计事件。"""
    db.add(
        AuditEvent(
            action=action,
            actor_id=actor_id,
            target_id=target_id,
            subject_hash=hashlib.sha256(subject.encode()).hexdigest() if subject else None,
        ),
    )


async def find_login_user(db: AsyncSession, identifier: str) -> Admin | None:
    """按用户名或邮箱查找未删除用户。"""
    value = identifier.strip().lower()
    return (
        await db.scalars(
            select(Admin).where(or_(func.lower(Admin.username) == value, func.lower(Admin.mail) == value), Admin.is_deleted == 0)
        )
    ).first()


async def ensure_unique_identity(db: AsyncSession, *, username: str | None = None, mail: str | None = None, exclude_id: int | None = None) -> None:
    """检查用户名和邮箱未被其他有效用户使用。"""
    values = [value.lower() for value in (username, mail) if value]
    for value in values:
        query = select(Admin.id).where(or_(func.lower(Admin.username) == value, func.lower(Admin.mail) == value), Admin.is_deleted == 0)
        if exclude_id is not None:
            query = query.where(Admin.id != exclude_id)
        if (await db.scalar(query)) is not None:
            raise CustomException(status_code=409, error_code="IDENTITY_CONFLICT", detail="用户名或邮箱已被使用")


async def check_login_limit(db: AsyncSession, identifier: str, client_ip: str) -> None:
    """检查账号及来源地址是否处于登录限制期。"""
    now = utc_now()
    for key in (f"account:{identifier.lower()}", f"ip:{client_ip}"):
        attempt = await db.get(AuthAttempt, hashlib.sha256(key.encode()).hexdigest())
        if attempt and attempt.locked_until and attempt.locked_until > now:
            raise CustomException(status_code=429, error_code="RATE_LIMITED", detail="登录尝试过多，请稍后重试")


async def record_login_failure(db: AsyncSession, identifier: str, client_ip: str) -> None:
    """累计账号及来源地址的登录失败次数并记录审计事件。"""
    now = utc_now()
    table = AuthAttempt.__table__
    for key in (f"account:{identifier.lower()}", f"ip:{client_ip}"):
        attempt_id = hashlib.sha256(key.encode()).hexdigest()
        values = {
            "id": attempt_id,
            "failures": 0,
            "window_started_at": now,
        }
        dialect = db.bind.dialect.name
        if dialect == "postgresql":
            statement = postgres_insert(table).values(**values).on_conflict_do_nothing(index_elements=[table.c.id])
        else:
            statement = sqlite_insert(table).values(**values).on_conflict_do_nothing(index_elements=[table.c.id])
        await db.execute(statement)
        attempt = await db.get(AuthAttempt, attempt_id, with_for_update=True, populate_existing=True)
        if now - attempt.window_started_at >= timedelta(minutes=15):
            attempt.failures = 0
            attempt.window_started_at = now
            attempt.locked_until = None
        attempt.failures += 1
        if attempt.failures >= 5:
            attempt.locked_until = now + timedelta(minutes=15)
    audit(db, "auth.login_failed", subject=identifier.lower())
    await db.commit()


async def clear_login_limit(db: AsyncSession, identifier: str, client_ip: str) -> None:
    """登录成功后清除账号及来源地址的失败计数。"""
    ids = [hashlib.sha256(key.encode()).hexdigest() for key in (f"account:{identifier.lower()}", f"ip:{client_ip}")]
    await db.execute(update(AuthAttempt).where(AuthAttempt.id.in_(ids)).values(failures=0, locked_until=None))


async def create_session(db: AsyncSession, admin: Admin) -> tuple[AuthSession, str]:
    """在当前事务中创建会话并返回一次性可见的刷新令牌。"""
    token, token_hash = new_refresh_token()
    session = AuthSession(id=str(uuid4()), admin_id=admin.id, refresh_hash=token_hash, expires_at=utc_now() + timedelta(days=REFRESH_DAYS))
    db.add(session)
    return session, f"{session.id}.{token}"


async def revoke_sessions(db: AsyncSession, admin: Admin) -> None:
    """递增令牌版本并撤销用户的所有活动会话。"""
    admin.token_version += 1
    await db.execute(update(AuthSession).where(AuthSession.admin_id == admin.id, AuthSession.revoked_at.is_(None)).values(revoked_at=utc_now()))


def set_user_password(admin: Admin, password: str) -> None:
    """校验原始密码并保存其哈希值。"""
    validate_password(password)
    admin.password = hash_password(password)


def check_user_password(admin: Admin | None, password: str) -> bool:
    """核对用户密码；无用户或无效哈希均返回失败。"""
    if not admin or len(password.encode()) > 72:
        return False
    try:
        return verify_password(password, admin.password)
    except (TypeError, ValueError):
        return False


async def verify_browser_cookie(db: AsyncSession, cookie_value: str) -> AuthSession | None:
    """复核浏览器 HttpOnly Cookie 对应的有效会话。"""
    session_id, sep, secret = (cookie_value or "").partition(".")
    if not sep or not session_id or len(session_id) != 36 or not secret:
        return None
    session = await db.get(AuthSession, session_id)
    if session is None or session.revoked_at is not None or session.expires_at <= utc_now():
        return None
    digest = hashlib.sha256(secret.encode()).hexdigest()
    return session if compare_digest(session.refresh_hash, digest) else None


async def _authenticate_credentials(db: AsyncSession, identifier: str, password: str, client_ip: str) -> Admin:
    normalized = identifier.strip().lower()
    await check_login_limit(db, normalized, client_ip)
    user = await find_login_user(db, normalized)
    if not user or user.status != 1 or not check_user_password(user, password):
        await record_login_failure(db, normalized, client_ip)
        raise CustomException(status_code=401, error_code="INVALID_CREDENTIALS", detail="用户名或密码错误")
    await clear_login_limit(db, normalized, client_ip)
    user.last_login_at = utc_now()
    return user


async def login_browser_session(
    db: AsyncSession,
    *,
    identifier: str,
    password: str,
    client_ip: str,
    prior_cookie: str = "",
) -> tuple[BrowserSessionOut, str]:
    """创建浏览器会话，撤销旧 Cookie 会话并返回短期访问令牌与 refresh cookie 原文。"""
    user = await _authenticate_credentials(db, identifier, password, client_ip)
    if prior_cookie and (prior := await verify_browser_cookie(db, prior_cookie)) is not None:
        prior.revoked_at = utc_now()
    session, refresh_token = await create_session(db, user)
    audit(db, "auth.login", actor_id=user.id, target_id=user.id)
    await db.commit()
    await db.refresh(user)
    payload = BrowserSessionOut(
        access_token=make_access_token(user, session.id, expires_in=BROWSER_ACCESS_TOKEN_SECONDS),
        session_id=session.id,
        expires_in=BROWSER_ACCESS_TOKEN_SECONDS,
        user=UserOut.model_validate(user),
    )
    return payload, refresh_token


async def refresh_browser_session(db: AsyncSession, cookie_value: str) -> BrowserSessionOut:
    """使用浏览器会话 Cookie 签发新的短期访问令牌（支持多标签页并发）。"""
    session = await verify_browser_cookie(db, cookie_value)
    if session is None:
        raise unauthorized()
    user = await db.get(Admin, session.admin_id)
    if user is None or user.status != 1 or user.is_deleted != 0:
        raise unauthorized()
    return BrowserSessionOut(
        access_token=make_access_token(user, session.id, expires_in=BROWSER_ACCESS_TOKEN_SECONDS),
        session_id=session.id,
        expires_in=BROWSER_ACCESS_TOKEN_SECONDS,
    )


async def logout_browser_session(db: AsyncSession, cookie_value: str) -> None:
    """撤销浏览器 Cookie 对应的当前会话。"""
    session = await verify_browser_cookie(db, cookie_value)
    if session is not None:
        session.revoked_at = utc_now()
        audit(db, "auth.logout", actor_id=session.admin_id, target_id=session.admin_id)
        await db.commit()


async def login_token_pair(
    db: AsyncSession,
    *,
    identifier: str,
    password: str,
    client_ip: str,
) -> TokenOut:
    """为 API / CLI 签发访问令牌与刷新令牌对。"""
    user = await _authenticate_credentials(db, identifier, password, client_ip)
    session, refresh_token = await create_session(db, user)
    audit(db, "auth.login", actor_id=user.id, target_id=user.id)
    await db.commit()
    return TokenOut(
        access_token=make_access_token(user, session.id, expires_in=ACCESS_TOKEN_SECONDS),
        refresh_token=refresh_token,
        expires_in=ACCESS_TOKEN_SECONDS,
    )


async def rotate_refresh_token(db: AsyncSession, raw_refresh_token: str) -> TokenOut:
    """原子轮换刷新令牌并签发新的访问令牌。"""
    session_id, sep, secret = raw_refresh_token.partition(".")
    if not sep or not session_id or not secret:
        raise unauthorized()
    session = await db.get(AuthSession, session_id)
    if not session or session.revoked_at or session.expires_at <= utc_now():
        raise unauthorized()
    user = await db.get(Admin, session.admin_id)
    if not user or user.status != 1 or user.is_deleted != 0:
        raise unauthorized()
    presented_hash = hashlib.sha256(secret.encode()).hexdigest()
    new_secret, new_hash = new_refresh_token()
    result = await db.execute(
        update(AuthSession)
        .where(
            AuthSession.id == session_id,
            AuthSession.refresh_hash == presented_hash,
            AuthSession.revoked_at.is_(None),
            AuthSession.expires_at > utc_now(),
        )
        .values(refresh_hash=new_hash),
    )
    if result.rowcount != 1:
        await db.rollback()
        raise unauthorized()
    audit(db, "auth.refresh", actor_id=user.id, target_id=user.id)
    await db.commit()
    return TokenOut(
        access_token=make_access_token(user, session_id, expires_in=ACCESS_TOKEN_SECONDS),
        refresh_token=f"{session_id}.{new_secret}",
        expires_in=ACCESS_TOKEN_SECONDS,
    )


async def revoke_current_session(db: AsyncSession, *, user_id: int, session_id: str) -> None:
    """撤销当前访问令牌所属会话。"""
    await db.execute(
        update(AuthSession).where(AuthSession.id == session_id, AuthSession.admin_id == user_id).values(revoked_at=utc_now())
    )
    audit(db, "auth.logout", actor_id=user_id, target_id=user_id)
    await db.commit()


async def get_user_or_404(db: AsyncSession, user_id: int) -> Admin:
    user = await db.get(Admin, user_id)
    if user is None or user.is_deleted != 0:
        raise CustomException(status_code=404, error_code="NOT_FOUND", detail="用户不存在")
    return user


async def _commit_user_or_conflict(db: AsyncSession) -> None:
    try:
        await db.commit()
    except IntegrityError:
        await db.rollback()
        raise CustomException(status_code=409, error_code="IDENTITY_CONFLICT", detail="用户名或邮箱已被使用") from None


async def update_my_profile(
    db: AsyncSession,
    user: Admin,
    body: ProfileUpdateIn,
    *,
    expected_version: int,
) -> UserOut:
    if user.version != expected_version:
        raise CustomException(status_code=412, error_code="ETAG_MISMATCH", detail="用户资料版本已变化，请刷新后重试")
    fields = body.model_fields_set
    if "mail" in fields:
        mail = str(body.mail).lower() if body.mail else None
        await ensure_unique_identity(db, mail=mail, exclude_id=user.id)
        user.mail = mail
    if "nickname" in fields:
        user.nickname = body.nickname
    user.version += 1
    audit(db, "user.profile_updated", actor_id=user.id, target_id=user.id)
    await _commit_user_or_conflict(db)
    await db.refresh(user)
    return UserOut.model_validate(user)


async def change_my_password(db: AsyncSession, user: Admin, *, current_password: str, new_password: str) -> None:
    if not check_user_password(user, current_password):
        raise CustomException(status_code=400, error_code="INVALID_PASSWORD", detail="当前密码错误")
    set_user_password(user, new_password)
    user.version += 1
    await revoke_sessions(db, user)
    audit(db, "auth.password_changed", actor_id=user.id, target_id=user.id)
    await db.commit()


async def search_user_directory(db: AsyncSession, *, actor_id: int, query: str, limit: int = 20) -> list[UserDirectoryItemOut]:
    """协作与共享选人目录检索（排除当前用户与已停用账号）。"""
    term = query.strip().lower()
    if len(term) < 2:
        return []
    pattern = f"%{term}%"
    rows = (
        await db.scalars(
            select(Admin)
            .where(
                Admin.id != actor_id,
                Admin.is_deleted == 0,
                Admin.status == 1,
                or_(func.lower(Admin.username).like(pattern), func.lower(Admin.nickname).like(pattern)),
            )
            .order_by(Admin.username.asc(), Admin.id.asc())
            .limit(limit)
        )
    ).all()
    return [
        UserDirectoryItemOut(id=item.id, username=item.username or f"user-{item.id}", nickname=item.nickname)
        for item in rows
    ]


_BOOTSTRAP_ADMIN_LOCK_KEY = "y_point:auth:bootstrap_first_admin"


async def get_setup_status(db: AsyncSession) -> SetupStatusOut:
    """检查系统是否尚未存在任何有效管理员账号。"""
    active_admins = await db.scalar(
        select(func.count()).select_from(Admin).where(Admin.role == UserRole.ADMIN, Admin.status == 1, Admin.is_deleted == 0),
    )
    return SetupStatusOut(needs_setup=int(active_admins or 0) == 0)


async def bootstrap_first_admin(db: AsyncSession, body: SetupAdminIn) -> UserOut:
    """仅在系统尚无有效管理员时创建首位管理员。

    并发边界：在 PostgreSQL 下通过事务级 advisory lock 串行化多实例并发初始化，
    避免两个并发请求同时观测到 0 位管理员并重复创建；SQLite 依赖单写事务语义。
    """
    if db.bind is not None and db.bind.dialect.name == "postgresql":
        await db.execute(text("SELECT pg_advisory_xact_lock(hashtext(:lock_key))"), {"lock_key": _BOOTSTRAP_ADMIN_LOCK_KEY})
    active_admins = await db.scalar(
        select(func.count()).select_from(Admin).where(Admin.role == UserRole.ADMIN, Admin.status == 1, Admin.is_deleted == 0),
    )
    if int(active_admins or 0) > 0:
        raise CustomException(
            status_code=409,
            error_code="ADMIN_ALREADY_INITIALIZED",
            detail="系统已完成管理员初始化，请直接登录或联系管理员创建账号",
        )
    username = body.username.lower()
    mail = str(body.mail).lower() if body.mail else None
    await ensure_unique_identity(db, username=username, mail=mail)
    admin = Admin(
        username=username,
        mail=mail,
        nickname=body.nickname,
        role=UserRole.ADMIN,
        status=1,
        version=1,
        is_deleted=0,
    )
    set_user_password(admin, body.password)
    db.add(admin)
    try:
        await db.flush()
    except IntegrityError:
        await db.rollback()
        raise CustomException(status_code=409, error_code="IDENTITY_CONFLICT", detail="用户名或邮箱已被使用") from None
    audit(db, "user.bootstrap_admin", actor_id=admin.id, target_id=admin.id)
    await _commit_user_or_conflict(db)
    await db.refresh(admin)
    return UserOut.model_validate(admin)


async def create_managed_user(db: AsyncSession, *, actor: Admin, body: UserCreateIn) -> UserOut:
    username = body.username.lower()
    mail = str(body.mail).lower() if body.mail else None
    await ensure_unique_identity(db, username=username, mail=mail)
    user = Admin(
        username=username,
        mail=mail,
        nickname=body.nickname,
        role=body.role,
        status=1,
        version=1,
        is_deleted=0,
    )
    set_user_password(user, body.password)
    db.add(user)
    try:
        await db.flush()
    except IntegrityError:
        await db.rollback()
        raise CustomException(status_code=409, error_code="IDENTITY_CONFLICT", detail="用户名或邮箱已被使用") from None
    audit(db, "user.created", actor_id=actor.id, target_id=user.id)
    await _commit_user_or_conflict(db)
    await db.refresh(user)
    return UserOut.model_validate(user)


async def list_managed_users(
    db: AsyncSession,
    *,
    page: int = 1,
    page_size: int = 20,
    q: str | None = None,
    role: UserRole | None = None,
    status: int | None = None,
) -> UserPage:
    conditions = [Admin.is_deleted == 0]
    if q and q.strip():
        pattern = f"%{q.strip().lower()}%"
        conditions.append(
            or_(
                func.lower(Admin.username).like(pattern),
                func.lower(Admin.nickname).like(pattern),
                func.lower(Admin.mail).like(pattern),
            )
        )
    if role is not None:
        conditions.append(Admin.role == role)
    if status is not None:
        conditions.append(Admin.status == status)
    total = await db.scalar(select(func.count()).select_from(Admin).where(*conditions))
    users = (
        await db.scalars(
            select(Admin).where(*conditions).order_by(Admin.id).offset((page - 1) * page_size).limit(page_size)
        )
    ).all()
    return UserPage(
        items=[UserOut.model_validate(user) for user in users],
        total=int(total or 0),
        page=page,
        page_size=page_size,
    )


async def get_managed_user(db: AsyncSession, user_id: int) -> UserOut:
    user = await get_user_or_404(db, user_id)
    return UserOut.model_validate(user)


async def update_managed_user(
    db: AsyncSession,
    *,
    user_id: int,
    actor: Admin,
    body: UserUpdateIn,
    expected_version: int,
) -> UserOut:
    user = await get_user_or_404(db, user_id)
    if user.version != expected_version:
        raise CustomException(status_code=412, error_code="ETAG_MISMATCH", detail="用户版本已变化，请刷新后重试")
    fields = body.model_fields_set
    if "mail" in fields:
        mail = str(body.mail).lower() if body.mail else None
        await ensure_unique_identity(db, mail=mail, exclude_id=user.id)
        user.mail = mail
    if "nickname" in fields:
        user.nickname = body.nickname
    if "role" in fields or "status" in fields:
        new_role = body.role if "role" in fields else user.role
        new_status = body.status if "status" in fields else user.status
        if new_role is None or new_status is None:
            raise CustomException(status_code=422, error_code="VALIDATION_ERROR", detail="角色和状态不能为空")
        if user.role == UserRole.ADMIN and user.status == 1 and (new_role != UserRole.ADMIN or new_status != 1):
            active_admins = await db.scalar(
                select(func.count()).select_from(Admin).where(Admin.role == UserRole.ADMIN, Admin.status == 1, Admin.is_deleted == 0),
            )
            if (active_admins or 0) <= 1:
                raise CustomException(status_code=409, error_code="LAST_ADMIN_PROTECTED", detail="不能停用或降级最后一位管理员")
        if new_role != user.role or new_status != user.status:
            user.role = new_role
            user.status = new_status
            await revoke_sessions(db, user)
    user.version += 1
    audit(db, "user.updated", actor_id=actor.id, target_id=user.id)
    await _commit_user_or_conflict(db)
    await db.refresh(user)
    return UserOut.model_validate(user)


async def delete_managed_user(db: AsyncSession, *, user_id: int, actor: Admin, expected_version: int) -> None:
    user = await get_user_or_404(db, user_id)
    if user.version != expected_version:
        raise CustomException(status_code=412, error_code="ETAG_MISMATCH", detail="用户版本已变化，请刷新后重试")
    if user.id == actor.id:
        raise CustomException(status_code=409, error_code="SELF_DELETE_FORBIDDEN", detail="不能删除当前登录管理员自身")
    if user.role == UserRole.ADMIN and user.status == 1:
        active_admins = await db.scalar(
            select(func.count()).select_from(Admin).where(Admin.role == UserRole.ADMIN, Admin.status == 1, Admin.is_deleted == 0),
        )
        if (active_admins or 0) <= 1:
            raise CustomException(status_code=409, error_code="LAST_ADMIN_PROTECTED", detail="不能删除最后一位管理员")
    user.is_deleted = user.id
    user.status = 0
    user.version += 1
    user.username = f"deleted_{user.id}_{uuid4().hex[:8]}"
    user.mail = None
    await revoke_sessions(db, user)
    audit(db, "user.deleted", actor_id=actor.id, target_id=user.id)
    await db.commit()


async def reset_managed_user_password(db: AsyncSession, *, user_id: int, actor: Admin, new_password: str) -> None:
    user = await get_user_or_404(db, user_id)
    set_user_password(user, new_password)
    user.version += 1
    await revoke_sessions(db, user)
    audit(db, "auth.password_reset", actor_id=actor.id, target_id=user.id)
    await db.commit()


async def force_revoke_user_sessions(db: AsyncSession, *, user_id: int, actor: Admin) -> None:
    user = await get_user_or_404(db, user_id)
    await revoke_sessions(db, user)
    audit(db, "auth.sessions_revoked", actor_id=actor.id, target_id=user.id)
    await db.commit()


async def list_audit_events(
    db: AsyncSession,
    *,
    cursor: str | None = None,
    limit: int = 50,
    action: str | None = None,
    actor_id: int | None = None,
    target_id: int | None = None,
    since: datetime | None = None,
    until: datetime | None = None,
) -> AuditEventPageOut:
    query = select(AuditEvent)
    if cursor is not None:
        if not cursor.isdecimal():
            raise CustomException(status_code=400, error_code="INVALID_CURSOR", detail="游标格式无效")
        query = query.where(AuditEvent.id < int(cursor))
    if action:
        query = query.where(AuditEvent.action == action)
    if actor_id is not None:
        query = query.where(AuditEvent.actor_id == actor_id)
    if target_id is not None:
        query = query.where(AuditEvent.target_id == target_id)
    if since is not None:
        query = query.where(AuditEvent.create_time >= since)
    if until is not None:
        query = query.where(AuditEvent.create_time <= until)
    rows = list((await db.scalars(query.order_by(AuditEvent.id.desc()).limit(limit + 1))).all())
    has_more = len(rows) > limit
    page_items = rows[:limit]
    next_cursor = str(page_items[-1].id) if has_more and page_items else None
    return AuditEventPageOut(
        items=[AuditOut.model_validate(item) for item in page_items],
        next_cursor=next_cursor,
        has_more=has_more,
    )
