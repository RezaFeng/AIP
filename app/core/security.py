import hashlib
import secrets
from datetime import datetime, timedelta, timezone
from uuid import uuid4

import jwt
from fastapi import Depends, Request
from fastapi.security import HTTPAuthorizationCredentials, HTTPBearer
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.enums.common import UserRole
from app.core.config import get_config
from app.core.custom_exception import CustomException
from app.db.session import get_db_session
from app.models.auth import Admin
from app.models.auth import AuthSession


ACCESS_TOKEN_SECONDS = 7 * 24 * 60 * 60
BROWSER_ACCESS_TOKEN_SECONDS = 15 * 60
REFRESH_DAYS = 30
STREAM_TICKET_SECONDS = 5 * 60
STREAM_COOKIE_NAME = "yp_stream_ticket"
bearer_scheme = HTTPBearer(auto_error=False, scheme_name="BearerAuth")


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
        raise CustomException(status_code=400, custom_code=10005, detail="密码需为 12-72 位，且包含大小写字母和数字")


def new_refresh_token() -> tuple[str, str]:
    token = secrets.token_urlsafe(48)
    return token, hashlib.sha256(token.encode()).hexdigest()


def make_access_token(admin: Admin, session_id: str, *, expires_in: int = ACCESS_TOKEN_SECONDS) -> str:
    now = datetime.now(timezone.utc)
    return jwt.encode(
        {
            "sub": str(admin.id),
            "sid": session_id,
            "ver": admin.token_version,
            "type": "access",
            "iat": now,
            "exp": now + timedelta(seconds=expires_in),
            "jti": str(uuid4()),
        },
        get_config().SECRET_KEY,
        algorithm="HS256",
    )


def make_stream_ticket(admin: Admin, session_id: str, run_id: str) -> str:
    now = datetime.now(timezone.utc)
    return jwt.encode(
        {
            "sub": str(admin.id),
            "sid": session_id,
            "ver": admin.token_version,
            "type": "stream",
            "rid": run_id,
            "iat": now,
            "exp": now + timedelta(seconds=STREAM_TICKET_SECONDS),
            "jti": str(uuid4()),
        },
        get_config().SECRET_KEY,
        algorithm="HS256",
    )


def make_orchestration_stream_ticket(admin: Admin, session_id: str, thread_id: str) -> str:
    now = datetime.now(timezone.utc)
    return jwt.encode(
        {
            "sub": str(admin.id),
            "sid": session_id,
            "ver": admin.token_version,
            "type": "orchestration_stream",
            "tid": thread_id,
            "iat": now,
            "exp": now + timedelta(seconds=STREAM_TICKET_SECONDS),
            "jti": str(uuid4()),
        },
        get_config().SECRET_KEY,
        algorithm="HS256",
    )


def unauthorized() -> CustomException:
    return CustomException(status_code=401, custom_code=401, detail="未授权或令牌已失效")


async def get_current_admin(
    request: Request,
    credentials: HTTPAuthorizationCredentials | None = Depends(bearer_scheme),
    db: AsyncSession = Depends(get_db_session),
) -> Admin:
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
        admin_id = int(payload["sub"])
        session_id = payload["sid"]
        if not isinstance(session_id, str) or not session_id:
            raise unauthorized()
    except (jwt.InvalidTokenError, ValueError, TypeError, KeyError):
        raise unauthorized() from None

    return await _verified_admin(request, db, admin_id, session_id, payload["ver"], payload["exp"])


async def _verified_admin(request: Request, db: AsyncSession, admin_id: int, session_id: str, token_version: int, expires_at: int) -> Admin:
    admin = await db.get(Admin, admin_id)
    auth_session = await db.get(AuthSession, session_id)
    if (
        admin is None
        or admin.status != 1
        or admin.is_deleted != 0
        or admin.token_version != token_version
        or auth_session is None
        or auth_session.admin_id != admin_id
        or auth_session.revoked_at is not None
        or auth_session.expires_at <= utc_now()
    ):
        raise unauthorized()
    request.state.auth_session_id = session_id
    request.state.auth_token_version = token_version
    request.state.auth_token_expires_at = expires_at
    return admin


async def _verified_stream_cookie(
    request: Request,
    db: AsyncSession,
    *,
    expected_type: str,
    claim_key: str,
    expected_value: str,
) -> Admin:
    ticket = request.cookies.get(STREAM_COOKIE_NAME)
    if not ticket:
        raise unauthorized()
    try:
        payload = jwt.decode(
            ticket,
            get_config().SECRET_KEY,
            algorithms=["HS256"],
            options={
                "require": ["sub", "sid", "ver", "type", claim_key, "iat", "exp"],
            },
        )
        if payload["type"] != expected_type or payload[claim_key] != expected_value or type(payload["ver"]) is not int or (type(payload["exp"]) is not int):
            raise unauthorized()
        admin_id = int(payload["sub"])
        session_id = payload["sid"]
        if not isinstance(session_id, str) or not session_id:
            raise unauthorized()
    except (jwt.InvalidTokenError, ValueError, TypeError, KeyError):
        raise unauthorized() from None
    return await _verified_admin(request, db, admin_id, session_id, payload["ver"], payload["exp"])


async def get_stream_admin(
    request: Request,
    run_id: str,
    credentials: HTTPAuthorizationCredentials | None = Depends(bearer_scheme),
    db: AsyncSession = Depends(get_db_session),
) -> Admin:
    if credentials is not None:
        return await get_current_admin(request, credentials, db)
    return await _verified_stream_cookie(request, db, expected_type="stream", claim_key="rid", expected_value=run_id)


async def get_orchestration_stream_admin(
    request: Request,
    thread_id: str,
    credentials: HTTPAuthorizationCredentials | None = Depends(bearer_scheme),
    db: AsyncSession = Depends(get_db_session),
) -> Admin:
    if credentials is not None:
        return await get_current_admin(request, credentials, db)
    return await _verified_stream_cookie(request, db, expected_type="orchestration_stream", claim_key="tid", expected_value=thread_id)


async def require_admin(admin: Admin = Depends(get_current_admin)) -> Admin:
    if admin.role != UserRole.ADMIN:
        raise CustomException(status_code=403, custom_code=403, detail="需要管理员权限")
    return admin


check_admin_existence = get_current_admin
