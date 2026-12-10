import hashlib
import secrets
from datetime import datetime, timedelta, timezone
from uuid import uuid4

import jwt
from fastapi import Depends, Request
from fastapi.security import HTTPAuthorizationCredentials, HTTPBearer
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.config import get_config
from app.core.custom_exception import CustomException
from app.core.enums.common import UserRole
from app.db.session import get_db_session
from app.models.auth import Admin, AuthSession


ACCESS_TOKEN_SECONDS = 7 * 24 * 60 * 60
BROWSER_ACCESS_TOKEN_SECONDS = 15 * 60
REFRESH_DAYS = 30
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
        raise CustomException(
            status_code=422,
            error_code="PASSWORD_POLICY_VIOLATION",
            detail="密码需为 12-72 位，且包含大小写字母和数字",
        )


def new_refresh_token() -> tuple[str, str]:
    token = secrets.token_urlsafe(48)
    return token, hashlib.sha256(token.encode()).hexdigest()


def make_access_token(user: Admin, session_id: str, *, expires_in: int = ACCESS_TOKEN_SECONDS) -> str:
    now = datetime.now(timezone.utc)
    return jwt.encode(
        {
            "sub": str(user.id),
            "sid": session_id,
            "ver": user.token_version,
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


async def _verified_user(
    request: Request,
    db: AsyncSession,
    user_id: int,
    session_id: str,
    token_version: int,
    expires_at: int,
) -> Admin:
    user = await db.get(Admin, user_id)
    auth_session = await db.get(AuthSession, session_id)
    if (
        user is None
        or user.status != 1
        or user.is_deleted != 0
        or user.token_version != token_version
        or auth_session is None
        or auth_session.admin_id != user_id
        or auth_session.revoked_at is not None
        or auth_session.expires_at <= utc_now()
    ):
        raise unauthorized()
    request.state.auth_session_id = session_id
    request.state.auth_token_version = token_version
    request.state.auth_token_expires_at = expires_at
    return user


async def get_current_user(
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
        user_id = int(payload["sub"])
        session_id = payload["sid"]
        if not isinstance(session_id, str) or not session_id:
            raise unauthorized()
    except (jwt.InvalidTokenError, ValueError, TypeError, KeyError):
        raise unauthorized() from None

    return await _verified_user(request, db, user_id, session_id, payload["ver"], payload["exp"])


async def require_admin_user(user: Admin = Depends(get_current_user)) -> Admin:
    if user.role != UserRole.ADMIN:
        raise CustomException(status_code=403, error_code="FORBIDDEN", detail="需要管理员权限")
    return user
