# -*- coding: utf-8 -*-
"""身份认证、用户目录、账号管理与平台审计接口契约。"""

from typing import Any, Literal

from pydantic import BaseModel, ConfigDict, EmailStr, Field

from app.core.enums.common import UserRole
from app.core.http import UtcDatetime


class SetupStatusOut(BaseModel):
    needs_setup: bool = Field(description="系统是否尚未初始化有效管理员账号", examples=[True])


class SetupAdminIn(BaseModel):
    model_config = ConfigDict(extra="forbid")

    username: str = Field(pattern=r"^[a-zA-Z][a-zA-Z0-9_]{2,63}$", description="管理员用户名", examples=["admin"])
    password: str = Field(description="管理员初始密码", examples=["ExamplePassword123!"])
    mail: EmailStr | None = Field(default=None, description="管理员邮箱地址", examples=["admin@example.com"])
    nickname: str | None = Field(default=None, max_length=128, description="管理员昵称", examples=["系统管理员"])


class LoginIn(BaseModel):
    model_config = ConfigDict(extra="forbid")

    identifier: str = Field(min_length=3, max_length=256, description="用户名或邮箱", examples=["admin@example.com"])
    password: str = Field(description="登录密码", examples=["ExamplePassword123!"])


class RefreshIn(BaseModel):
    model_config = ConfigDict(extra="forbid")

    refresh_token: str = Field(min_length=1, description="用于换取新令牌的刷新令牌", examples=["sid.secret"])


class PasswordChangeIn(BaseModel):
    model_config = ConfigDict(extra="forbid")

    current_password: str = Field(description="当前密码", examples=["ExamplePassword123!"])
    new_password: str = Field(description="新密码", examples=["NewExamplePassword456!"])


class PasswordResetIn(BaseModel):
    model_config = ConfigDict(extra="forbid")

    new_password: str = Field(description="重置后的新密码", examples=["NewExamplePassword456!"])


class UserOut(BaseModel):
    model_config = ConfigDict(from_attributes=True, populate_by_name=True)

    id: int = Field(description="用户 ID", examples=[1])
    username: str | None = Field(description="用户名", examples=["alice_01"])
    mail: str | None = Field(description="邮箱地址", examples=["alice@example.com"])
    nickname: str | None = Field(description="昵称", examples=["Alice"])
    role: UserRole = Field(description="用户角色", examples=["user"])
    status: int | None = Field(description="状态：1 启用，0 停用", examples=[1])
    version: int = Field(default=1, description="并发乐观锁版本号", examples=[1])
    last_login_at: UtcDatetime | None = Field(default=None, description="最近登录时间（UTC）", examples=["2026-10-22T02:00:00Z"])
    created_at: UtcDatetime = Field(validation_alias="create_time", description="创建时间（UTC）", examples=["2026-10-21T08:46:46Z"])


class BrowserSessionOut(BaseModel):
    access_token: str = Field(description="短期访问令牌", examples=["eyJhbGciOi...access"])
    session_id: str = Field(description="浏览器登录会话 ID", examples=["550e8400-e29b-41d4-a716-446655440000"])
    tenant_id: int = Field(default=1, description="当前会话活动租户 ID", examples=[1])
    token_type: str = Field(default="bearer", description="令牌类型", examples=["bearer"])
    expires_in: int = Field(description="访问令牌有效期（秒）", examples=[900])
    user: UserOut | None = Field(default=None, description="登录响应附带的当前用户信息", examples=[None])


class TokenOut(BaseModel):
    access_token: str = Field(description="访问令牌", examples=["eyJhbGciOi...access"])
    refresh_token: str = Field(description="刷新令牌", examples=["sid.secret"])
    tenant_id: int = Field(default=1, description="当前会话活动租户 ID", examples=[1])
    token_type: str = Field(default="bearer", description="令牌类型", examples=["bearer"])
    expires_in: int = Field(description="访问令牌有效期（秒）", examples=[604800])


class UserCreateIn(BaseModel):
    model_config = ConfigDict(extra="forbid")

    username: str = Field(pattern=r"^[a-zA-Z][a-zA-Z0-9_]{2,63}$", description="用户名", examples=["alice_01"])
    mail: EmailStr | None = Field(default=None, description="邮箱地址", examples=["alice@example.com"])
    password: str = Field(description="初始密码", examples=["ExamplePassword123!"])
    nickname: str | None = Field(default=None, max_length=128, description="昵称", examples=["Alice"])
    role: UserRole = Field(default=UserRole.USER, description="用户角色", examples=["user"])


class UserUpdateIn(BaseModel):
    model_config = ConfigDict(extra="forbid")

    nickname: str | None = Field(default=None, max_length=128, description="昵称", examples=["Alice"])
    mail: EmailStr | None = Field(default=None, description="邮箱地址", examples=["alice@example.com"])
    status: Literal[0, 1] | None = Field(default=None, description="状态：1 启用，0 停用", examples=[1])
    role: UserRole | None = Field(default=None, description="用户角色", examples=["user"])


class ProfileUpdateIn(BaseModel):
    model_config = ConfigDict(extra="forbid")

    nickname: str | None = Field(default=None, max_length=128, description="昵称", examples=["Alice"])
    mail: EmailStr | None = Field(default=None, description="邮箱地址", examples=["alice@example.com"])


class UserDirectoryItemOut(BaseModel):
    id: int = Field(description="用户 ID", examples=[2])
    username: str = Field(description="用户名", examples=["bob_01"])
    nickname: str | None = Field(default=None, description="昵称", examples=["Bob"])


class UserPage(BaseModel):
    items: list[UserOut] = Field(description="当前页的用户列表", examples=[[]])
    total: int = Field(ge=0, description="用户总数", examples=[36])
    page: int = Field(ge=1, description="当前页码", examples=[1])
    page_size: int = Field(ge=1, description="每页数量", examples=[20])


class AuditOut(BaseModel):
    model_config = ConfigDict(from_attributes=True, populate_by_name=True)

    id: int = Field(description="审计事件 ID", examples=[1])
    tenant_id: int | None = Field(default=None, description="关联租户 ID", examples=[1])
    actor_id: int | None = Field(description="操作人 ID", examples=[1])
    target_id: int | None = Field(description="操作对象 ID", examples=[2])
    action: str = Field(description="操作类型", examples=["auth.password_changed"])
    resource_type: str | None = Field(default=None, description="操作资源类型", examples=["tenant"])
    resource_id: str | None = Field(default=None, description="操作资源 ID", examples=["1"])
    details: dict[str, Any] | None = Field(default=None, description="脱敏后的结构化审计扩展信息", examples=[{"field": "name"}])
    created_at: UtcDatetime = Field(validation_alias="create_time", description="事件发生时间（UTC）", examples=["2026-10-22T02:00:00Z"])


class AuditEventPageOut(BaseModel):
    items: list[AuditOut] = Field(description="当前页审计事件列表", examples=[[]])
    next_cursor: str | None = Field(default=None, description="下一页游标（最后一条事件 ID）", examples=["100", None])
    has_more: bool = Field(default=False, description="是否存在更多审计记录", examples=[False])
