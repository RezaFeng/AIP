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
    is_platform_admin: bool = Field(default=False, description="是否为平台级超级管理员", examples=[False])
    tenant_id: int | None = Field(default=None, description="当前会话活动租户 ID", examples=[1])
    tenant_slug: str | None = Field(default=None, description="当前会话活动租户唯一标识（Slug）", examples=["default"])
    permissions: list[str] = Field(
        default_factory=list,
        description="当前活动租户下生效的 RBAC 权限编码列表",
        examples=[["agent:create", "skill:create"]],
    )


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


class SsoIdpConfigIn(BaseModel):
    model_config = ConfigDict(extra="forbid")

    enabled: bool = Field(default=True, description="是否启用该 OIDC/4A 身份提供商", examples=[True])
    provider_key: str = Field(
        pattern=r"^[a-z0-9][a-z0-9_-]{1,63}$",
        description="身份提供商唯一标识键",
        examples=["corp-4a"],
    )
    issuer: str = Field(min_length=1, max_length=512, description="OIDC Issuer 标识地址", examples=["https://4a.corp.internal"])
    authorization_endpoint: str = Field(
        min_length=1,
        max_length=512,
        description="OIDC 授权端点 URL",
        examples=["https://4a.corp.internal/oauth2/authorize"],
    )
    token_endpoint: str = Field(
        min_length=1,
        max_length=512,
        description="OIDC 令牌交换端点 URL",
        examples=["https://4a.corp.internal/oauth2/token"],
    )
    userinfo_endpoint: str | None = Field(
        default=None,
        max_length=512,
        description="可选的 OIDC UserInfo 端点 URL",
        examples=["https://4a.corp.internal/oauth2/userinfo"],
    )
    jwks_uri: str | None = Field(
        default=None,
        max_length=512,
        description="OIDC 公钥集（JWKS）获取地址",
        examples=["https://4a.corp.internal/.well-known/jwks.json"],
    )
    jwks: dict[str, Any] | None = Field(
        default=None,
        description="可选的内联 JWKS 公钥集（适用于内网离线或固定密钥场景）",
        examples=[None],
    )
    client_id: str = Field(min_length=1, max_length=255, description="OIDC 客户端 ID", examples=["ypoint-platform"])
    client_secret: str | None = Field(
        default=None,
        max_length=1024,
        description="OIDC 客户端密钥（仅写入，加密存储，响应不回显）",
        examples=[None],
    )
    scopes: list[str] = Field(
        default_factory=lambda: ["openid", "profile", "email"],
        description="请求的 OIDC Scope 列表",
        examples=[["openid", "profile", "email"]],
    )
    allowed_redirect_uris: list[str] = Field(
        default_factory=list,
        description="允许的回调地址白名单（为空时不限制回调地址）",
        examples=[["https://ypoint.corp.internal/sso/callback"]],
    )
    id_token_algs: list[str] = Field(
        default_factory=lambda: ["RS256", "ES256"],
        description="允许校验 ID Token 的签名算法列表",
        examples=[["RS256", "ES256"]],
    )
    claim_mapping: dict[str, str] = Field(
        default_factory=dict,
        description="自定义声明字段映射（如 employee_no、tenants、username、email、nickname）",
        examples=[{"employee_no": "employee_no", "tenants": "tenants"}],
    )


class SsoIdpConfigOut(BaseModel):
    enabled: bool = Field(default=False, description="是否已启用该 OIDC/4A 身份提供商", examples=[True])
    provider_key: str | None = Field(default=None, description="身份提供商唯一标识键", examples=["corp-4a"])
    issuer: str | None = Field(default=None, description="OIDC Issuer 标识地址", examples=["https://4a.corp.internal"])
    authorization_endpoint: str | None = Field(
        default=None,
        description="OIDC 授权端点 URL",
        examples=["https://4a.corp.internal/oauth2/authorize"],
    )
    token_endpoint: str | None = Field(
        default=None,
        description="OIDC 令牌交换端点 URL",
        examples=["https://4a.corp.internal/oauth2/token"],
    )
    userinfo_endpoint: str | None = Field(
        default=None,
        description="OIDC UserInfo 端点 URL",
        examples=["https://4a.corp.internal/oauth2/userinfo"],
    )
    jwks_uri: str | None = Field(
        default=None,
        description="OIDC JWKS 公钥集地址",
        examples=["https://4a.corp.internal/.well-known/jwks.json"],
    )
    has_inline_jwks: bool = Field(default=False, description="是否配置了内联 JWKS 公钥集", examples=[False])
    client_id: str | None = Field(default=None, description="OIDC 客户端 ID", examples=["ypoint-platform"])
    has_client_secret: bool = Field(default=False, description="是否已配置加密客户端密钥", examples=[True])
    scopes: list[str] = Field(default_factory=list, description="请求的 OIDC Scope 列表", examples=[["openid", "profile", "email"]])
    allowed_redirect_uris: list[str] = Field(
        default_factory=list,
        description="允许的回调地址白名单",
        examples=[["https://ypoint.corp.internal/sso/callback"]],
    )
    id_token_algs: list[str] = Field(default_factory=list, description="允许校验 ID Token 的签名算法列表", examples=[["RS256"]])
    claim_mapping: dict[str, str] = Field(default_factory=dict, description="自定义声明字段映射", examples=[{}])


class SsoAuthorizeIn(BaseModel):
    model_config = ConfigDict(extra="forbid")

    tenant_slug: str | None = Field(
        default=None,
        max_length=64,
        description="目标租户标识（为空时使用平台级统一 4A IdP，非空时使用该租户私有 IdP）",
        examples=["acme-corp", None],
    )
    provider_key: str | None = Field(
        default=None,
        max_length=64,
        description="可选的身份提供商标识键（用于显式核对）",
        examples=["corp-4a", None],
    )
    redirect_uri: str = Field(
        min_length=1,
        max_length=512,
        description="OIDC 认证完成后的回调地址",
        examples=["https://ypoint.corp.internal/sso/callback"],
    )
    login_hint: str | None = Field(
        default=None,
        max_length=256,
        description="可选的登录账号提示参数",
        examples=["alice@corp.internal", None],
    )


class SsoAuthorizeOut(BaseModel):
    authorization_url: str = Field(
        description="包含 state、nonce 与 PKCE code_challenge 的完整 OIDC 授权跳转地址",
        examples=["https://4a.corp.internal/oauth2/authorize?response_type=code&client_id=ypoint"],
    )
    state: str = Field(description="服务端签发并加密封装的一次性防 CSRF 状态令牌", examples=["gAAAAAB..."])
    provider_key: str = Field(description="匹配到的身份提供商唯一标识键", examples=["corp-4a"])
    tenant_id: int | None = Field(default=None, description="关联租户 ID（平台级统一 4A IdP 为空）", examples=[None, 2])


class SsoCallbackIn(BaseModel):
    model_config = ConfigDict(extra="forbid")

    code: str = Field(min_length=1, max_length=2048, description="OIDC 授权码", examples=["auth-code-xyz"])
    state: str = Field(min_length=1, max_length=4096, description="由 authorize 接口签发的状态令牌", examples=["gAAAAAB..."])
    redirect_uri: str | None = Field(
        default=None,
        max_length=512,
        description="可选的回调地址核对项（若提供必须与授权阶段一致）",
        examples=["https://ypoint.corp.internal/sso/callback", None],
    )


class SsoCallbackOut(TokenOut):
    session_id: str = Field(description="新建登录会话 ID", examples=["550e8400-e29b-41d4-a716-446655440000"])
    locked_tenant_id: int | None = Field(
        default=None,
        description="锁定租户 ID（租户私有 IdP 登录时非空且禁止跨租户切换）",
        examples=[None, 2],
    )
    provider_key: str = Field(description="完成认证的身份提供商标识键", examples=["corp-4a"])
    user: UserOut = Field(
        description="完成认证后的平台用户信息",
        examples=[
            {
                "id": 1,
                "username": "alice",
                "mail": "alice@example.com",
                "nickname": "Alice",
                "role": "user",
                "status": 1,
                "version": 1,
                "created_at": "2026-10-21T08:46:46Z",
            }
        ],
    )
