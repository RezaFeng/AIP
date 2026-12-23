# -*- coding: utf-8 -*-

from datetime import datetime
from typing import Any

from sqlalchemy import Index, Integer, JSON, String, Text, text
from sqlalchemy.orm import Mapped, mapped_column

from app.core.enums.common import UserRole
from app.core.password import hash_password, verify_password
from app.models.base import CustomBaseModel, ShanghaiDateTime


class Admin(CustomBaseModel):
    __table_name__ = "admin"
    __tenant_scope__ = "global"
    __table_args__ = (
        Index("uq_loom_admin_username", "username", unique=True),
        Index("uq_loom_admin_mail", "mail", unique=True),
        {
            "comment": "用户表",
        },
    )

    username: Mapped[str | None] = mapped_column(String(255), nullable=True, comment="用户名")
    password: Mapped[str | None] = mapped_column(String(255), nullable=True, comment="密码")
    nickname: Mapped[str | None] = mapped_column(String(128), nullable=True, comment="昵称")
    phone: Mapped[str | None] = mapped_column(String(64), nullable=True, comment="手机号")
    mail: Mapped[str | None] = mapped_column(String(256), nullable=True, comment="邮箱")
    role: Mapped[str] = mapped_column(String(16), default=UserRole.USER, nullable=False, comment="用户角色：admin 管理员，user 普通用户")
    token_version: Mapped[int] = mapped_column(Integer, default=0, nullable=False, comment="令牌版本")
    version: Mapped[int] = mapped_column(Integer, default=1, server_default="1", nullable=False, comment="并发乐观锁版本号")
    last_login_at: Mapped[datetime | None] = mapped_column(ShanghaiDateTime(), nullable=True, comment="最近登录时间")

    @property
    def is_platform_admin(self) -> bool:
        """是否为平台级超级管理员。"""
        return self.role == UserRole.ADMIN

    async def set_password(self, raw_password: str):
        """设置当前用户的密码哈希。"""
        self.password = hash_password(raw_password)

    async def verify_password(self, raw_password: str):
        """校验当前用户的原始密码。"""
        if not self.password:
            return False
        return verify_password(raw_password, self.password)


class AuthSession(CustomBaseModel):
    __table_name__ = "auth_session"
    __tenant_scope__ = "global"
    __table_args__ = (
        {
            "comment": "用户登录会话表",
        },
    )

    __enable_auto_id__ = False

    id: Mapped[str] = mapped_column(String(36), primary_key=True, comment="会话 ID")
    admin_id: Mapped[int] = mapped_column(Integer, nullable=False, index=True, comment="所属用户 ID")
    refresh_hash: Mapped[str] = mapped_column(String(64), nullable=False, comment="刷新令牌哈希")
    active_tenant_id: Mapped[int] = mapped_column(
        Integer,
        nullable=False,
        default=1,
        server_default="1",
        index=True,
        comment="当前活动租户 ID",
    )
    locked_tenant_id: Mapped[int | None] = mapped_column(
        Integer,
        nullable=True,
        comment="锁定租户 ID（非空时禁止跨租户切换）",
    )
    expires_at: Mapped[datetime] = mapped_column(ShanghaiDateTime(), nullable=False, comment="会话到期时间")
    revoked_at: Mapped[datetime | None] = mapped_column(ShanghaiDateTime(), nullable=True, comment="会话撤销时间")


class AuthAttempt(CustomBaseModel):
    __table_name__ = "auth_attempt"
    __tenant_scope__ = "global"
    __table_args__ = (
        {
            "comment": "登录失败次数表",
        },
    )

    __enable_auto_id__ = False

    id: Mapped[str] = mapped_column(String(64), primary_key=True, comment="账号或来源地址哈希")
    failures: Mapped[int] = mapped_column(Integer, nullable=False, default=0, comment="窗口内失败次数")
    window_started_at: Mapped[datetime] = mapped_column(ShanghaiDateTime(), nullable=False, comment="计数窗口开始时间")
    locked_until: Mapped[datetime | None] = mapped_column(ShanghaiDateTime(), nullable=True, comment="限制登录截止时间")


class AuditEvent(CustomBaseModel):
    __table_name__ = "audit_event"
    __tenant_scope__ = "dual"
    __table_args__ = (
        {
            "comment": "用户操作审计表",
        },
    )

    tenant_id: Mapped[int | None] = mapped_column(Integer, nullable=True, index=True, comment="关联租户 ID")
    actor_id: Mapped[int | None] = mapped_column(Integer, nullable=True, index=True, comment="操作用户 ID")
    target_id: Mapped[int | None] = mapped_column(Integer, nullable=True, comment="目标用户 ID")
    action: Mapped[str] = mapped_column(String(64), nullable=False, comment="操作类型")
    subject_hash: Mapped[str | None] = mapped_column(String(64), nullable=True, comment="登录标识哈希")
    resource_type: Mapped[str | None] = mapped_column(String(64), nullable=True, comment="操作资源类型")
    resource_id: Mapped[str | None] = mapped_column(String(128), nullable=True, comment="操作资源 ID")
    details: Mapped[dict[str, Any] | None] = mapped_column(JSON, nullable=True, comment="脱敏后的结构化审计扩展信息")


class ExternalIdentity(CustomBaseModel):
    __table_name__ = "external_identity"
    __tenant_scope__ = "dual"
    __table_args__ = (
        Index(
            "uq_loom_external_identity_tenant_sub_active",
            "tenant_id",
            "provider_key",
            "external_subject",
            unique=True,
            sqlite_where=text("tenant_id IS NOT NULL AND is_deleted = 0"),
            postgresql_where=text("tenant_id IS NOT NULL AND is_deleted = 0"),
        ),
        Index(
            "uq_loom_external_identity_platform_sub_active",
            "provider_key",
            "external_subject",
            unique=True,
            sqlite_where=text("tenant_id IS NULL AND is_deleted = 0"),
            postgresql_where=text("tenant_id IS NULL AND is_deleted = 0"),
        ),
        {
            "comment": "外部 4A/OIDC 身份映射表",
        },
    )

    tenant_id: Mapped[int | None] = mapped_column(
        Integer,
        nullable=True,
        index=True,
        comment="所属租户 ID（为空表示平台级统一 4A IdP，非空表示租户私有 IdP）",
    )
    provider_key: Mapped[str] = mapped_column(String(64), nullable=False, comment="外部身份提供商唯一标识")
    external_subject: Mapped[str] = mapped_column(String(255), nullable=False, comment="外部身份提供商中的用户唯一主体标识（sub）")
    user_id: Mapped[int] = mapped_column(Integer, nullable=False, index=True, comment="映射到的平台用户 ID")
    raw_claims_snapshot: Mapped[dict[str, Any]] = mapped_column(
        JSON,
        nullable=False,
        default=dict,
        comment="最近一次外部身份认证声明快照（脱敏后的 Claims）",
    )
    encrypted_upstream_token: Mapped[str | None] = mapped_column(
        Text,
        nullable=True,
        comment="加密存储的上游 4A/OIDC 访问令牌",
    )
    encrypted_upstream_refresh_token: Mapped[str | None] = mapped_column(
        Text,
        nullable=True,
        comment="加密存储的上游 4A/OIDC 刷新令牌",
    )
    upstream_token_expires_at: Mapped[datetime | None] = mapped_column(
        ShanghaiDateTime(),
        nullable=True,
        comment="上游 4A/OIDC 访问令牌过期时间",
    )
