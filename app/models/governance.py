# -*- coding: utf-8 -*-
"""企业治理 RBAC 角色与角色绑定 ORM 模型（2 张业务表）。"""

from sqlalchemy import Boolean, Index, Integer, JSON, String, false, text
from sqlalchemy.orm import Mapped, mapped_column

from app.models.base import CustomBaseModel


class Role(CustomBaseModel):
    __table_name__ = "role"
    __tenant_scope__ = "dual"
    __table_args__ = (
        Index(
            "uq_yp_role_tenant_code_active",
            "tenant_id",
            "code",
            unique=True,
            sqlite_where=text("tenant_id IS NOT NULL AND is_deleted = 0"),
            postgresql_where=text("tenant_id IS NOT NULL AND is_deleted = 0"),
        ),
        Index(
            "uq_yp_role_builtin_code_active",
            "code",
            unique=True,
            sqlite_where=text("tenant_id IS NULL AND is_deleted = 0"),
            postgresql_where=text("tenant_id IS NULL AND is_deleted = 0"),
        ),
        {
            "comment": "RBAC 角色定义表",
        },
    )

    tenant_id: Mapped[int | None] = mapped_column(
        Integer,
        nullable=True,
        index=True,
        comment="所属租户 ID；为空表示平台内置全局角色",
    )
    code: Mapped[str] = mapped_column(String(64), nullable=False, comment="角色唯一编码")
    name: Mapped[str] = mapped_column(String(64), nullable=False, comment="角色名称")
    description: Mapped[str | None] = mapped_column(String(255), nullable=True, comment="角色描述")
    permissions: Mapped[list[str]] = mapped_column(JSON, nullable=False, default=list, comment="角色权限编码列表")
    is_builtin: Mapped[bool] = mapped_column(Boolean, nullable=False, default=False, server_default=false(), comment="是否为内置角色")
    version: Mapped[int] = mapped_column(Integer, nullable=False, default=1, server_default="1", comment="并发乐观锁版本号")


class RoleBinding(CustomBaseModel):
    __table_name__ = "role_binding"
    __tenant_scope__ = "strict"
    __table_args__ = (
        Index(
            "uq_yp_role_binding_tuple_active",
            "tenant_id",
            "role_id",
            "subject_type",
            "subject_id",
            "scope_org_unit_id",
            unique=True,
            sqlite_where=text("is_deleted = 0"),
            postgresql_where=text("is_deleted = 0"),
        ),
        {
            "comment": "RBAC 角色绑定表",
        },
    )

    tenant_id: Mapped[int] = mapped_column(Integer, nullable=False, default=1, server_default="1", index=True, comment="所属租户 ID")
    role_id: Mapped[int] = mapped_column(Integer, nullable=False, index=True, comment="关联角色 ID")
    subject_type: Mapped[str] = mapped_column(String(16), nullable=False, comment="绑定主体类型：user / org_unit / org_subtree")
    subject_id: Mapped[int] = mapped_column(Integer, nullable=False, index=True, comment="绑定主体 ID（用户 ID 或组织单元 ID）")
    scope_org_unit_id: Mapped[int] = mapped_column(
        Integer,
        nullable=False,
        default=0,
        server_default="0",
        comment="权限生效组织范围 ID（0 表示全租户范围）",
    )
