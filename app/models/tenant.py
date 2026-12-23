# -*- coding: utf-8 -*-
"""多租户与组织架构领域 ORM 模型（4 张业务表）。"""

from datetime import datetime
from typing import Any

from sqlalchemy import Boolean, Index, Integer, JSON, String, Text, false, text
from sqlalchemy.orm import Mapped, mapped_column

from app.core.enums.governance import OrgSyncMode, OrgUnitKind, TenantKind, TenantMemberStatus
from app.models.base import CustomBaseModel, ShanghaiDateTime, shanghai_now


class Tenant(CustomBaseModel):
    __table_name__ = "tenant"
    __tenant_scope__ = "global"
    __table_args__ = (
        Index(
            "uq_loom_tenant_slug_active",
            "slug",
            unique=True,
            sqlite_where=text("is_deleted = 0"),
            postgresql_where=text("is_deleted = 0"),
        ),
        {
            "comment": "租户表",
        },
    )

    slug: Mapped[str] = mapped_column(String(64), nullable=False, comment="租户唯一标识（Slug）")
    name: Mapped[str] = mapped_column(String(128), nullable=False, comment="租户名称")
    kind: Mapped[str] = mapped_column(
        String(16),
        nullable=False,
        default=TenantKind.ENTERPRISE.value,
        server_default=TenantKind.ENTERPRISE.value,
        comment="租户类型：enterprise 企业租户，personal 个人租户",
    )
    org_sync_mode: Mapped[str] = mapped_column(
        String(24),
        nullable=False,
        default=OrgSyncMode.LOCAL.value,
        server_default=OrgSyncMode.LOCAL.value,
        comment="组织架构同步模式：local 本地维护，external_readonly 外部只读同步",
    )
    idp_config: Mapped[dict[str, Any]] = mapped_column(JSON, nullable=False, default=dict, comment="身份提供商（IdP）公开配置")
    encrypted_idp_credentials: Mapped[str | None] = mapped_column(Text, nullable=True, comment="加密存储的身份提供商凭据")
    quota_policy: Mapped[dict[str, Any]] = mapped_column(JSON, nullable=False, default=dict, comment="租户配额策略配置")
    governance_policy: Mapped[dict[str, Any]] = mapped_column(JSON, nullable=False, default=dict, comment="租户治理与安全策略配置")
    version: Mapped[int] = mapped_column(Integer, nullable=False, default=1, server_default="1", comment="并发乐观锁版本号")


class OrgUnit(CustomBaseModel):
    __table_name__ = "org_unit"
    __tenant_scope__ = "strict"
    __table_args__ = (
        Index(
            "uq_loom_org_unit_tenant_code_active",
            "tenant_id",
            "code",
            unique=True,
            sqlite_where=text("is_deleted = 0"),
            postgresql_where=text("is_deleted = 0"),
        ),
        Index(
            "uq_loom_org_unit_tenant_ext_active",
            "tenant_id",
            "external_id",
            unique=True,
            sqlite_where=text("external_id IS NOT NULL AND is_deleted = 0"),
            postgresql_where=text("external_id IS NOT NULL AND is_deleted = 0"),
        ),
        Index(
            "ix_loom_org_unit_tenant_path",
            "tenant_id",
            "path",
            postgresql_ops={"path": "varchar_pattern_ops"},
        ),
        {
            "comment": "租户组织架构单元表",
        },
    )

    tenant_id: Mapped[int] = mapped_column(Integer, nullable=False, default=1, server_default="1", index=True, comment="所属租户 ID")
    parent_id: Mapped[int | None] = mapped_column(Integer, nullable=True, index=True, comment="上级组织单元 ID")
    code: Mapped[str] = mapped_column(String(64), nullable=False, comment="租户内唯一组织编码")
    name: Mapped[str] = mapped_column(String(128), nullable=False, comment="组织单元名称")
    unit_kind: Mapped[str] = mapped_column(
        String(24),
        nullable=False,
        default=OrgUnitKind.DEPARTMENT.value,
        server_default=OrgUnitKind.DEPARTMENT.value,
        comment="组织单元类型：company / bureau / department / team / virtual",
    )
    path: Mapped[str] = mapped_column(String(512), nullable=False, comment="物化路径（例如 /1/14/89/）")
    depth: Mapped[int] = mapped_column(Integer, nullable=False, default=1, server_default="1", comment="组织层级深度（根节点为 1）")
    sort_order: Mapped[int] = mapped_column(Integer, nullable=False, default=0, server_default="0", comment="同级排序序号")
    leader_user_id: Mapped[int | None] = mapped_column(Integer, nullable=True, comment="组织负责人用户 ID")
    external_id: Mapped[str | None] = mapped_column(String(128), nullable=True, comment="外部目录系统映射 ID")
    version: Mapped[int] = mapped_column(Integer, nullable=False, default=1, server_default="1", comment="并发乐观锁版本号")


class TenantMember(CustomBaseModel):
    __table_name__ = "tenant_member"
    __tenant_scope__ = "strict"
    __table_args__ = (
        Index(
            "uq_loom_tenant_member_tenant_user_active",
            "tenant_id",
            "user_id",
            unique=True,
            sqlite_where=text("is_deleted = 0"),
            postgresql_where=text("is_deleted = 0"),
        ),
        Index(
            "uq_loom_tenant_member_tenant_emp_active",
            "tenant_id",
            "employee_no",
            unique=True,
            sqlite_where=text("employee_no IS NOT NULL AND is_deleted = 0"),
            postgresql_where=text("employee_no IS NOT NULL AND is_deleted = 0"),
        ),
        {
            "comment": "租户成员关系表",
        },
    )

    tenant_id: Mapped[int] = mapped_column(Integer, nullable=False, default=1, server_default="1", index=True, comment="所属租户 ID")
    user_id: Mapped[int] = mapped_column(Integer, nullable=False, index=True, comment="成员用户 ID")
    employee_no: Mapped[str | None] = mapped_column(String(64), nullable=True, comment="租户内工号或人员编号")
    member_status: Mapped[str] = mapped_column(
        String(16),
        nullable=False,
        default=TenantMemberStatus.ACTIVE.value,
        server_default=TenantMemberStatus.ACTIVE.value,
        comment="租户成员状态：active 正常，suspended 已停用",
    )
    joined_at: Mapped[datetime] = mapped_column(
        ShanghaiDateTime(),
        nullable=False,
        default=lambda: shanghai_now(naive=True),
        comment="加入租户时间",
    )
    version: Mapped[int] = mapped_column(Integer, nullable=False, default=1, server_default="1", comment="并发乐观锁版本号")


class MemberOrgAffiliation(CustomBaseModel):
    __table_name__ = "member_org_affiliation"
    __tenant_scope__ = "strict"
    __table_args__ = (
        Index(
            "uq_loom_member_org_aff_pair_active",
            "tenant_id",
            "user_id",
            "org_unit_id",
            unique=True,
            sqlite_where=text("is_deleted = 0"),
            postgresql_where=text("is_deleted = 0"),
        ),
        Index(
            "uq_loom_member_org_aff_single_primary",
            "tenant_id",
            "user_id",
            unique=True,
            sqlite_where=text("is_primary = 1 AND is_deleted = 0"),
            postgresql_where=text("is_primary IS TRUE AND is_deleted = 0"),
        ),
        {
            "comment": "成员组织归属关系表",
        },
    )

    tenant_id: Mapped[int] = mapped_column(Integer, nullable=False, default=1, server_default="1", index=True, comment="所属租户 ID")
    user_id: Mapped[int] = mapped_column(Integer, nullable=False, index=True, comment="成员用户 ID")
    org_unit_id: Mapped[int] = mapped_column(Integer, nullable=False, index=True, comment="归属组织单元 ID")
    is_primary: Mapped[bool] = mapped_column(Boolean, nullable=False, default=False, server_default=false(), comment="是否为主归属组织")
    position_title: Mapped[str | None] = mapped_column(String(64), nullable=True, comment="岗位或职务名称")
