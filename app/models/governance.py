# -*- coding: utf-8 -*-
"""企业治理 RBAC 角色、统一资产授权与审批工单 ORM 模型（4 张业务表）。"""

from datetime import datetime
from typing import Any
from uuid import uuid4

from sqlalchemy import Boolean, Index, Integer, JSON, String, false, text
from sqlalchemy.orm import Mapped, mapped_column

from app.core.enums.governance import ApprovalTicketState, GrantAccessLevel
from app.models.base import CustomBaseModel, ShanghaiDateTime


class Role(CustomBaseModel):
    __table_name__ = "role"
    __tenant_scope__ = "dual"
    __table_args__ = (
        Index(
            "uq_loom_role_tenant_code_active",
            "tenant_id",
            "code",
            unique=True,
            sqlite_where=text("tenant_id IS NOT NULL AND is_deleted = 0"),
            postgresql_where=text("tenant_id IS NOT NULL AND is_deleted = 0"),
        ),
        Index(
            "uq_loom_role_builtin_code_active",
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
            "uq_loom_role_binding_tuple_active",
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


class ResourceGrant(CustomBaseModel):
    __table_name__ = "resource_grant"
    __tenant_scope__ = "dual"
    __table_args__ = (
        Index(
            "uq_loom_resource_grant_tenant_active",
            "tenant_id",
            "resource_type",
            "resource_id",
            "grantee_type",
            "grantee_id",
            unique=True,
            sqlite_where=text("tenant_id IS NOT NULL AND is_deleted = 0"),
            postgresql_where=text("tenant_id IS NOT NULL AND is_deleted = 0"),
        ),
        Index(
            "uq_loom_resource_grant_platform_active",
            "resource_type",
            "resource_id",
            "grantee_type",
            "grantee_id",
            unique=True,
            sqlite_where=text("tenant_id IS NULL AND is_deleted = 0"),
            postgresql_where=text("tenant_id IS NULL AND is_deleted = 0"),
        ),
        Index(
            "ix_loom_resource_grant_principal_lookup",
            "resource_type",
            "grantee_type",
            "grantee_id",
            "is_deleted",
            "expires_at",
            "resource_id",
        ),
        Index(
            "ix_loom_resource_grant_resource",
            "resource_type",
            "resource_id",
            "is_deleted",
        ),
        {
            "comment": "统一资产授权记录表",
        },
    )

    tenant_id: Mapped[int | None] = mapped_column(
        Integer,
        nullable=True,
        index=True,
        comment="资源所属租户 ID；空值表示平台统发公共资产",
    )
    resource_type: Mapped[str] = mapped_column(
        String(20),
        nullable=False,
        comment="被授权资产类型：mcp_connection / skill / agent / model",
    )
    resource_id: Mapped[int] = mapped_column(Integer, nullable=False, comment="被授权资产主键 ID")
    grantee_type: Mapped[str] = mapped_column(
        String(20),
        nullable=False,
        comment="授权接收方主体类型：platform_all / tenant / org_subtree / org_unit / role / collab_space / user",
    )
    grantee_id: Mapped[str] = mapped_column(String(36), nullable=False, comment="授权接收方主体标识")
    access_level: Mapped[str] = mapped_column(
        String(16),
        nullable=False,
        default=GrantAccessLevel.USE.value,
        server_default=GrantAccessLevel.USE.value,
        comment="授权访问级别：use 使用，manage 管理",
    )
    policy_payload: Mapped[dict[str, Any]] = mapped_column(
        JSON,
        nullable=False,
        default=dict,
        comment="资产细粒度授权策略载荷（JSON）",
    )
    granted_by_user_id: Mapped[int] = mapped_column(Integer, nullable=False, comment="授权操作人用户 ID")
    source_ticket_id: Mapped[str | None] = mapped_column(
        String(36),
        nullable=True,
        index=True,
        comment="来源审批工单 UUID（直授时为空）",
    )
    expires_at: Mapped[datetime | None] = mapped_column(
        ShanghaiDateTime(),
        nullable=True,
        comment="授权过期时间（为空表示永不过期）",
    )
    version: Mapped[int] = mapped_column(Integer, nullable=False, default=1, server_default="1", comment="并发乐观锁版本号")


class ApprovalTicket(CustomBaseModel):
    __table_name__ = "approval_ticket"
    __tenant_scope__ = "strict"
    __enable_auto_id__ = False
    __table_args__ = (
        Index(
            "ix_loom_approval_ticket_pending_org",
            "tenant_id",
            "state",
            "current_approver_org_id",
            "is_deleted",
        ),
        {
            "comment": "企业治理资产审批工单表",
        },
    )

    id: Mapped[str] = mapped_column(
        String(36),
        primary_key=True,
        default=lambda: str(uuid4()),
        comment="审批工单主键 UUID",
    )
    tenant_id: Mapped[int] = mapped_column(Integer, nullable=False, default=1, server_default="1", index=True, comment="所属租户 ID")
    ticket_kind: Mapped[str] = mapped_column(
        String(32),
        nullable=False,
        comment="审批工单类型：skill_publish / mcp_publish / mcp_access_request / agent_publish",
    )
    requester_user_id: Mapped[int] = mapped_column(Integer, nullable=False, index=True, comment="申请人用户 ID")
    requester_org_id: Mapped[int] = mapped_column(Integer, nullable=False, comment="申请人发起审批时的主归属组织 ID")
    target_org_id: Mapped[int | None] = mapped_column(Integer, nullable=True, comment="目标接收方组织 ID")
    resource_type: Mapped[str] = mapped_column(
        String(20),
        nullable=False,
        comment="目标资产类型：mcp_connection / skill / agent / model",
    )
    resource_id: Mapped[int] = mapped_column(Integer, nullable=False, comment="目标资产主键 ID")
    resource_version: Mapped[int | None] = mapped_column(
        Integer,
        nullable=True,
        comment="目标资产锁定版本号（如 Skill 审批版本锚定）",
    )
    requested_grant_payload: Mapped[dict[str, Any]] = mapped_column(
        JSON,
        nullable=False,
        default=dict,
        comment="申请落地的授权目标与策略载荷",
    )
    reason: Mapped[str] = mapped_column(String(1024), nullable=False, default="", server_default="", comment="申请说明或业务理由")
    state: Mapped[str] = mapped_column(
        String(20),
        nullable=False,
        default=ApprovalTicketState.PENDING.value,
        server_default=ApprovalTicketState.PENDING.value,
        comment="工单状态：pending 待审，approved 已通过，rejected 已驳回，cancelled 已撤回",
    )
    approval_chain: Mapped[list[dict[str, Any]]] = mapped_column(
        JSON,
        nullable=False,
        default=list,
        comment="组织冒泡多级审批链及节点决策记录",
    )
    current_step_index: Mapped[int] = mapped_column(
        Integer,
        nullable=False,
        default=0,
        server_default="0",
        comment="当前待审节点在审批链中的索引位置",
    )
    current_approver_org_id: Mapped[int | None] = mapped_column(
        Integer,
        nullable=True,
        comment="当前待审节点对应的审批组织 ID",
    )
    external_oa_ref: Mapped[str | None] = mapped_column(String(128), nullable=True, comment="外部 OA 系统关联单号")
    decided_at: Mapped[datetime | None] = mapped_column(ShanghaiDateTime(), nullable=True, comment="终审完结时间")
    version: Mapped[int] = mapped_column(Integer, nullable=False, default=1, server_default="1", comment="并发乐观锁版本号")
