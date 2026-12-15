# -*- coding: utf-8 -*-
"""企业级多租户、组织架构、RBAC、统一资产授权、审批流与 PG RLS 增量迁移。

Revision ID: 005
Revises: 004
Create Date: 2026-12-15 14:50:00
"""

from collections.abc import Sequence
from datetime import datetime
from zoneinfo import ZoneInfo

import sqlalchemy as sa
from alembic import op

from app.models.base import ShanghaiDateTime
from app.services.auth.rbac import BUILTIN_ROLE_SPECS

revision: str = "005"
down_revision: str | Sequence[str] | None = "004"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None

_SHANGHAI_TZ = ZoneInfo("Asia/Shanghai")

_PG_STRICT_RLS_TABLES: tuple[str, ...] = (
    "yp_agent_config",
    "yp_agent_mcp_connection",
    "yp_agent_message_attachment",
    "yp_agent_run",
    "yp_agent_run_event",
    "yp_agent_run_event_seq",
    "yp_agent_run_message",
    "yp_agent_session",
    "yp_agent_skill",
    "yp_approval_ticket",
    "yp_artifact",
    "yp_automation",
    "yp_automation_dispatch",
    "yp_collab_file",
    "yp_collab_message",
    "yp_collab_space",
    "yp_collab_space_agent",
    "yp_collab_space_member",
    "yp_mcp_connection",
    "yp_mcp_connection_tool",
    "yp_mcp_user_credential",
    "yp_member_org_affiliation",
    "yp_org_unit",
    "yp_project",
    "yp_project_file",
    "yp_role_binding",
    "yp_run_interrupt",
    "yp_run_mcp_tool",
    "yp_run_skill",
    "yp_run_step_snapshot",
    "yp_sandbox_lease",
    "yp_skill",
    "yp_skill_version",
    "yp_tenant_member",
)

_PG_DUAL_RLS_TABLES: tuple[str, ...] = (
    "yp_audit_event",
    "yp_external_identity",
    "yp_model_catalog",
    "yp_provider_connection",
    "yp_resource_grant",
    "yp_role",
)

_SIMPLE_STRICT_TENANT_TABLES: tuple[str, ...] = (
    "yp_agent_mcp_connection",
    "yp_agent_message_attachment",
    "yp_agent_run_event",
    "yp_agent_run_event_seq",
    "yp_agent_run_message",
    "yp_agent_session",
    "yp_agent_skill",
    "yp_artifact",
    "yp_automation",
    "yp_automation_dispatch",
    "yp_collab_file",
    "yp_collab_message",
    "yp_collab_space",
    "yp_collab_space_agent",
    "yp_collab_space_member",
    "yp_mcp_connection_tool",
    "yp_project",
    "yp_project_file",
    "yp_run_interrupt",
    "yp_run_mcp_tool",
    "yp_run_skill",
    "yp_run_step_snapshot",
    "yp_sandbox_lease",
    "yp_skill_version",
)


def _now_shanghai() -> datetime:
    return datetime.now(_SHANGHAI_TZ)


def _backfill_existing_live_data(bind: sa.Connection) -> None:
    """无损回填既有生产数据到默认租户与统一授权模型；空库时直接跳过。"""
    has_existing_data = any(
        bind.execute(sa.text(f"SELECT 1 FROM {tbl} LIMIT 1")).first() is not None
        for tbl in ("yp_admin", "yp_mcp_connection", "yp_skill", "yp_agent_config", "yp_model_catalog")
    )
    if not has_existing_data:
        return

    now = _now_shanghai()

    tenant_tbl = sa.table(
        "yp_tenant",
        sa.column("id", sa.Integer()),
        sa.column("slug", sa.String()),
        sa.column("name", sa.String()),
        sa.column("kind", sa.String()),
        sa.column("org_sync_mode", sa.String()),
        sa.column("idp_config", sa.JSON()),
        sa.column("quota_policy", sa.JSON()),
        sa.column("governance_policy", sa.JSON()),
        sa.column("version", sa.Integer()),
        sa.column("create_time", ShanghaiDateTime(timezone=True)),
        sa.column("update_time", ShanghaiDateTime(timezone=True)),
        sa.column("is_deleted", sa.BigInteger()),
        sa.column("status", sa.BigInteger()),
    )
    org_unit_tbl = sa.table(
        "yp_org_unit",
        sa.column("id", sa.Integer()),
        sa.column("tenant_id", sa.Integer()),
        sa.column("parent_id", sa.Integer()),
        sa.column("code", sa.String()),
        sa.column("name", sa.String()),
        sa.column("unit_kind", sa.String()),
        sa.column("path", sa.String()),
        sa.column("depth", sa.Integer()),
        sa.column("sort_order", sa.Integer()),
        sa.column("version", sa.Integer()),
        sa.column("create_time", ShanghaiDateTime(timezone=True)),
        sa.column("update_time", ShanghaiDateTime(timezone=True)),
        sa.column("is_deleted", sa.BigInteger()),
        sa.column("status", sa.BigInteger()),
    )
    role_tbl = sa.table(
        "yp_role",
        sa.column("id", sa.Integer()),
        sa.column("tenant_id", sa.Integer()),
        sa.column("code", sa.String()),
        sa.column("name", sa.String()),
        sa.column("description", sa.String()),
        sa.column("permissions", sa.JSON()),
        sa.column("is_builtin", sa.Boolean()),
        sa.column("version", sa.Integer()),
        sa.column("create_time", ShanghaiDateTime(timezone=True)),
        sa.column("update_time", ShanghaiDateTime(timezone=True)),
        sa.column("is_deleted", sa.BigInteger()),
        sa.column("status", sa.BigInteger()),
    )
    member_tbl = sa.table(
        "yp_tenant_member",
        sa.column("tenant_id", sa.Integer()),
        sa.column("user_id", sa.Integer()),
        sa.column("member_status", sa.String()),
        sa.column("joined_at", ShanghaiDateTime(timezone=True)),
        sa.column("version", sa.Integer()),
        sa.column("create_time", ShanghaiDateTime(timezone=True)),
        sa.column("update_time", ShanghaiDateTime(timezone=True)),
        sa.column("is_deleted", sa.BigInteger()),
        sa.column("status", sa.BigInteger()),
    )
    aff_tbl = sa.table(
        "yp_member_org_affiliation",
        sa.column("tenant_id", sa.Integer()),
        sa.column("user_id", sa.Integer()),
        sa.column("org_unit_id", sa.Integer()),
        sa.column("is_primary", sa.Boolean()),
        sa.column("create_time", ShanghaiDateTime(timezone=True)),
        sa.column("update_time", ShanghaiDateTime(timezone=True)),
        sa.column("is_deleted", sa.BigInteger()),
        sa.column("status", sa.BigInteger()),
    )
    binding_tbl = sa.table(
        "yp_role_binding",
        sa.column("tenant_id", sa.Integer()),
        sa.column("role_id", sa.Integer()),
        sa.column("subject_type", sa.String()),
        sa.column("subject_id", sa.Integer()),
        sa.column("scope_org_unit_id", sa.Integer()),
        sa.column("create_time", ShanghaiDateTime(timezone=True)),
        sa.column("update_time", ShanghaiDateTime(timezone=True)),
        sa.column("is_deleted", sa.BigInteger()),
        sa.column("status", sa.BigInteger()),
    )
    grant_tbl = sa.table(
        "yp_resource_grant",
        sa.column("tenant_id", sa.Integer()),
        sa.column("resource_type", sa.String()),
        sa.column("resource_id", sa.Integer()),
        sa.column("grantee_type", sa.String()),
        sa.column("grantee_id", sa.String()),
        sa.column("access_level", sa.String()),
        sa.column("policy_payload", sa.JSON()),
        sa.column("granted_by_user_id", sa.Integer()),
        sa.column("version", sa.Integer()),
        sa.column("create_time", ShanghaiDateTime(timezone=True)),
        sa.column("update_time", ShanghaiDateTime(timezone=True)),
        sa.column("is_deleted", sa.BigInteger()),
        sa.column("status", sa.BigInteger()),
    )
    mcp_cred_tbl = sa.table(
        "yp_mcp_user_credential",
        sa.column("tenant_id", sa.Integer()),
        sa.column("connection_id", sa.Integer()),
        sa.column("user_id", sa.Integer()),
        sa.column("encrypted_user_credentials", sa.Text()),
        sa.column("version", sa.Integer()),
        sa.column("create_time", ShanghaiDateTime(timezone=True)),
        sa.column("update_time", ShanghaiDateTime(timezone=True)),
        sa.column("is_deleted", sa.BigInteger()),
        sa.column("status", sa.BigInteger()),
    )

    # 1. 初始化默认租户与根组织节点
    bind.execute(
        sa.insert(tenant_tbl).values(
            id=1,
            slug="default",
            name="默认单位",
            kind="enterprise",
            org_sync_mode="local",
            idp_config={},
            quota_policy={},
            governance_policy={},
            version=1,
            create_time=now,
            update_time=now,
            is_deleted=0,
            status=1,
        )
    )
    bind.execute(
        sa.insert(org_unit_tbl).values(
            id=1,
            tenant_id=1,
            parent_id=None,
            code="root",
            name="总部",
            unit_kind="company",
            path="/1/",
            depth=1,
            sort_order=0,
            version=1,
            create_time=now,
            update_time=now,
            is_deleted=0,
            status=1,
        )
    )

    # 2. 初始化 6 个平台内置角色
    role_ids: dict[str, int] = {}
    for idx, (code, name, description, permissions) in enumerate(BUILTIN_ROLE_SPECS, start=1):
        bind.execute(
            sa.insert(role_tbl).values(
                id=idx,
                tenant_id=None,
                code=code,
                name=name,
                description=description,
                permissions=list(permissions),
                is_builtin=True,
                version=1,
                create_time=now,
                update_time=now,
                is_deleted=0,
                status=1,
            )
        )
        role_ids[code] = idx

    if bind.dialect.name == "postgresql":
        for seq_tbl in ("yp_tenant", "yp_org_unit", "yp_role"):
            bind.execute(
                sa.text(
                    f"SELECT setval(pg_get_serial_sequence('{seq_tbl}', 'id'), "
                    f"GREATEST((SELECT COALESCE(MAX(id), 1) FROM {seq_tbl}), 1), true)"
                )
            )

    # 3. 纳管全部现存活跃用户到默认租户、根组织与 RBAC 角色绑定
    admin_rows = bind.execute(sa.text("SELECT id, role FROM yp_admin WHERE is_deleted = 0")).fetchall()
    for user_id, user_role in admin_rows:
        bind.execute(
            sa.insert(member_tbl).values(
                tenant_id=1,
                user_id=user_id,
                member_status="active",
                joined_at=now,
                version=1,
                create_time=now,
                update_time=now,
                is_deleted=0,
                status=1,
            )
        )
        bind.execute(
            sa.insert(aff_tbl).values(
                tenant_id=1,
                user_id=user_id,
                org_unit_id=1,
                is_primary=True,
                create_time=now,
                update_time=now,
                is_deleted=0,
                status=1,
            )
        )
        assigned_codes = ("tenant_admin",) if user_role == "admin" else ("builder", "member")
        for role_code in assigned_codes:
            bind.execute(
                sa.insert(binding_tbl).values(
                    tenant_id=1,
                    role_id=role_ids[role_code],
                    subject_type="user",
                    subject_id=user_id,
                    scope_org_unit_id=0,
                    create_time=now,
                    update_time=now,
                    is_deleted=0,
                    status=1,
                )
            )

    # 4. 迁移公开 MCP 连接 -> 全租户授权记录
    mcp_rows = bind.execute(
        sa.text(
            "SELECT id, owner_id, share_credentials FROM yp_mcp_connection "
            "WHERE visibility = 'public' AND is_deleted = 0"
        )
    ).fetchall()
    for conn_id, owner_id, share_credentials in mcp_rows:
        bind.execute(
            sa.insert(grant_tbl).values(
                tenant_id=1,
                resource_type="mcp_connection",
                resource_id=conn_id,
                grantee_type="tenant",
                grantee_id="1",
                access_level="use",
                policy_payload={
                    "selection_mode": "all",
                    "allowed_tool_names": [],
                    "allow_credentials": bool(share_credentials),
                    "access_tier": "inherit",
                },
                granted_by_user_id=owner_id,
                version=1,
                create_time=now,
                update_time=now,
                is_deleted=0,
                status=1,
            )
        )

    # 5. 迁移公开 Skill -> 全租户授权记录
    skill_rows = bind.execute(
        sa.text(
            "SELECT id, owner_id, current_version FROM yp_skill "
            "WHERE visibility = 'public' AND is_deleted = 0"
        )
    ).fetchall()
    for skill_id, owner_id, current_version in skill_rows:
        bind.execute(
            sa.insert(grant_tbl).values(
                tenant_id=1,
                resource_type="skill",
                resource_id=skill_id,
                grantee_type="tenant",
                grantee_id="1",
                access_level="use",
                policy_payload={"max_approved_version": int(current_version)},
                granted_by_user_id=owner_id,
                version=1,
                create_time=now,
                update_time=now,
                is_deleted=0,
                status=1,
            )
        )

    # 6. 迁移公开非系统默认且非空间内置 Agent -> 全租户授权记录
    agent_rows = bind.execute(
        sa.text(
            "SELECT id, owner_id, is_system_default FROM yp_agent_config "
            "WHERE visibility = 'public' AND is_deleted = 0 AND space_id IS NULL"
        )
    ).fetchall()
    for agent_id, owner_id, is_system_default in agent_rows:
        if bool(is_system_default):
            continue
        bind.execute(
            sa.insert(grant_tbl).values(
                tenant_id=1,
                resource_type="agent",
                resource_id=agent_id,
                grantee_type="tenant",
                grantee_id="1",
                access_level="use",
                policy_payload={},
                granted_by_user_id=owner_id,
                version=1,
                create_time=now,
                update_time=now,
                is_deleted=0,
                status=1,
            )
        )

    # 7. 迁移 yp_mcp_connection_share -> 用户授权记录与用户级个人凭据
    share_tbl = sa.table(
        "yp_mcp_connection_share",
        sa.column("connection_id", sa.Integer()),
        sa.column("user_id", sa.Integer()),
        sa.column("selection_mode", sa.String()),
        sa.column("allowed_tool_names", sa.JSON()),
        sa.column("allow_credentials", sa.Boolean()),
        sa.column("is_shared", sa.Boolean()),
        sa.column("encrypted_user_credentials", sa.Text()),
        sa.column("is_deleted", sa.BigInteger()),
    )
    conn_tbl = sa.table(
        "yp_mcp_connection",
        sa.column("id", sa.Integer()),
        sa.column("owner_id", sa.Integer()),
        sa.column("is_deleted", sa.BigInteger()),
    )
    share_rows = bind.execute(
        sa.select(
            share_tbl.c.connection_id,
            share_tbl.c.user_id,
            share_tbl.c.selection_mode,
            share_tbl.c.allowed_tool_names,
            share_tbl.c.allow_credentials,
            share_tbl.c.is_shared,
            share_tbl.c.encrypted_user_credentials,
            conn_tbl.c.owner_id,
        )
        .select_from(share_tbl.join(conn_tbl, share_tbl.c.connection_id == conn_tbl.c.id))
        .where(share_tbl.c.is_deleted == 0, conn_tbl.c.is_deleted == 0)
    ).fetchall()
    for (
        conn_id,
        user_id,
        selection_mode,
        allowed_tool_names,
        allow_credentials,
        is_shared,
        encrypted_user_credentials,
        owner_id,
    ) in share_rows:
        if bool(is_shared):
            bind.execute(
                sa.insert(grant_tbl).values(
                    tenant_id=1,
                    resource_type="mcp_connection",
                    resource_id=conn_id,
                    grantee_type="user",
                    grantee_id=str(user_id),
                    access_level="use",
                    policy_payload={
                        "selection_mode": selection_mode or "all",
                        "allowed_tool_names": list(allowed_tool_names or []),
                        "allow_credentials": bool(allow_credentials),
                        "access_tier": "inherit",
                    },
                    granted_by_user_id=owner_id,
                    version=1,
                    create_time=now,
                    update_time=now,
                    is_deleted=0,
                    status=1,
                )
            )
        if encrypted_user_credentials is not None:
            bind.execute(
                sa.insert(mcp_cred_tbl).values(
                    tenant_id=1,
                    connection_id=conn_id,
                    user_id=user_id,
                    encrypted_user_credentials=encrypted_user_credentials,
                    version=1,
                    create_time=now,
                    update_time=now,
                    is_deleted=0,
                    status=1,
                )
            )

    # 8. 迁移平台公共模型目录 -> platform_all 授权记录
    model_rows = bind.execute(
        sa.text(
            "SELECT id, creator_id FROM yp_model_catalog "
            "WHERE tenant_id IS NULL AND is_deleted = 0"
        )
    ).fetchall()
    for model_id, creator_id in model_rows:
        bind.execute(
            sa.insert(grant_tbl).values(
                tenant_id=None,
                resource_type="model",
                resource_id=model_id,
                grantee_type="platform_all",
                grantee_id="*",
                access_level="use",
                policy_payload={},
                granted_by_user_id=creator_id,
                version=1,
                create_time=now,
                update_time=now,
                is_deleted=0,
                status=1,
            )
        )

    # 9. 为既有沙箱租约 scope_key 补齐租户前缀 t1:
    bind.execute(
        sa.text(
            "UPDATE yp_sandbox_lease SET scope_key = 't1:' || scope_key "
            "WHERE scope_key NOT LIKE 't%:%'"
        )
    )


def upgrade() -> None:
    bind = op.get_bind()

    # 1. 创建 10 张新增企业治理与多租户表
    op.create_table(
        "yp_tenant",
        sa.Column("id", sa.Integer(), autoincrement=True, nullable=False, comment="主键 ID"),
        sa.Column("slug", sa.String(length=64), nullable=False, comment="租户唯一标识（Slug）"),
        sa.Column("name", sa.String(length=128), nullable=False, comment="租户名称"),
        sa.Column("kind", sa.String(length=16), server_default="enterprise", nullable=False, comment="租户类型：enterprise 企业租户，personal 个人租户"),
        sa.Column(
            "org_sync_mode",
            sa.String(length=24),
            server_default="local",
            nullable=False,
            comment="组织架构同步模式：local 本地维护，external_readonly 外部只读同步",
        ),
        sa.Column("idp_config", sa.JSON(), nullable=False, comment="身份提供商（IdP）公开配置"),
        sa.Column("encrypted_idp_credentials", sa.Text(), nullable=True, comment="加密存储的身份提供商凭据"),
        sa.Column("quota_policy", sa.JSON(), nullable=False, comment="租户配额策略配置"),
        sa.Column("governance_policy", sa.JSON(), nullable=False, comment="租户治理与安全策略配置"),
        sa.Column("version", sa.Integer(), server_default="1", nullable=False, comment="并发乐观锁版本号"),
        sa.Column("create_time", ShanghaiDateTime(timezone=True), nullable=False, comment="创建时间"),
        sa.Column("update_time", ShanghaiDateTime(timezone=True), nullable=False, comment="更新时间"),
        sa.Column("is_deleted", sa.BigInteger(), nullable=True, comment="逻辑删除标识"),
        sa.Column("status", sa.BigInteger(), nullable=True, comment="状态(通用字段)"),
        sa.PrimaryKeyConstraint("id"),
        comment="租户表",
    )
    op.create_index(
        "uq_yp_tenant_slug_active",
        "yp_tenant",
        ["slug"],
        unique=True,
        sqlite_where=sa.text("is_deleted = 0"),
        postgresql_where=sa.text("is_deleted = 0"),
    )

    op.create_table(
        "yp_org_unit",
        sa.Column("id", sa.Integer(), autoincrement=True, nullable=False, comment="主键 ID"),
        sa.Column("tenant_id", sa.Integer(), server_default="1", nullable=False, comment="所属租户 ID"),
        sa.Column("parent_id", sa.Integer(), nullable=True, comment="上级组织单元 ID"),
        sa.Column("code", sa.String(length=64), nullable=False, comment="租户内唯一组织编码"),
        sa.Column("name", sa.String(length=128), nullable=False, comment="组织单元名称"),
        sa.Column(
            "unit_kind",
            sa.String(length=24),
            server_default="department",
            nullable=False,
            comment="组织单元类型：company / bureau / department / team / virtual",
        ),
        sa.Column("path", sa.String(length=512), nullable=False, comment="物化路径（例如 /1/14/89/）"),
        sa.Column("depth", sa.Integer(), server_default="1", nullable=False, comment="组织层级深度（根节点为 1）"),
        sa.Column("sort_order", sa.Integer(), server_default="0", nullable=False, comment="同级排序序号"),
        sa.Column("leader_user_id", sa.Integer(), nullable=True, comment="组织负责人用户 ID"),
        sa.Column("external_id", sa.String(length=128), nullable=True, comment="外部目录系统映射 ID"),
        sa.Column("version", sa.Integer(), server_default="1", nullable=False, comment="并发乐观锁版本号"),
        sa.Column("create_time", ShanghaiDateTime(timezone=True), nullable=False, comment="创建时间"),
        sa.Column("update_time", ShanghaiDateTime(timezone=True), nullable=False, comment="更新时间"),
        sa.Column("is_deleted", sa.BigInteger(), nullable=True, comment="逻辑删除标识"),
        sa.Column("status", sa.BigInteger(), nullable=True, comment="状态(通用字段)"),
        sa.PrimaryKeyConstraint("id"),
        comment="租户组织架构单元表",
    )
    op.create_index(op.f("ix_yp_org_unit_parent_id"), "yp_org_unit", ["parent_id"], unique=False)
    op.create_index(op.f("ix_yp_org_unit_tenant_id"), "yp_org_unit", ["tenant_id"], unique=False)
    op.create_index(
        "ix_yp_org_unit_tenant_path",
        "yp_org_unit",
        ["tenant_id", "path"],
        unique=False,
        postgresql_ops={"path": "varchar_pattern_ops"},
    )
    op.create_index(
        "uq_yp_org_unit_tenant_code_active",
        "yp_org_unit",
        ["tenant_id", "code"],
        unique=True,
        sqlite_where=sa.text("is_deleted = 0"),
        postgresql_where=sa.text("is_deleted = 0"),
    )
    op.create_index(
        "uq_yp_org_unit_tenant_ext_active",
        "yp_org_unit",
        ["tenant_id", "external_id"],
        unique=True,
        sqlite_where=sa.text("external_id IS NOT NULL AND is_deleted = 0"),
        postgresql_where=sa.text("external_id IS NOT NULL AND is_deleted = 0"),
    )

    op.create_table(
        "yp_tenant_member",
        sa.Column("id", sa.Integer(), autoincrement=True, nullable=False, comment="主键 ID"),
        sa.Column("tenant_id", sa.Integer(), server_default="1", nullable=False, comment="所属租户 ID"),
        sa.Column("user_id", sa.Integer(), nullable=False, comment="成员用户 ID"),
        sa.Column("employee_no", sa.String(length=64), nullable=True, comment="租户内工号或人员编号"),
        sa.Column("member_status", sa.String(length=16), server_default="active", nullable=False, comment="租户成员状态：active 正常，suspended 已停用"),
        sa.Column("joined_at", ShanghaiDateTime(timezone=True), nullable=False, comment="加入租户时间"),
        sa.Column("version", sa.Integer(), server_default="1", nullable=False, comment="并发乐观锁版本号"),
        sa.Column("create_time", ShanghaiDateTime(timezone=True), nullable=False, comment="创建时间"),
        sa.Column("update_time", ShanghaiDateTime(timezone=True), nullable=False, comment="更新时间"),
        sa.Column("is_deleted", sa.BigInteger(), nullable=True, comment="逻辑删除标识"),
        sa.Column("status", sa.BigInteger(), nullable=True, comment="状态(通用字段)"),
        sa.PrimaryKeyConstraint("id"),
        comment="租户成员关系表",
    )
    op.create_index(op.f("ix_yp_tenant_member_tenant_id"), "yp_tenant_member", ["tenant_id"], unique=False)
    op.create_index(op.f("ix_yp_tenant_member_user_id"), "yp_tenant_member", ["user_id"], unique=False)
    op.create_index(
        "uq_yp_tenant_member_tenant_emp_active",
        "yp_tenant_member",
        ["tenant_id", "employee_no"],
        unique=True,
        sqlite_where=sa.text("employee_no IS NOT NULL AND is_deleted = 0"),
        postgresql_where=sa.text("employee_no IS NOT NULL AND is_deleted = 0"),
    )
    op.create_index(
        "uq_yp_tenant_member_tenant_user_active",
        "yp_tenant_member",
        ["tenant_id", "user_id"],
        unique=True,
        sqlite_where=sa.text("is_deleted = 0"),
        postgresql_where=sa.text("is_deleted = 0"),
    )

    op.create_table(
        "yp_member_org_affiliation",
        sa.Column("id", sa.Integer(), autoincrement=True, nullable=False, comment="主键 ID"),
        sa.Column("tenant_id", sa.Integer(), server_default="1", nullable=False, comment="所属租户 ID"),
        sa.Column("user_id", sa.Integer(), nullable=False, comment="成员用户 ID"),
        sa.Column("org_unit_id", sa.Integer(), nullable=False, comment="归属组织单元 ID"),
        sa.Column("is_primary", sa.Boolean(), server_default=sa.false(), nullable=False, comment="是否为主归属组织"),
        sa.Column("position_title", sa.String(length=64), nullable=True, comment="岗位或职务名称"),
        sa.Column("create_time", ShanghaiDateTime(timezone=True), nullable=False, comment="创建时间"),
        sa.Column("update_time", ShanghaiDateTime(timezone=True), nullable=False, comment="更新时间"),
        sa.Column("is_deleted", sa.BigInteger(), nullable=True, comment="逻辑删除标识"),
        sa.Column("status", sa.BigInteger(), nullable=True, comment="状态(通用字段)"),
        sa.PrimaryKeyConstraint("id"),
        comment="成员组织归属关系表",
    )
    op.create_index(op.f("ix_yp_member_org_affiliation_org_unit_id"), "yp_member_org_affiliation", ["org_unit_id"], unique=False)
    op.create_index(op.f("ix_yp_member_org_affiliation_tenant_id"), "yp_member_org_affiliation", ["tenant_id"], unique=False)
    op.create_index(op.f("ix_yp_member_org_affiliation_user_id"), "yp_member_org_affiliation", ["user_id"], unique=False)
    op.create_index(
        "uq_yp_member_org_aff_pair_active",
        "yp_member_org_affiliation",
        ["tenant_id", "user_id", "org_unit_id"],
        unique=True,
        sqlite_where=sa.text("is_deleted = 0"),
        postgresql_where=sa.text("is_deleted = 0"),
    )
    op.create_index(
        "uq_yp_member_org_aff_single_primary",
        "yp_member_org_affiliation",
        ["tenant_id", "user_id"],
        unique=True,
        sqlite_where=sa.text("is_primary = 1 AND is_deleted = 0"),
        postgresql_where=sa.text("is_primary IS TRUE AND is_deleted = 0"),
    )

    op.create_table(
        "yp_external_identity",
        sa.Column("id", sa.Integer(), autoincrement=True, nullable=False, comment="主键 ID"),
        sa.Column("tenant_id", sa.Integer(), nullable=True, comment="所属租户 ID（为空表示平台级统一 4A IdP，非空表示租户私有 IdP）"),
        sa.Column("provider_key", sa.String(length=64), nullable=False, comment="外部身份提供商唯一标识"),
        sa.Column("external_subject", sa.String(length=255), nullable=False, comment="外部身份提供商中的用户唯一主体标识（sub）"),
        sa.Column("user_id", sa.Integer(), nullable=False, comment="映射到的平台用户 ID"),
        sa.Column("raw_claims_snapshot", sa.JSON(), nullable=False, comment="最近一次外部身份认证声明快照（脱敏后的 Claims）"),
        sa.Column("encrypted_upstream_token", sa.Text(), nullable=True, comment="加密存储的上游 4A/OIDC 访问令牌"),
        sa.Column("encrypted_upstream_refresh_token", sa.Text(), nullable=True, comment="加密存储的上游 4A/OIDC 刷新令牌"),
        sa.Column("upstream_token_expires_at", ShanghaiDateTime(timezone=True), nullable=True, comment="上游 4A/OIDC 访问令牌过期时间"),
        sa.Column("create_time", ShanghaiDateTime(timezone=True), nullable=False, comment="创建时间"),
        sa.Column("update_time", ShanghaiDateTime(timezone=True), nullable=False, comment="更新时间"),
        sa.Column("is_deleted", sa.BigInteger(), nullable=True, comment="逻辑删除标识"),
        sa.Column("status", sa.BigInteger(), nullable=True, comment="状态(通用字段)"),
        sa.PrimaryKeyConstraint("id"),
        comment="外部 4A/OIDC 身份映射表",
    )
    op.create_index(op.f("ix_yp_external_identity_tenant_id"), "yp_external_identity", ["tenant_id"], unique=False)
    op.create_index(op.f("ix_yp_external_identity_user_id"), "yp_external_identity", ["user_id"], unique=False)
    op.create_index(
        "uq_yp_external_identity_platform_sub_active",
        "yp_external_identity",
        ["provider_key", "external_subject"],
        unique=True,
        sqlite_where=sa.text("tenant_id IS NULL AND is_deleted = 0"),
        postgresql_where=sa.text("tenant_id IS NULL AND is_deleted = 0"),
    )
    op.create_index(
        "uq_yp_external_identity_tenant_sub_active",
        "yp_external_identity",
        ["tenant_id", "provider_key", "external_subject"],
        unique=True,
        sqlite_where=sa.text("tenant_id IS NOT NULL AND is_deleted = 0"),
        postgresql_where=sa.text("tenant_id IS NOT NULL AND is_deleted = 0"),
    )

    op.create_table(
        "yp_role",
        sa.Column("id", sa.Integer(), autoincrement=True, nullable=False, comment="主键 ID"),
        sa.Column("tenant_id", sa.Integer(), nullable=True, comment="所属租户 ID；为空表示平台内置全局角色"),
        sa.Column("code", sa.String(length=64), nullable=False, comment="角色唯一编码"),
        sa.Column("name", sa.String(length=64), nullable=False, comment="角色名称"),
        sa.Column("description", sa.String(length=255), nullable=True, comment="角色描述"),
        sa.Column("permissions", sa.JSON(), nullable=False, comment="角色权限编码列表"),
        sa.Column("is_builtin", sa.Boolean(), server_default=sa.false(), nullable=False, comment="是否为内置角色"),
        sa.Column("version", sa.Integer(), server_default="1", nullable=False, comment="并发乐观锁版本号"),
        sa.Column("create_time", ShanghaiDateTime(timezone=True), nullable=False, comment="创建时间"),
        sa.Column("update_time", ShanghaiDateTime(timezone=True), nullable=False, comment="更新时间"),
        sa.Column("is_deleted", sa.BigInteger(), nullable=True, comment="逻辑删除标识"),
        sa.Column("status", sa.BigInteger(), nullable=True, comment="状态(通用字段)"),
        sa.PrimaryKeyConstraint("id"),
        comment="RBAC 角色定义表",
    )
    op.create_index(op.f("ix_yp_role_tenant_id"), "yp_role", ["tenant_id"], unique=False)
    op.create_index(
        "uq_yp_role_builtin_code_active",
        "yp_role",
        ["code"],
        unique=True,
        sqlite_where=sa.text("tenant_id IS NULL AND is_deleted = 0"),
        postgresql_where=sa.text("tenant_id IS NULL AND is_deleted = 0"),
    )
    op.create_index(
        "uq_yp_role_tenant_code_active",
        "yp_role",
        ["tenant_id", "code"],
        unique=True,
        sqlite_where=sa.text("tenant_id IS NOT NULL AND is_deleted = 0"),
        postgresql_where=sa.text("tenant_id IS NOT NULL AND is_deleted = 0"),
    )

    op.create_table(
        "yp_role_binding",
        sa.Column("id", sa.Integer(), autoincrement=True, nullable=False, comment="主键 ID"),
        sa.Column("tenant_id", sa.Integer(), server_default="1", nullable=False, comment="所属租户 ID"),
        sa.Column("role_id", sa.Integer(), nullable=False, comment="关联角色 ID"),
        sa.Column("subject_type", sa.String(length=16), nullable=False, comment="绑定主体类型：user / org_unit / org_subtree"),
        sa.Column("subject_id", sa.Integer(), nullable=False, comment="绑定主体 ID（用户 ID 或组织单元 ID）"),
        sa.Column("scope_org_unit_id", sa.Integer(), server_default="0", nullable=False, comment="权限生效组织范围 ID（0 表示全租户范围）"),
        sa.Column("create_time", ShanghaiDateTime(timezone=True), nullable=False, comment="创建时间"),
        sa.Column("update_time", ShanghaiDateTime(timezone=True), nullable=False, comment="更新时间"),
        sa.Column("is_deleted", sa.BigInteger(), nullable=True, comment="逻辑删除标识"),
        sa.Column("status", sa.BigInteger(), nullable=True, comment="状态(通用字段)"),
        sa.PrimaryKeyConstraint("id"),
        comment="RBAC 角色绑定表",
    )
    op.create_index(op.f("ix_yp_role_binding_role_id"), "yp_role_binding", ["role_id"], unique=False)
    op.create_index(op.f("ix_yp_role_binding_subject_id"), "yp_role_binding", ["subject_id"], unique=False)
    op.create_index(op.f("ix_yp_role_binding_tenant_id"), "yp_role_binding", ["tenant_id"], unique=False)
    op.create_index(
        "uq_yp_role_binding_tuple_active",
        "yp_role_binding",
        ["tenant_id", "role_id", "subject_type", "subject_id", "scope_org_unit_id"],
        unique=True,
        sqlite_where=sa.text("is_deleted = 0"),
        postgresql_where=sa.text("is_deleted = 0"),
    )

    op.create_table(
        "yp_resource_grant",
        sa.Column("id", sa.Integer(), autoincrement=True, nullable=False, comment="主键 ID"),
        sa.Column("tenant_id", sa.Integer(), nullable=True, comment="资源所属租户 ID；空值表示平台统发公共资产"),
        sa.Column("resource_type", sa.String(length=20), nullable=False, comment="被授权资产类型：mcp_connection / skill / agent / model"),
        sa.Column("resource_id", sa.Integer(), nullable=False, comment="被授权资产主键 ID"),
        sa.Column(
            "grantee_type",
            sa.String(length=20),
            nullable=False,
            comment="授权接收方主体类型：platform_all / tenant / org_subtree / org_unit / role / collab_space / user",
        ),
        sa.Column("grantee_id", sa.String(length=36), nullable=False, comment="授权接收方主体标识"),
        sa.Column("access_level", sa.String(length=16), server_default="use", nullable=False, comment="授权访问级别：use 使用，manage 管理"),
        sa.Column("policy_payload", sa.JSON(), nullable=False, comment="资产细粒度授权策略载荷（JSON）"),
        sa.Column("granted_by_user_id", sa.Integer(), nullable=False, comment="授权操作人用户 ID"),
        sa.Column("source_ticket_id", sa.String(length=36), nullable=True, comment="来源审批工单 UUID（直授时为空）"),
        sa.Column("expires_at", ShanghaiDateTime(timezone=True), nullable=True, comment="授权过期时间（为空表示永不过期）"),
        sa.Column("version", sa.Integer(), server_default="1", nullable=False, comment="并发乐观锁版本号"),
        sa.Column("create_time", ShanghaiDateTime(timezone=True), nullable=False, comment="创建时间"),
        sa.Column("update_time", ShanghaiDateTime(timezone=True), nullable=False, comment="更新时间"),
        sa.Column("is_deleted", sa.BigInteger(), nullable=True, comment="逻辑删除标识"),
        sa.Column("status", sa.BigInteger(), nullable=True, comment="状态(通用字段)"),
        sa.PrimaryKeyConstraint("id"),
        comment="统一资产授权记录表",
    )
    op.create_index(
        "ix_yp_resource_grant_principal_lookup",
        "yp_resource_grant",
        ["resource_type", "grantee_type", "grantee_id", "is_deleted", "expires_at", "resource_id"],
        unique=False,
    )
    op.create_index("ix_yp_resource_grant_resource", "yp_resource_grant", ["resource_type", "resource_id", "is_deleted"], unique=False)
    op.create_index(op.f("ix_yp_resource_grant_source_ticket_id"), "yp_resource_grant", ["source_ticket_id"], unique=False)
    op.create_index(op.f("ix_yp_resource_grant_tenant_id"), "yp_resource_grant", ["tenant_id"], unique=False)
    op.create_index(
        "uq_yp_resource_grant_platform_active",
        "yp_resource_grant",
        ["resource_type", "resource_id", "grantee_type", "grantee_id"],
        unique=True,
        sqlite_where=sa.text("tenant_id IS NULL AND is_deleted = 0"),
        postgresql_where=sa.text("tenant_id IS NULL AND is_deleted = 0"),
    )
    op.create_index(
        "uq_yp_resource_grant_tenant_active",
        "yp_resource_grant",
        ["tenant_id", "resource_type", "resource_id", "grantee_type", "grantee_id"],
        unique=True,
        sqlite_where=sa.text("tenant_id IS NOT NULL AND is_deleted = 0"),
        postgresql_where=sa.text("tenant_id IS NOT NULL AND is_deleted = 0"),
    )

    op.create_table(
        "yp_approval_ticket",
        sa.Column("id", sa.String(length=36), nullable=False, comment="审批工单主键 UUID"),
        sa.Column("tenant_id", sa.Integer(), server_default="1", nullable=False, comment="所属租户 ID"),
        sa.Column(
            "ticket_kind",
            sa.String(length=32),
            nullable=False,
            comment="审批工单类型：skill_publish / mcp_publish / mcp_access_request / agent_publish",
        ),
        sa.Column("requester_user_id", sa.Integer(), nullable=False, comment="申请人用户 ID"),
        sa.Column("requester_org_id", sa.Integer(), nullable=False, comment="申请人发起审批时的主归属组织 ID"),
        sa.Column("target_org_id", sa.Integer(), nullable=True, comment="目标接收方组织 ID"),
        sa.Column("resource_type", sa.String(length=20), nullable=False, comment="目标资产类型：mcp_connection / skill / agent / model"),
        sa.Column("resource_id", sa.Integer(), nullable=False, comment="目标资产主键 ID"),
        sa.Column("resource_version", sa.Integer(), nullable=True, comment="目标资产锁定版本号（如 Skill 审批版本锚定）"),
        sa.Column("requested_grant_payload", sa.JSON(), nullable=False, comment="申请落地的授权目标与策略载荷"),
        sa.Column("reason", sa.String(length=1024), server_default="", nullable=False, comment="申请说明或业务理由"),
        sa.Column(
            "state",
            sa.String(length=20),
            server_default="pending",
            nullable=False,
            comment="工单状态：pending 待审，approved 已通过，rejected 已驳回，cancelled 已撤回",
        ),
        sa.Column("approval_chain", sa.JSON(), nullable=False, comment="组织冒泡多级审批链及节点决策记录"),
        sa.Column("current_step_index", sa.Integer(), server_default="0", nullable=False, comment="当前待审节点在审批链中的索引位置"),
        sa.Column("current_approver_org_id", sa.Integer(), nullable=True, comment="当前待审节点对应的审批组织 ID"),
        sa.Column("external_oa_ref", sa.String(length=128), nullable=True, comment="外部 OA 系统关联单号"),
        sa.Column("decided_at", ShanghaiDateTime(timezone=True), nullable=True, comment="终审完结时间"),
        sa.Column("version", sa.Integer(), server_default="1", nullable=False, comment="并发乐观锁版本号"),
        sa.Column("create_time", ShanghaiDateTime(timezone=True), nullable=False, comment="创建时间"),
        sa.Column("update_time", ShanghaiDateTime(timezone=True), nullable=False, comment="更新时间"),
        sa.Column("is_deleted", sa.BigInteger(), nullable=True, comment="逻辑删除标识"),
        sa.Column("status", sa.BigInteger(), nullable=True, comment="状态(通用字段)"),
        sa.PrimaryKeyConstraint("id"),
        comment="企业治理资产审批工单表",
    )
    op.create_index(
        "ix_yp_approval_ticket_pending_org",
        "yp_approval_ticket",
        ["tenant_id", "state", "current_approver_org_id", "is_deleted"],
        unique=False,
    )
    op.create_index(op.f("ix_yp_approval_ticket_requester_user_id"), "yp_approval_ticket", ["requester_user_id"], unique=False)
    op.create_index(op.f("ix_yp_approval_ticket_tenant_id"), "yp_approval_ticket", ["tenant_id"], unique=False)

    op.create_table(
        "yp_mcp_user_credential",
        sa.Column("id", sa.Integer(), autoincrement=True, nullable=False, comment="主键 ID"),
        sa.Column("tenant_id", sa.Integer(), server_default="1", nullable=False, comment="所属租户 ID"),
        sa.Column("connection_id", sa.Integer(), nullable=False, comment="所属 MCP 连接 ID"),
        sa.Column("user_id", sa.Integer(), nullable=False, comment="凭据所属用户 ID"),
        sa.Column("encrypted_user_credentials", sa.Text(), nullable=True, comment="用户级个人凭据密文（user_secret 绑定模式下由调用用户本人写入）"),
        sa.Column("version", sa.Integer(), server_default="1", nullable=False, comment="个人凭据并发乐观锁版本号"),
        sa.Column("create_time", ShanghaiDateTime(timezone=True), nullable=False, comment="创建时间"),
        sa.Column("update_time", ShanghaiDateTime(timezone=True), nullable=False, comment="更新时间"),
        sa.Column("is_deleted", sa.BigInteger(), nullable=True, comment="逻辑删除标识"),
        sa.Column("status", sa.BigInteger(), nullable=True, comment="状态(通用字段)"),
        sa.PrimaryKeyConstraint("id"),
        comment="MCP 连接用户级个人凭据表",
    )
    op.create_index(op.f("ix_yp_mcp_user_credential_connection_id"), "yp_mcp_user_credential", ["connection_id"], unique=False)
    op.create_index(op.f("ix_yp_mcp_user_credential_tenant_id"), "yp_mcp_user_credential", ["tenant_id"], unique=False)
    op.create_index(op.f("ix_yp_mcp_user_credential_user_id"), "yp_mcp_user_credential", ["user_id"], unique=False)
    op.create_index(
        "uq_yp_mcp_user_credential_tenant_conn_user",
        "yp_mcp_user_credential",
        ["tenant_id", "connection_id", "user_id"],
        unique=True,
        sqlite_where=sa.text("is_deleted = 0"),
        postgresql_where=sa.text("is_deleted = 0"),
    )

    # 2. 改造既有表结构（先保留 visibility 列与 yp_mcp_connection_share，待数据无损回填后再清理）
    with op.batch_alter_table("yp_admin") as batch_op:
        batch_op.alter_column("password", existing_type=sa.String(length=255), nullable=True)

    op.add_column("yp_auth_session", sa.Column("active_tenant_id", sa.Integer(), server_default="1", nullable=False, comment="当前活动租户 ID"))
    op.add_column("yp_auth_session", sa.Column("locked_tenant_id", sa.Integer(), nullable=True, comment="锁定租户 ID（非空时禁止跨租户切换）"))
    op.create_index(op.f("ix_yp_auth_session_active_tenant_id"), "yp_auth_session", ["active_tenant_id"], unique=False)

    op.add_column("yp_audit_event", sa.Column("tenant_id", sa.Integer(), nullable=True, comment="关联租户 ID"))
    op.add_column("yp_audit_event", sa.Column("resource_type", sa.String(length=64), nullable=True, comment="操作资源类型"))
    op.add_column("yp_audit_event", sa.Column("resource_id", sa.String(length=128), nullable=True, comment="操作资源 ID"))
    op.add_column("yp_audit_event", sa.Column("details", sa.JSON(), nullable=True, comment="脱敏后的结构化审计扩展信息"))
    op.create_index(op.f("ix_yp_audit_event_tenant_id"), "yp_audit_event", ["tenant_id"], unique=False)

    with op.batch_alter_table("yp_provider_connection") as batch_op:
        batch_op.add_column(sa.Column("tenant_id", sa.Integer(), nullable=True, comment="所属租户 ID；空值表示平台级统发共享通道"))
        batch_op.drop_constraint("uq_yp_provider_connection_name_key", type_="unique")
    op.create_index(op.f("ix_yp_provider_connection_tenant_id"), "yp_provider_connection", ["tenant_id"], unique=False)
    op.create_index(
        "uq_yp_provider_connection_platform_name_key",
        "yp_provider_connection",
        ["name_key"],
        unique=True,
        sqlite_where=sa.text("tenant_id IS NULL AND is_deleted = 0"),
        postgresql_where=sa.text("tenant_id IS NULL AND is_deleted = 0"),
    )
    op.create_index(
        "uq_yp_provider_connection_tenant_name_key",
        "yp_provider_connection",
        ["tenant_id", "name_key"],
        unique=True,
        sqlite_where=sa.text("tenant_id IS NOT NULL AND is_deleted = 0"),
        postgresql_where=sa.text("tenant_id IS NOT NULL AND is_deleted = 0"),
    )

    op.add_column("yp_model_catalog", sa.Column("tenant_id", sa.Integer(), nullable=True, comment="所属租户 ID；空值表示平台级统发共享模型"))
    op.create_index(op.f("ix_yp_model_catalog_tenant_id"), "yp_model_catalog", ["tenant_id"], unique=False)

    if bind.dialect.name == "postgresql":
        op.add_column(
            "yp_model_default_slot",
            sa.Column("tenant_id", sa.Integer(), server_default="0", nullable=False, comment="所属租户 ID；0 表示平台全局默认槽位"),
        )
        op.drop_constraint("yp_model_default_slot_pkey", "yp_model_default_slot", type_="primary")
        op.create_primary_key("yp_model_default_slot_pkey", "yp_model_default_slot", ["tenant_id", "slot"])
    else:
        with op.batch_alter_table("yp_model_default_slot", recreate="always") as batch_op:
            batch_op.add_column(
                sa.Column("tenant_id", sa.Integer(), server_default="0", nullable=False, comment="所属租户 ID；0 表示平台全局默认槽位")
            )
            batch_op.create_primary_key("pk_yp_model_default_slot", ["tenant_id", "slot"])

    op.add_column("yp_agent_config", sa.Column("tenant_id", sa.Integer(), server_default="1", nullable=False, comment="所属租户 ID"))
    op.drop_index(
        "uq_yp_agent_config_system_default",
        table_name="yp_agent_config",
        sqlite_where=sa.text("is_system_default = 1 AND is_deleted = 0"),
        postgresql_where=sa.text("is_system_default IS TRUE AND is_deleted = 0"),
    )
    op.create_index(op.f("ix_yp_agent_config_tenant_id"), "yp_agent_config", ["tenant_id"], unique=False)
    op.create_index(
        "uq_yp_agent_config_system_default",
        "yp_agent_config",
        ["tenant_id", "owner_id", "is_system_default"],
        unique=True,
        sqlite_where=sa.text("is_system_default = 1 AND is_deleted = 0"),
        postgresql_where=sa.text("is_system_default IS TRUE AND is_deleted = 0"),
    )

    op.add_column("yp_agent_run", sa.Column("tenant_id", sa.Integer(), server_default="1", nullable=False, comment="所属租户 ID"))
    op.add_column("yp_agent_run", sa.Column("org_unit_id", sa.Integer(), nullable=True, comment="运行发起时所属主组织节点 ID"))
    op.create_index(op.f("ix_yp_agent_run_tenant_id"), "yp_agent_run", ["tenant_id"], unique=False)
    op.create_index(op.f("ix_yp_agent_run_org_unit_id"), "yp_agent_run", ["org_unit_id"], unique=False)

    with op.batch_alter_table("yp_mcp_connection") as batch_op:
        batch_op.add_column(sa.Column("tenant_id", sa.Integer(), server_default="1", nullable=False, comment="所属租户 ID"))
        batch_op.drop_constraint("uq_yp_mcp_connection_owner_name", type_="unique")
    op.create_index(op.f("ix_yp_mcp_connection_tenant_id"), "yp_mcp_connection", ["tenant_id"], unique=False)
    op.create_index(
        "uq_yp_mcp_connection_tenant_owner_name",
        "yp_mcp_connection",
        ["tenant_id", "owner_id", "name"],
        unique=True,
        sqlite_where=sa.text("is_deleted = 0"),
        postgresql_where=sa.text("is_deleted = 0"),
    )

    with op.batch_alter_table("yp_skill") as batch_op:
        batch_op.add_column(sa.Column("tenant_id", sa.Integer(), server_default="1", nullable=False, comment="所属租户 ID"))
        batch_op.drop_constraint("uq_yp_skill_owner_name", type_="unique")
    op.create_index(op.f("ix_yp_skill_tenant_id"), "yp_skill", ["tenant_id"], unique=False)
    op.create_index(
        "uq_yp_skill_tenant_owner_name",
        "yp_skill",
        ["tenant_id", "owner_id", "name"],
        unique=True,
        sqlite_where=sa.text("is_deleted = 0"),
        postgresql_where=sa.text("is_deleted = 0"),
    )

    for table_name in _SIMPLE_STRICT_TENANT_TABLES:
        op.add_column(table_name, sa.Column("tenant_id", sa.Integer(), server_default="1", nullable=False, comment="所属租户 ID"))
        op.create_index(op.f(f"ix_{table_name}_tenant_id"), table_name, ["tenant_id"], unique=False)

    # 3. 无损回填既有生产数据（空库时自动 no-op）
    _backfill_existing_live_data(bind)

    # 4. 清理旧可见性列与共享过渡表
    op.drop_index(op.f("ix_yp_mcp_connection_visibility"), table_name="yp_mcp_connection")
    with op.batch_alter_table("yp_mcp_connection") as batch_op:
        batch_op.drop_column("visibility")
    with op.batch_alter_table("yp_skill") as batch_op:
        batch_op.drop_column("visibility")
    with op.batch_alter_table("yp_agent_config") as batch_op:
        batch_op.drop_column("visibility")

    op.drop_index(op.f("ix_yp_mcp_connection_share_user_id"), table_name="yp_mcp_connection_share")
    op.drop_index(op.f("ix_yp_mcp_connection_share_connection_id"), table_name="yp_mcp_connection_share")
    op.drop_table("yp_mcp_connection_share")

    # 5. PostgreSQL 启用行级安全策略（RLS）
    if bind.dialect.name == "postgresql":
        for table_name in _PG_STRICT_RLS_TABLES:
            op.execute(f"ALTER TABLE {table_name} ENABLE ROW LEVEL SECURITY")
            op.execute(f"ALTER TABLE {table_name} FORCE ROW LEVEL SECURITY")
            op.execute(
                f"""CREATE POLICY {table_name}_tenant_isolation ON {table_name}
                USING (
                    current_setting('app.bypass_rls', true) = 'on'
                    OR tenant_id = NULLIF(current_setting('app.current_tenant_id', true), '')::integer
                )
                WITH CHECK (
                    current_setting('app.bypass_rls', true) = 'on'
                    OR tenant_id = NULLIF(current_setting('app.current_tenant_id', true), '')::integer
                )"""
            )
        for table_name in _PG_DUAL_RLS_TABLES:
            op.execute(f"ALTER TABLE {table_name} ENABLE ROW LEVEL SECURITY")
            op.execute(f"ALTER TABLE {table_name} FORCE ROW LEVEL SECURITY")
            op.execute(
                f"""CREATE POLICY {table_name}_tenant_select ON {table_name}
                FOR SELECT
                USING (
                    current_setting('app.bypass_rls', true) = 'on'
                    OR tenant_id IS NULL
                    OR tenant_id = NULLIF(current_setting('app.current_tenant_id', true), '')::integer
                )"""
            )
            op.execute(
                f"""CREATE POLICY {table_name}_tenant_insert ON {table_name}
                FOR INSERT
                WITH CHECK (
                    current_setting('app.bypass_rls', true) = 'on'
                    OR tenant_id = NULLIF(current_setting('app.current_tenant_id', true), '')::integer
                )"""
            )
            op.execute(
                f"""CREATE POLICY {table_name}_tenant_update ON {table_name}
                FOR UPDATE
                USING (
                    current_setting('app.bypass_rls', true) = 'on'
                    OR tenant_id = NULLIF(current_setting('app.current_tenant_id', true), '')::integer
                )
                WITH CHECK (
                    current_setting('app.bypass_rls', true) = 'on'
                    OR tenant_id = NULLIF(current_setting('app.current_tenant_id', true), '')::integer
                )"""
            )
            op.execute(
                f"""CREATE POLICY {table_name}_tenant_delete ON {table_name}
                FOR DELETE
                USING (
                    current_setting('app.bypass_rls', true) = 'on'
                    OR tenant_id = NULLIF(current_setting('app.current_tenant_id', true), '')::integer
                )"""
            )


def downgrade() -> None:
    bind = op.get_bind()

    if bind.dialect.name == "postgresql":
        for table_name in _PG_STRICT_RLS_TABLES:
            op.execute(f"DROP POLICY IF EXISTS {table_name}_tenant_isolation ON {table_name}")
            op.execute(f"ALTER TABLE {table_name} NO FORCE ROW LEVEL SECURITY")
            op.execute(f"ALTER TABLE {table_name} DISABLE ROW LEVEL SECURITY")
        for table_name in _PG_DUAL_RLS_TABLES:
            op.execute(f"DROP POLICY IF EXISTS {table_name}_tenant_select ON {table_name}")
            op.execute(f"DROP POLICY IF EXISTS {table_name}_tenant_insert ON {table_name}")
            op.execute(f"DROP POLICY IF EXISTS {table_name}_tenant_update ON {table_name}")
            op.execute(f"DROP POLICY IF EXISTS {table_name}_tenant_delete ON {table_name}")
            op.execute(f"ALTER TABLE {table_name} NO FORCE ROW LEVEL SECURITY")
            op.execute(f"ALTER TABLE {table_name} DISABLE ROW LEVEL SECURITY")

    # 恢复 yp_mcp_connection_share
    op.create_table(
        "yp_mcp_connection_share",
        sa.Column("id", sa.Integer(), autoincrement=True, nullable=False, comment="主键 ID"),
        sa.Column("connection_id", sa.Integer(), nullable=False, comment="被共享的 MCP 连接 ID"),
        sa.Column("user_id", sa.Integer(), nullable=False, comment="获授权用户 ID"),
        sa.Column("version", sa.Integer(), nullable=False, comment="共享授权乐观锁版本号"),
        sa.Column("selection_mode", sa.String(length=16), nullable=False, comment="共享工具选择模式"),
        sa.Column("allowed_tool_names", sa.JSON(), nullable=False, comment="白名单模式下允许调用的工具名列表"),
        sa.Column("allow_credentials", sa.Boolean(), nullable=False, comment="是否授权该用户使用连接凭据"),
        sa.Column("is_shared", sa.Boolean(), server_default=sa.true(), nullable=False, comment="是否为连接所有者显式授予的私有共享记录"),
        sa.Column("encrypted_user_credentials", sa.Text(), nullable=True, comment="用户级个人凭据密文（user_secret 绑定模式下由调用用户本人写入）"),
        sa.Column("create_time", ShanghaiDateTime(), nullable=False, comment="创建时间"),
        sa.Column("update_time", ShanghaiDateTime(), nullable=False, comment="更新时间"),
        sa.Column("is_deleted", sa.BigInteger(), nullable=True, comment="逻辑删除标识"),
        sa.Column("status", sa.BigInteger(), nullable=True, comment="状态(通用字段)"),
        sa.PrimaryKeyConstraint("id"),
        sa.UniqueConstraint("connection_id", "user_id", name="uq_yp_mcp_connection_share_user"),
        comment="指定用户的 MCP 连接与工具白名单共享授权",
    )
    op.create_index(op.f("ix_yp_mcp_connection_share_connection_id"), "yp_mcp_connection_share", ["connection_id"], unique=False)
    op.create_index(op.f("ix_yp_mcp_connection_share_user_id"), "yp_mcp_connection_share", ["user_id"], unique=False)

    # 恢复 24 张简单 strict-tenant 表
    for table_name in reversed(_SIMPLE_STRICT_TENANT_TABLES):
        op.drop_index(op.f(f"ix_{table_name}_tenant_id"), table_name=table_name)
        with op.batch_alter_table(table_name) as batch_op:
            batch_op.drop_column("tenant_id")

    # 恢复 yp_skill
    op.drop_index(
        "uq_yp_skill_tenant_owner_name",
        table_name="yp_skill",
        sqlite_where=sa.text("is_deleted = 0"),
        postgresql_where=sa.text("is_deleted = 0"),
    )
    op.drop_index(op.f("ix_yp_skill_tenant_id"), table_name="yp_skill")
    with op.batch_alter_table("yp_skill") as batch_op:
        batch_op.add_column(sa.Column("visibility", sa.String(length=16), server_default="private", nullable=False, comment="私有或公开"))
        batch_op.drop_column("tenant_id")
        batch_op.create_unique_constraint("uq_yp_skill_owner_name", ["owner_id", "name"])

    # 恢复 yp_mcp_connection
    op.drop_index(
        "uq_yp_mcp_connection_tenant_owner_name",
        table_name="yp_mcp_connection",
        sqlite_where=sa.text("is_deleted = 0"),
        postgresql_where=sa.text("is_deleted = 0"),
    )
    op.drop_index(op.f("ix_yp_mcp_connection_tenant_id"), table_name="yp_mcp_connection")
    with op.batch_alter_table("yp_mcp_connection") as batch_op:
        batch_op.add_column(
            sa.Column(
                "visibility",
                sa.String(length=16),
                server_default="private",
                nullable=False,
                comment="连接可见范围：private 仅创建者与获共享用户可用，public 平台内全员可用",
            )
        )
        batch_op.drop_column("tenant_id")
        batch_op.create_unique_constraint("uq_yp_mcp_connection_owner_name", ["owner_id", "name"])
    op.create_index(op.f("ix_yp_mcp_connection_visibility"), "yp_mcp_connection", ["visibility"], unique=False)

    # 恢复 yp_agent_run
    op.drop_index(op.f("ix_yp_agent_run_org_unit_id"), table_name="yp_agent_run")
    op.drop_index(op.f("ix_yp_agent_run_tenant_id"), table_name="yp_agent_run")
    with op.batch_alter_table("yp_agent_run") as batch_op:
        batch_op.drop_column("org_unit_id")
        batch_op.drop_column("tenant_id")

    # 恢复 yp_agent_config
    op.drop_index(
        "uq_yp_agent_config_system_default",
        table_name="yp_agent_config",
        sqlite_where=sa.text("is_system_default = 1 AND is_deleted = 0"),
        postgresql_where=sa.text("is_system_default IS TRUE AND is_deleted = 0"),
    )
    op.drop_index(op.f("ix_yp_agent_config_tenant_id"), table_name="yp_agent_config")
    with op.batch_alter_table("yp_agent_config") as batch_op:
        batch_op.add_column(
            sa.Column(
                "visibility",
                sa.String(length=16),
                server_default="private",
                nullable=False,
                comment="智能体可见范围：private 仅创建者私有，public 平台内公开可用",
            )
        )
        batch_op.drop_column("tenant_id")
    op.create_index(
        "uq_yp_agent_config_system_default",
        "yp_agent_config",
        ["owner_id", "is_system_default"],
        unique=True,
        sqlite_where=sa.text("is_system_default = 1 AND is_deleted = 0"),
        postgresql_where=sa.text("is_system_default IS TRUE AND is_deleted = 0"),
    )

    # 恢复 yp_model_default_slot
    if bind.dialect.name == "postgresql":
        op.drop_constraint("yp_model_default_slot_pkey", "yp_model_default_slot", type_="primary")
        op.drop_column("yp_model_default_slot", "tenant_id")
        op.create_primary_key("yp_model_default_slot_pkey", "yp_model_default_slot", ["slot"])
    else:
        with op.batch_alter_table("yp_model_default_slot", recreate="always") as batch_op:
            batch_op.drop_column("tenant_id")
            batch_op.create_primary_key("pk_yp_model_default_slot", ["slot"])

    # 恢复 yp_model_catalog
    op.drop_index(op.f("ix_yp_model_catalog_tenant_id"), table_name="yp_model_catalog")
    with op.batch_alter_table("yp_model_catalog") as batch_op:
        batch_op.drop_column("tenant_id")

    # 恢复 yp_provider_connection
    op.drop_index(
        "uq_yp_provider_connection_tenant_name_key",
        table_name="yp_provider_connection",
        sqlite_where=sa.text("tenant_id IS NOT NULL AND is_deleted = 0"),
        postgresql_where=sa.text("tenant_id IS NOT NULL AND is_deleted = 0"),
    )
    op.drop_index(
        "uq_yp_provider_connection_platform_name_key",
        table_name="yp_provider_connection",
        sqlite_where=sa.text("tenant_id IS NULL AND is_deleted = 0"),
        postgresql_where=sa.text("tenant_id IS NULL AND is_deleted = 0"),
    )
    op.drop_index(op.f("ix_yp_provider_connection_tenant_id"), table_name="yp_provider_connection")
    with op.batch_alter_table("yp_provider_connection") as batch_op:
        batch_op.drop_column("tenant_id")
        batch_op.create_unique_constraint("uq_yp_provider_connection_name_key", ["name_key"])

    # 恢复 yp_audit_event
    op.drop_index(op.f("ix_yp_audit_event_tenant_id"), table_name="yp_audit_event")
    with op.batch_alter_table("yp_audit_event") as batch_op:
        batch_op.drop_column("details")
        batch_op.drop_column("resource_id")
        batch_op.drop_column("resource_type")
        batch_op.drop_column("tenant_id")

    # 恢复 yp_auth_session
    op.drop_index(op.f("ix_yp_auth_session_active_tenant_id"), table_name="yp_auth_session")
    with op.batch_alter_table("yp_auth_session") as batch_op:
        batch_op.drop_column("locked_tenant_id")
        batch_op.drop_column("active_tenant_id")

    # 恢复 yp_admin
    with op.batch_alter_table("yp_admin") as batch_op:
        batch_op.alter_column("password", existing_type=sa.String(length=255), nullable=False)

    # 删除 10 张新增表
    op.drop_index(
        "uq_yp_mcp_user_credential_tenant_conn_user",
        table_name="yp_mcp_user_credential",
        sqlite_where=sa.text("is_deleted = 0"),
        postgresql_where=sa.text("is_deleted = 0"),
    )
    op.drop_index(op.f("ix_yp_mcp_user_credential_user_id"), table_name="yp_mcp_user_credential")
    op.drop_index(op.f("ix_yp_mcp_user_credential_tenant_id"), table_name="yp_mcp_user_credential")
    op.drop_index(op.f("ix_yp_mcp_user_credential_connection_id"), table_name="yp_mcp_user_credential")
    op.drop_table("yp_mcp_user_credential")

    op.drop_index(op.f("ix_yp_approval_ticket_tenant_id"), table_name="yp_approval_ticket")
    op.drop_index(op.f("ix_yp_approval_ticket_requester_user_id"), table_name="yp_approval_ticket")
    op.drop_index("ix_yp_approval_ticket_pending_org", table_name="yp_approval_ticket")
    op.drop_table("yp_approval_ticket")

    op.drop_index(
        "uq_yp_resource_grant_tenant_active",
        table_name="yp_resource_grant",
        sqlite_where=sa.text("tenant_id IS NOT NULL AND is_deleted = 0"),
        postgresql_where=sa.text("tenant_id IS NOT NULL AND is_deleted = 0"),
    )
    op.drop_index(
        "uq_yp_resource_grant_platform_active",
        table_name="yp_resource_grant",
        sqlite_where=sa.text("tenant_id IS NULL AND is_deleted = 0"),
        postgresql_where=sa.text("tenant_id IS NULL AND is_deleted = 0"),
    )
    op.drop_index(op.f("ix_yp_resource_grant_tenant_id"), table_name="yp_resource_grant")
    op.drop_index(op.f("ix_yp_resource_grant_source_ticket_id"), table_name="yp_resource_grant")
    op.drop_index("ix_yp_resource_grant_resource", table_name="yp_resource_grant")
    op.drop_index("ix_yp_resource_grant_principal_lookup", table_name="yp_resource_grant")
    op.drop_table("yp_resource_grant")

    op.drop_index(
        "uq_yp_role_binding_tuple_active",
        table_name="yp_role_binding",
        sqlite_where=sa.text("is_deleted = 0"),
        postgresql_where=sa.text("is_deleted = 0"),
    )
    op.drop_index(op.f("ix_yp_role_binding_tenant_id"), table_name="yp_role_binding")
    op.drop_index(op.f("ix_yp_role_binding_subject_id"), table_name="yp_role_binding")
    op.drop_index(op.f("ix_yp_role_binding_role_id"), table_name="yp_role_binding")
    op.drop_table("yp_role_binding")

    op.drop_index(
        "uq_yp_role_tenant_code_active",
        table_name="yp_role",
        sqlite_where=sa.text("tenant_id IS NOT NULL AND is_deleted = 0"),
        postgresql_where=sa.text("tenant_id IS NOT NULL AND is_deleted = 0"),
    )
    op.drop_index(
        "uq_yp_role_builtin_code_active",
        table_name="yp_role",
        sqlite_where=sa.text("tenant_id IS NULL AND is_deleted = 0"),
        postgresql_where=sa.text("tenant_id IS NULL AND is_deleted = 0"),
    )
    op.drop_index(op.f("ix_yp_role_tenant_id"), table_name="yp_role")
    op.drop_table("yp_role")

    op.drop_index(
        "uq_yp_external_identity_tenant_sub_active",
        table_name="yp_external_identity",
        sqlite_where=sa.text("tenant_id IS NOT NULL AND is_deleted = 0"),
        postgresql_where=sa.text("tenant_id IS NOT NULL AND is_deleted = 0"),
    )
    op.drop_index(
        "uq_yp_external_identity_platform_sub_active",
        table_name="yp_external_identity",
        sqlite_where=sa.text("tenant_id IS NULL AND is_deleted = 0"),
        postgresql_where=sa.text("tenant_id IS NULL AND is_deleted = 0"),
    )
    op.drop_index(op.f("ix_yp_external_identity_user_id"), table_name="yp_external_identity")
    op.drop_index(op.f("ix_yp_external_identity_tenant_id"), table_name="yp_external_identity")
    op.drop_table("yp_external_identity")

    op.drop_index(
        "uq_yp_member_org_aff_single_primary",
        table_name="yp_member_org_affiliation",
        sqlite_where=sa.text("is_primary = 1 AND is_deleted = 0"),
        postgresql_where=sa.text("is_primary IS TRUE AND is_deleted = 0"),
    )
    op.drop_index(
        "uq_yp_member_org_aff_pair_active",
        table_name="yp_member_org_affiliation",
        sqlite_where=sa.text("is_deleted = 0"),
        postgresql_where=sa.text("is_deleted = 0"),
    )
    op.drop_index(op.f("ix_yp_member_org_affiliation_user_id"), table_name="yp_member_org_affiliation")
    op.drop_index(op.f("ix_yp_member_org_affiliation_tenant_id"), table_name="yp_member_org_affiliation")
    op.drop_index(op.f("ix_yp_member_org_affiliation_org_unit_id"), table_name="yp_member_org_affiliation")
    op.drop_table("yp_member_org_affiliation")

    op.drop_index(
        "uq_yp_tenant_member_tenant_user_active",
        table_name="yp_tenant_member",
        sqlite_where=sa.text("is_deleted = 0"),
        postgresql_where=sa.text("is_deleted = 0"),
    )
    op.drop_index(
        "uq_yp_tenant_member_tenant_emp_active",
        table_name="yp_tenant_member",
        sqlite_where=sa.text("employee_no IS NOT NULL AND is_deleted = 0"),
        postgresql_where=sa.text("employee_no IS NOT NULL AND is_deleted = 0"),
    )
    op.drop_index(op.f("ix_yp_tenant_member_user_id"), table_name="yp_tenant_member")
    op.drop_index(op.f("ix_yp_tenant_member_tenant_id"), table_name="yp_tenant_member")
    op.drop_table("yp_tenant_member")

    op.drop_index(
        "uq_yp_org_unit_tenant_ext_active",
        table_name="yp_org_unit",
        sqlite_where=sa.text("external_id IS NOT NULL AND is_deleted = 0"),
        postgresql_where=sa.text("external_id IS NOT NULL AND is_deleted = 0"),
    )
    op.drop_index(
        "uq_yp_org_unit_tenant_code_active",
        table_name="yp_org_unit",
        sqlite_where=sa.text("is_deleted = 0"),
        postgresql_where=sa.text("is_deleted = 0"),
    )
    op.drop_index("ix_yp_org_unit_tenant_path", table_name="yp_org_unit", postgresql_ops={"path": "varchar_pattern_ops"})
    op.drop_index(op.f("ix_yp_org_unit_tenant_id"), table_name="yp_org_unit")
    op.drop_index(op.f("ix_yp_org_unit_parent_id"), table_name="yp_org_unit")
    op.drop_table("yp_org_unit")

    op.drop_index(
        "uq_yp_tenant_slug_active",
        table_name="yp_tenant",
        sqlite_where=sa.text("is_deleted = 0"),
        postgresql_where=sa.text("is_deleted = 0"),
    )
    op.drop_table("yp_tenant")
