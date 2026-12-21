# -*- coding: utf-8 -*-
"""Pydantic AI ModelProfile 能力基线、Skill 自动跟随与资产双态发布模型迁移。

Revision ID: 011
Revises: 010
Create Date: 2026-12-17 12:50:00
"""

from collections.abc import Sequence
from datetime import datetime
from decimal import Decimal
from zoneinfo import ZoneInfo

import sqlalchemy as sa
from alembic import op

from app.models.base import ShanghaiDateTime

revision: str = "011"
down_revision: str | Sequence[str] | None = "010"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None

_SHANGHAI_TZ = ZoneInfo("Asia/Shanghai")

_DUAL_RLS_MIGRATED_TABLES: tuple[str, ...] = (
    "yp_agent_config",
    "yp_mcp_connection",
    "yp_mcp_connection_tool",
    "yp_agent_mcp_connection",
    "yp_skill",
    "yp_skill_version",
    "yp_agent_skill",
)


def _now_shanghai() -> datetime:
    return datetime.now(_SHANGHAI_TZ)


def _json_safe_number(value: object) -> float | None:
    if value is None:
        return None
    if isinstance(value, Decimal):
        return float(value)
    return float(value)  # type: ignore[arg-type]


def _apply_pg_dual_rls(table_name: str) -> None:
    op.execute(f"DROP POLICY IF EXISTS {table_name}_tenant_isolation ON {table_name}")
    op.execute(f"DROP POLICY IF EXISTS {table_name}_tenant_select ON {table_name}")
    op.execute(f"DROP POLICY IF EXISTS {table_name}_tenant_insert ON {table_name}")
    op.execute(f"DROP POLICY IF EXISTS {table_name}_tenant_update ON {table_name}")
    op.execute(f"DROP POLICY IF EXISTS {table_name}_tenant_delete ON {table_name}")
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


def _apply_pg_strict_rls(table_name: str) -> None:
    op.execute(f"DROP POLICY IF EXISTS {table_name}_tenant_select ON {table_name}")
    op.execute(f"DROP POLICY IF EXISTS {table_name}_tenant_insert ON {table_name}")
    op.execute(f"DROP POLICY IF EXISTS {table_name}_tenant_update ON {table_name}")
    op.execute(f"DROP POLICY IF EXISTS {table_name}_tenant_delete ON {table_name}")
    op.execute(f"DROP POLICY IF EXISTS {table_name}_tenant_isolation ON {table_name}")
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


def _backfill_asset_publications(bind: sa.Connection) -> None:
    """无损回填既有在线资产的发布版本、发布快照与默认租户模型授权。"""
    if bind.dialect.name == "postgresql":
        bind.execute(sa.text("SELECT set_config('app.bypass_rls', 'on', true)"))

    now = _now_shanghai()

    grant_tbl = sa.table(
        "yp_resource_grant",
        sa.column("id", sa.Integer()),
        sa.column("tenant_id", sa.Integer()),
        sa.column("resource_type", sa.String()),
        sa.column("resource_id", sa.Integer()),
        sa.column("grantee_type", sa.String()),
        sa.column("grantee_id", sa.String()),
        sa.column("access_level", sa.String()),
        sa.column("policy_payload", sa.JSON()),
        sa.column("granted_by_user_id", sa.Integer()),
        sa.column("expires_at", ShanghaiDateTime(timezone=True)),
        sa.column("version", sa.Integer()),
        sa.column("create_time", ShanghaiDateTime(timezone=True)),
        sa.column("update_time", ShanghaiDateTime(timezone=True)),
        sa.column("is_deleted", sa.BigInteger()),
        sa.column("status", sa.BigInteger()),
    )

    model_tbl = sa.table(
        "yp_model_catalog",
        sa.column("id", sa.Integer()),
        sa.column("tenant_id", sa.Integer()),
        sa.column("creator_id", sa.Integer()),
        sa.column("version", sa.Integer()),
        sa.column("published_version", sa.Integer()),
        sa.column("is_deleted", sa.BigInteger()),
        sa.column("status", sa.BigInteger()),
    )

    skill_tbl = sa.table(
        "yp_skill",
        sa.column("id", sa.Integer()),
        sa.column("current_version", sa.Integer()),
        sa.column("published_version", sa.Integer()),
        sa.column("is_deleted", sa.BigInteger()),
    )

    agent_tbl = sa.table(
        "yp_agent_config",
        sa.column("id", sa.Integer()),
        sa.column("name", sa.String()),
        sa.column("description", sa.String()),
        sa.column("icon", sa.String()),
        sa.column("category", sa.String()),
        sa.column("tags", sa.JSON()),
        sa.column("system_prompt", sa.Text()),
        sa.column("welcome_message", sa.String()),
        sa.column("default_model_id", sa.Integer()),
        sa.column("summary_model_id", sa.Integer()),
        sa.column("fallback_model_ids", sa.JSON()),
        sa.column("temperature", sa.Numeric(3, 2)),
        sa.column("max_output_tokens", sa.Integer()),
        sa.column("thinking_mode", sa.String()),
        sa.column("model_timeout_seconds", sa.Integer()),
        sa.column("tool_timeout_seconds", sa.Integer()),
        sa.column("enabled", sa.Boolean()),
        sa.column("builtin_capabilities", sa.JSON()),
        sa.column("delegation_card", sa.JSON()),
        sa.column("prompt_variables", sa.JSON()),
        sa.column("version", sa.Integer()),
        sa.column("published_version", sa.Integer()),
        sa.column("published_snapshot", sa.JSON()),
        sa.column("is_deleted", sa.BigInteger()),
    )

    mcp_tbl = sa.table(
        "yp_mcp_connection",
        sa.column("id", sa.Integer()),
        sa.column("name", sa.String()),
        sa.column("config", sa.JSON()),
        sa.column("encrypted_credentials", sa.Text()),
        sa.column("enabled", sa.Boolean()),
        sa.column("share_credentials", sa.Boolean()),
        sa.column("approval_mode", sa.String()),
        sa.column("version", sa.Integer()),
        sa.column("published_version", sa.Integer()),
        sa.column("published_snapshot", sa.JSON()),
        sa.column("published_encrypted_credentials", sa.Text()),
        sa.column("is_deleted", sa.BigInteger()),
    )

    # 1. 模型目录：为在用模型回填 published_version = version，并为已有租户模型补插租户级 model 授权
    active_models = bind.execute(
        sa.select(
            model_tbl.c.id,
            model_tbl.c.tenant_id,
            model_tbl.c.creator_id,
            model_tbl.c.version,
        ).where(
            model_tbl.c.is_deleted == 0,
            model_tbl.c.status == 1,
        )
    ).fetchall()
    for model_id, tenant_id, creator_id, version in active_models:
        bind.execute(sa.update(model_tbl).where(model_tbl.c.id == model_id).values(published_version=int(version or 1)))
        if tenant_id is not None:
            existing_grant = bind.execute(
                sa.select(grant_tbl.c.id).where(
                    grant_tbl.c.tenant_id == tenant_id,
                    grant_tbl.c.resource_type == "model",
                    grant_tbl.c.resource_id == model_id,
                    grant_tbl.c.grantee_type == "tenant",
                    grant_tbl.c.grantee_id == str(tenant_id),
                    grant_tbl.c.is_deleted == 0,
                )
            ).first()
            if existing_grant is None:
                bind.execute(
                    sa.insert(grant_tbl).values(
                        tenant_id=tenant_id,
                        resource_type="model",
                        resource_id=model_id,
                        grantee_type="tenant",
                        grantee_id=str(tenant_id),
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

    def _active_granted_resource_ids(resource_type: str) -> list[int]:
        rows = bind.execute(
            sa.select(grant_tbl.c.resource_id)
            .distinct()
            .where(
                grant_tbl.c.resource_type == resource_type,
                grant_tbl.c.is_deleted == 0,
                sa.or_(grant_tbl.c.expires_at.is_(None), grant_tbl.c.expires_at > now),
            )
        ).fetchall()
        return [int(row[0]) for row in rows if row[0] is not None]

    # 2. Skill：存在活跃 ResourceGrant 时回填 published_version = current_version
    granted_skill_ids = _active_granted_resource_ids("skill")
    if granted_skill_ids:
        skill_rows = bind.execute(
            sa.select(skill_tbl.c.id, skill_tbl.c.current_version).where(
                skill_tbl.c.id.in_(granted_skill_ids),
                skill_tbl.c.is_deleted == 0,
            )
        ).fetchall()
        for skill_id, current_version in skill_rows:
            bind.execute(sa.update(skill_tbl).where(skill_tbl.c.id == skill_id).values(published_version=int(current_version or 1)))

    # 3. Agent：存在活跃 ResourceGrant 时回填 published_version = version 与基础 published_snapshot
    granted_agent_ids = _active_granted_resource_ids("agent")
    if granted_agent_ids:
        agent_rows = (
            bind.execute(
                sa.select(
                    agent_tbl.c.id,
                    agent_tbl.c.name,
                    agent_tbl.c.description,
                    agent_tbl.c.icon,
                    agent_tbl.c.category,
                    agent_tbl.c.tags,
                    agent_tbl.c.system_prompt,
                    agent_tbl.c.welcome_message,
                    agent_tbl.c.default_model_id,
                    agent_tbl.c.summary_model_id,
                    agent_tbl.c.fallback_model_ids,
                    agent_tbl.c.temperature,
                    agent_tbl.c.max_output_tokens,
                    agent_tbl.c.thinking_mode,
                    agent_tbl.c.model_timeout_seconds,
                    agent_tbl.c.tool_timeout_seconds,
                    agent_tbl.c.enabled,
                    agent_tbl.c.builtin_capabilities,
                    agent_tbl.c.delegation_card,
                    agent_tbl.c.prompt_variables,
                    agent_tbl.c.version,
                ).where(
                    agent_tbl.c.id.in_(granted_agent_ids),
                    agent_tbl.c.is_deleted == 0,
                )
            )
            .mappings()
            .all()
        )
        for row in agent_rows:
            snapshot = {
                "name": row["name"],
                "description": row["description"],
                "icon": row["icon"],
                "category": row["category"],
                "tags": list(row["tags"] or []),
                "system_prompt": row["system_prompt"] or "",
                "welcome_message": row["welcome_message"],
                "default_model_id": row["default_model_id"],
                "summary_model_id": row["summary_model_id"],
                "fallback_model_ids": list(row["fallback_model_ids"] or []),
                "temperature": _json_safe_number(row["temperature"]),
                "max_output_tokens": row["max_output_tokens"],
                "thinking_mode": row["thinking_mode"],
                "model_timeout_seconds": row["model_timeout_seconds"],
                "tool_timeout_seconds": row["tool_timeout_seconds"],
                "enabled": bool(row["enabled"]),
                "builtin_capabilities": list(row["builtin_capabilities"] or []),
                "delegation_card": dict(row["delegation_card"] or {}),
                "prompt_variables": list(row["prompt_variables"] or []),
            }
            bind.execute(
                sa.update(agent_tbl)
                .where(agent_tbl.c.id == row["id"])
                .values(
                    published_version=int(row["version"] or 1),
                    published_snapshot=snapshot,
                )
            )

    # 4. MCP 连接：存在活跃 ResourceGrant 时回填 published_version、published_snapshot 与 published_encrypted_credentials
    granted_mcp_ids = _active_granted_resource_ids("mcp_connection")
    if granted_mcp_ids:
        mcp_rows = (
            bind.execute(
                sa.select(
                    mcp_tbl.c.id,
                    mcp_tbl.c.name,
                    mcp_tbl.c.config,
                    mcp_tbl.c.encrypted_credentials,
                    mcp_tbl.c.enabled,
                    mcp_tbl.c.share_credentials,
                    mcp_tbl.c.approval_mode,
                    mcp_tbl.c.version,
                ).where(
                    mcp_tbl.c.id.in_(granted_mcp_ids),
                    mcp_tbl.c.is_deleted == 0,
                )
            )
            .mappings()
            .all()
        )
        for row in mcp_rows:
            snapshot = {
                "name": row["name"],
                "config": dict(row["config"] or {}),
                "enabled": bool(row["enabled"]),
                "share_credentials": bool(row["share_credentials"]),
                "approval_mode": row["approval_mode"],
            }
            bind.execute(
                sa.update(mcp_tbl)
                .where(mcp_tbl.c.id == row["id"])
                .values(
                    published_version=int(row["version"] or 1),
                    published_snapshot=snapshot,
                    published_encrypted_credentials=row["encrypted_credentials"],
                )
            )


def upgrade() -> None:
    bind = op.get_bind()

    # 1. yp_model_catalog：移除 verified_capabilities，新增发布态列
    with op.batch_alter_table("yp_model_catalog") as batch_op:
        batch_op.drop_column("verified_capabilities")
        batch_op.add_column(
            sa.Column(
                "published_version",
                sa.Integer(),
                nullable=True,
                comment="当前已发布对外生效的配置版本号",
            )
        )
        batch_op.add_column(
            sa.Column(
                "published_snapshot",
                sa.JSON(),
                nullable=True,
                comment="已发布对外生效的配置快照",
            )
        )

    # 2. yp_agent_config：切换为 dual 作用域，更新部分唯一索引并新增发布态列
    op.drop_index(
        "uq_yp_agent_config_system_default",
        table_name="yp_agent_config",
        sqlite_where=sa.text("is_system_default = 1 AND is_deleted = 0"),
        postgresql_where=sa.text("is_system_default IS TRUE AND is_deleted = 0"),
    )
    with op.batch_alter_table("yp_agent_config") as batch_op:
        batch_op.alter_column(
            "tenant_id",
            existing_type=sa.Integer(),
            nullable=True,
            existing_server_default=sa.text("'1'"),
            server_default=None,
            comment="所属租户 ID；空值表示平台级统发共享智能体",
        )
        batch_op.add_column(
            sa.Column(
                "published_version",
                sa.Integer(),
                nullable=True,
                comment="当前已发布对外生效的配置版本号",
            )
        )
        batch_op.add_column(
            sa.Column(
                "published_snapshot",
                sa.JSON(),
                nullable=True,
                comment="已发布对外生效的配置快照",
            )
        )
    op.create_index(
        "uq_yp_agent_config_system_default",
        "yp_agent_config",
        ["tenant_id", "owner_id", "is_system_default"],
        unique=True,
        sqlite_where=sa.text("tenant_id IS NOT NULL AND is_system_default = 1 AND is_deleted = 0"),
        postgresql_where=sa.text("tenant_id IS NOT NULL AND is_system_default IS TRUE AND is_deleted = 0"),
    )

    # 3. yp_mcp_connection / yp_mcp_connection_tool / yp_agent_mcp_connection：切换为 dual 作用域并新增发布态列
    op.drop_index(
        "uq_yp_mcp_connection_tenant_owner_name",
        table_name="yp_mcp_connection",
        sqlite_where=sa.text("is_deleted = 0"),
        postgresql_where=sa.text("is_deleted = 0"),
    )
    with op.batch_alter_table("yp_mcp_connection") as batch_op:
        batch_op.alter_column(
            "tenant_id",
            existing_type=sa.Integer(),
            nullable=True,
            existing_server_default=sa.text("'1'"),
            server_default=None,
            comment="所属租户 ID；空值表示平台级统发共享 MCP 连接",
        )
        batch_op.add_column(
            sa.Column(
                "published_version",
                sa.Integer(),
                nullable=True,
                comment="当前已发布对外生效的配置版本号",
            )
        )
        batch_op.add_column(
            sa.Column(
                "published_snapshot",
                sa.JSON(),
                nullable=True,
                comment="已发布对外生效的非敏感配置与工具策略快照",
            )
        )
        batch_op.add_column(
            sa.Column(
                "published_encrypted_credentials",
                sa.Text(),
                nullable=True,
                comment="已发布对外生效的加密连接凭据密文",
            )
        )
    op.create_index(
        "uq_yp_mcp_connection_tenant_owner_name",
        "yp_mcp_connection",
        ["tenant_id", "owner_id", "name"],
        unique=True,
        sqlite_where=sa.text("tenant_id IS NOT NULL AND is_deleted = 0"),
        postgresql_where=sa.text("tenant_id IS NOT NULL AND is_deleted = 0"),
    )
    op.create_index(
        "uq_yp_mcp_connection_platform_owner_name",
        "yp_mcp_connection",
        ["owner_id", "name"],
        unique=True,
        sqlite_where=sa.text("tenant_id IS NULL AND is_deleted = 0"),
        postgresql_where=sa.text("tenant_id IS NULL AND is_deleted = 0"),
    )

    with op.batch_alter_table("yp_mcp_connection_tool") as batch_op:
        batch_op.alter_column(
            "tenant_id",
            existing_type=sa.Integer(),
            nullable=True,
            existing_server_default=sa.text("'1'"),
            server_default=None,
            comment="所属租户 ID；空值表示平台级统发共享 MCP 连接工具",
        )

    with op.batch_alter_table("yp_agent_mcp_connection") as batch_op:
        batch_op.alter_column(
            "tenant_id",
            existing_type=sa.Integer(),
            nullable=True,
            existing_server_default=sa.text("'1'"),
            server_default=None,
            comment="所属租户 ID；空值表示平台级统发共享智能体绑定",
        )

    # 4. yp_skill / yp_skill_version / yp_agent_skill：切换为 dual 作用域、新增 published_version 与可空 skill_version
    op.drop_index(
        "uq_yp_skill_tenant_owner_name",
        table_name="yp_skill",
        sqlite_where=sa.text("is_deleted = 0"),
        postgresql_where=sa.text("is_deleted = 0"),
    )
    with op.batch_alter_table("yp_skill") as batch_op:
        batch_op.alter_column(
            "tenant_id",
            existing_type=sa.Integer(),
            nullable=True,
            existing_server_default=sa.text("'1'"),
            server_default=None,
            comment="所属租户 ID；空值表示平台级统发共享 Skill",
        )
        batch_op.add_column(
            sa.Column(
                "published_version",
                sa.Integer(),
                nullable=True,
                comment="当前已发布核准的不可变 SkillVersion 版本号",
            )
        )
    op.create_index(
        "uq_yp_skill_tenant_owner_name",
        "yp_skill",
        ["tenant_id", "owner_id", "name"],
        unique=True,
        sqlite_where=sa.text("tenant_id IS NOT NULL AND is_deleted = 0"),
        postgresql_where=sa.text("tenant_id IS NOT NULL AND is_deleted = 0"),
    )
    op.create_index(
        "uq_yp_skill_platform_owner_name",
        "yp_skill",
        ["owner_id", "name"],
        unique=True,
        sqlite_where=sa.text("tenant_id IS NULL AND is_deleted = 0"),
        postgresql_where=sa.text("tenant_id IS NULL AND is_deleted = 0"),
    )

    with op.batch_alter_table("yp_skill_version") as batch_op:
        batch_op.alter_column(
            "tenant_id",
            existing_type=sa.Integer(),
            nullable=True,
            existing_server_default=sa.text("'1'"),
            server_default=None,
            comment="所属租户 ID；空值表示平台级统发共享 Skill 版本",
        )

    with op.batch_alter_table("yp_agent_skill") as batch_op:
        batch_op.alter_column(
            "tenant_id",
            existing_type=sa.Integer(),
            nullable=True,
            existing_server_default=sa.text("'1'"),
            server_default=None,
            comment="所属租户 ID；空值表示平台级统发共享智能体 Skill 绑定",
        )
        batch_op.alter_column(
            "skill_version",
            existing_type=sa.Integer(),
            nullable=True,
            server_default=None,
            comment="显式锁定的 Skill 版本号；空值表示自动跟随当前主体可见的最高有效版本",
        )

    # 5. PostgreSQL RLS：将 7 张表从 strict 策略切换为 dual 策略
    if bind.dialect.name == "postgresql":
        for table_name in _DUAL_RLS_MIGRATED_TABLES:
            _apply_pg_dual_rls(table_name)
        bind.execute(sa.text("SELECT set_config('app.bypass_rls', 'on', true)"))

    # 6. 存量 AgentSkill.skill_version 切换为自动跟随（NULL）
    bind.execute(sa.text("UPDATE yp_agent_skill SET skill_version = NULL"))

    # 7. 无损数据回填
    _backfill_asset_publications(bind)


def downgrade() -> None:
    bind = op.get_bind()

    if bind.dialect.name == "postgresql":
        bind.execute(sa.text("SELECT set_config('app.bypass_rls', 'on', true)"))

    # 回退前为可能存在 NULL 的 tenant_id 与 skill_version 补齐安全默认值，避免非空约束恢复失败
    bind.execute(
        sa.text(
            "UPDATE yp_agent_skill "
            "SET skill_version = COALESCE("
            "    (SELECT current_version FROM yp_skill WHERE yp_skill.id = yp_agent_skill.skill_id), "
            "    1"
            ") "
            "WHERE skill_version IS NULL"
        )
    )
    for table_name in _DUAL_RLS_MIGRATED_TABLES:
        bind.execute(sa.text(f"UPDATE {table_name} SET tenant_id = 1 WHERE tenant_id IS NULL"))

    # 1. PostgreSQL RLS：恢复 strict 策略
    if bind.dialect.name == "postgresql":
        for table_name in _DUAL_RLS_MIGRATED_TABLES:
            _apply_pg_strict_rls(table_name)

    # 2. 恢复 yp_agent_skill / yp_skill_version / yp_skill
    with op.batch_alter_table("yp_agent_skill") as batch_op:
        batch_op.alter_column(
            "skill_version",
            existing_type=sa.Integer(),
            nullable=False,
            comment="固定 Skill 版本号",
        )
        batch_op.alter_column(
            "tenant_id",
            existing_type=sa.Integer(),
            nullable=False,
            server_default="1",
            comment="所属租户 ID",
        )

    with op.batch_alter_table("yp_skill_version") as batch_op:
        batch_op.alter_column(
            "tenant_id",
            existing_type=sa.Integer(),
            nullable=False,
            server_default="1",
            comment="所属租户 ID",
        )

    op.drop_index(
        "uq_yp_skill_platform_owner_name",
        table_name="yp_skill",
        sqlite_where=sa.text("tenant_id IS NULL AND is_deleted = 0"),
        postgresql_where=sa.text("tenant_id IS NULL AND is_deleted = 0"),
    )
    op.drop_index(
        "uq_yp_skill_tenant_owner_name",
        table_name="yp_skill",
        sqlite_where=sa.text("tenant_id IS NOT NULL AND is_deleted = 0"),
        postgresql_where=sa.text("tenant_id IS NOT NULL AND is_deleted = 0"),
    )
    with op.batch_alter_table("yp_skill") as batch_op:
        batch_op.drop_column("published_version")
        batch_op.alter_column(
            "tenant_id",
            existing_type=sa.Integer(),
            nullable=False,
            server_default="1",
            comment="所属租户 ID",
        )
    op.create_index(
        "uq_yp_skill_tenant_owner_name",
        "yp_skill",
        ["tenant_id", "owner_id", "name"],
        unique=True,
        sqlite_where=sa.text("is_deleted = 0"),
        postgresql_where=sa.text("is_deleted = 0"),
    )

    # 3. 恢复 yp_agent_mcp_connection / yp_mcp_connection_tool / yp_mcp_connection
    with op.batch_alter_table("yp_agent_mcp_connection") as batch_op:
        batch_op.alter_column(
            "tenant_id",
            existing_type=sa.Integer(),
            nullable=False,
            server_default="1",
            comment="所属租户 ID",
        )

    with op.batch_alter_table("yp_mcp_connection_tool") as batch_op:
        batch_op.alter_column(
            "tenant_id",
            existing_type=sa.Integer(),
            nullable=False,
            server_default="1",
            comment="所属租户 ID",
        )

    op.drop_index(
        "uq_yp_mcp_connection_platform_owner_name",
        table_name="yp_mcp_connection",
        sqlite_where=sa.text("tenant_id IS NULL AND is_deleted = 0"),
        postgresql_where=sa.text("tenant_id IS NULL AND is_deleted = 0"),
    )
    op.drop_index(
        "uq_yp_mcp_connection_tenant_owner_name",
        table_name="yp_mcp_connection",
        sqlite_where=sa.text("tenant_id IS NOT NULL AND is_deleted = 0"),
        postgresql_where=sa.text("tenant_id IS NOT NULL AND is_deleted = 0"),
    )
    with op.batch_alter_table("yp_mcp_connection") as batch_op:
        batch_op.drop_column("published_encrypted_credentials")
        batch_op.drop_column("published_snapshot")
        batch_op.drop_column("published_version")
        batch_op.alter_column(
            "tenant_id",
            existing_type=sa.Integer(),
            nullable=False,
            server_default="1",
            comment="所属租户 ID",
        )
    op.create_index(
        "uq_yp_mcp_connection_tenant_owner_name",
        "yp_mcp_connection",
        ["tenant_id", "owner_id", "name"],
        unique=True,
        sqlite_where=sa.text("is_deleted = 0"),
        postgresql_where=sa.text("is_deleted = 0"),
    )

    # 4. 恢复 yp_agent_config
    op.drop_index(
        "uq_yp_agent_config_system_default",
        table_name="yp_agent_config",
        sqlite_where=sa.text("tenant_id IS NOT NULL AND is_system_default = 1 AND is_deleted = 0"),
        postgresql_where=sa.text("tenant_id IS NOT NULL AND is_system_default IS TRUE AND is_deleted = 0"),
    )
    with op.batch_alter_table("yp_agent_config") as batch_op:
        batch_op.drop_column("published_snapshot")
        batch_op.drop_column("published_version")
        batch_op.alter_column(
            "tenant_id",
            existing_type=sa.Integer(),
            nullable=False,
            server_default="1",
            comment="所属租户 ID",
        )
    op.create_index(
        "uq_yp_agent_config_system_default",
        "yp_agent_config",
        ["tenant_id", "owner_id", "is_system_default"],
        unique=True,
        sqlite_where=sa.text("is_system_default = 1 AND is_deleted = 0"),
        postgresql_where=sa.text("is_system_default IS TRUE AND is_deleted = 0"),
    )

    # 5. 恢复 yp_model_catalog
    with op.batch_alter_table("yp_model_catalog") as batch_op:
        batch_op.drop_column("published_snapshot")
        batch_op.drop_column("published_version")
        batch_op.add_column(
            sa.Column(
                "verified_capabilities",
                sa.JSON(),
                nullable=False,
                server_default=sa.text("'[]'"),
                comment="实际探测通过的模型能力",
            )
        )
