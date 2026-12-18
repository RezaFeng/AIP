# -*- coding: utf-8 -*-
"""幂等前向修复非超管迁移角色下 009 受 FORCE RLS 静默漏回填的向量，盘点不可证明空间配置，并同步 8 处 PG 列注释。

Revision ID: 014
Revises: 013
Create Date: 2026-12-18 23:15:00
"""

from collections.abc import Sequence

from alembic import op
import sqlalchemy as sa

from migrations.helpers import enable_pg_bypass_rls, log_unprovable_space_defaults_report

revision: str = "014"
down_revision: str | Sequence[str] | None = "013"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None

# (table_name, column_name, old_comment, new_comment)
_PG_COLUMN_COMMENTS: tuple[tuple[str, str, str, str], ...] = (
    (
        "yp_agent_mcp_connection",
        "approval_mode",
        "Agent 级别审批覆盖策略",
        "Agent 级别工具权限档位：inherit / read_only / controlled_write / auto_approve",
    ),
    (
        "yp_collab_space",
        "default_approval_policy",
        "空间默认审批策略：trigger_user / space_admin / agent_owner",
        "空间默认工具审批策略：trigger_user（仅发起人）/ space_admin（群主与管理员）/ agent_owner（AI员工所属人）",
    ),
    (
        "yp_collab_space",
        "assistant_access_tier",
        "内置群助手外部工具读写档位：read_only / controlled_write",
        "内置群助手外部工具权限档位：inherit（跟随群默认）/ read_only / controlled_write / auto_approve",
    ),
    (
        "yp_collab_space_agent",
        "access_tier",
        "单员工具读写档位：read_only / controlled_write",
        "单员工具权限档位：inherit（跟随群默认）/ read_only / controlled_write / auto_approve",
    ),
    (
        "yp_collab_space_agent",
        "approval_policy",
        "单员写操作审批策略：trigger_user / space_admin / agent_owner",
        "单员工具审批策略：inherit（跟随群默认）/ trigger_user（仅发起人）/ space_admin（群主与管理员）/ agent_owner（AI员工所属人）",
    ),
    (
        "yp_mcp_connection",
        "approval_mode",
        "连接默认工具审批策略",
        "连接允许的最高工具权限档位：read_only / controlled_write / auto_approve",
    ),
    (
        "yp_memory_evidence",
        "source_type",
        "来源类型：manual / run_message / space_message",
        "来源类型：manual / run_message / run_steering / ask_user_answer / space_message",
    ),
    (
        "yp_memory_projection",
        "embedding_json",
        "向量 JSON 数组文本；无可用向量模型时为空",
        "向量 JSON 数组文本（兼容 SQLite 与回退路径）；无可用向量模型时为空",
    ),
)


def upgrade() -> None:
    bind = op.get_bind()
    is_pg = bind.dialect.name == "postgresql"
    enable_pg_bypass_rls(bind)

    # 1. 自动且幂等修复 100% 可证明来源的 009 漏回填：
    #    009 之后运行时恒双写 embedding 与 embedding_json，embedding_json 非空而 embedding 为空必为漏回填。
    if is_pg:
        bind.execute(
            sa.text("UPDATE yp_memory_projection SET embedding = (embedding_json::text)::vector WHERE embedding_json IS NOT NULL AND embedding IS NULL")
        )
    else:
        bind.execute(sa.text("UPDATE yp_memory_projection SET embedding = embedding_json WHERE embedding_json IS NOT NULL AND embedding IS NULL"))

    # 2. 严格保护不可证明来源的空间权限与审批配置（含 005 前 tenant_id IS NULL 历史审计与无审计/建群显式选择场景）：
    #    绝不自动覆写 controlled_write / trigger_user，按租户输出核查清单交由运维确认。
    log_unprovable_space_defaults_report(bind, revision="014")

    # 3. 同步 8 处历史列注释至 ORM 元数据，使 PostgreSQL alembic check 严格零漂移。
    if is_pg:
        for table_name, col_name, _old_comment, new_comment in _PG_COLUMN_COMMENTS:
            escaped = new_comment.replace("'", "''")
            bind.execute(sa.text(f"COMMENT ON COLUMN {table_name}.{col_name} IS '{escaped}'"))


def downgrade() -> None:
    bind = op.get_bind()
    enable_pg_bypass_rls(bind)

    # 向量补齐为无损幂等数据修复，回退至升级前完整状态依赖独立备份恢复演练；此处仅对称还原 PG 列注释。
    if bind.dialect.name == "postgresql":
        for table_name, col_name, old_comment, _new_comment in reversed(_PG_COLUMN_COMMENTS):
            escaped = old_comment.replace("'", "''")
            bind.execute(sa.text(f"COMMENT ON COLUMN {table_name}.{col_name} IS '{escaped}'"))
