# -*- coding: utf-8 -*-
"""幂等前向修复非超管迁移角色下 008/009 受 FORCE RLS 静默漏回填的可证明历史默认值，并同步 8 处 PG 列注释。

Revision ID: 014
Revises: 013
Create Date: 2026-12-18 23:15:00
"""

from collections.abc import Sequence
from datetime import datetime
import hashlib

from alembic import op
import sqlalchemy as sa

from app.models.base import TZ, ShanghaiDateTime

revision: str = "014"
down_revision: str | Sequence[str] | None = "013"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None

# 004（单员审批默认切 inherit）与 008（存量默认值回填）发布时间界线（上海时间）
_CUTOFF_004_APPROVAL_INHERIT = datetime(2026, 12, 15, 13, 30, 0, tzinfo=TZ)
_CUTOFF_008_SPACE_BACKFILL = datetime(2026, 12, 16, 9, 50, 0, tzinfo=TZ)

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


def _enable_pg_bypass_rls(bind: sa.Connection) -> None:
    if bind.dialect.name == "postgresql":
        bind.execute(sa.text("SELECT set_config('app.bypass_rls', 'on', true)"))


def upgrade() -> None:
    bind = op.get_bind()
    is_pg = bind.dialect.name == "postgresql"
    _enable_pg_bypass_rls(bind)

    # 1. 修复 009 遗漏：009 之后运行时双写 embedding 与 embedding_json，
    #    embedding_json 非空而 embedding 为空可 100% 证明为历史漏回填，幂等无损补齐。
    if is_pg:
        bind.execute(
            sa.text("UPDATE yp_memory_projection SET embedding = (embedding_json::text)::vector WHERE embedding_json IS NOT NULL AND embedding IS NULL")
        )
    else:
        bind.execute(sa.text("UPDATE yp_memory_projection SET embedding = embedding_json WHERE embedding_json IS NOT NULL AND embedding IS NULL"))

    # 2. 修复 008 遗漏（yp_collab_space.assistant_access_tier）：
    #    自 003 起创建空间固定写入 inherit，仅显式更新群助手会写入 action='space.assistant.updated' + subject_hash=sha256(space.id) 审计事件；
    #    因此仅修复早于 008 且从未显式修改过群助手配置的 controlled_write 记录，保护用户显式配置。
    candidate_spaces = bind.execute(
        sa.text("SELECT id, tenant_id FROM yp_collab_space WHERE assistant_access_tier = 'controlled_write' AND create_time < :cutoff_008").bindparams(
            sa.bindparam("cutoff_008", value=_CUTOFF_008_SPACE_BACKFILL, type_=ShanghaiDateTime())
        )
    ).fetchall()
    if candidate_spaces:
        audited_keys = {
            (row[0], row[1])
            for row in bind.execute(
                sa.text("SELECT tenant_id, subject_hash FROM yp_audit_event WHERE action = 'space.assistant.updated' AND subject_hash IS NOT NULL")
            ).fetchall()
        }
        for space_id, tenant_id in candidate_spaces:
            digest = hashlib.sha256(str(space_id).encode()).hexdigest()
            if (tenant_id, digest) in audited_keys:
                continue
            bind.execute(
                sa.text("UPDATE yp_collab_space SET assistant_access_tier = 'inherit' WHERE id = :id"),
                {"id": space_id},
            )

    # 3. 修复 008 遗漏（yp_collab_space_agent.approval_policy）：
    #    004 之前不存在 inherit 选项，默认必为 trigger_user；004 之后用户可显式选填 trigger_user。
    #    仅修复早于 004 且创建后未被修改（update_time <= create_time）的历史默认记录，保护显式配置。
    bind.execute(
        sa.text(
            "UPDATE yp_collab_space_agent "
            "SET approval_policy = 'inherit' "
            "WHERE approval_policy = 'trigger_user' "
            "  AND create_time < :cutoff_004 "
            "  AND update_time <= create_time"
        ).bindparams(sa.bindparam("cutoff_004", value=_CUTOFF_004_APPROVAL_INHERIT, type_=ShanghaiDateTime()))
    )

    # 4. 同步 8 处历史列注释至 ORM 元数据，使 PostgreSQL alembic check 严格零漂移。
    if is_pg:
        for table_name, col_name, _old_comment, new_comment in _PG_COLUMN_COMMENTS:
            escaped = new_comment.replace("'", "''")
            bind.execute(sa.text(f"COMMENT ON COLUMN {table_name}.{col_name} IS '{escaped}'"))


def downgrade() -> None:
    bind = op.get_bind()
    _enable_pg_bypass_rls(bind)

    # 无损数据修复保持幂等安全空操作，仅还原 PG 列注释以保证降级往返与历史结构一致。
    if bind.dialect.name == "postgresql":
        for table_name, col_name, old_comment, _new_comment in reversed(_PG_COLUMN_COMMENTS):
            escaped = old_comment.replace("'", "''")
            bind.execute(sa.text(f"COMMENT ON COLUMN {table_name}.{col_name} IS '{escaped}'"))
