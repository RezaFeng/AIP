# -*- coding: utf-8 -*-
"""新增有副作用工具操作记录表 yp_run_tool_action、恢复查询索引与 PostgreSQL 严格行级安全策略（Stage 2C）。

Revision ID: 015
Revises: 014
Create Date: 2026-12-19 02:00:00
"""

from collections.abc import Sequence

from alembic import op
import sqlalchemy as sa

from app.models.base import ShanghaiDateTime
from migrations.helpers import enable_pg_bypass_rls

revision: str = "015"
down_revision: str | Sequence[str] | None = "014"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None

_TABLE_NAME = "yp_run_tool_action"


def upgrade() -> None:
    bind = op.get_bind()
    is_pg = bind.dialect.name == "postgresql"
    enable_pg_bypass_rls(bind)

    op.create_table(
        _TABLE_NAME,
        sa.Column("id", sa.String(length=36), nullable=False, comment="稳定业务操作记录 ID（幂等键）"),
        sa.Column("tenant_id", sa.Integer(), server_default="1", nullable=False, comment="所属租户 ID"),
        sa.Column("run_id", sa.String(length=36), nullable=False, comment="所属运行 ID"),
        sa.Column("committed_step_id", sa.String(length=64), nullable=False, comment="已提交计划步骤快照 ID"),
        sa.Column("step_seq", sa.Integer(), nullable=False, comment="计划步骤内动作序号（区分同参多次有意动作）"),
        sa.Column("tool_call_id", sa.String(length=128), nullable=False, comment="模型工具调用关联 ID"),
        sa.Column("event_id", sa.String(length=64), nullable=True, comment="关联运行事件 ID 或序号标识"),
        sa.Column("tool_name", sa.String(length=128), nullable=False, comment="规范化工具名称"),
        sa.Column("tool_version", sa.String(length=128), nullable=True, comment="工具绑定版本标识"),
        sa.Column("args_digest", sa.String(length=64), nullable=False, comment="规范化入参 SHA-256 摘要"),
        sa.Column("auth_ref", sa.String(length=128), nullable=True, comment="授权决策或人工审批证据引用标识"),
        sa.Column("effect", sa.String(length=16), nullable=False, comment="工具副作用类型：read / write"),
        sa.Column("recovery", sa.String(length=16), nullable=False, comment="工具恢复策略：safe / idempotent / compensated / manual"),
        sa.Column(
            "state",
            sa.String(length=24),
            server_default="prepared",
            nullable=False,
            comment="操作状态机：prepared / waiting_approval / authorized / rejected / dispatching / succeeded / failed / unknown",
        ),
        sa.Column(
            "failure_disposition",
            sa.String(length=32),
            nullable=True,
            comment="失败归因分类：not_sent（确认未发送）/ remote_persistent_failure（远端持久失败）/ uncertain（不确定）",
        ),
        sa.Column(
            "dispatch_epoch",
            sa.Integer(),
            server_default="0",
            nullable=False,
            comment="取得本地派发权的执行世代号（与 AgentRun.lease_epoch 对齐）",
        ),
        sa.Column("dispatch_worker_id", sa.String(length=36), nullable=True, comment="取得本地派发权的 Worker 实例 ID"),
        sa.Column("dispatch_attempt_token", sa.String(length=36), nullable=True, comment="取得本地派发权的执行租约令牌"),
        sa.Column(
            "external_receipt",
            sa.JSON(none_as_null=True),
            nullable=True,
            comment="外部系统回执、幂等收据或迟到旧尝试提交的待核实证据",
        ),
        sa.Column(
            "result_ref",
            sa.JSON(none_as_null=True),
            nullable=True,
            comment="结果载荷或产物引用快照（供恢复重放按序补齐协议消息）",
        ),
        sa.Column("dispatched_at", ShanghaiDateTime(), nullable=True, comment="原子转入 dispatching 发起 I/O 前的时间"),
        sa.Column("finished_at", ShanghaiDateTime(), nullable=True, comment="进入终态或完成人工对账的时间"),
        sa.Column("version", sa.Integer(), server_default="1", nullable=False, comment="并发 CAS 乐观锁版本号"),
        sa.Column("create_time", ShanghaiDateTime(), nullable=False, comment="创建时间"),
        sa.Column("update_time", ShanghaiDateTime(), nullable=False, comment="更新时间"),
        sa.Column("is_deleted", sa.BigInteger(), nullable=True, comment="逻辑删除标识"),
        sa.Column("status", sa.BigInteger(), nullable=True, comment="状态(通用字段)"),
        sa.PrimaryKeyConstraint("id"),
        sa.UniqueConstraint("tenant_id", "run_id", "committed_step_id", "step_seq", name="uq_yp_run_tool_action_step_seq"),
        comment="有副作用工具操作记录表",
    )
    op.create_index(op.f("ix_yp_run_tool_action_tenant_id"), _TABLE_NAME, ["tenant_id"], unique=False)
    op.create_index(op.f("ix_yp_run_tool_action_run_id"), _TABLE_NAME, ["run_id"], unique=False)
    op.create_index("ix_yp_run_tool_action_run_step", _TABLE_NAME, ["run_id", "committed_step_id", "step_seq"], unique=False)
    op.create_index("ix_yp_run_tool_action_tenant_state", _TABLE_NAME, ["tenant_id", "state", "update_time"], unique=False)
    op.create_index("ix_yp_run_tool_action_run_call", _TABLE_NAME, ["run_id", "tool_call_id"], unique=False)

    if is_pg:
        op.execute(f"ALTER TABLE {_TABLE_NAME} ENABLE ROW LEVEL SECURITY")
        op.execute(f"ALTER TABLE {_TABLE_NAME} FORCE ROW LEVEL SECURITY")
        op.execute(
            f"""CREATE POLICY {_TABLE_NAME}_tenant_isolation ON {_TABLE_NAME}
            USING (
                current_setting('app.bypass_rls', true) = 'on'
                OR tenant_id = NULLIF(current_setting('app.current_tenant_id', true), '')::integer
            )
            WITH CHECK (
                current_setting('app.bypass_rls', true) = 'on'
                OR tenant_id = NULLIF(current_setting('app.current_tenant_id', true), '')::integer
            )"""
        )


def downgrade() -> None:
    bind = op.get_bind()
    is_pg = bind.dialect.name == "postgresql"
    enable_pg_bypass_rls(bind)

    if is_pg:
        op.execute(f"DROP POLICY IF EXISTS {_TABLE_NAME}_tenant_isolation ON {_TABLE_NAME}")
        op.execute(f"ALTER TABLE {_TABLE_NAME} NO FORCE ROW LEVEL SECURITY")
        op.execute(f"ALTER TABLE {_TABLE_NAME} DISABLE ROW LEVEL SECURITY")

    op.drop_index("ix_yp_run_tool_action_run_call", table_name=_TABLE_NAME)
    op.drop_index("ix_yp_run_tool_action_tenant_state", table_name=_TABLE_NAME)
    op.drop_index("ix_yp_run_tool_action_run_step", table_name=_TABLE_NAME)
    op.drop_index(op.f("ix_yp_run_tool_action_run_id"), table_name=_TABLE_NAME)
    op.drop_index(op.f("ix_yp_run_tool_action_tenant_id"), table_name=_TABLE_NAME)
    op.drop_table(_TABLE_NAME)
