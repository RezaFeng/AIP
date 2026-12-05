# -*- coding: utf-8 -*-

"""增加工作区模型预算预留结算流水表与独立路由调用计数列。"""

import sqlalchemy as sa
from alembic import op

revision = "089"
down_revision = "088"
branch_labels = None
depends_on = None


def upgrade() -> None:
    """扩展工作区轮次预算表的路由计数列，并创建预留结算流水表。"""
    op.add_column("yp_workspace_turn_budget", sa.Column("max_routing_calls", sa.Integer(), server_default="8", nullable=False, comment="路由模型请求次数上限"))
    op.add_column("yp_workspace_turn_budget", sa.Column("routing_calls", sa.Integer(), server_default="0", nullable=False, comment="已预留的路由模型请求次数"))
    op.create_table(
        "yp_workspace_budget_reservation",
        sa.Column("id", sa.String(length=96), nullable=False, comment="幂等预留流水标识"),
        sa.Column("thread_id", sa.String(length=36), nullable=False, comment="主对话 ID"),
        sa.Column("turn", sa.Integer(), nullable=False, comment="主轮次序号"),
        sa.Column("run_id", sa.String(length=36), nullable=True, comment="关联运行 ID"),
        sa.Column("call_scope", sa.String(length=16), nullable=False, comment="调用阶段：routing、member 或 summary"),
        sa.Column("state", sa.String(length=24), nullable=False, comment="结算状态：pending、settled 或 finalized"),
        sa.Column("reserved_tokens", sa.BigInteger(), nullable=False, comment="预留 Token"),
        sa.Column("reserved_cost", sa.Numeric(precision=24, scale=12), nullable=False, comment="预留估算成本"),
        sa.Column("actual_tokens", sa.BigInteger(), nullable=True, comment="上游实际报告 Token"),
        sa.Column("actual_cost", sa.Numeric(precision=24, scale=12), nullable=True, comment="按实际用量重算成本"),
        sa.PrimaryKeyConstraint("id", name="pk_yp_workspace_budget_reservation"),
        comment="工作区模型调用预算预留与结算流水",
    )
    op.create_index("ix_yp_workspace_budget_reservation_run_id", "yp_workspace_budget_reservation", ["run_id"], unique=False)
    op.create_index("ix_yp_ws_budget_res_turn_state", "yp_workspace_budget_reservation", ["thread_id", "turn", "state"], unique=False)


def downgrade() -> None:
    """移除工作区预算预留流水表及路由计数列。"""
    op.drop_index("ix_yp_ws_budget_res_turn_state", table_name="yp_workspace_budget_reservation")
    op.drop_index("ix_yp_workspace_budget_reservation_run_id", table_name="yp_workspace_budget_reservation")
    op.drop_table("yp_workspace_budget_reservation")
    op.drop_column("yp_workspace_turn_budget", "routing_calls")
    op.drop_column("yp_workspace_turn_budget", "max_routing_calls")
