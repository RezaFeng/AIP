# -*- coding: utf-8 -*-

"""移除全部金额预算、价格单价与费用估算字段。"""

import sqlalchemy as sa
from alembic import op

revision = "097"
down_revision = "096"
branch_labels = None
depends_on = None


def upgrade() -> None:
    """删除模型价格、Agent/Run 费用预算、调用成本及知识库费用预算列。"""
    with op.batch_alter_table("yp_model_catalog") as batch_op:
        batch_op.drop_column("price_currency")
        batch_op.drop_column("output_price")
        batch_op.drop_column("input_price")

    with op.batch_alter_table("yp_agent_config") as batch_op:
        batch_op.drop_column("max_estimated_cost")

    with op.batch_alter_table("yp_agent_run") as batch_op:
        batch_op.drop_column("cost_currency")
        batch_op.drop_column("cost_output_price")
        batch_op.drop_column("cost_input_price")
        batch_op.drop_column("estimated_cost")
        batch_op.drop_column("max_estimated_cost")

    with op.batch_alter_table("yp_model_call_record") as batch_op:
        batch_op.drop_column("price_currency")
        batch_op.drop_column("estimated_cost")

    with op.batch_alter_table("yp_knowledge_base") as batch_op:
        batch_op.drop_column("processing_cost_budget")
        batch_op.drop_column("embedding_cost_budget")

    with op.batch_alter_table("yp_knowledge_job") as batch_op:
        batch_op.drop_column("processing_estimated_cost")
        batch_op.drop_column("estimated_cost")


def downgrade() -> None:
    """恢复模型价格、Agent/Run 费用预算、调用成本及知识库费用预算列。"""
    with op.batch_alter_table("yp_knowledge_job") as batch_op:
        batch_op.add_column(sa.Column("estimated_cost", sa.Numeric(18, 6), nullable=True, comment="已报告输入用量对应的估算费用"))
        batch_op.add_column(sa.Column("processing_estimated_cost", sa.Numeric(18, 6), nullable=True, comment="加工模型累计已报告用量的估算费用"))

    with op.batch_alter_table("yp_knowledge_base") as batch_op:
        batch_op.add_column(sa.Column("embedding_cost_budget", sa.Numeric(18, 6), nullable=True, comment="单次构建的嵌入估算费用上限"))
        batch_op.add_column(sa.Column("processing_cost_budget", sa.Numeric(18, 6), nullable=True, comment="单次构建加工估算费用上限，按模型币种"))

    with op.batch_alter_table("yp_model_call_record") as batch_op:
        batch_op.add_column(sa.Column("estimated_cost", sa.Numeric(24, 12), nullable=True, comment="估算调用成本"))
        batch_op.add_column(sa.Column("price_currency", sa.String(3), nullable=True, comment="估算成本币种"))

    with op.batch_alter_table("yp_agent_run") as batch_op:
        batch_op.add_column(sa.Column("max_estimated_cost", sa.Numeric(18, 6), nullable=True, comment="本次运行估算成本上限"))
        batch_op.add_column(
            sa.Column("estimated_cost", sa.Numeric(24, 12), nullable=False, server_default="0", comment="启用预算时的累计估算成本"),
        )
        batch_op.add_column(sa.Column("cost_input_price", sa.Numeric(14, 6), nullable=True, comment="创建运行时每百万输入 Token 价格"))
        batch_op.add_column(sa.Column("cost_output_price", sa.Numeric(14, 6), nullable=True, comment="创建运行时每百万输出 Token 价格"))
        batch_op.add_column(sa.Column("cost_currency", sa.String(3), nullable=True, comment="创建运行时价格币种"))

    with op.batch_alter_table("yp_agent_config") as batch_op:
        batch_op.add_column(sa.Column("max_estimated_cost", sa.Numeric(18, 6), nullable=True, comment="每轮估算成本上限"))

    with op.batch_alter_table("yp_model_catalog") as batch_op:
        batch_op.add_column(sa.Column("input_price", sa.Numeric(14, 6), nullable=True, comment="每百万输入 Token 价格"))
        batch_op.add_column(sa.Column("output_price", sa.Numeric(14, 6), nullable=True, comment="每百万输出 Token 价格"))
        batch_op.add_column(sa.Column("price_currency", sa.String(3), nullable=False, server_default="USD", comment="价格币种 ISO 4217 代码"))
