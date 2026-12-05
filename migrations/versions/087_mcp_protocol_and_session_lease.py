# -*- coding: utf-8 -*-

"""将 yp_run_mcp_resource 重命名为 yp_run_mcp_session_lease 并新增 UserToolVersion.output_schema。"""

from alembic import op
import sqlalchemy as sa

revision = "087"
down_revision = "086"
branch_labels = None
depends_on = None


def upgrade() -> None:
    """重命名会话租约凭单表及其索引，并为工具版本新增 output_schema 字段。"""
    op.drop_index("ix_yp_run_mcp_resource_run_id", table_name="yp_run_mcp_resource")
    op.rename_table("yp_run_mcp_resource", "yp_run_mcp_session_lease")
    op.create_index("ix_yp_run_mcp_session_lease_run_id", "yp_run_mcp_session_lease", ["run_id"], unique=False)
    op.add_column("yp_user_tool_version", sa.Column("output_schema", sa.JSON(), nullable=True, comment="MCP 工具输出 JSON Schema"))


def downgrade() -> None:
    """回退 output_schema 列并恢复 yp_run_mcp_resource 表名与索引。"""
    with op.batch_alter_table("yp_user_tool_version") as batch_op:
        batch_op.drop_column("output_schema")
    op.drop_index("ix_yp_run_mcp_session_lease_run_id", table_name="yp_run_mcp_session_lease")
    op.rename_table("yp_run_mcp_session_lease", "yp_run_mcp_resource")
    op.create_index("ix_yp_run_mcp_resource_run_id", "yp_run_mcp_resource", ["run_id"], unique=False)
