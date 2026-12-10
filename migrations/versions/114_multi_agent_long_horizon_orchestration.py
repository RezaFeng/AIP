"""引入长程多智能体编排字段：AgentRun.workspace_mode 与 pending_steering_messages。

Revision ID: 114
Revises: 113
Create Date: 2026-12-10 22:30:00
"""

from alembic import op
import sqlalchemy as sa

revision = "114"
down_revision = "113"
branch_labels = None
depends_on = None


def upgrade() -> None:
    with op.batch_alter_table("yp_agent_run") as batch_op:
        batch_op.add_column(
            sa.Column(
                "workspace_mode",
                sa.String(length=16),
                nullable=False,
                server_default="shared",
                comment="子代理或运行工作区权限与隔离模式（shared/readonly/isolated）",
            )
        )
        batch_op.add_column(
            sa.Column(
                "pending_steering_messages",
                sa.JSON(),
                nullable=False,
                server_default=sa.text("'[]'"),
                comment="运行期间用户追加的待注入引导消息队列",
            )
        )


def downgrade() -> None:
    with op.batch_alter_table("yp_agent_run") as batch_op:
        batch_op.drop_column("pending_steering_messages")
        batch_op.drop_column("workspace_mode")
