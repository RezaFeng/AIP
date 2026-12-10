"""统一普通会话与多 Agent 编排对话模型，彻底移除 Workflow、旧编排表与废弃列。

Revision ID: 107
Revises: 106
Create Date: 2026-12-10 10:30:00
"""

from alembic import op
import sqlalchemy as sa

revision = "107"
down_revision = "106"
branch_labels = None
depends_on = None


def upgrade() -> None:
    # 1. 清理孤立的旧编排运行及其关联子表记录
    op.execute(
        sa.text(
            "DELETE FROM yp_agent_run_event WHERE run_id IN "
            "(SELECT id FROM yp_agent_run WHERE session_id IS NULL AND orchestration_thread_id IS NOT NULL)"
        )
    )
    op.execute(
        sa.text(
            "DELETE FROM yp_agent_run_event_seq WHERE run_id IN "
            "(SELECT id FROM yp_agent_run WHERE session_id IS NULL AND orchestration_thread_id IS NOT NULL)"
        )
    )
    op.execute(
        sa.text(
            "DELETE FROM yp_agent_run_message WHERE run_id IN "
            "(SELECT id FROM yp_agent_run WHERE session_id IS NULL AND orchestration_thread_id IS NOT NULL)"
        )
    )
    op.execute(
        sa.text(
            "DELETE FROM yp_run_interrupt WHERE run_id IN "
            "(SELECT id FROM yp_agent_run WHERE session_id IS NULL AND orchestration_thread_id IS NOT NULL)"
        )
    )
    op.execute(
        sa.text(
            "DELETE FROM yp_run_skill WHERE run_id IN "
            "(SELECT id FROM yp_agent_run WHERE session_id IS NULL AND orchestration_thread_id IS NOT NULL)"
        )
    )
    op.execute(
        sa.text("DELETE FROM yp_agent_run WHERE session_id IS NULL AND orchestration_thread_id IS NOT NULL")
    )
    op.execute(
        sa.text("DELETE FROM yp_sandbox_lease WHERE session_id IS NULL AND orchestration_thread_id IS NOT NULL")
    )

    # 2. 删除废弃表：Workflow 与独立编排表
    op.drop_index("ix_yp_workflow_owner_id", table_name="yp_workflow")
    op.drop_table("yp_workflow")

    op.drop_index("ix_yp_orch_event_thread_id_pk", table_name="yp_orchestration_event")
    op.drop_table("yp_orchestration_event")

    op.drop_index("ix_yp_orch_turn_coordination", table_name="yp_orchestration_turn")
    op.drop_table("yp_orchestration_turn")

    op.drop_table("yp_orchestration_agent_lane")

    op.drop_index("ix_yp_orchestration_thread_deleted_purge", table_name="yp_orchestration_thread")
    op.drop_index("ix_yp_orchestration_thread_owner_list", table_name="yp_orchestration_thread")
    op.drop_index("ix_yp_orchestration_thread_owner_id", table_name="yp_orchestration_thread")
    op.drop_table("yp_orchestration_thread")

    # 3. 统一 AgentSession：agent_id 允许为空（通用对话）并补充列表索引
    with op.batch_alter_table("yp_agent_session") as batch_op:
        batch_op.alter_column("agent_id", existing_type=sa.Integer(), nullable=True)
        batch_op.create_index(
            "ix_yp_agent_session_owner_list",
            ["owner_id", "is_deleted", "archived", "update_time", "id"],
            unique=False,
        )

    # 4. 精简 AgentRun：移除旧编排与工作流列，补充会话主轮次分页索引
    with op.batch_alter_table("yp_agent_run") as batch_op:
        batch_op.drop_index("ix_yp_agent_run_orch_thread_turn")
        batch_op.drop_index("uq_yp_agent_run_predecessor")
        batch_op.drop_index("ix_yp_agent_run_orchestration_thread_id")
        batch_op.drop_column("source_run_ids")
        batch_op.drop_column("predecessor_run_id")
        batch_op.drop_column("step_index")
        batch_op.drop_column("turn_seq")
        batch_op.drop_column("orchestration_thread_id")
        batch_op.create_index(
            "ix_yp_agent_run_session_parent_created",
            ["session_id", "parent_run_id", "create_time", "id"],
            unique=False,
        )

    # 5. 精简 SandboxLease：统一仅保留 session_id
    with op.batch_alter_table("yp_sandbox_lease") as batch_op:
        batch_op.drop_index("ix_yp_sandbox_lease_orchestration_thread_id")
        batch_op.drop_column("orchestration_thread_id")

    # 6. 清理 AgentConfig.workspace_aliases
    with op.batch_alter_table("yp_agent_config") as batch_op:
        batch_op.drop_column("workspace_aliases")


def downgrade() -> None:
    with op.batch_alter_table("yp_agent_config") as batch_op:
        batch_op.add_column(
            sa.Column("workspace_aliases", sa.JSON(none_as_null=True), nullable=True, comment="用于工作区匹配的智能体别名")
        )

    with op.batch_alter_table("yp_sandbox_lease") as batch_op:
        batch_op.add_column(
            sa.Column("orchestration_thread_id", sa.String(length=36), nullable=True, comment="关联多 Agent 编排对话 ID")
        )
        batch_op.create_index("ix_yp_sandbox_lease_orchestration_thread_id", ["orchestration_thread_id"], unique=False)

    with op.batch_alter_table("yp_agent_run") as batch_op:
        batch_op.drop_index("ix_yp_agent_run_session_parent_created")
        batch_op.add_column(
            sa.Column("orchestration_thread_id", sa.String(length=36), nullable=True, comment="所属多 Agent 编排对话 ID")
        )
        batch_op.add_column(
            sa.Column("turn_seq", sa.Integer(), nullable=True, comment="所属编排对话中的单调轮次序号")
        )
        batch_op.add_column(
            sa.Column("step_index", sa.Integer(), nullable=True, comment="顺序编排或工作流步骤序号")
        )
        batch_op.add_column(
            sa.Column("predecessor_run_id", sa.String(length=36), nullable=True, comment="需要成功完成的前序运行 ID")
        )
        batch_op.add_column(
            sa.Column("source_run_ids", sa.JSON(none_as_null=True), nullable=True, comment="授权交付资料的来源运行 ID 列表")
        )
        batch_op.create_index("ix_yp_agent_run_orchestration_thread_id", ["orchestration_thread_id"], unique=False)
        batch_op.create_index("uq_yp_agent_run_predecessor", ["predecessor_run_id"], unique=True)
        batch_op.create_index("ix_yp_agent_run_orch_thread_turn", ["orchestration_thread_id", "turn_seq"], unique=False)

    with op.batch_alter_table("yp_agent_session") as batch_op:
        batch_op.drop_index("ix_yp_agent_session_owner_list")
        batch_op.alter_column("agent_id", existing_type=sa.Integer(), nullable=False)

    op.create_table(
        "yp_orchestration_thread",
        sa.Column("id", sa.String(length=36), nullable=False, comment="编排主对话 ID"),
        sa.Column("owner_id", sa.Integer(), nullable=False, comment="编排主对话所属用户 ID"),
        sa.Column("title", sa.String(length=128), nullable=False, comment="编排主对话标题"),
        sa.Column("title_pending", sa.Boolean(), nullable=False, comment="是否等待首轮生成标题"),
        sa.Column("archived", sa.Boolean(), nullable=False, comment="是否归档"),
        sa.Column("is_deleted", sa.Integer(), nullable=False, comment="逻辑删除标记"),
        sa.Column("model_id", sa.Integer(), nullable=True, comment="默认对话与主控编排模型 ID"),
        sa.Column("version", sa.Integer(), nullable=False, comment="线程元数据与提交并发版本"),
        sa.Column("turn_seq", sa.Integer(), server_default="0", nullable=False, comment="已分配的最大单调轮次序号"),
        sa.Column("checkpoint_thread_id", sa.String(length=36), nullable=False, comment="主控编排专属检查点线程 ID"),
        sa.Column("committed_checkpoint_id", sa.String(length=128), nullable=True, comment="主控编排最近成功提交的检查点 ID"),
        sa.Column("approval_policy", sa.JSON(), nullable=True, comment="编排对话批准的 MCP 工具放行策略"),
        sa.Column("approval_policy_version", sa.Integer(), server_default="1", nullable=False, comment="审批放行策略并发版本"),
        sa.Column("deleted_at", sa.DateTime(timezone=True), nullable=True, comment="逻辑删除时间"),
        sa.Column("purged_at", sa.DateTime(timezone=True), nullable=True, comment="关联轮次与事件物理清理时间"),
        sa.Column("updated_at", sa.DateTime(timezone=True), nullable=False, comment="最近更新时间"),
        sa.PrimaryKeyConstraint("id"),
        sa.UniqueConstraint("checkpoint_thread_id", name="uq_yp_orch_thread_checkpoint_tid"),
        comment="多 Agent 编排对话主线程",
    )
    op.create_index("ix_yp_orchestration_thread_owner_id", "yp_orchestration_thread", ["owner_id"], unique=False)
    op.create_index(
        "ix_yp_orchestration_thread_owner_list",
        "yp_orchestration_thread",
        ["owner_id", "is_deleted", "archived", "updated_at", "id"],
        unique=False,
    )
    op.create_index(
        "ix_yp_orchestration_thread_deleted_purge",
        "yp_orchestration_thread",
        ["is_deleted", "purged_at", "deleted_at"],
        unique=False,
    )

    op.create_table(
        "yp_orchestration_agent_lane",
        sa.Column("id", sa.Integer(), autoincrement=True, nullable=False, comment="主键ID"),
        sa.Column("orchestration_thread_id", sa.String(length=36), nullable=False, comment="所属编排主对话 ID"),
        sa.Column("agent_id", sa.Integer(), nullable=False, comment="指定智能体 ID"),
        sa.Column("checkpoint_thread_id", sa.String(length=36), nullable=False, comment="该智能体通道专属检查点线程 ID"),
        sa.Column("committed_checkpoint_id", sa.String(length=128), nullable=True, comment="最近成功提交的检查点 ID"),
        sa.PrimaryKeyConstraint("id"),
        sa.UniqueConstraint("orchestration_thread_id", "agent_id", name="uq_yp_orch_lane_thread_agent"),
        sa.UniqueConstraint("checkpoint_thread_id", name="uq_yp_orch_lane_checkpoint_tid"),
        comment="编排对话内指定 Agent 的持久检查点通道",
    )

    op.create_table(
        "yp_orchestration_turn",
        sa.Column("thread_id", sa.String(length=36), nullable=False, comment="编排主对话 ID"),
        sa.Column("turn", sa.Integer(), autoincrement=False, nullable=False, comment="线程内单调轮次序号"),
        sa.Column("request_id", sa.String(length=36), nullable=False, comment="客户端提交幂等 UUID"),
        sa.Column("fingerprint", sa.String(length=64), nullable=False, comment="完整请求摘要"),
        sa.Column("mode", sa.String(length=24), nullable=False, comment="协同模式"),
        sa.Column("message", sa.Text(), nullable=False, comment="用户原始需求"),
        sa.Column("lead_run_id", sa.String(length=36), nullable=True, comment="主控编排或单轮主运行 ID"),
        sa.Column("coordination", sa.String(length=24), nullable=True, comment="待处理、已完成或已取消的协作状态"),
        sa.Column("routing", sa.JSON(none_as_null=True), nullable=True, comment="路由决策、成员范围与工作流快照"),
        sa.Column("summary", sa.JSON(none_as_null=True), nullable=True, comment="多方协作综合结论与交付来源摘要"),
        sa.PrimaryKeyConstraint("thread_id", "turn"),
        sa.UniqueConstraint("thread_id", "request_id", name="uq_yp_orch_turn_request"),
        comment="编排对话轮次派发与协作记录",
    )
    op.create_index("ix_yp_orch_turn_coordination", "yp_orchestration_turn", ["coordination"], unique=False)

    op.create_table(
        "yp_orchestration_event",
        sa.Column("id", sa.Integer(), autoincrement=True, nullable=False, comment="主键ID"),
        sa.Column("thread_id", sa.String(length=36), nullable=False, comment="编排主对话 ID"),
        sa.Column("turn", sa.Integer(), nullable=True, comment="关联主轮次序号"),
        sa.Column("event_type", sa.String(length=48), nullable=False, comment="编排领域事件类型"),
        sa.Column("payload", sa.JSON(none_as_null=True), nullable=True, comment="编排事件附加摘要"),
        sa.Column("create_time", sa.DateTime(timezone=True), nullable=False, comment="事件创建时间"),
        sa.PrimaryKeyConstraint("id"),
        comment="编排对话可重放领域事件表",
    )
    op.create_index("ix_yp_orch_event_thread_id_pk", "yp_orchestration_event", ["thread_id", "id"], unique=False)

    op.create_table(
        "yp_workflow",
        sa.Column("id", sa.Integer(), autoincrement=True, nullable=False, comment="主键ID"),
        sa.Column("owner_id", sa.Integer(), nullable=False, comment="Workflow 所有者用户 ID"),
        sa.Column("name", sa.String(length=128), nullable=False, comment="Workflow 名称"),
        sa.Column("description", sa.String(length=1024), nullable=True, comment="Workflow 说明"),
        sa.Column("version", sa.Integer(), nullable=False, comment="草稿版本号"),
        sa.Column("steps", sa.JSON(), nullable=False, comment="当前草稿串行步骤"),
        sa.Column("published", sa.JSON(none_as_null=True), nullable=True, comment="当前发布版本快照"),
        sa.Column("updated_at", sa.DateTime(timezone=True), nullable=False, comment="最近更新时间"),
        sa.PrimaryKeyConstraint("id"),
        comment="用户私有顺序 Workflow",
    )
    op.create_index("ix_yp_workflow_owner_id", "yp_workflow", ["owner_id", "id"], unique=False)
