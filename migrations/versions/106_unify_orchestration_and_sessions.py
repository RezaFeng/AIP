"""统一多 Agent 编排模型与 AgentRun 一等编排字段，清理旧 workspace 僵尸列与假 AgentSession。

Revision ID: 106
Revises: 105
Create Date: 2026-12-10 00:35:00
"""

from uuid import NAMESPACE_URL, uuid5

from alembic import op
import sqlalchemy as sa

revision = "106"
down_revision = "105"
branch_labels = None
depends_on = None


def upgrade() -> None:
    # 1. 创建新编排表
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

    # 2. 为 yp_agent_run 新增一等编排字段与 finished_at
    with op.batch_alter_table("yp_agent_run") as batch_op:
        batch_op.add_column(sa.Column("orchestration_thread_id", sa.String(length=36), nullable=True, comment="所属多 Agent 编排对话 ID"))
        batch_op.add_column(sa.Column("turn_seq", sa.Integer(), nullable=True, comment="所属编排对话中的单调轮次序号"))
        batch_op.add_column(sa.Column("parent_run_id", sa.String(length=36), nullable=True, comment="发起委派的父运行 ID"))
        batch_op.add_column(sa.Column("step_index", sa.Integer(), nullable=True, comment="顺序编排或工作流步骤序号"))
        batch_op.add_column(sa.Column("predecessor_run_id", sa.String(length=36), nullable=True, comment="需要成功完成的前序运行 ID"))
        batch_op.add_column(sa.Column("source_run_ids", sa.JSON(none_as_null=True), nullable=True, comment="授权交付资料的来源运行 ID 列表"))
        batch_op.add_column(sa.Column("display_name", sa.String(length=128), nullable=True, comment="运行时展示名称（如临时子代理角色名）"))
        batch_op.add_column(sa.Column("finished_at", sa.DateTime(timezone=True), nullable=True, comment="运行进入终态的时间"))

    # 3. 迁移旧数据
    conn = op.get_bind()
    ws_threads = conn.execute(
        sa.text(
            "SELECT id, owner_id, title, title_pending, archived, is_deleted, model_id, version, deleted_at, purged_at, updated_at "
            "FROM yp_workspace_thread"
        )
    ).mappings().all()
    max_turns = {
        row["thread_id"]: int(row["max_turn"] or 0)
        for row in conn.execute(
            sa.text("SELECT thread_id, MAX(turn) AS max_turn FROM yp_workspace_dispatch GROUP BY thread_id")
        ).mappings().all()
    }
    for row in ws_threads:
        tid = row["id"]
        fallback_tid = conn.execute(
            sa.text(
                "SELECT r.thread_id FROM yp_workspace_dispatch d "
                "JOIN yp_agent_run r ON r.id = d.fallback_run_id "
                "WHERE d.thread_id = :tid ORDER BY d.turn DESC LIMIT 1"
            ),
            {"tid": tid},
        ).scalar()
        cp_tid = fallback_tid or str(uuid5(NAMESPACE_URL, f"y-point/orchestration/{tid}"))
        conn.execute(
            sa.text(
                "INSERT INTO yp_orchestration_thread "
                "(id, owner_id, title, title_pending, archived, is_deleted, model_id, version, turn_seq, "
                "checkpoint_thread_id, committed_checkpoint_id, approval_policy, approval_policy_version, deleted_at, purged_at, updated_at) "
                "VALUES (:id, :owner_id, :title, :title_pending, :archived, :is_deleted, :model_id, :version, :turn_seq, "
                ":cp_tid, NULL, NULL, 1, :deleted_at, :purged_at, :updated_at)"
            ),
            {
                "id": tid,
                "owner_id": row["owner_id"],
                "title": row["title"],
                "title_pending": row["title_pending"],
                "archived": row["archived"],
                "is_deleted": row["is_deleted"],
                "model_id": row["model_id"],
                "version": row["version"],
                "turn_seq": max_turns.get(tid, 0),
                "cp_tid": cp_tid,
                "deleted_at": row["deleted_at"],
                "purged_at": row["purged_at"],
                "updated_at": row["updated_at"],
            },
        )

    op.execute(
        sa.text(
            "INSERT INTO yp_orchestration_turn (thread_id, turn, request_id, fingerprint, mode, message, lead_run_id, coordination, routing, summary) "
            "SELECT thread_id, turn, request_id, fingerprint, mode, message, fallback_run_id, coordination, routing, summary "
            "FROM yp_workspace_dispatch"
        )
    )
    op.execute(
        sa.text(
            "INSERT INTO yp_orchestration_event (thread_id, turn, event_type, payload, create_time) "
            "SELECT thread_id, turn, event_type, payload, create_time FROM yp_workspace_thread_event ORDER BY id"
        )
    )

    op.execute(
        sa.text(
            "UPDATE yp_agent_run "
            "SET step_index = workspace_step, "
            "    predecessor_run_id = workspace_predecessor_id, "
            "    source_run_ids = workspace_source_ids"
        )
    )
    op.execute(
        sa.text(
            "UPDATE yp_agent_run "
            "SET orchestration_thread_id = (SELECT s.workspace_thread_id FROM yp_agent_session s WHERE s.id = yp_agent_run.session_id), "
            "    turn_seq = (SELECT s.workspace_turn FROM yp_agent_session s WHERE s.id = yp_agent_run.session_id), "
            "    session_id = NULL "
            "WHERE session_id IN (SELECT id FROM yp_agent_session WHERE workspace_thread_id IS NOT NULL)"
        )
    )
    op.execute(
        sa.text(
            "UPDATE yp_agent_run "
            "SET orchestration_thread_id = (SELECT d.thread_id FROM yp_workspace_dispatch d WHERE d.fallback_run_id = yp_agent_run.id), "
            "    turn_seq = (SELECT d.turn FROM yp_workspace_dispatch d WHERE d.fallback_run_id = yp_agent_run.id) "
            "WHERE id IN (SELECT fallback_run_id FROM yp_workspace_dispatch WHERE fallback_run_id IS NOT NULL)"
        )
    )
    op.execute(
        sa.text(
            "UPDATE yp_agent_run "
            "SET finished_at = ("
            "  SELECT MIN(e.create_time) FROM yp_agent_run_event e "
            "  WHERE e.run_id = yp_agent_run.id AND e.event_type = 'state' "
            "    AND e.state IN ('completed', 'failed', 'cancelled', 'timed_out')"
            ") "
            "WHERE state IN ('completed', 'failed', 'cancelled', 'timed_out')"
        )
    )
    op.execute(sa.text("DELETE FROM yp_agent_session WHERE workspace_thread_id IS NOT NULL"))

    # 4. 清理 yp_agent_run 旧列并建新索引
    with op.batch_alter_table("yp_agent_run") as batch_op:
        batch_op.drop_index("uq_yp_agent_run_workspace_predecessor")
        batch_op.drop_column("workspace_step")
        batch_op.drop_column("workspace_predecessor_id")
        batch_op.drop_column("workspace_source_ids")
        batch_op.create_index("ix_yp_agent_run_orchestration_thread_id", ["orchestration_thread_id"], unique=False)
        batch_op.create_index("ix_yp_agent_run_parent_run_id", ["parent_run_id"], unique=False)
        batch_op.create_index("uq_yp_agent_run_predecessor", ["predecessor_run_id"], unique=True)
        batch_op.create_index("ix_yp_agent_run_orch_thread_turn", ["orchestration_thread_id", "turn_seq"], unique=False)
        batch_op.create_index("ix_yp_agent_run_parent_state", ["parent_run_id", "state"], unique=False)

    # 5. 清理 yp_agent_session 的 workspace 列
    with op.batch_alter_table("yp_agent_session") as batch_op:
        batch_op.drop_index("ix_yp_agent_session_workspace_thread_turn")
        batch_op.drop_index("ix_yp_agent_session_workspace_thread_id")
        batch_op.drop_column("workspace_thread_id")
        batch_op.drop_column("workspace_turn")

    # 6. 升级 yp_sandbox_lease
    with op.batch_alter_table("yp_sandbox_lease") as batch_op:
        batch_op.drop_index("ix_yp_sandbox_lease_workspace_thread_id")
        batch_op.add_column(sa.Column("orchestration_thread_id", sa.String(length=36), nullable=True, comment="关联多 Agent 编排对话 ID"))
    op.execute(sa.text("UPDATE yp_sandbox_lease SET orchestration_thread_id = workspace_thread_id"))
    with op.batch_alter_table("yp_sandbox_lease") as batch_op:
        batch_op.drop_column("workspace_thread_id")
        batch_op.create_index("ix_yp_sandbox_lease_orchestration_thread_id", ["orchestration_thread_id"], unique=False)

    # 7. 删除旧 yp_workspace_* 表
    op.drop_index("ix_yp_ws_thread_event_thread_seq", table_name="yp_workspace_thread_event")
    op.drop_table("yp_workspace_thread_event")
    op.drop_index("ix_yp_workspace_dispatch_coordination", table_name="yp_workspace_dispatch")
    op.drop_index("uq_yp_workspace_dispatch_fallback_run", table_name="yp_workspace_dispatch")
    op.drop_table("yp_workspace_dispatch")
    op.drop_index("ix_yp_workspace_thread_deleted_purge", table_name="yp_workspace_thread")
    op.drop_index("ix_yp_workspace_thread_owner_list", table_name="yp_workspace_thread")
    op.drop_index("ix_yp_workspace_thread_owner_id", table_name="yp_workspace_thread")
    op.drop_table("yp_workspace_thread")


def downgrade() -> None:
    op.create_table(
        "yp_workspace_thread",
        sa.Column("id", sa.String(length=36), nullable=False, comment="主对话 ID"),
        sa.Column("owner_id", sa.Integer(), nullable=False, comment="主对话所属用户 ID"),
        sa.Column("title", sa.String(length=128), nullable=False, comment="主对话标题"),
        sa.Column("title_pending", sa.Boolean(), nullable=False, comment="是否等待首轮生成标题"),
        sa.Column("archived", sa.Boolean(), nullable=False, comment="是否归档"),
        sa.Column("is_deleted", sa.Integer(), nullable=False, comment="逻辑删除标记"),
        sa.Column("model_id", sa.Integer(), nullable=True, comment="普通对话选定的模型 ID"),
        sa.Column("version", sa.Integer(), nullable=False, comment="主对话提交版本"),
        sa.Column("event_seq", sa.BigInteger(), server_default="0", nullable=False, comment="主对话领域事件单调序号"),
        sa.Column("deleted_at", sa.DateTime(timezone=True), nullable=True, comment="逻辑删除时间"),
        sa.Column("purged_at", sa.DateTime(timezone=True), nullable=True, comment="关联派发与预算物理清理时间"),
        sa.Column("updated_at", sa.DateTime(timezone=True), nullable=False, comment="最近更新时间"),
        sa.PrimaryKeyConstraint("id"),
        comment="工作区私有主对话",
    )
    op.create_index("ix_yp_workspace_thread_owner_id", "yp_workspace_thread", ["owner_id"], unique=False)
    op.create_index(
        "ix_yp_workspace_thread_owner_list",
        "yp_workspace_thread",
        ["owner_id", "is_deleted", "archived", "updated_at", "id"],
        unique=False,
    )
    op.create_index(
        "ix_yp_workspace_thread_deleted_purge",
        "yp_workspace_thread",
        ["is_deleted", "purged_at", "deleted_at"],
        unique=False,
    )

    op.create_table(
        "yp_workspace_dispatch",
        sa.Column("thread_id", sa.String(length=36), nullable=False, comment="主对话 ID"),
        sa.Column("turn", sa.Integer(), autoincrement=False, nullable=False, comment="主轮次序号"),
        sa.Column("request_id", sa.String(length=36), nullable=False, comment="客户端提交 UUID"),
        sa.Column("fingerprint", sa.String(length=64), nullable=False, comment="完整请求摘要"),
        sa.Column("mode", sa.String(length=24), nullable=False, comment="协同模式"),
        sa.Column("message", sa.Text(), nullable=False, comment="用户原始问题"),
        sa.Column("fallback_run_id", sa.String(length=36), nullable=True, comment="普通对话使用的独立 Run ID"),
        sa.Column("coordination", sa.String(length=24), nullable=True, comment="待处理、已完成或已取消的协作状态"),
        sa.Column("allow_followup", sa.Boolean(), server_default=sa.false(), nullable=False, comment="是否允许本轮成员发起补证"),
        sa.Column("routing", sa.JSON(none_as_null=True), nullable=True, comment="路由版本、选中成员与历史引用"),
        sa.Column("followup", sa.JSON(none_as_null=True), nullable=True, comment="成员补证请求及追加任务记录"),
        sa.Column("summary", sa.JSON(none_as_null=True), nullable=True, comment="附来源的综合答复与缺项"),
        sa.Column("lease_token", sa.String(length=36), nullable=True, comment="汇总 Worker 的租约令牌"),
        sa.Column("lease_until", sa.DateTime(timezone=True), nullable=True, comment="汇总租约截止时间"),
        sa.PrimaryKeyConstraint("thread_id", "turn"),
        sa.UniqueConstraint("thread_id", "request_id", name="uq_yp_workspace_dispatch_request"),
        comment="主对话语义分发记录",
    )
    op.create_index("uq_yp_workspace_dispatch_fallback_run", "yp_workspace_dispatch", ["fallback_run_id"], unique=True)
    op.create_index("ix_yp_workspace_dispatch_coordination", "yp_workspace_dispatch", ["coordination", "lease_until"], unique=False)

    op.create_table(
        "yp_workspace_thread_event",
        sa.Column("id", sa.Integer(), autoincrement=True, nullable=False, comment="主键ID"),
        sa.Column("thread_id", sa.String(length=36), nullable=False, comment="主对话 ID"),
        sa.Column("sequence", sa.BigInteger(), nullable=False, comment="主对话内单调事件序号"),
        sa.Column("turn", sa.Integer(), nullable=True, comment="关联主轮次序号"),
        sa.Column("event_type", sa.String(length=48), nullable=False, comment="工作区领域事件类型"),
        sa.Column("payload", sa.JSON(none_as_null=True), nullable=True, comment="工作区事件附加摘要"),
        sa.Column("create_time", sa.DateTime(timezone=True), nullable=False, comment="事件创建时间"),
        sa.PrimaryKeyConstraint("id"),
        sa.UniqueConstraint("thread_id", "sequence", name="uq_yp_ws_thread_event_seq"),
        comment="工作区主对话领域事件表",
    )
    op.create_index("ix_yp_ws_thread_event_thread_seq", "yp_workspace_thread_event", ["thread_id", "sequence"], unique=False)

    with op.batch_alter_table("yp_sandbox_lease") as batch_op:
        batch_op.drop_index("ix_yp_sandbox_lease_orchestration_thread_id")
        batch_op.add_column(sa.Column("workspace_thread_id", sa.String(length=36), nullable=True, comment="关联多方工作区线程 ID"))
    op.execute(sa.text("UPDATE yp_sandbox_lease SET workspace_thread_id = orchestration_thread_id"))
    with op.batch_alter_table("yp_sandbox_lease") as batch_op:
        batch_op.drop_column("orchestration_thread_id")
        batch_op.create_index("ix_yp_sandbox_lease_workspace_thread_id", ["workspace_thread_id"], unique=False)

    with op.batch_alter_table("yp_agent_session") as batch_op:
        batch_op.add_column(sa.Column("workspace_thread_id", sa.String(length=36), nullable=True, comment="所属工作区主对话 ID"))
        batch_op.add_column(sa.Column("workspace_turn", sa.Integer(), nullable=True, comment="所属主对话中的轮次序号"))
        batch_op.create_index("ix_yp_agent_session_workspace_thread_id", ["workspace_thread_id"], unique=False)
        batch_op.create_index("ix_yp_agent_session_workspace_thread_turn", ["workspace_thread_id", "workspace_turn"], unique=False)

    with op.batch_alter_table("yp_agent_run") as batch_op:
        batch_op.drop_index("ix_yp_agent_run_parent_state")
        batch_op.drop_index("ix_yp_agent_run_orch_thread_turn")
        batch_op.drop_index("uq_yp_agent_run_predecessor")
        batch_op.drop_index("ix_yp_agent_run_parent_run_id")
        batch_op.drop_index("ix_yp_agent_run_orchestration_thread_id")
        batch_op.add_column(sa.Column("workspace_step", sa.Integer(), nullable=True, comment="工作区串行执行步骤序号"))
        batch_op.add_column(sa.Column("workspace_predecessor_id", sa.String(length=36), nullable=True, comment="需要成功完成的前序工作区运行 ID"))
        batch_op.add_column(sa.Column("workspace_source_ids", sa.JSON(none_as_null=True), nullable=True, comment="工作区授权交付资料的来源运行 ID"))
        batch_op.create_index("uq_yp_agent_run_workspace_predecessor", ["workspace_predecessor_id"], unique=True)
        batch_op.drop_column("finished_at")
        batch_op.drop_column("display_name")
        batch_op.drop_column("source_run_ids")
        batch_op.drop_column("predecessor_run_id")
        batch_op.drop_column("step_index")
        batch_op.drop_column("parent_run_id")
        batch_op.drop_column("turn_seq")
        batch_op.drop_column("orchestration_thread_id")

    op.drop_index("ix_yp_orch_event_thread_id_pk", table_name="yp_orchestration_event")
    op.drop_table("yp_orchestration_event")
    op.drop_index("ix_yp_orch_turn_coordination", table_name="yp_orchestration_turn")
    op.drop_table("yp_orchestration_turn")
    op.drop_table("yp_orchestration_agent_lane")
    op.drop_index("ix_yp_orchestration_thread_deleted_purge", table_name="yp_orchestration_thread")
    op.drop_index("ix_yp_orchestration_thread_owner_list", table_name="yp_orchestration_thread")
    op.drop_index("ix_yp_orchestration_thread_owner_id", table_name="yp_orchestration_thread")
    op.drop_table("yp_orchestration_thread")
