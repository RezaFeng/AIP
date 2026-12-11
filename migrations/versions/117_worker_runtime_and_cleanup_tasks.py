"""清理废弃 yp_aps_tasks 表，新增分布式租约表、Worker 心跳负载列及调度热路径复合索引。

Revision ID: 117
Revises: 116
Create Date: 2026-12-11 08:25:00
"""

from alembic import op
import sqlalchemy as sa

from app.models.base import ShanghaiDateTime

revision = "117"
down_revision = "116"
branch_labels = None
depends_on = None


def _table_indexes(inspector, table_name: str) -> set[str]:
    return {idx["name"] for idx in inspector.get_indexes(table_name) if idx.get("name")}


def upgrade() -> None:
    bind = op.get_bind()
    inspector = sa.inspect(bind)
    tables = set(inspector.get_table_names())

    if "yp_aps_tasks" in tables:
        op.drop_table("yp_aps_tasks")

    if "yp_distributed_lease" not in tables:
        op.create_table(
            "yp_distributed_lease",
            sa.Column("lease_key", sa.String(length=64), primary_key=True, comment="分布式租约键"),
            sa.Column("holder_id", sa.String(length=64), nullable=False, comment="当前持有租约的实例 ID"),
            sa.Column("acquired_at", ShanghaiDateTime(), nullable=False, comment="租约获取时间"),
            sa.Column("expires_at", ShanghaiDateTime(), nullable=False, comment="租约到期时间"),
            comment="多实例集群分布式租约表",
        )
        op.create_index("ix_yp_distributed_lease_expires_at", "yp_distributed_lease", ["expires_at"])

    hb_cols = {col["name"] for col in inspector.get_columns("yp_run_worker_heartbeat")}
    with op.batch_alter_table("yp_run_worker_heartbeat") as batch_op:
        if "hostname" not in hb_cols:
            batch_op.add_column(sa.Column("hostname", sa.String(length=128), nullable=True, comment="执行器所在主机或容器名"))
        if "max_concurrency" not in hb_cols:
            batch_op.add_column(
                sa.Column("max_concurrency", sa.Integer(), nullable=False, server_default="1", comment="执行器运行并发上限")
            )
        if "active_runs" not in hb_cols:
            batch_op.add_column(
                sa.Column("active_runs", sa.Integer(), nullable=False, server_default="0", comment="当前正在执行的运行数")
            )
        if "draining" not in hb_cols:
            batch_op.add_column(
                sa.Column("draining", sa.Boolean(), nullable=False, server_default=sa.false(), comment="是否处于优雅排空停止接新状态")
            )
    hb_indexes = _table_indexes(inspector, "yp_run_worker_heartbeat")
    if "ix_yp_worker_hb_stopped_last_seen" not in hb_indexes:
        op.create_index("ix_yp_worker_hb_stopped_last_seen", "yp_run_worker_heartbeat", ["stopped_at", "last_seen_at"])

    run_indexes = _table_indexes(inspector, "yp_agent_run")
    if "ix_yp_agent_run_state_lease_expires" not in run_indexes:
        op.create_index("ix_yp_agent_run_state_lease_expires", "yp_agent_run", ["state", "lease_expires_at"])
    if "ix_yp_agent_run_state_queue_expires" not in run_indexes:
        op.create_index("ix_yp_agent_run_state_queue_expires", "yp_agent_run", ["state", "queue_expires_at"])

    interrupt_indexes = _table_indexes(inspector, "yp_run_interrupt")
    if "ix_yp_run_interrupt_state_kind_created" not in interrupt_indexes:
        op.create_index("ix_yp_run_interrupt_state_kind_created", "yp_run_interrupt", ["state", "kind", "create_time"])
    if "ix_yp_run_interrupt_state_expires" not in interrupt_indexes:
        op.create_index("ix_yp_run_interrupt_state_expires", "yp_run_interrupt", ["state", "expires_at"])

    eval_indexes = _table_indexes(inspector, "yp_prompt_evaluation")
    if "ix_yp_prompt_eval_state_saved_id" not in eval_indexes:
        op.create_index("ix_yp_prompt_eval_state_saved_id", "yp_prompt_evaluation", ["state", "saved_at", "id"])
    if "ix_yp_prompt_eval_state_lease_expires" not in eval_indexes:
        op.create_index("ix_yp_prompt_eval_state_lease_expires", "yp_prompt_evaluation", ["state", "lease_expires_at"])


def downgrade() -> None:
    bind = op.get_bind()
    inspector = sa.inspect(bind)
    tables = set(inspector.get_table_names())

    eval_indexes = _table_indexes(inspector, "yp_prompt_evaluation")
    for idx_name in ("ix_yp_prompt_eval_state_lease_expires", "ix_yp_prompt_eval_state_saved_id"):
        if idx_name in eval_indexes:
            op.drop_index(idx_name, table_name="yp_prompt_evaluation")

    interrupt_indexes = _table_indexes(inspector, "yp_run_interrupt")
    for idx_name in ("ix_yp_run_interrupt_state_expires", "ix_yp_run_interrupt_state_kind_created"):
        if idx_name in interrupt_indexes:
            op.drop_index(idx_name, table_name="yp_run_interrupt")

    run_indexes = _table_indexes(inspector, "yp_agent_run")
    for idx_name in ("ix_yp_agent_run_state_queue_expires", "ix_yp_agent_run_state_lease_expires"):
        if idx_name in run_indexes:
            op.drop_index(idx_name, table_name="yp_agent_run")

    hb_indexes = _table_indexes(inspector, "yp_run_worker_heartbeat")
    if "ix_yp_worker_hb_stopped_last_seen" in hb_indexes:
        op.drop_index("ix_yp_worker_hb_stopped_last_seen", table_name="yp_run_worker_heartbeat")

    hb_cols = {col["name"] for col in inspector.get_columns("yp_run_worker_heartbeat")}
    with op.batch_alter_table("yp_run_worker_heartbeat") as batch_op:
        for col_name in ("draining", "active_runs", "max_concurrency", "hostname"):
            if col_name in hb_cols:
                batch_op.drop_column(col_name)

    if "yp_distributed_lease" in tables:
        op.drop_table("yp_distributed_lease")

    if "yp_aps_tasks" not in tables:
        op.create_table(
            "yp_aps_tasks",
            sa.Column("id", sa.Integer(), primary_key=True, autoincrement=True, comment="主键 ID"),
            sa.Column("task_id", sa.String(64), nullable=False, comment="任务id"),
            sa.Column("trigger_type", sa.String(16), nullable=False, comment="触发器类型:date;interval;cron"),
            sa.Column("trigger_param", sa.JSON(), nullable=False, comment="触发器参数"),
            sa.Column("task_function_name", sa.String(255), comment="任务函数名称"),
            sa.Column("task_function_args", sa.JSON(), nullable=False, comment="任务参数:args"),
            sa.Column("task_function_kwargs", sa.JSON(), nullable=False, comment="任务参数:kwargs"),
            sa.Column("create_time", sa.DateTime(timezone=True), nullable=False, comment="创建时间"),
            sa.Column("update_time", sa.DateTime(timezone=True), nullable=False, comment="更新时间"),
            sa.Column("create_timestamp", sa.BigInteger(), nullable=False, comment="创建时间戳"),
            sa.Column("update_timestamp", sa.BigInteger(), nullable=False, comment="更新时间戳"),
            sa.Column("is_deleted", sa.BigInteger(), comment="逻辑删除标识"),
            sa.Column("status", sa.BigInteger(), comment="状态(通用字段)"),
            comment="定时任务表",
        )
