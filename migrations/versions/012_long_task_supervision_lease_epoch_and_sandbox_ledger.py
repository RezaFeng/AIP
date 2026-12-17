# -*- coding: utf-8 -*-
"""长任务监督树取消墓碑、单调执行世代写围栏与沙箱预写账本统一迁移（PG/SQLite 双兼容）。

Revision ID: 012
Revises: 011
Create Date: 2026-12-17 16:00:00
"""

from collections.abc import Sequence

import sqlalchemy as sa
from alembic import op

from app.models.base import ShanghaiDateTime

revision: str = "012"
down_revision: str | Sequence[str] | None = "011"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None


def _enable_pg_bypass_rls(bind: sa.Connection) -> None:
    if bind.dialect.name == "postgresql":
        bind.execute(sa.text("SELECT set_config('app.bypass_rls', 'on', true)"))


def _has_table(bind: sa.Connection, table_name: str) -> bool:
    return table_name in sa.inspect(bind).get_table_names()


def _has_column(bind: sa.Connection, table_name: str, column_name: str) -> bool:
    inspector = sa.inspect(bind)
    if table_name not in inspector.get_table_names():
        return False
    return any(col["name"] == column_name for col in inspector.get_columns(table_name))


def _has_index(bind: sa.Connection, table_name: str, index_name: str) -> bool:
    inspector = sa.inspect(bind)
    if table_name not in inspector.get_table_names():
        return False
    return any(idx["name"] == index_name for idx in inspector.get_indexes(table_name))


def upgrade() -> None:
    bind = op.get_bind()
    _enable_pg_bypass_rls(bind)

    # 1. yp_sandbox_lease：Write-Ahead 沙箱预写账本列
    if _has_table(bind, "yp_sandbox_lease"):
        add_prov_token = not _has_column(bind, "yp_sandbox_lease", "provisioning_token")
        add_prov_started = not _has_column(bind, "yp_sandbox_lease", "provisioning_started_at")
        if add_prov_token or add_prov_started:
            with op.batch_alter_table("yp_sandbox_lease") as batch_op:
                if add_prov_token:
                    batch_op.add_column(
                        sa.Column(
                            "provisioning_token",
                            sa.String(36),
                            nullable=True,
                            comment="Write-Ahead 沙箱创建预写账本幂等握手令牌",
                        )
                    )
                if add_prov_started:
                    batch_op.add_column(
                        sa.Column(
                            "provisioning_started_at",
                            ShanghaiDateTime(),
                            nullable=True,
                            comment="沙箱进入 provisioning 预创建状态的时间戳",
                        )
                    )

    # 2. yp_agent_run：Worker 归属、单调 lease_epoch 写围栏、故障转移计数与取消宽限截止时间
    if _has_table(bind, "yp_agent_run"):
        add_worker_id = not _has_column(bind, "yp_agent_run", "worker_id")
        add_lease_epoch = not _has_column(bind, "yp_agent_run", "lease_epoch")
        add_recovery_attempt = not _has_column(bind, "yp_agent_run", "recovery_attempt")
        add_cancel_deadline = not _has_column(bind, "yp_agent_run", "cancel_deadline_at")
        add_worker_idx = not _has_index(bind, "yp_agent_run", "ix_yp_agent_run_worker_id")
        add_state_worker_idx = not _has_index(bind, "yp_agent_run", "ix_yp_agent_run_state_worker_id")
        if any((add_worker_id, add_lease_epoch, add_recovery_attempt, add_cancel_deadline, add_worker_idx, add_state_worker_idx)):
            with op.batch_alter_table("yp_agent_run") as batch_op:
                if add_worker_id:
                    batch_op.add_column(
                        sa.Column(
                            "worker_id",
                            sa.String(36),
                            nullable=True,
                            comment="当前持有执行权的 Worker 实例 ID（关联 yp_run_worker_heartbeat.id）",
                        )
                    )
                if add_lease_epoch:
                    batch_op.add_column(
                        sa.Column(
                            "lease_epoch",
                            sa.Integer(),
                            nullable=False,
                            server_default="0",
                            comment="单调递增的运行执行世代号（每次认领、恢复或故障转移接管原子 +1，作为统一 CAS 写围栏）",
                        )
                    )
                if add_recovery_attempt:
                    batch_op.add_column(
                        sa.Column(
                            "recovery_attempt",
                            sa.Integer(),
                            nullable=False,
                            server_default="0",
                            comment="因持有者 Worker 失联触发的断点续跑故障转移累计次数",
                        )
                    )
                if add_cancel_deadline:
                    batch_op.add_column(
                        sa.Column(
                            "cancel_deadline_at",
                            ShanghaiDateTime(),
                            nullable=True,
                            comment="进入 cancel_requested 后的受控清理宽限截止时间",
                        )
                    )
                if add_worker_idx:
                    batch_op.create_index("ix_yp_agent_run_worker_id", ["worker_id"], unique=False)
                if add_state_worker_idx:
                    batch_op.create_index("ix_yp_agent_run_state_worker_id", ["state", "worker_id"], unique=False)

    # 3. yp_agent_session：会话级监督树取消墓碑列
    if _has_table(bind, "yp_agent_session"):
        add_cancel_epoch = not _has_column(bind, "yp_agent_session", "cancel_epoch")
        add_cancelled_at = not _has_column(bind, "yp_agent_session", "cancelled_at")
        if add_cancel_epoch or add_cancelled_at:
            with op.batch_alter_table("yp_agent_session") as batch_op:
                if add_cancel_epoch:
                    batch_op.add_column(
                        sa.Column(
                            "cancel_epoch",
                            sa.Integer(),
                            nullable=False,
                            server_default="0",
                            comment="会话级监督树单调取消墓碑世代号（每次触发会话级停止原子 +1）",
                        )
                    )
                if add_cancelled_at:
                    batch_op.add_column(
                        sa.Column(
                            "cancelled_at",
                            ShanghaiDateTime(),
                            nullable=True,
                            comment="最近一次触发会话级监督树取消的时间戳（拦截早于该时刻派生的异步唤醒）",
                        )
                    )


def downgrade() -> None:
    bind = op.get_bind()
    _enable_pg_bypass_rls(bind)

    # 1. 逆序回滚 yp_agent_session
    if _has_table(bind, "yp_agent_session"):
        drop_cancelled_at = _has_column(bind, "yp_agent_session", "cancelled_at")
        drop_cancel_epoch = _has_column(bind, "yp_agent_session", "cancel_epoch")
        if drop_cancelled_at or drop_cancel_epoch:
            with op.batch_alter_table("yp_agent_session") as batch_op:
                if drop_cancelled_at:
                    batch_op.drop_column("cancelled_at")
                if drop_cancel_epoch:
                    batch_op.drop_column("cancel_epoch")

    # 2. 逆序回滚 yp_agent_run 索引与列
    if _has_table(bind, "yp_agent_run"):
        drop_state_worker_idx = _has_index(bind, "yp_agent_run", "ix_yp_agent_run_state_worker_id")
        drop_worker_idx = _has_index(bind, "yp_agent_run", "ix_yp_agent_run_worker_id")
        drop_cancel_deadline = _has_column(bind, "yp_agent_run", "cancel_deadline_at")
        drop_recovery_attempt = _has_column(bind, "yp_agent_run", "recovery_attempt")
        drop_lease_epoch = _has_column(bind, "yp_agent_run", "lease_epoch")
        drop_worker_id = _has_column(bind, "yp_agent_run", "worker_id")
        if any((drop_state_worker_idx, drop_worker_idx, drop_cancel_deadline, drop_recovery_attempt, drop_lease_epoch, drop_worker_id)):
            with op.batch_alter_table("yp_agent_run") as batch_op:
                if drop_state_worker_idx:
                    batch_op.drop_index("ix_yp_agent_run_state_worker_id")
                if drop_worker_idx:
                    batch_op.drop_index("ix_yp_agent_run_worker_id")
                if drop_cancel_deadline:
                    batch_op.drop_column("cancel_deadline_at")
                if drop_recovery_attempt:
                    batch_op.drop_column("recovery_attempt")
                if drop_lease_epoch:
                    batch_op.drop_column("lease_epoch")
                if drop_worker_id:
                    batch_op.drop_column("worker_id")

    # 3. 逆序回滚 yp_sandbox_lease
    if _has_table(bind, "yp_sandbox_lease"):
        drop_prov_started = _has_column(bind, "yp_sandbox_lease", "provisioning_started_at")
        drop_prov_token = _has_column(bind, "yp_sandbox_lease", "provisioning_token")
        if drop_prov_started or drop_prov_token:
            with op.batch_alter_table("yp_sandbox_lease") as batch_op:
                if drop_prov_started:
                    batch_op.drop_column("provisioning_started_at")
                if drop_prov_token:
                    batch_op.drop_column("provisioning_token")
