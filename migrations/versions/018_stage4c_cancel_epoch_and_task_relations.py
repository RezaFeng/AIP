# -*- coding: utf-8 -*-
"""在 yp_agent_run 与 yp_session_inbox_event 新增 cancel_epoch、显式投递目标与多等待 DAG 依赖列（Stage 4C）。

Revision ID: 018
Revises: 017
Create Date: 2026-12-19 04:45:00
"""

from collections.abc import Sequence

from alembic import op
import sqlalchemy as sa

from migrations.helpers import enable_pg_bypass_rls

revision: str = "018"
down_revision: str | Sequence[str] | None = "017"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None

_RUN_TABLE = "yp_agent_run"
_INBOX_TABLE = "yp_session_inbox_event"
_DELIVERY_INDEX = "ix_yp_agent_run_delivery_target_session_id"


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
    enable_pg_bypass_rls(bind)

    add_run_epoch = not _has_column(bind, _RUN_TABLE, "cancel_epoch")
    add_delivery = not _has_column(bind, _RUN_TABLE, "delivery_target_session_id")
    add_wait_deps = not _has_column(bind, _RUN_TABLE, "wait_dependency_ids")
    if add_run_epoch or add_delivery or add_wait_deps:
        with op.batch_alter_table(_RUN_TABLE) as batch_op:
            if add_run_epoch:
                batch_op.add_column(
                    sa.Column(
                        "cancel_epoch",
                        sa.Integer(),
                        nullable=False,
                        server_default="0",
                        comment="运行创建时继承的作用域取消世代号（早于会话当前 cancel_epoch 的迟到交付自动静默）",
                    )
                )
            if add_delivery:
                batch_op.add_column(
                    sa.Column(
                        "delivery_target_session_id",
                        sa.String(length=36),
                        nullable=True,
                        comment="异步子任务与受控转交的显式结果投递目标会话 ID；空值回退所属 session_id",
                    )
                )
            if add_wait_deps:
                batch_op.add_column(
                    sa.Column(
                        "wait_dependency_ids",
                        sa.JSON(),
                        nullable=False,
                        server_default="[]",
                        comment="当前运行显式等待依赖的上游运行 ID 列表（多等待 DAG，创建时拒绝成环）",
                    )
                )
    if not _has_index(bind, _RUN_TABLE, _DELIVERY_INDEX):
        op.create_index(_DELIVERY_INDEX, _RUN_TABLE, ["delivery_target_session_id"], unique=False)

    add_inbox_epoch = not _has_column(bind, _INBOX_TABLE, "cancel_epoch")
    if add_inbox_epoch:
        with op.batch_alter_table(_INBOX_TABLE) as batch_op:
            batch_op.add_column(
                sa.Column(
                    "cancel_epoch",
                    sa.Integer(),
                    nullable=False,
                    server_default="0",
                    comment="收件箱事件继承的作用域取消世代号（严格按世代判定是否被会话取消墓碑拦截）",
                )
            )

    # 回填存量在途与历史记录的 cancel_epoch：取消墓碑之后创建的记录继承会话当前世代，早于墓碑的记录落到 cancel_epoch - 1
    if add_run_epoch:
        bind.execute(
            sa.text(
                """
                UPDATE yp_agent_run
                SET cancel_epoch = COALESCE(
                    (
                        SELECT CASE
                            WHEN s.cancelled_at IS NOT NULL
                                 AND yp_agent_run.create_time IS NOT NULL
                                 AND yp_agent_run.create_time <= s.cancelled_at
                            THEN CASE WHEN COALESCE(s.cancel_epoch, 0) > 0 THEN s.cancel_epoch - 1 ELSE 0 END
                            ELSE COALESCE(s.cancel_epoch, 0)
                        END
                        FROM yp_agent_session AS s
                        WHERE s.id = yp_agent_run.session_id
                    ),
                    0
                )
                WHERE session_id IS NOT NULL
                """
            )
        )
    if add_inbox_epoch:
        bind.execute(
            sa.text(
                """
                UPDATE yp_session_inbox_event
                SET cancel_epoch = COALESCE(
                    (
                        SELECT CASE
                            WHEN s.cancelled_at IS NOT NULL
                                 AND yp_session_inbox_event.create_time IS NOT NULL
                                 AND yp_session_inbox_event.create_time <= s.cancelled_at
                            THEN CASE WHEN COALESCE(s.cancel_epoch, 0) > 0 THEN s.cancel_epoch - 1 ELSE 0 END
                            ELSE COALESCE(s.cancel_epoch, 0)
                        END
                        FROM yp_agent_session AS s
                        WHERE s.id = yp_session_inbox_event.session_id
                    ),
                    0
                )
                """
            )
        )


def downgrade() -> None:
    bind = op.get_bind()
    enable_pg_bypass_rls(bind)

    if _has_column(bind, _INBOX_TABLE, "cancel_epoch"):
        with op.batch_alter_table(_INBOX_TABLE) as batch_op:
            batch_op.drop_column("cancel_epoch")

    if _has_index(bind, _RUN_TABLE, _DELIVERY_INDEX):
        op.drop_index(_DELIVERY_INDEX, table_name=_RUN_TABLE)

    drop_wait_deps = _has_column(bind, _RUN_TABLE, "wait_dependency_ids")
    drop_delivery = _has_column(bind, _RUN_TABLE, "delivery_target_session_id")
    drop_run_epoch = _has_column(bind, _RUN_TABLE, "cancel_epoch")
    if drop_wait_deps or drop_delivery or drop_run_epoch:
        with op.batch_alter_table(_RUN_TABLE) as batch_op:
            if drop_wait_deps:
                batch_op.drop_column("wait_dependency_ids")
            if drop_delivery:
                batch_op.drop_column("delivery_target_session_id")
            if drop_run_epoch:
                batch_op.drop_column("cancel_epoch")
