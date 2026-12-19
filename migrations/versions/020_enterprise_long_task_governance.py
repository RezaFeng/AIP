# -*- coding: utf-8 -*-
"""企业级长任务治理：新增隔离子工作区待合并意图账本表、收件箱三态确认列、会话结构化任务档案列、沙箱实例契约快照列与模型探测窗口列。

Revision ID: 020
Revises: 019
Create Date: 2026-12-19 23:00:00
"""

from collections.abc import Sequence

from alembic import op
import sqlalchemy as sa

from app.models.base import ShanghaiDateTime
from migrations.helpers import enable_pg_bypass_rls

revision: str = "020"
down_revision: str | Sequence[str] | None = "019"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None

_MERGE_TABLE = "yp_workspace_merge_intent"
_LEASE_TABLE = "yp_sandbox_lease"
_SESSION_TABLE = "yp_agent_session"
_INBOX_TABLE = "yp_session_inbox_event"
_MODEL_TABLE = "yp_model_catalog"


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
    is_pg = bind.dialect.name == "postgresql"
    enable_pg_bypass_rls(bind)

    if not _has_table(bind, _MERGE_TABLE):
        op.create_table(
            _MERGE_TABLE,
            sa.Column("id", sa.String(length=36), nullable=False, comment="待合并意图记录 ID"),
            sa.Column("tenant_id", sa.Integer(), server_default="1", nullable=False, comment="所属租户 ID"),
            sa.Column("owner_id", sa.Integer(), nullable=False, comment="运行所有者用户 ID"),
            sa.Column("session_id", sa.String(length=36), nullable=True, comment="关联会话 ID"),
            sa.Column("parent_run_id", sa.String(length=36), nullable=False, comment="直接父运行 ID"),
            sa.Column("child_run_id", sa.String(length=36), nullable=False, comment="已完成隔离子运行 ID"),
            sa.Column(
                "checkpoint_id",
                sa.String(length=128),
                nullable=False,
                comment="子运行终态检查点 ID（与 child_run_id 联合构成业务提交唯一身份）",
            ),
            sa.Column("child_lease_epoch", sa.Integer(), server_default="0", nullable=False, comment="子运行完成提交时的执行世代号"),
            sa.Column("target_scope_key", sa.String(length=128), nullable=False, comment="目标父工作区存储作用域键"),
            sa.Column("child_scope_key", sa.String(length=128), nullable=True, comment="子工作区存储作用域键"),
            sa.Column(
                "state",
                sa.String(length=24),
                server_default="pending",
                nullable=False,
                comment="合并状态机：pending / merging / retryable / merged",
            ),
            sa.Column(
                "merge_attempt_token",
                sa.String(length=36),
                nullable=True,
                comment="当前取得合并执行权的互斥尝试令牌（防止迟到失败回执覆盖终态）",
            ),
            sa.Column("merging_started_at", ShanghaiDateTime(), nullable=True, comment="当前进入 merging 执行的时间戳"),
            sa.Column("attempts", sa.Integer(), server_default="0", nullable=False, comment="累计合并执行尝试次数"),
            sa.Column("next_retry_at", ShanghaiDateTime(), nullable=True, comment="下次允许后台补偿重试的时间"),
            sa.Column("declared_output_paths", sa.JSON(), server_default="[]", nullable=False, comment="子运行声明待合入父工作区的输出相对路径清单"),
            sa.Column("merged_paths", sa.JSON(), server_default="[]", nullable=False, comment="已成功干净合入父工作区的路径清单"),
            sa.Column("conflict_paths", sa.JSON(), server_default="[]", nullable=False, comment="发生三方冲突并另存副本的路径对清单"),
            sa.Column("skipped_paths", sa.JSON(), server_default="[]", nullable=False, comment="跳过未合入的路径清单"),
            sa.Column("artifact_ids", sa.JSON(), server_default="[]", nullable=False, comment="本次合并对应的不可变交付物 ID 清单"),
            sa.Column("result_parent_version", sa.Integer(), nullable=True, comment="合并生效后的父工作区提交版本号"),
            sa.Column("result_parent_manifest_sha256", sa.String(length=64), nullable=True, comment="合并生效后的父工作区内容清单 SHA-256 摘要"),
            sa.Column("committed", sa.Boolean(), server_default=sa.false(), nullable=False, comment="本次合并是否向父工作区产生了实际文件变更"),
            sa.Column("last_error", sa.String(length=512), nullable=True, comment="最近一次合并失败的脱敏错误摘要"),
            sa.Column("merged_at", ShanghaiDateTime(), nullable=True, comment="进入终态 merged 的完成时间"),
            sa.Column("version", sa.Integer(), server_default="1", nullable=False, comment="并发 CAS 乐观锁版本号"),
            sa.Column("create_time", ShanghaiDateTime(), nullable=False, comment="创建时间"),
            sa.Column("update_time", ShanghaiDateTime(), nullable=False, comment="更新时间"),
            sa.Column("is_deleted", sa.BigInteger(), nullable=True, comment="逻辑删除标识"),
            sa.Column("status", sa.BigInteger(), nullable=True, comment="状态(通用字段)"),
            sa.PrimaryKeyConstraint("id"),
            sa.UniqueConstraint("child_run_id", "checkpoint_id", name="uq_yp_workspace_merge_intent_child_ckpt"),
            comment="隔离子工作区终态交付物合入父工作区意图与状态机账本表",
        )
        op.create_index(op.f("ix_yp_workspace_merge_intent_tenant_id"), _MERGE_TABLE, ["tenant_id"], unique=False)
        op.create_index(op.f("ix_yp_workspace_merge_intent_owner_id"), _MERGE_TABLE, ["owner_id"], unique=False)
        op.create_index(op.f("ix_yp_workspace_merge_intent_session_id"), _MERGE_TABLE, ["session_id"], unique=False)
        op.create_index(op.f("ix_yp_workspace_merge_intent_parent_run_id"), _MERGE_TABLE, ["parent_run_id"], unique=False)
        op.create_index(op.f("ix_yp_workspace_merge_intent_child_run_id"), _MERGE_TABLE, ["child_run_id"], unique=False)
        op.create_index(op.f("ix_yp_workspace_merge_intent_target_scope_key"), _MERGE_TABLE, ["target_scope_key"], unique=False)
        active_pred = sa.text("state IN ('pending', 'merging', 'retryable') AND is_deleted = 0")
        op.create_index(
            "ix_yp_workspace_merge_intent_active_scope",
            _MERGE_TABLE,
            ["target_scope_key", "state", "create_time"],
            unique=False,
            sqlite_where=active_pred,
            postgresql_where=active_pred,
        )
        op.create_index(
            "ix_yp_workspace_merge_intent_retry_due",
            _MERGE_TABLE,
            ["state", "next_retry_at", "create_time"],
            unique=False,
            sqlite_where=active_pred,
            postgresql_where=active_pred,
        )

        if is_pg:
            op.execute(f"ALTER TABLE {_MERGE_TABLE} ENABLE ROW LEVEL SECURITY")
            op.execute(f"ALTER TABLE {_MERGE_TABLE} FORCE ROW LEVEL SECURITY")
            op.execute(
                f"""CREATE POLICY {_MERGE_TABLE}_tenant_isolation ON {_MERGE_TABLE}
                USING (
                    current_setting('app.bypass_rls', true) = 'on'
                    OR tenant_id = NULLIF(current_setting('app.current_tenant_id', true), '')::integer
                )
                WITH CHECK (
                    current_setting('app.bypass_rls', true) = 'on'
                    OR tenant_id = NULLIF(current_setting('app.current_tenant_id', true), '')::integer
                )"""
            )

    if not _has_column(bind, _LEASE_TABLE, "provisioned_contract_json"):
        with op.batch_alter_table(_LEASE_TABLE) as batch_op:
            batch_op.add_column(
                sa.Column(
                    "provisioned_contract_json",
                    sa.JSON(none_as_null=True),
                    nullable=True,
                    comment="实例创建激活时固化的执行契约快照（CPU/内存/网络限制/只读隔离/运行主体）",
                )
            )

    if not _has_column(bind, _SESSION_TABLE, "task_ledger_json"):
        with op.batch_alter_table(_SESSION_TABLE) as batch_op:
            batch_op.add_column(
                sa.Column(
                    "task_ledger_json",
                    sa.JSON(none_as_null=True),
                    nullable=True,
                    comment="独立于上下文消息历史的会话级长期任务结构化档案（目标、约束、验收条件、计划 DAG、决策与证据引用）",
                )
            )

    add_attempts = not _has_column(bind, _INBOX_TABLE, "delivery_attempts")
    add_overflow = not _has_column(bind, _INBOX_TABLE, "overflow_artifact_id")
    add_err = not _has_column(bind, _INBOX_TABLE, "last_error")
    if add_attempts or add_overflow or add_err:
        with op.batch_alter_table(_INBOX_TABLE) as batch_op:
            if add_attempts:
                batch_op.add_column(
                    sa.Column(
                        "delivery_attempts",
                        sa.Integer(),
                        server_default="0",
                        nullable=False,
                        comment="累计唤醒或运行内投递尝试次数",
                    )
                )
            if add_overflow:
                batch_op.add_column(
                    sa.Column(
                        "overflow_artifact_id",
                        sa.String(length=36),
                        nullable=True,
                        comment="超大单条事件完整原始载荷无损转存的只读产物 ID",
                    )
                )
            if add_err:
                batch_op.add_column(
                    sa.Column(
                        "last_error",
                        sa.String(length=512),
                        nullable=True,
                        comment="最近一次投递或模型请求装配失败的脱敏错误原因",
                    )
                )
    if not _has_index(bind, _INBOX_TABLE, "ix_yp_session_inbox_event_consumed_by_run_id"):
        op.create_index("ix_yp_session_inbox_event_consumed_by_run_id", _INBOX_TABLE, ["consumed_by_run_id"], unique=False)
    if _has_index(bind, _INBOX_TABLE, "ix_yp_session_inbox_pending_due"):
        op.drop_index("ix_yp_session_inbox_pending_due", table_name=_INBOX_TABLE)
    inbox_pred = sa.text("state IN ('pending', 'claimed', 'dispatched') AND is_deleted = 0")
    op.create_index(
        "ix_yp_session_inbox_pending_due",
        _INBOX_TABLE,
        ["state", "due_at", "thread_id"],
        unique=False,
        sqlite_where=inbox_pred,
        postgresql_where=inbox_pred,
    )

    if not _has_column(bind, _MODEL_TABLE, "probed_context_window"):
        with op.batch_alter_table(_MODEL_TABLE) as batch_op:
            batch_op.add_column(
                sa.Column(
                    "probed_context_window",
                    sa.Integer(),
                    nullable=True,
                    comment="最近一次上游探测自动识别的上下文窗口 Token 数（max_model_len / context_length）",
                )
            )


def downgrade() -> None:
    bind = op.get_bind()
    is_pg = bind.dialect.name == "postgresql"
    enable_pg_bypass_rls(bind)

    if _has_column(bind, _MODEL_TABLE, "probed_context_window"):
        with op.batch_alter_table(_MODEL_TABLE) as batch_op:
            batch_op.drop_column("probed_context_window")

    if _has_index(bind, _INBOX_TABLE, "ix_yp_session_inbox_pending_due"):
        op.drop_index("ix_yp_session_inbox_pending_due", table_name=_INBOX_TABLE)
    old_inbox_pred = sa.text("state IN ('pending', 'claimed') AND is_deleted = 0")
    op.create_index(
        "ix_yp_session_inbox_pending_due",
        _INBOX_TABLE,
        ["state", "due_at", "thread_id"],
        unique=False,
        sqlite_where=old_inbox_pred,
        postgresql_where=old_inbox_pred,
    )
    if _has_index(bind, _INBOX_TABLE, "ix_yp_session_inbox_event_consumed_by_run_id"):
        op.drop_index("ix_yp_session_inbox_event_consumed_by_run_id", table_name=_INBOX_TABLE)
    drop_attempts = _has_column(bind, _INBOX_TABLE, "delivery_attempts")
    drop_overflow = _has_column(bind, _INBOX_TABLE, "overflow_artifact_id")
    drop_err = _has_column(bind, _INBOX_TABLE, "last_error")
    if drop_attempts or drop_overflow or drop_err:
        with op.batch_alter_table(_INBOX_TABLE) as batch_op:
            if drop_err:
                batch_op.drop_column("last_error")
            if drop_overflow:
                batch_op.drop_column("overflow_artifact_id")
            if drop_attempts:
                batch_op.drop_column("delivery_attempts")

    if _has_column(bind, _SESSION_TABLE, "task_ledger_json"):
        with op.batch_alter_table(_SESSION_TABLE) as batch_op:
            batch_op.drop_column("task_ledger_json")

    if _has_column(bind, _LEASE_TABLE, "provisioned_contract_json"):
        with op.batch_alter_table(_LEASE_TABLE) as batch_op:
            batch_op.drop_column("provisioned_contract_json")

    if _has_table(bind, _MERGE_TABLE):
        if is_pg:
            op.execute(f"DROP POLICY IF EXISTS {_MERGE_TABLE}_tenant_isolation ON {_MERGE_TABLE}")
            op.execute(f"ALTER TABLE {_MERGE_TABLE} NO FORCE ROW LEVEL SECURITY")
            op.execute(f"ALTER TABLE {_MERGE_TABLE} DISABLE ROW LEVEL SECURITY")
        op.drop_table(_MERGE_TABLE)
