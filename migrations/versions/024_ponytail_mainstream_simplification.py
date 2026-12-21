# -*- coding: utf-8 -*-
"""Ponytail 主流内核精简：移除 WorkspaceMergeIntent、AgentRunEventSequence、ag_ui_chunks 与 9 个退役根预算列。

Revision ID: 024
Revises: 023
Create Date: 2026-12-21 14:20:00
"""

from collections.abc import Sequence

from alembic import op
import sqlalchemy as sa

from app.models.base import ShanghaiDateTime
from migrations.helpers import enable_pg_bypass_rls

revision: str = "024"
down_revision: str | Sequence[str] | None = "023"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None

_RUN_TABLE = "yp_agent_run"
_EVENT_TABLE = "yp_agent_run_event"
_SEQ_TABLE = "yp_agent_run_event_seq"
_MERGE_TABLE = "yp_workspace_merge_intent"

_RETIRED_RUN_COLUMNS: tuple[tuple[str, sa.types.TypeEngine, bool, str | None, str], ...] = (
    ("root_max_pending_unknown_model_ops", sa.Integer(), True, None, "根任务待核对 UNKNOWN 模型调用数量背压上限（空值采用系统默认）"),
    ("root_reserved_model_calls", sa.Integer(), False, "0", "根任务在途预留模型调用次数"),
    ("root_reserved_tokens", sa.BigInteger(), False, "0", "根任务在途预留 Token 数"),
    ("root_unknown_actions", sa.Integer(), False, "0", "根任务待核对 UNKNOWN 动作数"),
    ("root_unknown_model_calls", sa.Integer(), False, "0", "根任务待核对 UNKNOWN 模型调用次数"),
    ("root_unknown_tokens", sa.BigInteger(), False, "0", "根任务待核对 UNKNOWN 模型调用预留 Token 数"),
    ("root_unknown_model_ops_count", sa.Integer(), False, "0", "根任务待核对 UNKNOWN 模型调用笔数"),
    ("root_written_off_model_calls", sa.Integer(), False, "0", "根任务已人工核销的模型调用次数"),
    ("root_written_off_tokens", sa.BigInteger(), False, "0", "根任务已人工核销的 Token 数"),
)


def _has_table(bind: sa.Connection, table_name: str) -> bool:
    return table_name in sa.inspect(bind).get_table_names()


def _column_names(bind: sa.Connection, table_name: str) -> set[str]:
    if not _has_table(bind, table_name):
        return set()
    return {col["name"] for col in sa.inspect(bind).get_columns(table_name)}


def _is_sqlite(bind: sa.Connection) -> bool:
    return bind.dialect.name == "sqlite"


def upgrade() -> None:
    bind = op.get_bind()
    if not _is_sqlite(bind):
        enable_pg_bypass_rls(bind)

    if _has_table(bind, _MERGE_TABLE):
        op.drop_table(_MERGE_TABLE)
    if _has_table(bind, _SEQ_TABLE):
        op.drop_table(_SEQ_TABLE)

    event_cols = _column_names(bind, _EVENT_TABLE)
    if "ag_ui_chunks" in event_cols:
        with op.batch_alter_table(_EVENT_TABLE) as batch_op:
            batch_op.drop_column("ag_ui_chunks")

    run_cols = _column_names(bind, _RUN_TABLE)
    cols_to_drop = [name for name, *_ in _RETIRED_RUN_COLUMNS if name in run_cols]
    if cols_to_drop:
        with op.batch_alter_table(_RUN_TABLE) as batch_op:
            for col_name in cols_to_drop:
                batch_op.drop_column(col_name)


def downgrade() -> None:
    bind = op.get_bind()
    is_sqlite = _is_sqlite(bind)
    if not is_sqlite:
        enable_pg_bypass_rls(bind)

    run_cols = _column_names(bind, _RUN_TABLE)
    cols_to_add = [spec for spec in _RETIRED_RUN_COLUMNS if spec[0] not in run_cols]
    if cols_to_add:
        with op.batch_alter_table(_RUN_TABLE) as batch_op:
            for name, col_type, nullable, server_default, comment in cols_to_add:
                batch_op.add_column(
                    sa.Column(name, col_type, nullable=nullable, server_default=server_default, comment=comment)
                )

    event_cols = _column_names(bind, _EVENT_TABLE)
    if _has_table(bind, _EVENT_TABLE) and "ag_ui_chunks" not in event_cols:
        with op.batch_alter_table(_EVENT_TABLE) as batch_op:
            batch_op.add_column(
                sa.Column(
                    "ag_ui_chunks",
                    sa.JSON(),
                    nullable=True,
                    comment='折叠增量块切片元数据，格式 {"start": 起始帧序号, "lens": [分片字符长度, ...]}',
                )
            )

    if not _has_table(bind, _SEQ_TABLE):
        op.create_table(
            _SEQ_TABLE,
            sa.Column("run_id", sa.String(length=36), primary_key=True, comment="所属运行 ID"),
            sa.Column("tenant_id", sa.Integer(), nullable=False, server_default="1", comment="所属租户 ID"),
            sa.Column("latest_seq", sa.Integer(), nullable=False, server_default="0", comment="最新已分配事件序号"),
            comment="智能体运行事件序号表",
        )
        op.create_index("ix_yp_agent_run_event_seq_tenant_id", _SEQ_TABLE, ["tenant_id"])

    if not _has_table(bind, _MERGE_TABLE):
        op.create_table(
            _MERGE_TABLE,
            sa.Column("id", sa.String(length=36), primary_key=True, comment="待合并意图记录 ID"),
            sa.Column("tenant_id", sa.Integer(), nullable=False, server_default="1", comment="所属租户 ID"),
            sa.Column("owner_id", sa.Integer(), nullable=False, comment="运行所有者用户 ID"),
            sa.Column("session_id", sa.String(length=36), nullable=True, comment="关联会话 ID"),
            sa.Column("parent_run_id", sa.String(length=36), nullable=False, comment="直接父运行 ID"),
            sa.Column("child_run_id", sa.String(length=36), nullable=False, comment="已完成隔离子运行 ID"),
            sa.Column("checkpoint_id", sa.String(length=128), nullable=False, comment="子运行终态检查点 ID"),
            sa.Column("child_lease_epoch", sa.Integer(), nullable=False, server_default="0", comment="子运行完成提交时的执行世代号"),
            sa.Column("target_scope_key", sa.String(length=128), nullable=False, comment="目标父工作区存储作用域键"),
            sa.Column("child_scope_key", sa.String(length=128), nullable=True, comment="子工作区存储作用域键"),
            sa.Column("state", sa.String(length=24), nullable=False, server_default="pending", comment="合并状态机"),
            sa.Column("merge_attempt_token", sa.String(length=36), nullable=True, comment="合并执行权互斥尝试令牌"),
            sa.Column("merging_started_at", ShanghaiDateTime(), nullable=True, comment="进入 merging 执行的时间戳"),
            sa.Column("attempts", sa.Integer(), nullable=False, server_default="0", comment="累计合并执行尝试次数"),
            sa.Column("next_retry_at", ShanghaiDateTime(), nullable=True, comment="下次允许后台补偿重试的时间"),
            sa.Column("declared_output_paths", sa.JSON(), nullable=False, server_default="[]", comment="子运行声明待合入父工作区的输出相对路径清单"),
            sa.Column("merged_paths", sa.JSON(), nullable=False, server_default="[]", comment="已成功干净合入父工作区的路径清单"),
            sa.Column("conflict_paths", sa.JSON(), nullable=False, server_default="[]", comment="发生三方冲突并另存副本的路径对清单"),
            sa.Column("skipped_paths", sa.JSON(), nullable=False, server_default="[]", comment="跳过未合入的路径清单"),
            sa.Column("artifact_ids", sa.JSON(), nullable=False, server_default="[]", comment="本次合并对应的不可变交付物 ID 清单"),
            sa.Column("result_parent_version", sa.Integer(), nullable=True, comment="合并生效后的父工作区提交版本号"),
            sa.Column("result_parent_manifest_sha256", sa.String(length=64), nullable=True, comment="合并生效后的父工作区内容清单 SHA-256 摘要"),
            sa.Column("committed", sa.Boolean(), nullable=False, server_default=sa.false(), comment="本次合并是否向父工作区产生了实际文件变更"),
            sa.Column("last_error", sa.String(length=512), nullable=True, comment="最近一次合并失败的脱敏错误摘要"),
            sa.Column("merged_at", ShanghaiDateTime(), nullable=True, comment="进入终态 merged 的完成时间"),
            sa.Column("version", sa.Integer(), nullable=False, server_default="1", comment="并发 CAS 乐观锁版本号"),
            sa.Column("create_time", ShanghaiDateTime(), nullable=False, comment="创建时间"),
            sa.Column("update_time", ShanghaiDateTime(), nullable=False, comment="更新时间"),
            sa.Column("create_by", sa.String(length=64), nullable=True, comment="创建人"),
            sa.Column("update_by", sa.String(length=64), nullable=True, comment="更新人"),
            sa.Column("is_deleted", sa.Integer(), nullable=False, server_default="0", comment="逻辑删除标记"),
            sa.UniqueConstraint("child_run_id", "checkpoint_id", name="uq_yp_workspace_merge_intent_child_ckpt"),
            comment="隔离子工作区终态交付物合入父工作区意图与状态机账本表",
        )
        for col in ("tenant_id", "owner_id", "session_id", "parent_run_id", "child_run_id", "target_scope_key"):
            op.create_index(f"ix_yp_workspace_merge_intent_{col}", _MERGE_TABLE, [col])
        where_clause = sa.text("state IN ('pending', 'merging', 'retryable') AND is_deleted = 0")
        op.create_index(
            "ix_yp_workspace_merge_intent_active_scope",
            _MERGE_TABLE,
            ["target_scope_key", "state", "create_time"],
            sqlite_where=where_clause,
            postgresql_where=where_clause,
        )
        op.create_index(
            "ix_yp_workspace_merge_intent_retry_due",
            _MERGE_TABLE,
            ["state", "next_retry_at", "create_time"],
            sqlite_where=where_clause,
            postgresql_where=where_clause,
        )
