# -*- coding: utf-8 -*-
"""Wave 2 增量迁移：消息分片表、会话收件箱表、运行分项 Token 与中断定时/外部关联列、话题摘要投影与 PG RLS。

Revision ID: 007
Revises: 006
Create Date: 2026-12-15 22:25:00
"""

from collections.abc import Sequence

import sqlalchemy as sa
from alembic import op

from app.models.base import ShanghaiDateTime

revision: str = "007"
down_revision: str | Sequence[str] | None = "006"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None

_PG_WAVE2_STRICT_RLS_TABLES: tuple[str, ...] = (
    "yp_thread_message_chunk",
    "yp_session_inbox_event",
)


def upgrade() -> None:
    bind = op.get_bind()
    is_pg = bind.dialect.name == "postgresql"

    # 1. yp_agent_run：4 列分项 Token 统计
    with op.batch_alter_table("yp_agent_run") as batch_op:
        batch_op.add_column(
            sa.Column(
                "reported_input_tokens",
                sa.Integer(),
                nullable=False,
                server_default="0",
                comment="本次运行上游已报告的输入 Token 数",
            )
        )
        batch_op.add_column(
            sa.Column(
                "reported_cached_input_tokens",
                sa.Integer(),
                nullable=False,
                server_default="0",
                comment="本次运行上游已报告的缓存命中输入 Token 数",
            )
        )
        batch_op.add_column(
            sa.Column(
                "reported_output_tokens",
                sa.Integer(),
                nullable=False,
                server_default="0",
                comment="本次运行上游已报告的输出 Token 数",
            )
        )
        batch_op.add_column(
            sa.Column(
                "reported_reasoning_tokens",
                sa.Integer(),
                nullable=False,
                server_default="0",
                comment="本次运行上游已报告的推理思考 Token 数",
            )
        )

    # 2. yp_run_interrupt：定时恢复时间与外部事件关联键 + 2 个部分索引
    with op.batch_alter_table("yp_run_interrupt") as batch_op:
        batch_op.add_column(
            sa.Column(
                "resume_at",
                ShanghaiDateTime(),
                nullable=True,
                comment="定时唤醒中断的计划恢复时间；非定时中断为空",
            )
        )
        batch_op.add_column(
            sa.Column(
                "correlation_key",
                sa.String(length=128),
                nullable=True,
                comment="外部事件中断的关联匹配键；非外部事件中断为空",
            )
        )

    op.create_index(
        "ix_yp_run_interrupt_pending_resume",
        "yp_run_interrupt",
        ["kind", "resume_at"],
        unique=False,
        sqlite_where=sa.text("state = 'pending' AND is_deleted = 0"),
        postgresql_where=sa.text("state = 'pending' AND is_deleted = 0"),
    )
    op.create_index(
        "ix_yp_run_interrupt_pending_corr",
        "yp_run_interrupt",
        ["tenant_id", "correlation_key"],
        unique=False,
        sqlite_where=sa.text("state = 'pending' AND correlation_key IS NOT NULL AND is_deleted = 0"),
        postgresql_where=sa.text("state = 'pending' AND correlation_key IS NOT NULL AND is_deleted = 0"),
    )

    # 3. yp_run_step_snapshot：分块消息引用序号列表
    with op.batch_alter_table("yp_run_step_snapshot") as batch_op:
        batch_op.add_column(
            sa.Column(
                "message_refs_json",
                sa.JSON(none_as_null=True),
                nullable=True,
                comment="分块消息历史引用序号列表（空值表示旧全量 messages_json 快照）",
            )
        )

    # 4. yp_agent_session：话题 O(1) 最新回复预览与结构化进展摘要投影
    with op.batch_alter_table("yp_agent_session") as batch_op:
        batch_op.add_column(
            sa.Column(
                "last_reply_seq",
                sa.BigInteger(),
                nullable=True,
                comment="话题最近一次回复对应的空间消息序号",
            )
        )
        batch_op.add_column(
            sa.Column(
                "last_reply_preview",
                sa.String(length=200),
                nullable=True,
                comment="话题最近一次回复摘要预览",
            )
        )
        batch_op.add_column(
            sa.Column(
                "topic_digest_json",
                sa.JSON(none_as_null=True),
                nullable=True,
                comment="话题结构化进展摘要投影（结论、未决事项与更新时间）",
            )
        )

    # 5. 新建严格租户表 yp_thread_message_chunk
    op.create_table(
        "yp_thread_message_chunk",
        sa.Column("id", sa.Integer(), autoincrement=True, nullable=False, comment="主键 ID"),
        sa.Column("tenant_id", sa.Integer(), nullable=False, server_default="1", comment="所属租户 ID"),
        sa.Column("thread_id", sa.String(length=128), nullable=False, comment="所属对话或运行线程 ID"),
        sa.Column("chunk_seq", sa.Integer(), nullable=False, comment="线程内单调递增消息分块序号"),
        sa.Column("run_id", sa.String(length=64), nullable=True, comment="写入该消息分块的运行 ID"),
        sa.Column("message_json", sa.Text(), nullable=False, comment="序列化后的单条或批次 Pydantic AI 消息 JSON"),
        sa.Column("byte_size", sa.Integer(), nullable=False, server_default="0", comment="消息分块 UTF-8 字节大小"),
        sa.Column("content_sha256", sa.String(length=64), nullable=True, comment="消息分块内容 SHA-256 摘要"),
        sa.Column("create_time", ShanghaiDateTime(), nullable=False, comment="创建时间"),
        sa.Column("update_time", ShanghaiDateTime(), nullable=False, comment="更新时间"),
        sa.Column("is_deleted", sa.BigInteger(), nullable=True, comment="逻辑删除标识"),
        sa.Column("status", sa.BigInteger(), nullable=True, comment="状态(通用字段)"),
        sa.PrimaryKeyConstraint("id"),
        sa.UniqueConstraint("tenant_id", "thread_id", "chunk_seq", name="uq_yp_thread_message_chunk_seq"),
        comment="线程消息历史追加分块表",
    )
    op.create_index(op.f("ix_yp_thread_message_chunk_tenant_id"), "yp_thread_message_chunk", ["tenant_id"], unique=False)
    op.create_index(op.f("ix_yp_thread_message_chunk_run_id"), "yp_thread_message_chunk", ["run_id"], unique=False)
    op.create_index("ix_yp_thread_message_chunk_thread_seq", "yp_thread_message_chunk", ["thread_id", "chunk_seq"], unique=False)

    # 6. 新建严格租户表 yp_session_inbox_event
    op.create_table(
        "yp_session_inbox_event",
        sa.Column("id", sa.String(length=36), nullable=False, comment="收件箱事件 ID"),
        sa.Column("tenant_id", sa.Integer(), nullable=False, server_default="1", comment="所属租户 ID"),
        sa.Column("session_id", sa.String(length=36), nullable=False, comment="目标会话 ID"),
        sa.Column("thread_id", sa.String(length=36), nullable=False, comment="目标检查点线程 ID"),
        sa.Column("owner_id", sa.Integer(), nullable=False, comment="会话所属用户 ID"),
        sa.Column("space_id", sa.String(length=36), nullable=True, comment="所属协作空间 ID；个人会话为空"),
        sa.Column(
            "source_kind",
            sa.String(length=32),
            nullable=False,
            comment="事件来源类型：subagent_terminal / subagent_blocked / workspace_task_terminal / external_signal",
        ),
        sa.Column("source_run_id", sa.String(length=36), nullable=True, comment="产生该事件的来源运行 ID"),
        sa.Column("payload", sa.JSON(), nullable=False, comment="事件结构化载荷"),
        sa.Column("state", sa.String(length=16), nullable=False, server_default="pending", comment="收件箱事件状态：pending / claimed / consumed / expired"),
        sa.Column("due_at", ShanghaiDateTime(), nullable=False, comment="最早可唤醒或消费时间"),
        sa.Column("lease_token", sa.String(length=36), nullable=True, comment="当前认领该事件的 Worker 租约令牌"),
        sa.Column("lease_expires_at", ShanghaiDateTime(), nullable=True, comment="事件认领租约过期时间"),
        sa.Column("consumed_by_run_id", sa.String(length=36), nullable=True, comment="最终消费该事件的主运行 ID"),
        sa.Column("create_time", ShanghaiDateTime(), nullable=False, comment="创建时间"),
        sa.Column("update_time", ShanghaiDateTime(), nullable=False, comment="更新时间"),
        sa.Column("is_deleted", sa.BigInteger(), nullable=True, comment="逻辑删除标识"),
        sa.Column("status", sa.BigInteger(), nullable=True, comment="状态(通用字段)"),
        sa.PrimaryKeyConstraint("id"),
        comment="会话响应式事件收件箱表",
    )
    op.create_index(op.f("ix_yp_session_inbox_event_tenant_id"), "yp_session_inbox_event", ["tenant_id"], unique=False)
    op.create_index(op.f("ix_yp_session_inbox_event_session_id"), "yp_session_inbox_event", ["session_id"], unique=False)
    op.create_index(op.f("ix_yp_session_inbox_event_thread_id"), "yp_session_inbox_event", ["thread_id"], unique=False)
    op.create_index(op.f("ix_yp_session_inbox_event_owner_id"), "yp_session_inbox_event", ["owner_id"], unique=False)
    op.create_index(op.f("ix_yp_session_inbox_event_space_id"), "yp_session_inbox_event", ["space_id"], unique=False)
    op.create_index(op.f("ix_yp_session_inbox_event_source_run_id"), "yp_session_inbox_event", ["source_run_id"], unique=False)
    op.create_index(
        "ix_yp_session_inbox_pending_due",
        "yp_session_inbox_event",
        ["state", "due_at", "thread_id"],
        unique=False,
        sqlite_where=sa.text("state IN ('pending', 'claimed') AND is_deleted = 0"),
        postgresql_where=sa.text("state IN ('pending', 'claimed') AND is_deleted = 0"),
    )
    op.create_index(
        "uq_yp_session_inbox_source",
        "yp_session_inbox_event",
        ["tenant_id", "session_id", "source_kind", "source_run_id"],
        unique=True,
        sqlite_where=sa.text("source_run_id IS NOT NULL AND is_deleted = 0"),
        postgresql_where=sa.text("source_run_id IS NOT NULL AND is_deleted = 0"),
    )

    # 7. PostgreSQL 启用两张新表的严格行级安全策略（与 005/006 一致）
    if is_pg:
        for table_name in _PG_WAVE2_STRICT_RLS_TABLES:
            op.execute(f"ALTER TABLE {table_name} ENABLE ROW LEVEL SECURITY")
            op.execute(f"ALTER TABLE {table_name} FORCE ROW LEVEL SECURITY")
            op.execute(
                f"""CREATE POLICY {table_name}_tenant_isolation ON {table_name}
                USING (
                    current_setting('app.bypass_rls', true) = 'on'
                    OR tenant_id = NULLIF(current_setting('app.current_tenant_id', true), '')::integer
                )
                WITH CHECK (
                    current_setting('app.bypass_rls', true) = 'on'
                    OR tenant_id = NULLIF(current_setting('app.current_tenant_id', true), '')::integer
                )"""
            )


def downgrade() -> None:
    bind = op.get_bind()
    is_pg = bind.dialect.name == "postgresql"

    if is_pg:
        for table_name in _PG_WAVE2_STRICT_RLS_TABLES:
            op.execute(f"DROP POLICY IF EXISTS {table_name}_tenant_isolation ON {table_name}")
            op.execute(f"ALTER TABLE {table_name} NO FORCE ROW LEVEL SECURITY")
            op.execute(f"ALTER TABLE {table_name} DISABLE ROW LEVEL SECURITY")

    op.drop_index("uq_yp_session_inbox_source", table_name="yp_session_inbox_event")
    op.drop_index("ix_yp_session_inbox_pending_due", table_name="yp_session_inbox_event")
    op.drop_index(op.f("ix_yp_session_inbox_event_source_run_id"), table_name="yp_session_inbox_event")
    op.drop_index(op.f("ix_yp_session_inbox_event_space_id"), table_name="yp_session_inbox_event")
    op.drop_index(op.f("ix_yp_session_inbox_event_owner_id"), table_name="yp_session_inbox_event")
    op.drop_index(op.f("ix_yp_session_inbox_event_thread_id"), table_name="yp_session_inbox_event")
    op.drop_index(op.f("ix_yp_session_inbox_event_session_id"), table_name="yp_session_inbox_event")
    op.drop_index(op.f("ix_yp_session_inbox_event_tenant_id"), table_name="yp_session_inbox_event")
    op.drop_table("yp_session_inbox_event")

    op.drop_index("ix_yp_thread_message_chunk_thread_seq", table_name="yp_thread_message_chunk")
    op.drop_index(op.f("ix_yp_thread_message_chunk_run_id"), table_name="yp_thread_message_chunk")
    op.drop_index(op.f("ix_yp_thread_message_chunk_tenant_id"), table_name="yp_thread_message_chunk")
    op.drop_table("yp_thread_message_chunk")

    with op.batch_alter_table("yp_agent_session") as batch_op:
        batch_op.drop_column("topic_digest_json")
        batch_op.drop_column("last_reply_preview")
        batch_op.drop_column("last_reply_seq")

    with op.batch_alter_table("yp_run_step_snapshot") as batch_op:
        batch_op.drop_column("message_refs_json")

    op.drop_index("ix_yp_run_interrupt_pending_corr", table_name="yp_run_interrupt")
    op.drop_index("ix_yp_run_interrupt_pending_resume", table_name="yp_run_interrupt")
    with op.batch_alter_table("yp_run_interrupt") as batch_op:
        batch_op.drop_column("correlation_key")
        batch_op.drop_column("resume_at")

    with op.batch_alter_table("yp_agent_run") as batch_op:
        batch_op.drop_column("reported_reasoning_tokens")
        batch_op.drop_column("reported_output_tokens")
        batch_op.drop_column("reported_cached_input_tokens")
        batch_op.drop_column("reported_input_tokens")
