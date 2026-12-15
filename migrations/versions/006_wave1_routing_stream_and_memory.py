# -*- coding: utf-8 -*-
"""Wave 1 增量迁移：协作空间持久化路由列、运行细粒度执行阶段与流式折叠列、五张多租户记忆表与 PG 扩展/RLS。

Revision ID: 006
Revises: 005
Create Date: 2026-12-15 21:40:00
"""

from collections.abc import Sequence

import sqlalchemy as sa
from alembic import op
from sqlalchemy.exc import SQLAlchemyError

from app.models.base import ShanghaiDateTime

revision: str = "006"
down_revision: str | Sequence[str] | None = "005"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None

_PG_MEMORY_STRICT_RLS_TABLES: tuple[str, ...] = (
    "yp_memory_scope",
    "yp_memory_item",
    "yp_memory_evidence",
    "yp_memory_job",
    "yp_memory_projection",
)


def upgrade() -> None:
    bind = op.get_bind()
    is_pg = bind.dialect.name == "postgresql"

    # 1. 协作空间消息表 yp_collab_message：持久化异步路由 7 列 + 部分索引
    with op.batch_alter_table("yp_collab_message") as batch_op:
        batch_op.add_column(
            sa.Column(
                "routing_state",
                sa.String(length=16),
                nullable=False,
                server_default="none",
                comment="异步路由状态：none 无需路由 / pending 待认领 / claimed 已认领 / done 已完成 / skipped 已跳过",
            )
        )
        batch_op.add_column(
            sa.Column(
                "routing_mode",
                sa.String(length=16),
                nullable=True,
                comment="异步路由模式：explicit 显式点名话题路由 / ambient 智能感知环境路由",
            )
        )
        batch_op.add_column(
            sa.Column(
                "routing_payload",
                sa.JSON(),
                nullable=True,
                comment="异步路由持久化上下文载荷（显式待路由目标规格、技能、思考模式等）",
            )
        )
        batch_op.add_column(
            sa.Column(
                "routing_due_at",
                ShanghaiDateTime(),
                nullable=True,
                comment="异步路由最早可认领执行时间（含智能感知防抖延迟或瞬时重试退避）",
            )
        )
        batch_op.add_column(
            sa.Column(
                "routing_lease_token",
                sa.String(length=36),
                nullable=True,
                comment="当前认领该路由任务的 Worker 租约令牌",
            )
        )
        batch_op.add_column(
            sa.Column(
                "routing_lease_expires_at",
                ShanghaiDateTime(),
                nullable=True,
                comment="当前路由认领租约过期时间",
            )
        )
        batch_op.add_column(
            sa.Column(
                "routing_attempts",
                sa.Integer(),
                nullable=False,
                server_default="0",
                comment="异步路由累计认领尝试次数（超限自动跳过）",
            )
        )

    op.create_index(
        "ix_yp_collab_message_routing_due",
        "yp_collab_message",
        ["routing_due_at", "seq"],
        unique=False,
        sqlite_where=sa.text("routing_state IN ('pending', 'claimed') AND is_deleted = 0"),
        postgresql_where=sa.text("routing_state IN ('pending', 'claimed') AND is_deleted = 0"),
    )

    # 2. 智能体运行表 yp_agent_run：细粒度执行阶段与活跃中断投影列 + 无损回填 + 活跃队列部分索引
    with op.batch_alter_table("yp_agent_run") as batch_op:
        batch_op.add_column(
            sa.Column(
                "execution_phase",
                sa.String(length=24),
                nullable=False,
                server_default="queued",
                comment="细粒度执行阶段投影（queued/preparing/thinking/tool_executing/compacting/waiting_human/waiting_subagents/sleeping/finishing/terminal）",
            )
        )
        batch_op.add_column(
            sa.Column(
                "active_interrupt_kind",
                sa.String(length=24),
                nullable=True,
                comment="当前活跃中断类型投影；非中断态为空",
            )
        )

    if is_pg:
        op.execute("SELECT set_config('app.bypass_rls', 'on', true)")
    op.execute(
        """
        UPDATE yp_agent_run
        SET execution_phase = CASE state
            WHEN 'completed' THEN 'terminal'
            WHEN 'failed' THEN 'terminal'
            WHEN 'cancelled' THEN 'terminal'
            WHEN 'timed_out' THEN 'terminal'
            WHEN 'cancel_requested' THEN 'finishing'
            WHEN 'running' THEN 'preparing'
            WHEN 'interrupted' THEN 'waiting_human'
            ELSE 'queued'
        END
        """
    )

    op.create_index(
        "ix_yp_agent_run_active_queue",
        "yp_agent_run",
        ["state", "create_time", "id"],
        unique=False,
        sqlite_where=sa.text("state IN ('queued', 'running', 'interrupted', 'cancel_requested') AND is_deleted = 0"),
        postgresql_where=sa.text("state IN ('queued', 'running', 'interrupted', 'cancel_requested') AND is_deleted = 0"),
    )

    # 3. 运行事件表 yp_agent_run_event：AG-UI 块末尾帧序号与折叠块切片元数据列 + 索引
    with op.batch_alter_table("yp_agent_run_event") as batch_op:
        batch_op.add_column(
            sa.Column(
                "ag_ui_seq",
                sa.Integer(),
                nullable=True,
                comment="标准 AG-UI 协议帧块末尾序号（空值表示历史逐行协议事件或非 AG-UI 内部事件）",
            )
        )
        batch_op.add_column(
            sa.Column(
                "ag_ui_chunks",
                sa.JSON(),
                nullable=True,
                comment='折叠增量块切片元数据，格式 {"start": 起始帧序号, "lens": [分片字符长度, ...]}',
            )
        )

    op.create_index("ix_run_event_run_ag_ui_seq", "yp_agent_run_event", ["run_id", "ag_ui_seq"], unique=False)

    # 4. 五张多租户记忆域严格隔离表
    op.create_table(
        "yp_memory_scope",
        sa.Column("id", sa.Integer(), autoincrement=True, nullable=False, comment="主键 ID"),
        sa.Column("tenant_id", sa.Integer(), nullable=False, comment="所属租户 ID"),
        sa.Column("kind", sa.String(length=24), nullable=False, comment="范围维度：personal / agent / project / project_agent / space"),
        sa.Column("subject_key", sa.String(length=64), nullable=False, comment="范围主体键：用户 ID、项目 ID 或群 ID"),
        sa.Column("agent_id", sa.Integer(), nullable=True, comment="Agent 专属范围的稳定 Agent ID；通用范围为空"),
        sa.Column("owner_user_id", sa.Integer(), nullable=True, comment="个人或项目范围的管理者用户 ID；群范围为空"),
        sa.Column("settings", sa.JSON(), nullable=False, comment="范围策略设置：学习模式、项目读取模式、开关等"),
        sa.Column("policy_version", sa.Integer(), nullable=False, server_default="1", comment="范围策略版本，变更后在途提炼结果失效"),
        sa.Column("enabled_since_at", ShanghaiDateTime(), nullable=True, comment="后台提炼启用水位时间，仅处理之后的来源"),
        sa.Column("archived", sa.Boolean(), nullable=False, comment="所属项目或群已删除或归档时取消可见性"),
        sa.Column("create_time", ShanghaiDateTime(), nullable=False, comment="创建时间"),
        sa.Column("update_time", ShanghaiDateTime(), nullable=False, comment="更新时间"),
        sa.Column("is_deleted", sa.BigInteger(), nullable=True, comment="逻辑删除标识"),
        sa.Column("status", sa.BigInteger(), nullable=True, comment="状态(通用字段)"),
        sa.PrimaryKeyConstraint("id"),
        comment="记忆归属范围表（个人、个人与 Agent、项目、项目内 Agent、群）",
    )
    op.create_index(op.f("ix_yp_memory_scope_tenant_id"), "yp_memory_scope", ["tenant_id"], unique=False)
    op.create_index(op.f("ix_yp_memory_scope_owner_user_id"), "yp_memory_scope", ["owner_user_id"], unique=False)
    op.create_index(
        "uq_yp_memory_scope_subject",
        "yp_memory_scope",
        ["tenant_id", "kind", "subject_key"],
        unique=True,
        sqlite_where=sa.text("agent_id IS NULL"),
        postgresql_where=sa.text("agent_id IS NULL"),
    )
    op.create_index(
        "uq_yp_memory_scope_subject_agent",
        "yp_memory_scope",
        ["tenant_id", "kind", "subject_key", "agent_id"],
        unique=True,
        sqlite_where=sa.text("agent_id IS NOT NULL"),
        postgresql_where=sa.text("agent_id IS NOT NULL"),
    )

    op.create_table(
        "yp_memory_item",
        sa.Column("id", sa.Integer(), autoincrement=True, nullable=False, comment="主键 ID"),
        sa.Column("tenant_id", sa.Integer(), nullable=False, comment="所属租户 ID"),
        sa.Column("scope_id", sa.Integer(), nullable=False, comment="所属记忆范围 ID"),
        sa.Column("kind", sa.String(length=16), nullable=False, comment="记忆类别：preference / fact / decision / experience"),
        sa.Column("subject", sa.String(length=255), nullable=False, comment="记忆主题或适用对象"),
        sa.Column("content", sa.Text(), nullable=False, comment="记忆正文；遗忘后清空"),
        sa.Column("applies_when", sa.String(length=512), nullable=True, comment="适用条件"),
        sa.Column("pref_key", sa.String(length=128), nullable=True, comment="可枚举偏好的稳定键；同范围同键仅一条生效"),
        sa.Column("valid_from", ShanghaiDateTime(), nullable=True, comment="有效期起点"),
        sa.Column("valid_to", ShanghaiDateTime(), nullable=True, comment="有效期终点"),
        sa.Column("revision", sa.Integer(), nullable=False, server_default="1", comment="乐观锁修订号"),
        sa.Column(
            "state",
            sa.String(length=24),
            nullable=False,
            server_default="pending_review",
            comment="条目状态：pending_review / active / applied / rejected / invalidated / forgotten",
        ),
        sa.Column("pinned", sa.Boolean(), nullable=False, comment="是否置顶为常驻记忆"),
        sa.Column("target_item_id", sa.Integer(), nullable=True, comment="修订建议所替换的生效条目 ID"),
        sa.Column("expected_revision", sa.Integer(), nullable=True, comment="修订建议基于的目标条目修订号"),
        sa.Column("operation_key", sa.String(length=128), nullable=True, comment="同范围操作幂等键"),
        sa.Column("request_digest", sa.String(length=64), nullable=True, comment="幂等请求摘要，同键异参拒绝"),
        sa.Column("origin", sa.String(length=16), nullable=False, server_default="manual", comment="写入来源：manual / tool / extractor"),
        sa.Column("proposed_by_agent_id", sa.Integer(), nullable=True, comment="提议该条目的 Agent ID"),
        sa.Column("created_by_user_id", sa.Integer(), nullable=True, comment="创建或触发该条目的用户 ID"),
        sa.Column("confirmed_by_user_id", sa.Integer(), nullable=True, comment="确认生效的用户 ID"),
        sa.Column("confirmed_at", ShanghaiDateTime(), nullable=True, comment="确认生效时间"),
        sa.Column("extractor_version", sa.String(length=64), nullable=True, comment="提炼插件、模型与提示词版本标识"),
        sa.Column("review_note", sa.String(length=255), nullable=True, comment="提议原因或审核备注"),
        sa.Column("create_time", ShanghaiDateTime(), nullable=False, comment="创建时间"),
        sa.Column("update_time", ShanghaiDateTime(), nullable=False, comment="更新时间"),
        sa.Column("is_deleted", sa.BigInteger(), nullable=True, comment="逻辑删除标识"),
        sa.Column("status", sa.BigInteger(), nullable=True, comment="状态(通用字段)"),
        sa.PrimaryKeyConstraint("id"),
        comment="记忆条目表（生效条目原位递增版本，待审建议为带目标与预期版本的独立行）",
    )
    op.create_index(op.f("ix_yp_memory_item_tenant_id"), "yp_memory_item", ["tenant_id"], unique=False)
    op.create_index("ix_yp_memory_item_scope_state", "yp_memory_item", ["tenant_id", "scope_id", "state", "pinned"], unique=False)
    op.create_index("ix_yp_memory_item_target", "yp_memory_item", ["tenant_id", "target_item_id", "state"], unique=False)
    op.create_index(
        "uq_yp_memory_item_operation",
        "yp_memory_item",
        ["tenant_id", "scope_id", "operation_key"],
        unique=True,
        sqlite_where=sa.text("operation_key IS NOT NULL"),
        postgresql_where=sa.text("operation_key IS NOT NULL"),
    )
    op.create_index(
        "uq_yp_memory_item_active_pref",
        "yp_memory_item",
        ["tenant_id", "scope_id", "pref_key"],
        unique=True,
        sqlite_where=sa.text("state = 'active' AND pref_key IS NOT NULL"),
        postgresql_where=sa.text("state = 'active' AND pref_key IS NOT NULL"),
    )

    op.create_table(
        "yp_memory_evidence",
        sa.Column("id", sa.Integer(), autoincrement=True, nullable=False, comment="主键 ID"),
        sa.Column("tenant_id", sa.Integer(), nullable=False, comment="所属租户 ID"),
        sa.Column("scope_id", sa.Integer(), nullable=False, comment="所属记忆范围 ID"),
        sa.Column("item_id", sa.Integer(), nullable=True, comment="关联记忆条目 ID"),
        sa.Column("item_revision", sa.Integer(), nullable=True, comment="证据对应的条目修订号"),
        sa.Column("source_type", sa.String(length=24), nullable=False, comment="来源类型：manual / run_message / space_message"),
        sa.Column("source_id", sa.String(length=64), nullable=False, comment="不可变来源 ID"),
        sa.Column("source_version", sa.String(length=64), nullable=True, comment="来源版本或序号"),
        sa.Column("locator", sa.String(length=255), nullable=True, comment="证据定位信息"),
        sa.Column("source_state", sa.String(length=16), nullable=False, server_default="valid", comment="来源状态：valid / withdrawn"),
        sa.Column("claim_digest", sa.String(length=64), nullable=True, comment="断言摘要，用于抑制墓碑匹配"),
        sa.Column("suppressed", sa.Boolean(), nullable=False, comment="是否为遗忘或驳回后的抑制墓碑"),
        sa.Column("suppression_reason", sa.String(length=16), nullable=True, comment="抑制原因：rejected / forgotten"),
        sa.Column("create_time", ShanghaiDateTime(), nullable=False, comment="创建时间"),
        sa.Column("update_time", ShanghaiDateTime(), nullable=False, comment="更新时间"),
        sa.Column("is_deleted", sa.BigInteger(), nullable=True, comment="逻辑删除标识"),
        sa.Column("status", sa.BigInteger(), nullable=True, comment="状态(通用字段)"),
        sa.PrimaryKeyConstraint("id"),
        comment="记忆证据与来源抑制墓碑表",
    )
    op.create_index(op.f("ix_yp_memory_evidence_tenant_id"), "yp_memory_evidence", ["tenant_id"], unique=False)
    op.create_index("ix_yp_memory_evidence_source", "yp_memory_evidence", ["tenant_id", "source_type", "source_id"], unique=False)
    op.create_index("ix_yp_memory_evidence_item", "yp_memory_evidence", ["tenant_id", "item_id"], unique=False)
    op.create_index("ix_yp_memory_evidence_suppressed", "yp_memory_evidence", ["tenant_id", "scope_id", "suppressed"], unique=False)

    op.create_table(
        "yp_memory_job",
        sa.Column("id", sa.Integer(), autoincrement=True, nullable=False, comment="主键 ID"),
        sa.Column("tenant_id", sa.Integer(), nullable=False, comment="所属租户 ID"),
        sa.Column("kind", sa.String(length=16), nullable=False, comment="任务类型：extract / index"),
        sa.Column("scope_id", sa.Integer(), nullable=True, comment="关联记忆范围 ID"),
        sa.Column("item_id", sa.Integer(), nullable=True, comment="关联记忆条目 ID"),
        sa.Column("payload", sa.JSON(), nullable=False, comment="任务引用参数（来源引用、目标修订号、操作），不含正文"),
        sa.Column("policy_version", sa.Integer(), nullable=True, comment="入队时的范围策略版本"),
        sa.Column("dedupe_key", sa.String(length=191), nullable=False, comment="任务幂等去重键"),
        sa.Column("state", sa.String(length=16), nullable=False, server_default="pending", comment="任务状态：pending / claimed / done / failed / skipped"),
        sa.Column("attempts", sa.Integer(), nullable=False, server_default="0", comment="已领取执行次数"),
        sa.Column("due_at", ShanghaiDateTime(), nullable=False, comment="可领取时间"),
        sa.Column("lease_token", sa.String(length=36), nullable=True, comment="执行者租约令牌"),
        sa.Column("lease_expires_at", ShanghaiDateTime(), nullable=True, comment="执行者租约到期时间"),
        sa.Column("last_error", sa.String(length=255), nullable=True, comment="最近一次脱敏失败原因"),
        sa.Column("create_time", ShanghaiDateTime(), nullable=False, comment="创建时间"),
        sa.Column("update_time", ShanghaiDateTime(), nullable=False, comment="更新时间"),
        sa.Column("is_deleted", sa.BigInteger(), nullable=True, comment="逻辑删除标识"),
        sa.Column("status", sa.BigInteger(), nullable=True, comment="状态(通用字段)"),
        sa.PrimaryKeyConstraint("id"),
        comment="记忆后台任务表（同事务入队，短事务租约领取）",
    )
    op.create_index(op.f("ix_yp_memory_job_tenant_id"), "yp_memory_job", ["tenant_id"], unique=False)
    op.create_index(
        "ix_yp_memory_job_due",
        "yp_memory_job",
        ["kind", "due_at", "id"],
        unique=False,
        sqlite_where=sa.text("state IN ('pending', 'claimed')"),
        postgresql_where=sa.text("state IN ('pending', 'claimed')"),
    )
    op.create_index("uq_yp_memory_job_dedupe", "yp_memory_job", ["tenant_id", "dedupe_key"], unique=True)

    op.create_table(
        "yp_memory_projection",
        sa.Column("id", sa.Integer(), autoincrement=True, nullable=False, comment="主键 ID"),
        sa.Column("tenant_id", sa.Integer(), nullable=False, comment="所属租户 ID"),
        sa.Column("scope_id", sa.Integer(), nullable=False, comment="所属记忆范围 ID"),
        sa.Column("item_id", sa.Integer(), nullable=False, comment="关联记忆条目 ID"),
        sa.Column("revision", sa.Integer(), nullable=False, comment="投影对应的条目修订号"),
        sa.Column("index_generation", sa.String(length=64), nullable=False, comment="索引代号（向量模型、维数或切分规则变化时更换）"),
        sa.Column("search_text", sa.Text(), nullable=False, comment="词法检索文本"),
        sa.Column("embedding_json", sa.Text(), nullable=True, comment="向量 JSON 数组文本；无可用向量模型时为空"),
        sa.Column("embedding_key", sa.String(length=64), nullable=True, comment="向量模型与维数标识"),
        sa.Column("embedding_dim", sa.Integer(), nullable=True, comment="向量维数"),
        sa.Column("create_time", ShanghaiDateTime(), nullable=False, comment="创建时间"),
        sa.Column("update_time", ShanghaiDateTime(), nullable=False, comment="更新时间"),
        sa.Column("is_deleted", sa.BigInteger(), nullable=True, comment="逻辑删除标识"),
        sa.Column("status", sa.BigInteger(), nullable=True, comment="状态(通用字段)"),
        sa.PrimaryKeyConstraint("id"),
        comment="记忆检索派生投影表（可删除重建，按索引代号隔离）",
    )
    op.create_index(op.f("ix_yp_memory_projection_tenant_id"), "yp_memory_projection", ["tenant_id"], unique=False)
    op.create_index("uq_yp_memory_projection_item_gen", "yp_memory_projection", ["tenant_id", "item_id", "index_generation"], unique=True)
    op.create_index("ix_yp_memory_projection_scope", "yp_memory_projection", ["tenant_id", "index_generation", "scope_id"], unique=False)

    # 5. PostgreSQL 扩展（pg_trgm + SAVEPOINT 尝试 vector）、trgm GIN 索引与 5 张记忆表严格 RLS
    if is_pg:
        op.execute("CREATE EXTENSION IF NOT EXISTS pg_trgm")
        try:
            with bind.begin_nested():
                bind.execute(sa.text("CREATE EXTENSION IF NOT EXISTS vector"))
        except SQLAlchemyError:
            # 未安装 pgvector 扩展的 PostgreSQL 实例自动降级为纯词法/应用内评分，不阻断迁移
            pass
        op.execute("CREATE INDEX IF NOT EXISTS ix_yp_memory_projection_trgm ON yp_memory_projection USING gin (search_text gin_trgm_ops)")
        for table_name in _PG_MEMORY_STRICT_RLS_TABLES:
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
        for table_name in _PG_MEMORY_STRICT_RLS_TABLES:
            op.execute(f"DROP POLICY IF EXISTS {table_name}_tenant_isolation ON {table_name}")
            op.execute(f"ALTER TABLE {table_name} NO FORCE ROW LEVEL SECURITY")
            op.execute(f"ALTER TABLE {table_name} DISABLE ROW LEVEL SECURITY")
        op.execute("DROP INDEX IF EXISTS ix_yp_memory_projection_trgm")

    op.drop_index("ix_yp_memory_projection_scope", table_name="yp_memory_projection")
    op.drop_index("uq_yp_memory_projection_item_gen", table_name="yp_memory_projection")
    op.drop_index(op.f("ix_yp_memory_projection_tenant_id"), table_name="yp_memory_projection")
    op.drop_table("yp_memory_projection")

    op.drop_index("uq_yp_memory_job_dedupe", table_name="yp_memory_job")
    op.drop_index("ix_yp_memory_job_due", table_name="yp_memory_job")
    op.drop_index(op.f("ix_yp_memory_job_tenant_id"), table_name="yp_memory_job")
    op.drop_table("yp_memory_job")

    op.drop_index("ix_yp_memory_evidence_suppressed", table_name="yp_memory_evidence")
    op.drop_index("ix_yp_memory_evidence_item", table_name="yp_memory_evidence")
    op.drop_index("ix_yp_memory_evidence_source", table_name="yp_memory_evidence")
    op.drop_index(op.f("ix_yp_memory_evidence_tenant_id"), table_name="yp_memory_evidence")
    op.drop_table("yp_memory_evidence")

    op.drop_index("uq_yp_memory_item_active_pref", table_name="yp_memory_item")
    op.drop_index("uq_yp_memory_item_operation", table_name="yp_memory_item")
    op.drop_index("ix_yp_memory_item_target", table_name="yp_memory_item")
    op.drop_index("ix_yp_memory_item_scope_state", table_name="yp_memory_item")
    op.drop_index(op.f("ix_yp_memory_item_tenant_id"), table_name="yp_memory_item")
    op.drop_table("yp_memory_item")

    op.drop_index("uq_yp_memory_scope_subject_agent", table_name="yp_memory_scope")
    op.drop_index("uq_yp_memory_scope_subject", table_name="yp_memory_scope")
    op.drop_index(op.f("ix_yp_memory_scope_owner_user_id"), table_name="yp_memory_scope")
    op.drop_index(op.f("ix_yp_memory_scope_tenant_id"), table_name="yp_memory_scope")
    op.drop_table("yp_memory_scope")

    op.drop_index("ix_run_event_run_ag_ui_seq", table_name="yp_agent_run_event")
    with op.batch_alter_table("yp_agent_run_event") as batch_op:
        batch_op.drop_column("ag_ui_chunks")
        batch_op.drop_column("ag_ui_seq")

    op.drop_index("ix_yp_agent_run_active_queue", table_name="yp_agent_run")
    with op.batch_alter_table("yp_agent_run") as batch_op:
        batch_op.drop_column("active_interrupt_kind")
        batch_op.drop_column("execution_phase")

    op.drop_index("ix_yp_collab_message_routing_due", table_name="yp_collab_message")
    with op.batch_alter_table("yp_collab_message") as batch_op:
        batch_op.drop_column("routing_attempts")
        batch_op.drop_column("routing_lease_expires_at")
        batch_op.drop_column("routing_lease_token")
        batch_op.drop_column("routing_due_at")
        batch_op.drop_column("routing_payload")
        batch_op.drop_column("routing_mode")
        batch_op.drop_column("routing_state")
