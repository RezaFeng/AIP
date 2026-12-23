# -*- coding: utf-8 -*-
"""Loom 单一初始数据库基线（53 张 loom_* 业务表、PostgreSQL 扩展索引与 RLS 隔离策略）。

Revision ID: 001
Revises:
Create Date: 2026-12-23 16:20:00
"""

from collections.abc import Sequence

from alembic import op
import sqlalchemy as sa

import app.models.base
import app.models.memory
from migrations.helpers import PG_EXTENSION_INDEX_SPECS

revision: str = "001"
down_revision: str | Sequence[str] | None = None
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None

_PG_STRICT_RLS_TABLES: tuple[str, ...] = (
    "loom_agent_message_attachment",
    "loom_agent_run",
    "loom_agent_run_event",
    "loom_agent_run_message",
    "loom_agent_session",
    "loom_approval_ticket",
    "loom_artifact",
    "loom_automation",
    "loom_automation_dispatch",
    "loom_collab_file",
    "loom_collab_message",
    "loom_collab_space",
    "loom_collab_space_agent",
    "loom_collab_space_member",
    "loom_mcp_user_credential",
    "loom_member_org_affiliation",
    "loom_memory_evidence",
    "loom_memory_item",
    "loom_memory_job",
    "loom_memory_scope",
    "loom_org_unit",
    "loom_project",
    "loom_project_file",
    "loom_role_binding",
    "loom_run_interrupt",
    "loom_run_mcp_tool",
    "loom_run_skill",
    "loom_run_step_snapshot",
    "loom_run_tool_action",
    "loom_sandbox_lease",
    "loom_session_inbox_event",
    "loom_tenant_member",
    "loom_thread_message_chunk",
)

_PG_DUAL_RLS_TABLES: tuple[str, ...] = (
    "loom_agent_config",
    "loom_agent_mcp_connection",
    "loom_agent_skill",
    "loom_audit_event",
    "loom_external_identity",
    "loom_mcp_connection",
    "loom_mcp_connection_tool",
    "loom_model_catalog",
    "loom_provider_connection",
    "loom_resource_grant",
    "loom_role",
    "loom_skill",
    "loom_skill_version",
)


def _ensure_pg_extensions(bind: sa.Connection) -> None:
    bind.execute(sa.text("CREATE EXTENSION IF NOT EXISTS pg_trgm"))
    bind.execute(sa.text("SAVEPOINT loom_pgvector_ext"))
    try:
        bind.execute(sa.text("CREATE EXTENSION IF NOT EXISTS vector"))
        bind.execute(sa.text("RELEASE SAVEPOINT loom_pgvector_ext"))
    except Exception:
        bind.execute(sa.text("ROLLBACK TO SAVEPOINT loom_pgvector_ext"))


def _create_pg_extension_indexes(bind: sa.Connection) -> None:
    has_vector = bool(bind.execute(sa.text("SELECT to_regtype('vector') IS NOT NULL")).scalar_one())
    for spec in PG_EXTENSION_INDEX_SPECS:
        if spec.access_method == "hnsw" and not has_vector:
            continue
        if spec.optional_pg_type is not None:
            has_type = bool(bind.execute(sa.text("SELECT to_regtype(:tname) IS NOT NULL"), {"tname": spec.optional_pg_type}).scalar_one())
            if not has_type:
                continue
        where_clause = f" WHERE {spec.predicate}" if spec.predicate else ""
        bind.execute(
            sa.text(
                f"CREATE INDEX IF NOT EXISTS {spec.index_name} "
                f"ON {spec.table_name} USING {spec.access_method} ({spec.key_expr} {spec.opclass_name}){where_clause}"
            )
        )


def _apply_pg_strict_rls(table_name: str) -> None:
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


def _apply_pg_dual_rls(table_name: str) -> None:
    op.execute(f"ALTER TABLE {table_name} ENABLE ROW LEVEL SECURITY")
    op.execute(f"ALTER TABLE {table_name} FORCE ROW LEVEL SECURITY")
    op.execute(
        f"""CREATE POLICY {table_name}_tenant_select ON {table_name}
        FOR SELECT
        USING (
            current_setting('app.bypass_rls', true) = 'on'
            OR tenant_id IS NULL
            OR tenant_id = NULLIF(current_setting('app.current_tenant_id', true), '')::integer
        )"""
    )
    op.execute(
        f"""CREATE POLICY {table_name}_tenant_insert ON {table_name}
        FOR INSERT
        WITH CHECK (
            current_setting('app.bypass_rls', true) = 'on'
            OR tenant_id = NULLIF(current_setting('app.current_tenant_id', true), '')::integer
        )"""
    )
    op.execute(
        f"""CREATE POLICY {table_name}_tenant_update ON {table_name}
        FOR UPDATE
        USING (
            current_setting('app.bypass_rls', true) = 'on'
            OR tenant_id = NULLIF(current_setting('app.current_tenant_id', true), '')::integer
        )
        WITH CHECK (
            current_setting('app.bypass_rls', true) = 'on'
            OR tenant_id = NULLIF(current_setting('app.current_tenant_id', true), '')::integer
        )"""
    )
    op.execute(
        f"""CREATE POLICY {table_name}_tenant_delete ON {table_name}
        FOR DELETE
        USING (
            current_setting('app.bypass_rls', true) = 'on'
            OR tenant_id = NULLIF(current_setting('app.current_tenant_id', true), '')::integer
        )"""
    )


def _drop_pg_rls_and_indexes() -> None:
    for table_name in _PG_STRICT_RLS_TABLES:
        op.execute(f"DROP POLICY IF EXISTS {table_name}_tenant_isolation ON {table_name}")
        op.execute(f"ALTER TABLE {table_name} NO FORCE ROW LEVEL SECURITY")
        op.execute(f"ALTER TABLE {table_name} DISABLE ROW LEVEL SECURITY")
    for table_name in _PG_DUAL_RLS_TABLES:
        op.execute(f"DROP POLICY IF EXISTS {table_name}_tenant_select ON {table_name}")
        op.execute(f"DROP POLICY IF EXISTS {table_name}_tenant_insert ON {table_name}")
        op.execute(f"DROP POLICY IF EXISTS {table_name}_tenant_update ON {table_name}")
        op.execute(f"DROP POLICY IF EXISTS {table_name}_tenant_delete ON {table_name}")
        op.execute(f"ALTER TABLE {table_name} NO FORCE ROW LEVEL SECURITY")
        op.execute(f"ALTER TABLE {table_name} DISABLE ROW LEVEL SECURITY")
    for spec in PG_EXTENSION_INDEX_SPECS:
        op.execute(f"DROP INDEX IF EXISTS {spec.index_name}")


def upgrade() -> None:
    bind = op.get_bind()
    if bind.dialect.name == "postgresql":
        _ensure_pg_extensions(bind)

    op.create_table(
        "loom_admin",
        sa.Column("id", sa.Integer(), autoincrement=True, nullable=False, comment="主键 ID"),
        sa.Column("username", sa.String(length=255), nullable=True, comment="用户名"),
        sa.Column("password", sa.String(length=255), nullable=True, comment="密码"),
        sa.Column("nickname", sa.String(length=128), nullable=True, comment="昵称"),
        sa.Column("phone", sa.String(length=64), nullable=True, comment="手机号"),
        sa.Column("mail", sa.String(length=256), nullable=True, comment="邮箱"),
        sa.Column("role", sa.String(length=16), nullable=False, comment="用户角色：admin 管理员，user 普通用户"),
        sa.Column("token_version", sa.Integer(), nullable=False, comment="令牌版本"),
        sa.Column("version", sa.Integer(), server_default="1", nullable=False, comment="并发乐观锁版本号"),
        sa.Column("last_login_at", app.models.base.ShanghaiDateTime(timezone=True), nullable=True, comment="最近登录时间"),
        sa.Column("create_time", app.models.base.ShanghaiDateTime(timezone=True), nullable=False, comment="创建时间"),
        sa.Column("update_time", app.models.base.ShanghaiDateTime(timezone=True), nullable=False, comment="更新时间"),
        sa.Column("is_deleted", sa.BigInteger(), nullable=True, comment="逻辑删除标识"),
        sa.Column("status", sa.BigInteger(), nullable=True, comment="状态(通用字段)"),
        sa.PrimaryKeyConstraint("id"),
        comment="用户表",
    )
    op.create_index("uq_loom_admin_mail", "loom_admin", ["mail"], unique=True)
    op.create_index("uq_loom_admin_username", "loom_admin", ["username"], unique=True)
    op.create_table(
        "loom_agent_config",
        sa.Column("id", sa.Integer(), autoincrement=True, nullable=False, comment="主键 ID"),
        sa.Column("tenant_id", sa.Integer(), nullable=True, comment="所属租户 ID；空值表示平台级统发共享智能体"),
        sa.Column("owner_id", sa.Integer(), nullable=False, comment="智能体所属用户 ID"),
        sa.Column("name", sa.String(length=128), nullable=False, comment="智能体名称"),
        sa.Column("description", sa.String(length=1024), nullable=True, comment="智能体描述"),
        sa.Column("icon", sa.String(length=128), nullable=True, comment="智能体图标标识"),
        sa.Column("category", sa.String(length=64), nullable=True, comment="智能体分类标签"),
        sa.Column("tags", sa.JSON(), server_default=sa.text("'[]'"), nullable=False, comment="智能体检索标签列表"),
        sa.Column("system_prompt", sa.Text(), nullable=False, comment="系统指令"),
        sa.Column("welcome_message", sa.String(length=2048), nullable=True, comment="欢迎语"),
        sa.Column("default_model_id", sa.Integer(), nullable=True, comment="默认模型 ID；系统默认主控留空时自动跟随平台默认可用模型"),
        sa.Column("summary_model_id", sa.Integer(), nullable=True, comment="上下文摘要专用快模型 ID；留空回退平台摘要默认或主模型"),
        sa.Column("fallback_model_ids", sa.JSON(), server_default=sa.text("'[]'"), nullable=False, comment="主模型不可用时的有序备选模型 ID 列表"),
        sa.Column("temperature", sa.Numeric(precision=3, scale=2), nullable=False, comment="生成温度"),
        sa.Column("max_output_tokens", sa.Integer(), nullable=True, comment="单次最大输出 Token 数，空值跟随供应商"),
        sa.Column(
            "thinking_mode", sa.String(length=16), server_default="auto", nullable=False, comment="模型思考模式：auto 跟随上游，enabled 启用，disabled 关闭"
        ),
        sa.Column("model_timeout_seconds", sa.Integer(), nullable=True, comment="单次模型生成超时秒数，空值不设置平台倒计时"),
        sa.Column("tool_timeout_seconds", sa.Integer(), nullable=False, comment="单次工具执行超时秒数"),
        sa.Column("enabled", sa.Boolean(), nullable=False, comment="是否启用"),
        sa.Column("is_system_default", sa.Boolean(), server_default=sa.text("0"), nullable=False, comment="是否为平台默认主控智能体（全局唯一、不可删除停用）"),
        sa.Column("space_id", sa.String(length=36), nullable=True, comment="归属协作空间 ID；非空表示该空间专属内置群助手配置实体，不在个人智能体列表暴露"),
        sa.Column("builtin_capabilities", sa.JSON(), nullable=False, comment="Agent 启用的平台内置能力列表"),
        sa.Column("delegation_card", sa.JSON(), server_default=sa.text("'{}'"), nullable=False, comment="多智能体协作委派契约（A2A DelegationCard）"),
        sa.Column("prompt_variables", sa.JSON(), server_default=sa.text("'[]'"), nullable=False, comment="允许在系统指令中渲染的安全运行时模板变量名"),
        sa.Column("version", sa.Integer(), nullable=False, comment="并发乐观锁配置版本号"),
        sa.Column("published_version", sa.Integer(), nullable=True, comment="当前已发布对外生效的配置版本号"),
        sa.Column("published_snapshot", sa.JSON(), nullable=True, comment="已发布对外生效的配置快照"),
        sa.Column("create_time", app.models.base.ShanghaiDateTime(timezone=True), nullable=False, comment="创建时间"),
        sa.Column("update_time", app.models.base.ShanghaiDateTime(timezone=True), nullable=False, comment="更新时间"),
        sa.Column("is_deleted", sa.BigInteger(), nullable=True, comment="逻辑删除标识"),
        sa.Column("status", sa.BigInteger(), nullable=True, comment="状态(通用字段)"),
        sa.PrimaryKeyConstraint("id"),
        comment="用户智能体配置与草稿主表",
    )
    op.create_index(op.f("ix_loom_agent_config_category"), "loom_agent_config", ["category"], unique=False)
    op.create_index(op.f("ix_loom_agent_config_is_system_default"), "loom_agent_config", ["is_system_default"], unique=False)
    op.create_index(op.f("ix_loom_agent_config_owner_id"), "loom_agent_config", ["owner_id"], unique=False)
    op.create_index(op.f("ix_loom_agent_config_space_id"), "loom_agent_config", ["space_id"], unique=False)
    op.create_index(op.f("ix_loom_agent_config_tenant_id"), "loom_agent_config", ["tenant_id"], unique=False)
    op.create_index(
        "uq_loom_agent_config_space_assistant",
        "loom_agent_config",
        ["space_id"],
        unique=True,
        sqlite_where=sa.text("space_id IS NOT NULL AND is_deleted = 0"),
        postgresql_where=sa.text("space_id IS NOT NULL AND is_deleted = 0"),
    )
    op.create_index(
        "uq_loom_agent_config_system_default",
        "loom_agent_config",
        ["tenant_id", "owner_id", "is_system_default"],
        unique=True,
        sqlite_where=sa.text("tenant_id IS NOT NULL AND is_system_default = 1 AND is_deleted = 0"),
        postgresql_where=sa.text("tenant_id IS NOT NULL AND is_system_default IS TRUE AND is_deleted = 0"),
    )
    op.create_table(
        "loom_agent_mcp_connection",
        sa.Column("id", sa.Integer(), autoincrement=True, nullable=False, comment="主键 ID"),
        sa.Column("tenant_id", sa.Integer(), nullable=True, comment="所属租户 ID；空值表示平台级统发共享智能体绑定"),
        sa.Column("agent_id", sa.Integer(), nullable=False, comment="智能体 ID"),
        sa.Column("connection_id", sa.Integer(), nullable=False, comment="绑定的 MCP 连接 ID"),
        sa.Column("selection_mode", sa.String(length=16), nullable=False, comment="Agent 绑定工具选择模式"),
        sa.Column("allowed_tool_names", sa.JSON(), nullable=False, comment="白名单模式下绑定的工具名列表"),
        sa.Column(
            "approval_mode",
            sa.String(length=24),
            server_default="inherit",
            nullable=False,
            comment="Agent 级别工具权限档位：inherit / read_only / controlled_write / auto_approve",
        ),
        sa.Column("create_time", app.models.base.ShanghaiDateTime(timezone=True), nullable=False, comment="创建时间"),
        sa.Column("update_time", app.models.base.ShanghaiDateTime(timezone=True), nullable=False, comment="更新时间"),
        sa.Column("is_deleted", sa.BigInteger(), nullable=True, comment="逻辑删除标识"),
        sa.Column("status", sa.BigInteger(), nullable=True, comment="状态(通用字段)"),
        sa.PrimaryKeyConstraint("id"),
        sa.UniqueConstraint("agent_id", "connection_id", name="uq_loom_agent_mcp_connection_pair"),
        comment="Agent 绑定的 MCP 连接与工具白名单策略",
    )
    op.create_index(op.f("ix_loom_agent_mcp_connection_agent_id"), "loom_agent_mcp_connection", ["agent_id"], unique=False)
    op.create_index(op.f("ix_loom_agent_mcp_connection_connection_id"), "loom_agent_mcp_connection", ["connection_id"], unique=False)
    op.create_index(op.f("ix_loom_agent_mcp_connection_tenant_id"), "loom_agent_mcp_connection", ["tenant_id"], unique=False)
    op.create_table(
        "loom_agent_message_attachment",
        sa.Column("id", sa.Integer(), autoincrement=True, nullable=False, comment="主键 ID"),
        sa.Column("tenant_id", sa.Integer(), server_default="1", nullable=False, comment="所属租户 ID"),
        sa.Column("message_id", sa.Integer(), nullable=False, comment="所属消息 ID"),
        sa.Column("artifact_id", sa.String(length=36), nullable=False, comment="上传文件 ID"),
        sa.Column("position", sa.Integer(), nullable=False, comment="消息内展示顺序"),
        sa.Column("filename", sa.String(length=255), nullable=False, comment="提交时文件名快照"),
        sa.Column("media_type", sa.String(length=128), nullable=False, comment="提交时文件类型快照"),
        sa.Column("byte_size", sa.BigInteger(), nullable=False, comment="提交时文件大小快照"),
        sa.Column("included_in_context", sa.Boolean(), nullable=False, comment="是否将文本内容送入本轮模型上下文"),
        sa.Column("create_time", app.models.base.ShanghaiDateTime(timezone=True), nullable=False, comment="创建时间"),
        sa.Column("update_time", app.models.base.ShanghaiDateTime(timezone=True), nullable=False, comment="更新时间"),
        sa.Column("is_deleted", sa.BigInteger(), nullable=True, comment="逻辑删除标识"),
        sa.Column("status", sa.BigInteger(), nullable=True, comment="状态(通用字段)"),
        sa.PrimaryKeyConstraint("id"),
        sa.UniqueConstraint("message_id", "artifact_id", name="uq_loom_agent_message_attachment_message_artifact"),
        sa.UniqueConstraint("message_id", "position", name="uq_loom_agent_message_attachment_message_position"),
        comment="会话用户消息的上传文件引用",
    )
    op.create_index("ix_loom_agent_message_attachment_artifact_id", "loom_agent_message_attachment", ["artifact_id"], unique=False)
    op.create_index(op.f("ix_loom_agent_message_attachment_message_id"), "loom_agent_message_attachment", ["message_id"], unique=False)
    op.create_index(op.f("ix_loom_agent_message_attachment_tenant_id"), "loom_agent_message_attachment", ["tenant_id"], unique=False)
    op.create_table(
        "loom_agent_run",
        sa.Column("id", sa.String(length=36), nullable=False, comment="运行 ID"),
        sa.Column("tenant_id", sa.Integer(), server_default="1", nullable=False, comment="所属租户 ID"),
        sa.Column("org_unit_id", sa.Integer(), nullable=True, comment="运行发起时所属主组织节点 ID"),
        sa.Column("owner_id", sa.Integer(), nullable=False, comment="运行所属用户 ID"),
        sa.Column("agent_id", sa.Integer(), nullable=True, comment="关联智能体 ID"),
        sa.Column("session_id", sa.String(length=36), nullable=True, comment="关联会话 ID"),
        sa.Column("parent_run_id", sa.String(length=36), nullable=True, comment="发起委派的父运行 ID"),
        sa.Column("trace_id", sa.String(length=32), nullable=True, comment="W3C 分布式追踪 Trace ID（主子运行自动继承）"),
        sa.Column(
            "trigger_source",
            sa.String(length=16),
            server_default="user",
            nullable=False,
            comment="运行发起源：user 主会话输入、delegation 主控委派、user_direct 用户直聊子代理、ambient 智能感知、handoff 受控转交",
        ),
        sa.Column(
            "execution_mode",
            sa.String(length=16),
            server_default="sync",
            nullable=False,
            comment="执行编排模式：sync（随父轮次同步）或 background（独立后台异步）",
        ),
        sa.Column("display_name", sa.String(length=128), nullable=True, comment="运行时展示名称（如子代理任务或角色名）"),
        sa.Column("agent_config_version", sa.Integer(), nullable=True, comment="提交时智能体配置版本"),
        sa.Column("agent_system_prompt", sa.Text(), nullable=True, comment="提交时系统指令快照"),
        sa.Column("agent_temperature", sa.Numeric(precision=3, scale=2), nullable=True, comment="提交时生成温度快照"),
        sa.Column("agent_max_output_tokens", sa.Integer(), nullable=True, comment="提交时最大输出 Token 数快照"),
        sa.Column("output_files", sa.JSON(none_as_null=True), nullable=True, comment="子代理声明的交付路径"),
        sa.Column("output_schema", sa.JSON(none_as_null=True), nullable=True, comment="子代理最终答复 JSON Schema"),
        sa.Column("task_list", sa.JSON(none_as_null=True), nullable=True, comment="运行期动态任务清单最新快照"),
        sa.Column("model_id", sa.Integer(), nullable=True, comment="运行时模型 ID"),
        sa.Column("agent_thinking_mode", sa.String(length=16), server_default="auto", nullable=False, comment="提交时模型思考模式快照"),
        sa.Column("agent_builtin_capabilities", sa.JSON(), nullable=False, comment="提交时固定的平台内置能力快照"),
        sa.Column("mentioned_agent_ids", sa.JSON(), server_default="[]", nullable=False, comment="用户本轮显式 @ 指定的专职智能体 ID 列表"),
        sa.Column(
            "workspace_mode",
            sa.String(length=16),
            server_default="shared",
            nullable=False,
            comment="子代理或运行工作区权限与隔离模式（shared/readonly/isolated）",
        ),
        sa.Column("pending_steering_messages", sa.JSON(), server_default="[]", nullable=False, comment="运行期间用户追加的待注入引导消息队列"),
        sa.Column("model_timeout_seconds", sa.Integer(), nullable=True, comment="单次模型生成超时秒数，空值不设置平台倒计时"),
        sa.Column("tool_timeout_seconds", sa.Integer(), nullable=False, comment="单次工具执行超时秒数"),
        sa.Column("max_queue_wait_seconds", sa.Integer(), nullable=True, comment="排队等待最长秒数"),
        sa.Column("queue_expires_at", app.models.base.ShanghaiDateTime(timezone=True), nullable=True, comment="排队等待截止时间"),
        sa.Column("model_call_count", sa.Integer(), server_default="0", nullable=False, comment="已开始的模型调用次数"),
        sa.Column("reported_total_tokens", sa.Integer(), server_default="0", nullable=False, comment="本次运行上游已报告的总 Token 数"),
        sa.Column("reported_input_tokens", sa.Integer(), server_default="0", nullable=False, comment="本次运行上游已报告的输入 Token 数"),
        sa.Column("reported_cached_input_tokens", sa.Integer(), server_default="0", nullable=False, comment="本次运行上游已报告的缓存命中输入 Token 数"),
        sa.Column("reported_output_tokens", sa.Integer(), server_default="0", nullable=False, comment="本次运行上游已报告的输出 Token 数"),
        sa.Column("reported_reasoning_tokens", sa.Integer(), server_default="0", nullable=False, comment="本次运行上游已报告的推理思考 Token 数"),
        sa.Column("require_mcp_approval", sa.Boolean(), nullable=False, comment="本轮使用者要求所有 MCP 调用均审批"),
        sa.Column("tool_call_count", sa.Integer(), server_default="0", nullable=False, comment="已开始的工具调用次数"),
        sa.Column("root_max_total_actions", sa.Integer(), nullable=True, comment="根任务累计动作上限（含工具与子代理派发；空值表示不设限）"),
        sa.Column("root_max_model_calls", sa.Integer(), nullable=True, comment="根任务累计模型调用次数上限（空值表示不设限）"),
        sa.Column("root_max_total_tokens", sa.BigInteger(), nullable=True, comment="根任务累计 Token 预算上限（空值表示不设限）"),
        sa.Column("root_settled_actions", sa.Integer(), server_default="0", nullable=False, comment="根任务已结算动作总数（含工具与子代理派发）"),
        sa.Column("root_settled_subagent_spawns", sa.Integer(), server_default="0", nullable=False, comment="根任务已结算子代理派发次数"),
        sa.Column("root_settled_model_calls", sa.Integer(), server_default="0", nullable=False, comment="根任务已结算模型调用次数"),
        sa.Column("root_settled_total_tokens", sa.BigInteger(), server_default="0", nullable=False, comment="根任务已结算总 Token 数"),
        sa.Column("root_settled_steps", sa.Integer(), server_default="0", nullable=False, comment="根任务已结算推理步骤数"),
        sa.Column("root_reserved_actions", sa.Integer(), server_default="0", nullable=False, comment="根任务在途预留动作数"),
        sa.Column("root_budget_version", sa.Integer(), server_default="0", nullable=False, comment="根任务预算账本并发更新版本号（与运行业务 version 解耦）"),
        sa.Column("thread_id", sa.String(length=36), nullable=False, comment="检查点线程 ID"),
        sa.Column("active_thread_id", sa.String(length=36), nullable=True, comment="未结束运行占用的检查点线程 ID"),
        sa.Column("request_key", sa.String(length=128), nullable=True, comment="用户提交幂等键"),
        sa.Column("ag_ui_run_id", sa.String(length=128), nullable=True, comment="标准 AG-UI 请求指定的首轮协议运行 ID"),
        sa.Column("state", sa.String(length=32), nullable=False, comment="运行状态"),
        sa.Column(
            "execution_phase",
            sa.String(length=24),
            server_default="queued",
            nullable=False,
            comment="细粒度执行阶段投影（queued/preparing/thinking/tool_executing/compacting/waiting_human/waiting_subagents/sleeping/finishing/terminal）",
        ),
        sa.Column("active_interrupt_kind", sa.String(length=24), nullable=True, comment="当前活跃中断类型投影；非中断态为空"),
        sa.Column("version", sa.Integer(), nullable=False, comment="并发更新版本号"),
        sa.Column("worker_id", sa.String(length=36), nullable=True, comment="当前持有执行权的 Worker 实例 ID（关联 loom_run_worker_heartbeat.id）"),
        sa.Column(
            "lease_epoch",
            sa.Integer(),
            server_default="0",
            nullable=False,
            comment="单调递增的运行执行世代号（每次认领、恢复或故障转移接管原子 +1，作为统一 CAS 写围栏）",
        ),
        sa.Column("recovery_attempt", sa.Integer(), server_default="0", nullable=False, comment="因持有者 Worker 失联触发的断点续跑故障转移累计次数"),
        sa.Column(
            "cancel_deadline_at", app.models.base.ShanghaiDateTime(timezone=True), nullable=True, comment="进入 cancel_requested 后的受控清理宽限截止时间"
        ),
        sa.Column(
            "cancel_epoch",
            sa.Integer(),
            server_default="0",
            nullable=False,
            comment="运行创建时继承的作用域取消世代号（早于会话当前 cancel_epoch 的迟到交付自动静默）",
        ),
        sa.Column(
            "delivery_target_session_id", sa.String(length=36), nullable=True, comment="异步子任务与受控转交的显式结果投递目标会话 ID；空值回退所属 session_id"
        ),
        sa.Column(
            "wait_dependency_ids",
            sa.JSON(),
            server_default="[]",
            nullable=False,
            comment="当前运行显式等待依赖的上游运行 ID 列表（多等待 DAG，创建时拒绝成环）",
        ),
        sa.Column("lease_token", sa.String(length=36), nullable=True, comment="执行器租约令牌"),
        sa.Column("lease_expires_at", app.models.base.ShanghaiDateTime(timezone=True), nullable=True, comment="执行器租约到期时间"),
        sa.Column("heartbeat_at", app.models.base.ShanghaiDateTime(timezone=True), nullable=True, comment="执行器最近心跳时间"),
        sa.Column("checkpoint_id", sa.String(length=128), nullable=True, comment="最近持久化检查点 ID"),
        sa.Column("failure_code", sa.String(length=32), nullable=True, comment="脱敏运行故障类别"),
        sa.Column("started_at", app.models.base.ShanghaiDateTime(timezone=True), nullable=True, comment="运行首次进入执行态（running）的时间"),
        sa.Column("finished_at", app.models.base.ShanghaiDateTime(timezone=True), nullable=True, comment="运行进入终态的时间"),
        sa.Column("automation_id", sa.String(length=36), nullable=True, comment="触发本次运行的自动化规则 ID；空值表示交互式运行"),
        sa.Column(
            "automation_approval_policy",
            sa.String(length=24),
            nullable=True,
            comment="自动化运行提交时固定的审批策略快照（wait_approval / deny_unapproved / auto_approve）",
        ),
        sa.Column("space_id", sa.String(length=36), nullable=True, comment="所属协作空间 ID；空值表示个人会话或独立运行"),
        sa.Column("project_id", sa.String(length=36), nullable=True, comment="提交时冻结的所属项目工作区 ID；空值表示非项目工作区运行"),
        sa.Column("project_instructions", sa.Text(), nullable=True, comment="提交时冻结的项目工作区指令快照"),
        sa.Column("triggered_by_user_id", sa.Integer(), nullable=True, comment="协作空间内发起本次唤醒的用户 ID"),
        sa.Column("credential_actor_id", sa.Integer(), nullable=True, comment="执行连接器与工具快照时使用的凭据主体用户 ID"),
        sa.Column("trigger_message_seq", sa.BigInteger(), nullable=True, comment="触发本次运行的空间消息单调序号"),
        sa.Column("handoff_from_run_id", sa.String(length=36), nullable=True, comment="触发本轮受控转交的来源运行 ID；空值表示非转交运行"),
        sa.Column("handoff_reason", sa.String(length=512), nullable=True, comment="专职智能体发起受控转交的原因说明"),
        sa.Column("create_time", app.models.base.ShanghaiDateTime(timezone=True), nullable=False, comment="创建时间"),
        sa.Column("update_time", app.models.base.ShanghaiDateTime(timezone=True), nullable=False, comment="更新时间"),
        sa.Column("is_deleted", sa.BigInteger(), nullable=True, comment="逻辑删除标识"),
        sa.Column("status", sa.BigInteger(), nullable=True, comment="状态(通用字段)"),
        sa.PrimaryKeyConstraint("id"),
        sa.UniqueConstraint("active_thread_id", name="uq_loom_agent_run_active_thread_id"),
        sa.UniqueConstraint("owner_id", "request_key", name="uq_loom_agent_run_owner_request_key"),
        comment="智能体运行任务表",
    )
    op.create_index(
        "ix_loom_agent_run_active_queue",
        "loom_agent_run",
        ["state", "create_time", "id"],
        unique=False,
        sqlite_where=sa.text("state IN ('queued', 'running', 'interrupted', 'cancel_requested') AND is_deleted = 0"),
        postgresql_where=sa.text("state IN ('queued', 'running', 'interrupted', 'cancel_requested') AND is_deleted = 0"),
    )
    op.create_index(op.f("ix_loom_agent_run_automation_id"), "loom_agent_run", ["automation_id"], unique=False)
    op.create_index("ix_loom_agent_run_created_id", "loom_agent_run", ["create_time", "id"], unique=False)
    op.create_index(op.f("ix_loom_agent_run_delivery_target_session_id"), "loom_agent_run", ["delivery_target_session_id"], unique=False)
    op.create_index(op.f("ix_loom_agent_run_handoff_from_run_id"), "loom_agent_run", ["handoff_from_run_id"], unique=False)
    op.create_index(op.f("ix_loom_agent_run_org_unit_id"), "loom_agent_run", ["org_unit_id"], unique=False)
    op.create_index(op.f("ix_loom_agent_run_owner_id"), "loom_agent_run", ["owner_id"], unique=False)
    op.create_index(op.f("ix_loom_agent_run_parent_run_id"), "loom_agent_run", ["parent_run_id"], unique=False)
    op.create_index("ix_loom_agent_run_parent_state", "loom_agent_run", ["parent_run_id", "state"], unique=False)
    op.create_index(op.f("ix_loom_agent_run_project_id"), "loom_agent_run", ["project_id"], unique=False)
    op.create_index(op.f("ix_loom_agent_run_queue_expires_at"), "loom_agent_run", ["queue_expires_at"], unique=False)
    op.create_index(op.f("ix_loom_agent_run_session_id"), "loom_agent_run", ["session_id"], unique=False)
    op.create_index("ix_loom_agent_run_session_parent_created", "loom_agent_run", ["session_id", "parent_run_id", "create_time", "id"], unique=False)
    op.create_index("ix_loom_agent_run_session_thread_created", "loom_agent_run", ["session_id", "thread_id", "create_time", "id"], unique=False)
    op.create_index(op.f("ix_loom_agent_run_space_id"), "loom_agent_run", ["space_id"], unique=False)
    op.create_index("ix_loom_agent_run_space_state_created", "loom_agent_run", ["space_id", "parent_run_id", "state", "create_time"], unique=False)
    op.create_index("ix_loom_agent_run_state_created_id", "loom_agent_run", ["state", "create_time", "id"], unique=False)
    op.create_index("ix_loom_agent_run_state_lease_expires", "loom_agent_run", ["state", "lease_expires_at"], unique=False)
    op.create_index("ix_loom_agent_run_state_queue_expires", "loom_agent_run", ["state", "queue_expires_at"], unique=False)
    op.create_index("ix_loom_agent_run_state_worker_id", "loom_agent_run", ["state", "worker_id"], unique=False)
    op.create_index(op.f("ix_loom_agent_run_tenant_id"), "loom_agent_run", ["tenant_id"], unique=False)
    op.create_index(op.f("ix_loom_agent_run_thread_id"), "loom_agent_run", ["thread_id"], unique=False)
    op.create_index(op.f("ix_loom_agent_run_trace_id"), "loom_agent_run", ["trace_id"], unique=False)
    op.create_index(op.f("ix_loom_agent_run_triggered_by_user_id"), "loom_agent_run", ["triggered_by_user_id"], unique=False)
    op.create_index(op.f("ix_loom_agent_run_worker_id"), "loom_agent_run", ["worker_id"], unique=False)
    op.create_table(
        "loom_agent_run_event",
        sa.Column("id", sa.Integer(), autoincrement=True, nullable=False, comment="主键 ID"),
        sa.Column("tenant_id", sa.Integer(), server_default="1", nullable=False, comment="所属租户 ID"),
        sa.Column("run_id", sa.String(length=36), nullable=False, comment="所属运行 ID"),
        sa.Column("sequence", sa.Integer(), nullable=False, comment="运行内单调事件序号"),
        sa.Column("protocol_version", sa.Integer(), nullable=False, comment="事件协议版本"),
        sa.Column("event_type", sa.String(length=32), nullable=False, comment="事件类型"),
        sa.Column("state", sa.String(length=32), nullable=False, comment="事件发生后的运行状态"),
        sa.Column("failure_code", sa.String(length=32), nullable=True, comment="脱敏运行故障类别"),
        sa.Column("content", sa.Text(), nullable=True, comment="可公开的模型文本增量"),
        sa.Column("tool_call_id", sa.String(length=36), nullable=True, comment="服务端生成的工具调用关联 ID"),
        sa.Column("tool_name", sa.String(length=128), nullable=True, comment="已授权工具名称"),
        sa.Column("details", sa.JSON(), nullable=True, comment="公开事件的版本化结构数据（工具入参与输出均经脱敏和截断，不含明文凭据或私有思考）"),
        sa.Column("artifact_id", sa.String(length=36), nullable=True, comment="已发布生成产物 ID"),
        sa.Column("ag_ui_seq", sa.Integer(), nullable=True, comment="标准 AG-UI 协议帧块末尾序号（空值表示历史逐行协议事件或非 AG-UI 内部事件）"),
        sa.Column("create_time", app.models.base.ShanghaiDateTime(timezone=True), nullable=False, comment="创建时间"),
        sa.Column("update_time", app.models.base.ShanghaiDateTime(timezone=True), nullable=False, comment="更新时间"),
        sa.Column("is_deleted", sa.BigInteger(), nullable=True, comment="逻辑删除标识"),
        sa.Column("status", sa.BigInteger(), nullable=True, comment="状态(通用字段)"),
        sa.PrimaryKeyConstraint("id"),
        sa.UniqueConstraint("run_id", "sequence", name="uq_loom_agent_run_event_run_sequence"),
        comment="智能体运行事件表",
    )
    op.create_index(op.f("ix_loom_agent_run_event_run_id"), "loom_agent_run_event", ["run_id"], unique=False)
    op.create_index(op.f("ix_loom_agent_run_event_tenant_id"), "loom_agent_run_event", ["tenant_id"], unique=False)
    op.create_index("ix_run_event_run_ag_ui_seq", "loom_agent_run_event", ["run_id", "ag_ui_seq"], unique=False)
    op.create_index("ix_run_event_run_call_type_seq", "loom_agent_run_event", ["run_id", "tool_call_id", "event_type", "sequence"], unique=False)
    op.create_index("ix_run_event_run_type_state_seq", "loom_agent_run_event", ["run_id", "event_type", "state", "sequence"], unique=False)
    op.create_table(
        "loom_agent_run_message",
        sa.Column("id", sa.Integer(), autoincrement=True, nullable=False, comment="主键 ID"),
        sa.Column("tenant_id", sa.Integer(), server_default="1", nullable=False, comment="所属租户 ID"),
        sa.Column("run_id", sa.String(length=36), nullable=False, comment="所属运行 ID"),
        sa.Column("owner_id", sa.Integer(), nullable=False, comment="消息所属用户 ID"),
        sa.Column("role", sa.String(length=16), nullable=False, comment="消息角色：user 或 assistant"),
        sa.Column("ag_ui_message_id", sa.String(length=128), nullable=True, comment="公开 AG-UI 消息 ID，用于完整历史一致性校验"),
        sa.Column("content", sa.Text(), nullable=False, comment="用户输入或最终可见回答"),
        sa.Column("create_time", app.models.base.ShanghaiDateTime(timezone=True), nullable=False, comment="创建时间"),
        sa.Column("update_time", app.models.base.ShanghaiDateTime(timezone=True), nullable=False, comment="更新时间"),
        sa.Column("is_deleted", sa.BigInteger(), nullable=True, comment="逻辑删除标识"),
        sa.Column("status", sa.BigInteger(), nullable=True, comment="状态(通用字段)"),
        sa.PrimaryKeyConstraint("id"),
        sa.UniqueConstraint("run_id", "role", name="uq_loom_agent_run_message_run_role"),
        comment="智能体运行可见消息表",
    )
    op.create_index(op.f("ix_loom_agent_run_message_owner_id"), "loom_agent_run_message", ["owner_id"], unique=False)
    op.create_index(op.f("ix_loom_agent_run_message_run_id"), "loom_agent_run_message", ["run_id"], unique=False)
    op.create_index(op.f("ix_loom_agent_run_message_tenant_id"), "loom_agent_run_message", ["tenant_id"], unique=False)
    op.create_table(
        "loom_agent_session",
        sa.Column("id", sa.String(length=36), nullable=False, comment="会话 ID"),
        sa.Column("tenant_id", sa.Integer(), server_default="1", nullable=False, comment="所属租户 ID"),
        sa.Column("owner_id", sa.Integer(), nullable=False, comment="会话所属用户 ID"),
        sa.Column("agent_id", sa.Integer(), nullable=True, comment="会话所属智能体 ID；空值表示通用对话"),
        sa.Column("model_id", sa.Integer(), nullable=True, comment="会话当前模型 ID；旧记录为空时从历史回填"),
        sa.Column("thread_id", sa.String(length=36), nullable=False, comment="专属检查点线程 ID"),
        sa.Column("committed_checkpoint_id", sa.String(length=128), nullable=True, comment="最近成功提交的检查点 ID"),
        sa.Column("title", sa.String(length=128), nullable=False, comment="会话标题"),
        sa.Column("source_session_id", sa.String(length=36), nullable=True, comment="分支来源会话 ID"),
        sa.Column("source_run_id", sa.String(length=36), nullable=True, comment="分支来源运行 ID"),
        sa.Column("source_checkpoint_id", sa.String(length=128), nullable=True, comment="分支来源终态检查点 ID"),
        sa.Column("branch_messages", sa.JSON(none_as_null=True), nullable=True, comment="分支继承的公开纯文本轮次"),
        sa.Column("archived", sa.Boolean(), nullable=False, comment="是否已归档"),
        sa.Column("version", sa.Integer(), nullable=False, comment="会话并发更新版本号"),
        sa.Column("cancel_epoch", sa.Integer(), server_default="0", nullable=False, comment="会话级监督树单调取消墓碑世代号（每次触发会话级停止原子 +1）"),
        sa.Column(
            "cancelled_at",
            app.models.base.ShanghaiDateTime(timezone=True),
            nullable=True,
            comment="最近一次触发会话级监督树取消的时间戳（拦截早于该时刻派生的异步唤醒）",
        ),
        sa.Column("approval_policy", sa.JSON(), nullable=True, comment="会话批准的 MCP 工具身份与版本集合；空值表示逐次询问"),
        sa.Column("approval_policy_version", sa.Integer(), server_default="1", nullable=False, comment="会话审批放行策略并发版本"),
        sa.Column("automation_id", sa.String(length=36), nullable=True, comment="创建该会话的自动化规则 ID；空值表示普通对话会话"),
        sa.Column("project_id", sa.String(length=36), nullable=True, comment="所属项目工作区 ID；空值表示默认工作区"),
        sa.Column("space_id", sa.String(length=36), nullable=True, comment="所属协作空间 ID；空值表示个人会话"),
        sa.Column(
            "hidden_in_chat",
            sa.Boolean(),
            server_default=sa.text("0"),
            nullable=False,
            comment="是否在普通 /chat 会话侧栏中默认隐藏（自动化产出会话人工追问后自动取消隐藏）",
        ),
        sa.Column("last_reply_seq", sa.BigInteger(), nullable=True, comment="话题最近一次回复对应的空间消息序号"),
        sa.Column("last_reply_preview", sa.String(length=200), nullable=True, comment="话题最近一次回复摘要预览"),
        sa.Column("topic_digest_json", sa.JSON(none_as_null=True), nullable=True, comment="话题结构化进展摘要投影（结论、未决事项与更新时间）"),
        sa.Column(
            "task_ledger_json",
            sa.JSON(none_as_null=True),
            nullable=True,
            comment="独立于上下文消息历史的会话级长期任务结构化档案（目标、约束、验收条件、计划 DAG、决策与证据引用）",
        ),
        sa.Column("create_time", app.models.base.ShanghaiDateTime(timezone=True), nullable=False, comment="创建时间"),
        sa.Column("update_time", app.models.base.ShanghaiDateTime(timezone=True), nullable=False, comment="更新时间"),
        sa.Column("is_deleted", sa.BigInteger(), nullable=True, comment="逻辑删除标识"),
        sa.Column("status", sa.BigInteger(), nullable=True, comment="状态(通用字段)"),
        sa.PrimaryKeyConstraint("id"),
        sa.UniqueConstraint("thread_id", name="uq_loom_agent_session_thread_id"),
        comment="智能体与通用对话会话表",
    )
    op.create_index(op.f("ix_loom_agent_session_agent_id"), "loom_agent_session", ["agent_id"], unique=False)
    op.create_index(op.f("ix_loom_agent_session_automation_id"), "loom_agent_session", ["automation_id"], unique=False)
    op.create_index(op.f("ix_loom_agent_session_owner_id"), "loom_agent_session", ["owner_id"], unique=False)
    op.create_index("ix_loom_agent_session_owner_list", "loom_agent_session", ["owner_id", "is_deleted", "archived", "update_time", "id"], unique=False)
    op.create_index(
        "ix_loom_agent_session_owner_project_list",
        "loom_agent_session",
        ["owner_id", "project_id", "is_deleted", "archived", "update_time", "id"],
        unique=False,
    )
    op.create_index(op.f("ix_loom_agent_session_project_id"), "loom_agent_session", ["project_id"], unique=False)
    op.create_index(op.f("ix_loom_agent_session_source_session_id"), "loom_agent_session", ["source_session_id"], unique=False)
    op.create_index("ix_loom_agent_session_space_active", "loom_agent_session", ["space_id", "agent_id", "is_deleted", "archived", "update_time"], unique=False)
    op.create_index(op.f("ix_loom_agent_session_space_id"), "loom_agent_session", ["space_id"], unique=False)
    op.create_index(op.f("ix_loom_agent_session_tenant_id"), "loom_agent_session", ["tenant_id"], unique=False)
    op.create_table(
        "loom_agent_skill",
        sa.Column("id", sa.Integer(), autoincrement=True, nullable=False, comment="主键 ID"),
        sa.Column("tenant_id", sa.Integer(), nullable=True, comment="所属租户 ID；空值表示平台级统发共享智能体 Skill 绑定"),
        sa.Column("agent_id", sa.Integer(), nullable=False, comment="智能体 ID"),
        sa.Column("skill_id", sa.Integer(), nullable=False, comment="Skill ID"),
        sa.Column("skill_version", sa.Integer(), nullable=True, comment="显式锁定的 Skill 版本号；空值表示自动跟随当前主体可见的最高有效版本"),
        sa.Column("create_time", app.models.base.ShanghaiDateTime(timezone=True), nullable=False, comment="创建时间"),
        sa.Column("update_time", app.models.base.ShanghaiDateTime(timezone=True), nullable=False, comment="更新时间"),
        sa.Column("is_deleted", sa.BigInteger(), nullable=True, comment="逻辑删除标识"),
        sa.Column("status", sa.BigInteger(), nullable=True, comment="状态(通用字段)"),
        sa.PrimaryKeyConstraint("id"),
        sa.UniqueConstraint("agent_id", "skill_id", name="uq_loom_agent_skill_pair"),
        comment="智能体关联 Skill 版本表",
    )
    op.create_index(op.f("ix_loom_agent_skill_agent_id"), "loom_agent_skill", ["agent_id"], unique=False)
    op.create_index(op.f("ix_loom_agent_skill_tenant_id"), "loom_agent_skill", ["tenant_id"], unique=False)
    op.create_table(
        "loom_approval_ticket",
        sa.Column("id", sa.String(length=36), nullable=False, comment="审批工单主键 UUID"),
        sa.Column("tenant_id", sa.Integer(), server_default="1", nullable=False, comment="所属租户 ID"),
        sa.Column(
            "ticket_kind", sa.String(length=32), nullable=False, comment="审批工单类型：skill_publish / mcp_publish / mcp_access_request / agent_publish"
        ),
        sa.Column("requester_user_id", sa.Integer(), nullable=False, comment="申请人用户 ID"),
        sa.Column("requester_org_id", sa.Integer(), nullable=False, comment="申请人发起审批时的主归属组织 ID"),
        sa.Column("target_org_id", sa.Integer(), nullable=True, comment="目标接收方组织 ID"),
        sa.Column("resource_type", sa.String(length=20), nullable=False, comment="目标资产类型：mcp_connection / skill / agent / model"),
        sa.Column("resource_id", sa.Integer(), nullable=False, comment="目标资产主键 ID"),
        sa.Column("resource_version", sa.Integer(), nullable=True, comment="目标资产锁定版本号（如 Skill 审批版本锚定）"),
        sa.Column("requested_grant_payload", sa.JSON(), nullable=False, comment="申请落地的授权目标与策略载荷"),
        sa.Column("reason", sa.String(length=1024), server_default="", nullable=False, comment="申请说明或业务理由"),
        sa.Column(
            "state",
            sa.String(length=20),
            server_default="pending",
            nullable=False,
            comment="工单状态：pending 待审，approved 已通过，rejected 已驳回，cancelled 已撤回",
        ),
        sa.Column("approval_chain", sa.JSON(), nullable=False, comment="组织冒泡多级审批链及节点决策记录"),
        sa.Column("current_step_index", sa.Integer(), server_default="0", nullable=False, comment="当前待审节点在审批链中的索引位置"),
        sa.Column("current_approver_org_id", sa.Integer(), nullable=True, comment="当前待审节点对应的审批组织 ID"),
        sa.Column("external_oa_ref", sa.String(length=128), nullable=True, comment="外部 OA 系统关联单号"),
        sa.Column("decided_at", app.models.base.ShanghaiDateTime(timezone=True), nullable=True, comment="终审完结时间"),
        sa.Column("version", sa.Integer(), server_default="1", nullable=False, comment="并发乐观锁版本号"),
        sa.Column("create_time", app.models.base.ShanghaiDateTime(timezone=True), nullable=False, comment="创建时间"),
        sa.Column("update_time", app.models.base.ShanghaiDateTime(timezone=True), nullable=False, comment="更新时间"),
        sa.Column("is_deleted", sa.BigInteger(), nullable=True, comment="逻辑删除标识"),
        sa.Column("status", sa.BigInteger(), nullable=True, comment="状态(通用字段)"),
        sa.PrimaryKeyConstraint("id"),
        comment="企业治理资产审批工单表",
    )
    op.create_index(
        "ix_loom_approval_ticket_pending_org", "loom_approval_ticket", ["tenant_id", "state", "current_approver_org_id", "is_deleted"], unique=False
    )
    op.create_index(op.f("ix_loom_approval_ticket_requester_user_id"), "loom_approval_ticket", ["requester_user_id"], unique=False)
    op.create_index(op.f("ix_loom_approval_ticket_tenant_id"), "loom_approval_ticket", ["tenant_id"], unique=False)
    op.create_table(
        "loom_artifact",
        sa.Column("id", sa.String(length=36), nullable=False, comment="文件 ID"),
        sa.Column("tenant_id", sa.Integer(), server_default="1", nullable=False, comment="所属租户 ID"),
        sa.Column("owner_id", sa.Integer(), nullable=False, comment="文件所属用户 ID"),
        sa.Column("run_id", sa.String(length=36), nullable=True, comment="关联运行 ID"),
        sa.Column("publication_key", sa.String(length=128), nullable=True, comment="同一运行内的产物发布幂等键"),
        sa.Column("filename", sa.String(length=255), nullable=False, comment="展示用原始文件名"),
        sa.Column("media_type", sa.String(length=128), nullable=False, comment="校验后的文件类型"),
        sa.Column("byte_size", sa.BigInteger(), nullable=False, comment="文件字节数"),
        sa.Column("sha256", sa.String(length=64), nullable=False, comment="文件 SHA-256 摘要"),
        sa.Column("storage_key", sa.String(length=80), nullable=False, comment="随机私有存储键"),
        sa.Column("source", sa.String(length=16), nullable=False, comment="文件来源：upload、skill_resource 或 generated"),
        sa.Column(
            "visibility",
            sa.String(length=16),
            server_default="deliverable",
            nullable=False,
            comment="生成产物可见范围：deliverable（用户交付物）或 internal（内部交接）",
        ),
        sa.Column("source_path", sa.String(length=255), nullable=True, comment="工作区发布时的相对源路径，用于同轮编辑自动刷新暂存快照"),
        sa.Column("state", sa.String(length=16), nullable=False, comment="文件状态：pending、ready 或 deleted"),
        sa.Column("expires_at", app.models.base.ShanghaiDateTime(timezone=True), nullable=True, comment="文件到期时间"),
        sa.Column("create_time", app.models.base.ShanghaiDateTime(timezone=True), nullable=False, comment="创建时间"),
        sa.Column("update_time", app.models.base.ShanghaiDateTime(timezone=True), nullable=False, comment="更新时间"),
        sa.Column("is_deleted", sa.BigInteger(), nullable=True, comment="逻辑删除标识"),
        sa.Column("status", sa.BigInteger(), nullable=True, comment="状态(通用字段)"),
        sa.PrimaryKeyConstraint("id"),
        sa.UniqueConstraint("run_id", "publication_key", name="uq_loom_artifact_run_publication_key"),
        sa.UniqueConstraint("storage_key"),
        comment="用户附件与运行产物表",
    )
    op.create_index("ix_loom_artifact_owner_filename", "loom_artifact", ["owner_id", "filename"], unique=False)
    op.create_index(op.f("ix_loom_artifact_owner_id"), "loom_artifact", ["owner_id"], unique=False)
    op.create_index("ix_loom_artifact_owner_quota", "loom_artifact", ["owner_id", "state", "is_deleted", "expires_at", "byte_size"], unique=False)
    op.create_index("ix_loom_artifact_owner_sha256", "loom_artifact", ["owner_id", "sha256"], unique=False)
    op.create_index(op.f("ix_loom_artifact_run_id"), "loom_artifact", ["run_id"], unique=False)
    op.create_index("ix_loom_artifact_state_expires", "loom_artifact", ["state", "expires_at"], unique=False)
    op.create_index(op.f("ix_loom_artifact_tenant_id"), "loom_artifact", ["tenant_id"], unique=False)
    op.create_table(
        "loom_audit_event",
        sa.Column("id", sa.Integer(), autoincrement=True, nullable=False, comment="主键 ID"),
        sa.Column("tenant_id", sa.Integer(), nullable=True, comment="关联租户 ID"),
        sa.Column("actor_id", sa.Integer(), nullable=True, comment="操作用户 ID"),
        sa.Column("target_id", sa.Integer(), nullable=True, comment="目标用户 ID"),
        sa.Column("action", sa.String(length=64), nullable=False, comment="操作类型"),
        sa.Column("subject_hash", sa.String(length=64), nullable=True, comment="登录标识哈希"),
        sa.Column("resource_type", sa.String(length=64), nullable=True, comment="操作资源类型"),
        sa.Column("resource_id", sa.String(length=128), nullable=True, comment="操作资源 ID"),
        sa.Column("details", sa.JSON(), nullable=True, comment="脱敏后的结构化审计扩展信息"),
        sa.Column("create_time", app.models.base.ShanghaiDateTime(timezone=True), nullable=False, comment="创建时间"),
        sa.Column("update_time", app.models.base.ShanghaiDateTime(timezone=True), nullable=False, comment="更新时间"),
        sa.Column("is_deleted", sa.BigInteger(), nullable=True, comment="逻辑删除标识"),
        sa.Column("status", sa.BigInteger(), nullable=True, comment="状态(通用字段)"),
        sa.PrimaryKeyConstraint("id"),
        comment="用户操作审计表",
    )
    op.create_index(op.f("ix_loom_audit_event_actor_id"), "loom_audit_event", ["actor_id"], unique=False)
    op.create_index(op.f("ix_loom_audit_event_tenant_id"), "loom_audit_event", ["tenant_id"], unique=False)
    op.create_table(
        "loom_auth_attempt",
        sa.Column("id", sa.String(length=64), nullable=False, comment="账号或来源地址哈希"),
        sa.Column("failures", sa.Integer(), nullable=False, comment="窗口内失败次数"),
        sa.Column("window_started_at", app.models.base.ShanghaiDateTime(timezone=True), nullable=False, comment="计数窗口开始时间"),
        sa.Column("locked_until", app.models.base.ShanghaiDateTime(timezone=True), nullable=True, comment="限制登录截止时间"),
        sa.Column("create_time", app.models.base.ShanghaiDateTime(timezone=True), nullable=False, comment="创建时间"),
        sa.Column("update_time", app.models.base.ShanghaiDateTime(timezone=True), nullable=False, comment="更新时间"),
        sa.Column("is_deleted", sa.BigInteger(), nullable=True, comment="逻辑删除标识"),
        sa.Column("status", sa.BigInteger(), nullable=True, comment="状态(通用字段)"),
        sa.PrimaryKeyConstraint("id"),
        comment="登录失败次数表",
    )
    op.create_table(
        "loom_auth_session",
        sa.Column("id", sa.String(length=36), nullable=False, comment="会话 ID"),
        sa.Column("admin_id", sa.Integer(), nullable=False, comment="所属用户 ID"),
        sa.Column("refresh_hash", sa.String(length=64), nullable=False, comment="刷新令牌哈希"),
        sa.Column("active_tenant_id", sa.Integer(), server_default="1", nullable=False, comment="当前活动租户 ID"),
        sa.Column("locked_tenant_id", sa.Integer(), nullable=True, comment="锁定租户 ID（非空时禁止跨租户切换）"),
        sa.Column("expires_at", app.models.base.ShanghaiDateTime(timezone=True), nullable=False, comment="会话到期时间"),
        sa.Column("revoked_at", app.models.base.ShanghaiDateTime(timezone=True), nullable=True, comment="会话撤销时间"),
        sa.Column("create_time", app.models.base.ShanghaiDateTime(timezone=True), nullable=False, comment="创建时间"),
        sa.Column("update_time", app.models.base.ShanghaiDateTime(timezone=True), nullable=False, comment="更新时间"),
        sa.Column("is_deleted", sa.BigInteger(), nullable=True, comment="逻辑删除标识"),
        sa.Column("status", sa.BigInteger(), nullable=True, comment="状态(通用字段)"),
        sa.PrimaryKeyConstraint("id"),
        comment="用户登录会话表",
    )
    op.create_index(op.f("ix_loom_auth_session_active_tenant_id"), "loom_auth_session", ["active_tenant_id"], unique=False)
    op.create_index(op.f("ix_loom_auth_session_admin_id"), "loom_auth_session", ["admin_id"], unique=False)
    op.create_table(
        "loom_automation",
        sa.Column("id", sa.String(length=36), nullable=False, comment="自动化规则 ID"),
        sa.Column("tenant_id", sa.Integer(), server_default="1", nullable=False, comment="所属租户 ID"),
        sa.Column("owner_id", sa.Integer(), nullable=False, comment="自动化所属用户 ID"),
        sa.Column("space_id", sa.String(length=36), nullable=True, comment="关联的协作空间 ID；空值表示个人自动化规则"),
        sa.Column("project_id", sa.String(length=36), nullable=True, comment="关联的单人项目工作区 ID；空值表示未绑定项目工作区"),
        sa.Column("name", sa.String(length=128), nullable=False, comment="自动化名称"),
        sa.Column("description", sa.String(length=512), nullable=True, comment="自动化补充说明"),
        sa.Column("prompt", sa.Text(), nullable=False, comment="触发时下发给目标智能体的执行指令"),
        sa.Column("agent_id", sa.Integer(), nullable=True, comment="绑定目标智能体 ID；空值表示使用平台默认主控智能体"),
        sa.Column("model_id", sa.Integer(), nullable=True, comment="可选模型覆写 ID；空值继承目标智能体默认模型"),
        sa.Column("trigger_type", sa.String(length=24), nullable=False, comment="触发器插件类型：once / cron / interval / webhook"),
        sa.Column("trigger_config", sa.JSON(), nullable=False, comment="规范化后的触发器配置载荷"),
        sa.Column("timezone", sa.String(length=64), server_default="Asia/Shanghai", nullable=False, comment="调度计算使用的 IANA 时区名称"),
        sa.Column(
            "session_mode",
            sa.String(length=16),
            server_default="fresh",
            nullable=False,
            comment="执行会话模式：fresh 每次新建隔离会话，reuse 复用自动化专属会话",
        ),
        sa.Column("dedicated_session_id", sa.String(length=36), nullable=True, comment="reuse 模式下绑定的专属会话 ID"),
        sa.Column("source_session_id", sa.String(length=36), nullable=True, comment="在对话内创建时记录的来源会话 ID（仅用于溯源）"),
        sa.Column(
            "approval_policy",
            sa.String(length=24),
            server_default="wait_approval",
            nullable=False,
            comment="无人值守写操作审批策略：wait_approval / deny_unapproved / auto_approve",
        ),
        sa.Column("standing_grants", sa.JSON(), nullable=True, comment="自动化级常驻工具免审批授权集合（Standing Grants）"),
        sa.Column("standing_grants_version", sa.Integer(), server_default="1", nullable=False, comment="常驻工具授权策略并发版本号"),
        sa.Column("state", sa.String(length=24), server_default="active", nullable=False, comment="自动化生命周期状态：active / paused / completed"),
        sa.Column("pause_reason", sa.String(length=64), nullable=True, comment="暂停原因：manual / consecutive_failures / agent_deleted / owner_inactive"),
        sa.Column("consecutive_failures", sa.Integer(), server_default="0", nullable=False, comment="连续运行失败次数（用于自动熔断暂停）"),
        sa.Column("next_run_at", app.models.base.ShanghaiDateTime(timezone=True), nullable=True, comment="下次计划触发时间（上海时间）"),
        sa.Column("last_triggered_at", app.models.base.ShanghaiDateTime(timezone=True), nullable=True, comment="最近一次触发时间（上海时间）"),
        sa.Column("last_dispatch_status", sa.String(length=24), nullable=True, comment="最近一次触发记录的状态快照"),
        sa.Column("webhook_key", sa.String(length=64), nullable=True, comment="Inbound Webhook 不透明回调路径标识"),
        sa.Column("webhook_secret_hash", sa.String(length=128), nullable=True, comment="Header Token 模式下的密钥 SHA-256 摘要"),
        sa.Column("webhook_secret_encrypted", sa.Text(), nullable=True, comment="HMAC-SHA256 模式下的 MultiFernet 加密签名密钥"),
        sa.Column("webhook_secret_hint", sa.String(length=16), nullable=True, comment="Webhook 密钥脱敏尾缀提示"),
        sa.Column("version", sa.Integer(), server_default="1", nullable=False, comment="并发乐观锁版本号"),
        sa.Column("create_time", app.models.base.ShanghaiDateTime(timezone=True), nullable=False, comment="创建时间"),
        sa.Column("update_time", app.models.base.ShanghaiDateTime(timezone=True), nullable=False, comment="更新时间"),
        sa.Column("is_deleted", sa.BigInteger(), nullable=True, comment="逻辑删除标识"),
        sa.Column("status", sa.BigInteger(), nullable=True, comment="状态(通用字段)"),
        sa.PrimaryKeyConstraint("id"),
        sa.UniqueConstraint("webhook_key", name="uq_loom_automation_webhook_key"),
        comment="用户持久化 Agent 自动化规则表",
    )
    op.create_index(op.f("ix_loom_automation_agent_id"), "loom_automation", ["agent_id"], unique=False)
    op.create_index("ix_loom_automation_due_scan", "loom_automation", ["state", "is_deleted", "next_run_at"], unique=False)
    op.create_index(op.f("ix_loom_automation_next_run_at"), "loom_automation", ["next_run_at"], unique=False)
    op.create_index("ix_loom_automation_owner_list", "loom_automation", ["owner_id", "is_deleted", "state", "update_time"], unique=False)
    op.create_index("ix_loom_automation_owner_project_list", "loom_automation", ["owner_id", "project_id", "is_deleted", "state", "update_time"], unique=False)
    op.create_index(op.f("ix_loom_automation_project_id"), "loom_automation", ["project_id"], unique=False)
    op.create_index(op.f("ix_loom_automation_space_id"), "loom_automation", ["space_id"], unique=False)
    op.create_index(op.f("ix_loom_automation_tenant_id"), "loom_automation", ["tenant_id"], unique=False)
    op.create_table(
        "loom_automation_dispatch",
        sa.Column("id", sa.String(length=36), nullable=False, comment="触发记录 ID"),
        sa.Column("tenant_id", sa.Integer(), server_default="1", nullable=False, comment="所属租户 ID"),
        sa.Column("automation_id", sa.String(length=36), nullable=False, comment="所属自动化规则 ID"),
        sa.Column("owner_id", sa.Integer(), nullable=False, comment="触发记录所属用户 ID"),
        sa.Column("trigger_source", sa.String(length=24), nullable=False, comment="触发来源：schedule / manual / webhook"),
        sa.Column("slot_key", sa.String(length=128), nullable=False, comment="确定性幂等槽位键（防主备切换或重试重复派发）"),
        sa.Column("scheduled_at", app.models.base.ShanghaiDateTime(timezone=True), nullable=True, comment="原计划触发时间（手动或 Webhook 触发可为空）"),
        sa.Column("triggered_at", app.models.base.ShanghaiDateTime(timezone=True), nullable=False, comment="实际触发派发时间"),
        sa.Column("finished_at", app.models.base.ShanghaiDateTime(timezone=True), nullable=True, comment="关联运行进入终态的时间"),
        sa.Column(
            "dispatch_state",
            sa.String(length=24),
            server_default="dispatched",
            nullable=False,
            comment="派发记录状态：dispatched / running / waiting_approval / completed / failed / skipped / missed / cancelled",
        ),
        sa.Column("reason_code", sa.String(length=64), nullable=True, comment="跳过、未命中或失败的机器可读原因码"),
        sa.Column("error_message", sa.String(length=512), nullable=True, comment="脱敏错误或跳过说明"),
        sa.Column("session_id", sa.String(length=36), nullable=True, comment="关联执行的会话 ID"),
        sa.Column("run_id", sa.String(length=36), nullable=True, comment="关联执行的标准 Run ID"),
        sa.Column("webhook_payload_excerpt", sa.Text(), nullable=True, comment="Inbound Webhook 脱敏隔离后的载荷文本快照"),
        sa.Column("webhook_payload_sha256", sa.String(length=64), nullable=True, comment="Inbound Webhook 截断前规范化完整载荷 SHA-256 摘要"),
        sa.Column("result_summary", sa.String(length=1024), nullable=True, comment="助手最终输出摘要（用于站内收件箱快速预览）"),
        sa.Column("broadcast_message_seq", sa.BigInteger(), nullable=True, comment="空间自动任务在群时间线关联播报的消息序号"),
        sa.Column("is_read", sa.Boolean(), server_default=sa.text("0"), nullable=False, comment="用户在自动化收件箱是否已读"),
        sa.Column("create_time", app.models.base.ShanghaiDateTime(timezone=True), nullable=False, comment="创建时间"),
        sa.Column("update_time", app.models.base.ShanghaiDateTime(timezone=True), nullable=False, comment="更新时间"),
        sa.Column("is_deleted", sa.BigInteger(), nullable=True, comment="逻辑删除标识"),
        sa.Column("status", sa.BigInteger(), nullable=True, comment="状态(通用字段)"),
        sa.PrimaryKeyConstraint("id"),
        sa.UniqueConstraint("automation_id", "slot_key", name="uq_loom_automation_dispatch_slot"),
        comment="自动化单次触发与派发审计记录表",
    )
    op.create_index("ix_loom_automation_dispatch_auto_time", "loom_automation_dispatch", ["automation_id", "triggered_at"], unique=False)
    op.create_index(
        "ix_loom_automation_dispatch_owner_inbox", "loom_automation_dispatch", ["owner_id", "is_read", "dispatch_state", "triggered_at"], unique=False
    )
    op.create_index(op.f("ix_loom_automation_dispatch_run_id"), "loom_automation_dispatch", ["run_id"], unique=False)
    op.create_index(op.f("ix_loom_automation_dispatch_session_id"), "loom_automation_dispatch", ["session_id"], unique=False)
    op.create_index(op.f("ix_loom_automation_dispatch_tenant_id"), "loom_automation_dispatch", ["tenant_id"], unique=False)
    op.create_table(
        "loom_collab_file",
        sa.Column("id", sa.String(length=36), nullable=False, comment="群文件记录 ID"),
        sa.Column("tenant_id", sa.Integer(), server_default="1", nullable=False, comment="所属租户 ID"),
        sa.Column("space_id", sa.String(length=36), nullable=False, comment="所属协作空间 ID"),
        sa.Column("artifact_id", sa.String(length=36), nullable=False, comment="关联底层对象存储产物 ID"),
        sa.Column("filename", sa.String(length=255), nullable=False, comment="群文件展示名称"),
        sa.Column("media_type", sa.String(length=128), nullable=False, comment="文件媒体类型"),
        sa.Column("byte_size", sa.BigInteger(), nullable=False, comment="文件字节大小"),
        sa.Column("version_no", sa.Integer(), server_default="1", nullable=False, comment="同名文件版本序号（1 起单调递增）"),
        sa.Column("is_latest", sa.Boolean(), server_default=sa.text("1"), nullable=False, comment="是否为同名文件的当前最新版本"),
        sa.Column(
            "source_type",
            sa.String(length=24),
            server_default="user_upload",
            nullable=False,
            comment="文件来源：user_upload / agent_generated / automation_generated",
        ),
        sa.Column("producer_user_id", sa.Integer(), nullable=True, comment="上传或触发产出的用户 ID"),
        sa.Column("producer_agent_id", sa.Integer(), nullable=True, comment="产出该文件的智能体 ID；空值表示内置群助手"),
        sa.Column("run_id", sa.String(length=36), nullable=True, comment="产出该文件的运行 ID"),
        sa.Column("message_seq", sa.BigInteger(), nullable=True, comment="关联群消息序号"),
        sa.Column("change_summary", sa.String(length=255), nullable=True, comment="本版本变更摘要"),
        sa.Column("removed_at", app.models.base.ShanghaiDateTime(timezone=True), nullable=True, comment="从群文件库移除时间；空值表示有效"),
        sa.Column("removed_by_user_id", sa.Integer(), nullable=True, comment="执行移除操作的用户 ID"),
        sa.Column("create_time", app.models.base.ShanghaiDateTime(timezone=True), nullable=False, comment="创建时间"),
        sa.Column("update_time", app.models.base.ShanghaiDateTime(timezone=True), nullable=False, comment="更新时间"),
        sa.Column("is_deleted", sa.BigInteger(), nullable=True, comment="逻辑删除标识"),
        sa.Column("status", sa.BigInteger(), nullable=True, comment="状态(通用字段)"),
        sa.PrimaryKeyConstraint("id"),
        sa.UniqueConstraint("space_id", "artifact_id", name="uq_loom_collab_file_space_artifact"),
        comment="协作空间群文件与版本演化记录表",
    )
    op.create_index(op.f("ix_loom_collab_file_artifact_id"), "loom_collab_file", ["artifact_id"], unique=False)
    op.create_index(op.f("ix_loom_collab_file_run_id"), "loom_collab_file", ["run_id"], unique=False)
    op.create_index(op.f("ix_loom_collab_file_space_id"), "loom_collab_file", ["space_id"], unique=False)
    op.create_index("ix_loom_collab_file_space_latest", "loom_collab_file", ["space_id", "is_latest", "removed_at", "is_deleted"], unique=False)
    op.create_index("ix_loom_collab_file_space_name_ver", "loom_collab_file", ["space_id", "filename", "version_no"], unique=False)
    op.create_index(op.f("ix_loom_collab_file_tenant_id"), "loom_collab_file", ["tenant_id"], unique=False)
    op.create_table(
        "loom_collab_message",
        sa.Column("id", sa.String(length=36), nullable=False, comment="空间消息 ID"),
        sa.Column("tenant_id", sa.Integer(), server_default="1", nullable=False, comment="所属租户 ID"),
        sa.Column("space_id", sa.String(length=36), nullable=False, comment="所属协作空间 ID"),
        sa.Column("seq", sa.BigInteger(), nullable=False, comment="空间内单调递增消息序号"),
        sa.Column("sender_type", sa.String(length=16), nullable=False, comment="发送方类型：user / agent / system / automation"),
        sa.Column("sender_user_id", sa.Integer(), nullable=True, comment="发送方人类用户 ID"),
        sa.Column("sender_agent_id", sa.Integer(), nullable=True, comment="发送方智能体 ID；空值表示内置群助手"),
        sa.Column("content", sa.Text(), nullable=False, comment="消息正文内容"),
        sa.Column("mentions", sa.JSON(), nullable=False, comment="结构化 @ 提及清单"),
        sa.Column("artifact_ids", sa.JSON(), nullable=False, comment="消息关联的文件产物 ID 列表"),
        sa.Column("reply_to_seq", sa.BigInteger(), nullable=True, comment="引用的前置消息序号"),
        sa.Column("session_id", sa.String(length=36), nullable=True, comment="关联空间话题会话 ID"),
        sa.Column("thread_id", sa.String(length=36), nullable=True, comment="关联任务检查点线程 ID"),
        sa.Column("run_id", sa.String(length=36), nullable=True, comment="关联智能体运行 ID"),
        sa.Column("automation_id", sa.String(length=36), nullable=True, comment="关联群自动任务规则 ID"),
        sa.Column("automation_dispatch_id", sa.String(length=36), nullable=True, comment="关联群自动任务派发记录 ID"),
        sa.Column("idempotency_key", sa.String(length=128), nullable=True, comment="客户端发送消息幂等键"),
        sa.Column("payload", sa.JSON(), nullable=True, comment="结构化扩展载荷（自动任务播报卡片或系统回执元信息）"),
        sa.Column("withdrawn_at", app.models.base.ShanghaiDateTime(timezone=True), nullable=True, comment="撤回时间；空值表示未撤回"),
        sa.Column("withdrawn_by_user_id", sa.Integer(), nullable=True, comment="执行撤回操作的用户 ID"),
        sa.Column(
            "routing_state",
            sa.String(length=16),
            server_default="none",
            nullable=False,
            comment="异步路由状态：none 无需路由 / pending 待认领 / claimed 已认领 / done 已完成 / skipped 已跳过",
        ),
        sa.Column("routing_mode", sa.String(length=16), nullable=True, comment="异步路由模式：explicit 显式点名话题路由 / ambient 智能感知环境路由"),
        sa.Column("routing_payload", sa.JSON(), nullable=True, comment="异步路由持久化上下文载荷（显式待路由目标规格、技能、思考模式等）"),
        sa.Column(
            "routing_due_at",
            app.models.base.ShanghaiDateTime(timezone=True),
            nullable=True,
            comment="异步路由最早可认领执行时间（含智能感知防抖延迟或瞬时重试退避）",
        ),
        sa.Column("routing_lease_token", sa.String(length=36), nullable=True, comment="当前认领该路由任务的 Worker 租约令牌"),
        sa.Column("routing_lease_expires_at", app.models.base.ShanghaiDateTime(timezone=True), nullable=True, comment="当前路由认领租约过期时间"),
        sa.Column("routing_attempts", sa.Integer(), server_default="0", nullable=False, comment="异步路由累计认领尝试次数（超限自动跳过）"),
        sa.Column("create_time", app.models.base.ShanghaiDateTime(timezone=True), nullable=False, comment="创建时间"),
        sa.Column("update_time", app.models.base.ShanghaiDateTime(timezone=True), nullable=False, comment="更新时间"),
        sa.Column("is_deleted", sa.BigInteger(), nullable=True, comment="逻辑删除标识"),
        sa.Column("status", sa.BigInteger(), nullable=True, comment="状态(通用字段)"),
        sa.PrimaryKeyConstraint("id"),
        sa.UniqueConstraint("space_id", "seq", name="uq_loom_collab_message_space_seq"),
        comment="协作空间统一消息与事件时间线表",
    )
    op.create_index(op.f("ix_loom_collab_message_automation_id"), "loom_collab_message", ["automation_id"], unique=False)
    op.create_index(
        "ix_loom_collab_message_routing_due",
        "loom_collab_message",
        ["routing_due_at", "seq"],
        unique=False,
        sqlite_where=sa.text("routing_state IN ('pending', 'claimed') AND is_deleted = 0"),
        postgresql_where=sa.text("routing_state IN ('pending', 'claimed') AND is_deleted = 0"),
    )
    op.create_index(op.f("ix_loom_collab_message_run_id"), "loom_collab_message", ["run_id"], unique=False)
    op.create_index(op.f("ix_loom_collab_message_session_id"), "loom_collab_message", ["session_id"], unique=False)
    op.create_index(op.f("ix_loom_collab_message_space_id"), "loom_collab_message", ["space_id"], unique=False)
    op.create_index("ix_loom_collab_message_space_seq", "loom_collab_message", ["space_id", "is_deleted", "seq"], unique=False)
    op.create_index(op.f("ix_loom_collab_message_tenant_id"), "loom_collab_message", ["tenant_id"], unique=False)
    op.create_index(op.f("ix_loom_collab_message_thread_id"), "loom_collab_message", ["thread_id"], unique=False)
    op.create_index(
        "uq_loom_collab_message_idem",
        "loom_collab_message",
        ["space_id", "sender_user_id", "idempotency_key"],
        unique=True,
        sqlite_where=sa.text("idempotency_key IS NOT NULL AND is_deleted = 0"),
        postgresql_where=sa.text("idempotency_key IS NOT NULL AND is_deleted = 0"),
    )
    op.create_table(
        "loom_collab_space",
        sa.Column("id", sa.String(length=36), nullable=False, comment="协作空间 ID"),
        sa.Column("tenant_id", sa.Integer(), server_default="1", nullable=False, comment="所属租户 ID"),
        sa.Column("owner_id", sa.Integer(), nullable=False, comment="协作空间创建者/群主用户 ID"),
        sa.Column("title", sa.String(length=128), nullable=False, comment="协作空间名称"),
        sa.Column("context_prompt", sa.Text(), nullable=False, comment="群协作背景与目标，自动注入群内 Agent 上下文"),
        sa.Column("default_model_id", sa.Integer(), nullable=True, comment="空间默认模型 ID；空值时回退 Agent 或平台默认模型"),
        sa.Column(
            "default_approval_policy",
            sa.String(length=24),
            server_default="trigger_user",
            nullable=False,
            comment="空间默认工具审批策略：trigger_user（仅发起人）/ space_admin（群主与管理员）/ agent_owner（AI员工所属人）",
        ),
        sa.Column(
            "default_access_tier",
            sa.String(length=24),
            server_default="controlled_write",
            nullable=False,
            comment="空间默认工具权限档位：read_only / controlled_write / auto_approve",
        ),
        sa.Column(
            "ambient_access_tier",
            sa.String(length=24),
            server_default="inherit",
            nullable=False,
            comment="空间智能感知（AMBIENT）触发时的工具权限档位上限：inherit / controlled_write / read_only",
        ),
        sa.Column(
            "automation_manage_policy",
            sa.String(length=24),
            server_default="all_members",
            nullable=False,
            comment="空间自动任务管理权限策略：admins_only / all_members",
        ),
        sa.Column(
            "auto_respond_mode",
            sa.String(length=24),
            server_default="smart_assist",
            nullable=False,
            comment="智能感知自动响应模式：smart_assist 智能感知介入，mention_only 仅显式 @ 触发",
        ),
        sa.Column("router_prompt", sa.Text(), server_default="", nullable=False, comment="协作空间话题路由与智能感知自定义路由提示词"),
        sa.Column("router_model_id", sa.Integer(), nullable=True, comment="协作空间路由与智能感知专用模型 ID；空值时回退 SUMMARY 或空间默认模型"),
        sa.Column(
            "router_thinking_mode",
            sa.String(length=16),
            server_default="disabled",
            nullable=False,
            comment="协作空间路由与智能感知模型的思考模式与强度档位（默认 disabled）",
        ),
        sa.Column("assistant_delegated_by_user_id", sa.Integer(), nullable=True, comment="内置群助手外部工具与私有技能的凭据授权管理员用户 ID"),
        sa.Column(
            "assistant_access_tier",
            sa.String(length=24),
            server_default="inherit",
            nullable=False,
            comment="内置群助手外部工具权限档位：inherit（跟随群默认）/ read_only / controlled_write / auto_approve",
        ),
        sa.Column(
            "assistant_approval_policy", sa.String(length=24), nullable=True, comment="内置群助手写操作审批策略覆写；空值继承空间 default_approval_policy"
        ),
        sa.Column("last_seq", sa.BigInteger(), server_default="0", nullable=False, comment="空间内消息单调递增序号"),
        sa.Column("last_message_seq", sa.BigInteger(), server_default="0", nullable=False, comment="空间最新有效消息序号（反范式冗余用于 O(1) 列表渲染）"),
        sa.Column("last_message_preview", sa.String(length=160), nullable=True, comment="空间最新有效消息预览摘要（反范式冗余用于 O(1) 列表渲染）"),
        sa.Column(
            "last_message_at",
            app.models.base.ShanghaiDateTime(timezone=True),
            nullable=True,
            comment="空间最新有效消息发送时间（反范式冗余用于 O(1) 列表渲染）",
        ),
        sa.Column("archived", sa.Boolean(), server_default=sa.text("0"), nullable=False, comment="是否已归档"),
        sa.Column("version", sa.Integer(), server_default="1", nullable=False, comment="并发乐观锁版本号"),
        sa.Column("create_time", app.models.base.ShanghaiDateTime(timezone=True), nullable=False, comment="创建时间"),
        sa.Column("update_time", app.models.base.ShanghaiDateTime(timezone=True), nullable=False, comment="更新时间"),
        sa.Column("is_deleted", sa.BigInteger(), nullable=True, comment="逻辑删除标识"),
        sa.Column("status", sa.BigInteger(), nullable=True, comment="状态(通用字段)"),
        sa.PrimaryKeyConstraint("id"),
        comment="多人多智能体协作空间表",
    )
    op.create_index("ix_loom_collab_space_owner_archived", "loom_collab_space", ["owner_id", "is_deleted", "archived", "update_time"], unique=False)
    op.create_index(op.f("ix_loom_collab_space_owner_id"), "loom_collab_space", ["owner_id"], unique=False)
    op.create_index(op.f("ix_loom_collab_space_tenant_id"), "loom_collab_space", ["tenant_id"], unique=False)
    op.create_table(
        "loom_collab_space_agent",
        sa.Column("id", sa.Integer(), autoincrement=True, nullable=False, comment="主键 ID"),
        sa.Column("tenant_id", sa.Integer(), server_default="1", nullable=False, comment="所属租户 ID"),
        sa.Column("space_id", sa.String(length=36), nullable=False, comment="所属协作空间 ID"),
        sa.Column("agent_id", sa.Integer(), nullable=False, comment="入驻智能体 ID"),
        sa.Column("added_by_user_id", sa.Integer(), nullable=False, comment="拉入该智能体的成员用户 ID"),
        sa.Column("delegated_by_user_id", sa.Integer(), nullable=False, comment="群共用智能体的凭据授权委托人用户 ID"),
        sa.Column(
            "access_tier",
            sa.String(length=24),
            server_default="inherit",
            nullable=False,
            comment="单员工具权限档位：inherit（跟随群默认）/ read_only / controlled_write / auto_approve",
        ),
        sa.Column(
            "approval_policy",
            sa.String(length=24),
            server_default="inherit",
            nullable=False,
            comment="单员工具审批策略：inherit（跟随群默认）/ trigger_user（仅发起人）/ space_admin（群主与管理员）/ agent_owner（AI员工所属人）",
        ),
        sa.Column("workspace_mode", sa.String(length=16), server_default="isolated", nullable=False, comment="群内任务沙箱工作区模式：isolated / readonly"),
        sa.Column("enabled", sa.Boolean(), server_default=sa.text("1"), nullable=False, comment="是否在群内启用"),
        sa.Column("removed_at", app.models.base.ShanghaiDateTime(timezone=True), nullable=True, comment="移出协作空间时间；空值表示仍在群内"),
        sa.Column("create_time", app.models.base.ShanghaiDateTime(timezone=True), nullable=False, comment="创建时间"),
        sa.Column("update_time", app.models.base.ShanghaiDateTime(timezone=True), nullable=False, comment="更新时间"),
        sa.Column("is_deleted", sa.BigInteger(), nullable=True, comment="逻辑删除标识"),
        sa.Column("status", sa.BigInteger(), nullable=True, comment="状态(通用字段)"),
        sa.PrimaryKeyConstraint("id"),
        sa.UniqueConstraint("space_id", "agent_id", name="uq_loom_collab_space_agent_pair"),
        comment="协作空间入驻智能体与单员权限配置表",
    )
    op.create_index(op.f("ix_loom_collab_space_agent_agent_id"), "loom_collab_space_agent", ["agent_id"], unique=False)
    op.create_index(op.f("ix_loom_collab_space_agent_space_id"), "loom_collab_space_agent", ["space_id"], unique=False)
    op.create_index(op.f("ix_loom_collab_space_agent_tenant_id"), "loom_collab_space_agent", ["tenant_id"], unique=False)
    op.create_table(
        "loom_collab_space_member",
        sa.Column("id", sa.Integer(), autoincrement=True, nullable=False, comment="主键 ID"),
        sa.Column("tenant_id", sa.Integer(), server_default="1", nullable=False, comment="所属租户 ID"),
        sa.Column("space_id", sa.String(length=36), nullable=False, comment="所属协作空间 ID"),
        sa.Column("user_id", sa.Integer(), nullable=False, comment="成员用户 ID"),
        sa.Column("role", sa.String(length=16), server_default="member", nullable=False, comment="空间角色：owner / admin / member"),
        sa.Column("invited_by_user_id", sa.Integer(), nullable=True, comment="邀请人用户 ID"),
        sa.Column("last_read_seq", sa.BigInteger(), server_default="0", nullable=False, comment="成员已读消息游标序号"),
        sa.Column(
            "last_mention_seq", sa.BigInteger(), server_default="0", nullable=False, comment="成员最近一次被 @ 提及的消息序号（用于 O(1) 未读提及红点判定）"
        ),
        sa.Column("joined_at", app.models.base.ShanghaiDateTime(timezone=True), nullable=False, comment="加入协作空间时间"),
        sa.Column("removed_at", app.models.base.ShanghaiDateTime(timezone=True), nullable=True, comment="移出协作空间时间；空值表示仍在群内"),
        sa.Column("create_time", app.models.base.ShanghaiDateTime(timezone=True), nullable=False, comment="创建时间"),
        sa.Column("update_time", app.models.base.ShanghaiDateTime(timezone=True), nullable=False, comment="更新时间"),
        sa.Column("is_deleted", sa.BigInteger(), nullable=True, comment="逻辑删除标识"),
        sa.Column("status", sa.BigInteger(), nullable=True, comment="状态(通用字段)"),
        sa.PrimaryKeyConstraint("id"),
        sa.UniqueConstraint("space_id", "user_id", name="uq_loom_collab_space_member_pair"),
        comment="协作空间真人成员与角色表",
    )
    op.create_index(op.f("ix_loom_collab_space_member_space_id"), "loom_collab_space_member", ["space_id"], unique=False)
    op.create_index(op.f("ix_loom_collab_space_member_tenant_id"), "loom_collab_space_member", ["tenant_id"], unique=False)
    op.create_index("ix_loom_collab_space_member_user_active", "loom_collab_space_member", ["user_id", "removed_at", "space_id"], unique=False)
    op.create_index(op.f("ix_loom_collab_space_member_user_id"), "loom_collab_space_member", ["user_id"], unique=False)
    op.create_index(
        "uq_loom_collab_space_single_active_owner",
        "loom_collab_space_member",
        ["space_id"],
        unique=True,
        sqlite_where=sa.text("role = 'owner' AND removed_at IS NULL AND is_deleted = 0"),
        postgresql_where=sa.text("role = 'owner' AND removed_at IS NULL AND is_deleted = 0"),
    )
    op.create_table(
        "loom_distributed_lease",
        sa.Column("lease_key", sa.String(length=64), nullable=False, comment="分布式租约键"),
        sa.Column("holder_id", sa.String(length=64), nullable=False, comment="当前持有租约的实例 ID"),
        sa.Column("acquired_at", app.models.base.ShanghaiDateTime(timezone=True), nullable=False, comment="租约获取时间"),
        sa.Column("expires_at", app.models.base.ShanghaiDateTime(timezone=True), nullable=False, comment="租约到期时间"),
        sa.PrimaryKeyConstraint("lease_key"),
        comment="多实例集群分布式租约表",
    )
    op.create_index(op.f("ix_loom_distributed_lease_expires_at"), "loom_distributed_lease", ["expires_at"], unique=False)
    op.create_table(
        "loom_external_identity",
        sa.Column("id", sa.Integer(), autoincrement=True, nullable=False, comment="主键 ID"),
        sa.Column("tenant_id", sa.Integer(), nullable=True, comment="所属租户 ID（为空表示平台级统一 4A IdP，非空表示租户私有 IdP）"),
        sa.Column("provider_key", sa.String(length=64), nullable=False, comment="外部身份提供商唯一标识"),
        sa.Column("external_subject", sa.String(length=255), nullable=False, comment="外部身份提供商中的用户唯一主体标识（sub）"),
        sa.Column("user_id", sa.Integer(), nullable=False, comment="映射到的平台用户 ID"),
        sa.Column("raw_claims_snapshot", sa.JSON(), nullable=False, comment="最近一次外部身份认证声明快照（脱敏后的 Claims）"),
        sa.Column("encrypted_upstream_token", sa.Text(), nullable=True, comment="加密存储的上游 4A/OIDC 访问令牌"),
        sa.Column("encrypted_upstream_refresh_token", sa.Text(), nullable=True, comment="加密存储的上游 4A/OIDC 刷新令牌"),
        sa.Column("upstream_token_expires_at", app.models.base.ShanghaiDateTime(timezone=True), nullable=True, comment="上游 4A/OIDC 访问令牌过期时间"),
        sa.Column("create_time", app.models.base.ShanghaiDateTime(timezone=True), nullable=False, comment="创建时间"),
        sa.Column("update_time", app.models.base.ShanghaiDateTime(timezone=True), nullable=False, comment="更新时间"),
        sa.Column("is_deleted", sa.BigInteger(), nullable=True, comment="逻辑删除标识"),
        sa.Column("status", sa.BigInteger(), nullable=True, comment="状态(通用字段)"),
        sa.PrimaryKeyConstraint("id"),
        comment="外部 4A/OIDC 身份映射表",
    )
    op.create_index(op.f("ix_loom_external_identity_tenant_id"), "loom_external_identity", ["tenant_id"], unique=False)
    op.create_index(op.f("ix_loom_external_identity_user_id"), "loom_external_identity", ["user_id"], unique=False)
    op.create_index(
        "uq_loom_external_identity_platform_sub_active",
        "loom_external_identity",
        ["provider_key", "external_subject"],
        unique=True,
        sqlite_where=sa.text("tenant_id IS NULL AND is_deleted = 0"),
        postgresql_where=sa.text("tenant_id IS NULL AND is_deleted = 0"),
    )
    op.create_index(
        "uq_loom_external_identity_tenant_sub_active",
        "loom_external_identity",
        ["tenant_id", "provider_key", "external_subject"],
        unique=True,
        sqlite_where=sa.text("tenant_id IS NOT NULL AND is_deleted = 0"),
        postgresql_where=sa.text("tenant_id IS NOT NULL AND is_deleted = 0"),
    )
    op.create_table(
        "loom_mcp_connection",
        sa.Column("id", sa.Integer(), autoincrement=True, nullable=False, comment="主键 ID"),
        sa.Column("tenant_id", sa.Integer(), nullable=True, comment="所属租户 ID；空值表示平台级统发共享 MCP 连接"),
        sa.Column("owner_id", sa.Integer(), nullable=False, comment="连接所有者用户 ID"),
        sa.Column("name", sa.String(length=64), nullable=False, comment="连接唯一名称"),
        sa.Column("version", sa.Integer(), nullable=False, comment="配置乐观锁版本号"),
        sa.Column("config", sa.JSON(), nullable=False, comment="非敏感连接配置（地址、传输与普通请求头）"),
        sa.Column("encrypted_credentials", sa.Text(), nullable=True, comment="加密存储的连接凭据密文"),
        sa.Column("enabled", sa.Boolean(), nullable=False, comment="是否启用该连接"),
        sa.Column("share_credentials", sa.Boolean(), nullable=False, comment="是否允许共享使用者复用连接凭据"),
        sa.Column(
            "approval_mode",
            sa.String(length=24),
            server_default="controlled_write",
            nullable=False,
            comment="连接允许的最高工具权限档位：read_only / controlled_write / auto_approve",
        ),
        sa.Column("published_version", sa.Integer(), nullable=True, comment="当前已发布对外生效的配置版本号"),
        sa.Column("published_snapshot", sa.JSON(), nullable=True, comment="已发布对外生效的非敏感配置与工具策略快照"),
        sa.Column("published_encrypted_credentials", sa.Text(), nullable=True, comment="已发布对外生效的加密连接凭据密文"),
        sa.Column("create_time", app.models.base.ShanghaiDateTime(timezone=True), nullable=False, comment="创建时间"),
        sa.Column("update_time", app.models.base.ShanghaiDateTime(timezone=True), nullable=False, comment="更新时间"),
        sa.Column("is_deleted", sa.BigInteger(), nullable=True, comment="逻辑删除标识"),
        sa.Column("status", sa.BigInteger(), nullable=True, comment="状态(通用字段)"),
        sa.PrimaryKeyConstraint("id"),
        comment="MCP 服务连接配置（单一真相源）",
    )
    op.create_index(op.f("ix_loom_mcp_connection_owner_id"), "loom_mcp_connection", ["owner_id"], unique=False)
    op.create_index(op.f("ix_loom_mcp_connection_tenant_id"), "loom_mcp_connection", ["tenant_id"], unique=False)
    op.create_index(
        "uq_loom_mcp_connection_platform_owner_name",
        "loom_mcp_connection",
        ["owner_id", "name"],
        unique=True,
        sqlite_where=sa.text("tenant_id IS NULL AND is_deleted = 0"),
        postgresql_where=sa.text("tenant_id IS NULL AND is_deleted = 0"),
    )
    op.create_index(
        "uq_loom_mcp_connection_tenant_owner_name",
        "loom_mcp_connection",
        ["tenant_id", "owner_id", "name"],
        unique=True,
        sqlite_where=sa.text("tenant_id IS NOT NULL AND is_deleted = 0"),
        postgresql_where=sa.text("tenant_id IS NOT NULL AND is_deleted = 0"),
    )
    op.create_table(
        "loom_mcp_connection_tool",
        sa.Column("id", sa.Integer(), autoincrement=True, nullable=False, comment="主键 ID"),
        sa.Column("tenant_id", sa.Integer(), nullable=True, comment="所属租户 ID；空值表示平台级统发共享 MCP 连接工具"),
        sa.Column("connection_id", sa.Integer(), nullable=False, comment="所属 MCP 连接 ID"),
        sa.Column("remote_name", sa.String(length=128), nullable=False, comment="远端 MCP 工具名称"),
        sa.Column("description", sa.String(length=1024), nullable=False, comment="工具功能描述"),
        sa.Column("input_schema", sa.JSON(), nullable=False, comment="工具入参 JSON Schema"),
        sa.Column("input_schema_hash", sa.String(length=64), server_default="", nullable=False, comment="工具入参 JSON Schema 规范化 SHA-256 哈希摘要"),
        sa.Column("output_schema", sa.JSON(), nullable=True, comment="工具可选出参 JSON Schema"),
        sa.Column("annotations", sa.JSON(), nullable=False, comment="远端工具声明的元数据标注"),
        sa.Column("effect", sa.String(length=16), nullable=False, comment="工具读写副作用分类"),
        sa.Column("enabled", sa.Boolean(), nullable=False, comment="是否在目录中启用该工具"),
        sa.Column("synced_at", app.models.base.ShanghaiDateTime(timezone=True), nullable=False, comment="最近一次目录同步时间"),
        sa.Column("create_time", app.models.base.ShanghaiDateTime(timezone=True), nullable=False, comment="创建时间"),
        sa.Column("update_time", app.models.base.ShanghaiDateTime(timezone=True), nullable=False, comment="更新时间"),
        sa.Column("is_deleted", sa.BigInteger(), nullable=True, comment="逻辑删除标识"),
        sa.Column("status", sa.BigInteger(), nullable=True, comment="状态(通用字段)"),
        sa.PrimaryKeyConstraint("id"),
        sa.UniqueConstraint("connection_id", "remote_name", name="uq_loom_mcp_connection_tool_name"),
        comment="MCP 连接同步的工具目录缓存",
    )
    op.create_index(op.f("ix_loom_mcp_connection_tool_connection_id"), "loom_mcp_connection_tool", ["connection_id"], unique=False)
    op.create_index(op.f("ix_loom_mcp_connection_tool_input_schema_hash"), "loom_mcp_connection_tool", ["input_schema_hash"], unique=False)
    op.create_index(op.f("ix_loom_mcp_connection_tool_tenant_id"), "loom_mcp_connection_tool", ["tenant_id"], unique=False)
    op.create_table(
        "loom_mcp_user_credential",
        sa.Column("id", sa.Integer(), autoincrement=True, nullable=False, comment="主键 ID"),
        sa.Column("tenant_id", sa.Integer(), server_default="1", nullable=False, comment="所属租户 ID"),
        sa.Column("connection_id", sa.Integer(), nullable=False, comment="所属 MCP 连接 ID"),
        sa.Column("user_id", sa.Integer(), nullable=False, comment="凭据所属用户 ID"),
        sa.Column("encrypted_user_credentials", sa.Text(), nullable=True, comment="用户级个人凭据密文（user_secret 绑定模式下由调用用户本人写入）"),
        sa.Column("version", sa.Integer(), server_default="1", nullable=False, comment="个人凭据并发乐观锁版本号"),
        sa.Column("create_time", app.models.base.ShanghaiDateTime(timezone=True), nullable=False, comment="创建时间"),
        sa.Column("update_time", app.models.base.ShanghaiDateTime(timezone=True), nullable=False, comment="更新时间"),
        sa.Column("is_deleted", sa.BigInteger(), nullable=True, comment="逻辑删除标识"),
        sa.Column("status", sa.BigInteger(), nullable=True, comment="状态(通用字段)"),
        sa.PrimaryKeyConstraint("id"),
        comment="MCP 连接用户级个人凭据表",
    )
    op.create_index(op.f("ix_loom_mcp_user_credential_connection_id"), "loom_mcp_user_credential", ["connection_id"], unique=False)
    op.create_index(op.f("ix_loom_mcp_user_credential_tenant_id"), "loom_mcp_user_credential", ["tenant_id"], unique=False)
    op.create_index(op.f("ix_loom_mcp_user_credential_user_id"), "loom_mcp_user_credential", ["user_id"], unique=False)
    op.create_index(
        "uq_loom_mcp_user_credential_tenant_conn_user",
        "loom_mcp_user_credential",
        ["tenant_id", "connection_id", "user_id"],
        unique=True,
        sqlite_where=sa.text("is_deleted = 0"),
        postgresql_where=sa.text("is_deleted = 0"),
    )
    op.create_table(
        "loom_member_org_affiliation",
        sa.Column("id", sa.Integer(), autoincrement=True, nullable=False, comment="主键 ID"),
        sa.Column("tenant_id", sa.Integer(), server_default="1", nullable=False, comment="所属租户 ID"),
        sa.Column("user_id", sa.Integer(), nullable=False, comment="成员用户 ID"),
        sa.Column("org_unit_id", sa.Integer(), nullable=False, comment="归属组织单元 ID"),
        sa.Column("is_primary", sa.Boolean(), server_default=sa.text("0"), nullable=False, comment="是否为主归属组织"),
        sa.Column("position_title", sa.String(length=64), nullable=True, comment="岗位或职务名称"),
        sa.Column("create_time", app.models.base.ShanghaiDateTime(timezone=True), nullable=False, comment="创建时间"),
        sa.Column("update_time", app.models.base.ShanghaiDateTime(timezone=True), nullable=False, comment="更新时间"),
        sa.Column("is_deleted", sa.BigInteger(), nullable=True, comment="逻辑删除标识"),
        sa.Column("status", sa.BigInteger(), nullable=True, comment="状态(通用字段)"),
        sa.PrimaryKeyConstraint("id"),
        comment="成员组织归属关系表",
    )
    op.create_index(op.f("ix_loom_member_org_affiliation_org_unit_id"), "loom_member_org_affiliation", ["org_unit_id"], unique=False)
    op.create_index(op.f("ix_loom_member_org_affiliation_tenant_id"), "loom_member_org_affiliation", ["tenant_id"], unique=False)
    op.create_index(op.f("ix_loom_member_org_affiliation_user_id"), "loom_member_org_affiliation", ["user_id"], unique=False)
    op.create_index(
        "uq_loom_member_org_aff_pair_active",
        "loom_member_org_affiliation",
        ["tenant_id", "user_id", "org_unit_id"],
        unique=True,
        sqlite_where=sa.text("is_deleted = 0"),
        postgresql_where=sa.text("is_deleted = 0"),
    )
    op.create_index(
        "uq_loom_member_org_aff_single_primary",
        "loom_member_org_affiliation",
        ["tenant_id", "user_id"],
        unique=True,
        sqlite_where=sa.text("is_primary = 1 AND is_deleted = 0"),
        postgresql_where=sa.text("is_primary IS TRUE AND is_deleted = 0"),
    )
    op.create_table(
        "loom_memory_evidence",
        sa.Column("id", sa.Integer(), autoincrement=True, nullable=False, comment="主键 ID"),
        sa.Column("tenant_id", sa.Integer(), nullable=False, comment="所属租户 ID"),
        sa.Column("scope_id", sa.Integer(), nullable=False, comment="所属记忆范围 ID"),
        sa.Column("item_id", sa.Integer(), nullable=True, comment="关联记忆条目 ID"),
        sa.Column("item_revision", sa.Integer(), nullable=True, comment="证据对应的条目修订号"),
        sa.Column(
            "source_type", sa.String(length=24), nullable=False, comment="来源类型：manual / run_message / run_steering / ask_user_answer / space_message"
        ),
        sa.Column("source_id", sa.String(length=64), nullable=False, comment="不可变来源 ID"),
        sa.Column("source_version", sa.String(length=64), nullable=True, comment="来源版本或序号"),
        sa.Column("locator", sa.String(length=255), nullable=True, comment="证据定位信息"),
        sa.Column("source_state", sa.String(length=16), server_default="valid", nullable=False, comment="来源状态：valid / withdrawn"),
        sa.Column("claim_digest", sa.String(length=64), nullable=True, comment="断言摘要，用于抑制墓碑匹配"),
        sa.Column("suppressed", sa.Boolean(), nullable=False, comment="是否为遗忘或驳回后的抑制墓碑"),
        sa.Column("suppression_reason", sa.String(length=16), nullable=True, comment="抑制原因：rejected / forgotten"),
        sa.Column("create_time", app.models.base.ShanghaiDateTime(timezone=True), nullable=False, comment="创建时间"),
        sa.Column("update_time", app.models.base.ShanghaiDateTime(timezone=True), nullable=False, comment="更新时间"),
        sa.Column("is_deleted", sa.BigInteger(), nullable=True, comment="逻辑删除标识"),
        sa.Column("status", sa.BigInteger(), nullable=True, comment="状态(通用字段)"),
        sa.PrimaryKeyConstraint("id"),
        comment="记忆证据与来源抑制墓碑表",
    )
    op.create_index("ix_loom_memory_evidence_item", "loom_memory_evidence", ["tenant_id", "item_id"], unique=False)
    op.create_index("ix_loom_memory_evidence_source", "loom_memory_evidence", ["tenant_id", "source_type", "source_id"], unique=False)
    op.create_index("ix_loom_memory_evidence_suppressed", "loom_memory_evidence", ["tenant_id", "scope_id", "suppressed"], unique=False)
    op.create_index(op.f("ix_loom_memory_evidence_tenant_id"), "loom_memory_evidence", ["tenant_id"], unique=False)
    op.create_table(
        "loom_memory_item",
        sa.Column("id", sa.Integer(), autoincrement=True, nullable=False, comment="主键 ID"),
        sa.Column("tenant_id", sa.Integer(), nullable=False, comment="所属租户 ID"),
        sa.Column("scope_id", sa.Integer(), nullable=False, comment="所属记忆范围 ID"),
        sa.Column("kind", sa.String(length=16), nullable=False, comment="记忆类别：preference / fact / decision / experience"),
        sa.Column("subject", sa.String(length=255), nullable=False, comment="记忆主题或适用对象"),
        sa.Column("content", sa.Text(), nullable=False, comment="记忆正文；遗忘后清空"),
        sa.Column("applies_when", sa.String(length=512), nullable=True, comment="适用条件"),
        sa.Column("pref_key", sa.String(length=128), nullable=True, comment="可枚举偏好的稳定键；同范围同键仅一条生效"),
        sa.Column("valid_from", app.models.base.ShanghaiDateTime(timezone=True), nullable=True, comment="有效期起点"),
        sa.Column("valid_to", app.models.base.ShanghaiDateTime(timezone=True), nullable=True, comment="有效期终点"),
        sa.Column("revision", sa.Integer(), server_default="1", nullable=False, comment="乐观锁修订号"),
        sa.Column(
            "state",
            sa.String(length=24),
            server_default="pending_review",
            nullable=False,
            comment="条目状态：pending_review / active / applied / rejected / invalidated / forgotten",
        ),
        sa.Column("pinned", sa.Boolean(), nullable=False, comment="是否置顶为常驻记忆"),
        sa.Column("target_item_id", sa.Integer(), nullable=True, comment="修订建议所替换的生效条目 ID"),
        sa.Column("expected_revision", sa.Integer(), nullable=True, comment="修订建议基于的目标条目修订号"),
        sa.Column("operation_key", sa.String(length=128), nullable=True, comment="同范围操作幂等键"),
        sa.Column("request_digest", sa.String(length=64), nullable=True, comment="幂等请求摘要，同键异参拒绝"),
        sa.Column("origin", sa.String(length=16), server_default="manual", nullable=False, comment="写入来源：manual / tool / extractor"),
        sa.Column("proposed_by_agent_id", sa.Integer(), nullable=True, comment="提议该条目的 Agent ID"),
        sa.Column("created_by_user_id", sa.Integer(), nullable=True, comment="创建或触发该条目的用户 ID"),
        sa.Column("confirmed_by_user_id", sa.Integer(), nullable=True, comment="确认生效的用户 ID"),
        sa.Column("confirmed_at", app.models.base.ShanghaiDateTime(timezone=True), nullable=True, comment="确认生效时间"),
        sa.Column("extractor_version", sa.String(length=64), nullable=True, comment="提炼插件、模型与提示词版本标识"),
        sa.Column("review_note", sa.String(length=255), nullable=True, comment="提议原因或审核备注"),
        sa.Column("search_text", sa.Text(), server_default="", nullable=False, comment="词法检索文本（与条目写入同事务同步维护，遗忘时清空）"),
        sa.Column(
            "embedding",
            app.models.memory.PgVectorType(),
            nullable=True,
            comment="原生 pgvector 向量列（SQLite 退化为 TEXT，唯一向量存储）；无可用向量模型时为空",
        ),
        sa.Column("embedding_key", sa.String(length=64), nullable=True, comment="向量模型与维数标识"),
        sa.Column("embedding_dim", sa.Integer(), nullable=True, comment="向量维数"),
        sa.Column("embedding_revision", sa.Integer(), nullable=True, comment="当前向量对应的条目修订号（异步回填与版本防陈旧校验）"),
        sa.Column("create_time", app.models.base.ShanghaiDateTime(timezone=True), nullable=False, comment="创建时间"),
        sa.Column("update_time", app.models.base.ShanghaiDateTime(timezone=True), nullable=False, comment="更新时间"),
        sa.Column("is_deleted", sa.BigInteger(), nullable=True, comment="逻辑删除标识"),
        sa.Column("status", sa.BigInteger(), nullable=True, comment="状态(通用字段)"),
        sa.PrimaryKeyConstraint("id"),
        comment="记忆条目表（生效条目原位递增版本，内置强一致词法检索文本与唯一向量列，待审建议为独立行）",
    )
    op.create_index("ix_loom_memory_item_scope_state", "loom_memory_item", ["tenant_id", "scope_id", "state", "pinned"], unique=False)
    op.create_index("ix_loom_memory_item_target", "loom_memory_item", ["tenant_id", "target_item_id", "state"], unique=False)
    op.create_index(op.f("ix_loom_memory_item_tenant_id"), "loom_memory_item", ["tenant_id"], unique=False)
    op.create_index(
        "uq_loom_memory_item_active_pref",
        "loom_memory_item",
        ["tenant_id", "scope_id", "pref_key"],
        unique=True,
        sqlite_where=sa.text("state = 'active' AND pref_key IS NOT NULL"),
        postgresql_where=sa.text("state = 'active' AND pref_key IS NOT NULL"),
    )
    op.create_index(
        "uq_loom_memory_item_operation",
        "loom_memory_item",
        ["tenant_id", "scope_id", "operation_key"],
        unique=True,
        sqlite_where=sa.text("operation_key IS NOT NULL"),
        postgresql_where=sa.text("operation_key IS NOT NULL"),
    )
    op.create_table(
        "loom_memory_job",
        sa.Column("id", sa.Integer(), autoincrement=True, nullable=False, comment="主键 ID"),
        sa.Column("tenant_id", sa.Integer(), nullable=False, comment="所属租户 ID"),
        sa.Column("kind", sa.String(length=16), nullable=False, comment="任务类型：extract / index"),
        sa.Column("scope_id", sa.Integer(), nullable=True, comment="关联记忆范围 ID"),
        sa.Column("item_id", sa.Integer(), nullable=True, comment="关联记忆条目 ID"),
        sa.Column("payload", sa.JSON(), nullable=False, comment="任务引用参数（来源引用、目标修订号、操作），不含正文"),
        sa.Column("policy_version", sa.Integer(), nullable=True, comment="入队时的范围策略版本"),
        sa.Column("dedupe_key", sa.String(length=191), nullable=False, comment="任务幂等去重键"),
        sa.Column("state", sa.String(length=16), server_default="pending", nullable=False, comment="任务状态：pending / claimed / done / failed / skipped"),
        sa.Column("attempts", sa.Integer(), server_default="0", nullable=False, comment="已领取执行次数"),
        sa.Column("due_at", app.models.base.ShanghaiDateTime(timezone=True), nullable=False, comment="可领取时间"),
        sa.Column("lease_token", sa.String(length=36), nullable=True, comment="执行者租约令牌"),
        sa.Column("lease_expires_at", app.models.base.ShanghaiDateTime(timezone=True), nullable=True, comment="执行者租约到期时间"),
        sa.Column("last_error", sa.String(length=255), nullable=True, comment="最近一次脱敏失败原因"),
        sa.Column("create_time", app.models.base.ShanghaiDateTime(timezone=True), nullable=False, comment="创建时间"),
        sa.Column("update_time", app.models.base.ShanghaiDateTime(timezone=True), nullable=False, comment="更新时间"),
        sa.Column("is_deleted", sa.BigInteger(), nullable=True, comment="逻辑删除标识"),
        sa.Column("status", sa.BigInteger(), nullable=True, comment="状态(通用字段)"),
        sa.PrimaryKeyConstraint("id"),
        comment="记忆后台任务表（同事务入队，短事务租约领取）",
    )
    op.create_index(
        "ix_loom_memory_job_due",
        "loom_memory_job",
        ["kind", "due_at", "id"],
        unique=False,
        sqlite_where=sa.text("state IN ('pending', 'claimed')"),
        postgresql_where=sa.text("state IN ('pending', 'claimed')"),
    )
    op.create_index(op.f("ix_loom_memory_job_tenant_id"), "loom_memory_job", ["tenant_id"], unique=False)
    op.create_index("uq_loom_memory_job_dedupe", "loom_memory_job", ["tenant_id", "dedupe_key"], unique=True)
    op.create_table(
        "loom_memory_scope",
        sa.Column("id", sa.Integer(), autoincrement=True, nullable=False, comment="主键 ID"),
        sa.Column("tenant_id", sa.Integer(), nullable=False, comment="所属租户 ID"),
        sa.Column("kind", sa.String(length=24), nullable=False, comment="范围维度：personal / agent / project / project_agent / space"),
        sa.Column("subject_key", sa.String(length=64), nullable=False, comment="范围主体键：用户 ID、项目 ID 或群 ID"),
        sa.Column("agent_id", sa.Integer(), nullable=True, comment="Agent 专属范围的稳定 Agent ID；通用范围为空"),
        sa.Column("owner_user_id", sa.Integer(), nullable=True, comment="个人或项目范围的管理者用户 ID；群范围为空"),
        sa.Column("settings", sa.JSON(), nullable=False, comment="范围策略设置：学习模式、项目读取模式、开关等"),
        sa.Column("policy_version", sa.Integer(), server_default="1", nullable=False, comment="范围策略版本，变更后在途提炼结果失效"),
        sa.Column("enabled_since_at", app.models.base.ShanghaiDateTime(timezone=True), nullable=True, comment="后台提炼启用水位时间，仅处理之后的来源"),
        sa.Column("archived", sa.Boolean(), nullable=False, comment="所属项目或群已删除或归档时取消可见性"),
        sa.Column("create_time", app.models.base.ShanghaiDateTime(timezone=True), nullable=False, comment="创建时间"),
        sa.Column("update_time", app.models.base.ShanghaiDateTime(timezone=True), nullable=False, comment="更新时间"),
        sa.Column("is_deleted", sa.BigInteger(), nullable=True, comment="逻辑删除标识"),
        sa.Column("status", sa.BigInteger(), nullable=True, comment="状态(通用字段)"),
        sa.PrimaryKeyConstraint("id"),
        comment="记忆归属范围表（个人、个人与 Agent、项目、项目内 Agent、群）",
    )
    op.create_index(op.f("ix_loom_memory_scope_owner_user_id"), "loom_memory_scope", ["owner_user_id"], unique=False)
    op.create_index(op.f("ix_loom_memory_scope_tenant_id"), "loom_memory_scope", ["tenant_id"], unique=False)
    op.create_index(
        "uq_loom_memory_scope_subject",
        "loom_memory_scope",
        ["tenant_id", "kind", "subject_key"],
        unique=True,
        sqlite_where=sa.text("agent_id IS NULL"),
        postgresql_where=sa.text("agent_id IS NULL"),
    )
    op.create_index(
        "uq_loom_memory_scope_subject_agent",
        "loom_memory_scope",
        ["tenant_id", "kind", "subject_key", "agent_id"],
        unique=True,
        sqlite_where=sa.text("agent_id IS NOT NULL"),
        postgresql_where=sa.text("agent_id IS NOT NULL"),
    )
    op.create_table(
        "loom_model_catalog",
        sa.Column("id", sa.Integer(), autoincrement=True, nullable=False, comment="主键 ID"),
        sa.Column("tenant_id", sa.Integer(), nullable=True, comment="所属租户 ID；空值表示平台级统发共享模型"),
        sa.Column("provider_id", sa.Integer(), nullable=False, comment="所属供应商连接 ID"),
        sa.Column("external_id", sa.String(length=255), nullable=False, comment="上游模型 ID"),
        sa.Column("display_name", sa.String(length=128), nullable=False, comment="模型显示名称"),
        sa.Column("model_kind", sa.String(length=24), server_default="chat", nullable=False, comment="模型模态类别：chat、embedding、rerank"),
        sa.Column(
            "capability_overrides", sa.JSON(), server_default=sa.text("'{}'"), nullable=False, comment="人工覆写能力开关（true 强制启用，false 强制禁用）"
        ),
        sa.Column(
            "probe_status", sa.String(length=16), server_default="idle", nullable=False, comment="后台自动探测状态：idle、queued、probing、verified、failed"
        ),
        sa.Column("availability_failure", sa.String(length=32), nullable=True, comment="最近确认的模型访问故障，空值表示未被阻断"),
        sa.Column("availability_checked_at", app.models.base.ShanghaiDateTime(timezone=True), nullable=True, comment="最近模型访问状态核验时间"),
        sa.Column("context_window", sa.Integer(), nullable=True, comment="管理员显式配置的上下文窗口 Token 数"),
        sa.Column(
            "probed_context_window", sa.Integer(), nullable=True, comment="最近一次上游探测自动识别的上下文窗口 Token 数（max_model_len / context_length）"
        ),
        sa.Column(
            "standard_model", sa.String(length=128), nullable=True, comment="手动映射的标准模型标识（如 openai:gpt-5），用于自动继承标准上下文窗口等元信息"
        ),
        sa.Column("max_output_tokens", sa.Integer(), nullable=True, comment="模型物理最大输出 Token 数"),
        sa.Column("embedding_dimensions", sa.Integer(), nullable=True, comment="向量模型输出维度"),
        sa.Column("dialect_config", sa.JSON(), server_default=sa.text("'{}'"), nullable=False, comment="协议参数与方言覆盖配置"),
        sa.Column("creator_id", sa.Integer(), nullable=False, comment="创建人 ID"),
        sa.Column("version", sa.Integer(), server_default="1", nullable=False, comment="并发乐观锁版本号"),
        sa.Column("published_version", sa.Integer(), nullable=True, comment="当前已发布对外生效的配置版本号"),
        sa.Column("published_snapshot", sa.JSON(), nullable=True, comment="已发布对外生效的配置快照"),
        sa.Column("create_time", app.models.base.ShanghaiDateTime(timezone=True), nullable=False, comment="创建时间"),
        sa.Column("update_time", app.models.base.ShanghaiDateTime(timezone=True), nullable=False, comment="更新时间"),
        sa.Column("is_deleted", sa.BigInteger(), nullable=True, comment="逻辑删除标识"),
        sa.Column("status", sa.BigInteger(), nullable=True, comment="状态(通用字段)"),
        sa.PrimaryKeyConstraint("id"),
        sa.UniqueConstraint("provider_id", "external_id", name="uq_loom_model_catalog_provider_external"),
        comment="逻辑模型目录表",
    )
    op.create_index(op.f("ix_loom_model_catalog_model_kind"), "loom_model_catalog", ["model_kind"], unique=False)
    op.create_index(op.f("ix_loom_model_catalog_provider_id"), "loom_model_catalog", ["provider_id"], unique=False)
    op.create_index(op.f("ix_loom_model_catalog_tenant_id"), "loom_model_catalog", ["tenant_id"], unique=False)
    op.create_table(
        "loom_model_default_slot",
        sa.Column("tenant_id", sa.Integer(), server_default="0", nullable=False, comment="所属租户 ID；0 表示平台全局默认槽位"),
        sa.Column("slot", sa.String(length=32), nullable=False, comment="平台默认角色槽位键"),
        sa.Column("model_id", sa.Integer(), nullable=False, comment="绑定的逻辑模型 ID"),
        sa.Column("updated_by", sa.Integer(), nullable=True, comment="最后修改的管理员 ID"),
        sa.Column("updated_at", app.models.base.ShanghaiDateTime(timezone=True), nullable=False, comment="最后更新时间"),
        sa.PrimaryKeyConstraint("tenant_id", "slot"),
        comment="平台按业务角色划分的默认模型槽位映射表",
    )
    op.create_index(op.f("ix_loom_model_default_slot_model_id"), "loom_model_default_slot", ["model_id"], unique=False)
    op.create_table(
        "loom_org_unit",
        sa.Column("id", sa.Integer(), autoincrement=True, nullable=False, comment="主键 ID"),
        sa.Column("tenant_id", sa.Integer(), server_default="1", nullable=False, comment="所属租户 ID"),
        sa.Column("parent_id", sa.Integer(), nullable=True, comment="上级组织单元 ID"),
        sa.Column("code", sa.String(length=64), nullable=False, comment="租户内唯一组织编码"),
        sa.Column("name", sa.String(length=128), nullable=False, comment="组织单元名称"),
        sa.Column(
            "unit_kind",
            sa.String(length=24),
            server_default="department",
            nullable=False,
            comment="组织单元类型：company / bureau / department / team / virtual",
        ),
        sa.Column("path", sa.String(length=512), nullable=False, comment="物化路径（例如 /1/14/89/）"),
        sa.Column("depth", sa.Integer(), server_default="1", nullable=False, comment="组织层级深度（根节点为 1）"),
        sa.Column("sort_order", sa.Integer(), server_default="0", nullable=False, comment="同级排序序号"),
        sa.Column("leader_user_id", sa.Integer(), nullable=True, comment="组织负责人用户 ID"),
        sa.Column("external_id", sa.String(length=128), nullable=True, comment="外部目录系统映射 ID"),
        sa.Column("version", sa.Integer(), server_default="1", nullable=False, comment="并发乐观锁版本号"),
        sa.Column("create_time", app.models.base.ShanghaiDateTime(timezone=True), nullable=False, comment="创建时间"),
        sa.Column("update_time", app.models.base.ShanghaiDateTime(timezone=True), nullable=False, comment="更新时间"),
        sa.Column("is_deleted", sa.BigInteger(), nullable=True, comment="逻辑删除标识"),
        sa.Column("status", sa.BigInteger(), nullable=True, comment="状态(通用字段)"),
        sa.PrimaryKeyConstraint("id"),
        comment="租户组织架构单元表",
    )
    op.create_index(op.f("ix_loom_org_unit_parent_id"), "loom_org_unit", ["parent_id"], unique=False)
    op.create_index(op.f("ix_loom_org_unit_tenant_id"), "loom_org_unit", ["tenant_id"], unique=False)
    op.create_index("ix_loom_org_unit_tenant_path", "loom_org_unit", ["tenant_id", "path"], unique=False, postgresql_ops={"path": "varchar_pattern_ops"})
    op.create_index(
        "uq_loom_org_unit_tenant_code_active",
        "loom_org_unit",
        ["tenant_id", "code"],
        unique=True,
        sqlite_where=sa.text("is_deleted = 0"),
        postgresql_where=sa.text("is_deleted = 0"),
    )
    op.create_index(
        "uq_loom_org_unit_tenant_ext_active",
        "loom_org_unit",
        ["tenant_id", "external_id"],
        unique=True,
        sqlite_where=sa.text("external_id IS NOT NULL AND is_deleted = 0"),
        postgresql_where=sa.text("external_id IS NOT NULL AND is_deleted = 0"),
    )
    op.create_table(
        "loom_project",
        sa.Column("id", sa.String(length=36), nullable=False, comment="项目工作区 ID"),
        sa.Column("tenant_id", sa.Integer(), server_default="1", nullable=False, comment="所属租户 ID"),
        sa.Column("owner_id", sa.Integer(), nullable=False, comment="工作区所属用户 ID"),
        sa.Column("name", sa.String(length=128), nullable=False, comment="工作区名称"),
        sa.Column("description", sa.String(length=512), nullable=True, comment="工作区简要描述"),
        sa.Column("icon", sa.String(length=64), nullable=True, comment="工作区图标标识"),
        sa.Column("instructions", sa.Text(), server_default="", nullable=False, comment="项目工作区规范指令（Markdown）"),
        sa.Column("default_agent_id", sa.Integer(), nullable=True, comment="工作区可选默认首选智能体 ID"),
        sa.Column("default_model_id", sa.Integer(), nullable=True, comment="工作区可选默认首选模型 ID"),
        sa.Column("pinned", sa.Boolean(), server_default=sa.text("0"), nullable=False, comment="是否在侧栏置顶"),
        sa.Column("archived", sa.Boolean(), server_default=sa.text("0"), nullable=False, comment="是否已归档"),
        sa.Column("last_activity_at", app.models.base.ShanghaiDateTime(timezone=True), nullable=False, comment="工作区最近活跃时间"),
        sa.Column("version", sa.Integer(), server_default="1", nullable=False, comment="并发乐观锁版本号"),
        sa.Column("create_time", app.models.base.ShanghaiDateTime(timezone=True), nullable=False, comment="创建时间"),
        sa.Column("update_time", app.models.base.ShanghaiDateTime(timezone=True), nullable=False, comment="更新时间"),
        sa.Column("is_deleted", sa.BigInteger(), nullable=True, comment="逻辑删除标识"),
        sa.Column("status", sa.BigInteger(), nullable=True, comment="状态(通用字段)"),
        sa.PrimaryKeyConstraint("id"),
        comment="单人项目工作区主表",
    )
    op.create_index(op.f("ix_loom_project_default_agent_id"), "loom_project", ["default_agent_id"], unique=False)
    op.create_index(op.f("ix_loom_project_owner_id"), "loom_project", ["owner_id"], unique=False)
    op.create_index("ix_loom_project_owner_sidebar", "loom_project", ["owner_id", "is_deleted", "archived", "pinned", "last_activity_at", "id"], unique=False)
    op.create_index(op.f("ix_loom_project_tenant_id"), "loom_project", ["tenant_id"], unique=False)
    op.create_table(
        "loom_project_file",
        sa.Column("id", sa.String(length=36), nullable=False, comment="项目文件记录 ID"),
        sa.Column("tenant_id", sa.Integer(), server_default="1", nullable=False, comment="所属租户 ID"),
        sa.Column("project_id", sa.String(length=36), nullable=False, comment="所属项目工作区 ID"),
        sa.Column("owner_id", sa.Integer(), nullable=False, comment="文件所属用户 ID"),
        sa.Column("artifact_id", sa.String(length=36), nullable=False, comment="关联正式产物或上传附件 ID"),
        sa.Column("filename", sa.String(length=255), nullable=False, comment="项目文件展示名称"),
        sa.Column("media_type", sa.String(length=128), nullable=False, comment="文件媒体类型"),
        sa.Column("byte_size", sa.BigInteger(), nullable=False, comment="文件字节大小"),
        sa.Column("version_no", sa.Integer(), server_default="1", nullable=False, comment="同名文件版本序号（1 起单调递增）"),
        sa.Column("is_latest", sa.Boolean(), server_default=sa.text("1"), nullable=False, comment="是否为同名文件的当前最新版本"),
        sa.Column(
            "source_type",
            sa.String(length=24),
            server_default="user_upload",
            nullable=False,
            comment="文件来源：user_upload / agent_generated / automation_generated",
        ),
        sa.Column("producer_agent_id", sa.Integer(), nullable=True, comment="产出该文件的智能体 ID；空值表示用户上传或系统默认主控"),
        sa.Column("run_id", sa.String(length=36), nullable=True, comment="产出该文件的运行 ID"),
        sa.Column("change_summary", sa.String(length=255), nullable=True, comment="本版本变更摘要"),
        sa.Column("removed_at", app.models.base.ShanghaiDateTime(timezone=True), nullable=True, comment="从项目工作区移除时间；空值表示有效"),
        sa.Column("note", sa.String(length=255), nullable=True, comment="文件用途简注"),
        sa.Column("position", sa.Integer(), server_default="0", nullable=False, comment="工作区内展示与挂载排序序号"),
        sa.Column("create_time", app.models.base.ShanghaiDateTime(timezone=True), nullable=False, comment="创建时间"),
        sa.Column("update_time", app.models.base.ShanghaiDateTime(timezone=True), nullable=False, comment="更新时间"),
        sa.Column("is_deleted", sa.BigInteger(), nullable=True, comment="逻辑删除标识"),
        sa.Column("status", sa.BigInteger(), nullable=True, comment="状态(通用字段)"),
        sa.PrimaryKeyConstraint("id"),
        comment="项目工作区共享参考文件与版本演化记录表",
    )
    op.create_index(op.f("ix_loom_project_file_artifact_id"), "loom_project_file", ["artifact_id"], unique=False)
    op.create_index(op.f("ix_loom_project_file_owner_id"), "loom_project_file", ["owner_id"], unique=False)
    op.create_index("ix_loom_project_file_proj_latest", "loom_project_file", ["project_id", "is_latest", "removed_at", "is_deleted"], unique=False)
    op.create_index("ix_loom_project_file_proj_name_ver", "loom_project_file", ["project_id", "filename", "version_no"], unique=False)
    op.create_index("ix_loom_project_file_project_active", "loom_project_file", ["project_id", "is_deleted", "position", "id"], unique=False)
    op.create_index(op.f("ix_loom_project_file_project_id"), "loom_project_file", ["project_id"], unique=False)
    op.create_index(op.f("ix_loom_project_file_run_id"), "loom_project_file", ["run_id"], unique=False)
    op.create_index(op.f("ix_loom_project_file_tenant_id"), "loom_project_file", ["tenant_id"], unique=False)
    op.create_index(
        "uq_loom_project_file_project_artifact",
        "loom_project_file",
        ["project_id", "artifact_id"],
        unique=True,
        sqlite_where=sa.text("removed_at IS NULL AND is_deleted = 0"),
        postgresql_where=sa.text("removed_at IS NULL AND is_deleted = 0"),
    )
    op.create_table(
        "loom_provider_connection",
        sa.Column("id", sa.Integer(), autoincrement=True, nullable=False, comment="主键 ID"),
        sa.Column("tenant_id", sa.Integer(), nullable=True, comment="所属租户 ID；空值表示平台级统发共享通道"),
        sa.Column("name", sa.String(length=128), nullable=False, comment="连接名称"),
        sa.Column("name_key", sa.String(length=128), nullable=False, comment="小写连接名称唯一键"),
        sa.Column("kind", sa.String(length=32), nullable=False, comment="协议类型：openai_chat、openai_responses"),
        sa.Column("base_url", sa.String(length=512), nullable=False, comment="推理服务根地址"),
        sa.Column(
            "auth_type",
            sa.String(length=32),
            server_default="bearer",
            nullable=False,
            comment="认证方式：none、bearer、api_key_header、static_headers、oauth2_client_credentials、hmac_ak_sk",
        ),
        sa.Column("auth_config", sa.JSON(), server_default=sa.text("'{}'"), nullable=False, comment="非敏感认证配置与动态透传头映射"),
        sa.Column("encrypted_credentials", sa.Text(), nullable=True, comment="加密的密钥、敏感请求头或 AK/SK 凭据"),
        sa.Column("has_api_key", sa.Boolean(), nullable=False, comment="是否配置主密钥或凭据"),
        sa.Column("has_custom_headers", sa.Boolean(), nullable=False, comment="是否配置自定义或敏感请求头"),
        sa.Column("connect_timeout_seconds", sa.Integer(), server_default="5", nullable=False, comment="TCP/TLS 建连超时秒数"),
        sa.Column("first_token_timeout_seconds", sa.Integer(), server_default="120", nullable=False, comment="首字节/Prefill 响应超时秒数"),
        sa.Column("stream_idle_timeout_seconds", sa.Integer(), server_default="30", nullable=False, comment="流式相邻分片空闲超时秒数"),
        sa.Column("max_concurrency", sa.Integer(), nullable=True, comment="单通道在途请求并发上限"),
        sa.Column("remark", sa.String(length=512), nullable=True, comment="备注"),
        sa.Column("creator_id", sa.Integer(), nullable=False, comment="创建人 ID"),
        sa.Column("version", sa.Integer(), server_default="1", nullable=False, comment="并发乐观锁版本号"),
        sa.Column("create_time", app.models.base.ShanghaiDateTime(timezone=True), nullable=False, comment="创建时间"),
        sa.Column("update_time", app.models.base.ShanghaiDateTime(timezone=True), nullable=False, comment="更新时间"),
        sa.Column("is_deleted", sa.BigInteger(), nullable=True, comment="逻辑删除标识"),
        sa.Column("status", sa.BigInteger(), nullable=True, comment="状态(通用字段)"),
        sa.PrimaryKeyConstraint("id"),
        comment="模型推理通道与供应商连接表",
    )
    op.create_index(op.f("ix_loom_provider_connection_tenant_id"), "loom_provider_connection", ["tenant_id"], unique=False)
    op.create_index(
        "uq_loom_provider_connection_platform_name_key",
        "loom_provider_connection",
        ["name_key"],
        unique=True,
        sqlite_where=sa.text("tenant_id IS NULL AND is_deleted = 0"),
        postgresql_where=sa.text("tenant_id IS NULL AND is_deleted = 0"),
    )
    op.create_index(
        "uq_loom_provider_connection_tenant_name_key",
        "loom_provider_connection",
        ["tenant_id", "name_key"],
        unique=True,
        sqlite_where=sa.text("tenant_id IS NOT NULL AND is_deleted = 0"),
        postgresql_where=sa.text("tenant_id IS NOT NULL AND is_deleted = 0"),
    )
    op.create_table(
        "loom_resource_grant",
        sa.Column("id", sa.Integer(), autoincrement=True, nullable=False, comment="主键 ID"),
        sa.Column("tenant_id", sa.Integer(), nullable=True, comment="资源所属租户 ID；空值表示平台统发公共资产"),
        sa.Column("resource_type", sa.String(length=20), nullable=False, comment="被授权资产类型：mcp_connection / skill / agent / model"),
        sa.Column("resource_id", sa.Integer(), nullable=False, comment="被授权资产主键 ID"),
        sa.Column(
            "grantee_type",
            sa.String(length=20),
            nullable=False,
            comment="授权接收方主体类型：platform_all / tenant / org_subtree / org_unit / role / collab_space / user",
        ),
        sa.Column("grantee_id", sa.String(length=36), nullable=False, comment="授权接收方主体标识"),
        sa.Column("access_level", sa.String(length=16), server_default="use", nullable=False, comment="授权访问级别：use 使用，manage 管理"),
        sa.Column("policy_payload", sa.JSON(), nullable=False, comment="资产细粒度授权策略载荷（JSON）"),
        sa.Column("granted_by_user_id", sa.Integer(), nullable=False, comment="授权操作人用户 ID"),
        sa.Column("source_ticket_id", sa.String(length=36), nullable=True, comment="来源审批工单 UUID（直授时为空）"),
        sa.Column("expires_at", app.models.base.ShanghaiDateTime(timezone=True), nullable=True, comment="授权过期时间（为空表示永不过期）"),
        sa.Column("version", sa.Integer(), server_default="1", nullable=False, comment="并发乐观锁版本号"),
        sa.Column("create_time", app.models.base.ShanghaiDateTime(timezone=True), nullable=False, comment="创建时间"),
        sa.Column("update_time", app.models.base.ShanghaiDateTime(timezone=True), nullable=False, comment="更新时间"),
        sa.Column("is_deleted", sa.BigInteger(), nullable=True, comment="逻辑删除标识"),
        sa.Column("status", sa.BigInteger(), nullable=True, comment="状态(通用字段)"),
        sa.PrimaryKeyConstraint("id"),
        comment="统一资产授权记录表",
    )
    op.create_index(
        "ix_loom_resource_grant_principal_lookup",
        "loom_resource_grant",
        ["resource_type", "grantee_type", "grantee_id", "is_deleted", "expires_at", "resource_id"],
        unique=False,
    )
    op.create_index("ix_loom_resource_grant_resource", "loom_resource_grant", ["resource_type", "resource_id", "is_deleted"], unique=False)
    op.create_index(op.f("ix_loom_resource_grant_source_ticket_id"), "loom_resource_grant", ["source_ticket_id"], unique=False)
    op.create_index(op.f("ix_loom_resource_grant_tenant_id"), "loom_resource_grant", ["tenant_id"], unique=False)
    op.create_index(
        "uq_loom_resource_grant_platform_active",
        "loom_resource_grant",
        ["resource_type", "resource_id", "grantee_type", "grantee_id"],
        unique=True,
        sqlite_where=sa.text("tenant_id IS NULL AND is_deleted = 0"),
        postgresql_where=sa.text("tenant_id IS NULL AND is_deleted = 0"),
    )
    op.create_index(
        "uq_loom_resource_grant_tenant_active",
        "loom_resource_grant",
        ["tenant_id", "resource_type", "resource_id", "grantee_type", "grantee_id"],
        unique=True,
        sqlite_where=sa.text("tenant_id IS NOT NULL AND is_deleted = 0"),
        postgresql_where=sa.text("tenant_id IS NOT NULL AND is_deleted = 0"),
    )
    op.create_table(
        "loom_role",
        sa.Column("id", sa.Integer(), autoincrement=True, nullable=False, comment="主键 ID"),
        sa.Column("tenant_id", sa.Integer(), nullable=True, comment="所属租户 ID；为空表示平台内置全局角色"),
        sa.Column("code", sa.String(length=64), nullable=False, comment="角色唯一编码"),
        sa.Column("name", sa.String(length=64), nullable=False, comment="角色名称"),
        sa.Column("description", sa.String(length=255), nullable=True, comment="角色描述"),
        sa.Column("permissions", sa.JSON(), nullable=False, comment="角色权限编码列表"),
        sa.Column("is_builtin", sa.Boolean(), server_default=sa.text("0"), nullable=False, comment="是否为内置角色"),
        sa.Column("version", sa.Integer(), server_default="1", nullable=False, comment="并发乐观锁版本号"),
        sa.Column("create_time", app.models.base.ShanghaiDateTime(timezone=True), nullable=False, comment="创建时间"),
        sa.Column("update_time", app.models.base.ShanghaiDateTime(timezone=True), nullable=False, comment="更新时间"),
        sa.Column("is_deleted", sa.BigInteger(), nullable=True, comment="逻辑删除标识"),
        sa.Column("status", sa.BigInteger(), nullable=True, comment="状态(通用字段)"),
        sa.PrimaryKeyConstraint("id"),
        comment="RBAC 角色定义表",
    )
    op.create_index(op.f("ix_loom_role_tenant_id"), "loom_role", ["tenant_id"], unique=False)
    op.create_index(
        "uq_loom_role_builtin_code_active",
        "loom_role",
        ["code"],
        unique=True,
        sqlite_where=sa.text("tenant_id IS NULL AND is_deleted = 0"),
        postgresql_where=sa.text("tenant_id IS NULL AND is_deleted = 0"),
    )
    op.create_index(
        "uq_loom_role_tenant_code_active",
        "loom_role",
        ["tenant_id", "code"],
        unique=True,
        sqlite_where=sa.text("tenant_id IS NOT NULL AND is_deleted = 0"),
        postgresql_where=sa.text("tenant_id IS NOT NULL AND is_deleted = 0"),
    )
    op.create_table(
        "loom_role_binding",
        sa.Column("id", sa.Integer(), autoincrement=True, nullable=False, comment="主键 ID"),
        sa.Column("tenant_id", sa.Integer(), server_default="1", nullable=False, comment="所属租户 ID"),
        sa.Column("role_id", sa.Integer(), nullable=False, comment="关联角色 ID"),
        sa.Column("subject_type", sa.String(length=16), nullable=False, comment="绑定主体类型：user / org_unit / org_subtree"),
        sa.Column("subject_id", sa.Integer(), nullable=False, comment="绑定主体 ID（用户 ID 或组织单元 ID）"),
        sa.Column("scope_org_unit_id", sa.Integer(), server_default="0", nullable=False, comment="权限生效组织范围 ID（0 表示全租户范围）"),
        sa.Column("create_time", app.models.base.ShanghaiDateTime(timezone=True), nullable=False, comment="创建时间"),
        sa.Column("update_time", app.models.base.ShanghaiDateTime(timezone=True), nullable=False, comment="更新时间"),
        sa.Column("is_deleted", sa.BigInteger(), nullable=True, comment="逻辑删除标识"),
        sa.Column("status", sa.BigInteger(), nullable=True, comment="状态(通用字段)"),
        sa.PrimaryKeyConstraint("id"),
        comment="RBAC 角色绑定表",
    )
    op.create_index(op.f("ix_loom_role_binding_role_id"), "loom_role_binding", ["role_id"], unique=False)
    op.create_index(op.f("ix_loom_role_binding_subject_id"), "loom_role_binding", ["subject_id"], unique=False)
    op.create_index(op.f("ix_loom_role_binding_tenant_id"), "loom_role_binding", ["tenant_id"], unique=False)
    op.create_index(
        "uq_loom_role_binding_tuple_active",
        "loom_role_binding",
        ["tenant_id", "role_id", "subject_type", "subject_id", "scope_org_unit_id"],
        unique=True,
        sqlite_where=sa.text("is_deleted = 0"),
        postgresql_where=sa.text("is_deleted = 0"),
    )
    op.create_table(
        "loom_run_interrupt",
        sa.Column("id", sa.String(length=36), nullable=False, comment="中断请求 ID"),
        sa.Column("tenant_id", sa.Integer(), server_default="1", nullable=False, comment="所属租户 ID"),
        sa.Column("run_id", sa.String(length=36), nullable=False, comment="所属运行 ID"),
        sa.Column("owner_id", sa.Integer(), nullable=False, comment="中断所属用户 ID"),
        sa.Column("checkpoint_id", sa.String(length=128), nullable=False, comment="中断对应的检查点 ID"),
        sa.Column("ag_ui_run_id", sa.String(length=128), nullable=True, comment="中断恢复请求的新 AG-UI 协议运行 ID"),
        sa.Column("kind", sa.String(length=24), server_default="tool_approval", nullable=False, comment="中断类型"),
        sa.Column("payload", sa.JSON(), nullable=False, comment="按中断类型存储的结构化上下文载荷"),
        sa.Column("resolution", sa.JSON(), nullable=True, comment="用户提交的结构化处置结果"),
        sa.Column("state", sa.String(length=16), nullable=False, comment="中断状态：pending、resolved、cancelled 或 expired"),
        sa.Column("expires_at", app.models.base.ShanghaiDateTime(timezone=True), nullable=True, comment="中断到期时间，空值表示等待用户决定"),
        sa.Column("resume_at", app.models.base.ShanghaiDateTime(timezone=True), nullable=True, comment="定时唤醒中断的计划恢复时间；非定时中断为空"),
        sa.Column("correlation_key", sa.String(length=128), nullable=True, comment="外部事件中断的关联匹配键；非外部事件中断为空"),
        sa.Column("resolved_by", sa.Integer(), nullable=True, comment="作出处置决定的用户 ID"),
        sa.Column("resolved_at", app.models.base.ShanghaiDateTime(timezone=True), nullable=True, comment="中断处置时间"),
        sa.Column("create_time", app.models.base.ShanghaiDateTime(timezone=True), nullable=False, comment="创建时间"),
        sa.Column("update_time", app.models.base.ShanghaiDateTime(timezone=True), nullable=False, comment="更新时间"),
        sa.Column("is_deleted", sa.BigInteger(), nullable=True, comment="逻辑删除标识"),
        sa.Column("status", sa.BigInteger(), nullable=True, comment="状态(通用字段)"),
        sa.PrimaryKeyConstraint("id"),
        sa.UniqueConstraint("run_id", "checkpoint_id", name="uq_loom_run_interrupt_run_checkpoint"),
        comment="运行人工中断请求表",
    )
    op.create_index(op.f("ix_loom_run_interrupt_owner_id"), "loom_run_interrupt", ["owner_id"], unique=False)
    op.create_index(
        "ix_loom_run_interrupt_pending_corr",
        "loom_run_interrupt",
        ["tenant_id", "correlation_key"],
        unique=False,
        sqlite_where=sa.text("state = 'pending' AND correlation_key IS NOT NULL AND is_deleted = 0"),
        postgresql_where=sa.text("state = 'pending' AND correlation_key IS NOT NULL AND is_deleted = 0"),
    )
    op.create_index(
        "ix_loom_run_interrupt_pending_resume",
        "loom_run_interrupt",
        ["kind", "resume_at"],
        unique=False,
        sqlite_where=sa.text("state = 'pending' AND is_deleted = 0"),
        postgresql_where=sa.text("state = 'pending' AND is_deleted = 0"),
    )
    op.create_index(op.f("ix_loom_run_interrupt_run_id"), "loom_run_interrupt", ["run_id"], unique=False)
    op.create_index("ix_loom_run_interrupt_state_expires", "loom_run_interrupt", ["state", "expires_at"], unique=False)
    op.create_index("ix_loom_run_interrupt_state_kind_created", "loom_run_interrupt", ["state", "kind", "create_time"], unique=False)
    op.create_index(op.f("ix_loom_run_interrupt_tenant_id"), "loom_run_interrupt", ["tenant_id"], unique=False)
    op.create_table(
        "loom_run_mcp_tool",
        sa.Column("id", sa.Integer(), autoincrement=True, nullable=False, comment="主键 ID"),
        sa.Column("tenant_id", sa.Integer(), server_default="1", nullable=False, comment="所属租户 ID"),
        sa.Column("run_id", sa.String(length=36), nullable=False, comment="所属运行 ID"),
        sa.Column("connection_id", sa.Integer(), nullable=False, comment="来源 MCP 连接 ID"),
        sa.Column("connection_tool_id", sa.Integer(), nullable=True, comment="来源连接工具缓存记录 ID"),
        sa.Column("remote_name", sa.String(length=128), nullable=False, comment="远端 MCP 工具名称"),
        sa.Column("display_name", sa.String(length=128), nullable=False, comment="本轮对外展示的工具名称"),
        sa.Column("description", sa.String(length=1024), nullable=False, comment="本轮固定的工具描述快照"),
        sa.Column("input_schema_hash", sa.String(length=64), nullable=False, comment="本轮固定的入参 JSON Schema SHA-256 哈希引用"),
        sa.Column("output_schema", sa.JSON(), nullable=True, comment="本轮固定的出参 JSON Schema 快照"),
        sa.Column("annotations", sa.JSON(), nullable=False, comment="本轮固定的工具标注快照"),
        sa.Column("effect", sa.String(length=16), nullable=False, comment="本轮固定的工具副作用分类"),
        sa.Column("requires_approval", sa.Boolean(), nullable=False, comment="调用前是否强制要求审批"),
        sa.Column("approval_policy", sa.JSON(), nullable=True, comment="本轮计算后的有效审批策略快照"),
        sa.Column("create_time", app.models.base.ShanghaiDateTime(timezone=True), nullable=False, comment="创建时间"),
        sa.Column("update_time", app.models.base.ShanghaiDateTime(timezone=True), nullable=False, comment="更新时间"),
        sa.Column("is_deleted", sa.BigInteger(), nullable=True, comment="逻辑删除标识"),
        sa.Column("status", sa.BigInteger(), nullable=True, comment="状态(通用字段)"),
        sa.PrimaryKeyConstraint("id"),
        sa.UniqueConstraint("run_id", "connection_id", "remote_name", name="uq_loom_run_mcp_tool_name"),
        comment="单次运行获准使用的 MCP 工具快照",
    )
    op.create_index(op.f("ix_loom_run_mcp_tool_connection_id"), "loom_run_mcp_tool", ["connection_id"], unique=False)
    op.create_index(op.f("ix_loom_run_mcp_tool_input_schema_hash"), "loom_run_mcp_tool", ["input_schema_hash"], unique=False)
    op.create_index(op.f("ix_loom_run_mcp_tool_run_id"), "loom_run_mcp_tool", ["run_id"], unique=False)
    op.create_index(op.f("ix_loom_run_mcp_tool_tenant_id"), "loom_run_mcp_tool", ["tenant_id"], unique=False)
    op.create_table(
        "loom_run_skill",
        sa.Column("id", sa.Integer(), autoincrement=True, nullable=False, comment="主键 ID"),
        sa.Column("tenant_id", sa.Integer(), server_default="1", nullable=False, comment="所属租户 ID"),
        sa.Column("run_id", sa.String(length=36), nullable=False, comment="运行 ID"),
        sa.Column("skill_id", sa.Integer(), nullable=False, comment="Skill ID"),
        sa.Column("skill_version", sa.Integer(), nullable=False, comment="运行固定版本号"),
        sa.Column("activated", sa.Boolean(), nullable=False, comment="本轮是否已通过 load_skill 激活并允许沙箱只读水合"),
        sa.Column("create_time", app.models.base.ShanghaiDateTime(timezone=True), nullable=False, comment="创建时间"),
        sa.Column("update_time", app.models.base.ShanghaiDateTime(timezone=True), nullable=False, comment="更新时间"),
        sa.Column("is_deleted", sa.BigInteger(), nullable=True, comment="逻辑删除标识"),
        sa.Column("status", sa.BigInteger(), nullable=True, comment="状态(通用字段)"),
        sa.PrimaryKeyConstraint("id"),
        sa.UniqueConstraint("run_id", "skill_id", name="uq_loom_run_skill_pair"),
        comment="运行使用的 Skill 版本表",
    )
    op.create_index(op.f("ix_loom_run_skill_run_id"), "loom_run_skill", ["run_id"], unique=False)
    op.create_index(op.f("ix_loom_run_skill_tenant_id"), "loom_run_skill", ["tenant_id"], unique=False)
    op.create_table(
        "loom_run_step_snapshot",
        sa.Column("id", sa.String(length=64), nullable=False, comment="步骤快照 ID（即检查点 ID）"),
        sa.Column("tenant_id", sa.Integer(), server_default="1", nullable=False, comment="所属租户 ID"),
        sa.Column("thread_id", sa.String(length=128), nullable=False, comment="所属对话或运行线程 ID"),
        sa.Column("run_id", sa.String(length=64), nullable=False, comment="所属运行 ID"),
        sa.Column("owner_id", sa.Integer(), nullable=False, comment="快照所属用户 ID"),
        sa.Column("parent_checkpoint_id", sa.String(length=64), nullable=True, comment="前驱步骤快照 ID"),
        sa.Column("node_name", sa.String(length=32), nullable=False, comment="产出该快照的运行节点名"),
        sa.Column("step_index", sa.Integer(), server_default="0", nullable=False, comment="运行内单调步骤序号"),
        sa.Column("message_refs_json", sa.JSON(none_as_null=True), nullable=True, comment="分块消息历史引用序号列表"),
        sa.Column("state_json", sa.JSON(), nullable=False, comment="步骤运行状态快照（摘要、延迟工具、技能状态、任务清单与防死循环状态）"),
        sa.Column("pending_interrupt_json", sa.JSON(none_as_null=True), nullable=True, comment="待恢复中断结构化载荷（非空表示运行挂起于此检查点）"),
        sa.Column("metadata_json", sa.JSON(), nullable=True, comment="步骤快照扩展元信息"),
        sa.Column("create_time", app.models.base.ShanghaiDateTime(timezone=True), nullable=False, comment="创建时间"),
        sa.Column("update_time", app.models.base.ShanghaiDateTime(timezone=True), nullable=False, comment="更新时间"),
        sa.Column("is_deleted", sa.BigInteger(), nullable=True, comment="逻辑删除标识"),
        sa.Column("status", sa.BigInteger(), nullable=True, comment="状态(通用字段)"),
        sa.PrimaryKeyConstraint("id"),
        comment="智能体运行单库事务步骤快照表",
    )
    op.create_index(op.f("ix_loom_run_step_snapshot_owner_id"), "loom_run_step_snapshot", ["owner_id"], unique=False)
    op.create_index(op.f("ix_loom_run_step_snapshot_run_id"), "loom_run_step_snapshot", ["run_id"], unique=False)
    op.create_index("ix_loom_run_step_snapshot_run_step", "loom_run_step_snapshot", ["run_id", "step_index"], unique=False)
    op.create_index(op.f("ix_loom_run_step_snapshot_tenant_id"), "loom_run_step_snapshot", ["tenant_id"], unique=False)
    op.create_index("ix_loom_run_step_snapshot_thread_created_id", "loom_run_step_snapshot", ["thread_id", "create_time", "id"], unique=False)
    op.create_index(op.f("ix_loom_run_step_snapshot_thread_id"), "loom_run_step_snapshot", ["thread_id"], unique=False)
    op.create_table(
        "loom_run_tool_action",
        sa.Column("id", sa.String(length=36), nullable=False, comment="稳定业务操作记录 ID（幂等键）"),
        sa.Column("tenant_id", sa.Integer(), server_default="1", nullable=False, comment="所属租户 ID"),
        sa.Column("run_id", sa.String(length=36), nullable=False, comment="所属运行 ID"),
        sa.Column("committed_step_id", sa.String(length=64), nullable=False, comment="已提交计划步骤快照 ID"),
        sa.Column("step_seq", sa.Integer(), nullable=False, comment="计划步骤内动作序号（区分同参多次有意动作）"),
        sa.Column("tool_call_id", sa.String(length=128), nullable=False, comment="模型工具调用关联 ID"),
        sa.Column("event_id", sa.String(length=64), nullable=True, comment="关联运行事件 ID 或序号标识"),
        sa.Column("tool_name", sa.String(length=128), nullable=False, comment="规范化工具名称"),
        sa.Column("tool_version", sa.String(length=128), nullable=True, comment="工具绑定版本标识"),
        sa.Column("args_digest", sa.String(length=64), nullable=False, comment="规范化入参 SHA-256 摘要"),
        sa.Column("auth_ref", sa.String(length=128), nullable=True, comment="授权决策或人工审批证据引用标识"),
        sa.Column("effect", sa.String(length=16), nullable=False, comment="工具副作用类型：read / write"),
        sa.Column("recovery", sa.String(length=16), nullable=False, comment="工具恢复策略：safe / idempotent / compensated / manual"),
        sa.Column(
            "state",
            sa.String(length=24),
            server_default="prepared",
            nullable=False,
            comment="操作状态机：prepared / waiting_approval / authorized / rejected / dispatching / succeeded / failed / unknown",
        ),
        sa.Column(
            "failure_disposition",
            sa.String(length=32),
            nullable=True,
            comment="失败归因分类：not_sent（确认未发送）/ remote_persistent_failure（远端持久失败）/ uncertain（不确定）",
        ),
        sa.Column("dispatch_epoch", sa.Integer(), server_default="0", nullable=False, comment="取得本地派发权的执行世代号（与 AgentRun.lease_epoch 对齐）"),
        sa.Column("dispatch_worker_id", sa.String(length=36), nullable=True, comment="取得本地派发权的 Worker 实例 ID"),
        sa.Column("dispatch_attempt_token", sa.String(length=36), nullable=True, comment="取得本地派发权的执行租约令牌"),
        sa.Column("external_receipt", sa.JSON(none_as_null=True), nullable=True, comment="外部系统回执、幂等收据或迟到旧尝试提交的待核实证据"),
        sa.Column("result_ref", sa.JSON(none_as_null=True), nullable=True, comment="结果载荷或产物引用快照（供恢复重放按序补齐协议消息）"),
        sa.Column("dispatched_at", app.models.base.ShanghaiDateTime(timezone=True), nullable=True, comment="原子转入 dispatching 发起 I/O 前的时间"),
        sa.Column("finished_at", app.models.base.ShanghaiDateTime(timezone=True), nullable=True, comment="进入终态或完成人工对账的时间"),
        sa.Column("version", sa.Integer(), server_default="1", nullable=False, comment="并发 CAS 乐观锁版本号"),
        sa.Column("create_time", app.models.base.ShanghaiDateTime(timezone=True), nullable=False, comment="创建时间"),
        sa.Column("update_time", app.models.base.ShanghaiDateTime(timezone=True), nullable=False, comment="更新时间"),
        sa.Column("is_deleted", sa.BigInteger(), nullable=True, comment="逻辑删除标识"),
        sa.Column("status", sa.BigInteger(), nullable=True, comment="状态(通用字段)"),
        sa.PrimaryKeyConstraint("id"),
        sa.UniqueConstraint("tenant_id", "run_id", "committed_step_id", "step_seq", name="uq_loom_run_tool_action_step_seq"),
        comment="有副作用工具操作记录表",
    )
    op.create_index("ix_loom_run_tool_action_run_call", "loom_run_tool_action", ["run_id", "tool_call_id"], unique=False)
    op.create_index(op.f("ix_loom_run_tool_action_run_id"), "loom_run_tool_action", ["run_id"], unique=False)
    op.create_index("ix_loom_run_tool_action_run_step", "loom_run_tool_action", ["run_id", "committed_step_id", "step_seq"], unique=False)
    op.create_index(op.f("ix_loom_run_tool_action_tenant_id"), "loom_run_tool_action", ["tenant_id"], unique=False)
    op.create_index("ix_loom_run_tool_action_tenant_state", "loom_run_tool_action", ["tenant_id", "state", "update_time"], unique=False)
    op.create_table(
        "loom_run_worker_heartbeat",
        sa.Column("id", sa.String(length=36), nullable=False, comment="执行器启动实例 ID"),
        sa.Column("started_at", app.models.base.ShanghaiDateTime(timezone=True), nullable=False, comment="执行器启动时间"),
        sa.Column("last_seen_at", app.models.base.ShanghaiDateTime(timezone=True), nullable=False, comment="最近心跳时间"),
        sa.Column("stopped_at", app.models.base.ShanghaiDateTime(timezone=True), nullable=True, comment="正常退出时间"),
        sa.Column("hostname", sa.String(length=128), nullable=True, comment="执行器所在主机或容器名"),
        sa.Column("max_concurrency", sa.Integer(), server_default="1", nullable=False, comment="执行器运行并发上限"),
        sa.Column("active_runs", sa.Integer(), server_default="0", nullable=False, comment="当前正在执行的运行数"),
        sa.Column("draining", sa.Boolean(), server_default=sa.text("0"), nullable=False, comment="是否处于优雅排空停止接新状态"),
        sa.PrimaryKeyConstraint("id"),
        comment="运行执行器心跳表",
    )
    op.create_index(op.f("ix_loom_run_worker_heartbeat_last_seen_at"), "loom_run_worker_heartbeat", ["last_seen_at"], unique=False)
    op.create_index("ix_loom_worker_hb_stopped_last_seen", "loom_run_worker_heartbeat", ["stopped_at", "last_seen_at"], unique=False)
    op.create_table(
        "loom_sandbox_lease",
        sa.Column("id", sa.Integer(), autoincrement=True, nullable=False, comment="主键 ID"),
        sa.Column("tenant_id", sa.Integer(), server_default="1", nullable=False, comment="所属租户 ID"),
        sa.Column("scope_key", sa.String(length=128), nullable=False, comment="会话级沙箱作用域唯一键"),
        sa.Column("owner_id", sa.Integer(), nullable=False, comment="沙箱所有者用户 ID"),
        sa.Column("session_id", sa.String(length=36), nullable=True, comment="关联会话 ID"),
        sa.Column("provider", sa.String(length=24), nullable=False, comment="沙箱隔离后端驱动类型"),
        sa.Column("sandbox_id", sa.String(length=128), nullable=True, comment="远端或本地运行中沙箱实例 ID"),
        sa.Column("state", sa.String(length=24), nullable=False, comment="沙箱租约生命周期状态"),
        sa.Column("snapshot_storage_key", sa.String(length=128), nullable=True, comment="休眠工作区快照私有存储键"),
        sa.Column("snapshot_sha256", sa.String(length=64), nullable=True, comment="休眠快照文件 SHA-256 摘要"),
        sa.Column("snapshot_bytes", sa.Integer(), nullable=False, comment="休眠快照字节大小"),
        sa.Column("synced_inputs", sa.JSON(none_as_null=True), nullable=True, comment="已声明式同步至只读 /input 的文件清单"),
        sa.Column(
            "provisioned_contract_json",
            sa.JSON(none_as_null=True),
            nullable=True,
            comment="实例创建激活时固化的执行契约快照（CPU/内存/网络限制/只读隔离/运行主体）",
        ),
        sa.Column("last_active_at", app.models.base.ShanghaiDateTime(timezone=True), nullable=False, comment="沙箱最近活跃时间戳"),
        sa.Column("idle_expires_at", app.models.base.ShanghaiDateTime(timezone=True), nullable=True, comment="空闲休眠到期时间"),
        sa.Column("provisioning_token", sa.String(length=36), nullable=True, comment="Write-Ahead 沙箱创建预写账本幂等握手令牌"),
        sa.Column(
            "provisioning_started_at", app.models.base.ShanghaiDateTime(timezone=True), nullable=True, comment="沙箱进入 provisioning 预创建状态的时间戳"
        ),
        sa.Column(
            "workspace_version", sa.Integer(), server_default="0", nullable=False, comment="工作区已提交单调版本号（用于跨进程提交检查与跨节点恢复校验）"
        ),
        sa.Column("workspace_node_id", sa.String(length=128), nullable=True, comment="本地持久化工作区卷所在宿主节点亲和标识"),
        sa.Column("workspace_manifest_sha256", sa.String(length=64), nullable=True, comment="工作区最近一次已提交内容清单 SHA-256 摘要"),
        sa.Column(
            "provisioning_generation",
            sa.Integer(),
            server_default="0",
            nullable=False,
            comment="沙箱创建单调代次号（每次预创建原子递增，激活后持久保留以区分同租约行不同代次实例）",
        ),
        sa.Column("resource_marker", sa.String(length=64), nullable=True, comment="绑定远端计算实例与当前代次的不可逆 SHA-256 归属摘要标记"),
        sa.Column("reclaim_token", sa.String(length=36), nullable=True, comment="对账 GC 条件回收权互斥令牌"),
        sa.Column("reclaim_started_at", app.models.base.ShanghaiDateTime(timezone=True), nullable=True, comment="对账 GC 取得条件回收权的时间戳"),
        sa.Column("create_time", app.models.base.ShanghaiDateTime(timezone=True), nullable=False, comment="创建时间"),
        sa.Column("update_time", app.models.base.ShanghaiDateTime(timezone=True), nullable=False, comment="更新时间"),
        sa.Column("is_deleted", sa.BigInteger(), nullable=True, comment="逻辑删除标识"),
        sa.Column("status", sa.BigInteger(), nullable=True, comment="状态(通用字段)"),
        sa.PrimaryKeyConstraint("id"),
        sa.UniqueConstraint("scope_key"),
        comment="会话级有状态沙箱租约与休眠快照",
    )
    op.create_index(op.f("ix_loom_sandbox_lease_idle_expires_at"), "loom_sandbox_lease", ["idle_expires_at"], unique=False)
    op.create_index(op.f("ix_loom_sandbox_lease_owner_id"), "loom_sandbox_lease", ["owner_id"], unique=False)
    op.create_index(op.f("ix_loom_sandbox_lease_session_id"), "loom_sandbox_lease", ["session_id"], unique=False)
    op.create_index(op.f("ix_loom_sandbox_lease_state"), "loom_sandbox_lease", ["state"], unique=False)
    op.create_index("ix_loom_sandbox_lease_state_idle", "loom_sandbox_lease", ["state", "idle_expires_at"], unique=False)
    op.create_index(op.f("ix_loom_sandbox_lease_tenant_id"), "loom_sandbox_lease", ["tenant_id"], unique=False)
    op.create_table(
        "loom_session_inbox_event",
        sa.Column("id", sa.String(length=36), nullable=False, comment="收件箱事件 ID"),
        sa.Column("tenant_id", sa.Integer(), server_default="1", nullable=False, comment="所属租户 ID"),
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
        sa.Column(
            "state",
            sa.String(length=16),
            server_default="pending",
            nullable=False,
            comment="收件箱事件状态：pending / claimed / dispatched / consumed / dead_letter / expired",
        ),
        sa.Column("due_at", app.models.base.ShanghaiDateTime(timezone=True), nullable=False, comment="最早可唤醒或消费时间"),
        sa.Column("lease_token", sa.String(length=36), nullable=True, comment="当前认领该事件的 Worker 租约令牌"),
        sa.Column("lease_expires_at", app.models.base.ShanghaiDateTime(timezone=True), nullable=True, comment="事件认领租约过期时间"),
        sa.Column("consumed_by_run_id", sa.String(length=36), nullable=True, comment="已投递绑定或最终消费该事件的主运行 ID"),
        sa.Column("delivery_attempts", sa.Integer(), server_default="0", nullable=False, comment="累计唤醒或运行内投递尝试次数"),
        sa.Column("overflow_artifact_id", sa.String(length=36), nullable=True, comment="超大单条事件完整原始载荷无损转存的只读产物 ID"),
        sa.Column("last_error", sa.String(length=512), nullable=True, comment="最近一次投递或模型请求装配失败的脱敏错误原因"),
        sa.Column(
            "cancel_epoch", sa.Integer(), server_default="0", nullable=False, comment="收件箱事件继承的作用域取消世代号（严格按世代判定是否被会话取消墓碑拦截）"
        ),
        sa.Column("create_time", app.models.base.ShanghaiDateTime(timezone=True), nullable=False, comment="创建时间"),
        sa.Column("update_time", app.models.base.ShanghaiDateTime(timezone=True), nullable=False, comment="更新时间"),
        sa.Column("is_deleted", sa.BigInteger(), nullable=True, comment="逻辑删除标识"),
        sa.Column("status", sa.BigInteger(), nullable=True, comment="状态(通用字段)"),
        sa.PrimaryKeyConstraint("id"),
        comment="会话响应式事件收件箱表",
    )
    op.create_index(op.f("ix_loom_session_inbox_event_consumed_by_run_id"), "loom_session_inbox_event", ["consumed_by_run_id"], unique=False)
    op.create_index(op.f("ix_loom_session_inbox_event_owner_id"), "loom_session_inbox_event", ["owner_id"], unique=False)
    op.create_index(op.f("ix_loom_session_inbox_event_session_id"), "loom_session_inbox_event", ["session_id"], unique=False)
    op.create_index(op.f("ix_loom_session_inbox_event_source_run_id"), "loom_session_inbox_event", ["source_run_id"], unique=False)
    op.create_index(op.f("ix_loom_session_inbox_event_space_id"), "loom_session_inbox_event", ["space_id"], unique=False)
    op.create_index(op.f("ix_loom_session_inbox_event_tenant_id"), "loom_session_inbox_event", ["tenant_id"], unique=False)
    op.create_index(op.f("ix_loom_session_inbox_event_thread_id"), "loom_session_inbox_event", ["thread_id"], unique=False)
    op.create_index(
        "ix_loom_session_inbox_pending_due",
        "loom_session_inbox_event",
        ["state", "due_at", "thread_id"],
        unique=False,
        sqlite_where=sa.text("state IN ('pending', 'claimed', 'dispatched') AND is_deleted = 0"),
        postgresql_where=sa.text("state IN ('pending', 'claimed', 'dispatched') AND is_deleted = 0"),
    )
    op.create_index(
        "uq_loom_session_inbox_source",
        "loom_session_inbox_event",
        ["tenant_id", "session_id", "source_kind", "source_run_id"],
        unique=True,
        sqlite_where=sa.text("source_run_id IS NOT NULL AND is_deleted = 0"),
        postgresql_where=sa.text("source_run_id IS NOT NULL AND is_deleted = 0"),
    )
    op.create_table(
        "loom_skill",
        sa.Column("id", sa.Integer(), autoincrement=True, nullable=False, comment="主键 ID"),
        sa.Column("tenant_id", sa.Integer(), nullable=True, comment="所属租户 ID；空值表示平台级统发共享 Skill"),
        sa.Column("owner_id", sa.Integer(), nullable=False, comment="创建用户 ID"),
        sa.Column("name", sa.String(length=64), nullable=False, comment="Skill 唯一名称"),
        sa.Column("description", sa.String(length=1024), nullable=False, comment="Skill 简介"),
        sa.Column("category", sa.String(length=64), nullable=True, comment="分组名称"),
        sa.Column("enabled", sa.Boolean(), nullable=False, comment="是否启用"),
        sa.Column("current_version", sa.Integer(), nullable=False, comment="当前生效版本号"),
        sa.Column("published_version", sa.Integer(), nullable=True, comment="当前已发布核准的不可变 SkillVersion 版本号"),
        sa.Column("version", sa.Integer(), server_default="1", nullable=False, comment="并发乐观锁版本号"),
        sa.Column("create_time", app.models.base.ShanghaiDateTime(timezone=True), nullable=False, comment="创建时间"),
        sa.Column("update_time", app.models.base.ShanghaiDateTime(timezone=True), nullable=False, comment="更新时间"),
        sa.Column("is_deleted", sa.BigInteger(), nullable=True, comment="逻辑删除标识"),
        sa.Column("status", sa.BigInteger(), nullable=True, comment="状态(通用字段)"),
        sa.PrimaryKeyConstraint("id"),
        comment="用户 Skill 表",
    )
    op.create_index(op.f("ix_loom_skill_owner_id"), "loom_skill", ["owner_id"], unique=False)
    op.create_index(op.f("ix_loom_skill_tenant_id"), "loom_skill", ["tenant_id"], unique=False)
    op.create_index(
        "uq_loom_skill_platform_owner_name",
        "loom_skill",
        ["owner_id", "name"],
        unique=True,
        sqlite_where=sa.text("tenant_id IS NULL AND is_deleted = 0"),
        postgresql_where=sa.text("tenant_id IS NULL AND is_deleted = 0"),
    )
    op.create_index(
        "uq_loom_skill_tenant_owner_name",
        "loom_skill",
        ["tenant_id", "owner_id", "name"],
        unique=True,
        sqlite_where=sa.text("tenant_id IS NOT NULL AND is_deleted = 0"),
        postgresql_where=sa.text("tenant_id IS NOT NULL AND is_deleted = 0"),
    )
    op.create_table(
        "loom_skill_version",
        sa.Column("id", sa.Integer(), autoincrement=True, nullable=False, comment="主键 ID"),
        sa.Column("tenant_id", sa.Integer(), nullable=True, comment="所属租户 ID；空值表示平台级统发共享 Skill 版本"),
        sa.Column("skill_id", sa.Integer(), nullable=False, comment="Skill ID"),
        sa.Column("version", sa.Integer(), nullable=False, comment="不可变版本号"),
        sa.Column("description", sa.String(length=1024), nullable=False, comment="该版本 SKILL.md 简介"),
        sa.Column("content_hash", sa.String(length=64), nullable=False, comment="规范化文件包内容 SHA-256"),
        sa.Column("package_artifact_id", sa.String(length=36), nullable=False, comment="规范化不可变 ZIP 资源 ID"),
        sa.Column("manifest", sa.JSON(), nullable=False, comment="包内文件元数据清单"),
        sa.Column("allowed_tools", sa.JSON(), nullable=False, comment="SKILL.md 声明的允许工具列表"),
        sa.Column("has_scripts", sa.Boolean(), nullable=False, comment="包内 scripts/ 是否存在可执行脚本"),
        sa.Column("frontmatter_meta", sa.JSON(), nullable=False, comment="SKILL.md 扩展 frontmatter 元数据"),
        sa.Column("file_count", sa.Integer(), nullable=False, comment="包内文件总数"),
        sa.Column("total_bytes", sa.Integer(), nullable=False, comment="包内解压总字节数"),
        sa.Column("create_time", app.models.base.ShanghaiDateTime(timezone=True), nullable=False, comment="创建时间"),
        sa.Column("update_time", app.models.base.ShanghaiDateTime(timezone=True), nullable=False, comment="更新时间"),
        sa.Column("is_deleted", sa.BigInteger(), nullable=True, comment="逻辑删除标识"),
        sa.Column("status", sa.BigInteger(), nullable=True, comment="状态(通用字段)"),
        sa.PrimaryKeyConstraint("id"),
        sa.UniqueConstraint("skill_id", "version", name="uq_loom_skill_version_number"),
        comment="Skill 不可变包版本表",
    )
    op.create_index(op.f("ix_loom_skill_version_package_artifact_id"), "loom_skill_version", ["package_artifact_id"], unique=False)
    op.create_index(op.f("ix_loom_skill_version_skill_id"), "loom_skill_version", ["skill_id"], unique=False)
    op.create_index(op.f("ix_loom_skill_version_tenant_id"), "loom_skill_version", ["tenant_id"], unique=False)
    op.create_table(
        "loom_tenant",
        sa.Column("id", sa.Integer(), autoincrement=True, nullable=False, comment="主键 ID"),
        sa.Column("slug", sa.String(length=64), nullable=False, comment="租户唯一标识（Slug）"),
        sa.Column("name", sa.String(length=128), nullable=False, comment="租户名称"),
        sa.Column("kind", sa.String(length=16), server_default="enterprise", nullable=False, comment="租户类型：enterprise 企业租户，personal 个人租户"),
        sa.Column(
            "org_sync_mode",
            sa.String(length=24),
            server_default="local",
            nullable=False,
            comment="组织架构同步模式：local 本地维护，external_readonly 外部只读同步",
        ),
        sa.Column("idp_config", sa.JSON(), nullable=False, comment="身份提供商（IdP）公开配置"),
        sa.Column("encrypted_idp_credentials", sa.Text(), nullable=True, comment="加密存储的身份提供商凭据"),
        sa.Column("quota_policy", sa.JSON(), nullable=False, comment="租户配额策略配置"),
        sa.Column("governance_policy", sa.JSON(), nullable=False, comment="租户治理与安全策略配置"),
        sa.Column("version", sa.Integer(), server_default="1", nullable=False, comment="并发乐观锁版本号"),
        sa.Column("create_time", app.models.base.ShanghaiDateTime(timezone=True), nullable=False, comment="创建时间"),
        sa.Column("update_time", app.models.base.ShanghaiDateTime(timezone=True), nullable=False, comment="更新时间"),
        sa.Column("is_deleted", sa.BigInteger(), nullable=True, comment="逻辑删除标识"),
        sa.Column("status", sa.BigInteger(), nullable=True, comment="状态(通用字段)"),
        sa.PrimaryKeyConstraint("id"),
        comment="租户表",
    )
    op.create_index(
        "uq_loom_tenant_slug_active", "loom_tenant", ["slug"], unique=True, sqlite_where=sa.text("is_deleted = 0"), postgresql_where=sa.text("is_deleted = 0")
    )
    op.create_table(
        "loom_tenant_member",
        sa.Column("id", sa.Integer(), autoincrement=True, nullable=False, comment="主键 ID"),
        sa.Column("tenant_id", sa.Integer(), server_default="1", nullable=False, comment="所属租户 ID"),
        sa.Column("user_id", sa.Integer(), nullable=False, comment="成员用户 ID"),
        sa.Column("employee_no", sa.String(length=64), nullable=True, comment="租户内工号或人员编号"),
        sa.Column("member_status", sa.String(length=16), server_default="active", nullable=False, comment="租户成员状态：active 正常，suspended 已停用"),
        sa.Column("joined_at", app.models.base.ShanghaiDateTime(timezone=True), nullable=False, comment="加入租户时间"),
        sa.Column("version", sa.Integer(), server_default="1", nullable=False, comment="并发乐观锁版本号"),
        sa.Column("create_time", app.models.base.ShanghaiDateTime(timezone=True), nullable=False, comment="创建时间"),
        sa.Column("update_time", app.models.base.ShanghaiDateTime(timezone=True), nullable=False, comment="更新时间"),
        sa.Column("is_deleted", sa.BigInteger(), nullable=True, comment="逻辑删除标识"),
        sa.Column("status", sa.BigInteger(), nullable=True, comment="状态(通用字段)"),
        sa.PrimaryKeyConstraint("id"),
        comment="租户成员关系表",
    )
    op.create_index(op.f("ix_loom_tenant_member_tenant_id"), "loom_tenant_member", ["tenant_id"], unique=False)
    op.create_index(op.f("ix_loom_tenant_member_user_id"), "loom_tenant_member", ["user_id"], unique=False)
    op.create_index(
        "uq_loom_tenant_member_tenant_emp_active",
        "loom_tenant_member",
        ["tenant_id", "employee_no"],
        unique=True,
        sqlite_where=sa.text("employee_no IS NOT NULL AND is_deleted = 0"),
        postgresql_where=sa.text("employee_no IS NOT NULL AND is_deleted = 0"),
    )
    op.create_index(
        "uq_loom_tenant_member_tenant_user_active",
        "loom_tenant_member",
        ["tenant_id", "user_id"],
        unique=True,
        sqlite_where=sa.text("is_deleted = 0"),
        postgresql_where=sa.text("is_deleted = 0"),
    )
    op.create_table(
        "loom_thread_message_chunk",
        sa.Column("id", sa.Integer(), autoincrement=True, nullable=False, comment="主键 ID"),
        sa.Column("tenant_id", sa.Integer(), server_default="1", nullable=False, comment="所属租户 ID"),
        sa.Column("thread_id", sa.String(length=128), nullable=False, comment="所属对话或运行线程 ID"),
        sa.Column("chunk_seq", sa.Integer(), nullable=False, comment="线程内单调递增消息分块序号"),
        sa.Column("run_id", sa.String(length=64), nullable=True, comment="写入该消息分块的运行 ID"),
        sa.Column("message_json", sa.Text(), nullable=False, comment="序列化后的单条或批次 Pydantic AI 消息 JSON"),
        sa.Column("byte_size", sa.Integer(), server_default="0", nullable=False, comment="消息分块 UTF-8 字节大小"),
        sa.Column("content_sha256", sa.String(length=64), nullable=True, comment="消息分块内容 SHA-256 摘要"),
        sa.Column("create_time", app.models.base.ShanghaiDateTime(timezone=True), nullable=False, comment="创建时间"),
        sa.Column("update_time", app.models.base.ShanghaiDateTime(timezone=True), nullable=False, comment="更新时间"),
        sa.Column("is_deleted", sa.BigInteger(), nullable=True, comment="逻辑删除标识"),
        sa.Column("status", sa.BigInteger(), nullable=True, comment="状态(通用字段)"),
        sa.PrimaryKeyConstraint("id"),
        sa.UniqueConstraint("tenant_id", "thread_id", "chunk_seq", name="uq_loom_thread_message_chunk_seq"),
        comment="线程消息历史追加分块表",
    )
    op.create_index(op.f("ix_loom_thread_message_chunk_run_id"), "loom_thread_message_chunk", ["run_id"], unique=False)
    op.create_index(op.f("ix_loom_thread_message_chunk_tenant_id"), "loom_thread_message_chunk", ["tenant_id"], unique=False)
    op.create_index("ix_loom_thread_message_chunk_thread_seq", "loom_thread_message_chunk", ["thread_id", "chunk_seq"], unique=False)

    if bind.dialect.name == "postgresql":
        _create_pg_extension_indexes(bind)
        for table_name in _PG_STRICT_RLS_TABLES:
            _apply_pg_strict_rls(table_name)
        for table_name in _PG_DUAL_RLS_TABLES:
            _apply_pg_dual_rls(table_name)


def downgrade() -> None:
    bind = op.get_bind()
    if bind.dialect.name == "postgresql":
        _drop_pg_rls_and_indexes()

    op.drop_index("ix_loom_thread_message_chunk_thread_seq", table_name="loom_thread_message_chunk")
    op.drop_index(op.f("ix_loom_thread_message_chunk_tenant_id"), table_name="loom_thread_message_chunk")
    op.drop_index(op.f("ix_loom_thread_message_chunk_run_id"), table_name="loom_thread_message_chunk")
    op.drop_table("loom_thread_message_chunk")
    op.drop_index(
        "uq_loom_tenant_member_tenant_user_active",
        table_name="loom_tenant_member",
        sqlite_where=sa.text("is_deleted = 0"),
        postgresql_where=sa.text("is_deleted = 0"),
    )
    op.drop_index(
        "uq_loom_tenant_member_tenant_emp_active",
        table_name="loom_tenant_member",
        sqlite_where=sa.text("employee_no IS NOT NULL AND is_deleted = 0"),
        postgresql_where=sa.text("employee_no IS NOT NULL AND is_deleted = 0"),
    )
    op.drop_index(op.f("ix_loom_tenant_member_user_id"), table_name="loom_tenant_member")
    op.drop_index(op.f("ix_loom_tenant_member_tenant_id"), table_name="loom_tenant_member")
    op.drop_table("loom_tenant_member")
    op.drop_index("uq_loom_tenant_slug_active", table_name="loom_tenant", sqlite_where=sa.text("is_deleted = 0"), postgresql_where=sa.text("is_deleted = 0"))
    op.drop_table("loom_tenant")
    op.drop_index(op.f("ix_loom_skill_version_tenant_id"), table_name="loom_skill_version")
    op.drop_index(op.f("ix_loom_skill_version_skill_id"), table_name="loom_skill_version")
    op.drop_index(op.f("ix_loom_skill_version_package_artifact_id"), table_name="loom_skill_version")
    op.drop_table("loom_skill_version")
    op.drop_index(
        "uq_loom_skill_tenant_owner_name",
        table_name="loom_skill",
        sqlite_where=sa.text("tenant_id IS NOT NULL AND is_deleted = 0"),
        postgresql_where=sa.text("tenant_id IS NOT NULL AND is_deleted = 0"),
    )
    op.drop_index(
        "uq_loom_skill_platform_owner_name",
        table_name="loom_skill",
        sqlite_where=sa.text("tenant_id IS NULL AND is_deleted = 0"),
        postgresql_where=sa.text("tenant_id IS NULL AND is_deleted = 0"),
    )
    op.drop_index(op.f("ix_loom_skill_tenant_id"), table_name="loom_skill")
    op.drop_index(op.f("ix_loom_skill_owner_id"), table_name="loom_skill")
    op.drop_table("loom_skill")
    op.drop_index(
        "uq_loom_session_inbox_source",
        table_name="loom_session_inbox_event",
        sqlite_where=sa.text("source_run_id IS NOT NULL AND is_deleted = 0"),
        postgresql_where=sa.text("source_run_id IS NOT NULL AND is_deleted = 0"),
    )
    op.drop_index(
        "ix_loom_session_inbox_pending_due",
        table_name="loom_session_inbox_event",
        sqlite_where=sa.text("state IN ('pending', 'claimed', 'dispatched') AND is_deleted = 0"),
        postgresql_where=sa.text("state IN ('pending', 'claimed', 'dispatched') AND is_deleted = 0"),
    )
    op.drop_index(op.f("ix_loom_session_inbox_event_thread_id"), table_name="loom_session_inbox_event")
    op.drop_index(op.f("ix_loom_session_inbox_event_tenant_id"), table_name="loom_session_inbox_event")
    op.drop_index(op.f("ix_loom_session_inbox_event_space_id"), table_name="loom_session_inbox_event")
    op.drop_index(op.f("ix_loom_session_inbox_event_source_run_id"), table_name="loom_session_inbox_event")
    op.drop_index(op.f("ix_loom_session_inbox_event_session_id"), table_name="loom_session_inbox_event")
    op.drop_index(op.f("ix_loom_session_inbox_event_owner_id"), table_name="loom_session_inbox_event")
    op.drop_index(op.f("ix_loom_session_inbox_event_consumed_by_run_id"), table_name="loom_session_inbox_event")
    op.drop_table("loom_session_inbox_event")
    op.drop_index(op.f("ix_loom_sandbox_lease_tenant_id"), table_name="loom_sandbox_lease")
    op.drop_index("ix_loom_sandbox_lease_state_idle", table_name="loom_sandbox_lease")
    op.drop_index(op.f("ix_loom_sandbox_lease_state"), table_name="loom_sandbox_lease")
    op.drop_index(op.f("ix_loom_sandbox_lease_session_id"), table_name="loom_sandbox_lease")
    op.drop_index(op.f("ix_loom_sandbox_lease_owner_id"), table_name="loom_sandbox_lease")
    op.drop_index(op.f("ix_loom_sandbox_lease_idle_expires_at"), table_name="loom_sandbox_lease")
    op.drop_table("loom_sandbox_lease")
    op.drop_index("ix_loom_worker_hb_stopped_last_seen", table_name="loom_run_worker_heartbeat")
    op.drop_index(op.f("ix_loom_run_worker_heartbeat_last_seen_at"), table_name="loom_run_worker_heartbeat")
    op.drop_table("loom_run_worker_heartbeat")
    op.drop_index("ix_loom_run_tool_action_tenant_state", table_name="loom_run_tool_action")
    op.drop_index(op.f("ix_loom_run_tool_action_tenant_id"), table_name="loom_run_tool_action")
    op.drop_index("ix_loom_run_tool_action_run_step", table_name="loom_run_tool_action")
    op.drop_index(op.f("ix_loom_run_tool_action_run_id"), table_name="loom_run_tool_action")
    op.drop_index("ix_loom_run_tool_action_run_call", table_name="loom_run_tool_action")
    op.drop_table("loom_run_tool_action")
    op.drop_index(op.f("ix_loom_run_step_snapshot_thread_id"), table_name="loom_run_step_snapshot")
    op.drop_index("ix_loom_run_step_snapshot_thread_created_id", table_name="loom_run_step_snapshot")
    op.drop_index(op.f("ix_loom_run_step_snapshot_tenant_id"), table_name="loom_run_step_snapshot")
    op.drop_index("ix_loom_run_step_snapshot_run_step", table_name="loom_run_step_snapshot")
    op.drop_index(op.f("ix_loom_run_step_snapshot_run_id"), table_name="loom_run_step_snapshot")
    op.drop_index(op.f("ix_loom_run_step_snapshot_owner_id"), table_name="loom_run_step_snapshot")
    op.drop_table("loom_run_step_snapshot")
    op.drop_index(op.f("ix_loom_run_skill_tenant_id"), table_name="loom_run_skill")
    op.drop_index(op.f("ix_loom_run_skill_run_id"), table_name="loom_run_skill")
    op.drop_table("loom_run_skill")
    op.drop_index(op.f("ix_loom_run_mcp_tool_tenant_id"), table_name="loom_run_mcp_tool")
    op.drop_index(op.f("ix_loom_run_mcp_tool_run_id"), table_name="loom_run_mcp_tool")
    op.drop_index(op.f("ix_loom_run_mcp_tool_input_schema_hash"), table_name="loom_run_mcp_tool")
    op.drop_index(op.f("ix_loom_run_mcp_tool_connection_id"), table_name="loom_run_mcp_tool")
    op.drop_table("loom_run_mcp_tool")
    op.drop_index(op.f("ix_loom_run_interrupt_tenant_id"), table_name="loom_run_interrupt")
    op.drop_index("ix_loom_run_interrupt_state_kind_created", table_name="loom_run_interrupt")
    op.drop_index("ix_loom_run_interrupt_state_expires", table_name="loom_run_interrupt")
    op.drop_index(op.f("ix_loom_run_interrupt_run_id"), table_name="loom_run_interrupt")
    op.drop_index(
        "ix_loom_run_interrupt_pending_resume",
        table_name="loom_run_interrupt",
        sqlite_where=sa.text("state = 'pending' AND is_deleted = 0"),
        postgresql_where=sa.text("state = 'pending' AND is_deleted = 0"),
    )
    op.drop_index(
        "ix_loom_run_interrupt_pending_corr",
        table_name="loom_run_interrupt",
        sqlite_where=sa.text("state = 'pending' AND correlation_key IS NOT NULL AND is_deleted = 0"),
        postgresql_where=sa.text("state = 'pending' AND correlation_key IS NOT NULL AND is_deleted = 0"),
    )
    op.drop_index(op.f("ix_loom_run_interrupt_owner_id"), table_name="loom_run_interrupt")
    op.drop_table("loom_run_interrupt")
    op.drop_index(
        "uq_loom_role_binding_tuple_active", table_name="loom_role_binding", sqlite_where=sa.text("is_deleted = 0"), postgresql_where=sa.text("is_deleted = 0")
    )
    op.drop_index(op.f("ix_loom_role_binding_tenant_id"), table_name="loom_role_binding")
    op.drop_index(op.f("ix_loom_role_binding_subject_id"), table_name="loom_role_binding")
    op.drop_index(op.f("ix_loom_role_binding_role_id"), table_name="loom_role_binding")
    op.drop_table("loom_role_binding")
    op.drop_index(
        "uq_loom_role_tenant_code_active",
        table_name="loom_role",
        sqlite_where=sa.text("tenant_id IS NOT NULL AND is_deleted = 0"),
        postgresql_where=sa.text("tenant_id IS NOT NULL AND is_deleted = 0"),
    )
    op.drop_index(
        "uq_loom_role_builtin_code_active",
        table_name="loom_role",
        sqlite_where=sa.text("tenant_id IS NULL AND is_deleted = 0"),
        postgresql_where=sa.text("tenant_id IS NULL AND is_deleted = 0"),
    )
    op.drop_index(op.f("ix_loom_role_tenant_id"), table_name="loom_role")
    op.drop_table("loom_role")
    op.drop_index(
        "uq_loom_resource_grant_tenant_active",
        table_name="loom_resource_grant",
        sqlite_where=sa.text("tenant_id IS NOT NULL AND is_deleted = 0"),
        postgresql_where=sa.text("tenant_id IS NOT NULL AND is_deleted = 0"),
    )
    op.drop_index(
        "uq_loom_resource_grant_platform_active",
        table_name="loom_resource_grant",
        sqlite_where=sa.text("tenant_id IS NULL AND is_deleted = 0"),
        postgresql_where=sa.text("tenant_id IS NULL AND is_deleted = 0"),
    )
    op.drop_index(op.f("ix_loom_resource_grant_tenant_id"), table_name="loom_resource_grant")
    op.drop_index(op.f("ix_loom_resource_grant_source_ticket_id"), table_name="loom_resource_grant")
    op.drop_index("ix_loom_resource_grant_resource", table_name="loom_resource_grant")
    op.drop_index("ix_loom_resource_grant_principal_lookup", table_name="loom_resource_grant")
    op.drop_table("loom_resource_grant")
    op.drop_index(
        "uq_loom_provider_connection_tenant_name_key",
        table_name="loom_provider_connection",
        sqlite_where=sa.text("tenant_id IS NOT NULL AND is_deleted = 0"),
        postgresql_where=sa.text("tenant_id IS NOT NULL AND is_deleted = 0"),
    )
    op.drop_index(
        "uq_loom_provider_connection_platform_name_key",
        table_name="loom_provider_connection",
        sqlite_where=sa.text("tenant_id IS NULL AND is_deleted = 0"),
        postgresql_where=sa.text("tenant_id IS NULL AND is_deleted = 0"),
    )
    op.drop_index(op.f("ix_loom_provider_connection_tenant_id"), table_name="loom_provider_connection")
    op.drop_table("loom_provider_connection")
    op.drop_index(
        "uq_loom_project_file_project_artifact",
        table_name="loom_project_file",
        sqlite_where=sa.text("removed_at IS NULL AND is_deleted = 0"),
        postgresql_where=sa.text("removed_at IS NULL AND is_deleted = 0"),
    )
    op.drop_index(op.f("ix_loom_project_file_tenant_id"), table_name="loom_project_file")
    op.drop_index(op.f("ix_loom_project_file_run_id"), table_name="loom_project_file")
    op.drop_index(op.f("ix_loom_project_file_project_id"), table_name="loom_project_file")
    op.drop_index("ix_loom_project_file_project_active", table_name="loom_project_file")
    op.drop_index("ix_loom_project_file_proj_name_ver", table_name="loom_project_file")
    op.drop_index("ix_loom_project_file_proj_latest", table_name="loom_project_file")
    op.drop_index(op.f("ix_loom_project_file_owner_id"), table_name="loom_project_file")
    op.drop_index(op.f("ix_loom_project_file_artifact_id"), table_name="loom_project_file")
    op.drop_table("loom_project_file")
    op.drop_index(op.f("ix_loom_project_tenant_id"), table_name="loom_project")
    op.drop_index("ix_loom_project_owner_sidebar", table_name="loom_project")
    op.drop_index(op.f("ix_loom_project_owner_id"), table_name="loom_project")
    op.drop_index(op.f("ix_loom_project_default_agent_id"), table_name="loom_project")
    op.drop_table("loom_project")
    op.drop_index(
        "uq_loom_org_unit_tenant_ext_active",
        table_name="loom_org_unit",
        sqlite_where=sa.text("external_id IS NOT NULL AND is_deleted = 0"),
        postgresql_where=sa.text("external_id IS NOT NULL AND is_deleted = 0"),
    )
    op.drop_index(
        "uq_loom_org_unit_tenant_code_active", table_name="loom_org_unit", sqlite_where=sa.text("is_deleted = 0"), postgresql_where=sa.text("is_deleted = 0")
    )
    op.drop_index("ix_loom_org_unit_tenant_path", table_name="loom_org_unit", postgresql_ops={"path": "varchar_pattern_ops"})
    op.drop_index(op.f("ix_loom_org_unit_tenant_id"), table_name="loom_org_unit")
    op.drop_index(op.f("ix_loom_org_unit_parent_id"), table_name="loom_org_unit")
    op.drop_table("loom_org_unit")
    op.drop_index(op.f("ix_loom_model_default_slot_model_id"), table_name="loom_model_default_slot")
    op.drop_table("loom_model_default_slot")
    op.drop_index(op.f("ix_loom_model_catalog_tenant_id"), table_name="loom_model_catalog")
    op.drop_index(op.f("ix_loom_model_catalog_provider_id"), table_name="loom_model_catalog")
    op.drop_index(op.f("ix_loom_model_catalog_model_kind"), table_name="loom_model_catalog")
    op.drop_table("loom_model_catalog")
    op.drop_index(
        "uq_loom_memory_scope_subject_agent",
        table_name="loom_memory_scope",
        sqlite_where=sa.text("agent_id IS NOT NULL"),
        postgresql_where=sa.text("agent_id IS NOT NULL"),
    )
    op.drop_index(
        "uq_loom_memory_scope_subject", table_name="loom_memory_scope", sqlite_where=sa.text("agent_id IS NULL"), postgresql_where=sa.text("agent_id IS NULL")
    )
    op.drop_index(op.f("ix_loom_memory_scope_tenant_id"), table_name="loom_memory_scope")
    op.drop_index(op.f("ix_loom_memory_scope_owner_user_id"), table_name="loom_memory_scope")
    op.drop_table("loom_memory_scope")
    op.drop_index("uq_loom_memory_job_dedupe", table_name="loom_memory_job")
    op.drop_index(op.f("ix_loom_memory_job_tenant_id"), table_name="loom_memory_job")
    op.drop_index(
        "ix_loom_memory_job_due",
        table_name="loom_memory_job",
        sqlite_where=sa.text("state IN ('pending', 'claimed')"),
        postgresql_where=sa.text("state IN ('pending', 'claimed')"),
    )
    op.drop_table("loom_memory_job")
    op.drop_index(
        "uq_loom_memory_item_operation",
        table_name="loom_memory_item",
        sqlite_where=sa.text("operation_key IS NOT NULL"),
        postgresql_where=sa.text("operation_key IS NOT NULL"),
    )
    op.drop_index(
        "uq_loom_memory_item_active_pref",
        table_name="loom_memory_item",
        sqlite_where=sa.text("state = 'active' AND pref_key IS NOT NULL"),
        postgresql_where=sa.text("state = 'active' AND pref_key IS NOT NULL"),
    )
    op.drop_index(op.f("ix_loom_memory_item_tenant_id"), table_name="loom_memory_item")
    op.drop_index("ix_loom_memory_item_target", table_name="loom_memory_item")
    op.drop_index("ix_loom_memory_item_scope_state", table_name="loom_memory_item")
    op.drop_table("loom_memory_item")
    op.drop_index(op.f("ix_loom_memory_evidence_tenant_id"), table_name="loom_memory_evidence")
    op.drop_index("ix_loom_memory_evidence_suppressed", table_name="loom_memory_evidence")
    op.drop_index("ix_loom_memory_evidence_source", table_name="loom_memory_evidence")
    op.drop_index("ix_loom_memory_evidence_item", table_name="loom_memory_evidence")
    op.drop_table("loom_memory_evidence")
    op.drop_index(
        "uq_loom_member_org_aff_single_primary",
        table_name="loom_member_org_affiliation",
        sqlite_where=sa.text("is_primary = 1 AND is_deleted = 0"),
        postgresql_where=sa.text("is_primary IS TRUE AND is_deleted = 0"),
    )
    op.drop_index(
        "uq_loom_member_org_aff_pair_active",
        table_name="loom_member_org_affiliation",
        sqlite_where=sa.text("is_deleted = 0"),
        postgresql_where=sa.text("is_deleted = 0"),
    )
    op.drop_index(op.f("ix_loom_member_org_affiliation_user_id"), table_name="loom_member_org_affiliation")
    op.drop_index(op.f("ix_loom_member_org_affiliation_tenant_id"), table_name="loom_member_org_affiliation")
    op.drop_index(op.f("ix_loom_member_org_affiliation_org_unit_id"), table_name="loom_member_org_affiliation")
    op.drop_table("loom_member_org_affiliation")
    op.drop_index(
        "uq_loom_mcp_user_credential_tenant_conn_user",
        table_name="loom_mcp_user_credential",
        sqlite_where=sa.text("is_deleted = 0"),
        postgresql_where=sa.text("is_deleted = 0"),
    )
    op.drop_index(op.f("ix_loom_mcp_user_credential_user_id"), table_name="loom_mcp_user_credential")
    op.drop_index(op.f("ix_loom_mcp_user_credential_tenant_id"), table_name="loom_mcp_user_credential")
    op.drop_index(op.f("ix_loom_mcp_user_credential_connection_id"), table_name="loom_mcp_user_credential")
    op.drop_table("loom_mcp_user_credential")
    op.drop_index(op.f("ix_loom_mcp_connection_tool_tenant_id"), table_name="loom_mcp_connection_tool")
    op.drop_index(op.f("ix_loom_mcp_connection_tool_input_schema_hash"), table_name="loom_mcp_connection_tool")
    op.drop_index(op.f("ix_loom_mcp_connection_tool_connection_id"), table_name="loom_mcp_connection_tool")
    op.drop_table("loom_mcp_connection_tool")
    op.drop_index(
        "uq_loom_mcp_connection_tenant_owner_name",
        table_name="loom_mcp_connection",
        sqlite_where=sa.text("tenant_id IS NOT NULL AND is_deleted = 0"),
        postgresql_where=sa.text("tenant_id IS NOT NULL AND is_deleted = 0"),
    )
    op.drop_index(
        "uq_loom_mcp_connection_platform_owner_name",
        table_name="loom_mcp_connection",
        sqlite_where=sa.text("tenant_id IS NULL AND is_deleted = 0"),
        postgresql_where=sa.text("tenant_id IS NULL AND is_deleted = 0"),
    )
    op.drop_index(op.f("ix_loom_mcp_connection_tenant_id"), table_name="loom_mcp_connection")
    op.drop_index(op.f("ix_loom_mcp_connection_owner_id"), table_name="loom_mcp_connection")
    op.drop_table("loom_mcp_connection")
    op.drop_index(
        "uq_loom_external_identity_tenant_sub_active",
        table_name="loom_external_identity",
        sqlite_where=sa.text("tenant_id IS NOT NULL AND is_deleted = 0"),
        postgresql_where=sa.text("tenant_id IS NOT NULL AND is_deleted = 0"),
    )
    op.drop_index(
        "uq_loom_external_identity_platform_sub_active",
        table_name="loom_external_identity",
        sqlite_where=sa.text("tenant_id IS NULL AND is_deleted = 0"),
        postgresql_where=sa.text("tenant_id IS NULL AND is_deleted = 0"),
    )
    op.drop_index(op.f("ix_loom_external_identity_user_id"), table_name="loom_external_identity")
    op.drop_index(op.f("ix_loom_external_identity_tenant_id"), table_name="loom_external_identity")
    op.drop_table("loom_external_identity")
    op.drop_index(op.f("ix_loom_distributed_lease_expires_at"), table_name="loom_distributed_lease")
    op.drop_table("loom_distributed_lease")
    op.drop_index(
        "uq_loom_collab_space_single_active_owner",
        table_name="loom_collab_space_member",
        sqlite_where=sa.text("role = 'owner' AND removed_at IS NULL AND is_deleted = 0"),
        postgresql_where=sa.text("role = 'owner' AND removed_at IS NULL AND is_deleted = 0"),
    )
    op.drop_index(op.f("ix_loom_collab_space_member_user_id"), table_name="loom_collab_space_member")
    op.drop_index("ix_loom_collab_space_member_user_active", table_name="loom_collab_space_member")
    op.drop_index(op.f("ix_loom_collab_space_member_tenant_id"), table_name="loom_collab_space_member")
    op.drop_index(op.f("ix_loom_collab_space_member_space_id"), table_name="loom_collab_space_member")
    op.drop_table("loom_collab_space_member")
    op.drop_index(op.f("ix_loom_collab_space_agent_tenant_id"), table_name="loom_collab_space_agent")
    op.drop_index(op.f("ix_loom_collab_space_agent_space_id"), table_name="loom_collab_space_agent")
    op.drop_index(op.f("ix_loom_collab_space_agent_agent_id"), table_name="loom_collab_space_agent")
    op.drop_table("loom_collab_space_agent")
    op.drop_index(op.f("ix_loom_collab_space_tenant_id"), table_name="loom_collab_space")
    op.drop_index(op.f("ix_loom_collab_space_owner_id"), table_name="loom_collab_space")
    op.drop_index("ix_loom_collab_space_owner_archived", table_name="loom_collab_space")
    op.drop_table("loom_collab_space")
    op.drop_index(
        "uq_loom_collab_message_idem",
        table_name="loom_collab_message",
        sqlite_where=sa.text("idempotency_key IS NOT NULL AND is_deleted = 0"),
        postgresql_where=sa.text("idempotency_key IS NOT NULL AND is_deleted = 0"),
    )
    op.drop_index(op.f("ix_loom_collab_message_thread_id"), table_name="loom_collab_message")
    op.drop_index(op.f("ix_loom_collab_message_tenant_id"), table_name="loom_collab_message")
    op.drop_index("ix_loom_collab_message_space_seq", table_name="loom_collab_message")
    op.drop_index(op.f("ix_loom_collab_message_space_id"), table_name="loom_collab_message")
    op.drop_index(op.f("ix_loom_collab_message_session_id"), table_name="loom_collab_message")
    op.drop_index(op.f("ix_loom_collab_message_run_id"), table_name="loom_collab_message")
    op.drop_index(
        "ix_loom_collab_message_routing_due",
        table_name="loom_collab_message",
        sqlite_where=sa.text("routing_state IN ('pending', 'claimed') AND is_deleted = 0"),
        postgresql_where=sa.text("routing_state IN ('pending', 'claimed') AND is_deleted = 0"),
    )
    op.drop_index(op.f("ix_loom_collab_message_automation_id"), table_name="loom_collab_message")
    op.drop_table("loom_collab_message")
    op.drop_index(op.f("ix_loom_collab_file_tenant_id"), table_name="loom_collab_file")
    op.drop_index("ix_loom_collab_file_space_name_ver", table_name="loom_collab_file")
    op.drop_index("ix_loom_collab_file_space_latest", table_name="loom_collab_file")
    op.drop_index(op.f("ix_loom_collab_file_space_id"), table_name="loom_collab_file")
    op.drop_index(op.f("ix_loom_collab_file_run_id"), table_name="loom_collab_file")
    op.drop_index(op.f("ix_loom_collab_file_artifact_id"), table_name="loom_collab_file")
    op.drop_table("loom_collab_file")
    op.drop_index(op.f("ix_loom_automation_dispatch_tenant_id"), table_name="loom_automation_dispatch")
    op.drop_index(op.f("ix_loom_automation_dispatch_session_id"), table_name="loom_automation_dispatch")
    op.drop_index(op.f("ix_loom_automation_dispatch_run_id"), table_name="loom_automation_dispatch")
    op.drop_index("ix_loom_automation_dispatch_owner_inbox", table_name="loom_automation_dispatch")
    op.drop_index("ix_loom_automation_dispatch_auto_time", table_name="loom_automation_dispatch")
    op.drop_table("loom_automation_dispatch")
    op.drop_index(op.f("ix_loom_automation_tenant_id"), table_name="loom_automation")
    op.drop_index(op.f("ix_loom_automation_space_id"), table_name="loom_automation")
    op.drop_index(op.f("ix_loom_automation_project_id"), table_name="loom_automation")
    op.drop_index("ix_loom_automation_owner_project_list", table_name="loom_automation")
    op.drop_index("ix_loom_automation_owner_list", table_name="loom_automation")
    op.drop_index(op.f("ix_loom_automation_next_run_at"), table_name="loom_automation")
    op.drop_index("ix_loom_automation_due_scan", table_name="loom_automation")
    op.drop_index(op.f("ix_loom_automation_agent_id"), table_name="loom_automation")
    op.drop_table("loom_automation")
    op.drop_index(op.f("ix_loom_auth_session_admin_id"), table_name="loom_auth_session")
    op.drop_index(op.f("ix_loom_auth_session_active_tenant_id"), table_name="loom_auth_session")
    op.drop_table("loom_auth_session")
    op.drop_table("loom_auth_attempt")
    op.drop_index(op.f("ix_loom_audit_event_tenant_id"), table_name="loom_audit_event")
    op.drop_index(op.f("ix_loom_audit_event_actor_id"), table_name="loom_audit_event")
    op.drop_table("loom_audit_event")
    op.drop_index(op.f("ix_loom_artifact_tenant_id"), table_name="loom_artifact")
    op.drop_index("ix_loom_artifact_state_expires", table_name="loom_artifact")
    op.drop_index(op.f("ix_loom_artifact_run_id"), table_name="loom_artifact")
    op.drop_index("ix_loom_artifact_owner_sha256", table_name="loom_artifact")
    op.drop_index("ix_loom_artifact_owner_quota", table_name="loom_artifact")
    op.drop_index(op.f("ix_loom_artifact_owner_id"), table_name="loom_artifact")
    op.drop_index("ix_loom_artifact_owner_filename", table_name="loom_artifact")
    op.drop_table("loom_artifact")
    op.drop_index(op.f("ix_loom_approval_ticket_tenant_id"), table_name="loom_approval_ticket")
    op.drop_index(op.f("ix_loom_approval_ticket_requester_user_id"), table_name="loom_approval_ticket")
    op.drop_index("ix_loom_approval_ticket_pending_org", table_name="loom_approval_ticket")
    op.drop_table("loom_approval_ticket")
    op.drop_index(op.f("ix_loom_agent_skill_tenant_id"), table_name="loom_agent_skill")
    op.drop_index(op.f("ix_loom_agent_skill_agent_id"), table_name="loom_agent_skill")
    op.drop_table("loom_agent_skill")
    op.drop_index(op.f("ix_loom_agent_session_tenant_id"), table_name="loom_agent_session")
    op.drop_index(op.f("ix_loom_agent_session_space_id"), table_name="loom_agent_session")
    op.drop_index("ix_loom_agent_session_space_active", table_name="loom_agent_session")
    op.drop_index(op.f("ix_loom_agent_session_source_session_id"), table_name="loom_agent_session")
    op.drop_index(op.f("ix_loom_agent_session_project_id"), table_name="loom_agent_session")
    op.drop_index("ix_loom_agent_session_owner_project_list", table_name="loom_agent_session")
    op.drop_index("ix_loom_agent_session_owner_list", table_name="loom_agent_session")
    op.drop_index(op.f("ix_loom_agent_session_owner_id"), table_name="loom_agent_session")
    op.drop_index(op.f("ix_loom_agent_session_automation_id"), table_name="loom_agent_session")
    op.drop_index(op.f("ix_loom_agent_session_agent_id"), table_name="loom_agent_session")
    op.drop_table("loom_agent_session")
    op.drop_index(op.f("ix_loom_agent_run_message_tenant_id"), table_name="loom_agent_run_message")
    op.drop_index(op.f("ix_loom_agent_run_message_run_id"), table_name="loom_agent_run_message")
    op.drop_index(op.f("ix_loom_agent_run_message_owner_id"), table_name="loom_agent_run_message")
    op.drop_table("loom_agent_run_message")
    op.drop_index("ix_run_event_run_type_state_seq", table_name="loom_agent_run_event")
    op.drop_index("ix_run_event_run_call_type_seq", table_name="loom_agent_run_event")
    op.drop_index("ix_run_event_run_ag_ui_seq", table_name="loom_agent_run_event")
    op.drop_index(op.f("ix_loom_agent_run_event_tenant_id"), table_name="loom_agent_run_event")
    op.drop_index(op.f("ix_loom_agent_run_event_run_id"), table_name="loom_agent_run_event")
    op.drop_table("loom_agent_run_event")
    op.drop_index(op.f("ix_loom_agent_run_worker_id"), table_name="loom_agent_run")
    op.drop_index(op.f("ix_loom_agent_run_triggered_by_user_id"), table_name="loom_agent_run")
    op.drop_index(op.f("ix_loom_agent_run_trace_id"), table_name="loom_agent_run")
    op.drop_index(op.f("ix_loom_agent_run_thread_id"), table_name="loom_agent_run")
    op.drop_index(op.f("ix_loom_agent_run_tenant_id"), table_name="loom_agent_run")
    op.drop_index("ix_loom_agent_run_state_worker_id", table_name="loom_agent_run")
    op.drop_index("ix_loom_agent_run_state_queue_expires", table_name="loom_agent_run")
    op.drop_index("ix_loom_agent_run_state_lease_expires", table_name="loom_agent_run")
    op.drop_index("ix_loom_agent_run_state_created_id", table_name="loom_agent_run")
    op.drop_index("ix_loom_agent_run_space_state_created", table_name="loom_agent_run")
    op.drop_index(op.f("ix_loom_agent_run_space_id"), table_name="loom_agent_run")
    op.drop_index("ix_loom_agent_run_session_thread_created", table_name="loom_agent_run")
    op.drop_index("ix_loom_agent_run_session_parent_created", table_name="loom_agent_run")
    op.drop_index(op.f("ix_loom_agent_run_session_id"), table_name="loom_agent_run")
    op.drop_index(op.f("ix_loom_agent_run_queue_expires_at"), table_name="loom_agent_run")
    op.drop_index(op.f("ix_loom_agent_run_project_id"), table_name="loom_agent_run")
    op.drop_index("ix_loom_agent_run_parent_state", table_name="loom_agent_run")
    op.drop_index(op.f("ix_loom_agent_run_parent_run_id"), table_name="loom_agent_run")
    op.drop_index(op.f("ix_loom_agent_run_owner_id"), table_name="loom_agent_run")
    op.drop_index(op.f("ix_loom_agent_run_org_unit_id"), table_name="loom_agent_run")
    op.drop_index(op.f("ix_loom_agent_run_handoff_from_run_id"), table_name="loom_agent_run")
    op.drop_index(op.f("ix_loom_agent_run_delivery_target_session_id"), table_name="loom_agent_run")
    op.drop_index("ix_loom_agent_run_created_id", table_name="loom_agent_run")
    op.drop_index(op.f("ix_loom_agent_run_automation_id"), table_name="loom_agent_run")
    op.drop_index(
        "ix_loom_agent_run_active_queue",
        table_name="loom_agent_run",
        sqlite_where=sa.text("state IN ('queued', 'running', 'interrupted', 'cancel_requested') AND is_deleted = 0"),
        postgresql_where=sa.text("state IN ('queued', 'running', 'interrupted', 'cancel_requested') AND is_deleted = 0"),
    )
    op.drop_table("loom_agent_run")
    op.drop_index(op.f("ix_loom_agent_message_attachment_tenant_id"), table_name="loom_agent_message_attachment")
    op.drop_index(op.f("ix_loom_agent_message_attachment_message_id"), table_name="loom_agent_message_attachment")
    op.drop_index("ix_loom_agent_message_attachment_artifact_id", table_name="loom_agent_message_attachment")
    op.drop_table("loom_agent_message_attachment")
    op.drop_index(op.f("ix_loom_agent_mcp_connection_tenant_id"), table_name="loom_agent_mcp_connection")
    op.drop_index(op.f("ix_loom_agent_mcp_connection_connection_id"), table_name="loom_agent_mcp_connection")
    op.drop_index(op.f("ix_loom_agent_mcp_connection_agent_id"), table_name="loom_agent_mcp_connection")
    op.drop_table("loom_agent_mcp_connection")
    op.drop_index(
        "uq_loom_agent_config_system_default",
        table_name="loom_agent_config",
        sqlite_where=sa.text("tenant_id IS NOT NULL AND is_system_default = 1 AND is_deleted = 0"),
        postgresql_where=sa.text("tenant_id IS NOT NULL AND is_system_default IS TRUE AND is_deleted = 0"),
    )
    op.drop_index(
        "uq_loom_agent_config_space_assistant",
        table_name="loom_agent_config",
        sqlite_where=sa.text("space_id IS NOT NULL AND is_deleted = 0"),
        postgresql_where=sa.text("space_id IS NOT NULL AND is_deleted = 0"),
    )
    op.drop_index(op.f("ix_loom_agent_config_tenant_id"), table_name="loom_agent_config")
    op.drop_index(op.f("ix_loom_agent_config_space_id"), table_name="loom_agent_config")
    op.drop_index(op.f("ix_loom_agent_config_owner_id"), table_name="loom_agent_config")
    op.drop_index(op.f("ix_loom_agent_config_is_system_default"), table_name="loom_agent_config")
    op.drop_index(op.f("ix_loom_agent_config_category"), table_name="loom_agent_config")
    op.drop_table("loom_agent_config")
    op.drop_index("uq_loom_admin_username", table_name="loom_admin")
    op.drop_index("uq_loom_admin_mail", table_name="loom_admin")
    op.drop_table("loom_admin")
