# -*- coding: utf-8 -*-
"""删除脚本工具表、智能体不可变修订/评测队列表，以及 max_model_calls/max_tool_calls/max_total_tokens 硬上限列。

Revision ID: 132
Revises: 131
Create Date: 2026-12-12 19:05:00
"""

from alembic import op
import sqlalchemy as sa

from app.models.base import ShanghaiDateTime

revision = "132"
down_revision = "131"
branch_labels = None
depends_on = None

_DROPPED_TABLES = (
    "yp_run_tool",
    "yp_agent_tool",
    "yp_user_tool_version",
    "yp_user_tool",
    "yp_prompt_evaluation",
    "yp_agent_revision",
)
_CAP_COLUMNS = ("max_model_calls", "max_tool_calls", "max_total_tokens")


def _table_names(inspector) -> set[str]:
    return set(inspector.get_table_names())


def _table_columns(inspector, table_name: str) -> set[str]:
    return {col["name"] for col in inspector.get_columns(table_name)}


def _table_indexes(inspector, table_name: str) -> set[str]:
    return {idx["name"] for idx in inspector.get_indexes(table_name) if idx.get("name")}


def _audit_columns() -> list[sa.Column]:
    return [
        sa.Column("create_time", sa.DateTime(timezone=True), nullable=False, comment="创建时间"),
        sa.Column("update_time", sa.DateTime(timezone=True), nullable=False, comment="更新时间"),
        sa.Column("create_timestamp", sa.BigInteger(), nullable=False, comment="创建时间戳"),
        sa.Column("update_timestamp", sa.BigInteger(), nullable=False, comment="更新时间戳"),
        sa.Column("is_deleted", sa.BigInteger(), nullable=True, server_default="0", comment="逻辑删除标识"),
        sa.Column("status", sa.BigInteger(), nullable=True, server_default="1", comment="状态(通用字段)"),
    ]


def upgrade() -> None:
    bind = op.get_bind()
    inspector = sa.inspect(bind)
    tables = _table_names(inspector)

    for table_name in _DROPPED_TABLES:
        if table_name in tables:
            op.drop_table(table_name)

    for table_name in ("yp_agent_config", "yp_agent_run"):
        if table_name not in tables:
            continue
        cols = _table_columns(inspector, table_name)
        to_drop = [col for col in _CAP_COLUMNS if col in cols]
        if to_drop:
            with op.batch_alter_table(table_name) as batch:
                for col in to_drop:
                    batch.drop_column(col)


def downgrade() -> None:
    bind = op.get_bind()
    inspector = sa.inspect(bind)
    tables = _table_names(inspector)

    if "yp_agent_config" in tables:
        cols = _table_columns(inspector, "yp_agent_config")
        with op.batch_alter_table("yp_agent_config") as batch:
            if "max_model_calls" not in cols:
                batch.add_column(sa.Column("max_model_calls", sa.Integer(), nullable=True, comment="每轮模型调用次数上限"))
            if "max_tool_calls" not in cols:
                batch.add_column(sa.Column("max_tool_calls", sa.Integer(), nullable=True, comment="每轮工具调用次数上限"))
            if "max_total_tokens" not in cols:
                batch.add_column(sa.Column("max_total_tokens", sa.Integer(), nullable=True, comment="每轮上游报告的总 Token 上限"))

    if "yp_agent_run" in tables:
        cols = _table_columns(inspector, "yp_agent_run")
        with op.batch_alter_table("yp_agent_run") as batch:
            if "max_model_calls" not in cols:
                batch.add_column(sa.Column("max_model_calls", sa.Integer(), nullable=True, comment="本次运行允许的模型调用次数上限"))
            if "max_tool_calls" not in cols:
                batch.add_column(sa.Column("max_tool_calls", sa.Integer(), nullable=True, comment="本次运行允许的工具调用次数上限"))
            if "max_total_tokens" not in cols:
                batch.add_column(sa.Column("max_total_tokens", sa.Integer(), nullable=True, comment="本次运行允许的上游总 Token 上限"))

    if "yp_agent_revision" not in tables:
        op.create_table(
            "yp_agent_revision",
            sa.Column("agent_id", sa.Integer(), primary_key=True, autoincrement=False, comment="智能体 ID"),
            sa.Column("revision", sa.Integer(), primary_key=True, autoincrement=False, comment="单调递增不可变修订号"),
            sa.Column("spec", sa.JSON(), nullable=False, comment="冻结的完整不可变 AgentSpec 快照"),
            sa.Column("spec_hash", sa.String(64), nullable=False, comment="规范化 AgentSpec 的 SHA-256 指纹"),
            sa.Column("prompt_content", sa.Text(), nullable=False, comment="该修订版本的系统指令原文"),
            sa.Column("prompt_digest", sa.String(64), nullable=False, comment="系统指令原文 SHA-256 指纹"),
            sa.Column("change_note", sa.String(512), nullable=True, comment="本次发布或回滚说明"),
            sa.Column("editor_id", sa.Integer(), nullable=True, comment="发布人用户 ID，迁移基线为空"),
            sa.Column("published_at", ShanghaiDateTime(), nullable=False, comment="版本发布时间"),
            comment="智能体全配置不可变修订版本快照表",
        )

    if "yp_prompt_evaluation" not in tables:
        op.create_table(
            "yp_prompt_evaluation",
            sa.Column("id", sa.String(36), primary_key=True, comment="评测任务与报告 ID"),
            sa.Column("agent_id", sa.Integer(), nullable=False, comment="智能体 ID"),
            sa.Column("owner_id", sa.Integer(), nullable=False, server_default="0", comment="发起评测的用户 ID"),
            sa.Column("state", sa.String(24), nullable=False, server_default="completed", comment="评测任务状态"),
            sa.Column("source_revision", sa.Integer(), nullable=True, comment="基准对比修订号"),
            sa.Column("target_revision", sa.Integer(), nullable=True, comment="目标对比修订号"),
            sa.Column("idempotency_key", sa.String(128), nullable=True, comment="评测提交幂等键"),
            sa.Column("error_message", sa.String(512), nullable=True, comment="任务失败时的脱敏错误说明"),
            sa.Column("report", sa.JSON(), nullable=False, comment="版本、模型参数、固定样本与逐项结果"),
            sa.Column("revision", sa.Integer(), nullable=False, comment="人工复核乐观锁版本号"),
            sa.Column("lease_owner", sa.String(64), nullable=True, comment="当前领取该评测任务的执行器标识"),
            sa.Column("lease_expires_at", ShanghaiDateTime(), nullable=True, comment="执行器租约到期时间"),
            sa.Column("started_at", ShanghaiDateTime(), nullable=True, comment="任务开始执行时间"),
            sa.Column("finished_at", ShanghaiDateTime(), nullable=True, comment="任务结束时间"),
            sa.Column("saved_at", ShanghaiDateTime(), nullable=False, comment="报告创建或保存时间"),
            comment="智能体异步对比评测任务与报告表",
        )
        op.create_index("ix_yp_prompt_evaluation_agent_id", "yp_prompt_evaluation", ["agent_id"])
        op.create_index("ix_yp_prompt_evaluation_owner_id", "yp_prompt_evaluation", ["owner_id"])
        op.create_index("ix_yp_prompt_evaluation_state", "yp_prompt_evaluation", ["state"])
        op.create_index("ix_yp_prompt_eval_state_saved_id", "yp_prompt_evaluation", ["state", "saved_at", "id"])
        op.create_index("ix_yp_prompt_eval_state_lease_expires", "yp_prompt_evaluation", ["state", "lease_expires_at"])
        op.create_index(
            "uq_yp_prompt_evaluation_agent_idempotency",
            "yp_prompt_evaluation",
            ["agent_id", "idempotency_key"],
            unique=True,
            sqlite_where=sa.text("idempotency_key IS NOT NULL"),
            postgresql_where=sa.text("idempotency_key IS NOT NULL"),
        )

    if "yp_user_tool" not in tables:
        op.create_table(
            "yp_user_tool",
            sa.Column("id", sa.Integer(), primary_key=True, comment="主键 ID"),
            sa.Column("owner_id", sa.Integer(), nullable=False, comment="工具所有者用户 ID"),
            sa.Column("name", sa.String(64), nullable=False, comment="工具内部稳定名称"),
            sa.Column("display_name", sa.String(128), nullable=True, comment="工具展示名称"),
            sa.Column("description", sa.String(1024), nullable=False, comment="工具功能说明"),
            sa.Column("kind", sa.String(16), nullable=False, comment="工具类别"),
            sa.Column("visibility", sa.String(16), nullable=False, comment="工具可见性范围"),
            sa.Column("enabled", sa.Boolean(), nullable=False, comment="是否启用该工具"),
            sa.Column("current_version", sa.Integer(), nullable=False, comment="当前最新版本号"),
            *_audit_columns(),
            sa.UniqueConstraint("owner_id", "name", name="uq_yp_user_tool_owner_name"),
            sa.UniqueConstraint("owner_id", "display_name", name="uq_yp_user_tool_owner_display_name"),
            comment="用户创建的脚本 Tool",
        )
        op.create_index("ix_yp_user_tool_owner_id", "yp_user_tool", ["owner_id"])

    if "yp_user_tool_version" not in tables:
        op.create_table(
            "yp_user_tool_version",
            sa.Column("id", sa.Integer(), primary_key=True, comment="主键 ID"),
            sa.Column("tool_id", sa.Integer(), nullable=False, comment="所属工具 ID"),
            sa.Column("version", sa.Integer(), nullable=False, comment="不可变版本序号"),
            sa.Column("content_hash", sa.String(64), nullable=False, comment="代码与定义内容 SHA-256 摘要"),
            sa.Column("input_schema", sa.JSON(), nullable=False, comment="固定版本的入参 JSON Schema"),
            sa.Column("effect", sa.String(16), nullable=False, comment="工具读写副作用分类"),
            sa.Column("recovery_policy", sa.String(24), nullable=False, comment="失败或中断时的恢复策略"),
            sa.Column("requires_approval", sa.Boolean(), nullable=False, comment="调用前是否需要人工审批"),
            sa.Column("verified", sa.Boolean(), nullable=False, comment="该版本是否已通过试运行验证"),
            sa.Column("requirements", sa.JSON(), nullable=False, comment="声明的第三方依赖列表"),
            sa.Column("environment_state", sa.String(24), nullable=False, comment="依赖环境准备状态"),
            sa.Column("environment_image", sa.String(128), nullable=True, comment="环境绑定的基础镜像标识"),
            sa.Column("environment_lock", sa.JSON(), nullable=True, comment="锁定解析后的依赖包清单"),
            sa.Column("environment_error_code", sa.String(48), nullable=True, comment="环境准备失败原因码"),
            sa.Column("environment_error_detail", sa.String(256), nullable=True, comment="脱敏的环境准备错误摘要"),
            sa.Column("script_language", sa.String(16), nullable=True, comment="脚本语言类型"),
            sa.Column("source_code", sa.Text(), nullable=True, comment="固定版本的脚本源码"),
            *_audit_columns(),
            sa.UniqueConstraint("tool_id", "version", name="uq_yp_user_tool_version_number"),
            comment="用户脚本 Tool 不可变版本",
        )
        op.create_index("ix_yp_user_tool_version_tool_id", "yp_user_tool_version", ["tool_id"])

    if "yp_agent_tool" not in tables:
        op.create_table(
            "yp_agent_tool",
            sa.Column("id", sa.Integer(), primary_key=True, comment="主键 ID"),
            sa.Column("agent_id", sa.Integer(), nullable=False, comment="智能体 ID"),
            sa.Column("tool_id", sa.Integer(), nullable=False, comment="关联的脚本工具 ID"),
            sa.Column("tool_version", sa.Integer(), nullable=False, comment="固定绑定的工具版本号"),
            *_audit_columns(),
            sa.UniqueConstraint("agent_id", "tool_id", name="uq_yp_agent_tool_pair"),
            comment="智能体关联的脚本 Tool 版本",
        )
        op.create_index("ix_yp_agent_tool_agent_id", "yp_agent_tool", ["agent_id"])

    if "yp_run_tool" not in tables:
        op.create_table(
            "yp_run_tool",
            sa.Column("id", sa.Integer(), primary_key=True, comment="主键 ID"),
            sa.Column("run_id", sa.String(36), nullable=False, comment="所属运行 ID"),
            sa.Column("tool_id", sa.Integer(), nullable=False, comment="脚本工具 ID"),
            sa.Column("tool_version", sa.Integer(), nullable=False, comment="本轮固定的工具版本号"),
            sa.Column("content_hash", sa.String(64), nullable=False, comment="本轮固定的版本内容摘要"),
            sa.Column("requires_approval", sa.Boolean(), nullable=True, comment="本轮是否需要人工审批"),
            sa.Column("approval_policy", sa.JSON(), nullable=True, comment="本轮有效的审批策略快照"),
            *_audit_columns(),
            sa.UniqueConstraint("run_id", "tool_id", name="uq_yp_run_tool_pair"),
            comment="运行可调用的脚本 Tool 版本快照",
        )
        op.create_index("ix_yp_run_tool_run_id", "yp_run_tool", ["run_id"])
