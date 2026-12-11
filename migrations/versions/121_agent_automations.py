# -*- coding: utf-8 -*-
"""新增 Agent 自动化规则表、触发记录表，并为会话与运行表增补自动化归属字段。

Revision ID: 121
Revises: 120
Create Date: 2026-12-11 21:30:00
"""

from alembic import op
import sqlalchemy as sa

revision = "121"
down_revision = "120"
branch_labels = None
depends_on = None


def _table_names(inspector) -> set[str]:
    return set(inspector.get_table_names())


def _table_columns(inspector, table_name: str) -> set[str]:
    return {col["name"] for col in inspector.get_columns(table_name)}


def _table_indexes(inspector, table_name: str) -> set[str]:
    return {idx["name"] for idx in inspector.get_indexes(table_name) if idx.get("name")}


def upgrade() -> None:
    bind = op.get_bind()
    inspector = sa.inspect(bind)
    tables = _table_names(inspector)

    if "yp_automation" not in tables:
        op.create_table(
            "yp_automation",
            sa.Column("id", sa.String(36), primary_key=True, comment="自动化规则 ID"),
            sa.Column("owner_id", sa.Integer(), nullable=False, comment="自动化所属用户 ID"),
            sa.Column("name", sa.String(128), nullable=False, comment="自动化名称"),
            sa.Column("description", sa.String(512), nullable=True, comment="自动化补充说明"),
            sa.Column("prompt", sa.Text(), nullable=False, comment="触发时下发给目标智能体的执行指令"),
            sa.Column("agent_id", sa.Integer(), nullable=True, comment="绑定目标智能体 ID；空值表示使用平台默认主控智能体"),
            sa.Column("model_id", sa.Integer(), nullable=True, comment="可选模型覆写 ID；空值继承目标智能体默认模型"),
            sa.Column("trigger_type", sa.String(24), nullable=False, comment="触发器插件类型：once / cron / interval / webhook"),
            sa.Column("trigger_config", sa.JSON(), nullable=False, comment="规范化后的触发器配置载荷"),
            sa.Column("timezone", sa.String(64), nullable=False, server_default="Asia/Shanghai", comment="调度计算使用的 IANA 时区名称"),
            sa.Column("session_mode", sa.String(16), nullable=False, server_default="fresh", comment="执行会话模式：fresh 每次新建隔离会话，reuse 复用自动化专属会话"),
            sa.Column("dedicated_session_id", sa.String(36), nullable=True, comment="reuse 模式下绑定的专属会话 ID"),
            sa.Column("source_session_id", sa.String(36), nullable=True, comment="在对话内创建时记录的来源会话 ID（仅用于溯源）"),
            sa.Column("approval_policy", sa.String(24), nullable=False, server_default="wait_approval", comment="无人值守写操作审批策略：wait_approval / deny_unapproved / auto_approve"),
            sa.Column("standing_grants", sa.JSON(), nullable=True, comment="自动化级常驻工具免审批授权集合（Standing Grants）"),
            sa.Column("standing_grants_version", sa.Integer(), nullable=False, server_default="1", comment="常驻工具授权策略并发版本号"),
            sa.Column("max_model_calls", sa.Integer(), nullable=True, comment="单次运行可选模型调用次数上限覆写"),
            sa.Column("max_tool_calls", sa.Integer(), nullable=True, comment="单次运行可选工具调用次数上限覆写"),
            sa.Column("max_total_tokens", sa.Integer(), nullable=True, comment="单次运行可选总 Token 上限覆写"),
            sa.Column("state", sa.String(24), nullable=False, server_default="active", comment="自动化生命周期状态：active / paused / completed"),
            sa.Column("pause_reason", sa.String(64), nullable=True, comment="暂停原因：manual / consecutive_failures / agent_deleted / owner_inactive"),
            sa.Column("consecutive_failures", sa.Integer(), nullable=False, server_default="0", comment="连续运行失败次数（用于自动熔断暂停）"),
            sa.Column("next_run_at", sa.DateTime(timezone=True), nullable=True, comment="下次计划触发时间（上海时间）"),
            sa.Column("last_triggered_at", sa.DateTime(timezone=True), nullable=True, comment="最近一次触发时间（上海时间）"),
            sa.Column("last_dispatch_status", sa.String(24), nullable=True, comment="最近一次触发记录的状态快照"),
            sa.Column("webhook_key", sa.String(64), nullable=True, comment="Inbound Webhook 不透明回调路径标识"),
            sa.Column("webhook_auth_mode", sa.String(24), nullable=True, comment="Inbound Webhook 鉴权模式：bearer_token / hmac_sha256"),
            sa.Column("webhook_secret_hash", sa.String(128), nullable=True, comment="Header Token 模式下的密钥 SHA-256 摘要"),
            sa.Column("webhook_secret_encrypted", sa.Text(), nullable=True, comment="HMAC-SHA256 模式下的 MultiFernet 加密签名密钥"),
            sa.Column("webhook_secret_hint", sa.String(16), nullable=True, comment="Webhook 密钥脱敏尾缀提示"),
            sa.Column("webhook_header_name", sa.String(64), nullable=True, comment="Header Token 模式可选自定义请求头名称"),
            sa.Column("version", sa.Integer(), nullable=False, server_default="1", comment="并发乐观锁版本号"),
            sa.Column("create_time", sa.DateTime(timezone=True), nullable=False, comment="创建时间"),
            sa.Column("update_time", sa.DateTime(timezone=True), nullable=False, comment="更新时间"),
            sa.Column("create_timestamp", sa.BigInteger(), nullable=False, comment="创建时间戳"),
            sa.Column("update_timestamp", sa.BigInteger(), nullable=False, comment="更新时间戳"),
            sa.Column("is_deleted", sa.BigInteger(), nullable=True, server_default="0", comment="逻辑删除标识"),
            sa.Column("status", sa.BigInteger(), nullable=True, server_default="1", comment="状态(通用字段)"),
            sa.UniqueConstraint("webhook_key", name="uq_yp_automation_webhook_key"),
            comment="用户持久化 Agent 自动化规则表",
        )
        op.create_index("ix_yp_automation_owner_id", "yp_automation", ["owner_id"])
        op.create_index("ix_yp_automation_agent_id", "yp_automation", ["agent_id"])
        op.create_index("ix_yp_automation_next_run_at", "yp_automation", ["next_run_at"])
        op.create_index("ix_yp_automation_owner_list", "yp_automation", ["owner_id", "is_deleted", "state", "update_time"])
        op.create_index("ix_yp_automation_due_scan", "yp_automation", ["state", "is_deleted", "next_run_at"])

    if "yp_automation_dispatch" not in tables:
        op.create_table(
            "yp_automation_dispatch",
            sa.Column("id", sa.String(36), primary_key=True, comment="触发记录 ID"),
            sa.Column("automation_id", sa.String(36), nullable=False, comment="所属自动化规则 ID"),
            sa.Column("owner_id", sa.Integer(), nullable=False, comment="触发记录所属用户 ID"),
            sa.Column("trigger_source", sa.String(24), nullable=False, comment="触发来源：schedule / manual / webhook"),
            sa.Column("slot_key", sa.String(128), nullable=False, comment="确定性幂等槽位键（防主备切换或重试重复派发）"),
            sa.Column("scheduled_at", sa.DateTime(timezone=True), nullable=True, comment="原计划触发时间（手动或 Webhook 触发可为空）"),
            sa.Column("triggered_at", sa.DateTime(timezone=True), nullable=False, comment="实际触发派发时间"),
            sa.Column("finished_at", sa.DateTime(timezone=True), nullable=True, comment="关联运行进入终态的时间"),
            sa.Column("dispatch_state", sa.String(24), nullable=False, server_default="dispatched", comment="派发记录状态：dispatched / running / waiting_approval / completed / failed / skipped / missed / cancelled"),
            sa.Column("reason_code", sa.String(64), nullable=True, comment="跳过、未命中或失败的机器可读原因码"),
            sa.Column("error_message", sa.String(512), nullable=True, comment="脱敏错误或跳过说明"),
            sa.Column("session_id", sa.String(36), nullable=True, comment="关联执行的会话 ID"),
            sa.Column("run_id", sa.String(36), nullable=True, comment="关联执行的标准 Run ID"),
            sa.Column("webhook_payload_excerpt", sa.Text(), nullable=True, comment="Inbound Webhook 脱敏隔离后的载荷文本快照"),
            sa.Column("result_summary", sa.String(1024), nullable=True, comment="助手最终输出摘要（用于站内收件箱快速预览）"),
            sa.Column("is_read", sa.Boolean(), nullable=False, server_default=sa.false(), comment="用户在自动化收件箱是否已读"),
            sa.Column("create_time", sa.DateTime(timezone=True), nullable=False, comment="创建时间"),
            sa.Column("update_time", sa.DateTime(timezone=True), nullable=False, comment="更新时间"),
            sa.Column("create_timestamp", sa.BigInteger(), nullable=False, comment="创建时间戳"),
            sa.Column("update_timestamp", sa.BigInteger(), nullable=False, comment="更新时间戳"),
            sa.Column("is_deleted", sa.BigInteger(), nullable=True, server_default="0", comment="逻辑删除标识"),
            sa.Column("status", sa.BigInteger(), nullable=True, server_default="1", comment="状态(通用字段)"),
            sa.UniqueConstraint("automation_id", "slot_key", name="uq_yp_automation_dispatch_slot"),
            comment="自动化单次触发与派发审计记录表",
        )
        op.create_index("ix_yp_automation_dispatch_automation_id", "yp_automation_dispatch", ["automation_id"])
        op.create_index("ix_yp_automation_dispatch_owner_id", "yp_automation_dispatch", ["owner_id"])
        op.create_index("ix_yp_automation_dispatch_session_id", "yp_automation_dispatch", ["session_id"])
        op.create_index("ix_yp_automation_dispatch_run_id", "yp_automation_dispatch", ["run_id"])
        op.create_index("ix_yp_automation_dispatch_owner_inbox", "yp_automation_dispatch", ["owner_id", "is_read", "dispatch_state", "triggered_at"])
        op.create_index("ix_yp_automation_dispatch_auto_time", "yp_automation_dispatch", ["automation_id", "triggered_at"])

    if "yp_agent_session" in tables:
        cols = _table_columns(inspector, "yp_agent_session")
        idxs = _table_indexes(inspector, "yp_agent_session")
        with op.batch_alter_table("yp_agent_session") as batch_op:
            if "automation_id" not in cols:
                batch_op.add_column(sa.Column("automation_id", sa.String(36), nullable=True, comment="创建该会话的自动化规则 ID；空值表示普通对话会话"))
            if "hidden_in_chat" not in cols:
                batch_op.add_column(sa.Column("hidden_in_chat", sa.Boolean(), nullable=False, server_default=sa.false(), comment="是否在普通 /chat 会话侧栏中默认隐藏（自动化产出会话人工追问后自动取消隐藏）"))
        if "ix_yp_agent_session_automation_id" not in idxs:
            op.create_index("ix_yp_agent_session_automation_id", "yp_agent_session", ["automation_id"])

    if "yp_agent_run" in tables:
        cols = _table_columns(inspector, "yp_agent_run")
        idxs = _table_indexes(inspector, "yp_agent_run")
        with op.batch_alter_table("yp_agent_run") as batch_op:
            if "automation_id" not in cols:
                batch_op.add_column(sa.Column("automation_id", sa.String(36), nullable=True, comment="触发本次运行的自动化规则 ID；空值表示交互式运行"))
            if "automation_approval_policy" not in cols:
                batch_op.add_column(sa.Column("automation_approval_policy", sa.String(24), nullable=True, comment="自动化运行提交时固定的审批策略快照（wait_approval / deny_unapproved / auto_approve）"))
        if "ix_yp_agent_run_automation_id" not in idxs:
            op.create_index("ix_yp_agent_run_automation_id", "yp_agent_run", ["automation_id"])


def downgrade() -> None:
    bind = op.get_bind()
    inspector = sa.inspect(bind)
    tables = _table_names(inspector)

    if "yp_agent_run" in tables:
        cols = _table_columns(inspector, "yp_agent_run")
        idxs = _table_indexes(inspector, "yp_agent_run")
        if "ix_yp_agent_run_automation_id" in idxs:
            op.drop_index("ix_yp_agent_run_automation_id", table_name="yp_agent_run")
        with op.batch_alter_table("yp_agent_run") as batch_op:
            if "automation_approval_policy" in cols:
                batch_op.drop_column("automation_approval_policy")
            if "automation_id" in cols:
                batch_op.drop_column("automation_id")

    if "yp_agent_session" in tables:
        cols = _table_columns(inspector, "yp_agent_session")
        idxs = _table_indexes(inspector, "yp_agent_session")
        if "ix_yp_agent_session_automation_id" in idxs:
            op.drop_index("ix_yp_agent_session_automation_id", table_name="yp_agent_session")
        with op.batch_alter_table("yp_agent_session") as batch_op:
            if "hidden_in_chat" in cols:
                batch_op.drop_column("hidden_in_chat")
            if "automation_id" in cols:
                batch_op.drop_column("automation_id")

    if "yp_automation_dispatch" in tables:
        op.drop_table("yp_automation_dispatch")
    if "yp_automation" in tables:
        op.drop_table("yp_automation")
