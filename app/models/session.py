# -*- coding: utf-8 -*-

from datetime import datetime

from sqlalchemy import BigInteger, Boolean, Index, Integer, JSON, String, UniqueConstraint, false, text
from sqlalchemy.orm import Mapped, mapped_column

from app.models.base import CustomBaseModel, ShanghaiDateTime


class AgentSession(CustomBaseModel):
    __table_name__ = "agent_session"
    __table_args__ = (
        UniqueConstraint("thread_id", name="uq_loom_agent_session_thread_id"),
        Index("ix_loom_agent_session_owner_list", "owner_id", "is_deleted", "archived", "update_time", "id"),
        Index("ix_loom_agent_session_owner_project_list", "owner_id", "project_id", "is_deleted", "archived", "update_time", "id"),
        Index("ix_loom_agent_session_space_active", "space_id", "agent_id", "is_deleted", "archived", "update_time"),
        {
            "comment": "智能体与通用对话会话表",
        },
    )

    __enable_auto_id__ = False

    id: Mapped[str] = mapped_column(String(36), primary_key=True, comment="会话 ID")
    tenant_id: Mapped[int] = mapped_column(Integer, nullable=False, default=1, server_default="1", index=True, comment="所属租户 ID")
    owner_id: Mapped[int] = mapped_column(Integer, nullable=False, index=True, comment="会话所属用户 ID")
    agent_id: Mapped[int | None] = mapped_column(Integer, nullable=True, index=True, comment="会话所属智能体 ID；空值表示通用对话")
    model_id: Mapped[int | None] = mapped_column(Integer, nullable=True, comment="会话当前模型 ID；旧记录为空时从历史回填")
    thread_id: Mapped[str] = mapped_column(String(36), nullable=False, comment="专属检查点线程 ID")
    committed_checkpoint_id: Mapped[str | None] = mapped_column(String(128), nullable=True, comment="最近成功提交的检查点 ID")
    title: Mapped[str] = mapped_column(String(128), nullable=False, comment="会话标题")
    source_session_id: Mapped[str | None] = mapped_column(String(36), index=True, comment="分支来源会话 ID")
    source_run_id: Mapped[str | None] = mapped_column(String(36), comment="分支来源运行 ID")
    source_checkpoint_id: Mapped[str | None] = mapped_column(String(128), comment="分支来源终态检查点 ID")
    branch_messages: Mapped[list | None] = mapped_column(JSON(none_as_null=True), deferred=True, comment="分支继承的公开纯文本轮次")
    archived: Mapped[bool] = mapped_column(Boolean, nullable=False, default=False, comment="是否已归档")
    version: Mapped[int] = mapped_column(Integer, nullable=False, default=1, comment="会话并发更新版本号")
    cancel_epoch: Mapped[int] = mapped_column(
        Integer,
        nullable=False,
        default=0,
        server_default="0",
        comment="会话级监督树单调取消墓碑世代号（每次触发会话级停止原子 +1）",
    )
    cancelled_at: Mapped[datetime | None] = mapped_column(
        ShanghaiDateTime(),
        nullable=True,
        comment="最近一次触发会话级监督树取消的时间戳（拦截早于该时刻派生的异步唤醒）",
    )
    approval_policy: Mapped[dict | None] = mapped_column(JSON, nullable=True, comment="会话批准的 MCP 工具身份与版本集合；空值表示逐次询问")
    approval_policy_version: Mapped[int] = mapped_column(Integer, nullable=False, default=1, server_default="1", comment="会话审批放行策略并发版本")
    automation_id: Mapped[str | None] = mapped_column(String(36), nullable=True, index=True, comment="创建该会话的自动化规则 ID；空值表示普通对话会话")
    project_id: Mapped[str | None] = mapped_column(String(36), nullable=True, index=True, comment="所属项目工作区 ID；空值表示默认工作区")
    space_id: Mapped[str | None] = mapped_column(String(36), nullable=True, index=True, comment="所属协作空间 ID；空值表示个人会话")
    hidden_in_chat: Mapped[bool] = mapped_column(
        Boolean,
        nullable=False,
        default=False,
        server_default=false(),
        comment="是否在普通 /chat 会话侧栏中默认隐藏（自动化产出会话人工追问后自动取消隐藏）",
    )
    last_reply_seq: Mapped[int | None] = mapped_column(BigInteger, nullable=True, comment="话题最近一次回复对应的空间消息序号")
    last_reply_preview: Mapped[str | None] = mapped_column(String(200), nullable=True, comment="话题最近一次回复摘要预览")
    topic_digest_json: Mapped[dict | None] = mapped_column(
        JSON(none_as_null=True),
        nullable=True,
        comment="话题结构化进展摘要投影（结论、未决事项与更新时间）",
    )
    task_ledger_json: Mapped[dict | None] = mapped_column(
        JSON(none_as_null=True),
        nullable=True,
        comment="独立于上下文消息历史的会话级长期任务结构化档案（目标、约束、验收条件、计划 DAG、决策与证据引用）",
    )


class SessionInboxEvent(CustomBaseModel):
    """会话响应式事件收件箱表（承接子代理终态、阻塞告警、工作区任务完成与外部信号）。"""

    __table_name__ = "session_inbox_event"
    __enable_auto_id__ = False
    __tenant_scope__ = "strict"
    __table_args__ = (
        Index(
            "ix_loom_session_inbox_pending_due",
            "state",
            "due_at",
            "thread_id",
            sqlite_where=text("state IN ('pending', 'claimed', 'dispatched') AND is_deleted = 0"),
            postgresql_where=text("state IN ('pending', 'claimed', 'dispatched') AND is_deleted = 0"),
        ),
        Index(
            "uq_loom_session_inbox_source",
            "tenant_id",
            "session_id",
            "source_kind",
            "source_run_id",
            unique=True,
            sqlite_where=text("source_run_id IS NOT NULL AND is_deleted = 0"),
            postgresql_where=text("source_run_id IS NOT NULL AND is_deleted = 0"),
        ),
        {
            "comment": "会话响应式事件收件箱表",
        },
    )

    id: Mapped[str] = mapped_column(String(36), primary_key=True, comment="收件箱事件 ID")
    tenant_id: Mapped[int] = mapped_column(Integer, nullable=False, default=1, server_default="1", index=True, comment="所属租户 ID")
    session_id: Mapped[str] = mapped_column(String(36), nullable=False, index=True, comment="目标会话 ID")
    thread_id: Mapped[str] = mapped_column(String(36), nullable=False, index=True, comment="目标检查点线程 ID")
    owner_id: Mapped[int] = mapped_column(Integer, nullable=False, index=True, comment="会话所属用户 ID")
    space_id: Mapped[str | None] = mapped_column(String(36), nullable=True, index=True, comment="所属协作空间 ID；个人会话为空")
    source_kind: Mapped[str] = mapped_column(
        String(32),
        nullable=False,
        comment="事件来源类型：subagent_terminal / subagent_blocked / workspace_task_terminal / external_signal",
    )
    source_run_id: Mapped[str | None] = mapped_column(String(36), nullable=True, index=True, comment="产生该事件的来源运行 ID")
    payload: Mapped[dict] = mapped_column(JSON, nullable=False, default=dict, comment="事件结构化载荷")
    state: Mapped[str] = mapped_column(
        String(16),
        nullable=False,
        default="pending",
        server_default="pending",
        comment="收件箱事件状态：pending / claimed / dispatched / consumed / dead_letter / expired",
    )
    due_at: Mapped[datetime] = mapped_column(ShanghaiDateTime(), nullable=False, comment="最早可唤醒或消费时间")
    lease_token: Mapped[str | None] = mapped_column(String(36), nullable=True, comment="当前认领该事件的 Worker 租约令牌")
    lease_expires_at: Mapped[datetime | None] = mapped_column(ShanghaiDateTime(), nullable=True, comment="事件认领租约过期时间")
    consumed_by_run_id: Mapped[str | None] = mapped_column(String(36), nullable=True, index=True, comment="已投递绑定或最终消费该事件的主运行 ID")
    delivery_attempts: Mapped[int] = mapped_column(
        Integer,
        nullable=False,
        default=0,
        server_default="0",
        comment="累计唤醒或运行内投递尝试次数",
    )
    overflow_artifact_id: Mapped[str | None] = mapped_column(
        String(36),
        nullable=True,
        comment="超大单条事件完整原始载荷无损转存的只读产物 ID",
    )
    last_error: Mapped[str | None] = mapped_column(
        String(512),
        nullable=True,
        comment="最近一次投递或模型请求装配失败的脱敏错误原因",
    )
    cancel_epoch: Mapped[int] = mapped_column(
        Integer,
        nullable=False,
        default=0,
        server_default="0",
        comment="收件箱事件继承的作用域取消世代号（严格按世代判定是否被会话取消墓碑拦截）",
    )
