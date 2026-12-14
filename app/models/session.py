# -*- coding: utf-8 -*-

from sqlalchemy import Boolean, Index, Integer, JSON, String, UniqueConstraint, false
from sqlalchemy.orm import Mapped, mapped_column

from app.models.base import CustomBaseModel


class AgentSession(CustomBaseModel):
    __table_name__ = "agent_session"
    __table_args__ = (
        UniqueConstraint("thread_id", name="uq_yp_agent_session_thread_id"),
        Index("ix_yp_agent_session_owner_list", "owner_id", "is_deleted", "archived", "update_time", "id"),
        Index("ix_yp_agent_session_owner_project_list", "owner_id", "project_id", "is_deleted", "archived", "update_time", "id"),
        Index("ix_yp_agent_session_space_active", "space_id", "agent_id", "is_deleted", "archived", "update_time"),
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
