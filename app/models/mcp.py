from datetime import datetime

from sqlalchemy import Boolean, Integer, JSON, String, Text, UniqueConstraint
from sqlalchemy.orm import Mapped, mapped_column

from app.core.enums.mcp import McpSelectionMode
from app.core.enums.tool import ToolApprovalMode, ToolEffect
from app.models.base import CustomBaseModel, ShanghaiDateTime, shanghai_now


class McpConnection(CustomBaseModel):
    __table_name__ = "mcp_connection"
    __table_args__ = (
        UniqueConstraint("owner_id", "name", name="uq_yp_mcp_connection_owner_name"),
        {"comment": "MCP 服务连接配置（单一真相源）"},
    )

    owner_id: Mapped[int] = mapped_column(Integer, nullable=False, index=True)
    name: Mapped[str] = mapped_column(String(64), nullable=False)
    version: Mapped[int] = mapped_column(Integer, nullable=False, default=1)
    config: Mapped[dict] = mapped_column(JSON, nullable=False)
    encrypted_credentials: Mapped[str | None] = mapped_column(Text, nullable=True)
    enabled: Mapped[bool] = mapped_column(Boolean, nullable=False, default=True)
    share_credentials: Mapped[bool] = mapped_column(Boolean, nullable=False, default=False)
    approval_mode: Mapped[str] = mapped_column(String(16), nullable=False, default=ToolApprovalMode.WRITES)


class McpConnectionTool(CustomBaseModel):
    __table_name__ = "mcp_connection_tool"
    __table_args__ = (
        UniqueConstraint("connection_id", "remote_name", name="uq_yp_mcp_connection_tool_name"),
        {"comment": "MCP 连接同步的工具目录缓存"},
    )

    connection_id: Mapped[int] = mapped_column(Integer, nullable=False, index=True)
    remote_name: Mapped[str] = mapped_column(String(128), nullable=False)
    description: Mapped[str] = mapped_column(String(1024), nullable=False, default="")
    input_schema: Mapped[dict] = mapped_column(JSON, nullable=False)
    output_schema: Mapped[dict | None] = mapped_column(JSON, nullable=True)
    annotations: Mapped[dict] = mapped_column(JSON, nullable=False, default=dict)
    effect: Mapped[str] = mapped_column(String(16), nullable=False, default=ToolEffect.WRITE)
    enabled: Mapped[bool] = mapped_column(Boolean, nullable=False, default=True)
    synced_at: Mapped[datetime] = mapped_column(ShanghaiDateTime(), nullable=False, default=lambda: shanghai_now(naive=True))


class McpConnectionShare(CustomBaseModel):
    __table_name__ = "mcp_connection_share"
    __table_args__ = (
        UniqueConstraint("connection_id", "user_id", name="uq_yp_mcp_connection_share_user"),
        {"comment": "指定用户的 MCP 连接与工具白名单共享授权"},
    )

    connection_id: Mapped[int] = mapped_column(Integer, nullable=False, index=True)
    user_id: Mapped[int] = mapped_column(Integer, nullable=False, index=True)
    version: Mapped[int] = mapped_column(Integer, nullable=False, default=1)
    selection_mode: Mapped[str] = mapped_column(String(16), nullable=False, default=McpSelectionMode.ALL)
    allowed_tool_names: Mapped[list] = mapped_column(JSON, nullable=False, default=list)
    allow_credentials: Mapped[bool] = mapped_column(Boolean, nullable=False, default=False)


class AgentMcpConnection(CustomBaseModel):
    __table_name__ = "agent_mcp_connection"
    __table_args__ = (
        UniqueConstraint("agent_id", "connection_id", name="uq_yp_agent_mcp_connection_pair"),
        {"comment": "Agent 绑定的 MCP 连接与工具白名单策略"},
    )

    agent_id: Mapped[int] = mapped_column(Integer, nullable=False, index=True)
    connection_id: Mapped[int] = mapped_column(Integer, nullable=False, index=True)
    selection_mode: Mapped[str] = mapped_column(String(16), nullable=False, default=McpSelectionMode.ALL)
    allowed_tool_names: Mapped[list] = mapped_column(JSON, nullable=False, default=list)
    approval_mode: Mapped[str] = mapped_column(String(16), nullable=False, default=ToolApprovalMode.INHERIT)


class RunMcpTool(CustomBaseModel):
    __table_name__ = "run_mcp_tool"
    __table_args__ = (
        UniqueConstraint("run_id", "connection_id", "remote_name", name="uq_yp_run_mcp_tool_name"),
        {"comment": "单次运行获准使用的 MCP 工具快照"},
    )

    run_id: Mapped[str] = mapped_column(String(36), nullable=False, index=True)
    connection_id: Mapped[int] = mapped_column(Integer, nullable=False, index=True)
    connection_tool_id: Mapped[int | None] = mapped_column(Integer, nullable=True)
    remote_name: Mapped[str] = mapped_column(String(128), nullable=False)
    display_name: Mapped[str] = mapped_column(String(128), nullable=False)
    description: Mapped[str] = mapped_column(String(1024), nullable=False, default="")
    input_schema: Mapped[dict] = mapped_column(JSON, nullable=False)
    output_schema: Mapped[dict | None] = mapped_column(JSON, nullable=True)
    annotations: Mapped[dict] = mapped_column(JSON, nullable=False, default=dict)
    effect: Mapped[str] = mapped_column(String(16), nullable=False, default=ToolEffect.WRITE)
    requires_approval: Mapped[bool] = mapped_column(Boolean, nullable=False, default=False)
    approval_policy: Mapped[dict | None] = mapped_column(JSON, nullable=True)
