from datetime import datetime

from sqlalchemy import Boolean, Index, Integer, JSON, String, Text, UniqueConstraint, text
from sqlalchemy.orm import Mapped, mapped_column

from app.core.enums.mcp import McpSelectionMode
from app.core.enums.tool import ToolApprovalMode, ToolEffect
from app.models.base import CustomBaseModel, ShanghaiDateTime, shanghai_now


class McpConnection(CustomBaseModel):
    __table_name__ = "mcp_connection"
    __tenant_scope__ = "dual"
    __table_args__ = (
        Index(
            "uq_loom_mcp_connection_tenant_owner_name",
            "tenant_id",
            "owner_id",
            "name",
            unique=True,
            sqlite_where=text("tenant_id IS NOT NULL AND is_deleted = 0"),
            postgresql_where=text("tenant_id IS NOT NULL AND is_deleted = 0"),
        ),
        Index(
            "uq_loom_mcp_connection_platform_owner_name",
            "owner_id",
            "name",
            unique=True,
            sqlite_where=text("tenant_id IS NULL AND is_deleted = 0"),
            postgresql_where=text("tenant_id IS NULL AND is_deleted = 0"),
        ),
        {"comment": "MCP 服务连接配置（单一真相源）"},
    )

    tenant_id: Mapped[int | None] = mapped_column(Integer, nullable=True, index=True, comment="所属租户 ID；空值表示平台级统发共享 MCP 连接")
    owner_id: Mapped[int] = mapped_column(Integer, nullable=False, index=True, comment="连接所有者用户 ID")
    name: Mapped[str] = mapped_column(String(64), nullable=False, comment="连接唯一名称")
    version: Mapped[int] = mapped_column(Integer, nullable=False, default=1, comment="配置乐观锁版本号")
    config: Mapped[dict] = mapped_column(JSON, nullable=False, comment="非敏感连接配置（地址、传输与普通请求头）")
    encrypted_credentials: Mapped[str | None] = mapped_column(Text, nullable=True, comment="加密存储的连接凭据密文")
    enabled: Mapped[bool] = mapped_column(Boolean, nullable=False, default=True, comment="是否启用该连接")
    share_credentials: Mapped[bool] = mapped_column(Boolean, nullable=False, default=False, comment="是否允许共享使用者复用连接凭据")
    approval_mode: Mapped[str] = mapped_column(
        String(24),
        nullable=False,
        default=ToolApprovalMode.CONTROLLED_WRITE,
        server_default=ToolApprovalMode.CONTROLLED_WRITE.value,
        comment="连接允许的最高工具权限档位：read_only / controlled_write / auto_approve",
    )
    published_version: Mapped[int | None] = mapped_column(Integer, nullable=True, comment="当前已发布对外生效的配置版本号")
    published_snapshot: Mapped[dict | None] = mapped_column(JSON, nullable=True, comment="已发布对外生效的非敏感配置与工具策略快照")
    published_encrypted_credentials: Mapped[str | None] = mapped_column(Text, nullable=True, comment="已发布对外生效的加密连接凭据密文")


class McpConnectionTool(CustomBaseModel):
    __table_name__ = "mcp_connection_tool"
    __tenant_scope__ = "dual"
    __table_args__ = (
        UniqueConstraint("connection_id", "remote_name", name="uq_loom_mcp_connection_tool_name"),
        {"comment": "MCP 连接同步的工具目录缓存"},
    )

    tenant_id: Mapped[int | None] = mapped_column(Integer, nullable=True, index=True, comment="所属租户 ID；空值表示平台级统发共享 MCP 连接工具")
    connection_id: Mapped[int] = mapped_column(Integer, nullable=False, index=True, comment="所属 MCP 连接 ID")
    remote_name: Mapped[str] = mapped_column(String(128), nullable=False, comment="远端 MCP 工具名称")
    display_name: Mapped[str | None] = mapped_column(
        String(128), nullable=True, comment="MCP 工具用户自定义显示名称（可含中英文）；空值时回退远端标题或 remote_name"
    )
    description: Mapped[str] = mapped_column(String(1024), nullable=False, default="", comment="工具功能描述")
    input_schema: Mapped[dict] = mapped_column(JSON, nullable=False, comment="工具入参 JSON Schema")
    input_schema_hash: Mapped[str] = mapped_column(
        String(64),
        nullable=False,
        default="",
        server_default="",
        index=True,
        comment="工具入参 JSON Schema 规范化 SHA-256 哈希摘要",
    )
    output_schema: Mapped[dict | None] = mapped_column(JSON, nullable=True, comment="工具可选出参 JSON Schema")
    annotations: Mapped[dict] = mapped_column(JSON, nullable=False, default=dict, comment="远端工具声明的元数据标注")
    effect: Mapped[str] = mapped_column(String(16), nullable=False, default=ToolEffect.WRITE, comment="工具读写副作用分类")
    enabled: Mapped[bool] = mapped_column(Boolean, nullable=False, default=True, comment="是否在目录中启用该工具")
    synced_at: Mapped[datetime] = mapped_column(
        ShanghaiDateTime(),
        nullable=False,
        default=lambda: shanghai_now(naive=True),
        comment="最近一次目录同步时间",
    )


class McpUserCredential(CustomBaseModel):
    __table_name__ = "mcp_user_credential"
    __tenant_scope__ = "strict"
    __table_args__ = (
        Index(
            "uq_loom_mcp_user_credential_tenant_conn_user",
            "tenant_id",
            "connection_id",
            "user_id",
            unique=True,
            sqlite_where=text("is_deleted = 0"),
            postgresql_where=text("is_deleted = 0"),
        ),
        {"comment": "MCP 连接用户级个人凭据表"},
    )

    tenant_id: Mapped[int] = mapped_column(Integer, nullable=False, default=1, server_default="1", index=True, comment="所属租户 ID")
    connection_id: Mapped[int] = mapped_column(Integer, nullable=False, index=True, comment="所属 MCP 连接 ID")
    user_id: Mapped[int] = mapped_column(Integer, nullable=False, index=True, comment="凭据所属用户 ID")
    encrypted_user_credentials: Mapped[str | None] = mapped_column(
        Text,
        nullable=True,
        comment="用户级个人凭据密文（user_secret 绑定模式下由调用用户本人写入）",
    )
    version: Mapped[int] = mapped_column(Integer, nullable=False, default=1, server_default="1", comment="个人凭据并发乐观锁版本号")


class AgentMcpConnection(CustomBaseModel):
    __table_name__ = "agent_mcp_connection"
    __tenant_scope__ = "dual"
    __table_args__ = (
        UniqueConstraint("agent_id", "connection_id", name="uq_loom_agent_mcp_connection_pair"),
        {"comment": "Agent 绑定的 MCP 连接与工具白名单策略"},
    )

    tenant_id: Mapped[int | None] = mapped_column(Integer, nullable=True, index=True, comment="所属租户 ID；空值表示平台级统发共享智能体绑定")
    agent_id: Mapped[int] = mapped_column(Integer, nullable=False, index=True, comment="智能体 ID")
    connection_id: Mapped[int] = mapped_column(Integer, nullable=False, index=True, comment="绑定的 MCP 连接 ID")
    selection_mode: Mapped[str] = mapped_column(String(16), nullable=False, default=McpSelectionMode.ALL, comment="Agent 绑定工具选择模式")
    allowed_tool_names: Mapped[list] = mapped_column(JSON, nullable=False, default=list, comment="白名单模式下绑定的工具名列表")
    approval_mode: Mapped[str] = mapped_column(
        String(24),
        nullable=False,
        default=ToolApprovalMode.INHERIT,
        server_default=ToolApprovalMode.INHERIT.value,
        comment="Agent 级别工具权限档位：inherit / read_only / controlled_write / auto_approve",
    )


class RunMcpTool(CustomBaseModel):
    __table_name__ = "run_mcp_tool"
    __table_args__ = (
        UniqueConstraint("run_id", "connection_id", "remote_name", name="uq_loom_run_mcp_tool_name"),
        {"comment": "单次运行获准使用的 MCP 工具快照"},
    )

    tenant_id: Mapped[int] = mapped_column(Integer, nullable=False, default=1, server_default="1", index=True, comment="所属租户 ID")
    run_id: Mapped[str] = mapped_column(String(36), nullable=False, index=True, comment="所属运行 ID")
    connection_id: Mapped[int] = mapped_column(Integer, nullable=False, index=True, comment="来源 MCP 连接 ID")
    connection_tool_id: Mapped[int | None] = mapped_column(Integer, nullable=True, comment="来源连接工具缓存记录 ID")
    remote_name: Mapped[str] = mapped_column(String(128), nullable=False, comment="远端 MCP 工具名称")
    display_name: Mapped[str] = mapped_column(String(128), nullable=False, comment="本轮对外展示的工具名称")
    description: Mapped[str] = mapped_column(String(1024), nullable=False, default="", comment="本轮固定的工具描述快照")
    input_schema_hash: Mapped[str] = mapped_column(
        String(64),
        nullable=False,
        index=True,
        comment="本轮固定的入参 JSON Schema SHA-256 哈希引用",
    )
    output_schema: Mapped[dict | None] = mapped_column(JSON, nullable=True, comment="本轮固定的出参 JSON Schema 快照")
    annotations: Mapped[dict] = mapped_column(JSON, nullable=False, default=dict, comment="本轮固定的工具标注快照")
    effect: Mapped[str] = mapped_column(String(16), nullable=False, default=ToolEffect.WRITE, comment="本轮固定的工具副作用分类")
    requires_approval: Mapped[bool] = mapped_column(Boolean, nullable=False, default=False, comment="调用前是否强制要求审批")
    approval_policy: Mapped[dict | None] = mapped_column(JSON, nullable=True, comment="本轮计算后的有效审批策略快照")
