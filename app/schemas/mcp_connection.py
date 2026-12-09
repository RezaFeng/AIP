from typing import Annotated
from urllib.parse import urlsplit

from pydantic import BaseModel, ConfigDict, Field, field_validator, model_validator

from app.core.enums.mcp import McpAuthType, McpSelectionMode, McpTransport
from app.core.enums.tool import ToolApprovalMode


class McpConnectionCreateIn(BaseModel):
    model_config = ConfigDict(extra="forbid")

    name: str = Field(min_length=1, max_length=64, description="MCP 连接名称", examples=["internal-docs"])
    transport: McpTransport = Field(default=McpTransport.STREAMABLE_HTTP, description="MCP 传输协议", examples=["streamable_http"])
    url: str = Field(min_length=1, max_length=512, description="远端 MCP 服务地址", examples=["https://mcp.example.com/mcp"])
    bearer_token: str | None = Field(default=None, max_length=8192, description="Bearer 访问令牌（仅写入）", examples=[None])
    auth_type: McpAuthType | None = Field(default=None, description="HTTP 鉴权类型", examples=["none"])
    api_key: str | None = Field(default=None, max_length=8192, description="API Key 密钥（仅写入）", examples=[None])
    api_key_header: str | None = Field(default=None, max_length=64, description="API Key 请求头名称", examples=["X-API-Key"])
    headers: dict[str, str] | None = Field(default=None, description="自定义普通 HTTP 请求头", examples=[{}])
    sensitive_headers: dict[str, str | None] = Field(default_factory=dict, description="加密存储的敏感请求头键值对", examples=[{}])
    share_credentials: bool = Field(default=False, strict=True, description="是否向获共享用户开放连接凭据", examples=[False])
    enabled: bool = Field(default=True, strict=True, description="是否启用该 MCP 连接", examples=[True])
    stateful: bool = Field(default=False, strict=True, description="远端服务是否需要维持有状态会话", examples=[False])
    approval_mode: ToolApprovalMode = Field(default=ToolApprovalMode.WRITES, description="连接默认审批策略", examples=["writes"])

    @field_validator("approval_mode")
    @classmethod
    def validate_approval_mode(cls, value: ToolApprovalMode) -> ToolApprovalMode:
        if value == ToolApprovalMode.INHERIT:
            raise ValueError("连接审批方式不能为 inherit")
        return value

    @field_validator("url")
    @classmethod
    def validate_url(cls, value: str) -> str:
        raw = value.strip()
        try:
            parts = urlsplit(raw)
            port = parts.port
            valid = (
                parts.scheme in ("http", "https")
                and bool(parts.hostname)
                and parts.username is None
                and parts.password is None
                and not parts.fragment
                and (port is None or 1 <= port <= 65535)
                and not any(char.isspace() or ord(char) < 32 for char in raw)
            )
        except ValueError:
            valid = False
        if not valid:
            raise ValueError("MCP 地址必须是无内嵌凭据的 HTTP 或 HTTPS 地址，端口范围为 1–65535")
        return raw

    @field_validator("name")
    @classmethod
    def validate_name(cls, value: str) -> str:
        value = value.strip()
        if not value:
            raise ValueError("连接名称不能为空白")
        return value


class McpConnectionUpdateIn(McpConnectionCreateIn):
    expected_version: int = Field(ge=1, description="客户端读取到的连接版本号", examples=[1])
    clear_credentials: bool = Field(default=False, strict=True, description="是否清除已保存的连接凭据", examples=[False])


class McpConnectionShareIn(BaseModel):
    model_config = ConfigDict(extra="forbid")

    expected_version: int = Field(ge=0, description="共享配置乐观锁版本号", examples=[0])
    selection_mode: McpSelectionMode = Field(default=McpSelectionMode.ALL, description="共享给该用户的工具选择模式", examples=["all"])
    allowed_tool_names: list[Annotated[str, Field(min_length=1, max_length=128)]] = Field(
        default_factory=list,
        max_length=128,
        description="白名单模式下授权调用的工具名列表",
        examples=[["search_docs"]],
    )
    allow_credentials: bool = Field(default=False, description="是否允许该共享用户使用连接凭据", examples=[False])

    @model_validator(mode="after")
    def normalize_selection(self):
        self.allowed_tool_names = list(dict.fromkeys(self.allowed_tool_names))
        if self.selection_mode == McpSelectionMode.ALL:
            self.allowed_tool_names = []
        return self
