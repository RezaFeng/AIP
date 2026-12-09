from typing import Annotated
from urllib.parse import urlsplit

from pydantic import BaseModel, ConfigDict, Field, field_validator, model_validator

from app.core.enums.mcp import McpAuthType, McpSelectionMode, McpTransport
from app.core.enums.tool import ToolApprovalMode


class McpConnectionCreateIn(BaseModel):
    model_config = ConfigDict(extra="forbid")

    name: str = Field(min_length=1, max_length=64)
    transport: McpTransport = Field(default=McpTransport.STREAMABLE_HTTP)
    url: str = Field(min_length=1, max_length=512)
    bearer_token: str | None = Field(default=None, max_length=8192)
    auth_type: McpAuthType | None = Field(default=None)
    api_key: str | None = Field(default=None, max_length=8192)
    api_key_header: str | None = Field(default=None, max_length=64)
    headers: dict[str, str] | None = Field(default=None)
    sensitive_headers: dict[str, str | None] = Field(default_factory=dict)
    share_credentials: bool = Field(default=False, strict=True)
    enabled: bool = Field(default=True, strict=True)
    stateful: bool = Field(default=False, strict=True)
    approval_mode: ToolApprovalMode = Field(default=ToolApprovalMode.WRITES)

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
    expected_version: int = Field(ge=1)
    clear_credentials: bool = Field(default=False, strict=True)


class McpConnectionShareIn(BaseModel):
    model_config = ConfigDict(extra="forbid")

    expected_version: int = Field(ge=0)
    selection_mode: McpSelectionMode = Field(default=McpSelectionMode.ALL)
    allowed_tool_names: list[Annotated[str, Field(min_length=1, max_length=128)]] = Field(default_factory=list, max_length=128)
    allow_credentials: bool = Field(default=False)

    @model_validator(mode="after")
    def normalize_selection(self):
        self.allowed_tool_names = list(dict.fromkeys(self.allowed_tool_names))
        if self.selection_mode == McpSelectionMode.ALL:
            self.allowed_tool_names = []
        return self
