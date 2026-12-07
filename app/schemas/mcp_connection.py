from typing import Annotated

from pydantic import BaseModel, ConfigDict, Field, field_validator, model_validator

from app.core.enums.mcp import McpAuthType, McpSelectionMode, McpTransport
from app.core.enums.tool import ToolApprovalMode


class McpConnectionCreateIn(BaseModel):
    model_config = ConfigDict(extra="forbid")

    name: str = Field(min_length=1, max_length=64)
    transport: McpTransport
    url: str | None = Field(default=None, max_length=512)
    stdio_profile: str | None = Field(default=None, max_length=64)
    args: list[Annotated[str, Field(max_length=512)]] = Field(default_factory=list, max_length=32)
    bearer_token: str | None = Field(default=None, max_length=8192)
    auth_type: McpAuthType | None = Field(default=None)
    api_key: str | None = Field(default=None, max_length=8192)
    api_key_header: str | None = Field(default=None, max_length=64)
    headers: dict[str, str] | None = Field(default=None)
    sensitive_headers: dict[str, str | None] = Field(default_factory=dict)
    env: dict[str, str] = Field(default_factory=dict)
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
