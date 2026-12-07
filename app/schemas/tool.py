from typing import Any

from pydantic import BaseModel, ConfigDict, Field, field_validator, model_validator

from app.core.enums.common import Visibility
from app.core.enums.tool import ScriptLanguage, ToolKind


class _ToolDisplayNameIn(BaseModel):
    display_name: str | None = Field(default=None, min_length=1, max_length=128)

    @field_validator("display_name", mode="before")
    @classmethod
    def normalize_display_name(cls, value):
        if isinstance(value, str):
            value = value.strip()
            if not value or any(ord(char) < 32 or ord(char) == 127 for char in value):
                raise ValueError("Tool 显示名称不能为空或包含控制字符")
        return value


class ToolCreateIn(_ToolDisplayNameIn):
    model_config = ConfigDict(extra="forbid")

    name: str | None = Field(default=None, min_length=1, max_length=64)
    description: str = Field(min_length=1, max_length=1024)
    kind: ToolKind = Field(default=ToolKind.SCRIPT)
    visibility: Visibility = Field(default=Visibility.PRIVATE)
    input_schema: dict[str, Any]
    script_language: ScriptLanguage
    requirements: list[str] = Field(default_factory=list, max_length=32)
    source_code: str
    requires_approval: bool = Field(default=False, strict=True)

    @model_validator(mode="after")
    def validate_script_tool(self):
        if self.display_name is None and self.name is None:
            raise ValueError("请填写 Tool 显示名称")
        if self.kind != ToolKind.SCRIPT:
            raise ValueError("Tool 仅支持脚本工具，MCP 工具请通过 MCP 连接管理")
        return self


class ToolUpdateIn(_ToolDisplayNameIn):
    model_config = ConfigDict(extra="forbid")

    expected_version: int = Field(ge=1)
    description: str | None = Field(default=None, min_length=1, max_length=1024)
    visibility: Visibility | None = Field(default=None)
    enabled: bool | None = Field(default=None)
    input_schema: dict[str, Any] | None = Field(default=None)
    requirements: list[str] | None = Field(default=None, max_length=32)
    source_code: str | None = Field(default=None)
    requires_approval: bool | None = Field(default=None, strict=True)


class ToolTestIn(BaseModel):
    model_config = ConfigDict(extra="forbid")

    arguments: dict[str, Any]


class ToolEnvironmentRetryIn(BaseModel):
    model_config = ConfigDict(extra="forbid")

    expected_version: int = Field(ge=1)
