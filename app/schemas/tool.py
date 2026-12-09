from typing import Any

from pydantic import BaseModel, ConfigDict, Field, field_validator, model_validator

from app.core.enums.common import Visibility
from app.core.enums.tool import ScriptLanguage, ToolKind


class _ToolDisplayNameIn(BaseModel):
    display_name: str | None = Field(default=None, min_length=1, max_length=128, description="工具展示名称", examples=["文本统计"])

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

    name: str | None = Field(default=None, min_length=1, max_length=64, description="工具内部唯一名称", examples=["count_words"])
    description: str = Field(min_length=1, max_length=1024, description="工具用途与调用说明", examples=["统计输入文本的词数与行数"])
    kind: ToolKind = Field(default=ToolKind.SCRIPT, description="工具类型（仅支持 script）", examples=["script"])
    visibility: Visibility = Field(default=Visibility.PRIVATE, description="工具可见性", examples=["private"])
    input_schema: dict[str, Any] = Field(
        ...,
        description="工具入参的 JSON Schema 定义",
        examples=[{"type": "object", "properties": {"text": {"type": "string"}}, "required": ["text"]}],
    )
    script_language: ScriptLanguage = Field(..., description="脚本语言类型", examples=["python"])
    requirements: list[str] = Field(default_factory=list, max_length=32, description="Python 第三方依赖声明列表", examples=[[]])
    source_code: str = Field(..., description="脚本完整源码", examples=["import json, sys\nprint(json.dumps({'ok': True}))"])
    requires_approval: bool = Field(default=False, strict=True, description="调用前是否需要人工审批", examples=[False])

    @model_validator(mode="after")
    def validate_script_tool(self):
        if self.display_name is None and self.name is None:
            raise ValueError("请填写 Tool 显示名称")
        if self.kind != ToolKind.SCRIPT:
            raise ValueError("Tool 仅支持脚本工具，MCP 工具请通过 MCP 连接管理")
        return self


class ToolUpdateIn(_ToolDisplayNameIn):
    model_config = ConfigDict(extra="forbid")

    expected_version: int = Field(ge=1, description="预期当前版本号（乐观锁）", examples=[1])
    description: str | None = Field(default=None, min_length=1, max_length=1024, description="更新后的工具描述", examples=["统计输入文本的词数"])
    visibility: Visibility | None = Field(default=None, description="更新后的可见性", examples=["private"])
    enabled: bool | None = Field(default=None, description="是否启用该工具", examples=[True])
    input_schema: dict[str, Any] | None = Field(default=None, description="更新后的入参 JSON Schema", examples=[None])
    requirements: list[str] | None = Field(default=None, max_length=32, description="更新后的依赖列表", examples=[[]])
    source_code: str | None = Field(default=None, description="更新后的脚本源码", examples=[None])
    requires_approval: bool | None = Field(default=None, strict=True, description="更新后的审批开关", examples=[False])


class ToolTestIn(BaseModel):
    model_config = ConfigDict(extra="forbid")

    arguments: dict[str, Any] = Field(..., description="试运行输入参数对象", examples=[{"text": "hello"}])


class ToolEnvironmentRetryIn(BaseModel):
    model_config = ConfigDict(extra="forbid")

    expected_version: int = Field(ge=1, description="预期工具版本号", examples=[1])
