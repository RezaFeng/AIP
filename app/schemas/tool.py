# -*- coding: utf-8 -*-
"""平台内置能力与用户脚本工具接口契约（v2）。"""

from typing import Any

from pydantic import BaseModel, ConfigDict, Field, field_validator, model_validator

from app.core.enums.common import Visibility
from app.core.enums.tool import ScriptLanguage
from app.core.http import UtcDatetime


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
    """创建私有脚本工具入参（强制私有初始创建，试运行通过后可公开）。"""

    model_config = ConfigDict(extra="forbid")

    name: str | None = Field(default=None, min_length=1, max_length=64, description="工具内部唯一名称", examples=["count_words"])
    description: str = Field(min_length=1, max_length=1024, description="工具用途与调用说明", examples=["统计输入文本的词数与行数"])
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
        return self


class ToolUpdateIn(_ToolDisplayNameIn):
    """局部更新脚本工具入参（并发版本通过 If-Match 请求头传递）。"""

    model_config = ConfigDict(extra="forbid")

    description: str | None = Field(default=None, min_length=1, max_length=1024, description="更新后的工具描述", examples=["统计输入文本的词数"])
    visibility: Visibility | None = Field(default=None, description="更新后的可见性（试运行验证后可公开）", examples=["private"])
    enabled: bool | None = Field(default=None, description="是否启用该工具", examples=[True])
    input_schema: dict[str, Any] | None = Field(default=None, description="更新后的入参 JSON Schema", examples=[None])
    requirements: list[str] | None = Field(default=None, max_length=32, description="更新后的依赖列表", examples=[[]])
    source_code: str | None = Field(default=None, description="更新后的脚本源码", examples=[None])
    requires_approval: bool | None = Field(default=None, strict=True, description="更新后的审批开关", examples=[False])


class ToolTestIn(BaseModel):
    model_config = ConfigDict(extra="forbid")

    arguments: dict[str, Any] = Field(..., description="试运行输入参数对象", examples=[{"text": "hello"}])


class ToolTestOut(BaseModel):
    result: str = Field(description="隔离试运行返回的标准输出文本", examples=['{"ok": true}'])


class BuiltinCapabilityOut(BaseModel):
    model_name: str = Field(description="内置工具调用名", examples=["run_code"])
    display_name: str | None = Field(default=None, description="中文展示名称", examples=["代码执行"])
    description: str = Field(description="能力说明", examples=["在隔离沙箱中执行 Python/Bash 代码"])
    tier: str = Field(default="system", description="能力层级（system 常驻或 capability 可开关）", examples=["capability"])
    capability_key: str | None = Field(default=None, description="对应的内置能力开关键", examples=["code_execution", None])


class ScriptToolOut(BaseModel):
    id: int = Field(description="脚本工具 ID", examples=[1])
    owner_id: int = Field(description="所有者用户 ID", examples=[1])
    name: str = Field(description="工具内部标识名", examples=["count_words"])
    display_name: str | None = Field(default=None, description="展示名称", examples=["文本统计"])
    model_name: str = Field(description="模型侧完整调用名", examples=["user_tool_1_count_words"])
    description: str = Field(description="工具说明", examples=["统计文本词数"])
    visibility: Visibility = Field(description="可见性范围", examples=["private"])
    enabled: bool = Field(description="是否启用", examples=[True])
    current_version: int = Field(ge=1, description="当前不可变版本号（也是 ETag 版本）", examples=[1])
    input_schema: dict[str, Any] | None = Field(default=None, description="入参 JSON Schema", examples=[{"type": "object"}])
    script_language: ScriptLanguage | None = Field(default=None, description="脚本语言", examples=["python"])
    source_code: str | None = Field(default=None, description="脚本源码（仅所有者可见）", examples=[None])
    requires_approval: bool = Field(default=False, description="是否需要调用前审批", examples=[False])
    verified: bool = Field(default=False, description="当前版本是否已试运行验证", examples=[False])
    requirements: list[str] = Field(default_factory=list, description="Python 第三方依赖声明", examples=[[]])
    environment: dict[str, Any] | None = Field(default=None, description="沙箱依赖环境准备状态", examples=[None])
    callability: dict[str, Any] | None = Field(default=None, description="当前可调用性评估", examples=[None])
    callability_checked_at: str | None = Field(default=None, description="可调用性评估时间", examples=[None])


class ScriptToolPageOut(BaseModel):
    items: list[ScriptToolOut] = Field(description="当前页脚本工具列表", examples=[[]])
    total: int = Field(ge=0, description="符合条件的脚本工具总数", examples=[4])
    page: int = Field(ge=1, description="当前页码", examples=[1])
    page_size: int = Field(ge=1, description="每页数量", examples=[20])


class ScriptToolVersionOut(BaseModel):
    version: int = Field(ge=1, description="不可变版本号", examples=[1])
    script_language: ScriptLanguage | None = Field(default=None, description="脚本语言", examples=["python"])
    requires_approval: bool = Field(default=False, description="是否需要人工审批", examples=[False])
    verified: bool = Field(default=False, description="是否已试运行验证", examples=[True])
    content_hash: str = Field(description="内容 SHA-256 指纹", examples=["a" * 64])
    requirements: list[str] = Field(default_factory=list, description="Python 依赖声明", examples=[[]])
    created_at: UtcDatetime = Field(description="版本发布时间（UTC）", examples=["2026-12-10T10:00:00Z"])
