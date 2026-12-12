# -*- coding: utf-8 -*-
"""平台内置能力目录接口契约（v2）。"""

from pydantic import BaseModel, Field


class BuiltinCapabilityOut(BaseModel):
    model_name: str = Field(description="内置工具调用名", examples=["execute_python"])
    display_name: str | None = Field(default=None, description="中文展示名称", examples=["Python 代码执行"])
    description: str = Field(description="能力说明", examples=["在隔离沙箱中执行 Python 代码"])
    tier: str = Field(default="system", description="能力层级（system 常驻或 capability 可开关）", examples=["capability"])
    capability_key: str | None = Field(default=None, description="对应的内置能力开关键", examples=["code_execution", None])
