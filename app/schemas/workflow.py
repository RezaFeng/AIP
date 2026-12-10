# -*- coding: utf-8 -*-
"""顺序 Workflow 草稿、发布与执行 Schema。"""

from uuid import UUID

from pydantic import BaseModel, ConfigDict, Field


class WorkflowStepIn(BaseModel):
    model_config = ConfigDict(extra="forbid", str_strip_whitespace=True)

    agent_id: int = Field(gt=0, strict=True, description="执行该步骤的智能体 ID", examples=[1])
    task: str = Field(min_length=1, max_length=2000, description="交给该智能体的步骤指令", examples=["整理需要核对的数据明细"])


class WorkflowDraftIn(BaseModel):
    model_config = ConfigDict(extra="forbid", str_strip_whitespace=True)

    name: str = Field(min_length=1, max_length=128, description="工作流草稿名称", examples=["两步对账"])
    steps: list[WorkflowStepIn] = Field(
        min_length=1,
        max_length=20,
        description="按执行顺序排列的智能体步骤",
        examples=[
            [
                {
                    "agent_id": 1,
                    "task": "整理需要核对的数据明细",
                },
            ],
        ],
    )


class WorkflowVersionIn(BaseModel):
    model_config = ConfigDict(extra="forbid")

    expected_version: int = Field(ge=1, strict=True, description="客户端读取到的草稿版本", examples=[1])


class WorkflowEditIn(WorkflowDraftIn, WorkflowVersionIn):
    pass


class WorkflowExecuteIn(BaseModel):
    model_config = ConfigDict(extra="forbid", str_strip_whitespace=True)

    published_version: int = Field(ge=1, strict=True, description="指定执行的发布版本", examples=[1])
    request_id: UUID = Field(description="重试同一次执行时复用的请求 ID", examples=["550e8400-e29b-41d4-a716-446655440000"])
    input: str = Field(min_length=1, max_length=28000, description="本次工作流需要处理的用户需求", examples=["核对本月明细并说明差异"])
