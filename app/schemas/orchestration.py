# -*- coding: utf-8 -*-
"""多 Agent 编排对话请求与中断处置 Schema。"""

from typing import Literal
from uuid import UUID

from pydantic import BaseModel, ConfigDict, Field

from app.core.enums.orchestration import OrchestrationMode
from app.core.enums.run import InterruptDecision
from app.core.enums.tool import SessionApprovalScope
from app.schemas.agent_session import ArtifactId
from app.schemas.ask_user import AskUserAnswerIn


class OrchestrationThreadCreateIn(BaseModel):
    model_config = ConfigDict(extra="forbid")

    id: UUID = Field(description="编排主对话 UUID", examples=["550e8400-e29b-41d4-a716-446655440000"])


class OrchestrationThreadUpdateIn(BaseModel):
    model_config = ConfigDict(extra="forbid", str_strip_whitespace=True)

    expected_version: int = Field(ge=1, strict=True, description="预期主对话版本", examples=[1])
    title: str | None = Field(default=None, min_length=1, max_length=128, description="新标题", examples=["研发日报讨论"])
    archived: bool | None = Field(default=None, description="是否归档", examples=[False])
    model_id: int | None = Field(default=None, gt=0, strict=True, description="主控与默认对话模型 ID", examples=[1])


class OrchestrationInterruptAction(BaseModel):
    model_config = ConfigDict(extra="forbid")

    action_id: str = Field(min_length=1, max_length=128, description="待审批动作 ID", examples=["act-001"])
    decision: Literal["approve", "reject", "stop"] = Field(description="单动作审批决定", examples=["approve"])


class OrchestrationInterruptIn(BaseModel):
    model_config = ConfigDict(extra="forbid")

    interrupt_id: UUID = Field(description="预期中断请求 ID", examples=["550e8400-e29b-41d4-a716-446655440000"])
    decision: InterruptDecision = Field(description="中断处置决定", examples=["approve"])
    decisions: list[OrchestrationInterruptAction] | None = Field(
        default=None,
        description="逐项决定列表",
        examples=[[{"action_id": "act-001", "decision": "approve"}]],
    )
    answer: AskUserAnswerIn | None = Field(default=None, description="用户提问中断的结构化回答", examples=[None])
    scope: SessionApprovalScope = Field(default=SessionApprovalScope.ONCE, description="会话放行范围", examples=["once"])


class OrchestrationDispatchIn(BaseModel):
    model_config = ConfigDict(extra="forbid", str_strip_whitespace=True)

    mode: Literal[OrchestrationMode.AUTO, OrchestrationMode.COLLABORATE, OrchestrationMode.MANUAL] = Field(
        description="主对话协同模式",
        examples=["auto"],
    )
    request_id: UUID = Field(description="本次请求的稳定 UUID", examples=["550e8400-e29b-41d4-a716-446655440000"])
    expected_version: int = Field(ge=1, strict=True, description="主对话并发版本", examples=[1])
    message: str = Field(min_length=1, max_length=32768, description="用户任务或问题", examples=["生成本月销售额明细"])
    agent_id: int | None = Field(default=None, gt=0, strict=True, description="指定成员模式下的智能体 ID", examples=[1])
    artifact_ids: list[ArtifactId] = Field(default_factory=list, max_length=5, description="本轮用户上传的附件", examples=[[]])
    context_artifact_ids: list[ArtifactId] = Field(default_factory=list, max_length=5, description="允许读取正文的附件", examples=[[]])
    member_ids: list[int] = Field(default_factory=list, description="协作可使用的参与者范围", examples=[[1, 2]])
    consult_all: bool = Field(default=False, description="向所有指定成员发送同一问题", examples=[True])
    resume_turn: int | None = Field(default=None, ge=1, strict=True, description="显式继续的原轮次", examples=[1])
    skill_ids: list[int] = Field(default_factory=list, max_length=32, description="本轮临时挂载的可见 Skill ID", examples=[[]])
