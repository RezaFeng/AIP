# -*- coding: utf-8 -*-
"""统一对话（普通会话与多 Agent 委派）接口结构。"""

from datetime import datetime
from typing import Annotated
from uuid import UUID

from pydantic import BaseModel, ConfigDict, Field, StrictInt, StringConstraints, model_validator

from app.core.enums.common import MessageRole
from app.core.enums.model import ModelCapability
from app.core.enums.run import InterruptKind, RunState, SessionModelReason
from app.core.enums.tool import SessionApprovalMode
from app.schemas.artifact import ArtifactId, ArtifactReferenceOut, GeneratedArtifactReferenceOut
from app.schemas.run import RunCallOut, RunMetricsOut, RunOut
from app.schemas.task_list import TaskListSnapshotOut


SessionTitle = Annotated[str, StringConstraints(strip_whitespace=True, min_length=1, max_length=128)]
PositiveId = Annotated[StrictInt, Field(gt=0)]


class SessionCreateIn(BaseModel):
    model_config = ConfigDict(extra="forbid")

    model_id: PositiveId | None = Field(default=None, description="对话初始模型 ID；省略时跟随平台默认主控智能体或平台默认模型", examples=[1, None])
    title: SessionTitle = Field(default="新对话", description="会话标题", examples=["产品需求讨论"])


class SessionBranchIn(BaseModel):
    model_config = ConfigDict(extra="forbid")

    branch_id: UUID = Field(description="客户端生成的分支会话 UUID；同一次创建重试沿用", examples=["550e8400-e29b-41d4-a716-446655440000"])


class SessionUpdateIn(BaseModel):
    model_config = ConfigDict(extra="forbid")

    expected_version: int = Field(ge=1, description="本次修改读取到的版本号", examples=[1])
    title: SessionTitle | None = Field(default=None, description="新会话标题", examples=["需求评审"])
    archived: bool | None = Field(default=None, description="是否归档；可取消归档", examples=[True])
    model_id: PositiveId | None = Field(default=None, description="切换会话后续轮次使用的模型；不修改 Agent 默认模型", examples=[2])


class SessionApprovalToolOut(BaseModel):
    tool_id: int = Field(gt=0, description="已允许的 MCP 工具 ID", examples=[1])
    tool_version: int = Field(ge=1, description="授权时固定的工具版本；版本变化后须重新确认", examples=[1])
    name: str = Field(description="已允许工具的展示名称", examples=["浏览器点击"])


class SessionApprovalPolicyOut(BaseModel):
    mode: SessionApprovalMode = Field(default=SessionApprovalMode.ASK, description="会话放行模式，全部允许仅覆盖授权时的工具集合", examples=["ask"])
    version: int = Field(default=1, ge=1, description="会话放行策略的独立并发版本", examples=[1])
    tools: list[SessionApprovalToolOut] = Field(default_factory=list, description="已确认的固定工具集合，不自动包含新增工具或版本", examples=[[]])
    allow_all_available: bool = Field(default=True, description="部署是否允许授予本对话全部允许", examples=[True])
    force_approval: bool = Field(default=False, description="部署是否强制全部 MCP 调用审批", examples=[False])


class SessionOut(BaseModel):
    model_config = ConfigDict(from_attributes=True)

    id: str = Field(description="会话 ID", examples=["550e8400-e29b-41d4-a716-446655440000"])
    agent_id: int | None = Field(default=None, description="所属智能体 ID；空值表示通用对话", examples=[1, None])
    agent_name: str | None = Field(default=None, description="所属智能体展示名称；通用对话为空", examples=["财务助手", None])
    source_session_id: str | None = Field(default=None, description="分支来源会话 ID", examples=["550e8400-e29b-41d4-a716-446655440000"])
    source_run_id: str | None = Field(default=None, description="分支所选运行 ID", examples=["550e8400-e29b-41d4-a716-446655440001"])
    source_checkpoint_id: str | None = Field(default=None, description="分支所选检查点 ID", examples=["1f000001-0000-6000-8000-000000000001"])
    thread_id: str = Field(description="专属检查点线程 ID", examples=["550e8400-e29b-41d4-a716-446655440000"])
    model_id: int | None = Field(description="会话当前模型 ID；新会话继承 Agent 默认模型或通用默认模型", examples=[1])
    title: str = Field(description="会话标题", examples=["产品需求讨论"])
    archived: bool = Field(description="是否已归档", examples=[False])
    version: int = Field(description="会话版本号", examples=[1])
    approval_policy: SessionApprovalPolicyOut = Field(default_factory=SessionApprovalPolicyOut, description="当前会话 MCP 放行策略", examples=[{}])
    create_time: datetime = Field(description="创建时间", examples=["2026-10-26T22:00:00"])
    update_time: datetime = Field(description="更新时间", examples=["2026-10-26T22:00:00"])


class SessionAgentOptionOut(BaseModel):
    id: int = Field(description="智能体 ID", examples=[1])
    name: str = Field(description="智能体名称", examples=["财务助手"])
    description: str | None = Field(default=None, description="智能体描述", examples=["负责财务合规审核"])
    enabled: bool = Field(default=True, description="是否启用", examples=[True])
    selectable: bool = Field(default=True, description="默认模型与供应商当前是否可执行", examples=[True])
    reason: SessionModelReason | None = Field(default=None, description="不可选原因码", examples=[None])
    notice: str | None = Field(default=None, description="不可选原因说明", examples=[None])


class SessionModelOptionOut(BaseModel):
    id: int = Field(description="模型 ID", examples=[1])
    display_name: str = Field(description="模型名称", examples=["本地对话模型"])
    provider_name: str = Field(description="供应商名称", examples=["本地 Ollama"])
    verified_capabilities: list[ModelCapability] = Field(description="已验证的模型能力", examples=[["text", "tools"]])
    context_window: int | None = Field(description="模型上下文窗口", examples=[32768])
    selectable: bool = Field(description="是否满足当前对话的能力、窗口与预算要求", examples=[True])
    reason: SessionModelReason | None = Field(description="不可选原因码", examples=[None])
    notice: str | None = Field(description="不可选原因说明", examples=[None])


class SessionPageOut(BaseModel):
    items: list[SessionOut] = Field(description="当前页会话", examples=[[]])
    total: int = Field(description="符合条件的会话数量", examples=[1])
    page: int = Field(description="页码", examples=[1])
    page_size: int = Field(description="每页数量", examples=[20])


class SessionRunCreateIn(BaseModel):
    model_config = ConfigDict(extra="forbid")

    model_id: PositiveId | None = Field(default=None, description="预期会话模型；只校验选择，切换请使用修改会话接口", examples=[1])
    expected_session_version: int | None = Field(default=None, ge=1, strict=True, description="提交时读取的会话版本；幂等重试优先返回原运行", examples=[1])
    input_text: str = Field(min_length=1, max_length=32768, description="本轮用户输入", examples=["请总结需求"])
    request_key: str = Field(min_length=1, max_length=128, description="本轮提交幂等键", examples=["session-001"])
    require_mcp_approval: bool = Field(default=False, strict=True, description="本轮要求所有 MCP 工具审批，只能收紧所有者策略", examples=[True])
    artifact_ids: list[ArtifactId] = Field(
        default_factory=list,
        max_length=5,
        description="本轮引用的已上传私有文件 ID，按展示顺序排列",
        examples=[["550e8400-e29b-41d4-a716-446655440000"]],
    )
    context_artifact_ids: list[ArtifactId] = Field(
        default_factory=list,
        max_length=5,
        description="本轮需要模型读取的文本或图片附件 ID，必须属于 artifact_ids",
        examples=[["550e8400-e29b-41d4-a716-446655440000"]],
    )
    skill_ids: list[PositiveId] = Field(
        default_factory=list,
        max_length=32,
        description="本轮临时挂载的可见 Skill ID 列表，仅作用于当前 Run",
        examples=[[1, 2]],
    )
    mentioned_agent_ids: list[PositiveId] = Field(
        default_factory=list,
        max_length=8,
        description="用户本轮显式 @ 指定的专职智能体 ID 列表，主控须通过子代理委派执行",
        examples=[[2, 3]],
    )

    @model_validator(mode="after")
    def _validate_attachments_and_dedupe(self) -> "SessionRunCreateIn":
        if len(set(self.artifact_ids)) != len(self.artifact_ids):
            raise ValueError("消息附件不可重复")
        context_set = set(self.context_artifact_ids)
        if len(context_set) != len(self.context_artifact_ids) or not context_set <= set(self.artifact_ids):
            raise ValueError("模型上下文附件必须是未重复的消息附件")
        self.skill_ids = list(dict.fromkeys(self.skill_ids))
        self.mentioned_agent_ids = list(dict.fromkeys(self.mentioned_agent_ids))
        return self


class SessionMetricsOut(BaseModel):
    """整个会话所有轮次的累计时长和已报告用量。"""

    run_count: int = Field(ge=0, description="会话全部主轮次数，包含失败与取消", examples=[24])
    active_run_count: int = Field(ge=0, description="尚未结束的轮次数，用于界面持续计时", examples=[1])
    elapsed_ms: int = Field(ge=0, description="各轮提交至首次终态或统计时刻的耗时之和，排除轮次间空闲", examples=[123400])
    total_tokens: int | None = Field(ge=0, description="每轮累计已报告 Token 之和（含委派子代理）；非空会话完全未报告时为空", examples=[18234])
    missing_duration_runs: int = Field(ge=0, description="缺少终态事件而无法计算耗时的历史轮次数", examples=[0])
    calculated_at: datetime = Field(description="统计时间，采用带时区的服务器时间", examples=["2026-11-11T22:00:00+08:00"])


class SessionRunPageOut(BaseModel):
    items: list[RunOut] = Field(description="当前页运行", examples=[[]])
    total: int = Field(description="该会话运行总数", examples=[1])
    page: int = Field(description="页码", examples=[1])
    page_size: int = Field(description="每页数量", examples=[20])


class SubagentRunSummaryOut(BaseModel):
    """主轮次内嵌的委派子代理运行摘要。"""

    id: str = Field(description="子代理运行 ID", examples=["550e8400-e29b-41d4-a716-446655440001"])
    agent_id: int | None = Field(default=None, description="专职 Agent ID；临时动态子代理为空", examples=[2, None])
    agent_name: str | None = Field(default=None, description="专职 Agent 名称或临时子代理角色名", examples=["法务审查专家"])
    display_name: str | None = Field(default=None, description="委派任务标题或角色展示名", examples=["审查合同条款"])
    state: RunState = Field(description="子运行当前状态", examples=["completed"])
    failure_code: str | None = Field(default=None, description="脱敏故障类别", examples=[None])
    interrupt_kind: InterruptKind | None = Field(default=None, description="挂起中的中断类型", examples=[None])
    answer: str = Field(default="", description="子代理最终可见交付正文", examples=["已完成条款核查。"])
    partial_content: str = Field(default="", description="失败、超时或取消前已公开的正文", examples=[""])
    reasoning_content: str = Field(default="", description="子代理公开思考过程", examples=[""])
    metrics: RunMetricsOut | None = Field(default=None, description="子代理耗时与用量", examples=[None])
    calls: list[RunCallOut] = Field(default_factory=list, description="子代理公开调用记录", examples=[[]])
    artifacts: list[GeneratedArtifactReferenceOut] = Field(default_factory=list, description="子代理发布的生成产物", examples=[[]])
    create_time: datetime = Field(description="创建时间", examples=["2026-10-26T22:00:00"])
    finished_at: datetime | None = Field(default=None, description="终态时间", examples=["2026-10-26T22:00:12"])


class MentionedAgentOut(BaseModel):
    """用户消息中显式 @ 指定的专职智能体引用。"""

    id: int = Field(description="被 @ 指定的专职智能体 ID", examples=[2])
    name: str = Field(description="被 @ 指定的专职智能体名称", examples=["财务助手"])


class SessionMessageOut(BaseModel):
    model_config = ConfigDict(from_attributes=True)

    id: int = Field(description="消息游标 ID", examples=[1])
    run_id: str = Field(description="所属运行 ID", examples=["550e8400-e29b-41d4-a716-446655440000"])
    model_id: int | None = Field(default=None, description="该消息所属运行实际使用的模型 ID", examples=[1])
    model_name: str | None = Field(default=None, description="模型当前目录名称；目录不存在时仅保留 ID", examples=["本地模型"])
    provider_name: str | None = Field(default=None, description="模型供应商当前名称", examples=["本地 Ollama"])
    role: MessageRole = Field(description="消息角色", examples=["assistant"])
    content: str = Field(description="消息正文", examples=["已整理需求"])
    reasoning_content: str = Field(default="", description="本轮模型显式公开的思考文本，按事件顺序恢复；旧轮次可能为空", examples=["先核对输入资料。"])
    partial_content: str = Field(
        default="",
        description="失败、超时或取消前已公开的正文；仅展示，不作为完成回答或后续模型上下文",
        examples=["已检查第一节，尚未完成。"],
    )
    run_state: RunState | None = Field(default=None, description="消息所属轮次的当前状态，用于标识未完成内容", examples=["failed"])
    failure_code: str | None = Field(default=None, description="消息所属轮次的脱敏故障类别", examples=["model_output_limit_exceeded"])
    metrics: RunMetricsOut | None = Field(default=None, description="本轮耗时和累计已报告用量", examples=[None])
    task_list: TaskListSnapshotOut | None = Field(default=None, description="本轮动态任务清单最新快照", examples=[None])
    calls: list[RunCallOut] = Field(default_factory=list, description="消息所属运行实际调用的脱敏名称和状态；失败轮次可由用户消息恢复调用记录", examples=[[]])
    subagents: list[SubagentRunSummaryOut] = Field(default_factory=list, description="本轮委派的专职 Agent 或临时子代理运行摘要列表", examples=[[]])
    mentioned_agents: list[MentionedAgentOut] = Field(default_factory=list, description="用户本轮显式 @ 指定的专职智能体列表", examples=[[]])
    create_time: datetime = Field(description="消息创建时间", examples=["2026-10-26T22:00:00"])
    attachments: list[ArtifactReferenceOut] = Field(default_factory=list, description="用户消息引用的上传文件", examples=[[]])
    artifacts: list[GeneratedArtifactReferenceOut] = Field(default_factory=list, description="助手消息关联的生成产物", examples=[[]])


class SessionAttachmentCheckIn(BaseModel):
    """提交前按当前会话模型校验本轮附件。"""

    model_config = ConfigDict(extra="forbid")
    artifact_ids: list[ArtifactId] = Field(max_length=5, description="已上传的消息附件 ID", examples=[[]])
    context_artifact_ids: list[ArtifactId] = Field(max_length=5, description="进入模型上下文的附件 ID", examples=[[]])

    @model_validator(mode="after")
    def _validate_subset(self) -> "SessionAttachmentCheckIn":
        if len(set(self.artifact_ids)) != len(self.artifact_ids):
            raise ValueError("消息附件不可重复")
        context_set = set(self.context_artifact_ids)
        if len(context_set) != len(self.context_artifact_ids) or not context_set <= set(self.artifact_ids):
            raise ValueError("上下文文件须属于消息附件且不可重复")
        return self
