# -*- coding: utf-8 -*-
"""统一对话会话、原生提交与消息游标分页接口契约（v2）。"""

from collections.abc import Mapping
from typing import Annotated, Any

from pydantic import BaseModel, ConfigDict, Field, StrictInt, StringConstraints, ValidationError, model_validator

from app.core.context_budget import MAX_RUN_INPUT_CHARS
from app.core.enums.agent import AgentWorkspaceMode
from app.core.enums.artifact import ArtifactOrigin, ArtifactVisibility
from app.core.enums.common import MessageRole
from app.core.enums.model import ModelThinkingMode
from app.core.enums.run import InterruptKind, RunExecutionMode, RunState, RunTriggerSource, TaskIntentKind as TaskIntentKind
from app.core.enums.tool import SessionApprovalMode
from app.core.http import UtcDatetime
from app.core.settings import MAX_UPLOAD_FILES
from app.schemas.artifact import (
    ArtifactAnnotationIn,
    ArtifactAnnotationOut,
    ArtifactId,
    ArtifactReferenceOut,
    GeneratedArtifactReferenceOut,
)
from app.schemas.task_list import TaskListSnapshotOut

SessionTitle = Annotated[str, StringConstraints(strip_whitespace=True, min_length=1, max_length=128)]
PositiveId = Annotated[StrictInt, Field(gt=0)]


def _validate_attachments(artifact_ids: list[str], context_artifact_ids: list[str]) -> None:
    if len(set(artifact_ids)) != len(artifact_ids):
        raise ValueError("消息附件不可重复")
    ctx_set = set(context_artifact_ids)
    if len(ctx_set) != len(context_artifact_ids) or not ctx_set <= set(artifact_ids):
        raise ValueError("模型上下文附件必须是未重复的消息附件")


class SessionCreateIn(BaseModel):
    model_config = ConfigDict(extra="forbid")
    model_id: PositiveId | None = Field(default=None, description="对话初始模型 ID", examples=[1, None])
    title: SessionTitle = Field(default="新对话", description="会话标题", examples=["产品需求讨论"])
    project_id: str | None = Field(default=None, max_length=36, description="所属项目工作区 ID", examples=["550e8400-e29b-41d4-a716-446655440000", None])
    agent_id: PositiveId | None = Field(default=None, description="绑定的智能体 ID", examples=[1, None])


class SessionUpdateIn(BaseModel):
    model_config = ConfigDict(extra="forbid")
    title: SessionTitle | None = Field(default=None, description="新会话标题", examples=["需求评审"])
    archived: bool | None = Field(default=None, description="是否归档", examples=[True])
    model_id: PositiveId | None = Field(default=None, description="切换后续轮次使用的模型 ID", examples=[2])
    project_id: str | None = Field(default=None, max_length=36, description="移动所属项目工作区 ID", examples=["550e8400-e29b-41d4-a716-446655440000", None])


class SessionApprovalToolOut(BaseModel):
    tool_id: int = Field(gt=0, description="已允许的 MCP 工具 ID", examples=[1])
    tool_version: int = Field(ge=1, description="授权时固定的 MCP 连接版本", examples=[1])
    name: str = Field(description="已允许工具展示名称", examples=["浏览器点击"])


class SessionApprovalPolicyOut(BaseModel):
    mode: SessionApprovalMode = Field(default=SessionApprovalMode.ASK, description="会话放行模式", examples=["ask"])
    version: int = Field(default=1, ge=1, description="放行策略并发版本", examples=[1])
    tools: list[SessionApprovalToolOut] = Field(default_factory=list, description="已确认工具集合", examples=[[]])
    allow_all_available: bool = Field(default=True, description="是否允许授予全部允许", examples=[True])
    force_approval: bool = Field(default=False, description="是否强制全部 MCP 调用审批", examples=[False])


class SessionOut(BaseModel):
    model_config = ConfigDict(from_attributes=True, populate_by_name=True)
    id: str = Field(description="会话 ID", examples=["550e8400-e29b-41d4-a716-446655440000"])
    project_id: str | None = Field(default=None, description="所属项目工作区 ID", examples=["550e8400-e29b-41d4-a716-446655440000", None])
    project_name: str | None = Field(default=None, description="所属项目工作区名称", examples=["产品研发工作区", None])
    agent_id: int | None = Field(default=None, description="所属智能体 ID", examples=[1, None])
    agent_name: str | None = Field(default=None, description="所属智能体展示名称", examples=["Leader Agent", None])
    source_session_id: str | None = Field(default=None, description="分支来源会话 ID", examples=[None])
    source_run_id: str | None = Field(default=None, description="分支所选运行 ID", examples=[None])
    source_checkpoint_id: str | None = Field(default=None, description="分支所选检查点 ID", examples=[None])
    thread_id: str = Field(description="专属检查点线程 ID", examples=["550e8400-e29b-41d4-a716-446655440000"])
    model_id: int | None = Field(description="会话当前模型 ID", examples=[1])
    title: str = Field(description="会话标题", examples=["产品需求讨论"])
    archived: bool = Field(description="是否已归档", examples=[False])
    version: int = Field(description="乐观锁版本号", examples=[1])
    last_reply_preview: str | None = Field(default=None, description="最近一次助手回复摘要预览", examples=["已完成账单核对。", None])
    topic_digest: dict[str, Any] | None = Field(default=None, validation_alias="topic_digest_json", description="会话结构化进展摘要", examples=[None])
    approval_policy: SessionApprovalPolicyOut = Field(default_factory=SessionApprovalPolicyOut, description="会话 MCP 放行策略", examples=[{}])
    created_at: UtcDatetime = Field(validation_alias="create_time", description="创建时间（UTC）", examples=["2026-10-26T14:00:00Z"])
    updated_at: UtcDatetime = Field(validation_alias="update_time", description="更新时间（UTC）", examples=["2026-10-26T14:00:00Z"])


class SessionPageOut(BaseModel):
    items: list[SessionOut] = Field(description="当前页会话", examples=[[]])
    total: int = Field(ge=0, description="符合条件的会话总数", examples=[1])
    page: int = Field(ge=1, description="页码", examples=[1])
    page_size: int = Field(ge=1, description="每页数量", examples=[20])


class SessionCancelOut(BaseModel):
    """会话级并发取消墓碑与批量止血结果。"""

    session_id: str = Field(description="被取消的会话 ID", examples=["550e8400-e29b-41d4-a716-446655440000"])
    cancel_epoch: int = Field(ge=0, description="更新后的取消墓碑世代号", examples=[1])
    cancelled_at: UtcDatetime = Field(description="取消生效时间（UTC）", examples=["2026-12-17T15:00:00Z"])
    cancelled_main_run_ids: list[str] = Field(default_factory=list, description="被取消的主运行 ID 列表", examples=[[]])
    cancelled_subagent_run_ids: list[str] = Field(default_factory=list, description="被级联取消的子代理运行 ID 列表", examples=[[]])
    expired_inbox_count: int = Field(ge=0, description="批量作废的未消费收件箱事件条数", examples=[4])
    active_cancelling_count: int = Field(ge=0, description="正处于优雅收尾的运行数量", examples=[2])


class SessionRewindIn(BaseModel):
    model_config = ConfigDict(extra="forbid")
    before_run_id: str = Field(min_length=1, max_length=36, description="要撤回的起始主运行 ID", examples=["550e8400-e29b-41d4-a716-446655440000"])


class SessionRewindOut(BaseModel):
    session: SessionOut = Field(description="回退后的会话对象", examples=[{}])
    rewound_run_ids: list[str] = Field(default_factory=list, description="被软删除的主运行 ID 列表", examples=[[]])
    rewound_child_run_ids: list[str] = Field(default_factory=list, description="被软删除的子代理运行 ID 列表", examples=[[]])
    restored_checkpoint_id: str | None = Field(default=None, description="回拨后的检查点 ID", examples=["ckpt-001", None])
    workspace_preserved: bool = Field(default=True, description="是否保留沙箱工作区文件", examples=[True])


class CanonicalTaskIntent(BaseModel):
    """规范化会话任务操作意图。"""

    model_config = ConfigDict(extra="forbid", frozen=True)
    mode: TaskIntentKind = Field(description="意图类别：continue/start_new/resume", examples=["continue"])
    resume_task_id: str | None = Field(default=None, description="目标历史任务 ID", examples=["task-550e8400e29b", None])

    @model_validator(mode="after")
    def _validate_mode_and_target(self) -> "CanonicalTaskIntent":
        if self.mode == TaskIntentKind.RESUME:
            cleaned = (self.resume_task_id or "").strip()
            if not cleaned:
                raise ValueError("mode=resume 时必须提供有效的 resume_task_id")
            object.__setattr__(self, "resume_task_id", cleaned)
        elif self.resume_task_id is not None:
            raise ValueError("非 resume 模式不可携带 resume_task_id")
        return self

    def to_event_dict(self) -> dict[str, Any]:
        return {"mode": self.mode.value, **({"resume_task_id": self.resume_task_id} if self.resume_task_id else {})}

    @classmethod
    def from_submission(cls, *, start_new_task: bool = False, resume_task_id: str | None = None) -> "CanonicalTaskIntent":
        if resume_task_id is not None:
            if not (cleaned := resume_task_id.strip()):
                raise ValueError("resume_task_id 不能为空白字符串")
            if start_new_task:
                raise ValueError("resume_task_id 与 start_new_task 不能同时指定")
            return cls(mode=TaskIntentKind.RESUME, resume_task_id=cleaned)
        return cls(mode=TaskIntentKind.START_NEW if start_new_task else TaskIntentKind.CONTINUE)

    @classmethod
    def from_event_dict(cls, raw: Any) -> "CanonicalTaskIntent | None":
        if not isinstance(raw, Mapping) or not isinstance(raw.get("mode"), str):
            return None
        try:
            return cls.model_validate(dict(raw))
        except ValidationError:
            return None


class SessionRunSubmitIn(BaseModel):
    """领域原生会话运行提交请求体。"""

    model_config = ConfigDict(extra="forbid")
    input_text: str = Field(default="", min_length=0, max_length=MAX_RUN_INPUT_CHARS, description="本轮用户输入（携带批注时可为空）", examples=["请总结需求"])
    model_id: PositiveId | None = Field(default=None, description="预期会话模型 ID", examples=[1, None])
    require_mcp_approval: bool = Field(default=False, strict=True, description="是否要求全部 MCP 工具审批", examples=[False])
    artifact_ids: list[ArtifactId] = Field(default_factory=list, max_length=MAX_UPLOAD_FILES, description="引用的已上传私有文件 ID", examples=[[]])
    context_artifact_ids: list[ArtifactId] = Field(default_factory=list, max_length=MAX_UPLOAD_FILES, description="进入上下文的附件 ID", examples=[[]])
    annotations: list[ArtifactAnnotationIn] = Field(default_factory=list, max_length=50, description="本轮附带的交付物结构化批注列表", examples=[[]])
    thinking_mode: ModelThinkingMode | None = Field(default=None, description="思考模式覆盖", examples=["auto", None])
    skill_ids: list[PositiveId] = Field(default_factory=list, max_length=32, description="临时挂载的 Skill ID 列表", examples=[[]])
    mentioned_agent_ids: list[PositiveId] = Field(default_factory=list, max_length=8, description="显式 @ 的专职智能体 ID 列表", examples=[[]])
    resume_task_id: str | None = Field(default=None, min_length=1, max_length=128, description="显式恢复的历史任务 ID", examples=["task-550e8400e29b", None])
    start_new_task: bool = Field(default=False, strict=True, description="是否开启全新独立任务", examples=[False, True])

    @model_validator(mode="after")
    def _validate(self) -> "SessionRunSubmitIn":
        if not self.input_text.strip() and not self.annotations:
            raise ValueError("请输入内容或至少添加一条交付物批注")
        _validate_attachments(self.artifact_ids, self.context_artifact_ids)
        self.resume_task_id = CanonicalTaskIntent.from_submission(start_new_task=self.start_new_task, resume_task_id=self.resume_task_id).resume_task_id
        self.skill_ids = list(dict.fromkeys(self.skill_ids))
        self.mentioned_agent_ids = list(dict.fromkeys(self.mentioned_agent_ids))
        return self

    def canonical_task_intent(self) -> CanonicalTaskIntent:
        return CanonicalTaskIntent.from_submission(start_new_task=self.start_new_task, resume_task_id=self.resume_task_id)


class SessionRunCreateIn(SessionRunSubmitIn):
    """内部建 Run 参数结构。"""

    expected_session_version: int | None = Field(default=None, ge=1, strict=True, description="预期会话版本号", examples=[1])
    request_key: str = Field(min_length=1, max_length=128, description="本轮提交幂等键", examples=["session-001"])


class SubagentRunSubmitIn(BaseModel):
    """用户在子代理线程内直接发起新一轮对话的提交请求体。"""

    model_config = ConfigDict(extra="forbid")
    input_text: str = Field(
        default="", min_length=0, max_length=MAX_RUN_INPUT_CHARS, description="补充指令或提问内容（携带批注时可为空）", examples=["请核查不可抗力条款"]
    )
    require_mcp_approval: bool = Field(default=False, strict=True, description="是否要求全部 MCP 调用审批", examples=[False])
    artifact_ids: list[ArtifactId] = Field(default_factory=list, max_length=MAX_UPLOAD_FILES, description="引用的已上传私有文件 ID", examples=[[]])
    context_artifact_ids: list[ArtifactId] = Field(default_factory=list, max_length=MAX_UPLOAD_FILES, description="进入上下文的附件 ID", examples=[[]])
    annotations: list[ArtifactAnnotationIn] = Field(default_factory=list, max_length=50, description="本轮附带的交付物结构化批注列表", examples=[[]])
    thinking_mode: ModelThinkingMode | None = Field(default=None, description="思考模式覆盖", examples=["auto", None])

    @model_validator(mode="after")
    def _validate(self) -> "SubagentRunSubmitIn":
        if not self.input_text.strip() and not self.annotations:
            raise ValueError("请输入内容或至少添加一条交付物批注")
        _validate_attachments(self.artifact_ids, self.context_artifact_ids)
        return self


class SubagentRunSummaryOut(BaseModel):
    model_config = ConfigDict(populate_by_name=True)
    id: str = Field(description="子代理运行 ID", examples=["550e8400-e29b-41d4-a716-446655440001"])
    thread_id: str = Field(description="子代理线程 ID", examples=["550e8400-e29b-41d4-a716-446655440099"])
    agent_id: int | None = Field(default=None, description="专职 Agent ID", examples=[2, None])
    agent_name: str | None = Field(default=None, description="智能体或临时角色名", examples=["法务审查专家"])
    display_name: str | None = Field(default=None, description="委派任务标题", examples=["审查合同条款"])
    workspace_mode: AgentWorkspaceMode = Field(default=AgentWorkspaceMode.SHARED, description="工作区隔离模式", examples=["isolated"])
    trigger_source: RunTriggerSource = Field(default=RunTriggerSource.DELEGATION, description="轮次发起源", examples=["delegation"])
    execution_mode: RunExecutionMode = Field(default=RunExecutionMode.SYNC, description="执行模式", examples=["sync"])
    state: RunState = Field(description="子运行当前状态", examples=["completed"])
    failure_code: str | None = Field(default=None, description="脱敏故障类别", examples=[None])
    interrupt_kind: InterruptKind | None = Field(default=None, description="挂起中的中断类型", examples=[None])
    answer: str = Field(default="", description="最终可见交付正文", examples=["已完成条款核查。"])
    partial_content: str = Field(default="", description="终态前已公开正文", examples=[""])
    reasoning_content: str = Field(default="", description="公开思考过程", examples=[""])
    artifacts: list[GeneratedArtifactReferenceOut] = Field(default_factory=list, description="生成的交付产物", examples=[[]])
    created_at: UtcDatetime = Field(validation_alias="create_time", description="创建时间（UTC）", examples=["2026-10-26T14:00:00Z"])
    started_at: UtcDatetime | None = Field(default=None, description="首次执行时间（UTC）", examples=["2026-10-26T14:00:01Z", None])
    finished_at: UtcDatetime | None = Field(default=None, description="终态时间（UTC）", examples=["2026-10-26T14:00:12Z"])
    elapsed_ms: int | None = Field(default=None, ge=0, description="总耗时（毫秒）", examples=[11000, None])


class SubagentThreadSummaryOut(BaseModel):
    model_config = ConfigDict(populate_by_name=True)
    thread_id: str = Field(description="子代理线程 ID", examples=["550e8400-e29b-41d4-a716-446655440099"])
    session_id: str = Field(description="所属主会话 ID", examples=["550e8400-e29b-41d4-a716-446655440000"])
    agent_id: int | None = Field(default=None, description="专职 Agent ID", examples=[2, None])
    agent_name: str | None = Field(default=None, description="智能体或临时角色名", examples=["法务审查专家"])
    display_name: str | None = Field(default=None, description="子代理任务标题", examples=["审查合同条款"])
    workspace_mode: AgentWorkspaceMode = Field(default=AgentWorkspaceMode.SHARED, description="工作区隔离模式", examples=["isolated"])
    latest_run_id: str = Field(description="最近子运行 ID", examples=["550e8400-e29b-41d4-a716-446655440002"])
    latest_state: RunState = Field(description="最近子运行状态", examples=["completed"])
    latest_failure_code: str | None = Field(default=None, description="最近脱敏故障类别", examples=[None])
    interrupt_kind: InterruptKind | None = Field(default=None, description="挂起中的中断类型", examples=[None])
    pending_interrupt_id: str | None = Field(default=None, description="挂起中的中断 ID", examples=[None])
    turn_count: int = Field(default=1, ge=1, description="线程总轮次数", examples=[2])
    user_turn_count: int = Field(default=0, ge=0, description="用户直聊轮次数", examples=[1])
    latest_trigger_source: RunTriggerSource = Field(default=RunTriggerSource.DELEGATION, description="最近发起源", examples=["delegation"])
    execution_mode: RunExecutionMode = Field(default=RunExecutionMode.SYNC, description="最近执行模式", examples=["sync"])
    pending_main_sync_count: int = Field(default=0, ge=0, description="待同步回主对话轮次数", examples=[1])
    latest_deliverables: list[GeneratedArtifactReferenceOut] = Field(default_factory=list, description="最新交付产物列表", examples=[[]])
    latest_answer: str = Field(default="", description="最近可见答复摘要", examples=["已完成条款核查。"])
    created_at: UtcDatetime = Field(description="创建时间（UTC）", examples=["2026-10-26T14:00:00Z"])
    updated_at: UtcDatetime = Field(description="最近更新时间（UTC）", examples=["2026-10-26T14:01:00Z"])
    finished_at: UtcDatetime | None = Field(default=None, description="最近终态时间（UTC）", examples=["2026-10-26T14:01:00Z"])


class SubagentThreadTurnOut(BaseModel):
    model_config = ConfigDict(populate_by_name=True)
    run_id: str = Field(description="本轮子运行 ID", examples=["550e8400-e29b-41d4-a716-446655440001"])
    parent_run_id: str | None = Field(default=None, description="关联的主运行 ID", examples=["550e8400-e29b-41d4-a716-446655440000"])
    trigger_source: RunTriggerSource = Field(default=RunTriggerSource.DELEGATION, description="本轮发起源", examples=["delegation"])
    state: RunState = Field(description="本轮运行状态", examples=["completed"])
    failure_code: str | None = Field(default=None, description="脱敏故障类别", examples=[None])
    interrupt_kind: InterruptKind | None = Field(default=None, description="挂起中断类型", examples=[None])
    pending_interrupt_id: str | None = Field(default=None, description="挂起中断 ID", examples=[None])
    input_text: str = Field(default="", description="本轮输入内容", examples=["请核查违约金条款"])
    answer: str = Field(default="", description="本轮最终可见答复", examples=["已核查第 8 条违约金上限。"])
    partial_content: str = Field(default="", description="终态前公开正文片段", examples=[""])
    reasoning_content: str = Field(default="", description="公开思考正文", examples=[""])
    task_list: TaskListSnapshotOut | None = Field(default=None, description="动态任务清单快照", examples=[None])
    attachments: list[ArtifactReferenceOut] = Field(default_factory=list, description="引用附件", examples=[[]])
    annotations: list[ArtifactAnnotationOut] = Field(default_factory=list, description="本轮附带的交付物结构化批注列表", examples=[[]])
    artifacts: list[GeneratedArtifactReferenceOut] = Field(default_factory=list, description="生成产物", examples=[[]])
    frames: list[dict[str, Any]] = Field(default_factory=list, description="AG-UI 过程事件帧", examples=[[]])
    event_seq: int = Field(default=0, ge=0, description="最新源事件序号", examples=[12])
    created_at: UtcDatetime = Field(description="创建时间（UTC）", examples=["2026-10-26T14:00:00Z"])
    started_at: UtcDatetime | None = Field(default=None, description="首次执行时间（UTC）", examples=["2026-10-26T14:00:01Z", None])
    finished_at: UtcDatetime | None = Field(default=None, description="终态时间（UTC）", examples=["2026-10-26T14:00:12Z"])
    elapsed_ms: int | None = Field(default=None, ge=0, description="总耗时（毫秒）", examples=[11000, None])


class SubagentThreadDetailOut(BaseModel):
    model_config = ConfigDict(populate_by_name=True)
    thread_id: str = Field(description="子代理线程 ID", examples=["550e8400-e29b-41d4-a716-446655440099"])
    session_id: str = Field(description="所属主会话 ID", examples=["550e8400-e29b-41d4-a716-446655440000"])
    agent_id: int | None = Field(default=None, description="专职 Agent ID", examples=[2, None])
    agent_name: str | None = Field(default=None, description="智能体或临时角色名", examples=["法务审查专家"])
    display_name: str | None = Field(default=None, description="子代理任务标题", examples=["审查合同条款"])
    workspace_mode: AgentWorkspaceMode = Field(default=AgentWorkspaceMode.SHARED, description="工作区隔离模式", examples=["isolated"])
    latest_state: RunState = Field(description="最近一轮状态", examples=["completed"])
    latest_run_id: str = Field(description="最近一轮运行 ID", examples=["550e8400-e29b-41d4-a716-446655440002"])
    execution_mode: RunExecutionMode = Field(default=RunExecutionMode.SYNC, description="最近执行模式", examples=["sync"])
    pending_main_sync_count: int = Field(default=0, ge=0, description="待同步回主对话轮次数", examples=[0])
    interrupt_kind: InterruptKind | None = Field(default=None, description="挂起中断类型", examples=[None])
    pending_interrupt_id: str | None = Field(default=None, description="挂起中断 ID", examples=[None])
    main_run_active: bool = Field(default=False, description="主会话是否存在进行中的主运行", examples=[False])
    can_steer: bool = Field(default=False, description="是否可追加中途引导", examples=[False])
    can_send_message: bool = Field(default=True, description="是否可直接发起新一轮对话", examples=[True])
    turns: list[SubagentThreadTurnOut] = Field(default_factory=list, description="完整子代理轮次列表", examples=[[]])


class MentionedAgentOut(BaseModel):
    id: int = Field(description="被 @ 指定的专职智能体 ID", examples=[2])
    name: str = Field(description="被 @ 指定的专职智能体名称", examples=["财务助手"])


class SessionMessageOut(BaseModel):
    model_config = ConfigDict(from_attributes=True, populate_by_name=True)
    id: str = Field(description="消息游标标识", examples=["12"])
    run_id: str | None = Field(default=None, description="所属运行 ID", examples=["550e8400-e29b-41d4-a716-446655440000"])
    inherited: bool = Field(default=False, description="是否为继承的历史消息", examples=[False])
    trigger_source: RunTriggerSource | None = Field(default=None, description="运行触发来源", examples=[RunTriggerSource.USER, None])
    agent_id: int | None = Field(default=None, description="执行智能体 ID", examples=[2, None])
    agent_name: str | None = Field(default=None, description="执行智能体名称", examples=["法务审查专家", None])
    handoff_from_run_id: str | None = Field(default=None, description="受控转交来源运行 ID", examples=[None])
    handoff_from_agent_name: str | None = Field(default=None, description="受控转交来源智能体名称", examples=[None])
    handoff_reason: str | None = Field(default=None, description="受控转交原因", examples=[None])
    model_id: int | None = Field(default=None, description="实际使用模型 ID", examples=[1])
    model_name: str | None = Field(default=None, description="模型名称", examples=["本地模型"])
    provider_name: str | None = Field(default=None, description="供应商名称", examples=["本地 vLLM"])
    role: MessageRole = Field(description="消息角色", examples=["assistant"])
    content: str = Field(description="消息正文", examples=["已整理需求"])
    reasoning_content: str = Field(default="", description="公开思考文本", examples=[""])
    partial_content: str = Field(default="", description="未完成正文", examples=[""])
    run_state: RunState | None = Field(default=None, description="轮次状态", examples=["completed"])
    failure_code: str | None = Field(default=None, description="脱敏故障类别", examples=[None])
    task_list: TaskListSnapshotOut | None = Field(default=None, description="动态任务清单快照", examples=[None])
    subagents: list[SubagentRunSummaryOut] = Field(default_factory=list, description="子代理运行摘要列表", examples=[[]])
    mentioned_agents: list[MentionedAgentOut] = Field(default_factory=list, description="本轮 @ 指定的智能体列表", examples=[[]])
    created_at: UtcDatetime | None = Field(default=None, validation_alias="create_time", description="创建时间（UTC）", examples=["2026-10-26T14:00:00Z"])
    run_started_at: UtcDatetime | None = Field(default=None, description="运行开始时间（UTC）", examples=[None])
    run_finished_at: UtcDatetime | None = Field(default=None, description="运行结束时间（UTC）", examples=[None])
    elapsed_ms: int | None = Field(default=None, ge=0, description="运行总耗时（毫秒）", examples=[84000, None])
    attachments: list[ArtifactReferenceOut] = Field(default_factory=list, description="上传文件附件", examples=[[]])
    annotations: list[ArtifactAnnotationOut] = Field(default_factory=list, description="消息附带的交付物结构化批注列表", examples=[[]])
    artifacts: list[GeneratedArtifactReferenceOut] = Field(default_factory=list, description="助手生成产物", examples=[[]])


class SessionMessagesPageOut(BaseModel):
    items: list[SessionMessageOut] = Field(description="当前页公开消息列表", examples=[[]])
    next_cursor: str | None = Field(default=None, description="向前翻页游标", examples=["10", None])
    has_more: bool = Field(default=False, description="是否存在更早消息", examples=[False])
    inherited_message_count: int = Field(default=0, ge=0, description="继承历史消息条数", examples=[0])
    session_version: int = Field(ge=1, description="当前会话版本号", examples=[1])
    approval_policy: SessionApprovalPolicyOut = Field(default_factory=SessionApprovalPolicyOut, description="会话 MCP 放行策略", examples=[{}])


class SessionFileOut(BaseModel):
    """会话级统一文件总览条目。"""

    artifact_id: str = Field(description="文件唯一 ID", examples=["550e8400-e29b-41d4-a716-446655440000"])
    filename: str = Field(description="展示文件名", examples=["番茄时钟产品设计方案.md"])
    media_type: str = Field(description="媒体类型", examples=["text/markdown"])
    byte_size: int = Field(ge=0, description="文件字节数", examples=[18523])
    source: ArtifactOrigin = Field(description="文件来源", examples=["generated"])
    visibility: ArtifactVisibility = Field(default=ArtifactVisibility.DELIVERABLE, description="可见范围", examples=["deliverable"])
    available: bool = Field(default=True, description="是否可供预览下载", examples=[True])
    run_id: str | None = Field(default=None, description="关联运行 ID", examples=["550e8400-e29b-41d4-a716-446655440001"])
    producer_name: str | None = Field(default=None, description="产出者或上传者名称", examples=["产品经理"])
    producer_thread_id: str | None = Field(default=None, description="子代理线程 ID", examples=[None])
    version_count: int = Field(default=1, ge=1, description="同名文件历史版本数", examples=[2])
    created_at: UtcDatetime = Field(description="最新版本创建时间（UTC）", examples=["2026-12-12T04:00:00Z"])
