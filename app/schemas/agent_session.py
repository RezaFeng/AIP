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
from app.core.enums.run import (
    InterruptKind,
    RunExecutionMode,
    RunState,
    RunTriggerSource,
    TaskIntentKind as TaskIntentKind,
)
from app.core.enums.tool import SessionApprovalMode
from app.core.http import UtcDatetime
from app.core.settings import MAX_UPLOAD_FILES
from app.schemas.artifact import ArtifactId, ArtifactReferenceOut, GeneratedArtifactReferenceOut
from app.schemas.task_list import TaskListSnapshotOut

SessionTitle = Annotated[str, StringConstraints(strip_whitespace=True, min_length=1, max_length=128)]
PositiveId = Annotated[StrictInt, Field(gt=0)]


class SessionCreateIn(BaseModel):
    model_config = ConfigDict(extra="forbid")

    model_id: PositiveId | None = Field(default=None, description="对话初始模型 ID；省略时跟随项目默认模型、智能体默认模型或平台默认模型", examples=[1, None])
    title: SessionTitle = Field(default="新对话", description="会话标题", examples=["产品需求讨论"])
    project_id: str | None = Field(
        default=None,
        max_length=36,
        description="所属项目工作区 ID；留空表示默认工作区",
        examples=["550e8400-e29b-41d4-a716-446655440000", None],
    )
    agent_id: PositiveId | None = Field(default=None, description="指定对话绑定的智能体 ID；省略时按项目默认智能体或平台默认主控解析", examples=[1, None])


class SessionUpdateIn(BaseModel):
    model_config = ConfigDict(extra="forbid")

    title: SessionTitle | None = Field(default=None, description="新会话标题", examples=["需求评审"])
    archived: bool | None = Field(default=None, description="是否归档；可取消归档", examples=[True])
    model_id: PositiveId | None = Field(default=None, description="切换会话后续轮次使用的模型", examples=[2])
    project_id: str | None = Field(
        default=None,
        max_length=36,
        description="移动会话所属项目工作区 ID；显式传 null 移回默认工作区",
        examples=["550e8400-e29b-41d4-a716-446655440000", None],
    )


class SessionApprovalToolOut(BaseModel):
    tool_id: int = Field(gt=0, description="已允许的 MCP 工具 ID", examples=[1])
    tool_version: int = Field(ge=1, description="授权时固定的 MCP 连接版本", examples=[1])
    name: str = Field(description="已允许工具的展示名称", examples=["浏览器点击"])


class SessionApprovalPolicyOut(BaseModel):
    mode: SessionApprovalMode = Field(default=SessionApprovalMode.ASK, description="会话放行模式", examples=["ask"])
    version: int = Field(default=1, ge=1, description="会话放行策略的独立并发版本", examples=[1])
    tools: list[SessionApprovalToolOut] = Field(default_factory=list, description="已确认的固定工具集合", examples=[[]])
    allow_all_available: bool = Field(default=True, description="部署是否允许授予本对话全部允许", examples=[True])
    force_approval: bool = Field(default=False, description="部署是否强制全部 MCP 调用审批", examples=[False])


class SessionOut(BaseModel):
    model_config = ConfigDict(from_attributes=True, populate_by_name=True)

    id: str = Field(description="会话 ID", examples=["550e8400-e29b-41d4-a716-446655440000"])
    project_id: str | None = Field(default=None, description="所属项目工作区 ID；为空表示默认工作区", examples=["550e8400-e29b-41d4-a716-446655440000", None])
    project_name: str | None = Field(default=None, description="所属项目工作区名称；为空表示默认工作区", examples=["产品研发工作区", None])
    agent_id: int | None = Field(default=None, description="所属智能体 ID", examples=[1, None])
    agent_name: str | None = Field(default=None, description="所属智能体展示名称", examples=["Leader Agent", None])
    source_session_id: str | None = Field(default=None, description="分支来源会话 ID", examples=[None])
    source_run_id: str | None = Field(default=None, description="分支所选运行 ID", examples=[None])
    source_checkpoint_id: str | None = Field(default=None, description="分支所选检查点 ID", examples=[None])
    thread_id: str = Field(description="专属检查点线程 ID", examples=["550e8400-e29b-41d4-a716-446655440000"])
    model_id: int | None = Field(description="会话当前模型 ID", examples=[1])
    title: str = Field(description="会话标题", examples=["产品需求讨论"])
    archived: bool = Field(description="是否已归档", examples=[False])
    version: int = Field(description="会话并发乐观锁版本号", examples=[1])
    last_reply_preview: str | None = Field(
        default=None,
        description="会话最近一次助手回复摘要预览",
        examples=["已完成本月账单核对并汇总关键差异。", None],
    )
    topic_digest: dict[str, Any] | None = Field(
        default=None,
        validation_alias="topic_digest_json",
        description="会话结构化进展摘要投影（含目标、最新结论、关键产物与更新时间）",
        examples=[
            {
                "goal": "核对本月账单明细",
                "latest_conclusion": "已完成核对并输出汇总报告。",
                "key_artifacts": ["bill-summary.md"],
                "updated_at": "2026-12-16T08:00:00",
            },
            None,
        ],
    )
    approval_policy: SessionApprovalPolicyOut = Field(default_factory=SessionApprovalPolicyOut, description="当前会话 MCP 放行策略", examples=[{}])
    created_at: UtcDatetime = Field(validation_alias="create_time", description="创建时间（UTC）", examples=["2026-10-26T14:00:00Z"])
    updated_at: UtcDatetime = Field(validation_alias="update_time", description="更新时间（UTC）", examples=["2026-10-26T14:00:00Z"])


class SessionPageOut(BaseModel):
    items: list[SessionOut] = Field(description="当前页会话", examples=[[]])
    total: int = Field(ge=0, description="符合条件的会话数量", examples=[1])
    page: int = Field(ge=1, description="页码", examples=[1])
    page_size: int = Field(ge=1, description="每页数量", examples=[20])


class SessionCancelOut(BaseModel):
    """会话级结构化并发取消墓碑与批量止血结果。"""

    session_id: str = Field(description="被取消的会话 ID", examples=["550e8400-e29b-41d4-a716-446655440000"])
    cancel_epoch: int = Field(ge=0, description="更新后的会话取消墓碑世代号", examples=[1])
    cancelled_at: UtcDatetime = Field(description="本次会话取消生效时间（UTC）", examples=["2026-12-17T15:00:00Z"])
    cancelled_main_run_ids: list[str] = Field(
        default_factory=list,
        description="本次被取消或请求取消的顶层主运行 ID 列表",
        examples=[["550e8400-e29b-41d4-a716-446655440001"]],
    )
    cancelled_subagent_run_ids: list[str] = Field(
        default_factory=list,
        description="本次被级联取消或请求取消的全部同步/后台/排队子代理运行 ID 列表",
        examples=[["550e8400-e29b-41d4-a716-446655440002"]],
    )
    expired_inbox_count: int = Field(ge=0, description="本次批量作废的未消费会话收件箱事件条数", examples=[4])
    active_cancelling_count: int = Field(
        ge=0,
        description="已发送实时取消信号、正处于有界优雅收尾（cancel_requested）的运行数量",
        examples=[2],
    )


class SessionRewindIn(BaseModel):
    model_config = ConfigDict(extra="forbid")

    before_run_id: str = Field(
        min_length=1,
        max_length=36,
        description="要撤回的起始主运行 ID；该轮次及其之后的所有运行将被回退",
        examples=["550e8400-e29b-41d4-a716-446655440000"],
    )


class SessionRewindOut(BaseModel):
    session: SessionOut = Field(description="回退后的最新会话对象", examples=[{}])
    rewound_run_ids: list[str] = Field(
        default_factory=list,
        description="按时间正序被软删除的主运行 ID 列表",
        examples=[["550e8400-e29b-41d4-a716-446655440000"]],
    )
    rewound_child_run_ids: list[str] = Field(
        default_factory=list,
        description="随主运行一并软删除的子代理运行 ID 列表",
        examples=[[]],
    )
    restored_checkpoint_id: str | None = Field(
        default=None,
        description="会话回拨后的已提交检查点 ID",
        examples=["ckpt-001", None],
    )
    workspace_preserved: bool = Field(
        default=True,
        description="是否保留沙箱工作区文件与外部工具写操作",
        examples=[True],
    )


class CanonicalTaskIntent(BaseModel):
    """规范化会话任务操作意图，用于提交幂等契约固化与重放冲突核验。"""

    model_config = ConfigDict(extra="forbid", frozen=True)

    mode: TaskIntentKind = Field(description="任务操作意图类别：continue / start_new / resume", examples=["continue", "start_new", "resume"])
    resume_task_id: str | None = Field(
        default=None,
        description="仅当 mode=resume 时的目标历史任务 ID",
        examples=["task-550e8400e29b", None],
    )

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
        payload: dict[str, Any] = {"mode": self.mode.value}
        if self.resume_task_id is not None:
            payload["resume_task_id"] = self.resume_task_id
        return payload

    @classmethod
    def from_submission(
        cls,
        *,
        start_new_task: bool = False,
        resume_task_id: str | None = None,
    ) -> "CanonicalTaskIntent":
        if resume_task_id is not None:
            cleaned_tid = resume_task_id.strip()
            if not cleaned_tid:
                raise ValueError("resume_task_id 不能为空白字符串")
            if start_new_task:
                raise ValueError("resume_task_id 与 start_new_task 不能同时指定")
            return cls(mode=TaskIntentKind.RESUME, resume_task_id=cleaned_tid)
        if start_new_task:
            return cls(mode=TaskIntentKind.START_NEW)
        return cls(mode=TaskIntentKind.CONTINUE)

    @classmethod
    def from_event_dict(cls, raw: Any) -> "CanonicalTaskIntent | None":
        if not isinstance(raw, Mapping) or not all(isinstance(k, str) for k in raw):
            return None
        if "mode" not in raw or not isinstance(raw["mode"], str):
            return None
        if "resume_task_id" in raw and raw["resume_task_id"] is not None and not isinstance(raw["resume_task_id"], str):
            return None
        try:
            return cls.model_validate(dict(raw))
        except ValidationError:
            return None


class SessionRunSubmitIn(BaseModel):
    """领域原生会话运行提交请求体（幂等键与会话版本通过 Idempotency-Key / If-Match 请求头传递）。"""

    model_config = ConfigDict(extra="forbid")

    input_text: str = Field(min_length=1, max_length=MAX_RUN_INPUT_CHARS, description="本轮用户输入", examples=["请总结需求"])
    model_id: PositiveId | None = Field(default=None, description="预期会话模型 ID（仅校验，不隐式切换）", examples=[1, None])
    require_mcp_approval: bool = Field(default=False, strict=True, description="本轮要求所有 MCP 工具审批", examples=[False])
    artifact_ids: list[ArtifactId] = Field(default_factory=list, max_length=MAX_UPLOAD_FILES, description="本轮引用的已上传私有文件 ID", examples=[[]])
    context_artifact_ids: list[ArtifactId] = Field(default_factory=list, max_length=MAX_UPLOAD_FILES, description="进入本轮模型上下文的附件 ID", examples=[[]])
    thinking_mode: ModelThinkingMode | None = Field(
        default=None,
        description="本轮思考模式与强度覆盖；省略时跟随智能体默认配置（默认 auto）",
        examples=["auto", "disabled", "low", "medium", "high", None],
    )
    skill_ids: list[PositiveId] = Field(default_factory=list, max_length=32, description="本轮临时挂载的 Skill ID 列表", examples=[[]])
    mentioned_agent_ids: list[PositiveId] = Field(default_factory=list, max_length=8, description="本轮显式 @ 指定的专职智能体 ID 列表", examples=[[]])
    resume_task_id: str | None = Field(
        default=None,
        min_length=1,
        max_length=128,
        description="显式恢复本会话任务档案中的指定历史任务 ID（自动还原目标、约束、决策、证据与未完成 DAG 步骤）",
        examples=["task-550e8400e29b", None],
    )
    start_new_task: bool = Field(
        default=False,
        strict=True,
        description="设为 true 时显式开启全新独立任务，不继承会话中尚未结束的旧任务上下文",
        examples=[False, True],
    )

    @model_validator(mode="after")
    def _validate_attachments_and_dedupe(self) -> "SessionRunSubmitIn":
        if len(set(self.artifact_ids)) != len(self.artifact_ids):
            raise ValueError("消息附件不可重复")
        context_set = set(self.context_artifact_ids)
        if len(context_set) != len(self.context_artifact_ids) or not context_set <= set(self.artifact_ids):
            raise ValueError("模型上下文附件必须是未重复的消息附件")
        intent = CanonicalTaskIntent.from_submission(
            start_new_task=self.start_new_task,
            resume_task_id=self.resume_task_id,
        )
        self.resume_task_id = intent.resume_task_id
        self.skill_ids = list(dict.fromkeys(self.skill_ids))
        self.mentioned_agent_ids = list(dict.fromkeys(self.mentioned_agent_ids))
        return self

    def canonical_task_intent(self) -> CanonicalTaskIntent:
        """返回该提交请求的规范化任务操作意图（省略 start_new_task 与显式 start_new_task=false 等价为 continue）。"""
        return CanonicalTaskIntent.from_submission(
            start_new_task=self.start_new_task,
            resume_task_id=self.resume_task_id,
        )


class SessionRunCreateIn(SessionRunSubmitIn):
    """内部建 Run 参数结构（兼容 AG-UI 适配器与领域原生入口）。"""

    expected_session_version: int | None = Field(default=None, ge=1, strict=True, description="预期会话版本号", examples=[1])
    request_key: str = Field(min_length=1, max_length=128, description="本轮提交幂等键", examples=["session-001"])


class SubagentRunSubmitIn(BaseModel):
    """用户在子代理线程内直接发起新一轮对话的提交请求体（幂等键通过 Idempotency-Key 请求头传递）。"""

    model_config = ConfigDict(extra="forbid")

    input_text: str = Field(
        min_length=1,
        max_length=MAX_RUN_INPUT_CHARS,
        description="发送给子代理的本轮补充指令或提问内容",
        examples=["请顺便核查不可抗力条款"],
    )
    require_mcp_approval: bool = Field(default=False, strict=True, description="本轮是否要求所有 MCP 调用均审批", examples=[False])
    artifact_ids: list[ArtifactId] = Field(default_factory=list, max_length=MAX_UPLOAD_FILES, description="本轮引用的已上传私有文件 ID", examples=[[]])
    context_artifact_ids: list[ArtifactId] = Field(default_factory=list, max_length=MAX_UPLOAD_FILES, description="进入本轮模型上下文的附件 ID", examples=[[]])
    thinking_mode: ModelThinkingMode | None = Field(
        default=None,
        description="本轮思考模式与强度覆盖；省略时跟随智能体默认配置（默认 auto）",
        examples=["auto", "disabled", "low", "medium", "high", None],
    )

    @model_validator(mode="after")
    def _validate_attachments(self) -> "SubagentRunSubmitIn":
        if len(set(self.artifact_ids)) != len(self.artifact_ids):
            raise ValueError("消息附件不可重复")
        context_set = set(self.context_artifact_ids)
        if len(context_set) != len(self.context_artifact_ids) or not context_set <= set(self.artifact_ids):
            raise ValueError("模型上下文附件必须是未重复的消息附件")
        return self


class SubagentRunSummaryOut(BaseModel):
    model_config = ConfigDict(populate_by_name=True)

    id: str = Field(description="子代理运行 ID", examples=["550e8400-e29b-41d4-a716-446655440001"])
    thread_id: str = Field(description="子代理检查点线程 ID", examples=["550e8400-e29b-41d4-a716-446655440099"])
    agent_id: int | None = Field(default=None, description="专职 Agent ID；临时动态子代理为空", examples=[2, None])
    agent_name: str | None = Field(default=None, description="专职 Agent 名称或临时子代理角色名", examples=["法务审查专家"])
    display_name: str | None = Field(default=None, description="委派任务标题或角色展示名", examples=["审查合同条款"])
    workspace_mode: AgentWorkspaceMode = Field(
        default=AgentWorkspaceMode.SHARED,
        description="子代理工作区隔离模式（shared/readonly/isolated）",
        examples=["isolated"],
    )
    trigger_source: RunTriggerSource = Field(
        default=RunTriggerSource.DELEGATION,
        description="子代理轮次发起源（delegation 主控委派或 user_direct 用户直聊）",
        examples=["delegation"],
    )
    execution_mode: RunExecutionMode = Field(
        default=RunExecutionMode.SYNC,
        description="子代理执行模式（sync 同步或 background 后台异步）",
        examples=["sync"],
    )
    state: RunState = Field(description="子运行当前状态", examples=["completed"])
    failure_code: str | None = Field(default=None, description="脱敏故障类别", examples=[None])
    interrupt_kind: InterruptKind | None = Field(default=None, description="挂起中的中断类型", examples=[None])
    answer: str = Field(default="", description="子代理最终可见交付正文", examples=["已完成条款核查。"])
    partial_content: str = Field(default="", description="失败、超时或取消前已公开的正文", examples=[""])
    reasoning_content: str = Field(default="", description="子代理公开思考过程", examples=[""])
    artifacts: list[GeneratedArtifactReferenceOut] = Field(default_factory=list, description="子代理发布的生成产物", examples=[[]])
    created_at: UtcDatetime = Field(validation_alias="create_time", description="创建时间（UTC）", examples=["2026-10-26T14:00:00Z"])
    started_at: UtcDatetime | None = Field(
        default=None,
        description="最近一轮首次进入执行态的时间（UTC）；尚未开始执行或历史数据为空",
        examples=["2026-10-26T14:00:01Z", None],
    )
    finished_at: UtcDatetime | None = Field(default=None, description="终态时间（UTC）", examples=["2026-10-26T14:00:12Z"])
    elapsed_ms: int | None = Field(
        default=None,
        ge=0,
        description="最近一轮进入终态后的总耗时（毫秒）；进行中为空",
        examples=[11000, None],
    )


class SubagentThreadSummaryOut(BaseModel):
    model_config = ConfigDict(populate_by_name=True)

    thread_id: str = Field(description="子代理线程 ID", examples=["550e8400-e29b-41d4-a716-446655440099"])
    session_id: str = Field(description="所属主会话 ID", examples=["550e8400-e29b-41d4-a716-446655440000"])
    agent_id: int | None = Field(default=None, description="专职 Agent ID；临时子代理为空", examples=[2, None])
    agent_name: str | None = Field(default=None, description="专职 Agent 名称或临时角色名", examples=["法务审查专家"])
    display_name: str | None = Field(default=None, description="子代理任务标题或角色展示名", examples=["审查合同条款"])
    workspace_mode: AgentWorkspaceMode = Field(
        default=AgentWorkspaceMode.SHARED,
        description="子代理工作区隔离模式（shared/readonly/isolated）",
        examples=["isolated"],
    )
    latest_run_id: str = Field(description="该线程最近一次子运行 ID", examples=["550e8400-e29b-41d4-a716-446655440002"])
    latest_state: RunState = Field(description="该线程最近一次子运行状态", examples=["completed"])
    latest_failure_code: str | None = Field(default=None, description="最近一次子运行的脱敏故障类别", examples=[None])
    interrupt_kind: InterruptKind | None = Field(default=None, description="当前挂起中的人工中断类型", examples=[None])
    pending_interrupt_id: str | None = Field(default=None, description="当前挂起中的人工中断 ID", examples=[None])
    turn_count: int = Field(default=1, ge=1, description="该子代理线程总轮次数", examples=[2])
    user_turn_count: int = Field(default=0, ge=0, description="用户直接在该子代理线程补充对话的轮次数", examples=[1])
    latest_trigger_source: RunTriggerSource = Field(default=RunTriggerSource.DELEGATION, description="最近一轮的发起源", examples=["delegation"])
    execution_mode: RunExecutionMode = Field(
        default=RunExecutionMode.SYNC,
        description="最近一轮的执行模式（sync 同步或 background 后台异步）",
        examples=["sync"],
    )
    pending_main_sync_count: int = Field(default=0, ge=0, description="尚未被主对话上下文读取的新增异步完成轮次数（含用户直聊与后台异步）", examples=[1])
    latest_deliverables: list[GeneratedArtifactReferenceOut] = Field(
        default_factory=list,
        description="该子代理线程最新或未读的正式交付产物列表",
        examples=[[]],
    )
    latest_answer: str = Field(default="", description="最近一轮可见答复摘要", examples=["已完成条款核查。"])
    created_at: UtcDatetime = Field(description="子代理线程创建时间（UTC）", examples=["2026-10-26T14:00:00Z"])
    updated_at: UtcDatetime = Field(description="子代理线程最近更新时间（UTC）", examples=["2026-10-26T14:01:00Z"])
    finished_at: UtcDatetime | None = Field(default=None, description="最近一轮进入终态的时间（UTC）", examples=["2026-10-26T14:01:00Z"])


class SubagentThreadTurnOut(BaseModel):
    model_config = ConfigDict(populate_by_name=True)

    run_id: str = Field(description="本轮子运行 ID", examples=["550e8400-e29b-41d4-a716-446655440001"])
    parent_run_id: str | None = Field(default=None, description="关联的主运行 ID", examples=["550e8400-e29b-41d4-a716-446655440000"])
    trigger_source: RunTriggerSource = Field(
        default=RunTriggerSource.DELEGATION,
        description="本轮发起源（delegation 或 user_direct）",
        examples=["delegation"],
    )
    state: RunState = Field(description="本轮子运行状态", examples=["completed"])
    failure_code: str | None = Field(default=None, description="脱敏故障类别", examples=[None])
    interrupt_kind: InterruptKind | None = Field(default=None, description="当前挂起的人工中断类型", examples=[None])
    pending_interrupt_id: str | None = Field(default=None, description="当前挂起的人工中断 ID", examples=[None])
    input_text: str = Field(default="", description="本轮输入指令或用户补充内容", examples=["请重点核查违约金条款"])
    answer: str = Field(default="", description="本轮最终可见答复", examples=["已核查第 8 条违约金上限。"])
    partial_content: str = Field(default="", description="失败、取消或超时前已公开的正文片段", examples=[""])
    reasoning_content: str = Field(default="", description="本轮公开思考正文", examples=[""])
    task_list: TaskListSnapshotOut | None = Field(default=None, description="本轮动态任务清单最新快照", examples=[None])
    attachments: list[ArtifactReferenceOut] = Field(default_factory=list, description="本轮引用的上传附件", examples=[[]])
    artifacts: list[GeneratedArtifactReferenceOut] = Field(default_factory=list, description="本轮生成的交付产物", examples=[[]])
    frames: list[dict[str, Any]] = Field(default_factory=list, description="按 AG-UI 协议投影的完整执行过程事件帧", examples=[[]])
    event_seq: int = Field(default=0, ge=0, description="本轮最新源事件序号", examples=[12])
    created_at: UtcDatetime = Field(description="本轮创建时间（UTC）", examples=["2026-10-26T14:00:00Z"])
    started_at: UtcDatetime | None = Field(
        default=None,
        description="本轮首次进入执行态的时间（UTC）；尚未开始执行或历史数据为空",
        examples=["2026-10-26T14:00:01Z", None],
    )
    finished_at: UtcDatetime | None = Field(default=None, description="本轮终态时间（UTC）", examples=["2026-10-26T14:00:12Z"])
    elapsed_ms: int | None = Field(
        default=None,
        ge=0,
        description="本轮进入终态后的总耗时（毫秒）；进行中为空",
        examples=[11000, None],
    )


class SubagentThreadDetailOut(BaseModel):
    model_config = ConfigDict(populate_by_name=True)

    thread_id: str = Field(description="子代理线程 ID", examples=["550e8400-e29b-41d4-a716-446655440099"])
    session_id: str = Field(description="所属主会话 ID", examples=["550e8400-e29b-41d4-a716-446655440000"])
    agent_id: int | None = Field(default=None, description="专职 Agent ID；临时子代理为空", examples=[2, None])
    agent_name: str | None = Field(default=None, description="专职 Agent 名称或临时角色名", examples=["法务审查专家"])
    display_name: str | None = Field(default=None, description="子代理任务标题或角色展示名", examples=["审查合同条款"])
    workspace_mode: AgentWorkspaceMode = Field(
        default=AgentWorkspaceMode.SHARED,
        description="子代理工作区隔离模式（shared/readonly/isolated）",
        examples=["isolated"],
    )
    latest_state: RunState = Field(description="子代理最近一轮状态", examples=["completed"])
    latest_run_id: str = Field(description="子代理最近一轮运行 ID", examples=["550e8400-e29b-41d4-a716-446655440002"])
    execution_mode: RunExecutionMode = Field(
        default=RunExecutionMode.SYNC,
        description="最近一轮的执行模式（sync 同步或 background 后台异步）",
        examples=["sync"],
    )
    pending_main_sync_count: int = Field(default=0, ge=0, description="尚未被主对话上下文读取的新增异步完成轮次数", examples=[0])
    interrupt_kind: InterruptKind | None = Field(default=None, description="最近一轮挂起中的人工中断类型", examples=[None])
    pending_interrupt_id: str | None = Field(default=None, description="最近一轮挂起中的人工中断 ID", examples=[None])
    main_run_active: bool = Field(default=False, description="主会话当前是否存在进行中的主运行", examples=[False])
    can_steer: bool = Field(default=False, description="当前是否可向运行中的子代理追加中途引导", examples=[False])
    can_send_message: bool = Field(default=True, description="当前是否可直接向该子代理发起新一轮对话", examples=[True])
    turns: list[SubagentThreadTurnOut] = Field(default_factory=list, description="按时间正序排列的完整子代理轮次列表", examples=[[]])


class MentionedAgentOut(BaseModel):
    id: int = Field(description="被 @ 指定的专职智能体 ID", examples=[2])
    name: str = Field(description="被 @ 指定的专职智能体名称", examples=["财务助手"])


class SessionMessageOut(BaseModel):
    model_config = ConfigDict(from_attributes=True, populate_by_name=True)

    id: str = Field(description="消息游标标识（数字 ID 字符串或继承消息 ID）", examples=["12"])
    run_id: str | None = Field(default=None, description="所属运行 ID；继承分支消息为空", examples=["550e8400-e29b-41d4-a716-446655440000"])
    inherited: bool = Field(default=False, description="是否为从父会话继承的历史消息", examples=[False])
    trigger_source: RunTriggerSource | None = Field(
        default=None,
        description="消息所属运行的触发来源（如 user / reactive_wakeup / handoff）；历史继承消息可能为空",
        examples=[RunTriggerSource.USER, RunTriggerSource.REACTIVE_WAKEUP, None],
    )
    agent_id: int | None = Field(default=None, description="该消息所属运行实际执行的智能体 ID", examples=[2, None])
    agent_name: str | None = Field(default=None, description="该消息所属运行实际执行的智能体展示名称", examples=["法务审查专家", None])
    handoff_from_run_id: str | None = Field(
        default=None,
        description="触发本轮受控转交的来源运行 ID；非转交消息为空",
        examples=["550e8400-e29b-41d4-a716-446655440000", None],
    )
    handoff_from_agent_name: str | None = Field(
        default=None,
        description="发起本轮受控转交的来源智能体名称；非转交消息为空",
        examples=["法务审查专家", None],
    )
    handoff_reason: str | None = Field(
        default=None,
        description="专职智能体发起受控转交的原因说明；非转交消息为空",
        examples=["该问题涉及财务报表审计，转交财务助手处理", None],
    )
    model_id: int | None = Field(default=None, description="该消息所属运行实际使用的模型 ID", examples=[1])
    model_name: str | None = Field(default=None, description="模型当前目录名称", examples=["本地模型"])
    provider_name: str | None = Field(default=None, description="模型供应商当前名称", examples=["本地 vLLM"])
    role: MessageRole = Field(description="消息角色", examples=["assistant"])
    content: str = Field(description="消息正文", examples=["已整理需求"])
    reasoning_content: str = Field(default="", description="本轮模型显式公开的思考文本", examples=["先核对输入资料。"])
    partial_content: str = Field(default="", description="失败、超时或取消前已公开的未完成正文", examples=[""])
    run_state: RunState | None = Field(default=None, description="消息所属轮次的当前状态", examples=["completed"])
    failure_code: str | None = Field(default=None, description="消息所属轮次的脱敏故障类别", examples=[None])
    task_list: TaskListSnapshotOut | None = Field(default=None, description="本轮动态任务清单最新快照", examples=[None])
    subagents: list[SubagentRunSummaryOut] = Field(default_factory=list, description="本轮委派的子代理运行摘要列表", examples=[[]])
    mentioned_agents: list[MentionedAgentOut] = Field(default_factory=list, description="用户本轮显式 @ 指定的专职智能体列表", examples=[[]])
    created_at: UtcDatetime | None = Field(default=None, validation_alias="create_time", description="消息创建时间（UTC）", examples=["2026-10-26T14:00:00Z"])
    run_started_at: UtcDatetime | None = Field(
        default=None,
        description="消息所属运行首次进入执行态的时间（UTC）",
        examples=["2026-12-16T12:00:01Z", None],
    )
    run_finished_at: UtcDatetime | None = Field(
        default=None,
        description="消息所属运行进入终态的时间（UTC）",
        examples=["2026-12-16T12:01:25Z", None],
    )
    elapsed_ms: int | None = Field(
        default=None,
        ge=0,
        description="消息所属运行进入终态后的总耗时（毫秒）",
        examples=[84000, None],
    )
    attachments: list[ArtifactReferenceOut] = Field(default_factory=list, description="用户消息引用的上传文件", examples=[[]])
    artifacts: list[GeneratedArtifactReferenceOut] = Field(default_factory=list, description="助手消息关联的生成产物", examples=[[]])


class SessionMessagesPageOut(BaseModel):
    items: list[SessionMessageOut] = Field(description="按时间正序排列的当前页公开消息列表", examples=[[]])
    next_cursor: str | None = Field(default=None, description="向前翻页加载更早消息的游标（传给 before 参数）", examples=["10", None])
    has_more: bool = Field(default=False, description="是否存在更早的历史消息", examples=[False])
    inherited_message_count: int = Field(default=0, ge=0, description="从父会话继承的历史消息条数", examples=[0])
    session_version: int = Field(ge=1, description="当前会话版本号", examples=[1])
    approval_policy: SessionApprovalPolicyOut = Field(default_factory=SessionApprovalPolicyOut, description="当前会话 MCP 放行策略", examples=[{}])


class SessionFileOut(BaseModel):
    """会话级统一文件总览条目（含正式交付物最新版与用户上传附件）。"""

    artifact_id: str = Field(description="文件唯一 ID", examples=["550e8400-e29b-41d4-a716-446655440000"])
    filename: str = Field(description="展示文件名", examples=["番茄时钟产品设计方案.md"])
    media_type: str = Field(description="服务端核验后的媒体类型", examples=["text/markdown"])
    byte_size: int = Field(ge=0, description="文件字节数", examples=[18523])
    source: ArtifactOrigin = Field(description="文件来源（generated 或 upload）", examples=["generated"])
    visibility: ArtifactVisibility = Field(default=ArtifactVisibility.DELIVERABLE, description="可见范围（deliverable 或 internal）", examples=["deliverable"])
    available: bool = Field(default=True, description="当前是否可供预览和下载", examples=[True])
    run_id: str | None = Field(default=None, description="产出或关联该文件的运行 ID", examples=["550e8400-e29b-41d4-a716-446655440001"])
    producer_name: str | None = Field(default=None, description="产出者或上传者名称（如 主控助手、产品经理、用户上传）", examples=["产品经理"])
    producer_thread_id: str | None = Field(
        default=None,
        description="子代理线程 ID（主控或上传附件为空）",
        examples=["550e8400-e29b-41d4-a716-446655440099", None],
    )
    version_count: int = Field(default=1, ge=1, description="本会话中同名文件的历史版本总数", examples=[2])
    created_at: UtcDatetime = Field(description="最新版本创建时间（UTC）", examples=["2026-12-12T04:00:00Z"])
