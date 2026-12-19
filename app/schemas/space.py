# -*- coding: utf-8 -*-
"""多人多智能体协作空间请求与响应强类型契约（v2）。"""

from typing import Annotated, Any, Literal

from pydantic import BaseModel, ConfigDict, Field, StringConstraints, field_validator, model_validator

from app.core.enums.model import ModelThinkingMode
from app.core.enums.run import InterruptKind, RunExecutionMode, RunState
from app.core.enums.space import (
    SpaceAgentAccessTier,
    SpaceAmbientAccessTier,
    SpaceApprovalPolicy,
    SpaceAutoRespondMode,
    SpaceAutomationManagePolicy,
    SpaceFileSource,
    SpaceMemberRole,
    SpaceSenderType,
)
from app.core.http import UtcDatetime
from app.core.settings import MAX_UPLOAD_FILES
from app.schemas.agent import AgentMcpConnectionIn
from app.schemas.artifact import ArtifactId
from app.schemas.task_list import TaskListSnapshotOut

SpaceTitle = Annotated[str, StringConstraints(strip_whitespace=True, min_length=1, max_length=128)]


class SpaceAgentAttachIn(BaseModel):
    model_config = ConfigDict(extra="forbid")

    agent_id: int = Field(gt=0, description="待拉入空间的专职智能体 ID", examples=[1])
    access_tier: SpaceAgentAccessTier = Field(
        default=SpaceAgentAccessTier.INHERIT,
        description="单员工具权限档位：inherit（默认跟随群默认权限）/ read_only / controlled_write / auto_approve",
        examples=["inherit", "read_only", "controlled_write", "auto_approve"],
    )
    approval_policy: SpaceApprovalPolicy | None = Field(
        default=SpaceApprovalPolicy.INHERIT,
        description=(
            "单员工具审批策略覆写：inherit（默认跟随群默认）/ trigger_user（仅发起人）"
            "/ space_admin（群主与管理员）/ agent_owner（AI员工所属人）；传 null 等价于 inherit"
        ),
        examples=["inherit", "trigger_user", "space_admin", None],
    )
    workspace_mode: Literal["isolated", "readonly"] = Field(
        default="isolated",
        description="群内任务沙箱工作区模式：isolated 隔离读写，readonly 只读隔离",
        examples=["isolated", "readonly"],
    )


class SpaceAgentUpdateIn(BaseModel):
    model_config = ConfigDict(extra="forbid")

    access_tier: SpaceAgentAccessTier | None = Field(
        default=None,
        description="调整工具权限档位：inherit / read_only / controlled_write / auto_approve",
        examples=["controlled_write"],
    )
    approval_policy: SpaceApprovalPolicy | None = Field(
        default=None,
        description="调整工具审批策略：inherit / trigger_user（仅发起人）/ space_admin（群主与管理员）/ agent_owner（AI员工所属人）",
        examples=["inherit", "space_admin"],
    )
    workspace_mode: Literal["isolated", "readonly"] | None = Field(default=None, description="调整沙箱工作区模式", examples=["isolated"])
    enabled: bool | None = Field(default=None, description="是否在群内启用该智能体", examples=[True])


class SpaceCreateIn(BaseModel):
    model_config = ConfigDict(extra="forbid")

    title: SpaceTitle = Field(description="协作空间名称", examples=["迎峰度冬保电协同群"])
    context_prompt: str = Field(
        default="",
        max_length=16384,
        description="群协作背景与目标，自动注入群内智能体上下文",
        examples=["围绕华东片区迎峰度冬负荷预测与检修安排协同工作"],
    )
    default_model_id: int | None = Field(default=None, gt=0, description="空间默认模型 ID", examples=[1, None])
    default_approval_policy: SpaceApprovalPolicy = Field(
        default=SpaceApprovalPolicy.TRIGGER_USER,
        description=(
            "空间默认工具审批策略：trigger_user 仅发起人 / space_admin 群主与管理员"
            " / agent_owner AI员工所属人（目标成员不在群内时自动回退至群主与管理员）"
        ),
        examples=["trigger_user"],
    )
    default_access_tier: SpaceAgentAccessTier = Field(
        default=SpaceAgentAccessTier.CONTROLLED_WRITE,
        description="空间默认工具权限档位：read_only 只读 / controlled_write 人工审批 / auto_approve 自动审批（不可为 inherit）",
        examples=["controlled_write"],
    )
    ambient_access_tier: SpaceAmbientAccessTier = Field(
        default=SpaceAmbientAccessTier.INHERIT,
        description="智能感知（AMBIENT）触发时的工具权限档位上限：inherit 跟随群或智能体权限 / controlled_write 人工审批 / read_only 只读",
        examples=["inherit", "controlled_write", "read_only"],
    )
    automation_manage_policy: SpaceAutomationManagePolicy = Field(
        default=SpaceAutomationManagePolicy.ALL_MEMBERS,
        description="群自动任务创建权限策略：all_members 全员可发起，admins_only 仅群主/管理员可发起",
        examples=["all_members", "admins_only"],
    )
    auto_respond_mode: SpaceAutoRespondMode = Field(
        default=SpaceAutoRespondMode.SMART_ASSIST,
        description="智能感知自动响应模式：smart_assist 智能感知介入，mention_only 仅显式 @ 触发",
        examples=["smart_assist", "mention_only"],
    )
    router_prompt: str = Field(
        default="",
        max_length=4096,
        description="话题路由与智能感知自定义路由提示词",
        examples=["涉及电网负荷或报表统计时优先由数据分析助手响应"],
    )
    router_model_id: int | None = Field(default=None, gt=0, description="话题路由与智能感知专用模型 ID", examples=[1, None])
    router_thinking_mode: ModelThinkingMode = Field(
        default=ModelThinkingMode.DISABLED,
        description="话题路由与智能感知专用模型的思考模式与强度（默认 disabled）",
        examples=["disabled", "auto", "low", "medium", "high"],
    )
    member_user_ids: list[int] = Field(
        default_factory=list,
        max_length=200,
        description="建群时同步邀请的真人成员用户 ID 列表",
        examples=[[2, 3]],
    )
    agents: list[SpaceAgentAttachIn] = Field(
        default_factory=list,
        max_length=32,
        description="建群时同步拉入的专职智能体及单员权限列表",
        examples=[[]],
    )

    @field_validator("default_approval_policy")
    @classmethod
    def _validate_default_approval_policy(cls, value: SpaceApprovalPolicy) -> SpaceApprovalPolicy:
        if value == SpaceApprovalPolicy.INHERIT:
            raise ValueError("协作空间默认审批策略不能为 inherit")
        return value

    @field_validator("default_access_tier")
    @classmethod
    def _validate_default_access_tier(cls, value: SpaceAgentAccessTier) -> SpaceAgentAccessTier:
        if value == SpaceAgentAccessTier.INHERIT:
            raise ValueError("协作空间默认权限档位不能为 inherit")
        return value

    @field_validator("member_user_ids")
    @classmethod
    def _dedupe_members(cls, value: list[int]) -> list[int]:
        if any(uid <= 0 for uid in value):
            raise ValueError("成员用户 ID 必须为正整数")
        return list(dict.fromkeys(value))

    @model_validator(mode="after")
    def _check_unique_agents(self) -> "SpaceCreateIn":
        seen: set[int] = set()
        for spec in self.agents:
            if spec.agent_id in seen:
                raise ValueError("不能重复拉入相同的智能体")
            seen.add(spec.agent_id)
        return self


class SpaceUpdateIn(BaseModel):
    model_config = ConfigDict(extra="forbid")

    title: SpaceTitle | None = Field(default=None, description="更新空间名称", examples=["华东保电专项群"])
    context_prompt: str | None = Field(default=None, max_length=16384, description="更新群协作背景与目标", examples=["更新后的保电背景"])
    default_model_id: int | None = Field(default=None, gt=0, description="更新空间默认模型 ID；null 清除", examples=[1, None])
    default_approval_policy: SpaceApprovalPolicy | None = Field(
        default=None,
        description="更新空间默认工具审批策略：trigger_user 仅发起人 / space_admin 群主与管理员 / agent_owner AI员工所属人",
        examples=["space_admin"],
    )
    default_access_tier: SpaceAgentAccessTier | None = Field(
        default=None,
        description="更新空间默认工具权限档位：read_only / controlled_write / auto_approve（不可为 inherit）",
        examples=["controlled_write"],
    )
    ambient_access_tier: SpaceAmbientAccessTier | None = Field(
        default=None,
        description="更新智能感知（AMBIENT）触发时的工具权限档位上限：inherit / controlled_write / read_only",
        examples=["inherit", "controlled_write", "read_only"],
    )
    automation_manage_policy: SpaceAutomationManagePolicy | None = Field(default=None, description="更新自动任务管理策略", examples=["all_members"])
    auto_respond_mode: SpaceAutoRespondMode | None = Field(default=None, description="更新智能感知自动响应模式", examples=["smart_assist"])
    router_prompt: str | None = Field(default=None, max_length=4096, description="更新话题路由与智能感知自定义提示词", examples=["优先由群助手统一分派"])
    router_model_id: int | None = Field(default=None, gt=0, description="更新话题路由与智能感知专用模型 ID；null 清除", examples=[1, None])
    router_thinking_mode: ModelThinkingMode | None = Field(
        default=None,
        description="更新话题路由与智能感知专用模型的思考模式与强度",
        examples=["disabled", "low"],
    )
    archived: bool | None = Field(default=None, description="归档或取消归档协作空间", examples=[False])

    @field_validator("default_approval_policy")
    @classmethod
    def _validate_default_approval_policy(cls, value: SpaceApprovalPolicy | None) -> SpaceApprovalPolicy | None:
        if value == SpaceApprovalPolicy.INHERIT:
            raise ValueError("协作空间默认审批策略不能为 inherit")
        return value

    @field_validator("default_access_tier")
    @classmethod
    def _validate_default_access_tier(cls, value: SpaceAgentAccessTier | None) -> SpaceAgentAccessTier | None:
        if value == SpaceAgentAccessTier.INHERIT:
            raise ValueError("协作空间默认权限档位不能为 inherit")
        return value


class SpaceReadIn(BaseModel):
    model_config = ConfigDict(extra="forbid")

    last_read_seq: int = Field(ge=0, description="上报当前用户已读到的最大消息序号", examples=[12])


class SpaceReadOut(BaseModel):
    space_id: str = Field(description="协作空间 ID", examples=["550e8400-e29b-41d4-a716-446655440000"])
    last_read_seq: int = Field(ge=0, description="保存后的已读游标序号", examples=[12])


class SpaceOut(BaseModel):
    id: str = Field(description="协作空间 ID", examples=["550e8400-e29b-41d4-a716-446655440000"])
    owner_id: int = Field(description="群主用户 ID", examples=[1])
    title: str = Field(description="协作空间名称", examples=["迎峰度冬保电协同群"])
    context_prompt: str = Field(description="群协作背景与目标", examples=["聚焦迎峰度冬保电协同"])
    default_model_id: int | None = Field(default=None, description="空间默认模型 ID", examples=[1, None])
    default_approval_policy: SpaceApprovalPolicy = Field(
        description="空间默认工具审批策略：trigger_user 仅发起人 / space_admin 群主与管理员 / agent_owner AI员工所属人",
        examples=["trigger_user"],
    )
    default_access_tier: SpaceAgentAccessTier = Field(
        default=SpaceAgentAccessTier.CONTROLLED_WRITE,
        description="空间默认工具权限档位",
        examples=["controlled_write"],
    )
    ambient_access_tier: SpaceAmbientAccessTier = Field(
        default=SpaceAmbientAccessTier.INHERIT,
        description="智能感知触发时的工具权限档位上限",
        examples=["inherit"],
    )
    automation_manage_policy: SpaceAutomationManagePolicy = Field(description="空间自动任务管理策略", examples=["all_members"])
    auto_respond_mode: SpaceAutoRespondMode = Field(description="智能感知自动响应模式", examples=["smart_assist"])
    router_prompt: str = Field(default="", description="话题路由与智能感知自定义路由提示词", examples=[""])
    router_model_id: int | None = Field(default=None, description="话题路由与智能感知专用模型 ID", examples=[None])
    router_thinking_mode: ModelThinkingMode = Field(
        default=ModelThinkingMode.DISABLED,
        description="话题路由与智能感知专用模型的思考模式与强度",
        examples=["disabled"],
    )
    last_seq: int = Field(ge=0, description="空间最新消息序号", examples=[12])
    archived: bool = Field(description="是否已归档", examples=[False])
    version: int = Field(ge=1, description="并发乐观锁版本号", examples=[1])
    current_user_role: SpaceMemberRole = Field(description="当前登录用户在该空间的角色", examples=["owner"])
    unread_count: int = Field(default=0, ge=0, description="当前用户未读消息数（上限封顶 100）", examples=[3])
    has_mention_me: bool = Field(default=False, description="未读消息中是否存在 @ 当前用户", examples=[False])
    pending_approval_count: int = Field(default=0, ge=0, description="当前空间待审批中断数", examples=[1])
    active_run_count: int = Field(default=0, ge=0, description="当前空间运行中或排队中的任务数", examples=[2])
    failed_automation_count: int = Field(default=0, ge=0, description="当前空间异常熔断暂停的自动任务数", examples=[0])
    member_count: int = Field(default=1, ge=0, description="群内有效真人成员数", examples=[4])
    agent_count: int = Field(default=1, ge=0, description="群内有效智能体数（含内置群助手）", examples=[2])
    last_message_preview: str | None = Field(default=None, description="最新公开消息预览摘要", examples=["@电网调度助手 汇总今日负荷"])
    last_message_at: UtcDatetime | None = Field(default=None, description="最新消息时间（UTC）", examples=["2026-12-13T00:00:00Z", None])
    created_at: UtcDatetime = Field(description="创建时间（UTC）", examples=["2026-12-13T00:00:00Z"])
    updated_at: UtcDatetime = Field(description="更新时间（UTC）", examples=["2026-12-13T00:00:00Z"])


class SpacePageOut(BaseModel):
    items: list[SpaceOut] = Field(description="当前页协作空间列表", examples=[[]])
    total: int = Field(ge=0, description="协作空间总数", examples=[1])
    page: int = Field(ge=1, description="页码", examples=[1])
    page_size: int = Field(ge=1, description="每页数量", examples=[20])


class SpaceMemberAddIn(BaseModel):
    model_config = ConfigDict(extra="forbid")

    user_ids: list[int] = Field(min_length=1, max_length=100, description="待邀请的用户 ID 列表", examples=[[2, 3]])
    role: Literal["admin", "member"] = Field(default="member", description="邀请成员初始角色（admin 或 member）", examples=["member"])

    @field_validator("user_ids")
    @classmethod
    def _dedupe_ids(cls, value: list[int]) -> list[int]:
        if any(uid <= 0 for uid in value):
            raise ValueError("用户 ID 必须为正整数")
        return list(dict.fromkeys(value))


class SpaceMemberUpdateIn(BaseModel):
    model_config = ConfigDict(extra="forbid")

    role: SpaceMemberRole = Field(description="调整后的空间角色（设为 owner 表示转让群主）", examples=["admin"])


class SpaceMemberOut(BaseModel):
    user_id: int = Field(description="成员用户 ID", examples=[2])
    username: str = Field(description="成员用户名", examples=["zhanggong"])
    nickname: str | None = Field(default=None, description="成员昵称", examples=["张工"])
    role: SpaceMemberRole = Field(description="空间角色", examples=["member"])
    last_read_seq: int = Field(ge=0, description="成员已读消息序号", examples=[10])
    joined_at: UtcDatetime = Field(description="入群时间（UTC）", examples=["2026-12-13T00:00:00Z"])


class SpaceAgentOut(BaseModel):
    agent_id: int | None = Field(default=None, description="智能体 ID；空值表示协作空间内置群助手", examples=[1, None])
    name: str = Field(description="智能体名称", examples=["群助手"])
    description: str | None = Field(default=None, description="智能体简介", examples=["协作空间内置任务调度与群聊助手"])
    icon: str | None = Field(default=None, description="智能体图标标识", examples=["bot"])
    is_space_assistant: bool = Field(
        default=False,
        description="是否为协作空间内置群助手（零个人凭据，负责多话题编排与群内协作）",
        examples=[False, True],
    )
    added_by_user_id: int = Field(description="引入人用户 ID", examples=[1])
    delegated_by_user_id: int | None = Field(default=None, description="群共用智能体的凭据授权委托人用户 ID", examples=[1, None])
    delegated_by_name: str | None = Field(default=None, description="凭据授权委托人展示名称", examples=["管理员", None])
    access_tier: SpaceAgentAccessTier = Field(description="单员配置的工具权限档位（可能为 inherit）", examples=["inherit", "controlled_write"])
    effective_access_tier: SpaceAgentAccessTier = Field(
        description="按空间默认权限解析后的实际生效权限档位",
        examples=["controlled_write"],
    )
    approval_policy: SpaceApprovalPolicy = Field(
        description="单员配置的写操作审批策略（可能为 inherit）",
        examples=["inherit", "trigger_user"],
    )
    effective_approval_policy: SpaceApprovalPolicy = Field(
        description="按空间默认审批策略解析后的实际生效审批策略",
        examples=["trigger_user"],
    )
    workspace_mode: Literal["isolated", "readonly"] = Field(description="群内任务沙箱工作区模式", examples=["isolated"])
    enabled: bool = Field(description="是否在群内启用", examples=[True])
    credential_healthy: bool = Field(default=True, description="当前凭据委托与连接器配置是否健康可用", examples=[True])
    credential_notice: str | None = Field(default=None, description="凭据不可用时的原因提示", examples=[None])
    skill_count: int = Field(default=0, ge=0, description="当前已挂载的技能数量", examples=[0, 2])
    mcp_connection_count: int = Field(default=0, ge=0, description="当前已挂载的 MCP 连接数量", examples=[0, 1])
    latest_session_id: str | None = Field(
        default=None,
        description="该智能体在当前空间最近活跃的话题会话 ID",
        examples=["550e8400-e29b-41d4-a716-446655440000", None],
    )


class SpaceAssistantConfigOut(BaseModel):
    space_id: str = Field(description="所属协作空间 ID", examples=["550e8400-e29b-41d4-a716-446655440000"])
    agent_id: int = Field(gt=0, description="空间专属群助手内部配置实体 ID", examples=[10])
    name: str = Field(description="群助手固定展示名称", examples=["群助手"])
    description: str = Field(description="群助手职责简介", examples=["协作空间内置群助手，负责群内对话、检索分析与多话题并行编排"])
    icon: str = Field(description="群助手固定图标标识", examples=["bot"])
    system_prompt: str = Field(description="群助手系统指令", examples=["你是当前协作空间内置的「群助手」..."])
    default_model_id: int | None = Field(default=None, description="群助手专用模型 ID；null 表示跟随空间默认模型", examples=[1, None])
    thinking_mode: ModelThinkingMode = Field(description="群助手模型思考模式", examples=["auto"])
    access_tier: SpaceAgentAccessTier = Field(description="群助手配置的工具权限档位（可能为 inherit）", examples=["inherit", "controlled_write"])
    effective_access_tier: SpaceAgentAccessTier = Field(
        description="按空间默认权限解析后的群助手实际生效权限档位",
        examples=["controlled_write"],
    )
    approval_policy: SpaceApprovalPolicy = Field(description="群助手生效的写操作审批策略", examples=["trigger_user"])
    explicit_approval_policy: SpaceApprovalPolicy | None = Field(
        default=None,
        description="群助手显式覆写的审批策略；null 表示继承空间默认审批策略",
        examples=["space_admin", None],
    )
    delegated_by_user_id: int | None = Field(default=None, description="群助手外部工具与私有技能的凭据授权管理员 ID", examples=[1, None])
    delegated_by_name: str | None = Field(default=None, description="凭据授权管理员展示名称", examples=["管理员", None])
    credential_healthy: bool = Field(default=True, description="群助手当前已挂载技能与 MCP 的凭据授权是否健康", examples=[True])
    credential_notice: str | None = Field(default=None, description="凭据授权降级或失效时的中文提示", examples=[None])
    skill_ids: list[int] = Field(default_factory=list, description="群助手已挂载的 Skill ID 列表", examples=[[1, 2]])
    mcp_connections: list[AgentMcpConnectionIn] = Field(default_factory=list, description="群助手已挂载的 MCP 连接配置列表", examples=[[]])
    can_edit: bool = Field(default=False, description="当前登录成员是否有权编辑群助手配置（仅群主与管理员为 true）", examples=[True, False])
    version: int = Field(ge=1, description="群助手配置并发乐观锁版本号", examples=[1])


class SpaceAssistantUpdateIn(BaseModel):
    model_config = ConfigDict(extra="forbid")

    description: str | None = Field(default=None, max_length=1024, description="更新群助手职责简介", examples=["负责华东项目群的文档整理与检索"])
    system_prompt: str | None = Field(default=None, max_length=32768, description="更新群助手系统指令", examples=["你是华东项目群的专属群助手..."])
    default_model_id: int | None = Field(default=None, gt=0, description="更新群助手专用模型 ID；传 null 跟随空间默认模型", examples=[1, None])
    thinking_mode: ModelThinkingMode | None = Field(default=None, description="更新群助手模型思考模式", examples=["auto", "disabled"])
    access_tier: SpaceAgentAccessTier | None = Field(
        default=None,
        description="更新群助手外部 MCP 工具权限档位：inherit / read_only / controlled_write / auto_approve",
        examples=["inherit", "controlled_write", "read_only"],
    )
    approval_policy: SpaceApprovalPolicy | None = Field(
        default=None,
        description="覆写群助手写操作审批策略；传 null 继承空间默认审批策略",
        examples=["space_admin", None],
    )
    skill_ids: list[int] | None = Field(default=None, description="替换群助手挂载的 Skill ID 列表", examples=[[1, 2]])
    mcp_connections: list[AgentMcpConnectionIn] | None = Field(default=None, description="替换群助手挂载的 MCP 连接列表", examples=[[]])


class SpaceAgentThreadResetOut(BaseModel):
    agent_id: int | None = Field(default=None, description="已开启新话题的智能体 ID；空值表示内置群助手", examples=[1, None])
    new_session_id: str = Field(description="新创建的话题会话 ID", examples=["550e8400-e29b-41d4-a716-446655440000"])
    new_thread_id: str = Field(description="新话题会话对应的检查点线程 ID", examples=["550e8400-e29b-41d4-a716-446655440000"])
    archived_session_count: int = Field(default=0, ge=0, description="本次归档的旧空闲话题会话数", examples=[1])
    reset_seq: int = Field(ge=1, description="写入群时间线的重置系统消息序号", examples=[15])


class SpaceSessionOut(BaseModel):
    id: str = Field(description="空间话题会话 ID", examples=["550e8400-e29b-41d4-a716-446655440000"])
    space_id: str = Field(description="所属协作空间 ID", examples=["550e8400-e29b-41d4-a716-446655440000"])
    agent_id: int | None = Field(default=None, description="绑定的智能体 ID；空值表示内置群助手", examples=[1, None])
    agent_name: str = Field(description="绑定智能体展示名称", examples=["群助手"])
    is_space_assistant: bool = Field(default=False, description="是否属于内置群助手的话题会话", examples=[True, False])
    thread_id: str = Field(description="专属检查点线程 ID", examples=["550e8400-e29b-41d4-a716-446655440000"])
    title: str = Field(description="话题会话标题", examples=["今日华东负荷汇总"])
    archived: bool = Field(default=False, description="是否已归档", examples=[False])
    automation_id: str | None = Field(default=None, description="关联自动任务规则 ID（非空表示自动任务专属会话）", examples=[None])
    active_run_count: int = Field(default=0, ge=0, description="该话题会话当前正在执行或排队中的任务数", examples=[0])
    version: int = Field(ge=1, description="会话乐观锁版本号", examples=[1])
    created_at: UtcDatetime = Field(description="创建时间（UTC）", examples=["2026-12-13T00:00:00Z"])
    updated_at: UtcDatetime = Field(description="更新时间（UTC）", examples=["2026-12-13T00:00:00Z"])


class SpaceMentionItemOut(BaseModel):
    type: Literal["user", "agent", "space_assistant"] = Field(
        description="提及目标类型：user 真人成员、agent 专职智能体、space_assistant 内置群助手",
        examples=["agent", "space_assistant"],
    )
    id: int | None = Field(default=None, description="被提及对象 ID；space_assistant 时为空", examples=[1, None])
    name: str = Field(description="被提及对象展示名", examples=["电网调度助手"])


class SpaceMessageCreateIn(BaseModel):
    model_config = ConfigDict(extra="forbid")

    content: str = Field(min_length=1, max_length=32768, description="群消息正文内容", examples=["@电网调度助手 请分析今日负荷峰谷"])
    mention_agent_ids: list[int] = Field(default_factory=list, max_length=8, description="本轮显式 @ 唤醒的专职智能体 ID 列表", examples=[[1]])
    mention_space_assistant: bool = Field(default=False, description="本轮是否显式 @ 唤醒空间内置群助手", examples=[False, True])
    mention_user_ids: list[int] = Field(default_factory=list, max_length=50, description="本轮显式 @ 提醒的真人成员 ID 列表", examples=[[2]])
    session_id: str | None = Field(default=None, max_length=36, description="显式指定续接的空间话题会话 ID", examples=[None])
    reply_to_seq: int | None = Field(default=None, gt=0, description="引用的前置消息序号（指向同目标回复时自动续接原话题会话）", examples=[5, None])
    artifact_ids: list[str] = Field(default_factory=list, max_length=MAX_UPLOAD_FILES, description="关联的新上传或既有群文件产物 ID 列表", examples=[[]])
    context_artifact_ids: list[str] = Field(default_factory=list, max_length=MAX_UPLOAD_FILES, description="需注入模型上下文的文件产物 ID 子集", examples=[[]])
    skill_ids: list[int] = Field(default_factory=list, max_length=8, description="本轮临时附加的 Skill ID 列表", examples=[[]])
    require_mcp_approval: bool = Field(default=False, description="本轮是否强制所有 MCP 调用均走审批", examples=[False])
    thinking_mode: ModelThinkingMode | None = Field(
        default=None,
        description="本轮思考模式与强度覆盖；省略时跟随智能体默认配置（默认 auto）",
        examples=["auto", "disabled", "low", "medium", "high", None],
    )

    @field_validator("mention_agent_ids", "mention_user_ids", "skill_ids")
    @classmethod
    def _dedupe_positive_ints(cls, value: list[int]) -> list[int]:
        if any(item <= 0 for item in value):
            raise ValueError("关联 ID 必须为正整数")
        return list(dict.fromkeys(value))

    @field_validator("artifact_ids", "context_artifact_ids")
    @classmethod
    def _dedupe_str_ids(cls, value: list[str]) -> list[str]:
        return list(dict.fromkeys(item.strip() for item in value if item and item.strip()))

    @model_validator(mode="after")
    def _validate_context_subset(self) -> "SpaceMessageCreateIn":
        if set(self.context_artifact_ids) - set(self.artifact_ids):
            raise ValueError("context_artifact_ids 必须是 artifact_ids 的子集")
        return self


class SpaceMessageOut(BaseModel):
    id: str = Field(description="消息 ID", examples=["550e8400-e29b-41d4-a716-446655440000"])
    space_id: str = Field(description="所属协作空间 ID", examples=["550e8400-e29b-41d4-a716-446655440000"])
    seq: int = Field(ge=1, description="空间内单调消息序号", examples=[1])
    sender_type: SpaceSenderType = Field(description="发送方类型", examples=["user"])
    sender_user_id: int | None = Field(default=None, description="发送方人类用户 ID", examples=[1, None])
    sender_agent_id: int | None = Field(default=None, description="发送方智能体 ID；空值表示内置群助手", examples=[None])
    sender_name: str = Field(description="发送方展示名称", examples=["张工"])
    content: str = Field(description="消息正文（已撤回时为空字符串）", examples=["请汇总今日负荷报告"])
    mentions: list[SpaceMentionItemOut] = Field(default_factory=list, description="结构化 @ 提及清单", examples=[[]])
    artifact_ids: list[str] = Field(default_factory=list, description="关联产物 ID 列表", examples=[[]])
    reply_to_seq: int | None = Field(default=None, description="引用的前置消息序号", examples=[None])
    session_id: str | None = Field(default=None, description="关联空间话题会话 ID", examples=[None])
    thread_id: str | None = Field(default=None, description="关联任务检查点线程 ID", examples=[None])
    run_id: str | None = Field(default=None, description="关联运行 ID", examples=[None])
    automation_id: str | None = Field(default=None, description="关联自动任务规则 ID", examples=[None])
    automation_dispatch_id: str | None = Field(default=None, description="关联自动任务派发 ID", examples=[None])
    payload: dict[str, Any] | None = Field(default=None, description="结构化扩展载荷", examples=[None])
    withdrawn: bool = Field(default=False, description="是否已撤回", examples=[False])
    created_at: UtcDatetime = Field(description="创建时间（UTC）", examples=["2026-12-13T00:00:00Z"])


class SpaceMessagesPageOut(BaseModel):
    items: list[SpaceMessageOut] = Field(description="按 seq 升序排列的消息列表", examples=[[]])
    has_more: bool = Field(description="是否还有更多历史或后续消息", examples=[False])
    next_cursor: int | None = Field(default=None, description="下一页查询游标序号", examples=[None])


class SpaceRunSummaryOut(BaseModel):
    run_id: str = Field(description="运行 ID", examples=["550e8400-e29b-41d4-a716-446655440000"])
    parent_run_id: str | None = Field(
        default=None,
        description="父运行 ID；顶层主运行为空，子代理运行指向其父运行 ID",
        examples=["550e8400-e29b-41d4-a716-446655440000", None],
    )
    run_kind: Literal["main", "subagent"] = Field(
        default="main",
        description="运行类型：main 顶层主任务，subagent 幕后子代理运行",
        examples=["main", "subagent"],
    )
    execution_mode: RunExecutionMode = Field(
        default=RunExecutionMode.SYNC,
        description="运行执行模式：sync 同步等待，background 后台异步",
        examples=["sync", "background"],
    )
    handoff_from_run_id: str | None = Field(
        default=None,
        description="受控转交来源运行 ID；非转交任务为空",
        examples=["550e8400-e29b-41d4-a716-446655440000", None],
    )
    handoff_from_agent_name: str | None = Field(
        default=None,
        description="受控转交来源智能体名称；非转交任务为空",
        examples=["电网调度助手", None],
    )
    handoff_reason: str | None = Field(
        default=None,
        description="受控转交原因说明；非转交任务为空",
        examples=["该需求超出当前专职职责范围，转交对应专职继续处理", None],
    )
    session_id: str | None = Field(default=None, description="关联空间话题会话 ID", examples=["550e8400-e29b-41d4-a716-446655440000"])
    thread_id: str = Field(description="任务检查点线程 ID", examples=["550e8400-e29b-41d4-a716-446655440000"])
    agent_id: int | None = Field(default=None, description="执行智能体 ID；空值表示内置群助手", examples=[1, None])
    agent_name: str = Field(description="执行智能体名称", examples=["电网调度助手"])
    is_space_assistant: bool = Field(
        default=False,
        description="是否由协作空间内置群助手执行",
        examples=[False, True],
    )
    triggered_by_user_id: int | None = Field(default=None, description="发起人用户 ID", examples=[1])
    triggered_by_name: str = Field(description="发起人展示名", examples=["张工"])
    execution_identity: str = Field(description="实际凭据执行身份说明", examples=["借用 张工 委托凭据执行"])
    trigger_message_seq: int | None = Field(default=None, description="触发消息序号", examples=[5])
    state: RunState = Field(description="运行状态", examples=["running"])
    version: int = Field(default=0, ge=0, description="运行乐观锁版本号", examples=[1])
    failure_code: str | None = Field(default=None, description="脱敏故障码", examples=[None])
    failure_message: str | None = Field(default=None, description="可安全展示的中文失败原因说明", examples=["模型请求失败，请稍后重试或切换模型", None])
    interrupt_kind: InterruptKind | None = Field(default=None, description="当前挂起中断类型", examples=[None])
    pending_interrupt_id: str | None = Field(default=None, description="当前挂起中断 ID", examples=[None])
    can_current_user_approve: bool = Field(default=False, description="当前用户是否有权审批挂起中断", examples=[False])
    artifact_count: int = Field(default=0, ge=0, description="该任务产出的群文件数量", examples=[0])
    task_list: TaskListSnapshotOut | None = Field(
        default=None,
        description="运行期动态任务清单最新快照",
        examples=[None],
    )
    children: list["SpaceRunSummaryOut"] = Field(
        default_factory=list,
        description="该顶层任务关联的幕后子代理运行列表",
        examples=[[]],
    )
    created_at: UtcDatetime = Field(description="创建时间（UTC）", examples=["2026-12-13T00:00:00Z"])
    updated_at: UtcDatetime = Field(description="更新时间（UTC）", examples=["2026-12-13T00:00:00Z"])
    started_at: UtcDatetime | None = Field(
        default=None,
        description="运行首次进入执行态的时间（UTC）；尚未开始执行或历史数据为空",
        examples=["2026-12-16T12:00:01Z", None],
    )
    finished_at: UtcDatetime | None = Field(
        default=None,
        description="运行进入终态的时间（UTC）；运行中为空",
        examples=["2026-12-16T12:01:25Z", None],
    )
    elapsed_ms: int | None = Field(
        default=None,
        ge=0,
        description="运行进入终态后的总耗时（毫秒）；进行中为空",
        examples=[84000, None],
    )


SpaceRunSummaryOut.model_rebuild()


class SpaceMessageCreateOut(BaseModel):
    message: SpaceMessageOut = Field(description="新持久化的群消息", examples=[{}])
    runs: list[SpaceRunSummaryOut] = Field(
        default_factory=list,
        description="本次确定性唤醒并同步派生的 Agent 运行句柄列表；需路由模型判定归属话题的唤醒运行将在后台并发路由后通过空间 run.state SSE 实时推送",
        examples=[[]],
    )


class SpaceFilesAttachIn(BaseModel):
    """向协作空间群文件库批量归档已上传文件请求体。"""

    model_config = ConfigDict(extra="forbid")

    artifact_ids: list[ArtifactId] = Field(
        min_length=1,
        max_length=MAX_UPLOAD_FILES,
        description="待归档至群文件库的已上传文件 ID 列表",
        examples=[["550e8400-e29b-41d4-a716-446655440000"]],
    )


class SpaceFileOut(BaseModel):
    id: str = Field(description="群文件记录 ID", examples=["550e8400-e29b-41d4-a716-446655440000"])
    space_id: str = Field(description="所属协作空间 ID", examples=["550e8400-e29b-41d4-a716-446655440000"])
    artifact_id: str = Field(description="底层对象存储产物 ID（用于下载与预览）", examples=["550e8400-e29b-41d4-a716-446655440000"])
    filename: str = Field(description="文件名", examples=["负荷分析报告.docx"])
    media_type: str = Field(description="文件媒体类型", examples=["application/vnd.openxmlformats-officedocument.wordprocessingml.document"])
    byte_size: int = Field(ge=0, description="文件大小（字节）", examples=[20480])
    version_no: int = Field(ge=1, description="当前版本号", examples=[2])
    version_count: int = Field(default=1, ge=1, description="同名文件累计版本数", examples=[2])
    source_type: SpaceFileSource = Field(description="文件来源", examples=["agent_generated"])
    producer_user_id: int | None = Field(default=None, description="上传人或触发人用户 ID", examples=[1, None])
    producer_agent_id: int | None = Field(default=None, description="产出智能体 ID；空值表示内置群助手", examples=[1, None])
    producer_name: str = Field(description="产出者展示名称", examples=["电网调度助手"])
    run_id: str | None = Field(default=None, description="关联运行 ID", examples=[None])
    message_seq: int | None = Field(default=None, description="关联消息序号", examples=[6, None])
    change_summary: str | None = Field(default=None, description="本版本变更摘要", examples=["更新 12 月华东区负荷明细", None])
    available: bool = Field(default=True, description="底层对象存储产物是否仍处于有效可下载与可挂载状态", examples=[True, False])
    created_at: UtcDatetime = Field(description="创建时间（UTC）", examples=["2026-12-13T00:00:00Z"])
