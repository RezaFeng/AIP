# -*- coding: utf-8 -*-
"""智能体配置与多智能体委派契约（v2）。"""

from decimal import Decimal
from typing import Annotated

from pydantic import BaseModel, ConfigDict, Field, StringConstraints, field_validator, model_validator

from app.core.config import get_config
from app.core.enums.agent import AgentDelegationMode, AgentWorkspaceMode
from app.core.enums.common import Visibility
from app.core.enums.governance import AssetOwnerScope, AssetPublishStatus
from app.core.enums.mcp import McpSelectionMode
from app.core.enums.model import ModelThinkingMode
from app.core.enums.tool import BuiltinCapability, ToolApprovalMode
from app.core.http import UtcDatetime
from app.schemas.runtime_limits import ModelTimeout, OutputTokens, ToolTimeout

AgentName = Annotated[str, StringConstraints(strip_whitespace=True, min_length=1, max_length=128)]
TagLabel = Annotated[str, StringConstraints(strip_whitespace=True, min_length=1, max_length=32)]


class DelegationCardIn(BaseModel):
    model_config = ConfigDict(extra="forbid")

    delegation_mode: AgentDelegationMode = Field(
        default=AgentDelegationMode.AUTO_ROUTABLE,
        description="委派模式：auto_routable 允许主控自动路由，explicit_only 仅允许显式 @ 指定，disabled 禁止委派",
        examples=["auto_routable"],
    )
    when_to_use: str | None = Field(
        default=None,
        max_length=512,
        description="触发路由条件说明，指导主控助手何时应委派给此专职智能体",
        examples=["涉及财务报销政策核对、发票合规审核或预算汇总时优先委派"],
    )
    non_goals: str | None = Field(
        default=None,
        max_length=512,
        description="负面职责边界说明，明确不适合交给该智能体的场景",
        examples=["不处理通用文案润色或非财务类系统代码开发"],
    )
    input_hint: str | None = Field(
        default=None,
        max_length=512,
        description="主控编写委派简报时应提供的关键输入要素提示",
        examples=["需写明涉及的费用类型、金额区间与对应制度文件名称"],
    )
    output_contract: str | None = Field(
        default=None,
        max_length=512,
        description="期望子代理返回的交付结构或格式约定",
        examples=["输出结论摘要、命中条款引用与待确认项清单"],
    )
    workspace_mode: AgentWorkspaceMode = Field(
        default=AgentWorkspaceMode.ISOLATED,
        description="作为子代理执行时的工作区模式：isolated 独立隔离读写（默认），readonly 只读隔离，shared 显式共享读写",
        examples=["isolated", "readonly", "shared"],
    )


class DelegationCardOut(DelegationCardIn):
    pass


class AgentMcpConnectionIn(BaseModel):
    model_config = ConfigDict(extra="forbid")

    connection_id: int = Field(gt=0, description="关联的 MCP 连接 ID", examples=[1])
    selection_mode: McpSelectionMode = Field(
        default=McpSelectionMode.ALL,
        description="连接下工具选择模式（all 全部或 selected 白名单）",
        examples=["all"],
    )
    allowed_tool_names: list[Annotated[str, Field(min_length=1, max_length=128)]] = Field(
        default_factory=list,
        max_length=128,
        description="白名单模式下允许调用的远端工具名列表",
        examples=[["search_docs"]],
    )
    approval_mode: ToolApprovalMode = Field(
        default=ToolApprovalMode.INHERIT,
        description="该连接在当前 Agent 下的审批覆盖策略",
        examples=["inherit"],
    )

    @model_validator(mode="after")
    def normalize_selection(self):
        self.allowed_tool_names = list(dict.fromkeys(self.allowed_tool_names))
        if self.selection_mode == McpSelectionMode.ALL:
            self.allowed_tool_names = []
        elif not self.allowed_tool_names:
            raise ValueError("指定白名单模式至少需要选择一个 MCP 工具")
        return self


class AgentCreateIn(BaseModel):
    model_config = ConfigDict(extra="forbid")

    name: AgentName = Field(description="智能体名称", examples=["需求分析助手"])
    description: str | None = Field(default=None, max_length=1024, description="智能体描述", examples=["分析业务需求"])
    icon: str | None = Field(default=None, max_length=128, description="图标标识", examples=["bot"])
    category: str | None = Field(default=None, max_length=64, description="智能体分类标签", examples=["研发"])
    tags: list[TagLabel] = Field(default_factory=list, max_length=16, description="智能体检索标签列表", examples=[["需求", "架构"]])
    system_prompt: str = Field(default="", max_length=32768, description="系统指令", examples=["请使用简洁语言回答"])
    welcome_message: str | None = Field(default=None, max_length=2048, description="欢迎语", examples=["你好，请描述需求"])
    default_model_id: int | None = Field(default=None, gt=0, description="默认模型 ID；留空表示跟随对话模型", examples=[1, None])
    summary_model_id: int | None = Field(default=None, gt=0, description="上下文摘要专用快模型 ID；留空回退平台默认", examples=[2])
    fallback_model_ids: list[int] = Field(default_factory=list, max_length=5, description="主模型不可用时的有序备选模型 ID 列表", examples=[[2]])
    temperature: Decimal = Field(default=Decimal("1"), ge=0, le=2, decimal_places=2, description="生成温度", examples=["0.70"])
    max_output_tokens: OutputTokens | None = Field(
        default_factory=lambda: get_config().AGENT_DEFAULT_MAX_OUTPUT_TOKENS,
        description="单次最大输出 Token 数；null 表示不向供应商指定额度",
        examples=[None, 8192],
    )
    thinking_mode: ModelThinkingMode = Field(default=ModelThinkingMode.AUTO, description="思考模式", examples=["auto"])
    model_timeout_seconds: ModelTimeout | None = Field(
        default_factory=lambda: get_config().AGENT_DEFAULT_MODEL_TIMEOUT_SECONDS,
        description="单次模型生成超时秒数；null 不设置平台倒计时",
        examples=[60, None],
    )
    tool_timeout_seconds: ToolTimeout = Field(
        default_factory=lambda: get_config().AGENT_DEFAULT_TOOL_TIMEOUT_SECONDS,
        description="单次工具执行超时秒数",
        examples=[30],
    )
    enabled: bool = Field(default=True, description="是否启用", examples=[True])
    scope: AssetOwnerScope = Field(
        default=AssetOwnerScope.TENANT,
        description="创建归属作用域：tenant 租户级，platform 平台级统发（仅平台管理员可用）",
        examples=["tenant"],
    )
    builtin_capabilities: list[BuiltinCapability] = Field(
        default_factory=lambda: [BuiltinCapability.CODE_EXECUTION, BuiltinCapability.SUBAGENT_DELEGATION],
        description="Agent 启用的平台内置能力列表",
        examples=[["code_execution", "subagent_delegation"]],
    )
    delegation_card: DelegationCardIn = Field(
        default_factory=DelegationCardIn,
        description="多智能体协作委派契约配置",
        examples=[{"delegation_mode": "auto_routable"}],
    )
    prompt_variables: list[Annotated[str, StringConstraints(strip_whitespace=True, min_length=1, max_length=32)]] = Field(
        default_factory=list,
        max_length=16,
        description="启用的安全运行时指令模板变量名列表",
        examples=[["current_date", "user_name"]],
    )
    skill_ids: list[int] = Field(default_factory=list, description="关联的可见 Skill ID", examples=[[1, 2]])
    mcp_connections: list[AgentMcpConnectionIn] = Field(default_factory=list, description="按连接选择的 MCP 工具集", examples=[[]])

    @field_validator("builtin_capabilities")
    @classmethod
    def _dedupe_capabilities(cls, value: list[BuiltinCapability]) -> list[BuiltinCapability]:
        return list(dict.fromkeys(value))

    @field_validator("tags", "prompt_variables")
    @classmethod
    def _dedupe_strings(cls, value: list[str]) -> list[str]:
        return list(dict.fromkeys(value))

    @field_validator("fallback_model_ids")
    @classmethod
    def _dedupe_fallbacks(cls, value: list[int]) -> list[int]:
        if any(item <= 0 for item in value):
            raise ValueError("备选模型 ID 须为正整数")
        return list(dict.fromkeys(value))


class AgentUpdateIn(BaseModel):
    model_config = ConfigDict(extra="forbid")

    name: AgentName | None = Field(default=None, description="智能体名称", examples=["需求分析助手"])
    description: str | None = Field(default=None, max_length=1024, description="智能体描述", examples=["分析业务需求"])
    icon: str | None = Field(default=None, max_length=128, description="图标标识", examples=["bot"])
    category: str | None = Field(default=None, max_length=64, description="智能体分类标签", examples=["研发"])
    tags: list[TagLabel] | None = Field(default=None, max_length=16, description="智能体检索标签列表", examples=[["需求"]])
    system_prompt: str | None = Field(default=None, max_length=32768, description="系统指令", examples=["请使用简洁语言回答"])
    welcome_message: str | None = Field(default=None, max_length=2048, description="欢迎语", examples=["你好，请描述需求"])
    default_model_id: int | None = Field(default=None, gt=0, description="默认模型 ID；null 表示跟随对话模型", examples=[1, None])
    summary_model_id: int | None = Field(default=None, gt=0, description="上下文摘要专用快模型 ID；null 清除", examples=[2, None])
    fallback_model_ids: list[int] | None = Field(default=None, max_length=5, description="备选模型 ID 列表；空列表清除", examples=[[2]])
    temperature: Decimal | None = Field(default=None, ge=0, le=2, decimal_places=2, description="生成温度", examples=["0.70"])
    max_output_tokens: OutputTokens | None = Field(default=None, description="单次最大输出 Token 数；null 清除", examples=[4096, None])
    thinking_mode: ModelThinkingMode | None = Field(default=None, description="思考模式", examples=["disabled"])
    model_timeout_seconds: ModelTimeout | None = Field(default=None, description="单次模型生成超时秒数；null 清除", examples=[60, None])
    tool_timeout_seconds: ToolTimeout | None = Field(default=None, description="单次工具执行超时秒数", examples=[30])
    enabled: bool | None = Field(default=None, description="是否启用", examples=[True])
    builtin_capabilities: list[BuiltinCapability] | None = Field(default=None, description="替换平台内置能力开关", examples=[["code_execution"]])
    delegation_card: DelegationCardIn | None = Field(default=None, description="替换多智能体协作委派契约", examples=[{"delegation_mode": "explicit_only"}])
    prompt_variables: list[Annotated[str, StringConstraints(strip_whitespace=True, min_length=1, max_length=32)]] | None = Field(
        default=None,
        max_length=16,
        description="替换启用的安全运行时指令模板变量名列表",
        examples=[["current_date"]],
    )
    skill_ids: list[int] | None = Field(default=None, description="替换关联的 Skill ID 列表", examples=[[1, 2]])
    mcp_connections: list[AgentMcpConnectionIn] | None = Field(default=None, description="替换 MCP 连接工具选择", examples=[[]])

    @field_validator("builtin_capabilities")
    @classmethod
    def _dedupe_optional_capabilities(cls, value: list[BuiltinCapability] | None) -> list[BuiltinCapability] | None:
        return None if value is None else list(dict.fromkeys(value))

    @field_validator("tags", "prompt_variables")
    @classmethod
    def _dedupe_optional_strings(cls, value: list[str] | None) -> list[str] | None:
        return None if value is None else list(dict.fromkeys(value))

    @field_validator("fallback_model_ids")
    @classmethod
    def _dedupe_optional_fallbacks(cls, value: list[int] | None) -> list[int] | None:
        if value is None:
            return None
        if any(item <= 0 for item in value):
            raise ValueError("备选模型 ID 须为正整数")
        return list(dict.fromkeys(value))


class AgentOut(BaseModel):
    model_config = ConfigDict(from_attributes=True, populate_by_name=True)

    id: int = Field(description="智能体 ID", examples=[1])
    owner_id: int = Field(description="智能体所有者 ID", examples=[1])
    name: str = Field(description="智能体名称", examples=["需求分析助手"])
    description: str | None = Field(description="智能体描述", examples=["分析业务需求"])
    icon: str | None = Field(description="图标标识", examples=["bot"])
    category: str | None = Field(default=None, description="智能体分类标签", examples=["研发"])
    tags: list[str] = Field(default_factory=list, description="智能体检索标签列表", examples=[["需求"]])
    system_prompt: str = Field(description="当前系统指令", examples=["请使用简洁语言回答"])
    welcome_message: str | None = Field(description="欢迎语", examples=["你好，请描述需求"])
    default_model_id: int | None = Field(default=None, description="默认模型 ID", examples=[1, None])
    summary_model_id: int | None = Field(default=None, description="上下文摘要专用快模型 ID", examples=[2, None])
    fallback_model_ids: list[int] = Field(default_factory=list, description="有序备选模型 ID 列表", examples=[[2]])
    temperature: Decimal = Field(description="生成温度", examples=["0.70"])
    max_output_tokens: int | None = Field(description="单次最大输出 Token 数", examples=[4096, None])
    thinking_mode: ModelThinkingMode = Field(description="模型思考模式", examples=["auto"])
    model_timeout_seconds: int | None = Field(description="单次模型生成超时秒数", examples=[60, None])
    tool_timeout_seconds: int = Field(description="单次工具执行超时秒数", examples=[30])
    enabled: bool = Field(description="是否启用", examples=[True])
    visibility: Visibility = Field(
        default=Visibility.PRIVATE,
        description="智能体可见范围：private 仅创建者私有，public 平台内公开可用",
        examples=["private"],
    )
    share_scope: str = Field(
        default="private",
        description="共享授权范围（private 仅私有、scoped 指定主体共享、tenant 全租户共享、platform 平台共享）",
        examples=["private", "scoped", "tenant"],
    )
    owner_scope: AssetOwnerScope = Field(
        default=AssetOwnerScope.TENANT,
        description="资产归属作用域：tenant 租户级，platform 平台级统发",
        examples=["tenant"],
    )
    publish_status: AssetPublishStatus = Field(
        default=AssetPublishStatus.DRAFT,
        description="资产发布状态：draft 草稿，pending_approval 审批中，published 已发布，published_with_draft 已发布但有未发布改动",
        examples=["draft"],
    )
    published_version: int | None = Field(default=None, ge=1, description="当前已发布对外生效的配置版本号", examples=[1, None])
    has_unpublished_changes: bool = Field(default=False, description="是否存在尚未对外发布的草稿改动", examples=[False])
    pending_ticket_id: str | None = Field(default=None, description="当前待审批的发布工单 ID", examples=[None])
    can_edit: bool = Field(default=False, description="当前用户是否可编辑该智能体", examples=[True])
    can_publish: bool = Field(default=False, description="当前用户是否可发起发布或变更共享范围", examples=[True])
    can_grant: bool = Field(default=False, description="当前用户是否拥有该智能体的管理员授权权限", examples=[False])
    is_system_default: bool = Field(default=False, description="是否为用户个人专属默认主控智能体", examples=[False])
    builtin_capabilities: list[BuiltinCapability] = Field(default_factory=list, description="启用的平台内置能力列表", examples=[["code_execution"]])
    delegation_card: DelegationCardOut = Field(
        default_factory=DelegationCardOut,
        description="多智能体协作委派契约",
        examples=[{"delegation_mode": "auto_routable"}],
    )
    prompt_variables: list[str] = Field(default_factory=list, description="启用的安全运行时指令模板变量", examples=[["current_date"]])
    version: int = Field(description="配置乐观锁版本号", examples=[1])
    skill_ids: list[int] = Field(default_factory=list, description="关联的 Skill ID", examples=[[1, 2]])
    mcp_connections: list[AgentMcpConnectionIn] = Field(default_factory=list, description="关联的 MCP 连接列表", examples=[[]])
    selectable: bool | None = Field(default=None, description="作为委派对象时模型是否可用", examples=[True, None])
    notice: str | None = Field(default=None, description="不可委派原因说明", examples=[None])
    created_at: UtcDatetime = Field(validation_alias="create_time", description="创建时间（UTC）", examples=["2026-12-10T10:00:00Z"])
    updated_at: UtcDatetime = Field(validation_alias="update_time", description="更新时间（UTC）", examples=["2026-12-10T10:00:00Z"])


class AgentPageOut(BaseModel):
    items: list[AgentOut] = Field(description="当前页的智能体配置", examples=[[]])
    total: int = Field(ge=0, description="符合条件的总数", examples=[1])
    page: int = Field(ge=1, description="页码", examples=[1])
    page_size: int = Field(ge=1, description="每页数量", examples=[20])


class DefaultAgentSummaryOut(BaseModel):
    id: int = Field(description="用户个人专属默认主控智能体 ID", examples=[1])
    name: str = Field(description="默认主控展示名称", examples=["Leader Agent"])
    description: str | None = Field(description="默认主控简介", examples=["用户个人专属默认主控智能体"])
    welcome_message: str | None = Field(description="欢迎语", examples=["你好！输入问题即可开始对话"])
    default_model_id: int | None = Field(default=None, description="默认模型 ID", examples=[1, None])
    is_system_default: bool = Field(default=True, description="用户个人专属默认主控标记", examples=[True])
    enabled: bool = Field(default=True, description="是否启用", examples=[True])
    visibility: Visibility = Field(
        default=Visibility.PRIVATE,
        description="智能体可见范围：private 仅创建者私有，public 平台内公开可用",
        examples=["private", "public"],
    )
    share_scope: str = Field(
        default="private",
        description="共享授权范围（private 仅私有、scoped 指定主体共享、tenant 全租户共享、platform 平台共享）",
        examples=["private", "scoped", "tenant"],
    )
    can_edit: bool = Field(default=False, description="当前用户是否具有编辑权限（个人默认主控仅本人可编辑）", examples=[True])
    version: int = Field(default=1, description="配置乐观锁版本号", examples=[1])
    config: AgentOut | None = Field(default=None, description="用户个人专属默认主控的完整配置", examples=[None])


class AgentOutdatedBindingOut(BaseModel):
    resource_type: str = Field(description="资源类型：skill", examples=["skill"])
    resource_id: int = Field(description="资源 ID", examples=[1])
    name: str = Field(description="资源名称", examples=["财务核对技能"])
    pinned_version: int = Field(description="当前锁定版本号", examples=[1])
    latest_version: int = Field(description="最新已发布版本号", examples=[2])


class AgentBindingsHealthOut(BaseModel):
    outdated_count: int = Field(description="落后于最新版本的技能绑定数量", examples=[1])
    items: list[AgentOutdatedBindingOut] = Field(description="过期技能绑定明细列表", examples=[[]])


class AgentBindingsUpgradeIn(BaseModel):
    model_config = ConfigDict(extra="forbid")

    upgrade_skills: bool = Field(default=True, description="是否升级过期 Skill 绑定至最新版本", examples=[True])


class AgentBindingsUpgradeOut(BaseModel):
    upgraded_skills: int = Field(ge=0, description="本次升级的 Skill 数量", examples=[1])
    agent: AgentOut = Field(description="升级后的智能体最新配置", examples=[{}])
