# -*- coding: utf-8 -*-
"""多人多智能体协作空间领域枚举定义。"""

from enum import StrEnum

from app.core.enums.tool import ACCESS_TIER_RANK, ToolApprovalMode, narrow_access_tier


class SpaceMemberRole(StrEnum):
    """协作空间真人成员角色。"""

    OWNER = "owner"
    ADMIN = "admin"
    MEMBER = "member"


class SpaceAutoRespondMode(StrEnum):
    """协作空间智能感知自动响应模式。"""

    SMART_ASSIST = "smart_assist"
    MENTION_ONLY = "mention_only"


SpaceAgentAccessTier = ToolApprovalMode
"""空间默认及入驻智能体的工具权限档位（与 ToolApprovalMode 共享单一真相源）。"""


class SpaceAmbientAccessTier(StrEnum):
    """协作空间智能感知（AMBIENT）触发时的工具权限档位上限。"""

    INHERIT = "inherit"
    CONTROLLED_WRITE = "controlled_write"
    READ_ONLY = "read_only"


def resolve_space_access_tier(
    configured_tier: str | None,
    *,
    space_default_tier: str | None,
    ambient_tier: str | None = None,
    is_ambient: bool = False,
) -> str:
    """将群内智能体/群助手配置档位解析为具体三档，并在智能感知触发时按群感知档位单调收紧。"""
    if configured_tier is None or str(configured_tier) == SpaceAgentAccessTier.INHERIT.value:
        base = str(space_default_tier or SpaceAgentAccessTier.CONTROLLED_WRITE.value)
    else:
        base = str(configured_tier)
    if base not in ACCESS_TIER_RANK:
        base = ToolApprovalMode.READ_ONLY.value
    if is_ambient and ambient_tier is not None and str(ambient_tier) != SpaceAmbientAccessTier.INHERIT.value:
        return narrow_access_tier(base, ambient_tier)
    return base


class SpaceApprovalPolicy(StrEnum):
    """空间内写操作审批人门禁策略（单员/群助手支持 inherit 跟随群默认）。"""

    INHERIT = "inherit"
    TRIGGER_USER = "trigger_user"
    SPACE_ADMIN = "space_admin"
    AGENT_OWNER = "agent_owner"


def resolve_space_approval_policy(
    configured_policy: str | None,
    *,
    space_default_policy: str | None,
) -> str:
    """将单员或群助手审批人策略解析为具体审批策略（inherit 或 None 回退至群默认）。"""
    if configured_policy is None or str(configured_policy) == SpaceApprovalPolicy.INHERIT.value:
        return str(space_default_policy or SpaceApprovalPolicy.TRIGGER_USER.value)
    return str(configured_policy)


class SpaceAutomationManagePolicy(StrEnum):
    """空间自动任务管理权限策略。"""

    ADMINS_ONLY = "admins_only"
    ALL_MEMBERS = "all_members"


class SpaceSenderType(StrEnum):
    """空间时间线消息发送方类型。"""

    USER = "user"
    AGENT = "agent"
    SYSTEM = "system"
    AUTOMATION = "automation"


class SpaceFileSource(StrEnum):
    """空间群文件来源分类。"""

    USER_UPLOAD = "user_upload"
    AGENT_GENERATED = "agent_generated"
    AUTOMATION_GENERATED = "automation_generated"
