# -*- coding: utf-8 -*-
"""多人多智能体协作空间领域枚举定义。"""

from enum import StrEnum


class SpaceMemberRole(StrEnum):
    """协作空间真人成员角色。"""

    OWNER = "owner"
    ADMIN = "admin"
    MEMBER = "member"


class SpaceAutoRespondMode(StrEnum):
    """协作空间智能感知自动响应模式。"""

    SMART_ASSIST = "smart_assist"
    MENTION_ONLY = "mention_only"


class SpaceAgentAccessTier(StrEnum):
    """空间入驻智能体的工具读写权限档位。"""

    READ_ONLY = "read_only"
    CONTROLLED_WRITE = "controlled_write"


class SpaceApprovalPolicy(StrEnum):
    """空间内写操作审批人门禁策略。"""

    TRIGGER_USER = "trigger_user"
    SPACE_ADMIN = "space_admin"
    AGENT_OWNER = "agent_owner"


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
