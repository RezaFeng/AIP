from enum import StrEnum

from app.core.enums.tool import ACCESS_TIER_RANK, ToolApprovalMode, narrow_access_tier

SpaceAgentAccessTier = ToolApprovalMode


class SpaceMemberRole(StrEnum):
    OWNER, ADMIN, MEMBER = "owner", "admin", "member"


class SpaceAutoRespondMode(StrEnum):
    SMART_ASSIST, MENTION_ONLY = "smart_assist", "mention_only"


class SpaceAmbientAccessTier(StrEnum):
    INHERIT, CONTROLLED_WRITE, READ_ONLY = "inherit", "controlled_write", "read_only"


def resolve_space_access_tier(
    configured_tier: str | None, *, space_default_tier: str | None, ambient_tier: str | None = None, is_ambient: bool = False,
) -> str:
    base = (
        str(space_default_tier or SpaceAgentAccessTier.CONTROLLED_WRITE.value)
        if (configured_tier is None or str(configured_tier) == SpaceAgentAccessTier.INHERIT.value)
        else str(configured_tier)
    )
    if base not in ACCESS_TIER_RANK:
        base = ToolApprovalMode.READ_ONLY.value
    if is_ambient and ambient_tier is not None and str(ambient_tier) != SpaceAmbientAccessTier.INHERIT.value:
        return narrow_access_tier(base, ambient_tier)
    return base


class SpaceApprovalPolicy(StrEnum):
    INHERIT, TRIGGER_USER, SPACE_ADMIN, AGENT_OWNER = "inherit", "trigger_user", "space_admin", "agent_owner"


def resolve_space_approval_policy(configured_policy: str | None, *, space_default_policy: str | None) -> str:
    if configured_policy is None or str(configured_policy) == SpaceApprovalPolicy.INHERIT.value:
        return str(space_default_policy or SpaceApprovalPolicy.TRIGGER_USER.value)
    return str(configured_policy)


class SpaceAutomationManagePolicy(StrEnum):
    ADMINS_ONLY, ALL_MEMBERS = "admins_only", "all_members"


class SpaceSenderType(StrEnum):
    USER, AGENT, SYSTEM, AUTOMATION = "user", "agent", "system", "automation"


class SpaceFileSource(StrEnum):
    USER_UPLOAD, AGENT_GENERATED, AUTOMATION_GENERATED = "user_upload", "agent_generated", "automation_generated"
