from enum import StrEnum


class ToolKind(StrEnum):

    MCP = "mcp"


class ToolEffect(StrEnum):

    READ = "read"
    WRITE = "write"


class ToolApprovalMode(StrEnum):

    INHERIT = "inherit"
    READ_ONLY = "read_only"
    CONTROLLED_WRITE = "controlled_write"
    AUTO_APPROVE = "auto_approve"


CONCRETE_ACCESS_TIERS: tuple[ToolApprovalMode, ...] = (
    ToolApprovalMode.READ_ONLY,
    ToolApprovalMode.CONTROLLED_WRITE,
    ToolApprovalMode.AUTO_APPROVE,
)

ACCESS_TIER_RANK: dict[str, int] = {
    ToolApprovalMode.READ_ONLY.value: 0,
    ToolApprovalMode.CONTROLLED_WRITE.value: 1,
    ToolApprovalMode.AUTO_APPROVE.value: 2,
}


def narrow_access_tier(*tiers: str | None) -> str:
    """按最小权限单调收紧多个权限档位（忽略 None/inherit；遇未知值 fail-closed 至 read_only）。"""
    active = [str(t) for t in tiers if t is not None and str(t) != ToolApprovalMode.INHERIT.value]
    if not active:
        return ToolApprovalMode.CONTROLLED_WRITE.value
    if any(t not in ACCESS_TIER_RANK for t in active):
        return ToolApprovalMode.READ_ONLY.value
    return min(active, key=lambda t: ACCESS_TIER_RANK[t])


class ToolCallability(StrEnum):

    DIRECT = "direct"
    APPROVAL_REQUIRED = "approval_required"
    BLOCKED = "blocked"


class ToolAuthOutcome(StrEnum):
    """统一工具授权决策结果。"""

    ALLOW = "allow"
    DENY = "deny"
    REQUIRE_APPROVAL = "require_approval"


class ToolAuthReason(StrEnum):
    """统一工具授权决策的稳定机器可读原因码。"""

    ALLOWED = "allowed"
    APPROVAL_REQUIRED = "approval_required"
    READ_ONLY_PERMISSION = "read_only_permission"
    READONLY_WORKSPACE = "readonly_workspace"
    INVALID_POLICY = "invalid_policy"
    PRINCIPAL_INACTIVE = "principal_inactive"
    TENANT_MISMATCH = "tenant_mismatch"
    PROJECT_UNAVAILABLE = "project_unavailable"
    SPACE_UNAVAILABLE = "space_unavailable"
    SPACE_MEMBER_INACTIVE = "space_member_inactive"
    SPACE_DELEGATOR_INACTIVE = "space_delegator_inactive"
    AGENT_REVOKED = "agent_revoked"
    AUTOMATION_OWNER_INACTIVE = "automation_owner_inactive"
    UNATTENDED_POLICY_EXCEEDS_GRANT = "unattended_policy_exceeds_grant"
    DELEGATION_CAPABILITY_ESCALATION = "delegation_capability_escalation"
    DELEGATION_SCOPE_MISMATCH = "delegation_scope_mismatch"
    RESOURCE_UNPUBLISHED = "resource_unpublished"
    RESOURCE_UNBOUND = "resource_unbound"
    CREDENTIALS_UNAVAILABLE = "credentials_unavailable"
    DENY_UNAPPROVED = "deny_unapproved"
    UNCONFIRMED_WRITE = "unconfirmed_write"
    SKILL_DISALLOWED = "skill_disallowed"
    CAPABILITY_DENIED = "capability_denied"
    DELEGATION_DEPTH_EXCEEDED = "delegation_depth_exceeded"


class CapabilityResource(StrEnum):
    """细粒度能力模型覆盖的资源域。"""

    WORKSPACE = "workspace"
    SANDBOX = "sandbox"
    ARTIFACT = "artifact"
    MCP = "mcp"
    AGENT = "agent"
    MEMORY = "memory"
    AUTOMATION = "automation"
    CONTROL_PLANE = "control_plane"


class CapabilityOperation(StrEnum):
    """细粒度能力模型覆盖的操作动词。"""

    READ = "read"
    WRITE = "write"
    EXECUTE = "execute"
    PUBLISH = "publish"
    INVOKE = "invoke"
    DELEGATE = "delegate"
    CREATE = "create"
    MANAGE = "manage"


class ToolActionDomain(StrEnum):
    """工具动作所属的语义策略域（取代零散布尔标志）。"""

    CONTROL_PLANE = "control_plane"
    EPHEMERAL_SANDBOX = "ephemeral_sandbox"
    ORCHESTRATION_DISPATCH = "orchestration_dispatch"
    PERSISTENT_ACTION = "persistent_action"
    EXTERNAL_CONNECTOR = "external_connector"


class ToolBlockReason(StrEnum):

    ACCESS_DENIED = "access_denied"
    DISABLED = "disabled"
    VERSION_UNAVAILABLE = "version_unavailable"
    UNVERIFIED = "unverified"
    CREDENTIALS_REVOKED = "credentials_revoked"
    CREDENTIALS_NOT_SHARED = "credentials_not_shared"
    CONNECTION_UNAVAILABLE = "connection_unavailable"
    CONNECTION_DISABLED = "connection_disabled"


class RecoveryPolicy(StrEnum):

    SAFE = "safe"
    IDEMPOTENT = "idempotent"
    COMPENSATED = "compensated"
    MANUAL = "manual"


class ToolFeedbackFailure(StrEnum):

    INVALID_ARGUMENTS = "invalid_tool_arguments"
    GENERATED_ARTIFACT_UNAVAILABLE = "generated_artifact_unavailable"
    REMOTE_ERROR = "remote_error"


class ToolLeaseKind(StrEnum):

    CALL = "call"


class ToolResultDelivery(StrEnum):

    STORED = "stored"
    UNAVAILABLE = "unavailable"


class BuiltinCapability(StrEnum):

    CODE_EXECUTION = "code_execution"
    SUBAGENT_DELEGATION = "subagent_delegation"


class SandboxLeaseState(StrEnum):
    PROVISIONING = "provisioning"
    ACTIVE = "active"
    HIBERNATING = "hibernating"
    HIBERNATED = "hibernated"
    DESTROYED = "destroyed"


class SandboxBackendMode(StrEnum):
    AUTO = "auto"
    OPENSANDBOX = "opensandbox"
    BWRAP = "bwrap"


class ToolSchemaMode(StrEnum):
    STATIC = "static"
    DYNAMIC = "dynamic"


class SessionApprovalScope(StrEnum):
    ONCE = "once"
    TOOL = "tool"
    ALL = "all"


class SessionApprovalMode(StrEnum):
    ASK = "ask"
    ALLOW_TOOLS = "allow_tools"
    ALLOW_ALL = "allow_all"
