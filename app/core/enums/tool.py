from enum import StrEnum


class ToolKind(StrEnum):
    MCP = "mcp"


class ToolEffect(StrEnum):
    READ, WRITE = "read", "write"


class ToolApprovalMode(StrEnum):
    INHERIT, READ_ONLY, CONTROLLED_WRITE, AUTO_APPROVE = "inherit", "read_only", "controlled_write", "auto_approve"


CONCRETE_ACCESS_TIERS: tuple[ToolApprovalMode, ...] = (ToolApprovalMode.READ_ONLY, ToolApprovalMode.CONTROLLED_WRITE, ToolApprovalMode.AUTO_APPROVE)
ACCESS_TIER_RANK: dict[str, int] = {ToolApprovalMode.READ_ONLY.value: 0, ToolApprovalMode.CONTROLLED_WRITE.value: 1, ToolApprovalMode.AUTO_APPROVE.value: 2}


def narrow_access_tier(*tiers: str | None) -> str:
    active = [str(t) for t in tiers if t is not None and str(t) != ToolApprovalMode.INHERIT.value]
    if not active:
        return ToolApprovalMode.CONTROLLED_WRITE.value
    if any(t not in ACCESS_TIER_RANK for t in active):
        return ToolApprovalMode.READ_ONLY.value
    return min(active, key=lambda t: ACCESS_TIER_RANK[t])


class ToolCallability(StrEnum):
    DIRECT, APPROVAL_REQUIRED, BLOCKED = "direct", "approval_required", "blocked"


class ToolAuthOutcome(StrEnum):
    ALLOW, DENY, REQUIRE_APPROVAL = "allow", "deny", "require_approval"


class ToolAuthReason(StrEnum):
    ALLOWED, APPROVAL_REQUIRED, READ_ONLY_PERMISSION, READONLY_WORKSPACE = "allowed", "approval_required", "read_only_permission", "readonly_workspace"
    INVALID_POLICY, PRINCIPAL_INACTIVE, TENANT_MISMATCH = "invalid_policy", "principal_inactive", "tenant_mismatch"
    PROJECT_UNAVAILABLE, SPACE_UNAVAILABLE, SPACE_MEMBER_INACTIVE = "project_unavailable", "space_unavailable", "space_member_inactive"
    SPACE_DELEGATOR_INACTIVE, AGENT_REVOKED, AUTOMATION_OWNER_INACTIVE = "space_delegator_inactive", "agent_revoked", "automation_owner_inactive"
    UNATTENDED_POLICY_EXCEEDS_GRANT, DELEGATION_CAPABILITY_ESCALATION = "unattended_policy_exceeds_grant", "delegation_capability_escalation"
    DELEGATION_SCOPE_MISMATCH, RESOURCE_UNPUBLISHED, RESOURCE_UNBOUND = "delegation_scope_mismatch", "resource_unpublished", "resource_unbound"
    CREDENTIALS_UNAVAILABLE, DENY_UNAPPROVED, UNCONFIRMED_WRITE = "credentials_unavailable", "deny_unapproved", "unconfirmed_write"
    SKILL_DISALLOWED, CAPABILITY_DENIED, DELEGATION_DEPTH_EXCEEDED = "skill_disallowed", "capability_denied", "delegation_depth_exceeded"


class CapabilityResource(StrEnum):
    WORKSPACE, SANDBOX, ARTIFACT, MCP = "workspace", "sandbox", "artifact", "mcp"
    AGENT, MEMORY, AUTOMATION, CONTROL_PLANE = "agent", "memory", "automation", "control_plane"


class CapabilityOperation(StrEnum):
    READ, WRITE, EXECUTE, PUBLISH = "read", "write", "execute", "publish"
    INVOKE, DELEGATE, CREATE, MANAGE = "invoke", "delegate", "create", "manage"


class ToolActionDomain(StrEnum):
    CONTROL_PLANE, EPHEMERAL_SANDBOX, ORCHESTRATION_DISPATCH = "control_plane", "ephemeral_sandbox", "orchestration_dispatch"
    PERSISTENT_ACTION, EXTERNAL_CONNECTOR = "persistent_action", "external_connector"


class ToolBlockReason(StrEnum):
    ACCESS_DENIED, DISABLED, VERSION_UNAVAILABLE, UNVERIFIED = "access_denied", "disabled", "version_unavailable", "unverified"
    CREDENTIALS_REVOKED, CREDENTIALS_NOT_SHARED = "credentials_revoked", "credentials_not_shared"
    CONNECTION_UNAVAILABLE, CONNECTION_DISABLED = "connection_unavailable", "connection_disabled"


class RecoveryPolicy(StrEnum):
    SAFE, IDEMPOTENT, COMPENSATED, MANUAL = "safe", "idempotent", "compensated", "manual"


class ToolFeedbackFailure(StrEnum):
    INVALID_ARGUMENTS, GENERATED_ARTIFACT_UNAVAILABLE, REMOTE_ERROR = "invalid_tool_arguments", "generated_artifact_unavailable", "remote_error"


class ToolLeaseKind(StrEnum):
    CALL = "call"


class ToolResultDelivery(StrEnum):
    STORED, UNAVAILABLE = "stored", "unavailable"


class BuiltinCapability(StrEnum):
    CODE_EXECUTION, SUBAGENT_DELEGATION = "code_execution", "subagent_delegation"


class SandboxLeaseState(StrEnum):
    PROVISIONING, ACTIVE, HIBERNATING, HIBERNATED, DESTROYED = "provisioning", "active", "hibernating", "hibernated", "destroyed"


class SandboxBackendMode(StrEnum):
    AUTO, OPENSANDBOX, BWRAP = "auto", "opensandbox", "bwrap"


class ToolSchemaMode(StrEnum):
    STATIC, DYNAMIC = "static", "dynamic"


class SessionApprovalScope(StrEnum):
    ONCE, TOOL, ALL = "once", "tool", "all"


class SessionApprovalMode(StrEnum):
    ASK, ALLOW_TOOLS, ALLOW_ALL = "ask", "allow_tools", "allow_all"
