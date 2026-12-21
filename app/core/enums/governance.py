from enum import StrEnum


class TenantKind(StrEnum):
    ENTERPRISE, PERSONAL = "enterprise", "personal"


class OrgSyncMode(StrEnum):
    LOCAL, EXTERNAL_READONLY = "local", "external_readonly"


class OrgUnitKind(StrEnum):
    COMPANY, BUREAU, DEPARTMENT, TEAM, VIRTUAL = "company", "bureau", "department", "team", "virtual"


class TenantMemberStatus(StrEnum):
    ACTIVE, SUSPENDED = "active", "suspended"


class RoleSubjectType(StrEnum):
    USER, ORG_UNIT, ORG_SUBTREE = "user", "org_unit", "org_subtree"


class BuiltinRoleCode(StrEnum):
    TENANT_ADMIN, TENANT_SEC_ADMIN, ORG_APPROVER = "tenant_admin", "tenant_sec_admin", "org_approver"
    SECURITY_AUDITOR, BUILDER, MEMBER = "security_auditor", "builder", "member"


class PermissionCode(StrEnum):
    TENANT_READ, TENANT_MANAGE, ORG_READ, ORG_MANAGE = "tenant:read", "tenant:manage", "org:read", "org:manage"
    MEMBER_READ, MEMBER_MANAGE, ROLE_READ, ROLE_MANAGE, AUDIT_READ = "member:read", "member:manage", "role:read", "role:manage", "audit:read"
    AGENT_CREATE, AGENT_GRANT, SKILL_CREATE, SKILL_GRANT = "agent:create", "agent:grant", "skill:create", "skill:grant"
    MCP_CREATE, MCP_GRANT = "mcp:create", "mcp:grant"
    MCP_CONFIGURE_IDENTITY_PASSTHROUGH = "mcp:configure_identity_passthrough"
    MCP_CONFIGURE_4A_TOKEN_PASSTHROUGH = "mcp:configure_4a_token_passthrough"
    PROVIDER_MANAGE, MODEL_GRANT, APPROVAL_REVIEW = "provider:manage", "model:grant", "approval:review"
    SPACE_CREATE, AUTOMATION_CREATE = "space:create", "automation:create"


class ResourceType(StrEnum):
    MCP_CONNECTION, SKILL, AGENT, MODEL = "mcp_connection", "skill", "agent", "model"


class GranteeType(StrEnum):
    PLATFORM_ALL, TENANT, ORG_SUBTREE, ORG_UNIT, ROLE, COLLAB_SPACE, USER = (
        "platform_all",
        "tenant",
        "org_subtree",
        "org_unit",
        "role",
        "collab_space",
        "user",
    )


class GrantAccessLevel(StrEnum):
    USE, MANAGE = "use", "manage"


class ApprovalTicketKind(StrEnum):
    SKILL_PUBLISH, MCP_PUBLISH, MCP_ACCESS_REQUEST, AGENT_PUBLISH, MODEL_PUBLISH = (
        "skill_publish",
        "mcp_publish",
        "mcp_access_request",
        "agent_publish",
        "model_publish",
    )


class ApprovalTicketState(StrEnum):
    PENDING, APPROVED, REJECTED, CANCELLED = "pending", "approved", "rejected", "cancelled"


class AssetOwnerScope(StrEnum):
    PLATFORM, TENANT = "platform", "tenant"


class AssetPublishStatus(StrEnum):
    DRAFT, PENDING_APPROVAL, PUBLISHED, PUBLISHED_WITH_DRAFT = "draft", "pending_approval", "published", "published_with_draft"
