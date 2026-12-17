# -*- coding: utf-8 -*-
"""多租户、组织架构、RBAC 与企业治理核心枚举定义。"""

from enum import StrEnum


class TenantKind(StrEnum):
    """租户类型。"""

    ENTERPRISE = "enterprise"
    PERSONAL = "personal"


class OrgSyncMode(StrEnum):
    """组织架构同步模式。"""

    LOCAL = "local"
    EXTERNAL_READONLY = "external_readonly"


class OrgUnitKind(StrEnum):
    """组织单元类型。"""

    COMPANY = "company"
    BUREAU = "bureau"
    DEPARTMENT = "department"
    TEAM = "team"
    VIRTUAL = "virtual"


class TenantMemberStatus(StrEnum):
    """租户成员状态。"""

    ACTIVE = "active"
    SUSPENDED = "suspended"


class RoleSubjectType(StrEnum):
    """角色绑定主体类型。"""

    USER = "user"
    ORG_UNIT = "org_unit"
    ORG_SUBTREE = "org_subtree"


class BuiltinRoleCode(StrEnum):
    """平台内置角色编码。"""

    TENANT_ADMIN = "tenant_admin"
    TENANT_SEC_ADMIN = "tenant_sec_admin"
    ORG_APPROVER = "org_approver"
    SECURITY_AUDITOR = "security_auditor"
    BUILDER = "builder"
    MEMBER = "member"


class PermissionCode(StrEnum):
    """细粒度治理权限编码。"""

    TENANT_READ = "tenant:read"
    TENANT_MANAGE = "tenant:manage"
    ORG_READ = "org:read"
    ORG_MANAGE = "org:manage"
    MEMBER_READ = "member:read"
    MEMBER_MANAGE = "member:manage"
    ROLE_READ = "role:read"
    ROLE_MANAGE = "role:manage"
    AUDIT_READ = "audit:read"
    AGENT_CREATE = "agent:create"
    AGENT_GRANT = "agent:grant"
    SKILL_CREATE = "skill:create"
    SKILL_GRANT = "skill:grant"
    MCP_CREATE = "mcp:create"
    MCP_GRANT = "mcp:grant"
    MCP_CONFIGURE_IDENTITY_PASSTHROUGH = "mcp:configure_identity_passthrough"
    MCP_CONFIGURE_4A_TOKEN_PASSTHROUGH = "mcp:configure_4a_token_passthrough"
    PROVIDER_MANAGE = "provider:manage"
    MODEL_GRANT = "model:grant"
    APPROVAL_REVIEW = "approval:review"
    SPACE_CREATE = "space:create"
    AUTOMATION_CREATE = "automation:create"


class ResourceType(StrEnum):
    """可授权治理资产类型。"""

    MCP_CONNECTION = "mcp_connection"
    SKILL = "skill"
    AGENT = "agent"
    MODEL = "model"


class GranteeType(StrEnum):
    """资产授权目标主体类型。"""

    PLATFORM_ALL = "platform_all"
    TENANT = "tenant"
    ORG_SUBTREE = "org_subtree"
    ORG_UNIT = "org_unit"
    ROLE = "role"
    COLLAB_SPACE = "collab_space"
    USER = "user"


class GrantAccessLevel(StrEnum):
    """资产授权访问级别。"""

    USE = "use"
    MANAGE = "manage"


class ApprovalTicketKind(StrEnum):
    """审批工单类型。"""

    SKILL_PUBLISH = "skill_publish"
    MCP_PUBLISH = "mcp_publish"
    MCP_ACCESS_REQUEST = "mcp_access_request"
    AGENT_PUBLISH = "agent_publish"
    MODEL_PUBLISH = "model_publish"


class ApprovalTicketState(StrEnum):
    """审批工单状态。"""

    PENDING = "pending"
    APPROVED = "approved"
    REJECTED = "rejected"
    CANCELLED = "cancelled"


class AssetOwnerScope(StrEnum):
    """治理资产归属作用域。"""

    PLATFORM = "platform"
    TENANT = "tenant"


class AssetPublishStatus(StrEnum):
    """治理资产发布状态。"""

    DRAFT = "draft"
    PENDING_APPROVAL = "pending_approval"
    PUBLISHED = "published"
    PUBLISHED_WITH_DRAFT = "published_with_draft"
