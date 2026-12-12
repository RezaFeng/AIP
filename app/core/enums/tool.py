from enum import StrEnum


class ToolKind(StrEnum):

    SCRIPT = "script"
    MCP = "mcp"


class ScriptLanguage(StrEnum):

    PYTHON = "python"
    BASH = "bash"


class ToolEffect(StrEnum):

    READ = "read"
    WRITE = "write"


class ToolApprovalMode(StrEnum):

    INHERIT = "inherit"
    WRITES = "writes"
    ALWAYS = "always"
    NEVER = "never"


class ToolCallability(StrEnum):

    DIRECT = "direct"
    APPROVAL_REQUIRED = "approval_required"
    BLOCKED = "blocked"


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
