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
    ENVIRONMENT_NOT_READY = "environment_not_ready"
    IDEMPOTENCY_UNVERIFIED = "idempotency_unverified"


class RecoveryPolicy(StrEnum):

    SAFE = "safe"
    IDEMPOTENT = "idempotent"
    COMPENSATED = "compensated"
    MANUAL = "manual"


class ToolResultCacheOutcome(StrEnum):

    HIT = "hit"
    MISS = "miss"
    UNAVAILABLE = "unavailable"
    BYPASS = "bypass"


class ToolInvocationState(StrEnum):

    RUNNING = "running"
    COMPLETED = "completed"
    FAILED = "failed"
    UNKNOWN = "unknown"


class ToolFeedbackFailure(StrEnum):

    INVALID_ARGUMENTS = "invalid_tool_arguments"
    SCRIPT_INPUT_REJECTED = "script_input_rejected"
    GENERATED_ARTIFACT_UNAVAILABLE = "generated_artifact_unavailable"
    REMOTE_ERROR = "remote_error"


class ToolEnvironmentState(StrEnum):

    NOT_REQUIRED = "not_required"
    PENDING = "pending"
    BUILDING = "building"
    READY = "ready"
    FAILED = "failed"


class ToolEnvironmentFailure(StrEnum):

    IMAGE_UNAVAILABLE = "image_unavailable"
    DEPENDENCIES_UNAVAILABLE = "dependencies_unavailable"
    DEPENDENCY_NETWORK_ERROR = "dependency_network_error"
    INSTALL_FAILED = "install_failed"
    BUILD_TIMEOUT = "build_timeout"
    SIZE_LIMIT = "size_limit"
    INVALID_ARTIFACT = "invalid_artifact"
    WORKER_INTERRUPTED = "worker_interrupted"
    CONFIGURATION_ERROR = "configuration_error"


class ToolLeaseKind(StrEnum):

    CALL = "call"
    PREPARATION = "preparation"


class ToolResultDelivery(StrEnum):

    STORED = "stored"
    UNAVAILABLE = "unavailable"


class ToolResultScope(StrEnum):

    MCP_RESPONSE_REDACTED = "single_response_redacted"
    SCRIPT_OUTPUT = "single_script_output"


class BuiltinCapability(StrEnum):

    CODE_EXECUTION = "code_execution"


class SandboxLeaseState(StrEnum):
    ACTIVE = "active"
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
