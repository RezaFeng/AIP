from enum import StrEnum


class McpTransport(StrEnum):
    STREAMABLE_HTTP = "streamable_http"
    STDIO = "stdio"


class McpAuthType(StrEnum):
    NONE = "none"
    BEARER = "bearer"
    API_KEY = "api_key"


class McpSelectionMode(StrEnum):
    ALL = "all"
    SELECTED = "selected"


class McpApprovalConstraint(StrEnum):
    UNTRUSTED_TOOL = "untrusted_shared_tool"
    UNTRUSTED_READ = "untrusted_read_declaration"
    CALLER = "caller_requires_approval"
    DEPLOYMENT = "deployment_requires_approval"


class McpToolSchemaMode(StrEnum):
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
