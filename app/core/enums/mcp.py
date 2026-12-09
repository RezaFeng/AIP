from enum import StrEnum


class McpTransport(StrEnum):
    STREAMABLE_HTTP = "streamable_http"


class McpAuthType(StrEnum):
    NONE = "none"
    BEARER = "bearer"
    API_KEY = "api_key"


class McpSelectionMode(StrEnum):
    ALL = "all"
    SELECTED = "selected"


class McpApprovalConstraint(StrEnum):
    UNTRUSTED_TOOL = "untrusted_shared_tool"
    CALLER = "caller_requires_approval"
    DEPLOYMENT = "deployment_requires_approval"
