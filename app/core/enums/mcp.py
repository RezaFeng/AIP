from enum import StrEnum


class McpTransport(StrEnum):
    STREAMABLE_HTTP = "streamable_http"


class McpAuthType(StrEnum):
    NONE, BEARER, API_KEY = "none", "bearer", "api_key"


class McpSelectionMode(StrEnum):
    ALL, SELECTED = "all", "selected"


class McpApprovalConstraint(StrEnum):
    UNTRUSTED_TOOL, CALLER, DEPLOYMENT = "untrusted_shared_tool", "caller_requires_approval", "deployment_requires_approval"


class McpUserBindingMode(StrEnum):
    NONE, PAIRING_CODE, OAUTH_REDIRECT, USER_SECRET, UPSTREAM_4A_TOKEN = (
        "none", "pairing_code", "oauth_redirect", "user_secret", "upstream_4a_token",
    )
