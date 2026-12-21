from enum import StrEnum


class ProviderKind(StrEnum):
    OPENAI_CHAT, OPENAI_RESPONSES = "openai_chat", "openai_responses"


class ProviderAuthType(StrEnum):
    NONE, BEARER, API_KEY_HEADER, STATIC_HEADERS = "none", "bearer", "api_key_header", "static_headers"
    OAUTH2_CLIENT_CREDENTIALS, HMAC_AK_SK = "oauth2_client_credentials", "hmac_ak_sk"


class ModelKind(StrEnum):
    CHAT, EMBEDDING, RERANK = "chat", "embedding", "rerank"


class ModelDefaultSlot(StrEnum):
    CHAT, SUMMARY, EMBEDDING, RERANK = "chat_default", "summary_default", "embedding_default", "rerank_default"


class ModelThinkingMode(StrEnum):
    AUTO, ENABLED, DISABLED, LOW, MEDIUM, HIGH = "auto", "enabled", "disabled", "low", "medium", "high"


class UpstreamRetryOperation(StrEnum):
    CHAT, SUMMARY = "chat", "summary"


class ModelCallRole(StrEnum):
    PRIMARY, SUBAGENT, COMPACTION_SUMMARY = "primary", "subagent", "compaction_summary"
    SPACE_ROUTER, MEMORY_EXTRACTION, ADMIN_PROBE = "space_router", "memory_extraction", "admin_probe"


class ModelOutputLimitReason(StrEnum):
    LENGTH, MAX_TOKENS, MAX_OUTPUT_TOKENS = "length", "max_tokens", "max_output_tokens"


class ModelCapability(StrEnum):
    TEXT, VISION, TOOLS, STREAMING = "text", "vision", "tools", "streaming"
    STRUCTURED_OUTPUT, REASONING, EMBEDDING, RERANK = "structured_output", "reasoning", "embedding", "rerank"


class ModelProbeStatus(StrEnum):
    IDLE, VERIFIED, FAILED = "idle", "verified", "failed"


class ModelProbeFailure(StrEnum):
    AUTHENTICATION, MODEL_NOT_FOUND, INVALID_REQUEST, RATE_LIMIT = "authentication", "model_not_found", "invalid_request", "rate_limit"
    TIMEOUT, NETWORK, UPSTREAM, INVALID_RESPONSE = "timeout", "network", "upstream", "invalid_response"
    UNSUPPORTED_CAPABILITY, OUTPUT_LIMIT = "unsupported_capability", "output_limit"
