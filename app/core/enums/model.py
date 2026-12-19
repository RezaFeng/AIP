# -*- coding: utf-8 -*-
"""模型协议、能力探测、后台探测状态与上下文预算枚举。"""

from enum import StrEnum


class ProviderKind(StrEnum):
    """受支持的推理网关与开放协议类型。"""

    OPENAI_CHAT = "openai_chat"
    OPENAI_RESPONSES = "openai_responses"


class ProviderAuthType(StrEnum):
    """模型通道支持的认证策略。"""

    NONE = "none"
    BEARER = "bearer"
    API_KEY_HEADER = "api_key_header"
    STATIC_HEADERS = "static_headers"
    OAUTH2_CLIENT_CREDENTIALS = "oauth2_client_credentials"
    HMAC_AK_SK = "hmac_ak_sk"


class ModelKind(StrEnum):
    """平台一等支持的模型模态类别。"""

    CHAT = "chat"
    EMBEDDING = "embedding"
    RERANK = "rerank"


class ModelDefaultSlot(StrEnum):
    """平台按业务角色划分的全局唯一默认模型槽位。"""

    CHAT = "chat_default"
    SUMMARY = "summary_default"
    EMBEDDING = "embedding_default"
    RERANK = "rerank_default"


class ModelThinkingMode(StrEnum):
    """单次模型调用的思考偏好与推理强度档位，默认 auto 遵循上游或方言预设。"""

    AUTO = "auto"
    ENABLED = "enabled"
    DISABLED = "disabled"
    LOW = "low"
    MEDIUM = "medium"
    HIGH = "high"


class UpstreamRetryOperation(StrEnum):
    """彼此独立的模型请求操作类型。"""

    CHAT = "chat"
    SUMMARY = "summary"


class ModelCallRole(StrEnum):
    """统一模型请求治理中的调用业务身份（用于预算归属、防失控熔断与分角色审计）。"""

    PRIMARY = "primary"
    SUBAGENT = "subagent"
    COMPACTION_SUMMARY = "compaction_summary"
    SPACE_ROUTER = "space_router"
    MEMORY_EXTRACTION = "memory_extraction"
    ADMIN_PROBE = "admin_probe"


class ModelOutputLimitReason(StrEnum):
    """统一大小写后的各推理引擎输出额度耗尽标记。"""

    LENGTH = "length"
    MAX_TOKENS = "max_tokens"
    MAX_OUTPUT_TOKENS = "max_output_tokens"


class ModelCapability(StrEnum):
    """模型实际验证或人工覆写的能力标签。"""

    TEXT = "text"
    VISION = "vision"
    TOOLS = "tools"
    STREAMING = "streaming"
    STRUCTURED_OUTPUT = "structured_output"
    REASONING = "reasoning"
    EMBEDDING = "embedding"
    RERANK = "rerank"


class ModelProbeStatus(StrEnum):
    """模型最近一次连通性探测状态。"""

    IDLE = "idle"
    VERIFIED = "verified"
    FAILED = "failed"


class ModelProbeFailure(StrEnum):
    """模型与能力探测的脱敏故障类别。"""

    AUTHENTICATION = "authentication"
    MODEL_NOT_FOUND = "model_not_found"
    INVALID_REQUEST = "invalid_request"
    RATE_LIMIT = "rate_limit"
    TIMEOUT = "timeout"
    NETWORK = "network"
    UPSTREAM = "upstream"
    INVALID_RESPONSE = "invalid_response"
    UNSUPPORTED_CAPABILITY = "unsupported_capability"
    OUTPUT_LIMIT = "output_limit"
