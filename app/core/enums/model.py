# -*- coding: utf-8 -*-
"""内网多模态模型供应商、能力探测与上下文预算枚举。"""

from enum import StrEnum


class ProviderKind(StrEnum):
    """受支持的内网推理引擎与兼容协议类型。"""

    OPENAI_COMPATIBLE = "openai_compatible"
    VLLM = "vllm"
    SGLANG = "sglang"
    MINDIE = "mindie"
    TEI = "tei"
    PADDLEOCR = "paddleocr"


class ProviderAuthType(StrEnum):
    """内网模型通道支持的认证策略。"""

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
    OCR = "ocr"


class ModelFamily(StrEnum):
    """内置方言与推荐采样策略对应的主流模型族。"""

    GENERAL = "general"
    QWEN = "qwen"
    DEEPSEEK = "deepseek"
    MINIMAX = "minimax"
    PADDLEOCR = "paddleocr"


class ModelDefaultSlot(StrEnum):
    """平台按业务角色划分的全局唯一默认模型槽位。"""

    CHAT = "chat_default"
    SUMMARY = "summary_default"
    EMBEDDING = "embedding_default"
    RERANK = "rerank_default"
    OCR = "ocr_default"


class ModelThinkingMode(StrEnum):
    """单次模型调用的思考偏好，默认遵循上游或方言预设。"""

    AUTO = "auto"
    ENABLED = "enabled"
    DISABLED = "disabled"


class UpstreamRetryOperation(StrEnum):
    """彼此独立的模型请求操作类型。"""

    CHAT = "chat"
    SUMMARY = "summary"


class ModelOutputLimitReason(StrEnum):
    """统一大小写后的各推理引擎输出额度耗尽标记。"""

    LENGTH = "length"
    MAX_TOKENS = "max_tokens"
    MAX_OUTPUT_TOKENS = "max_output_tokens"


class ModelCapability(StrEnum):
    """模型声明或实际验证的能力标签。"""

    TEXT = "text"
    VISION = "vision"
    TOOLS = "tools"
    STREAMING = "streaming"
    STRUCTURED_OUTPUT = "structured_output"
    REASONING = "reasoning"
    EMBEDDING = "embedding"
    RERANK = "rerank"
    OCR = "ocr"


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


class ContextBudgetScope(StrEnum):
    """区分已构造的完整请求与提前拒绝时仅有的当前输入下限。"""

    COMPLETE_REQUEST = "complete_request"
    CURRENT_INPUT_LOWER_BOUND = "current_input_lower_bound"
