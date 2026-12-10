# -*- coding: utf-8 -*-
"""内网推理引擎与模型族方言矩阵、流式思考解析器、超窗指纹与统一异常体系（纯逻辑，零 DB 依赖）。"""

from collections.abc import Mapping, Sequence
from dataclasses import dataclass, field, replace
import ipaddress
import json
from typing import Any

import httpx
from langchain_core.exceptions import ContextOverflowError
from langchain_core.messages import AIMessage, BaseMessage

from app.core.custom_exception import CustomException
from app.core.enums.model import ModelFamily, ModelKind, ModelThinkingMode, ProviderKind
from app.core.enums.run import RunModelFailureReason

_FORBIDDEN_HEADER_NAMES = frozenset({"host", "content-length", "transfer-encoding"})
_ALLOWED_HEADER_SYMBOLS = frozenset("!#$%&'*+-.^_`|~")
_BLOCKED_METADATA_HOSTS = frozenset(
    {
        "169.254.169.254",
        "metadata.google.internal",
        "metadata.goog",
        "fd00:ec2::254",
    }
)


class ProviderError(Exception):
    """模型网关基础异常。"""


class ProviderStatusError(ProviderError):
    """上游返回非 2xx HTTP 状态码（仅保存结构化元信息，不外泄上游敏感正文）。"""

    def __init__(
        self,
        status_code: int,
        *,
        body: Any = None,
        headers: Mapping[str, str] | None = None,
        message: str = "上游推理服务返回错误状态",
    ) -> None:
        super().__init__(message)
        self.status_code = int(status_code)
        self.body = body
        self.headers = {str(k).lower(): str(v) for k, v in (headers or {}).items()}


class ProviderConnectionError(ProviderError):
    """网络建连或传输异常。"""


class ProviderTimeoutError(TimeoutError, ProviderError):
    """上游建连、首字节 Prefill 或流式分片空闲超时。"""

    def __init__(self, message: str = "模型上游读取超时", *, phase: str = "read") -> None:
        super().__init__(message)
        self.phase = phase


class ProviderContextOverflowError(ContextOverflowError, ProviderError):
    """明确识别的上下文长度超限异常。"""


class ModelRetryWindowExpired(TimeoutError, ProviderError):
    """模型重试总窗口到期。"""


class EndpointCircuitOpenError(ProviderError):
    """节点处于熔断冷却期或并发满载。"""

    def __init__(self, status_code: int, retry_after: float) -> None:
        super().__init__("推理节点正在冷却")
        self.status_code = int(status_code)
        self.retry_after = float(retry_after)


@dataclass(frozen=True, slots=True)
class DialectProfile:
    """引擎 × 模型族 × 模型级覆盖合并后的不可变方言配置。"""

    thinking_param_style: str = "chat_template_kwargs"
    parse_inline_think_tags: bool = True
    think_open_tag: str = "<think>"
    think_close_tag: str = "</think>"
    reasoning_history_policy: str = "keep_in_turn_strip_cross_turn"
    supports_stream_usage: bool = True
    supports_parallel_tool_calls: bool = True
    structured_output_mode: str = "json_schema"
    default_sampling: Mapping[str, Any] = field(default_factory=dict)
    rerank_path: str = "/rerank"
    ocr_mode: str = "openai_vision"
    ocr_path: str = "/ocr"


_ENGINE_DEFAULTS: dict[str, dict[str, Any]] = {
    ProviderKind.OPENAI_COMPATIBLE: {
        "thinking_param_style": "chat_template_kwargs",
        "parse_inline_think_tags": True,
        "supports_stream_usage": True,
        "supports_parallel_tool_calls": True,
        "structured_output_mode": "json_schema",
        "rerank_path": "/rerank",
        "ocr_mode": "openai_vision",
    },
    ProviderKind.VLLM: {
        "thinking_param_style": "chat_template_kwargs",
        "parse_inline_think_tags": True,
        "supports_stream_usage": True,
        "supports_parallel_tool_calls": True,
        "structured_output_mode": "json_schema",
        "rerank_path": "/rerank",
        "ocr_mode": "openai_vision",
    },
    ProviderKind.SGLANG: {
        "thinking_param_style": "chat_template_kwargs",
        "parse_inline_think_tags": True,
        "supports_stream_usage": True,
        "supports_parallel_tool_calls": True,
        "structured_output_mode": "json_schema",
        "rerank_path": "/rerank",
        "ocr_mode": "openai_vision",
    },
    ProviderKind.MINDIE: {
        "thinking_param_style": "chat_template_kwargs",
        "parse_inline_think_tags": True,
        "supports_stream_usage": False,
        "supports_parallel_tool_calls": False,
        "structured_output_mode": "tool_calling",
        "rerank_path": "/rerank",
        "ocr_mode": "openai_vision",
    },
    ProviderKind.TEI: {
        "thinking_param_style": "none",
        "parse_inline_think_tags": False,
        "supports_stream_usage": False,
        "supports_parallel_tool_calls": False,
        "structured_output_mode": "tool_calling",
        "rerank_path": "/rerank",
        "ocr_mode": "openai_vision",
    },
    ProviderKind.PADDLEOCR: {
        "thinking_param_style": "none",
        "parse_inline_think_tags": False,
        "supports_stream_usage": False,
        "supports_parallel_tool_calls": False,
        "structured_output_mode": "tool_calling",
        "rerank_path": "/rerank",
        "ocr_mode": "paddle_rest",
        "ocr_path": "/ocr",
    },
}

_FAMILY_DEFAULTS: dict[str, dict[str, Any]] = {
    ModelFamily.GENERAL: {},
    ModelFamily.QWEN: {
        "thinking_param_style": "chat_template_kwargs",
        "parse_inline_think_tags": True,
        "reasoning_history_policy": "keep_in_turn_strip_cross_turn",
        "default_sampling": {"top_p": 0.95, "top_k": 20},
    },
    ModelFamily.DEEPSEEK: {
        "thinking_param_style": "chat_template_kwargs",
        "parse_inline_think_tags": True,
        "reasoning_history_policy": "keep_in_turn_strip_cross_turn",
        "default_sampling": {"top_p": 0.95},
    },
    ModelFamily.MINIMAX: {
        "thinking_param_style": "chat_template_kwargs",
        "parse_inline_think_tags": True,
        "reasoning_history_policy": "keep_in_turn_strip_cross_turn",
        "default_sampling": {"top_p": 0.95},
    },
    ModelFamily.PADDLEOCR: {
        "thinking_param_style": "none",
        "parse_inline_think_tags": False,
        "ocr_mode": "openai_vision",
    },
}


def resolve_dialect(
    provider_kind: str,
    model_family: str = ModelFamily.GENERAL,
    overrides: Mapping[str, Any] | None = None,
) -> DialectProfile:
    """按 引擎默认 -> 模型族默认 -> 模型显式覆盖 的优先级合成不可变方言配置。"""
    merged: dict[str, Any] = {}
    merged.update(_ENGINE_DEFAULTS.get(provider_kind, _ENGINE_DEFAULTS[ProviderKind.OPENAI_COMPATIBLE]))
    family_patch = _FAMILY_DEFAULTS.get(model_family, {})
    merged.update(family_patch)
    # PaddleOCR 专用引擎保持 paddle_rest，除非显式覆盖
    if provider_kind == ProviderKind.PADDLEOCR and "ocr_mode" not in (overrides or {}):
        merged["ocr_mode"] = "paddle_rest"
    if isinstance(overrides, Mapping):
        for key in (
            "thinking_param_style",
            "parse_inline_think_tags",
            "think_open_tag",
            "think_close_tag",
            "reasoning_history_policy",
            "supports_stream_usage",
            "supports_parallel_tool_calls",
            "structured_output_mode",
            "rerank_path",
            "ocr_mode",
            "ocr_path",
        ):
            if key in overrides and overrides[key] is not None:
                merged[key] = overrides[key]
        if isinstance(overrides.get("default_sampling"), Mapping):
            base_sampling = dict(merged.get("default_sampling") or {})
            base_sampling.update(overrides["default_sampling"])
            merged["default_sampling"] = base_sampling
    return replace(DialectProfile(), **merged)


def build_thinking_payload(dialect: DialectProfile, thinking_mode: str | None) -> dict[str, Any]:
    """根据方言与思考偏好生成注入请求体的思考控制参数。"""
    mode = ModelThinkingMode(thinking_mode or ModelThinkingMode.AUTO)
    if mode == ModelThinkingMode.AUTO or dialect.thinking_param_style == "none":
        return {}
    enabled = mode == ModelThinkingMode.ENABLED
    style = dialect.thinking_param_style
    if style == "chat_template_kwargs":
        return {"chat_template_kwargs": {"enable_thinking": enabled}}
    if style == "enable_thinking":
        return {"enable_thinking": enabled}
    if style == "thinking_object":
        return {"thinking": {"type": "enabled" if enabled else "disabled"}}
    if style == "reasoning_effort":
        return {"reasoning_effort": "medium" if enabled else "none"}
    return {}


class InlineThinkStreamParser:
    """零多余缓冲的流式 <think>...</think> 状态机，支持跨 chunk 标签边界拆分。"""

    def __init__(self, open_tag: str = "<think>", close_tag: str = "</think>") -> None:
        self._open_tag = open_tag
        self._close_tag = close_tag
        self._in_think = False
        self._pending = ""

    @staticmethod
    def _partial_suffix_len(text: str, tag: str) -> int:
        max_check = min(len(text), len(tag) - 1)
        for length in range(max_check, 0, -1):
            if text.endswith(tag[:length]):
                return length
        return 0

    def feed(self, chunk: str) -> tuple[str, str]:
        """输入增量文本，返回 (content_delta, reasoning_delta)。"""
        if not chunk:
            return "", ""
        buf = self._pending + chunk
        self._pending = ""
        content_parts: list[str] = []
        reasoning_parts: list[str] = []

        while buf:
            target = self._close_tag if self._in_think else self._open_tag
            idx = buf.find(target)
            if idx != -1:
                prefix = buf[:idx]
                if prefix:
                    (reasoning_parts if self._in_think else content_parts).append(prefix)
                buf = buf[idx + len(target) :]
                self._in_think = not self._in_think
                continue
            partial = self._partial_suffix_len(buf, target)
            if partial > 0:
                emit = buf[:-partial]
                self._pending = buf[-partial:]
            else:
                emit = buf
            if emit:
                (reasoning_parts if self._in_think else content_parts).append(emit)
            break

        return "".join(content_parts), "".join(reasoning_parts)

    def flush(self) -> tuple[str, str]:
        """流结束时冲出残留的未匹配前缀。"""
        if not self._pending:
            return "", ""
        rem = self._pending
        self._pending = ""
        return ("", rem) if self._in_think else (rem, "")


def split_inline_think_tags(
    text: str,
    *,
    open_tag: str = "<think>",
    close_tag: str = "</think>",
) -> tuple[str, str]:
    """非流式拆分内联 <think> 块，返回 (clean_content, reasoning_text)。"""
    if not text or open_tag not in text:
        return text, ""
    parser = InlineThinkStreamParser(open_tag=open_tag, close_tag=close_tag)
    c1, r1 = parser.feed(text)
    c2, r2 = parser.flush()
    return (c1 + c2).lstrip("\n"), (r1 + r2).strip()


def apply_reasoning_history_policy(
    messages: Sequence[dict[str, Any]],
    policy: str = "keep_in_turn_strip_cross_turn",
) -> list[dict[str, Any]]:
    """按模型族策略处理历史消息中的 reasoning_content：轮内工具轨迹保留，跨用户轮自动剥离。"""
    if not messages:
        return []
    last_user_idx = -1
    for idx in range(len(messages) - 1, -1, -1):
        if messages[idx].get("role") == "user":
            last_user_idx = idx
            break
    cleaned: list[dict[str, Any]] = []
    for idx, msg in enumerate(messages):
        if "reasoning_content" not in msg:
            cleaned.append(msg)
            continue
        keep = policy == "keep_in_turn_strip_cross_turn" and idx > last_user_idx
        if keep:
            cleaned.append(msg)
        else:
            copied = dict(msg)
            copied.pop("reasoning_content", None)
            cleaned.append(copied)
    return cleaned


def parse_completion_json(body: str) -> dict[str, Any]:
    """解析标准 JSON 或内网网关用 SSE data: 包裹的非流式补全响应。"""
    text = body.strip()
    is_sse_wrapped = text.startswith("data:")
    if is_sse_wrapped:
        lines = [line for line in text.splitlines() if line.strip()]
        if lines and lines[-1].strip() == "data: [DONE]":
            lines.pop()
        text = "\n".join(line[5:].strip() if line.strip().startswith("data:") else line for line in lines).strip()
    data = json.loads(text)
    if not isinstance(data, dict):
        raise ValueError("模型响应必须为 JSON 对象")
    if is_sse_wrapped:
        choices = data.get("choices")
        if not isinstance(choices, list) or not choices or not all(isinstance(item, dict) and isinstance(item.get("message"), dict) for item in choices):
            raise ValueError("非流式兼容响应必须包含完整消息")
    return data


def public_reasoning_text(message: BaseMessage | AIMessage) -> str:
    """从 AIMessage / AIMessageChunk 中统一提取公开推理文本。"""
    kwargs = getattr(message, "additional_kwargs", None) or {}
    for key in ("reasoning_content", "reasoning"):
        value = kwargs.get(key)
        if isinstance(value, str) and value:
            return value
    content = getattr(message, "content", None)
    if isinstance(content, list):
        thinking = "".join(
            block["thinking"]
            for block in content
            if isinstance(block, dict) and block.get("type") == "thinking" and isinstance(block.get("thinking"), str)
        )
        if thinking:
            return thinking
    blocks = getattr(message, "content_blocks", None) or ()
    parts = [
        block["reasoning"]
        for block in blocks
        if isinstance(block, dict) and block.get("type") == "reasoning" and isinstance(block.get("reasoning"), str)
    ]
    return "".join(parts)


def _body_indicates_context_overflow(body: Any) -> bool:
    if isinstance(body, dict):
        inner = body.get("error", body)
        if isinstance(inner, dict):
            code = str(inner.get("code") or "").lower()
            if code in {"context_length_exceeded", "max_tokens_exceeded", "prompt_too_long"}:
                return True
            message = str(inner.get("message") or "").lower()
        else:
            message = str(inner or "").lower()
    elif isinstance(body, str):
        message = body.lower()
    else:
        return False

    if not message:
        return False
    # 覆盖 OpenAI / vLLM / SGLang / 华为 MindIE 全部超窗错误指纹
    patterns = (
        ("maximum context length", "tokens"),
        ("context length", "longer than"),
        ("context_length_exceeded", ""),
        ("exceeds max_input_len", ""),
        ("maximum sequence length", ""),
        ("max_model_len", ""),
        ("prompt is too long", ""),
        ("input token", "exceed"),
        ("input length", "exceed"),
    )
    return any(first in message and (not second or second in message) for first, second in patterns)


def is_model_context_overflow(error: BaseException) -> bool:
    """识别 SDK 上下文异常及 vLLM / SGLang / MindIE / OpenAI 兼容超窗拒绝。"""
    current: BaseException | None = error
    seen: set[int] = set()
    while current is not None and id(current) not in seen and len(seen) < 8:
        seen.add(id(current))
        if isinstance(current, (ContextOverflowError, ProviderContextOverflowError)):
            return True
        if isinstance(current, ProviderStatusError) and current.status_code in {400, 413, 422}:
            if _body_indicates_context_overflow(current.body):
                return True
        # 兼容可能来自外部或测试构造的带 body/status_code 的异常（如 openai.BadRequestError）
        status_code = getattr(current, "status_code", None)
        body = getattr(current, "body", None)
        if status_code in {400, 413, 422} and body is not None and _body_indicates_context_overflow(body):
            return True
        current = current.__cause__ or current.__context__
    return False


def classify_model_failure(error: BaseException) -> tuple[str, int | None]:
    """读取有界异常链中的结构化 HTTP 状态，不暴露上游错误正文。"""
    context_overflow = is_model_context_overflow(error)
    current: BaseException | None = error
    seen: set[int] = set()
    status: int | None = None
    while current is not None and id(current) not in seen and len(seen) < 8:
        seen.add(id(current))
        candidate = getattr(current, "status_code", None)
        if candidate is None:
            candidate = getattr(getattr(current, "response", None), "status_code", None)
        if type(candidate) is int and 400 <= candidate <= 599:
            status = candidate
            reason = {
                404: RunModelFailureReason.NOT_FOUND,
                401: RunModelFailureReason.AUTHENTICATION,
                403: RunModelFailureReason.ACCESS_DENIED,
            }.get(status)
            if reason is not None and not context_overflow:
                return reason, status
        current = current.__cause__ or current.__context__
    return RunModelFailureReason.CONTEXT if context_overflow else RunModelFailureReason.UPSTREAM, status


def validate_base_url(value: str | None) -> str:
    """规范化内网推理根地址：放行私网 RFC1918/localhost，阻断云元数据地址与非法 URL。"""
    if not value or not value.strip():
        raise CustomException(status_code=400, custom_code=10006, detail="推理服务根地址不能为空")
    try:
        url = httpx.URL(value.strip())
    except httpx.InvalidURL:
        raise CustomException(status_code=400, custom_code=10006, detail="推理服务根地址无效") from None
    if url.scheme not in {"http", "https"} or not url.host or url.username or url.password or url.query or url.fragment:
        raise CustomException(status_code=400, custom_code=10006, detail="推理服务根地址无效")
    host = url.host.lower().strip("[]")
    if host in _BLOCKED_METADATA_HOSTS:
        raise CustomException(status_code=400, custom_code=10006, detail="禁止使用云元数据服务地址")
    try:
        ip = ipaddress.ip_address(host)
        if ip.is_link_local:
            raise CustomException(status_code=400, custom_code=10006, detail="禁止使用链路本地元数据地址")
    except ValueError:
        pass
    return str(url).rstrip("/")


def validate_headers(headers: Mapping[str, str]) -> None:
    """校验内网自定义或敏感请求头；放行 X-Api-Key 等鉴权头，仅阻止破坏 HTTP 帧的保留头。"""
    if len(headers) > 32:
        raise CustomException(status_code=400, custom_code=10006, detail="自定义请求头数量超过限制")
    for name, value in headers.items():
        valid_name = bool(name) and len(name) <= 128 and name.isascii() and all(ch.isalnum() or ch in _ALLOWED_HEADER_SYMBOLS for ch in name)
        if not valid_name or not isinstance(value, str) or len(value) > 4096 or any(ord(ch) < 32 or ord(ch) == 127 for ch in value):
            raise CustomException(status_code=400, custom_code=10006, detail="自定义请求头无效")
        try:
            httpx.Headers({name: value})
        except (ValueError, TypeError):
            raise CustomException(status_code=400, custom_code=10006, detail="自定义请求头无效") from None
        if name.lower() in _FORBIDDEN_HEADER_NAMES:
            raise CustomException(status_code=400, custom_code=10006, detail="自定义请求头包含传输保留字段")


def infer_model_metadata(external_id: str, provider_kind: str = ProviderKind.OPENAI_COMPATIBLE) -> tuple[ModelKind, ModelFamily]:
    """根据上游模型 ID 与引擎类型推断模态与模型族预设，仅作导入默认建议。"""
    lowered = external_id.lower()
    if provider_kind == ProviderKind.PADDLEOCR or "paddleocr" in lowered or "ocr" in lowered:
        return ModelKind.OCR, ModelFamily.PADDLEOCR if "paddle" in lowered else ModelFamily.GENERAL
    if "rerank" in lowered or "bge-reranker" in lowered:
        kind = ModelKind.RERANK
    elif "embed" in lowered or "bge-m3" in lowered or "bge-large" in lowered or "text-embedding" in lowered:
        kind = ModelKind.EMBEDDING
    else:
        kind = ModelKind.CHAT

    if "qwen" in lowered:
        family = ModelFamily.QWEN
    elif "deepseek" in lowered:
        family = ModelFamily.DEEPSEEK
    elif "minimax" in lowered:
        family = ModelFamily.MINIMAX
    else:
        family = ModelFamily.GENERAL
    return kind, family
