# -*- coding: utf-8 -*-
"""极薄协议方言配置、历史思考剥离、超窗指纹与统一异常体系（纯逻辑，零 DB 依赖）。"""

from collections.abc import Mapping, Sequence
from dataclasses import dataclass, replace
import ipaddress
from typing import Any

import httpx
from pydantic_ai.exceptions import ModelContextWindowExceededError
from pydantic_ai.messages import (
    ModelMessage,
    ModelRequest,
    ModelResponse,
    PartDeltaEvent,
    PartStartEvent,
    ThinkingPart,
    ThinkingPartDelta,
    UserPromptPart,
)

from app.core.custom_exception import CustomException
from app.core.enums.model import ModelKind, ModelThinkingMode, ProviderKind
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


class ProviderContextOverflowError(ProviderError):
    """明确识别的上下文长度超限异常。"""


class ModelRetryWindowExpired(TimeoutError, ProviderError):
    """模型重试总窗口到期。"""


class ModelCircuitOpenError(ProviderError):
    """模型处于熔断冷却期或并发槽位等待超时。"""

    def __init__(self, status_code: int, retry_after: float) -> None:
        super().__init__("模型通道正在冷却或达到并发上限")
        self.status_code = int(status_code)
        self.retry_after = float(retry_after)


@dataclass(frozen=True, slots=True)
class DialectProfile:
    """协议级与模型级覆盖合成后的不可变方言配置。"""

    thinking_param_style: str = "auto"
    parse_inline_think_tags: bool = True
    think_open_tag: str = "<think>"
    think_close_tag: str = "</think>"
    initial_in_think: bool = False
    reasoning_history_policy: str = "keep_in_turn_strip_cross_turn"
    supports_stream_usage: bool = True
    supports_parallel_tool_calls: bool = True
    send_prompt_cache_key: bool = False
    structured_output_mode: str = "json_schema"
    rerank_path: str = "/rerank"


def resolve_dialect(overrides: Mapping[str, Any] | None = None) -> DialectProfile:
    """基于协议默认参数与模型级 dialect_config 合成不可变方言配置。"""
    if not isinstance(overrides, Mapping):
        return DialectProfile()
    patch: dict[str, Any] = {}
    for key in (
        "thinking_param_style",
        "parse_inline_think_tags",
        "think_open_tag",
        "think_close_tag",
        "initial_in_think",
        "reasoning_history_policy",
        "supports_stream_usage",
        "supports_parallel_tool_calls",
        "send_prompt_cache_key",
        "structured_output_mode",
        "rerank_path",
    ):
        if key in overrides and overrides[key] is not None:
            patch[key] = overrides[key]
    return replace(DialectProfile(), **patch) if patch else DialectProfile()


_CHAT_TEMPLATE_KWARGS_FAMILIES = ("qwen", "qwq", "glm", "internlm", "minimax", "yi", "baichuan", "hunyuan")
_OPENAI_O_SERIES_PREFIXES = ("o1", "o3", "o4")


def infer_thinking_param_style(
    dialect: DialectProfile,
    *,
    provider_kind: str = ProviderKind.OPENAI_CHAT,
    external_id: str = "",
    has_reasoning: bool = False,
) -> str:
    """结合显式方言配置、协议类型与模型族自动推断生效的思考控制参数风格。"""
    if dialect.thinking_param_style not in {"auto", ""}:
        return dialect.thinking_param_style
    if not has_reasoning:
        return "none"
    ext = (external_id or "").strip().lower()
    leaf = ext.rsplit("/", 1)[-1]
    if leaf.startswith(_OPENAI_O_SERIES_PREFIXES):
        return "openai_o_series"
    if provider_kind == ProviderKind.OPENAI_RESPONSES or leaf.startswith(("gpt-5", "gpt-6")):
        return "reasoning_effort"
    if "deepseek" in ext:
        return "deepseek"
    if "doubao" in ext or "seed" in ext:
        return "thinking_object"
    if any(fam in ext for fam in _CHAT_TEMPLATE_KWARGS_FAMILIES):
        return "chat_template_kwargs"
    return "none"


def supports_reasoning_effort(
    dialect: DialectProfile,
    *,
    provider_kind: str = ProviderKind.OPENAI_CHAT,
    external_id: str = "",
    has_reasoning: bool = False,
) -> bool:
    """判断推理模型是否支持 low / medium / high 三档思考强度调节。"""
    return (
        infer_thinking_param_style(
            dialect,
            provider_kind=provider_kind,
            external_id=external_id,
            has_reasoning=has_reasoning,
        )
        in {"reasoning_effort", "openai_o_series", "deepseek"}
    )


def build_thinking_payload(
    dialect: DialectProfile,
    thinking_mode: str | None,
    *,
    provider_kind: str | None = None,
    external_id: str | None = None,
    has_reasoning: bool | None = None,
) -> dict[str, Any]:
    """根据方言与思考偏好生成注入请求体的思考控制参数（auto 模式与非推理模型不注入字段）。"""
    mode = ModelThinkingMode(thinking_mode or ModelThinkingMode.AUTO)
    if mode == ModelThinkingMode.AUTO:
        return {}
    style = dialect.thinking_param_style
    if style in {"auto", ""}:
        if has_reasoning is not True:
            return {}
        style = infer_thinking_param_style(
            dialect,
            provider_kind=provider_kind or ProviderKind.OPENAI_CHAT,
            external_id=external_id or "",
            has_reasoning=True,
        )
    if style in {"auto", "none"}:
        return {}
    enabled = mode != ModelThinkingMode.DISABLED
    effort = mode.value if mode in {ModelThinkingMode.LOW, ModelThinkingMode.MEDIUM, ModelThinkingMode.HIGH} else ("medium" if enabled else "none")
    if style == "chat_template_kwargs":
        return {"chat_template_kwargs": {"enable_thinking": enabled}}
    if style == "enable_thinking":
        return {"enable_thinking": enabled}
    if style == "thinking_object":
        return {"thinking": {"type": "enabled" if enabled else "disabled"}}
    if style == "deepseek":
        if not enabled:
            return {"thinking": {"type": "disabled"}}
        if mode in {ModelThinkingMode.LOW, ModelThinkingMode.MEDIUM, ModelThinkingMode.HIGH}:
            return {"thinking": {"type": "enabled"}, "reasoning_effort": mode.value}
        return {"thinking": {"type": "enabled"}}
    if style == "openai_o_series":
        if mode == ModelThinkingMode.DISABLED:
            return {"reasoning_effort": "low"}
        if mode == ModelThinkingMode.ENABLED:
            return {"reasoning_effort": "medium"}
        if mode in {ModelThinkingMode.LOW, ModelThinkingMode.MEDIUM, ModelThinkingMode.HIGH}:
            return {"reasoning_effort": mode.value}
        return {}
    if style == "reasoning_effort":
        return {"reasoning_effort": effort}
    return {}


def strip_thinking_for_policy(messages: Sequence[ModelMessage], policy: str) -> list[ModelMessage]:
    """按方言策略剥离历史思考段：默认保留当前用户轮内推理，跨轮自动清除。"""
    if policy not in {"keep_in_turn_strip_cross_turn", "strip_all"}:
        return list(messages)
    last_user_idx = -1
    if policy == "keep_in_turn_strip_cross_turn":
        for idx in range(len(messages) - 1, -1, -1):
            if isinstance(messages[idx], ModelRequest) and any(isinstance(p, UserPromptPart) for p in messages[idx].parts):
                last_user_idx = idx
                break
    return [
        replace(msg, parts=[p for p in msg.parts if not isinstance(p, ThinkingPart)])
        if isinstance(msg, ModelResponse)
        and (policy == "strip_all" or last_user_idx < 0 or idx < last_user_idx)
        and any(isinstance(p, ThinkingPart) for p in msg.parts)
        else msg
        for idx, msg in enumerate(messages)
    ]


def public_reasoning_text(
    obj: ModelResponse | ThinkingPart | ThinkingPartDelta | PartStartEvent | PartDeltaEvent | Any,
) -> str:
    """从 Pydantic AI ModelResponse、ThinkingPart 或流式事件中统一提取公开推理文本。"""
    if obj is None:
        return ""
    if isinstance(obj, ThinkingPart):
        return obj.content or ""
    if isinstance(obj, ThinkingPartDelta):
        return obj.content_delta or ""
    if isinstance(obj, PartStartEvent):
        return obj.part.content or "" if isinstance(obj.part, ThinkingPart) else ""
    if isinstance(obj, PartDeltaEvent):
        return obj.delta.content_delta or "" if isinstance(obj.delta, ThinkingPartDelta) else ""
    if isinstance(obj, ModelResponse):
        return "".join(part.content for part in obj.parts if isinstance(part, ThinkingPart) and part.content)
    return ""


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
    """识别 SDK 上下文异常及上游超窗拒绝指纹。"""
    current: BaseException | None = error
    seen: set[int] = set()
    while current is not None and id(current) not in seen and len(seen) < 8:
        seen.add(id(current))
        if isinstance(current, (ProviderContextOverflowError, ModelContextWindowExceededError)):
            return True
        if isinstance(current, ProviderStatusError) and current.status_code in {400, 413, 422}:
            if _body_indicates_context_overflow(current.body):
                return True
        status_code = getattr(current, "status_code", None)
        body = getattr(current, "body", None)
        if status_code in {400, 413, 422} and body is not None and _body_indicates_context_overflow(body):
            return True
        if body is not None and status_code is None and _body_indicates_context_overflow(body):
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
    """规范化推理服务根地址：放行私网 RFC1918/localhost，阻断云元数据地址与非法 URL。"""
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
    """校验自定义或敏感请求头；放行鉴权头，仅阻止破坏 HTTP 帧的保留头。"""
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


def infer_model_kind(external_id: str) -> ModelKind:
    """根据上游模型 ID 推断模态类别（rerank / embedding / chat），仅作发现默认建议。"""
    lowered = external_id.lower()
    if "rerank" in lowered or "bge-reranker" in lowered:
        return ModelKind.RERANK
    if "embed" in lowered or "bge-m3" in lowered or "bge-large" in lowered or "text-embedding" in lowered:
        return ModelKind.EMBEDDING
    return ModelKind.CHAT
