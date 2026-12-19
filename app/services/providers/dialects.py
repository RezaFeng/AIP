# -*- coding: utf-8 -*-
"""极薄协议方言配置、历史思考剥离、超窗指纹与统一异常体系（纯逻辑，零 DB 依赖）。"""

from collections.abc import Mapping, Sequence
from dataclasses import dataclass, replace
from functools import lru_cache
import ipaddress
from typing import Any, cast

from genai_prices.data import providers as _GENAI_PROVIDERS
import httpx
from openai import OpenAIError
from pydantic_ai.exceptions import ModelAPIError, ModelContextWindowExceededError, UnexpectedModelBehavior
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
from pydantic_ai.profiles import ModelProfile, merge_profile
from pydantic_ai.profiles._family import vendor_family_model_profile
from pydantic_ai.profiles.openai import OpenAIModelProfile, openai_model_profile
from pydantic_ai.providers.vllm import VLLMProvider

from app.core.context_budget import (
    ContextWindowSource,
    DEFAULT_CONTEXT_WINDOW,
    ResolvedModelCapabilities,
)
from app.core.custom_exception import CustomException
from app.core.enums.model import ModelCapability, ModelKind, ModelThinkingMode, ProviderKind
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


class ProviderContextOverflowError(ModelContextWindowExceededError, ProviderError):
    """明确识别的上下文长度超限异常（继承原生 ModelContextWindowExceededError 以自动触发 pydantic-ai 溢出压缩与重发）。"""

    def __init__(self, message: str = "模型上下文窗口已满", *, model_name: str = "") -> None:
        ModelContextWindowExceededError.__init__(self, model_name=model_name, message=message)


_FIRST_PARTY_PROVIDER_PRIORITY: tuple[str, ...] = (
    "openai",
    "anthropic",
    "google",
    "deepseek",
    "qwen",
    "alibaba",
    "moonshot",
    "zhipu",
    "minimax",
    "xai",
    "mistral",
    "cohere",
    "meta",
)


@dataclass(frozen=True, slots=True)
class StandardModelSpec:
    """源自 genai_prices 的标准模型元信息快照（单一真相源，零手工维护）。"""

    canonical_id: str
    provider_id: str
    model_id: str
    display_name: str
    context_window: int | None


@lru_cache(maxsize=1)
def _ordered_genai_providers() -> tuple[Any, ...]:
    rank = {pid: idx for idx, pid in enumerate(_FIRST_PARTY_PROVIDER_PRIORITY)}
    return tuple(sorted(_GENAI_PROVIDERS, key=lambda p: (rank.get(str(p.id).lower(), 999), str(p.id).lower())))


@lru_cache(maxsize=1)
def _standard_model_index() -> tuple[tuple[StandardModelSpec, ...], dict[str, StandardModelSpec], dict[str, StandardModelSpec]]:
    specs: list[StandardModelSpec] = []
    by_canonical: dict[str, StandardModelSpec] = {}
    by_model_id: dict[str, StandardModelSpec] = {}
    for provider in _ordered_genai_providers():
        pid = str(provider.id).strip().lower()
        for model in provider.models:
            cw = getattr(model, "context_window", None)
            if not isinstance(cw, int) or cw <= 0:
                continue
            mid = str(model.id).strip()
            if not mid:
                continue
            canonical = f"{pid}:{mid}".lower()
            if canonical in by_canonical:
                continue
            display = str(getattr(model, "name", None) or mid).strip() or mid
            spec = StandardModelSpec(
                canonical_id=canonical,
                provider_id=pid,
                model_id=mid,
                display_name=display,
                context_window=cw,
            )
            specs.append(spec)
            by_canonical[canonical] = spec
            by_model_id.setdefault(mid.lower(), spec)
    return tuple(specs), by_canonical, by_model_id


def get_standard_model(canonical_id: str | None) -> StandardModelSpec | None:
    if not isinstance(canonical_id, str) or not canonical_id.strip():
        return None
    _, by_canonical, _ = _standard_model_index()
    return by_canonical.get(canonical_id.strip().lower())


def normalize_standard_model_id(raw: str | None) -> str | None:
    if raw is None:
        return None
    cleaned = raw.strip().lower()
    if not cleaned:
        return None
    spec = get_standard_model(cleaned)
    if spec is None:
        raise ValueError(f"未在标准模型目录中找到 {raw!r}，请从标准模型列表中选择有效标识（如 openai:gpt-5）")
    return spec.canonical_id


def list_standard_models(
    *,
    q: str | None = None,
    provider_id: str | None = None,
    limit: int = 50,
) -> list[StandardModelSpec]:
    specs, _, _ = _standard_model_index()
    pid_filter = provider_id.strip().lower() if isinstance(provider_id, str) and provider_id.strip() else None
    needle = q.strip().lower() if isinstance(q, str) and q.strip() else None
    cap = max(1, min(int(limit), 200))
    matched: list[tuple[int, int, StandardModelSpec]] = []
    for idx, spec in enumerate(specs):
        if pid_filter is not None and spec.provider_id != pid_filter:
            continue
        if needle is None:
            matched.append((0, idx, spec))
            if len(matched) >= cap:
                break
            continue
        cid = spec.canonical_id
        mid = spec.model_id.lower()
        name = spec.display_name.lower()
        if needle in (cid, mid, name):
            score = 0
        elif mid.startswith(needle) or cid.startswith(needle) or name.startswith(needle):
            score = 1
        elif needle in cid or needle in name or needle in spec.provider_id:
            score = 2
        else:
            continue
        matched.append((score, idx, spec))
    matched.sort(key=lambda item: (item[0], item[1]))
    return [item[2] for item in matched[:cap]]


@lru_cache(maxsize=512)
def _auto_resolve_context_window(external_id: str) -> int | None:
    cleaned = external_id.strip()
    if not cleaned:
        return None
    candidates: list[str] = [cleaned]
    if "/" in cleaned:
        tail = cleaned.rsplit("/", 1)[-1].strip()
        if tail and tail not in candidates:
            candidates.append(tail)
    _, by_canonical, by_model_id = _standard_model_index()
    for cand in candidates:
        low = cand.lower()
        if spec := by_canonical.get(low):
            return spec.context_window
        if spec := by_model_id.get(low):
            return spec.context_window
    for cand in candidates:
        for provider in _ordered_genai_providers():
            found = provider.find_model(cand)
            if found is not None:
                cw = getattr(found, "context_window", None)
                if isinstance(cw, int) and cw > 0:
                    return cw
    return None


def resolve_effective_context_window(
    *,
    explicit_context_window: int | None,
    probed_context_window: int | None = None,
    standard_model: str | None = None,
    external_id: str | None = None,
) -> int | None:
    """已知目录上下文窗口解析：管理员显式值 > 上游 /models 探测值 > 手动标准模型映射 > external_id 标准目录识别 > None。"""
    if isinstance(explicit_context_window, int) and not isinstance(explicit_context_window, bool) and explicit_context_window > 0:
        return int(explicit_context_window)
    if isinstance(probed_context_window, int) and not isinstance(probed_context_window, bool) and probed_context_window > 0:
        return int(probed_context_window)
    if standard_model:
        spec = get_standard_model(standard_model)
        if spec is not None and spec.context_window is not None and spec.context_window > 0:
            return int(spec.context_window)
    if isinstance(external_id, str) and external_id.strip():
        resolved = _auto_resolve_context_window(external_id)
        if resolved is not None and resolved > 0:
            return int(resolved)
    return None


def resolve_model_capabilities(
    *,
    explicit_context_window: int | None = None,
    probed_context_window: int | None = None,
    standard_model: str | None = None,
    external_id: str | None = None,
    max_output_tokens: int | None = None,
    unknown_fallback_window: int = DEFAULT_CONTEXT_WINDOW,
) -> ResolvedModelCapabilities:
    """全系统单一模型能力事实解析：显式配置 > 上游探测 > 标准目录映射 > 平台可配置保守基线（默认 32,768 并开启严格窗口保护）。"""
    declared = (
        int(explicit_context_window)
        if isinstance(explicit_context_window, int) and not isinstance(explicit_context_window, bool) and explicit_context_window > 0
        else None
    )
    probed = (
        int(probed_context_window)
        if isinstance(probed_context_window, int) and not isinstance(probed_context_window, bool) and probed_context_window > 0
        else None
    )
    catalog_win: int | None = None
    if standard_model:
        spec = get_standard_model(standard_model)
        if spec is not None and spec.context_window is not None and spec.context_window > 0:
            catalog_win = int(spec.context_window)
    if catalog_win is None and isinstance(external_id, str) and external_id.strip():
        auto_win = _auto_resolve_context_window(external_id)
        if auto_win is not None and auto_win > 0:
            catalog_win = int(auto_win)

    eff_max_out = (
        int(max_output_tokens)
        if isinstance(max_output_tokens, int) and not isinstance(max_output_tokens, bool) and max_output_tokens > 0
        else None
    )
    fallback = max(2048, int(unknown_fallback_window or DEFAULT_CONTEXT_WINDOW))

    if declared is not None:
        eff_win, src = declared, ContextWindowSource.DECLARED
    elif probed is not None:
        eff_win, src = probed, ContextWindowSource.PROBED
    elif catalog_win is not None:
        eff_win, src = catalog_win, ContextWindowSource.STANDARD_CATALOG
    else:
        eff_win, src = fallback, ContextWindowSource.UNKNOWN_FALLBACK

    return ResolvedModelCapabilities(
        effective_context_window=eff_win,
        source=src,
        declared_context_window=declared,
        probed_context_window=probed,
        catalog_context_window=catalog_win,
        max_output_tokens=eff_max_out,
        strict_window=True,
    )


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
_OPENAI_GPT5_PLUS_PREFIXES = ("gpt-5", "gpt-6")


def supports_max_completion_tokens(external_id: str) -> bool:
    """判断 OpenAI 兼容模型是否需使用 max_completion_tokens（而非 max_tokens）。"""
    leaf = (external_id or "").strip().rsplit("/", 1)[-1].lower()
    return leaf.startswith((*_OPENAI_O_SERIES_PREFIXES, *_OPENAI_GPT5_PLUS_PREFIXES))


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
    if provider_kind == ProviderKind.OPENAI_RESPONSES or leaf.startswith(_OPENAI_GPT5_PLUS_PREFIXES):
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


def allows_sampling_params(
    dialect: DialectProfile,
    thinking_mode: str | None,
    *,
    provider_kind: str | None = None,
    external_id: str | None = None,
    has_reasoning: bool | None = None,
) -> bool:
    """依据模型推理能力与思考模式裁决当前请求是否允许下发 temperature 等采样参数。"""
    if not has_reasoning:
        return True
    mode = ModelThinkingMode(thinking_mode or ModelThinkingMode.AUTO)
    if mode == ModelThinkingMode.DISABLED:
        style = infer_thinking_param_style(
            dialect,
            provider_kind=provider_kind or ProviderKind.OPENAI_CHAT,
            external_id=external_id or "",
            has_reasoning=True,
        )
        return style != "openai_o_series"
    return False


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
        status_code = getattr(current, "status_code", None)
        body = getattr(current, "body", None)
        if status_code in {400, 413, 422} and body is not None and _body_indicates_context_overflow(body):
            return True
        if body is not None and status_code is None and _body_indicates_context_overflow(body):
            return True
        current = current.__cause__ or current.__context__
    return False


_MODEL_FAILURE_EXCEPTION_TYPES: tuple[type[BaseException], ...] = (
    ProviderError,
    ModelAPIError,
    UnexpectedModelBehavior,
    OpenAIError,
    httpx.HTTPError,
)


def classify_model_failure(error: BaseException) -> tuple[str, int | None]:
    """读取有界异常链中的结构化 HTTP 状态与上游异常边界，区分模型故障与内部运行时异常。"""
    context_overflow = is_model_context_overflow(error)
    current: BaseException | None = error
    seen: set[int] = set()
    status: int | None = None
    is_model_failure = False
    while current is not None and id(current) not in seen and len(seen) < 8:
        seen.add(id(current))
        if isinstance(current, _MODEL_FAILURE_EXCEPTION_TYPES):
            is_model_failure = True
        candidate = getattr(current, "status_code", None)
        if candidate is None:
            candidate = getattr(getattr(current, "response", None), "status_code", None)
        if type(candidate) is int and 400 <= candidate <= 599:
            status = candidate
            is_model_failure = True
            reason = {
                404: RunModelFailureReason.NOT_FOUND,
                401: RunModelFailureReason.AUTHENTICATION,
                403: RunModelFailureReason.ACCESS_DENIED,
            }.get(status)
            if reason is not None and not context_overflow:
                return reason, status
        current = current.__cause__ or current.__context__
    if context_overflow:
        return RunModelFailureReason.CONTEXT, status
    if is_model_failure:
        return RunModelFailureReason.UPSTREAM, status
    return "runtime_error", None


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


_DEFAULT_CHAT_MODEL_PROFILE: OpenAIModelProfile = OpenAIModelProfile(
    supports_tools=True,
    supports_text_output=True,
    supports_image_input=True,
    supports_json_schema_output=True,
    supports_json_object_output=True,
    default_structured_output_mode="native",
)
_VLLM_FAMILY_PREFIXES: tuple[str, ...] = (
    "llama",
    "gemma",
    "qwen",
    "qwq",
    "deepseek",
    "mistral",
    "command",
    "c4ai-command",
    "gpt-oss",
    "glm",
)


def _matches_vllm_family(model_name: str) -> bool:
    lowered = model_name.strip().lower()
    bare = lowered.rpartition("/")[2]
    return any(lowered.startswith(prefix) or bare.startswith(prefix) for prefix in _VLLM_FAMILY_PREFIXES)


def resolve_native_model_profile(
    external_id: str,
    *,
    standard_model: str | None = None,
    provider_kind: str = ProviderKind.OPENAI_CHAT,
    model_kind: str = ModelKind.CHAT,
) -> OpenAIModelProfile:
    """基于 Pydantic AI 原生 ModelProfile 体系解析逻辑模型的权威原生能力画像（纯函数）。"""
    del provider_kind
    kind = ModelKind(model_kind) if isinstance(model_kind, str) else model_kind
    if kind != ModelKind.CHAT:
        return OpenAIModelProfile(
            supports_tools=False,
            supports_text_output=False,
            supports_image_input=False,
            supports_json_schema_output=False,
            supports_json_object_output=False,
            supports_thinking=False,
            openai_supports_reasoning=False,
        )

    resolved: ModelProfile | None = None
    cleaned_std = standard_model.strip() if isinstance(standard_model, str) and standard_model.strip() else None
    if cleaned_std:
        if ":" in cleaned_std:
            vendor, model_id = cleaned_std.split(":", 1)
            vendor = vendor.strip()
            model_id = model_id.strip()
            resolved = vendor_family_model_profile(f"{vendor}/{model_id}")
            if resolved is None and model_id:
                resolved = openai_model_profile(model_id)
        else:
            resolved = vendor_family_model_profile(cleaned_std)
            if resolved is None:
                resolved = openai_model_profile(cleaned_std)
    else:
        cleaned_ext = (external_id or "").strip()
        if cleaned_ext:
            resolved = vendor_family_model_profile(cleaned_ext)
            if resolved is None and _matches_vllm_family(cleaned_ext):
                resolved = VLLMProvider.model_profile(cleaned_ext)
            if resolved is None:
                bare_ext = cleaned_ext.rpartition("/")[2] if "/" in cleaned_ext else cleaned_ext
                resolved = openai_model_profile(bare_ext)

    return cast(OpenAIModelProfile, merge_profile(_DEFAULT_CHAT_MODEL_PROFILE, resolved))


def native_capabilities_from_profile(
    profile: Mapping[str, Any],
    *,
    model_kind: ModelKind | str = ModelKind.CHAT,
) -> list[str]:
    """从 Pydantic AI ModelProfile 纯派生原生模型能力标签列表。"""
    kind = ModelKind(model_kind) if isinstance(model_kind, str) else model_kind
    if kind == ModelKind.EMBEDDING:
        return [ModelCapability.EMBEDDING.value]
    if kind == ModelKind.RERANK:
        return [ModelCapability.RERANK.value]
    caps: set[str] = {ModelCapability.STREAMING.value}
    if profile.get("supports_text_output", True) is not False:
        caps.add(ModelCapability.TEXT.value)
    if bool(profile.get("supports_tools", False)):
        caps.add(ModelCapability.TOOLS.value)
    if bool(profile.get("supports_image_input", False)):
        caps.add(ModelCapability.VISION.value)
    if bool(profile.get("supports_json_schema_output", False)):
        caps.add(ModelCapability.STRUCTURED_OUTPUT.value)
    if bool(profile.get("supports_thinking", False)) or bool(profile.get("openai_supports_reasoning", False)):
        caps.add(ModelCapability.REASONING.value)
    return [cap.value for cap in ModelCapability if cap.value in caps]


def infer_model_kind(external_id: str) -> ModelKind:
    """根据上游模型 ID 推断模态类别（rerank / embedding / chat），仅作发现默认建议。"""
    lowered = external_id.lower()
    if "rerank" in lowered or "bge-reranker" in lowered:
        return ModelKind.RERANK
    if "embed" in lowered or "bge-m3" in lowered or "bge-large" in lowered or "text-embedding" in lowered:
        return ModelKind.EMBEDDING
    return ModelKind.CHAT
