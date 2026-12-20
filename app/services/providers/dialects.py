# -*- coding: utf-8 -*-
"""极薄协议方言配置、历史思考剥离、超窗指纹与统一异常体系（纯逻辑，零 DB 依赖）。"""

from collections.abc import Mapping, Sequence
from dataclasses import dataclass, fields as dataclass_fields, replace
from functools import lru_cache
import ipaddress
from typing import Any, cast

from genai_prices.data import providers as _GENAI_PROVIDERS
import httpx
from openai import OpenAIError
from pydantic_ai.exceptions import ModelAPIError, ModelContextWindowExceededError, UnexpectedModelBehavior
from pydantic_ai.messages import (
    ModelMessage, ModelRequest, ModelResponse, PartDeltaEvent, PartStartEvent, ThinkingPart, ThinkingPartDelta, UserPromptPart,
)
from pydantic_ai.profiles import ModelProfile, merge_profile
from pydantic_ai.profiles.openai import OpenAIModelProfile, openai_model_profile
from pydantic_ai.providers.litellm import LiteLLMProvider
from pydantic_ai.providers.vllm import VLLMProvider

from app.core.context_budget import ContextWindowSource, DEFAULT_CONTEXT_WINDOW, ResolvedModelCapabilities
from app.core.custom_exception import CustomException
from app.core.enums.model import ModelCapability, ModelKind, ModelThinkingMode, ProviderKind
from app.core.enums.run import RunModelFailureReason

_FORBIDDEN_HEADER_NAMES = frozenset({"host", "content-length", "transfer-encoding"})
_ALLOWED_HEADER_SYMBOLS = frozenset("!#$%&'*+-.^_`|~")
_BLOCKED_METADATA_HOSTS = frozenset({"169.254.169.254", "metadata.google.internal", "metadata.goog", "fd00:ec2::254"})
_FIRST_PARTY_PROVIDER_PRIORITY = (
    "openai", "anthropic", "google", "deepseek", "qwen", "alibaba",
    "moonshot", "zhipu", "minimax", "xai", "mistral", "cohere", "meta",
)
_CHAT_TEMPLATE_KWARGS_FAMILIES = ("qwen", "qwq", "glm", "internlm", "minimax", "yi", "baichuan", "hunyuan")
_OPENAI_O_SERIES_PREFIXES = ("o1", "o3", "o4")
_OPENAI_GPT5_PLUS_PREFIXES = ("gpt-5", "gpt-6")
_EFFORT_MODES = {ModelThinkingMode.LOW, ModelThinkingMode.MEDIUM, ModelThinkingMode.HIGH}
_OVERFLOW_CODES = frozenset({"context_length_exceeded", "max_tokens_exceeded", "prompt_too_long"})
_OVERFLOW_PATTERNS = (
    ("maximum context length", "tokens"), ("context length", "longer than"), ("context_length_exceeded", ""),
    ("exceeds max_input_len", ""), ("maximum sequence length", ""), ("max_model_len", ""),
    ("prompt is too long", ""), ("input token", "exceed"), ("input length", "exceed"),
)
_MODEL_FAILURE_TYPES: tuple[type[BaseException], ...] = (
    ModelAPIError, UnexpectedModelBehavior, OpenAIError, httpx.HTTPError,
)
_STATUS_REASONS = {404: RunModelFailureReason.NOT_FOUND, 401: RunModelFailureReason.AUTHENTICATION, 403: RunModelFailureReason.ACCESS_DENIED}
_DEFAULT_CHAT_MODEL_PROFILE = OpenAIModelProfile(
    supports_tools=True, supports_text_output=True, supports_image_input=True,
    supports_json_schema_output=True, supports_json_object_output=True, default_structured_output_mode="native",
)
_VLLM_FAMILY_PREFIXES = ("llama", "gemma", "qwen", "qwq", "deepseek", "mistral", "command", "c4ai-command", "gpt-oss", "glm")


class ProviderError(Exception):
    """模型网关基础异常。"""


class ProviderStatusError(ProviderError):
    """上游返回非 2xx HTTP 状态码（仅保存结构化元信息）。"""

    def __init__(self, status_code: int, *, body: Any = None, headers: Mapping[str, str] | None = None, message: str = "上游推理服务返回错误状态") -> None:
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
    """上下文超限异常（继承原生 ModelContextWindowExceededError 自动触发溢出压缩与重发）。"""

    def __init__(self, message: str = "模型上下文窗口已满", *, model_name: str = "") -> None:
        ModelContextWindowExceededError.__init__(self, model_name=model_name, message=message)


class ModelRetryWindowExpired(TimeoutError, ProviderError):
    """模型重试总窗口到期。"""


class ModelCircuitOpenError(ProviderError):
    """模型处于熔断冷却期或并发槽位等待超时。"""

    def __init__(self, status_code: int, retry_after: float) -> None:
        super().__init__("模型通道正在冷却或达到并发上限")
        self.status_code = int(status_code)
        self.retry_after = float(retry_after)


@dataclass(frozen=True, slots=True)
class StandardModelSpec:
    """源自 genai_prices 的标准模型元信息快照。"""

    canonical_id: str
    provider_id: str
    model_id: str
    display_name: str
    context_window: int | None


def _pos_int(value: Any) -> int | None:
    return int(value) if isinstance(value, int) and not isinstance(value, bool) and value > 0 else None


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
            cw, mid = _pos_int(getattr(model, "context_window", None)), str(model.id).strip()
            if cw is None or not mid or (canonical := f"{pid}:{mid}".lower()) in by_canonical:
                continue
            spec = StandardModelSpec(canonical, pid, mid, str(getattr(model, "name", None) or mid).strip() or mid, cw)
            specs.append(spec)
            by_canonical[canonical] = spec
            by_model_id.setdefault(mid.lower(), spec)
    return tuple(specs), by_canonical, by_model_id


def get_standard_model(canonical_id: str | None) -> StandardModelSpec | None:
    if not isinstance(canonical_id, str) or not canonical_id.strip():
        return None
    return _standard_model_index()[1].get(canonical_id.strip().lower())


def normalize_standard_model_id(raw: str | None) -> str | None:
    cleaned = raw.strip().lower() if raw is not None else ""
    if not cleaned:
        return None
    spec = get_standard_model(cleaned)
    if spec is None:
        raise ValueError(f"未在标准模型目录中找到 {raw!r}，请从标准模型列表中选择有效标识（如 openai:gpt-5）")
    return spec.canonical_id


def list_standard_models(*, q: str | None = None, provider_id: str | None = None, limit: int = 50) -> list[StandardModelSpec]:
    specs = _standard_model_index()[0]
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
        cid, mid, name = spec.canonical_id, spec.model_id.lower(), spec.display_name.lower()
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
    tail = cleaned.rsplit("/", 1)[-1].strip()
    candidates = (cleaned, tail) if "/" in cleaned and tail and tail != cleaned else (cleaned,)
    _, by_canonical, by_model_id = _standard_model_index()
    for cand in candidates:
        low = cand.lower()
        if spec := (by_canonical.get(low) or by_model_id.get(low)):
            return spec.context_window
    for cand in candidates:
        for provider in _ordered_genai_providers():
            if (found := provider.find_model(cand)) is not None and (cw := _pos_int(getattr(found, "context_window", None))):
                return cw
    return None


def _lookup_catalog_context_window(standard_model: str | None, external_id: str | None) -> int | None:
    if standard_model and (spec := get_standard_model(standard_model)) is not None and (cw := _pos_int(spec.context_window)):
        return cw
    if isinstance(external_id, str) and external_id.strip():
        return _pos_int(_auto_resolve_context_window(external_id))
    return None


def resolve_effective_context_window(
    *, explicit_context_window: int | None, probed_context_window: int | None = None,
    standard_model: str | None = None, external_id: str | None = None,
) -> int | None:
    """已知目录上下文窗口解析：显式值 > 上游 /models 探测值 > 标准模型映射 > external_id 自动识别 > None。"""
    return (
        _pos_int(explicit_context_window)
        or _pos_int(probed_context_window)
        or _lookup_catalog_context_window(standard_model, external_id)
    )


def resolve_model_capabilities(
    *, explicit_context_window: int | None = None, probed_context_window: int | None = None,
    standard_model: str | None = None, external_id: str | None = None,
    max_output_tokens: int | None = None, unknown_fallback_window: int = DEFAULT_CONTEXT_WINDOW,
) -> ResolvedModelCapabilities:
    """单一模型能力事实解析：显式配置 > 上游探测 > 标准目录 > 保守基线（默认 32,768）。"""
    declared, probed = _pos_int(explicit_context_window), _pos_int(probed_context_window)
    catalog_win = _lookup_catalog_context_window(standard_model, external_id)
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
        effective_context_window=eff_win, source=src, declared_context_window=declared,
        probed_context_window=probed, catalog_context_window=catalog_win,
        max_output_tokens=_pos_int(max_output_tokens), strict_window=True,
    )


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


_DIALECT_KEYS = tuple(f.name for f in dataclass_fields(DialectProfile))


def resolve_dialect(overrides: Mapping[str, Any] | None = None) -> DialectProfile:
    if not isinstance(overrides, Mapping):
        return DialectProfile()
    patch = {k: overrides[k] for k in _DIALECT_KEYS if k in overrides and overrides[k] is not None}
    return replace(DialectProfile(), **patch) if patch else DialectProfile()


def supports_max_completion_tokens(external_id: str) -> bool:
    leaf = (external_id or "").strip().rsplit("/", 1)[-1].lower()
    return leaf.startswith((*_OPENAI_O_SERIES_PREFIXES, *_OPENAI_GPT5_PLUS_PREFIXES))


def infer_thinking_param_style(
    dialect: DialectProfile, *, provider_kind: str = ProviderKind.OPENAI_CHAT,
    external_id: str = "", has_reasoning: bool = False,
) -> str:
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
    dialect: DialectProfile, *, provider_kind: str = ProviderKind.OPENAI_CHAT,
    external_id: str = "", has_reasoning: bool = False,
) -> bool:
    return infer_thinking_param_style(
        dialect, provider_kind=provider_kind, external_id=external_id, has_reasoning=has_reasoning,
    ) in {"reasoning_effort", "openai_o_series", "deepseek"}


def allows_sampling_params(
    dialect: DialectProfile, thinking_mode: str | None, *,
    provider_kind: str | None = None, external_id: str | None = None, has_reasoning: bool | None = None,
) -> bool:
    if not has_reasoning or ModelThinkingMode(thinking_mode or ModelThinkingMode.AUTO) != ModelThinkingMode.DISABLED:
        return not has_reasoning
    return infer_thinking_param_style(
        dialect, provider_kind=provider_kind or ProviderKind.OPENAI_CHAT, external_id=external_id or "", has_reasoning=True,
    ) != "openai_o_series"


def build_thinking_payload(
    dialect: DialectProfile, thinking_mode: str | None, *,
    provider_kind: str | None = None, external_id: str | None = None, has_reasoning: bool | None = None,
) -> dict[str, Any]:
    """根据方言与思考偏好生成注入请求体的思考控制参数（auto 模式与非推理模型不注入）。"""
    mode = ModelThinkingMode(thinking_mode or ModelThinkingMode.AUTO)
    if mode == ModelThinkingMode.AUTO:
        return {}
    style = dialect.thinking_param_style
    if style in {"auto", ""}:
        if has_reasoning is not True:
            return {}
        style = infer_thinking_param_style(
            dialect, provider_kind=provider_kind or ProviderKind.OPENAI_CHAT, external_id=external_id or "", has_reasoning=True,
        )
    if style in {"auto", "none"}:
        return {}
    enabled = mode != ModelThinkingMode.DISABLED
    if style == "chat_template_kwargs":
        return {"chat_template_kwargs": {"enable_thinking": enabled}}
    if style == "enable_thinking":
        return {"enable_thinking": enabled}
    if style == "thinking_object":
        return {"thinking": {"type": "enabled" if enabled else "disabled"}}
    if style == "deepseek":
        if not enabled:
            return {"thinking": {"type": "disabled"}}
        return {"thinking": {"type": "enabled"}, **({"reasoning_effort": mode.value} if mode in _EFFORT_MODES else {})}
    if style == "openai_o_series":
        return {"reasoning_effort": "low" if not enabled else (mode.value if mode in _EFFORT_MODES else "medium")}
    if style == "reasoning_effort":
        return {"reasoning_effort": mode.value if mode in _EFFORT_MODES else ("medium" if enabled else "none")}
    return {}


def strip_thinking_for_policy(messages: Sequence[ModelMessage], policy: str) -> list[ModelMessage]:
    """按方言策略剥离历史思考段：默认保留当前用户轮内推理，跨轮自动清除。"""
    if policy not in {"keep_in_turn_strip_cross_turn", "strip_all"}:
        return list(messages)
    last_user_idx = -1
    if policy == "keep_in_turn_strip_cross_turn":
        last_user_idx = next(
            (i for i in range(len(messages) - 1, -1, -1)
             if isinstance(messages[i], ModelRequest) and any(isinstance(p, UserPromptPart) for p in messages[i].parts)),
            -1,
        )
    return [
        replace(msg, parts=[p for p in msg.parts if not isinstance(p, ThinkingPart)])
        if isinstance(msg, ModelResponse) and (policy == "strip_all" or idx < last_user_idx)
        and any(isinstance(p, ThinkingPart) for p in msg.parts) else msg
        for idx, msg in enumerate(messages)
    ]


def public_reasoning_text(obj: Any) -> str:
    """从 ModelResponse、ThinkingPart 或流式事件提取公开推理文本。"""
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
            if str(inner.get("code") or "").lower() in _OVERFLOW_CODES:
                return True
            message = str(inner.get("message") or "").lower()
        else:
            message = str(inner or "").lower()
    elif isinstance(body, str):
        message = body.lower()
    else:
        return False
    return bool(message) and any(a in message and (not b or b in message) for a, b in _OVERFLOW_PATTERNS)


def _iter_exception_chain(error: BaseException, limit: int = 8):
    current: BaseException | None = error
    seen: set[int] = set()
    while current is not None and id(current) not in seen and len(seen) < limit:
        seen.add(id(current))
        yield current
        current = current.__cause__ or current.__context__


def is_model_context_overflow(error: BaseException) -> bool:
    """识别 SDK 上下文异常及上游超窗拒绝指纹。"""
    for exc in _iter_exception_chain(error):
        if isinstance(exc, (ProviderContextOverflowError, ModelContextWindowExceededError)):
            return True
        status_code, body = getattr(exc, "status_code", None), getattr(exc, "body", None)
        if body is not None and status_code in {None, 400, 413, 422} and _body_indicates_context_overflow(body):
            return True
    return False


def classify_model_failure(error: BaseException) -> tuple[str, int | None]:
    """区分上游模型故障（404/401/403/context/upstream）与内部运行时异常。"""
    context_overflow = is_model_context_overflow(error)
    status: int | None = None
    is_model_failure = False
    for exc in _iter_exception_chain(error):
        if isinstance(exc, (ProviderError, *_MODEL_FAILURE_TYPES)):
            is_model_failure = True
        cand = getattr(exc, "status_code", None)
        if cand is None:
            cand = getattr(getattr(exc, "response", None), "status_code", None)
        if type(cand) is int and 400 <= cand <= 599:
            status, is_model_failure = cand, True
            if (reason := _STATUS_REASONS.get(status)) is not None and not context_overflow:
                return reason, status
    if context_overflow:
        return RunModelFailureReason.CONTEXT, status
    return (RunModelFailureReason.UPSTREAM, status) if is_model_failure else ("runtime_error", None)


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
        if ipaddress.ip_address(host).is_link_local:
            raise CustomException(status_code=400, custom_code=10006, detail="禁止使用链路本地元数据地址")
    except ValueError:
        pass
    return str(url).rstrip("/")


def validate_headers(headers: Mapping[str, str]) -> None:
    """校验自定义或敏感请求头，阻止破坏 HTTP 帧的保留头。"""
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


def _matches_vllm_family(model_name: str) -> bool:
    lowered = model_name.strip().lower()
    bare = lowered.rpartition("/")[2]
    return any(lowered.startswith(p) or bare.startswith(p) for p in _VLLM_FAMILY_PREFIXES)


def resolve_native_model_profile(
    external_id: str, *, standard_model: str | None = None,
    provider_kind: str = ProviderKind.OPENAI_CHAT, model_kind: str = ModelKind.CHAT,
) -> OpenAIModelProfile:
    """基于 Pydantic AI 公开厂商 Profile（LiteLLMProvider / VLLMProvider / openai_model_profile）解析原生能力画像。"""
    del provider_kind
    if ModelKind(model_kind) != ModelKind.CHAT:
        return OpenAIModelProfile(
            supports_tools=False, supports_text_output=False, supports_image_input=False,
            supports_json_schema_output=False, supports_json_object_output=False,
            supports_thinking=False, openai_supports_reasoning=False,
        )
    cleaned = (standard_model.strip().replace(":", "/", 1) if isinstance(standard_model, str) and standard_model.strip() else (external_id or "").strip())
    resolved: ModelProfile | None = None
    if cleaned:
        vllm_profile = VLLMProvider.model_profile(cleaned) if _matches_vllm_family(cleaned) else None
        vendor_profile = LiteLLMProvider.model_profile(cleaned) if "/" in cleaned else None
        if vendor_profile is not None and vllm_profile is not None:
            resolved = merge_profile(vendor_profile, vllm_profile)
        elif vendor_profile is not None:
            resolved = vendor_profile
        elif vllm_profile is not None:
            resolved = vllm_profile
        else:
            resolved = openai_model_profile(cleaned)
    return cast(OpenAIModelProfile, merge_profile(_DEFAULT_CHAT_MODEL_PROFILE, resolved))


def native_capabilities_from_profile(profile: Mapping[str, Any], *, model_kind: ModelKind | str = ModelKind.CHAT) -> list[str]:
    """从 Pydantic AI ModelProfile 纯派生原生模型能力标签列表。"""
    kind = ModelKind(model_kind)
    if kind in (ModelKind.EMBEDDING, ModelKind.RERANK):
        return [ModelCapability.EMBEDDING.value if kind == ModelKind.EMBEDDING else ModelCapability.RERANK.value]
    caps: set[str] = {ModelCapability.STREAMING.value}
    if profile.get("supports_text_output", True) is not False:
        caps.add(ModelCapability.TEXT.value)
    if profile.get("supports_tools", False):
        caps.add(ModelCapability.TOOLS.value)
    if profile.get("supports_image_input", False):
        caps.add(ModelCapability.VISION.value)
    if profile.get("supports_json_schema_output", False):
        caps.add(ModelCapability.STRUCTURED_OUTPUT.value)
    if profile.get("supports_thinking", False) or profile.get("openai_supports_reasoning", False):
        caps.add(ModelCapability.REASONING.value)
    return [cap.value for cap in ModelCapability if cap.value in caps]


def infer_model_kind(external_id: str) -> ModelKind:
    lowered = external_id.lower()
    if any(k in lowered for k in ("rerank", "bge-reranker")):
        return ModelKind.RERANK
    if any(k in lowered for k in ("embed", "bge-m3", "bge-large", "text-embedding")):
        return ModelKind.EMBEDDING
    return ModelKind.CHAT
