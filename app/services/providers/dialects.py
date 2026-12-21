# -*- coding: utf-8 -*-
"""协议方言、标准模型目录、原生 Profile 解析与统一上游错误分类（零 DB 依赖）。"""

from collections import namedtuple
from collections.abc import Iterator, Mapping, Sequence
from contextlib import suppress
from dataclasses import replace
from datetime import UTC, datetime
from email.utils import parsedate_to_datetime
from functools import lru_cache
import ipaddress
import math
from typing import Any, NoReturn, cast
from genai_prices.data import providers as _GENAI_PROVIDERS
import httpx
from openai import OpenAIError
from pydantic_ai import exceptions as pe, messages as pm
from pydantic_ai.profiles import merge_profile
from pydantic_ai.profiles.openai import OpenAIModelProfile
from pydantic_ai.providers.openai_compatible import OpenAICompatibleProvider
from pydantic_ai.providers.vllm import VLLMProvider
from app.core.context_budget import ContextWindowSource, DEFAULT_CONTEXT_WINDOW, ResolvedModelCapabilities
from app.core.custom_exception import CustomException
from app.core.enums.model import ModelCapability as _CAP, ModelKind as _MK, ModelThinkingMode as _MTM, ProviderKind as _PK
from app.core.enums.run import RunModelFailureReason as _RMFR

RETRYABLE_HTTP_STATUSES = frozenset({429, 500, 502, 503, 504, 529})
_FORBIDDEN_HEADERS, _HEADER_SYMBOLS = frozenset({"host", "content-length", "transfer-encoding"}), frozenset("!#$%&'*+-.^_`|~")
_BLOCKED_HOSTS = frozenset({"169.254.169.254", "metadata.google.internal", "metadata.goog", "fd00:ec2::254"})
_FIRST_PARTY = tuple("openai anthropic google deepseek qwen alibaba moonshot zhipu minimax xai mistral cohere meta".split())
_CHAT_TPL, _O_SERIES, _GPT5_PLUS = ("qwen", "qwq", "glm", "internlm", "minimax", "yi", "baichuan", "hunyuan"), ("o1", "o3", "o4"), ("gpt-5", "gpt-6")
_EFFORT_STYLES = frozenset({"reasoning_effort", "openai_o_series", "deepseek"})
_EFFORT_MODES, _OVERFLOW_CODES = {_MTM.LOW, _MTM.MEDIUM, _MTM.HIGH}, frozenset({"context_length_exceeded", "max_tokens_exceeded", "prompt_too_long"})
_OVERFLOW_PAIRS = (("maximum context length", "tokens"), ("context length", "longer than"), ("input token", "exceed"), ("input length", "exceed"))
_OVERFLOW_PHRASES = ("context_length_exceeded", "exceeds max_input_len", "maximum sequence length", "max_model_len", "prompt is too long")
_VLLM_PREFIXES = ("llama", "gemma", "qwen", "qwq", "deepseek", "mistral", "command", "c4ai-command", "gpt-oss", "glm")
_BARE_VENDORS = (("claude", "anthropic"), ("gemini", "google"), ("grok", "xai"), ("kimi", "moonshotai"), ("moonshot", "moonshotai"), ("minimax", "minimax"))
_DCS = "supports_tools supports_text_output supports_image_input supports_json_schema_output supports_json_object_output"
DEFAULT_CHAT_PROFILE = cast(OpenAIModelProfile, {**dict.fromkeys(_DCS.split(), True), "default_structured_output_mode": "native"})
_TIMEOUT_EXCS = (TimeoutError, httpx.TimeoutException, pe.ModelTimeoutError, pe.ModelRequestTimeout)
_CONN_EXCS = (pe.ModelConnectionError, httpx.ConnectError, httpx.RemoteProtocolError, httpx.RequestError)
_TRANSIENT_EXCS = (pe.ModelRateLimitError, pe.ModelOverloadedError, pe.ModelUnavailableError, pe.ModelServerError)
_STATUS_CATS = {401: "auth", 403: "access_denied", 404: "not_found", 408: "timeout", 402: "quota", 429: "rate_limit", 400: "invalid_request"}
_STATUS_CATS[422] = "invalid_request"
_DIRECT_EXCS = ((pe.ModelQuotaExceededError, "quota", 402), (pe.ModelAuthenticationError, "auth", 401), (pe.ModelNotFoundError, "not_found", 404))
_DIRECT_EXCS += ((pe.ModelRequestRejectedError, "invalid_request", None), (pe.OutputTokenLimitExceeded, "output_limit", None))


class ProviderError(Exception):
    pass


class ProviderConnectionError(ProviderError):
    pass


class ModelRetryWindowExpired(TimeoutError, ProviderError):
    pass


class ProviderStatusError(ProviderError):
    def __init__(self, status_code: int, *, body: Any = None, headers: Mapping[str, str] | None = None, message: str = "上游推理服务返回错误状态") -> None:
        super().__init__(message)
        self.status_code, self.body, self.headers = int(status_code), body, {str(k).lower(): str(v) for k, v in (headers or {}).items()}


class ProviderTimeoutError(TimeoutError, ProviderError):
    def __init__(self, message: str = "模型上游读取超时", *, phase: str = "read") -> None:
        super().__init__(message)
        self.phase = phase


class ProviderContextOverflowError(pe.ModelContextWindowExceededError, ProviderError):
    def __init__(self, message: str = "模型上下文窗口已满", *, model_name: str = "") -> None:
        pe.ModelContextWindowExceededError.__init__(self, model_name=model_name, message=message)


class ModelCircuitOpenError(ProviderError):
    def __init__(self, status_code: int, retry_after: float) -> None:
        super().__init__("模型通道正在冷却或达到并发上限")
        self.status_code, self.retry_after = int(status_code), float(retry_after)


UpstreamErrorInfo = namedtuple(
    "UpstreamErrorInfo", ("category", "status_code", "retry_after", "should_retry_disabled", "is_model_error"), defaults=(None, 0.0, False, True)
)
StandardModelSpec = namedtuple("StandardModelSpec", ("canonical_id", "provider_id", "model_id", "display_name", "context_window"))
DialectProfile = namedtuple(
    "DialectProfile",
    "thinking_param_style parse_inline_think_tags think_open_tag think_close_tag initial_in_think reasoning_history_policy supports_stream_usage"
    " supports_parallel_tool_calls send_prompt_cache_key structured_output_mode rerank_path",
    defaults=("auto", True, "<think>", "</think>", False, "keep_in_turn_strip_cross_turn", True, True, False, "json_schema", "/rerank"),
)
_DIALECT_KEYS = DialectProfile._fields


def _pos_int(v: Any) -> int | None:
    return int(v) if type(v) is int and v > 0 else None


def _bad(detail: str) -> NoReturn:
    raise CustomException(status_code=400, custom_code=10006, detail=detail)


@lru_cache(maxsize=1)
def _std_index() -> tuple[dict[str, StandardModelSpec], dict[str, StandardModelSpec], tuple[Any, ...]]:
    rank = {pid: i for i, pid in enumerate(_FIRST_PARTY)}
    provs = tuple(sorted(_GENAI_PROVIDERS, key=lambda p: (rank.get(str(p.id).lower(), 999), str(p.id).lower())))
    by_cid, by_mid = dict[str, StandardModelSpec](), dict[str, StandardModelSpec]()
    for prov in provs:
        pid = str(prov.id).strip().lower()
        for m in prov.models:
            if (cw := _pos_int(getattr(m, "context_window", None))) and (mid := str(m.id).strip()) and (cid := f"{pid}:{mid}".lower()) not in by_cid:
                by_cid[cid] = sp = StandardModelSpec(cid, pid, mid, str(getattr(m, "name", None) or mid).strip() or mid, cw)
                by_mid.setdefault(mid.lower(), sp)
    return by_cid, by_mid, provs


def get_standard_model(canonical_id: str | None) -> StandardModelSpec | None:
    return _std_index()[0].get(canonical_id.strip().lower()) if isinstance(canonical_id, str) and canonical_id.strip() else None


def normalize_standard_model_id(raw: str | None) -> str | None:
    if not (cl := (raw.strip().lower() if raw is not None else "")):
        return None
    if (sp := get_standard_model(cl)) is None:
        raise ValueError(f"未在标准模型目录中找到 {raw!r}，请从标准模型列表中选择有效标识（如 openai:gpt-5）")
    return sp.canonical_id


def list_standard_models(*, q: str | None = None, provider_id: str | None = None, limit: int = 50) -> list[StandardModelSpec]:
    pid_f, nd, cap = ((provider_id or "").strip().lower() or None), ((q or "").strip().lower() or None), max(1, min(int(limit), 200))
    rows = [s for s in _std_index()[0].values() if not pid_f or s.provider_id == pid_f]
    if not nd:
        return rows[:cap]

    def _rk(i: int, s: StandardModelSpec) -> tuple[int, int, StandardModelSpec]:
        names = (s.model_id.lower(), s.canonical_id, s.display_name.lower())
        return (0 if nd in names else 1 if any(t.startswith(nd) for t in names) else 2, i, s)

    hits = [_rk(i, s) for i, s in enumerate(rows) if any(nd in t for t in (s.canonical_id, s.display_name.lower(), s.provider_id))]
    return [x[2] for x in sorted(hits)[:cap]]


@lru_cache(maxsize=512)
def _auto_cw(external_id: str) -> int | None:
    if not (cl := external_id.strip()):
        return None
    cands, (bc, bm, provs) = ({cl, cl.rsplit("/", 1)[-1].strip()} - {""}), _std_index()
    return next((sp.context_window for c in cands if (sp := bc.get(c.lower()) or bm.get(c.lower()))), None) or next(
        (cw for c in cands for p in provs if (f := p.find_model(c)) is not None and (cw := _pos_int(getattr(f, "context_window", None)))), None
    )


def resolve_effective_context_window(
    *, explicit_context_window: int | None, probed_context_window: int | None = None, standard_model: str | None = None, external_id: str | None = None
) -> int | None:
    sp = get_standard_model(standard_model)
    cat = (_pos_int(sp.context_window) if sp else None) or (_pos_int(_auto_cw(external_id)) if isinstance(external_id, str) and external_id.strip() else None)
    return _pos_int(explicit_context_window) or _pos_int(probed_context_window) or cat


def resolve_model_capabilities(
    *,
    explicit_context_window: int | None = None,
    probed_context_window: int | None = None,
    standard_model: str | None = None,
    external_id: str | None = None,
    max_output_tokens: int | None = None,
    unknown_fallback_window: int = DEFAULT_CONTEXT_WINDOW,
) -> ResolvedModelCapabilities:
    dec, prb = _pos_int(explicit_context_window), _pos_int(probed_context_window)
    cat = resolve_effective_context_window(explicit_context_window=None, standard_model=standard_model, external_id=external_id)
    fb = max(2048, int(unknown_fallback_window or DEFAULT_CONTEXT_WINDOW))
    eff, src = next(
        ((v, k) for v, k in ((dec, ContextWindowSource.DECLARED), (prb, ContextWindowSource.PROBED), (cat, ContextWindowSource.STANDARD_CATALOG)) if v),
        (fb, ContextWindowSource.UNKNOWN_FALLBACK),
    )
    return ResolvedModelCapabilities(eff, src, dec, prb, cat, _pos_int(max_output_tokens), True)


def resolve_dialect(overrides: Mapping[str, Any] | None = None) -> DialectProfile:
    p = {k: overrides[k] for k in _DIALECT_KEYS if overrides.get(k) is not None} if isinstance(overrides, Mapping) else {}
    return DialectProfile()._replace(**p) if p else DialectProfile()


def supports_max_completion_tokens(external_id: str) -> bool:
    return (external_id or "").strip().rsplit("/", 1)[-1].lower().startswith((*_O_SERIES, *_GPT5_PLUS))


def infer_thinking_param_style(dialect: DialectProfile, *, provider_kind: str = _PK.OPENAI_CHAT, external_id: str = "", has_reasoning: bool = False) -> str:
    if dialect.thinking_param_style not in {"auto", ""}:
        return dialect.thinking_param_style
    ext = (external_id or "").strip().lower()
    leaf = ext.rsplit("/", 1)[-1]
    if not has_reasoning:
        return "none"
    rules = ((leaf.startswith(_O_SERIES), "openai_o_series"), (provider_kind == _PK.OPENAI_RESPONSES or leaf.startswith(_GPT5_PLUS), "reasoning_effort"))
    rules += (
        ("deepseek" in ext, "deepseek"),
        ("doubao" in ext or "seed" in ext, "thinking_object"),
        (any(f in ext for f in _CHAT_TPL), "chat_template_kwargs"),
    )
    return next((name for ok, name in rules if ok), "none")


def supports_reasoning_effort(dialect: DialectProfile, *, provider_kind: str = _PK.OPENAI_CHAT, external_id: str = "", has_reasoning: bool = False) -> bool:
    return infer_thinking_param_style(dialect, provider_kind=provider_kind, external_id=external_id, has_reasoning=has_reasoning) in _EFFORT_STYLES


def allows_sampling_params(
    dialect: DialectProfile, thinking_mode: str | None, *, provider_kind: str | None = None, external_id: str | None = None, has_reasoning: bool | None = None
) -> bool:
    if not has_reasoning or _MTM(thinking_mode or _MTM.AUTO) != _MTM.DISABLED:
        return not has_reasoning
    st = infer_thinking_param_style(dialect, provider_kind=provider_kind or _PK.OPENAI_CHAT, external_id=external_id or "", has_reasoning=True)
    return st != "openai_o_series"


def build_thinking_payload(
    dialect: DialectProfile, thinking_mode: str | None, *, provider_kind: str | None = None, external_id: str | None = None, has_reasoning: bool | None = None
) -> dict[str, Any]:
    if (mode := _MTM(thinking_mode or _MTM.AUTO)) == _MTM.AUTO or (dialect.thinking_param_style in {"auto", ""} and has_reasoning is not True):
        return {}
    st = (
        infer_thinking_param_style(dialect, provider_kind=provider_kind or _PK.OPENAI_CHAT, external_id=external_id or "", has_reasoning=True)
        if dialect.thinking_param_style in {"auto", ""}
        else dialect.thinking_param_style
    )
    on, eff = mode != _MTM.DISABLED, (mode.value if mode in _EFFORT_MODES else None)
    th = {"type": "enabled" if on else "disabled"}
    return {
        "chat_template_kwargs": {"chat_template_kwargs": {"enable_thinking": on}},
        "enable_thinking": {"enable_thinking": on},
        "thinking_object": {"thinking": th},
        "deepseek": {"thinking": th, **({"reasoning_effort": eff} if on and eff else {})},
        "openai_o_series": {"reasoning_effort": "low" if not on else (eff or "medium")},
        "reasoning_effort": {"reasoning_effort": eff or ("medium" if on else "none")},
    }.get(st, {})


def strip_thinking_for_policy(messages: Sequence[pm.ModelMessage], policy: str) -> list[pm.ModelMessage]:
    if policy not in {"keep_in_turn_strip_cross_turn", "strip_all"}:
        return list(messages)

    def _is_user(m: pm.ModelMessage) -> bool:
        return isinstance(m, pm.ModelRequest) and any(isinstance(p, pm.UserPromptPart) for p in m.parts)

    last_u = -1 if policy == "strip_all" else next((i for i in range(len(messages) - 1, -1, -1) if _is_user(messages[i])), -1)
    return [
        replace(m, parts=[p for p in m.parts if not isinstance(p, pm.ThinkingPart)])
        if isinstance(m, pm.ModelResponse) and (policy == "strip_all" or i < last_u) and any(isinstance(p, pm.ThinkingPart) for p in m.parts)
        else m
        for i, m in enumerate(messages)
    ]


def public_reasoning_text(obj: Any) -> str:
    if isinstance(obj, (pm.ThinkingPart, pm.PartStartEvent)):
        return (p.content or "") if isinstance(p := (obj.part if isinstance(obj, pm.PartStartEvent) else obj), pm.ThinkingPart) else ""
    if isinstance(obj, (pm.ThinkingPartDelta, pm.PartDeltaEvent)):
        return (d.content_delta or "") if isinstance(d := (obj.delta if isinstance(obj, pm.PartDeltaEvent) else obj), pm.ThinkingPartDelta) else ""
    return "".join(p.content for p in obj.parts if isinstance(p, pm.ThinkingPart) and p.content) if isinstance(obj, pm.ModelResponse) else ""


def retry_after_seconds(headers: Mapping[str, str]) -> float:
    low, best = {str(k).lower(): str(v) for k, v in headers.items()}, 0.0
    for name, mult in (("retry-after-ms", 0.001), ("retry-after", 1.0)):
        if val := low.get(name):
            with suppress(ValueError, OverflowError, TypeError):
                d = (
                    float(val) * mult
                    if not (name == "retry-after" and not val.replace(".", "", 1).replace("-", "", 1).isdigit())
                    else ((dt := parsedate_to_datetime(val)).replace(tzinfo=dt.tzinfo or UTC) - datetime.now(UTC)).total_seconds()
                )
                best = max(best, d) if math.isfinite(d) else best
    return best


def _iter_chain(error: BaseException, limit: int = 8) -> Iterator[BaseException]:
    cur, seen = error, set()
    while cur is not None and id(cur) not in seen and len(seen) < limit:
        seen.add(id(cur))
        yield cur
        cur = cur.__cause__ or cur.__context__


def is_model_context_overflow(error: BaseException) -> bool:
    for exc in _iter_chain(error):
        if isinstance(exc, (ProviderContextOverflowError, pe.ModelContextWindowExceededError)):
            return True
        if (body := getattr(exc, "body", None)) is not None and getattr(exc, "status_code", None) in {None, 400, 413, 422}:
            inner = body.get("error", body) if isinstance(body, dict) else body
            msg = str(inner.get("message") or "" if isinstance(inner, dict) else inner or "").lower()
            if (isinstance(inner, dict) and str(inner.get("code") or "").lower() in _OVERFLOW_CODES) or (
                msg and (any(a in msg for a in _OVERFLOW_PHRASES) or any(a in msg and b in msg for a, b in _OVERFLOW_PAIRS))
            ):
                return True
    return False


def classify_http_status(status: int) -> str:
    return _STATUS_CATS.get(status, "upstream" if status >= 500 else "invalid_response")


def classify_upstream_error(error: BaseException) -> UpstreamErrorInfo:
    overflow, status, ra, no_retry, is_me = is_model_context_overflow(error), None, 0.0, False, False
    for exc in _iter_chain(error):
        is_me |= isinstance(exc, (ProviderError, pe.ModelAPIError, pe.UnexpectedModelBehavior, OpenAIError, httpx.HTTPError))
        hdrs = getattr(exc, "headers", None) or getattr(getattr(exc, "response", None), "headers", None) or {}
        low = {str(k).lower(): str(v) for k, v in hdrs.items()} if isinstance(hdrs, Mapping) else {}
        era, cand = getattr(exc, "retry_after", None), getattr(exc, "status_code", None) or getattr(getattr(exc, "response", None), "status_code", None)
        ra = max(ra, float(era) if isinstance(era, (int, float)) else retry_after_seconds(low))
        no_retry |= low.get("x-should-retry", "").lower() == "false"
        if type(cand) is int and 400 <= cand <= 599:
            status, is_me = cand, True
        if overflow:
            continue
        sc = status or (429 if isinstance(exc, pe.ModelRateLimitError) else 503 if isinstance(exc, pe.ModelUnavailableError) else 500)
        if isinstance(exc, _TIMEOUT_EXCS) or status == 408:
            return UpstreamErrorInfo("timeout", status, ra, no_retry, True)
        if isinstance(exc, (ProviderConnectionError, *_CONN_EXCS)) or type(exc).__name__ == "APIConnectionError":
            return UpstreamErrorInfo("connection", status, ra, no_retry, True)
        if isinstance(exc, (ModelCircuitOpenError, ProviderStatusError, pe.ModelHTTPError)) and status:
            return UpstreamErrorInfo(classify_http_status(status), status, ra, no_retry, True)
        if hit := next(((c, status or dc) for cls, c, dc in _DIRECT_EXCS if isinstance(exc, cls)), None):
            return UpstreamErrorInfo(hit[0], hit[1], ra, no_retry, True)
        if isinstance(exc, _TRANSIENT_EXCS):
            return UpstreamErrorInfo("rate_limit" if sc == 429 else "upstream", sc, ra, no_retry, True)
        if status is not None:
            return UpstreamErrorInfo(classify_http_status(status), status, ra, no_retry, True)
    cat = "context_overflow" if overflow else "invalid_response" if isinstance(error, (pe.UnexpectedModelBehavior, pe.ModelAPIError)) else None
    cat = cat or ("upstream" if is_me else "internal")
    return UpstreamErrorInfo(cat, status, ra, no_retry, True if overflow or cat == "invalid_response" else is_me)


def classify_model_failure(error: BaseException) -> tuple[str, int | None]:
    info = classify_upstream_error(error)
    if not info.is_model_error:
        return "runtime_error", None
    mp = {"context_overflow": _RMFR.CONTEXT, "auth": _RMFR.AUTHENTICATION, "access_denied": _RMFR.ACCESS_DENIED, "not_found": _RMFR.NOT_FOUND}
    return mp.get(info.category, _RMFR.UPSTREAM), info.status_code


def validate_base_url(value: str | None) -> str:
    raw = (value or "").strip() or _bad("推理服务根地址不能为空")
    try:
        url = httpx.URL(raw)
    except httpx.InvalidURL:
        _bad("推理服务根地址无效")
    if url.scheme not in {"http", "https"} or not url.host or any((url.username, url.password, url.query, url.fragment)):
        _bad("推理服务根地址无效")
    if (host := url.host.lower().strip("[]")) in _BLOCKED_HOSTS:
        _bad("禁止使用云元数据服务地址")
    with suppress(ValueError):
        if ipaddress.ip_address(host).is_link_local:
            _bad("禁止使用链路本地元数据地址")
    return str(url).rstrip("/")


def validate_headers(headers: Mapping[str, str]) -> None:
    if len(headers) > 32:
        _bad("自定义请求头数量超过限制")
    for k, v in headers.items():
        if k.lower() in _FORBIDDEN_HEADERS:
            _bad("自定义请求头包含传输保留字段")
        try:
            bad_k = not (k and len(k) <= 128 and k.isascii() and all(c.isalnum() or c in _HEADER_SYMBOLS for c in k))
            if bad_k or not isinstance(v, str) or len(v) > 4096 or any(ord(c) < 32 or ord(c) == 127 for c in v):
                raise ValueError
            httpx.Headers({k: v})
        except (ValueError, TypeError):
            _bad("自定义请求头无效")


def resolve_native_model_profile(
    external_id: str, *, standard_model: str | None = None, provider_kind: str = _PK.OPENAI_CHAT, model_kind: str = _MK.CHAT
) -> OpenAIModelProfile:
    del provider_kind
    if _MK(model_kind) != _MK.CHAT:
        f = "supports_tools supports_text_output supports_image_input supports_json_schema_output supports_json_object_output supports_thinking"
        f += " openai_supports_reasoning"
        return cast(OpenAIModelProfile, dict.fromkeys(f.split(), False))
    cleaned = standard_model.strip().replace(":", "/", 1) if isinstance(standard_model, str) and standard_model.strip() else (external_id or "").strip()
    if not cleaned:
        return DEFAULT_CHAT_PROFILE
    low, bare = cleaned.lower(), cleaned.lower().rpartition("/")[2]
    vllm_p = VLLMProvider.model_profile(cleaned) if any(low.startswith(p) or bare.startswith(p) for p in _VLLM_PREFIXES) else None
    bare_v = next((v for p, v in _BARE_VENDORS if low.startswith(p)), None)
    vendor_p = OpenAICompatibleProvider.model_profile(cleaned if "/" in cleaned else f"{bare_v}/{cleaned}") if ("/" in cleaned or bare_v) else None
    res = merge_profile(vendor_p, vllm_p) if (vendor_p and vllm_p) else (vendor_p or vllm_p or OpenAICompatibleProvider.model_profile(cleaned))
    return cast(OpenAIModelProfile, merge_profile(DEFAULT_CHAT_PROFILE, res))


def native_capabilities_from_profile(profile: Mapping[str, Any], *, model_kind: _MK | str = _MK.CHAT) -> list[str]:
    if (kind := _MK(model_kind)) in (_MK.EMBEDDING, _MK.RERANK):
        return [_CAP.EMBEDDING.value if kind == _MK.EMBEDDING else _CAP.RERANK.value]
    flag_caps = (("supports_tools", _CAP.TOOLS), ("supports_image_input", _CAP.VISION), ("supports_json_schema_output", _CAP.STRUCTURED_OUTPUT))
    caps = {_CAP.STREAMING.value} | {c.value for k, c in flag_caps if profile.get(k, False)}
    if profile.get("supports_text_output", True) is not False:
        caps.add(_CAP.TEXT.value)
    if profile.get("supports_thinking", False) or profile.get("openai_supports_reasoning", False):
        caps.add(_CAP.REASONING.value)
    return [c.value for c in _CAP if c.value in caps]


def infer_model_kind(external_id: str) -> _MK:
    low = external_id.lower()
    if any(k in low for k in ("rerank", "bge-reranker")):
        return _MK.RERANK
    return _MK.EMBEDDING if any(k in low for k in ("embed", "bge-m3", "bge-large", "text-embedding")) else _MK.CHAT
