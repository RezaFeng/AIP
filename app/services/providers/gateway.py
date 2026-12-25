# -*- coding: utf-8 -*-
"""基于 Pydantic AI 2.81 原生 OpenAIChatModel / OpenAIResponsesModel 的弹性网关与 Embedding/Rerank。"""

import asyncio
from collections import namedtuple
from collections.abc import AsyncGenerator, AsyncIterator, Awaitable, Callable, Mapping, Sequence
from contextlib import asynccontextmanager, suppress
from dataclasses import dataclass, replace
from datetime import UTC, datetime
from decimal import Decimal
import time
from types import EllipsisType, MappingProxyType
from typing import Any, Literal, TypeVar, cast
import httpx
import openai
from openai.types import chat
from opentelemetry import trace
from pydantic_ai import ModelSettings, RequestUsage, RunContext
from pydantic_ai.embeddings.openai import OpenAIEmbeddingModel, OpenAIEmbeddingSettings
import pydantic_ai.exceptions as pe
import pydantic_ai.messages as pm
from pydantic_ai.models import Model, ModelRequestParameters as _Params, StreamedResponse
import pydantic_ai.models.openai as poai
from pydantic_ai.profiles import merge_profile
from pydantic_ai.profiles.openai import OpenAIModelProfile
from pydantic_ai.providers.openai import OpenAIProvider
from pydantic_ai.providers.openai_compatible import OpenAICompatibleProvider
from pydantic_ai.settings import merge_model_settings
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession as _DB, async_sessionmaker
from app.core.concurrency import QoSLane as QoSLane
from app.core.custom_exception import CustomException
from app.core.enums.model import ModelCapability as _CAP, ModelKind as _MK, ModelThinkingMode as _MTM, ProviderKind as _PK
from app.core.lifespan import register_shutdown_hook
from app.core.registry import PluginSlot
from app.core.security import RequestActorContext
from app.core.telemetry import harness_span
from app.core.tenant import system_cross_tenant_scope
from app.models.provider import ModelCatalog as _MC, ProviderConnection as _PC
from app.services.auth.grants import GrantPrincipalContext
from app.services.auth.tenants import get_tenant_max_model_concurrency
from app.services.providers.auth import ProviderHttpxAuth, RequestContext as RequestContext
import app.services.providers.availability as A
import app.services.providers.client_pool as CP
import app.services.providers.dialects as D
import app.services.providers.resilience as R
from app.services.providers.resilience import (
    MODEL_RETRY_WINDOW_SECONDS as MODEL_RETRY_WINDOW_SECONDS,
    invoke_with_provider_retry as invoke_with_provider_retry,
    model_retry_hint as model_retry_hint,
)

_T = TypeVar("_T")
_EOF, _NO_THINK = object(), ("\x00__loom_no_think_open__\x00", "\x00__loom_no_think_close__\x00")
_CACHE_KEYS = ("cached_tokens", "cache_read_tokens", "prompt_cache_hit_tokens", "cache_read_input_tokens")
_REASONING_KEYS = ("reasoning_tokens", "output_reasoning_tokens")
_NORM_EXCS = (D.ProviderContextOverflowError, pe.ModelContextWindowExceededError, D.ProviderTimeoutError, pe.ModelTimeoutError, pe.ModelRequestTimeout)
_RERANK_EXCS = (D.ProviderStatusError, D.ProviderConnectionError, D.ProviderTimeoutError)
_COPY_ATTRS = ("provider_response_id", "finish_reason", "state", "canonical_system", "pricing_provider", "_usage", "_usage_received")
_PROVIDER_AUTHORITY_SESSIONS: PluginSlot[async_sessionmaker[_DB]] = PluginSlot("providers.gateway.authority_sessions")
_MTBase = namedtuple(
    "_MTBase",
    "model_id provider_id provider_kind base_url external_id auth_type model_kind auth_config encrypted_credentials connect_timeout_seconds"
    " first_token_timeout_seconds stream_idle_timeout_seconds max_concurrency context_window standard_model max_output_tokens embedding_dimensions dialect"
    " has_reasoning capabilities tenant_max_concurrency provider_version",
    defaults=(_MK.CHAT, MappingProxyType({}), None, 5, 120, 30, None, None, None, None, None, D.DialectProfile(), None, None, None, 0),
)


class ModelTarget(_MTBase):
    __slots__ = ()

    def transport_profile(self) -> CP.TransportProfile:
        timeouts = (self.connect_timeout_seconds, self.first_token_timeout_seconds, self.stream_idle_timeout_seconds)
        return CP.TransportProfile(
            self.provider_id, self.base_url, *timeouts, self.provider_version, CP.credential_fingerprint(self.auth_type, self.encrypted_credentials)
        )

    def endpoint_url(self, path: str) -> str:
        return f"{self.base_url.rstrip('/')}{path if path.startswith('/') else f'/{path}'}"


EmbeddingResult = namedtuple("EmbeddingResult", ("embeddings", "dimensions", "input_tokens", "model_id", "provider_id", "latency_ms"))
RerankItem = namedtuple("RerankItem", ("index", "score", "document"), defaults=(None,))
RerankResult = namedtuple("RerankResult", ("results", "input_tokens", "model_id", "provider_id", "latency_ms"))


def build_model_target(m: _MC, p: _PC) -> ModelTarget:
    pk, g = p.kind or _PK.OPENAI_CHAT, getattr
    caps = frozenset(A.effective_capabilities(m, provider_kind=pk))
    cw = D.resolve_effective_context_window(
        explicit_context_window=g(m, "context_window", None),
        probed_context_window=g(m, "probed_context_window", None),
        standard_model=g(m, "standard_model", None),
        external_id=m.external_id,
    )
    t1 = (int(m.id or 0), int(p.id or 0), pk, p.base_url, m.external_id, g(p, "auth_type", "bearer"), str(g(m, "model_kind", _MK.CHAT) or _MK.CHAT))
    t2 = (
        dict(g(p, "auth_config", None) or {}),
        p.encrypted_credentials,
        int(g(p, "connect_timeout_seconds", 5) or 5),
        int(g(p, "first_token_timeout_seconds", 120) or 120),
        int(g(p, "stream_idle_timeout_seconds", 30) or 30),
    )
    t3 = (g(p, "max_concurrency", None), cw, g(m, "standard_model", None), g(m, "max_output_tokens", None), g(m, "embedding_dimensions", None))
    t4 = (D.resolve_dialect(g(m, "dialect_config", None)), _CAP.REASONING.value in caps, caps or None)
    return ModelTarget(*t1, *t2, *t3, *t4, provider_version=int(g(p, "version", 0) or 0))


async def resolve_model_targets(
    db: _DB,
    primary_model_id: int,
    fallback_model_ids: Sequence[int] | None = None,
    *,
    actor_id: int | None = None,
    actor: RequestActorContext | None = None,
    principal_ctx: GrantPrincipalContext | None = None,
    preloaded_models: Mapping[int, _MC] | None = None,
    preloaded_providers: Mapping[int, _PC] | None = None,
    preloaded_authorized_ids: set[int] | None = None,
) -> list[ModelTarget]:
    if not (ordered := list(dict.fromkeys(mid for mid in (primary_model_id, *(fallback_model_ids or ())) if isinstance(mid, int) and mid > 0))):
        return []
    if preloaded_models is not None and preloaded_providers is not None:
        rows: list[tuple[_MC, _PC]] = [
            (m, p)
            for mid in ordered
            if (m := preloaded_models.get(mid)) is not None
            and m.is_deleted == 0
            and m.status == 1
            and m.published_version is not None
            and m.model_kind == _MK.CHAT
            and m.provider_id is not None
            and (p := preloaded_providers.get(m.provider_id)) is not None
            and p.is_deleted == 0
            and p.status == 1
        ]
    else:
        c1 = (_MC.id.in_(ordered), _MC.is_deleted == 0, _MC.status == 1, _MC.published_version.is_not(None))
        conds = (*c1, _MC.model_kind == _MK.CHAT, _PC.is_deleted == 0, _PC.status == 1)
        rows = [(m, p) for m, p in (await db.execute(select(_MC, _PC).join(_PC, _PC.id == _MC.provider_id).where(*conds))).all()]
    if not rows:
        return []
    tid, ctx = await A.resolve_grant_principal_context(db, actor_id=actor_id, actor=actor, principal_ctx=principal_ctx)
    if preloaded_authorized_ids is not None and all(int(m.id) in preloaded_authorized_ids for m, _p in rows):
        auth_ids: set[int] | None = preloaded_authorized_ids
    else:
        auth_ids = await A.filter_authorized_model_ids(db, ctx, [m for m, _p in rows]) if ctx is not None else None
    tc = await get_tenant_max_model_concurrency(db, tid) if tid is not None else None
    by_id = {
        int(m.id): (t._replace(tenant_max_concurrency=tc) if tc is not None else t)
        for m, p in rows
        if (auth_ids is None or int(m.id) in auth_ids) and (t := build_model_target(m, p))
    }
    return [by_id[mid] for mid in ordered if mid in by_id]


def reported_detailed_usage(resp: pm.ModelResponse) -> dict[str, Any]:
    u, meta, tot, it, ot = getattr(resp, "usage", None), getattr(resp, "provider_details", None) or {}, None, None, None
    ud = u.details if isinstance(u, RequestUsage) and isinstance(u.details, Mapping) else {}
    if isinstance(u, RequestUsage) and meta.get("usage_reported") is not False:
        rt, comb = ud.get("reported_total_tokens"), u.input_tokens + u.output_tokens
        if meta.get("usage_reported") is True or (not (u.unmeasured_requests > 0 and not u.has_values()) and (comb > 0 or (isinstance(rt, int) and rt > 0))):
            tot, it, ot = (max(rt, comb) if isinstance(rt, int) and rt >= 0 else comb), u.input_tokens, u.output_tokens
    ok = isinstance(u, RequestUsage) and (tot is not None or it is not None or ot is not None)

    def _d(v: int, ks: tuple[str, ...], flg: str) -> int | None:
        return None if not ok else (int(v) if v > 0 else next((x for k in ks if type(x := ud.get(k)) is int and x >= 0), int(v) if meta.get(flg) else None))

    sp = meta.get("served_provider_id") if type(meta.get("served_provider_id")) is int else meta.get("provider_id")
    c_tok = _d(u.cache_read_tokens if ok and isinstance(u, RequestUsage) else 0, _CACHE_KEYS, "cached_input_tokens_reported")
    r_tok = _d(u.output_reasoning_tokens if ok and isinstance(u, RequestUsage) else 0, _REASONING_KEYS, "reasoning_tokens_reported")
    mn = meta["model_name"] if isinstance(meta.get("model_name"), str) else (resp.model_name if isinstance(resp.model_name, str) else None)
    t_ms, smid = (
        (meta.get("ttft_ms") if type(meta.get("ttft_ms")) is int else None),
        (meta.get("served_model_id") if type(meta.get("served_model_id")) is int else None),
    )
    spid = sp if type(sp) is int else None
    return dict(
        total_tokens=tot,
        input_tokens=it,
        output_tokens=ot,
        cached_input_tokens=c_tok,
        reasoning_tokens=r_tok,
        ttft_ms=t_ms,
        served_model_id=smid,
        served_provider_id=spid,
        model_name=mn,
    )


def _provider_for_target(t: ModelTarget, client: openai.AsyncOpenAI) -> OpenAIProvider | OpenAICompatibleProvider:
    host = ""
    with suppress(httpx.InvalidURL):
        host = (httpx.URL(t.base_url).host or "").lower()
    return (
        OpenAIProvider(openai_client=client)
        if (host == "api.openai.com" or host.endswith(".openai.com"))
        else OpenAICompatibleProvider(f"provider_{t.provider_id}", openai_client=client)
    )


def _pool_signer(t: ModelTarget) -> tuple[CP.ProviderClientPool, Any]:
    pool = CP.get_provider_client_pool()
    return pool, pool.get_signer(t.provider_id, t.auth_type, t.auth_config, t.encrypted_credentials, provider_version=t.provider_version)


def _build_target_profile(t: ModelTarget) -> OpenAIModelProfile:
    d, caps = t.dialect, t.capabilities
    nat = D.resolve_native_model_profile(t.external_id, standard_model=t.standard_model, provider_kind=t.provider_kind, model_kind=t.model_kind)
    ht, hv, hj = (
        (c.value in caps) if caps is not None else bool(nat.get(k, True))
        for c, k in ((_CAP.TOOLS, "supports_tools"), (_CAP.VISION, "supports_image_input"), (_CAP.STRUCTURED_OUTPUT, "supports_json_schema_output"))
    )
    hr = (
        (_CAP.REASONING.value in caps)
        if caps is not None
        else bool(t.has_reasoning)
        if t.has_reasoning is not None
        else bool(nat.get("supports_thinking") or nat.get("openai_supports_reasoning"))
    )
    is_nat = d.structured_output_mode in {"json_schema", "native"}
    smode: Literal["native", "tool", "prompted"] = "native" if (is_nat and hj) else ("tool" if d.structured_output_mode != "prompted" and ht else "prompted")
    pair = (d.think_open_tag, d.think_close_tag)
    tags = _NO_THINK if not d.parse_inline_think_tags else (pair if pair != ("<think>", "</think>") or "thinking_tags" not in nat else nat["thinking_tags"])
    ov_d: dict[str, Any] = dict(supports_tools=ht, supports_image_input=hv, supports_json_schema_output=hj if is_nat else False)
    ov_d.update(default_structured_output_mode=smode, supports_thinking=hr, openai_supports_reasoning=hr, thinking_tags=tags)
    ov_d.update(
        context_window=t.context_window if t.context_window is not None else nat.get("context_window"),
        openai_chat_thinking_field=nat.get("openai_chat_thinking_field") or "reasoning_content",
    )
    ov_d.update(
        openai_chat_send_back_thinking_parts="field" if d.reasoning_history_policy == "keep_in_turn_strip_cross_turn" else False,
        openai_supports_strict_tool_definition=False,
    )
    ov_d.update(
        openai_chat_supports_max_completion_tokens=D.supports_max_completion_tokens(t.external_id),
        openai_chat_function_tools_require_reasoning_off=False,
        openai_chat_supports_allowed_tools=False,
    )
    if not hr:
        ov_d.update(thinking_always_enabled=False, thinking_enabled_by_default=False)
    ov = cast(OpenAIModelProfile, ov_d)
    return cast(OpenAIModelProfile, merge_profile(nat, ov))


def _stamp(
    existing: Mapping[str, Any] | None, t: ModelTarget, name: str | None, u: RequestUsage, rep: bool, ttft: int | None, uid: str | None
) -> dict[str, Any]:
    det, ud = dict(existing or {}), u.details if isinstance(u.details, Mapping) else {}
    det.update(model_name=name or t.external_id, served_model_id=t.model_id, served_provider_id=t.provider_id, provider_id=t.provider_id, usage_reported=rep)
    det["cached_input_tokens_reported"] = bool(rep and (u.cache_read_tokens > 0 or any(k in ud for k in _CACHE_KEYS)))
    det["reasoning_tokens_reported"] = bool(rep and (u.output_reasoning_tokens > 0 or any(k in ud for k in _REASONING_KEYS)))
    if ttft is not None:
        det["ttft_ms"] = ttft
    if uid:
        det.setdefault("upstream_id", uid)
    return det


def _has_reasoning(obj: Any, custom: str | None = None) -> bool:
    return any(
        bool(f and isinstance(v := (obj.get(f) if isinstance(obj, Mapping) else getattr(obj, f, None)), str) and v)
        for f in (custom, "reasoning", "reasoning_content")
    )


class _PrefillThinkStreamedResponse(poai.OpenAIStreamedResponse):
    async def validate_chunks(self) -> AsyncIterator[chat.ChatCompletionChunk]:
        tag, cf = self._model_profile.get("thinking_tags", ("<think>", "</think>"))[0], self._model_profile.get("openai_chat_thinking_field")
        decided, buf = (not isinstance(tag, str) or not tag), ""
        async for chunk in super().validate_chunks():
            if not decided:
                ch, dl = (chunk.choices[0] if chunk.choices else None), (chunk.choices[0].delta if chunk.choices else None)
                cnt, term = (dl.content if dl else None), bool(ch is None or ch.finish_reason or (dl and (dl.tool_calls or dl.refusal)))
                if dl and _has_reasoning(dl, cf):
                    decided, dl.content, buf = True, (buf or dl.content), ""
                elif dl and isinstance(cnt, str) and cnt:
                    if len(comb := buf + cnt) < len(tag) and tag.startswith(comb) and not term:
                        buf, dl.content = comb, None
                    else:
                        decided, dl.content, buf = True, (comb if comb.startswith(tag) else tag + comb), ""
                elif (cnt is not None and not isinstance(cnt, str)) or (buf and term):
                    decided, buf = True, ("" if not (buf and dl) else (setattr(dl, "content", tag + buf) or ""))
                elif buf and dl and cnt == "":
                    dl.content = None
            yield chunk


class _GatewayOpenAIChatModel(poai.OpenAIChatModel):
    def __init__(self, *args: Any, supports_stream_usage: bool = True, initial_in_think: bool = False, **kwargs: Any) -> None:
        self._ssu, self._iit = supports_stream_usage, initial_in_think
        super().__init__(*args, **kwargs)

    streamed_response_cls = cast(Any, property(lambda self: _PrefillThinkStreamedResponse if self._iit else poai.OpenAIStreamedResponse))

    def _get_stream_options(self, model_settings: poai.OpenAIChatModelSettings) -> Any:
        return poai.OMIT if not self._ssu else super()._get_stream_options(model_settings)

    async def _map_binary_content_item(self, item: pm.BinaryContent) -> chat.ChatCompletionContentPartParam:
        if item.media_type == "application/pdf" and not self.profile.get("openai_chat_supports_document_input", True):
            return {
                "type": "text",
                "text": "[当前模型无法直接读取 PDF。需要正文时，请使用可用的文件提取工具或沙箱读取原文件。]",
            }
        return await super()._map_binary_content_item(item)

    def validate_completion(self, response: chat.ChatCompletion) -> poai.LenientChatCompletion:
        if not self._iit:
            return super().validate_completion(response)
        pl, tag = response.model_dump(warnings=False), self.profile.get("thinking_tags", ("<think>", "</think>"))[0]
        cf = self.profile.get("openai_chat_thinking_field")
        for ch in pl.get("choices") or ():
            msg = ch.get("message") if isinstance(ch, dict) else None
            if isinstance(tag, str) and tag and isinstance(msg, dict) and not _has_reasoning(msg, cf):
                if isinstance(msg.get("content"), str) and msg["content"] and not msg["content"].startswith(tag):
                    msg["content"] = tag + msg["content"]
        return poai.LenientChatCompletion.model_validate(pl)


def _mark(exc: BaseException, attr: str) -> None:
    with suppress(Exception):
        setattr(exc, attr, True)


def _reraise_norm(exc: Exception, *, phase: str = "first_token", emitted: bool = False) -> None:
    norm: Exception = exc
    if not isinstance(exc, _NORM_EXCS):
        if D.is_model_context_overflow(exc):
            norm = D.ProviderContextOverflowError("模型上下文窗口已满")
        elif isinstance(exc, (TimeoutError, httpx.TimeoutException, openai.APITimeoutError)):
            norm = D.ProviderTimeoutError("模型上游响应超时", phase=phase)
    if emitted:
        _mark(norm, "_gateway_emitted_data")
    if norm is not exc:
        raise norm from exc
    raise exc


def _resolve_qos(qos_lane: QoSLane | None, ctx: RequestContext | None) -> tuple[QoSLane, RequestContext | None]:
    lane = qos_lane if qos_lane is not None else (ctx.qos_lane if ctx is not None else QoSLane.P0_INTERACTIVE)
    return lane, (replace(ctx, qos_lane=lane) if ctx is not None and ctx.qos_lane != lane else ctx)


async def _failover_stream(
    candidates: Sequence[ModelTarget],
    iterate: Callable[[ModelTarget], AsyncIterator[_T]],
    *,
    sync_redis: bool = False,
    tenant_id: int | None = None,
    tenant_conc: int | None = None,
    qos_lane: QoSLane = QoSLane.P0_INTERACTIVE,
    failover_excs: tuple[type[Exception], ...] = R.FAILOVER_EXCEPTIONS,
    is_cancelled: Callable[[], bool] | None = None,
    on_reset: Callable[[], None] | None = None,
    on_success: Callable[[ModelTarget], None] | None = None,
) -> AsyncIterator[_T]:
    cands, last = list(candidates), cast(Exception | None, None)
    for idx, t in enumerate(cands):
        if is_cancelled and is_cancelled():
            return
        emitted, slot = False, cast(R.TargetSlotGuard | None, None)
        ttl = float(t.first_token_timeout_seconds + t.stream_idle_timeout_seconds + 60)
        wait = min(float(t.first_token_timeout_seconds), 5.0 if qos_lane == QoSLane.P2_BACKGROUND else 30.0)
        try:
            tmc = tenant_conc if tenant_conc is not None else t.tenant_max_concurrency
            skw: dict[str, Any] = dict(max_concurrency=t.max_concurrency, wait_timeout_seconds=wait, lease_ttl_seconds=ttl)
            skw.update(sync_redis=sync_redis, tenant_id=tenant_id, tenant_max_concurrency=tmc)
            async with R.guarded_target_slot(t.model_id, t.provider_id, **skw) as slot:
                async for ev in iterate(t):
                    emitted = True
                    yield ev
                if not (is_cancelled and is_cancelled()):
                    slot.succeeded = True
                    await R.get_resilience_registry().record_success(t.model_id)
                    if on_success:
                        on_success(t)
                return
        except (*failover_excs, D.ModelCircuitOpenError) as exc:
            last, rem = exc, cands[idx + 1 :]
            if is_cancelled and is_cancelled():
                raise
            rcw = [c.context_window for c in rem]
            hkw: dict[str, Any] = dict(model_id=t.model_id, current_context_window=t.context_window, remaining_context_windows=rcw)
            hkw.update(is_probe=slot.is_probe if slot else False, emitted_to_caller=emitted)
            if (bool(rem) and not emitted) if slot is None else await R.handle_target_failure(exc, **hkw):
                if on_reset:
                    on_reset()
                continue
            if idx > 0:
                _mark(exc, "_gateway_failed_over")
            raise
    if last is not None:
        if len(cands) > 1:
            _mark(last, "_gateway_failed_over")
        raise last


async def _failover_run(candidates: Sequence[ModelTarget], invoke: Callable[[ModelTarget], Awaitable[_T]], **kw: Any) -> _T:
    async def _once(t: ModelTarget) -> AsyncIterator[_T]:
        yield await invoke(t)

    res: Any = None
    async for item in _failover_stream(candidates, _once, **kw):
        res = item
    return cast(_T, res)


@dataclass
class GatewayStreamedResponse(StreamedResponse):
    _gateway: "GatewayModel"
    _messages: list[pm.ModelMessage]
    _model_settings: Mapping[str, Any]
    _candidates: list[ModelTarget]
    model_name = cast(Any, property(lambda self: self._mn))
    provider_name = cast(Any, property(lambda self: self._pn))
    provider_url = cast(Any, property(lambda self: self._pu))
    timestamp = cast(Any, property(lambda self: self._ts))

    def __post_init__(self) -> None:
        p = self._candidates[0]
        self._mn, self._pu, self._pn, self._ts = p.external_id, p.base_url, p.provider_kind, datetime.now(UTC)
        self._active_inner, self._raw_params = cast(StreamedResponse | None, None), self.model_request_parameters
        self._attempt_index = 0

    async def close_stream(self) -> None:
        if self._active_inner is not None:
            with suppress(Exception):
                await self._active_inner.cancel()

    async def aclose(self) -> None:
        if self._event_iterator is not None and callable(fn := getattr(self._event_iterator, "aclose", None)):
            with suppress(Exception):
                await fn()
        await self.close_stream()

    def _reset(self) -> None:
        self.__dict__.pop("_parts_manager", None)
        self.model_request_parameters, self._usage, self._usage_received, self.state = self._raw_params, RequestUsage(), None, "complete"
        self.provider_response_id = self.provider_details = self.finish_reason = self._active_inner = None

    async def _stream_once(self, t: ModelTarget) -> AsyncIterator[pm.ModelResponseStreamEvent]:
        self._attempt_index += 1
        msgs = D.strip_thinking_for_policy(self._messages, t.dialect.reasoning_history_policy)
        started, loop, got_any, ttft, inner = time.perf_counter(), asyncio.get_running_loop(), False, None, cast(StreamedResponse | None, None)
        first_dl, exit_exc = loop.time() + float(t.first_token_timeout_seconds), cast(tuple[Any, Any, Any], (None, None, None))
        self._mn, self._pu, self._pn = t.external_id, t.base_url, t.provider_kind
        t_set = self._gateway.build_target_settings(t, self._model_settings, stream=True)
        cm = self._gateway.build_delegate_model(t).request_stream(msgs, t_set, self._raw_params)
        try:
            with harness_span(
                "loom.model.attempt",
                attributes={
                    "loom.model.id": t.model_id,
                    "loom.provider.id": t.provider_id,
                    "loom.model.attempt": self._attempt_index,
                    "loom.model.stream": True,
                },
            ) as attempt_span:
                try:
                    inner = await asyncio.wait_for(cm.__aenter__(), timeout=max(0.01, first_dl - loop.time()))
                except Exception as exc:
                    attempt_span.set_attribute("loom.outcome", "error")
                    attempt_span.set_attribute("loom.error.type", type(exc).__name__)
                    raise
                attempt_span.set_attribute("loom.outcome", "ok")
            self._active_inner, self.model_request_parameters, self.__dict__["_parts_manager"] = inner, inner.model_request_parameters, inner._parts_manager
            if self.cancelled:
                await self.close_stream()
                return
            it = inner._get_event_iterator()
            while (
                ev := await asyncio.wait_for(anext(it, _EOF), timeout=float(t.stream_idle_timeout_seconds) if got_any else max(0.01, first_dl - loop.time()))
            ) is not _EOF:
                if not got_any:
                    got_any, ttft = True, round((time.perf_counter() - started) * 1000)
                yield cast(pm.ModelResponseStreamEvent, ev)
            if ttft is not None:
                elapsed = round((time.perf_counter() - started) * 1000)
                trace.get_current_span().set_attributes({"loom.model.ttft_ms": ttft, "loom.model.stream_ms": elapsed - ttft})
            self._mn, self._pu, self._pn = inner.model_name or t.external_id, inner.provider_url or t.base_url, t.provider_kind
            for attr in _COPY_ATTRS:
                setattr(self, attr, getattr(inner, attr))
            det = inner.provider_details
            if self.finish_reason is None and not self._parts_manager.get_parts():
                self.finish_reason, det = (fb := inner.get()).finish_reason, fb.provider_details or det
            rep = inner._usage_received is True or (inner._usage_received is None and inner._usage.has_values() and inner._usage.unmeasured_requests == 0)
            self.provider_details = _stamp(
                det, t, self._mn, inner._usage, rep, ttft if ttft is not None else round((time.perf_counter() - started) * 1000), self.provider_response_id
            )
        except BaseException as exc:
            exit_exc = (type(exc), exc, exc.__traceback__)
            if isinstance(exc, Exception):
                _reraise_norm(exc, phase="stream_idle" if got_any else "first_token", emitted=got_any)
            raise
        finally:
            self._active_inner = None
            if inner is not None:
                with suppress(Exception):
                    await cm.__aexit__(*exit_exc)

    def _get_event_iterator(self) -> AsyncIterator[pm.ModelResponseStreamEvent]:
        gw = self._gateway
        kw: dict[str, Any] = dict(tenant_id=gw.tenant_id, tenant_conc=gw.tenant_max_concurrency, qos_lane=gw.qos_lane, is_cancelled=lambda: self.cancelled)
        return _failover_stream(self._candidates, self._stream_once, **kw, on_reset=self._reset, on_success=gw.record_served_target)


class GatewayModel(Model):
    model_name = cast(Any, property(lambda self: self._model_name))
    system = cast(Any, property(lambda _self: "openai"))

    def __init__(
        self,
        *,
        model_name: str,
        targets: Sequence[ModelTarget],
        temperature: float | None = None,
        max_tokens: int | None = None,
        thinking_mode: str = _MTM.AUTO,
        session_id: str | None = None,
        request_context: RequestContext | None = None,
        extra_body: Mapping[str, Any] | None = None,
        tenant_max_concurrency: int | None = None,
        qos_lane: QoSLane | None = None,
    ) -> None:
        self._model_name, self.targets, self._temperature, self._max_tokens = model_name, tuple(targets), temperature, max_tokens
        self._thinking_mode, (self.qos_lane, eff_ctx) = thinking_mode or _MTM.AUTO, _resolve_qos(qos_lane, request_context)
        self._session_id, self._request_context, self._extra_body = session_id, eff_ctx, dict(extra_body or {})
        self.tenant_id, self.tenant_max_concurrency = (eff_ctx.tenant_id if eff_ctx else None), tenant_max_concurrency
        self.last_served_model_id = self.last_served_provider_id = cast(int | None, None)
        t0 = self.targets[0] if self.targets else None
        allow_t = t0 is None or D.allows_sampling_params(
            t0.dialect, self._thinking_mode, provider_kind=t0.provider_kind, external_id=t0.external_id, has_reasoning=t0.has_reasoning
        )
        defaults = cast(ModelSettings, {})
        if temperature is not None and allow_t:
            defaults["temperature"] = float(temperature)
        if max_tokens is not None:
            defaults["max_tokens"] = int(max_tokens)
        super().__init__(settings=defaults or None, profile=_build_target_profile(t0) if t0 else D.DEFAULT_CHAT_PROFILE)

    def prepare_request(self, model_settings: ModelSettings | None, model_request_parameters: _Params) -> tuple[ModelSettings | None, _Params]:
        return model_settings, model_request_parameters

    def customize_request_parameters(self, model_request_parameters: _Params) -> _Params:
        return model_request_parameters

    def record_served_target(self, target: ModelTarget) -> None:
        self.last_served_model_id, self.last_served_provider_id = target.model_id, target.provider_id

    def build_delegate_model(self, t: ModelTarget, *, openai_client: openai.AsyncOpenAI | None = None) -> poai.OpenAIChatModel | poai.OpenAIResponsesModel:
        if openai_client is None:
            pool, signer = _pool_signer(t)
            openai_client = pool.get_openai_client(t.transport_profile(), signer, request_context=self._request_context)
        prov, prof = _provider_for_target(t, openai_client), _build_target_profile(t)
        if t.provider_kind == _PK.OPENAI_RESPONSES:
            return poai.OpenAIResponsesModel(t.external_id, provider=prov, profile=prof)
        iit = t.dialect.parse_inline_think_tags and t.dialect.initial_in_think
        return _GatewayOpenAIChatModel(t.external_id, provider=prov, profile=prof, supports_stream_usage=t.dialect.supports_stream_usage, initial_in_think=iit)

    def build_target_settings(self, t: ModelTarget, model_settings: Mapping[str, Any], *, stream: bool) -> Any:
        s, kw = dict[str, Any](model_settings), {"provider_kind": t.provider_kind, "external_id": t.external_id, "has_reasoning": t.has_reasoning}
        if not D.allows_sampling_params(t.dialect, self._thinking_mode, **kw):
            [s.pop(k, None) for k in ("temperature", "top_p")]
        elif (temp := s.get("temperature", self._temperature)) is not None:
            s["temperature"] = float(temp)
        if (mt := s.get("max_tokens", self._max_tokens)) is not None:
            s["max_tokens"] = int(mt)
        if s.get("parallel_tool_calls") is not None or t.dialect.supports_parallel_tool_calls:
            s["parallel_tool_calls"] = bool(s.get("parallel_tool_calls", True))
        s["timeout"] = t.transport_profile().build_timeout(read_seconds=None if stream else float(t.first_token_timeout_seconds))
        if stream:
            s["first_event_timeout"] = float(t.first_token_timeout_seconds)
        hdrs = {str(k): str(v) for k, v in s["extra_headers"].items()} if isinstance(s.get("extra_headers"), Mapping) else {}
        if self._session_id:
            s.setdefault("openai_user", self._session_id)
            if (sid := self._session_id.strip()) and len(sid) <= 512 and not any(ord(c) < 32 or ord(c) == 127 for c in sid):
                hdrs.setdefault("X-Session-Id", sid)
            if t.provider_kind == _PK.OPENAI_RESPONSES or t.dialect.send_prompt_cache_key:
                s.setdefault("openai_prompt_cache_key", self._session_id)
        if hdrs:
            s["extra_headers"] = hdrs
        if "reasoning_effort" in (think := dict(D.build_thinking_payload(t.dialect, self._thinking_mode, **kw))):
            s.setdefault("openai_reasoning_effort", think.pop("reasoning_effort"))
        if extra := {**think, **self._extra_body, **(dict(s["extra_body"]) if isinstance(s.get("extra_body"), Mapping) else {})}:
            s["extra_body"] = extra
        return s

    async def _prepare_call(self, model_settings: ModelSettings | None) -> tuple[dict[str, Any], list[ModelTarget]]:
        if not self.targets:
            raise CustomException(status_code=409, custom_code=10005, detail="当前模型无可用的推理通道")
        await (reg := R.get_resilience_registry()).sync_cooldowns_from_redis([t.model_id for t in self.targets])
        cands = (
            list(self.targets)
            if len(self.targets) <= 1
            else ([t for t in self.targets if not reg.is_cooling(t.model_id)] or sorted(self.targets, key=lambda t: reg.cooldown_remaining(t.model_id)))
        )
        return dict(merge_model_settings(self.settings, model_settings) or {}), cands

    async def _invoke_once(
        self, t: ModelTarget, messages: Sequence[pm.ModelMessage], model_settings: Mapping[str, Any], params: _Params, *, attempt_index: int = 1
    ) -> pm.ModelResponse:
        delegated, started = D.strip_thinking_for_policy(messages, t.dialect.reasoning_history_policy), time.perf_counter()
        try:
            with harness_span(
                "loom.model.attempt",
                attributes={
                    "loom.model.id": t.model_id,
                    "loom.provider.id": t.provider_id,
                    "loom.model.attempt": attempt_index,
                    "loom.model.stream": False,
                },
            ) as attempt_span:
                try:
                    resp = await asyncio.wait_for(
                        self.build_delegate_model(t).request(delegated, self.build_target_settings(t, model_settings, stream=False), params),
                        timeout=float(t.first_token_timeout_seconds),
                    )
                except Exception as exc:
                    attempt_span.set_attribute("loom.outcome", "error")
                    attempt_span.set_attribute("loom.error.type", type(exc).__name__)
                    raise
                attempt_span.set_attribute("loom.outcome", "ok")
        except Exception as exc:
            _reraise_norm(exc, phase="first_token")
        rep, ms = bool(resp.usage.has_values() and resp.usage.unmeasured_requests == 0), round((time.perf_counter() - started) * 1000)
        st = _stamp(resp.provider_details, t, resp.model_name or t.external_id, resp.usage, rep, ms, resp.provider_response_id)
        return replace(
            resp, model_name=resp.model_name or t.external_id, provider_name=t.provider_kind, provider_url=resp.provider_url or t.base_url, provider_details=st
        )

    async def request(self, messages: list[pm.ModelMessage], model_settings: ModelSettings | None, model_request_parameters: _Params) -> pm.ModelResponse:
        smap, cands = await self._prepare_call(model_settings)
        attempt_counter = [0]

        async def _call(t: ModelTarget) -> pm.ModelResponse:
            attempt_counter[0] += 1
            return await self._invoke_once(t, messages, smap, model_request_parameters, attempt_index=attempt_counter[0])

        kw: dict[str, Any] = dict(
            tenant_id=self.tenant_id, tenant_conc=self.tenant_max_concurrency, qos_lane=self.qos_lane, on_success=self.record_served_target
        )
        return await _failover_run(cands, _call, **kw)

    @asynccontextmanager
    async def request_stream(
        self,
        messages: list[pm.ModelMessage],
        model_settings: ModelSettings | None,
        model_request_parameters: _Params,
        run_context: RunContext[Any] | None = None,
    ) -> AsyncGenerator[StreamedResponse, None]:
        del run_context
        smap, cands = await self._prepare_call(model_settings)
        streamed = GatewayStreamedResponse(model_request_parameters, self, list(messages), smap, cands)
        try:
            yield streamed
        finally:
            await streamed.aclose()


def build_chat_model(
    model: _MC | None = None,
    provider: _PC | None = None,
    *,
    targets: Sequence[ModelTarget] | None = None,
    temperature: Decimal | float | None = None,
    max_output_tokens: int | None | EllipsisType = ...,
    thinking_mode: str | None = _MTM.AUTO,
    session_id: str | None = None,
    request_context: RequestContext | None = None,
    tenant_max_concurrency: int | None = None,
    qos_lane: QoSLane | None = None,
) -> Model:
    ok = bool(model and provider and model.provider_id == provider.id and model.status == provider.status == 1 and model.is_deleted == provider.is_deleted == 0)
    res = tuple(targets) if targets else ((build_model_target(model, provider),) if ok and model and provider else None)
    if res is None:
        raise CustomException(status_code=409, custom_code=10005, detail="模型或推理通道不可用")
    tm, mt = (float(temperature) if temperature is not None else None), (None if max_output_tokens is ... else max_output_tokens)
    kw: dict[str, Any] = dict(model_name=res[0].external_id, targets=res, temperature=tm, max_tokens=mt, thinking_mode=thinking_mode or _MTM.AUTO)
    return GatewayModel(**kw, session_id=session_id, request_context=request_context, tenant_max_concurrency=tenant_max_concurrency, qos_lane=qos_lane)


async def embed_texts(
    target: ModelTarget,
    texts: Sequence[str],
    *,
    dimensions: int | None = None,
    batch_size: int = 32,
    input_type: Literal["query", "document"] = "document",
    request_context: RequestContext | None = None,
    qos_lane: QoSLane | None = None,
) -> EmbeddingResult:
    if not texts:
        return EmbeddingResult([], dimensions, 0, target.model_id, target.provider_id, 0)
    dim, started, (lane, eff) = dimensions or target.embedding_dimensions, time.perf_counter(), _resolve_qos(qos_lane, request_context)
    batches, settings = (
        [list(texts[i : i + batch_size]) for i in range(0, len(texts), max(1, batch_size))],
        (OpenAIEmbeddingSettings(dimensions=int(dim)) if dim is not None else None),
    )

    async def _invoke(t: ModelTarget) -> EmbeddingResult:
        pool, signer = _pool_signer(t)
        em = OpenAIEmbeddingModel(t.external_id, provider=_provider_for_target(t, pool.get_openai_client(t.transport_profile(), signer, request_context=eff)))
        vecs, total_in, saw = [], 0, False
        for batch in batches:
            try:
                res = await asyncio.wait_for(em.embed(batch, input_type=input_type, settings=settings), timeout=float(t.first_token_timeout_seconds))
            except Exception as exc:
                _reraise_norm(exc, phase="first_token")
            if len(res.embeddings) != len(batch) or any(not v for v in res.embeddings):
                raise ValueError("Embedding 响应向量格式无效")
            vecs.extend([float(v) for v in vec] for vec in res.embeddings)
            if res.usage.has_values() and res.usage.unmeasured_requests == 0:
                total_in, saw = total_in + res.usage.input_tokens, True
        return EmbeddingResult(
            vecs, len(vecs[0]) if vecs else dim, total_in if saw else None, t.model_id, t.provider_id, round((time.perf_counter() - started) * 1000)
        )

    return await _failover_run([target], _invoke, sync_redis=True, tenant_id=eff.tenant_id if eff else None, qos_lane=lane)


async def rerank_documents(
    target: ModelTarget,
    query: str,
    documents: Sequence[str],
    *,
    top_n: int | None = None,
    request_context: RequestContext | None = None,
    qos_lane: QoSLane | None = None,
) -> RerankResult:
    if not documents:
        return RerankResult([], 0, target.model_id, target.provider_id, 0)
    started, (lane, eff) = time.perf_counter(), _resolve_qos(qos_lane, request_context)

    async def _invoke(t: ModelTarget) -> RerankResult:
        pool, signer = _pool_signer(t)
        http = pool.get_client(t.transport_profile())
        pl: dict[str, Any] = {"model": t.external_id, "query": query, "documents": list(documents), **({"top_n": int(top_n)} if top_n is not None else {})}
        try:
            resp = await http.post(
                t.endpoint_url(t.dialect.rerank_path),
                json=pl,
                headers={"Accept": "application/json"},
                auth=ProviderHttpxAuth(signer, http_client=http, context=eff),
            )
        except httpx.TimeoutException as exc:
            raise D.ProviderTimeoutError("Rerank 请求超时", phase="first_token") from exc
        except httpx.RequestError as exc:
            raise D.ProviderConnectionError("Rerank 连接失败") from exc
        if resp.status_code != 200:
            body: Any = resp.text[:1024]
            with suppress(ValueError):
                body = resp.json()
            err = D.ProviderStatusError(resp.status_code, body=body, headers=dict(resp.headers))
            raise (D.ProviderContextOverflowError("模型上下文窗口已满") if D.is_model_context_overflow(err) else err) from err
        data = resp.json()
        if not isinstance(raw := (data.get("results") if isinstance(data, dict) else data if isinstance(data, list) else None), list):
            raise ValueError("Rerank 响应格式无效")

        def _r_doc(e: dict[str, Any]) -> str | None:
            doc = e.get("document")
            return doc.get("text") if isinstance(doc, dict) else (doc if isinstance(doc, str) else None)

        parsed = sorted(
            (RerankItem(int(e.get("index", 0)), float(e.get("relevance_score", e.get("score", 0.0))), _r_doc(e)) for e in raw if isinstance(e, dict)),
            key=lambda it: it.score,
            reverse=True,
        )
        u = data.get("usage") if isinstance(data, dict) else None
        in_tok = u.get("total_tokens") if isinstance(u, dict) and isinstance(u.get("total_tokens"), int) else None
        return RerankResult(parsed[:top_n] if top_n is not None else parsed, in_tok, t.model_id, t.provider_id, round((time.perf_counter() - started) * 1000))

    return await _failover_run([target], _invoke, sync_redis=True, tenant_id=eff.tenant_id if eff else None, qos_lane=lane, failover_excs=_RERANK_EXCS)


def register_provider_lifecycle() -> None:
    register_shutdown_hook("provider_gateway", shutdown_provider_gateway)


def register_provider_authority_sessions(sessions: async_sessionmaker[_DB] | None) -> None:
    _PROVIDER_AUTHORITY_SESSIONS.set(sessions)


def invalidate_provider_client_sync(provider_id: int, *, abort_active: bool = False, reason: str = "config_changed", revoked_version: int | None = None) -> int:
    return CP.get_provider_client_pool().invalidate(provider_id, abort_active=abort_active, reason=reason, revoked_version=revoked_version)


async def invalidate_provider_client(provider_id: int, **kw: Any) -> list[Exception]:
    return await CP.get_provider_client_pool().invalidate_async(provider_id, **kw)


async def sync_provider_pool_versions_from_db(sessions: async_sessionmaker[_DB]) -> int:
    pool = CP.get_provider_client_pool()
    if not (tracked := sorted(pid for pid in pool.tracked_provider_ids() if pid > 0)):
        return 0
    with system_cross_tenant_scope("sync_provider_pool_versions_from_db"):
        async with sessions() as db:
            rows = (await db.execute(select(_PC.id, _PC.version, _PC.status, _PC.is_deleted).where(_PC.id.in_(tracked)))).all()
    by_id, inv = {int(r[0]): (int(r[1] or 0), int(r[2] or 0), int(r[3] or 0)) for r in rows}, 0
    for pid in tracked:
        known, row = pool.highest_known_version(pid) or 0, by_id.get(pid)
        if (bad := row is None or row[2] != 0 or row[1] != 1) or (row is not None and row[0] > known):
            await pool.invalidate_async(
                pid,
                abort_active=bad,
                reason="provider_disabled_db_sync" if bad else "provider_version_db_sync",
                revoked_version=None if bad or row is None else row[0] - 1,
            )
            inv += 1
    return inv


async def shutdown_provider_gateway() -> None:
    await CP.close_all_provider_clients()
