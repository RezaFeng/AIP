# -*- coding: utf-8 -*-
"""内网与云端供应商及逻辑模型轻量连通性探测。"""

import asyncio
import time
from typing import Any, Literal, cast
import httpx
from pydantic_ai import ModelRequest, ModelSettings
from pydantic_ai.direct import model_request
from pydantic_ai.models import Model
from app.core.enums.model import ModelCallRole, ModelKind, ModelProbeFailure as _MPF
from app.models.provider import ModelCatalog, ProviderConnection
from app.schemas.provider import ConnectionTestOut, ModelTestOut
from app.services.providers.auth import RequestContext
from app.services.providers.client_pool import TransportProfile, credential_fingerprint, get_provider_client_pool
from app.services.providers.dialects import classify_http_status, classify_upstream_error, public_reasoning_text
import app.services.providers.gateway as G

_CW_KEYS = ("max_model_len", "context_length", "context_window", "max_context_length", "input_token_limit")
_ConnFailure = Literal["authentication", "rate_limit", "model_list_unavailable", "timeout", "network", "upstream", "invalid_response"]
_PROBE_MAP: dict[str, _MPF] = {"timeout": _MPF.TIMEOUT, "connection": _MPF.NETWORK, "auth": _MPF.AUTHENTICATION, "access_denied": _MPF.AUTHENTICATION}
_PROBE_MAP |= {"not_found": _MPF.MODEL_NOT_FOUND, "invalid_request": _MPF.INVALID_REQUEST, "quota": _MPF.RATE_LIMIT, "rate_limit": _MPF.RATE_LIMIT}
_PROBE_MAP |= {"upstream": _MPF.UPSTREAM, "output_limit": _MPF.OUTPUT_LIMIT, "invalid_response": _MPF.INVALID_RESPONSE}
_CONN_MAP: dict[str, _ConnFailure] = {"auth": "authentication", "access_denied": "authentication", "rate_limit": "rate_limit", "timeout": "timeout"}
_CONN_MAP |= {"connection": "network", "upstream": "upstream"}


async def probe_provider(provider: ProviderConnection, client: httpx.AsyncClient | None = None) -> ConnectionTestOut:
    t0, pool, ft = time.perf_counter(), get_provider_client_pool(), int(provider.first_token_timeout_seconds or 120)
    fp = credential_fingerprint(provider.auth_type, provider.encrypted_credentials)
    t = (int(provider.connect_timeout_seconds or 5), ft, int(provider.stream_idle_timeout_seconds or 30))
    prof = TransportProfile(int(provider.id or 0), provider.base_url, *t, int(getattr(provider, "version", 0) or 0), api_key_sha256=fp)
    url = f"{provider.base_url.rstrip('/')}/models"

    def _fail(reason: _ConnFailure, status: int | None = None) -> ConnectionTestOut:
        return ConnectionTestOut(available=False, latency_ms=round((time.perf_counter() - t0) * 1000), upstream_status_code=status, failure=reason)

    try:
        signer = pool.get_signer(
            prof.provider_id, provider.auth_type, provider.auth_config, provider.encrypted_credentials, provider_version=prof.provider_version
        )
        active = client if client is not None else pool.get_client(prof)
        resp = await active.get(url, headers=await signer.sign("GET", url, {"Accept": "application/json"}, b"", client=active), timeout=float(min(ft, 30)))
        if resp.status_code != 200:
            c = resp.status_code
            return _fail("model_list_unavailable" if c in {404, 405, 501} else _CONN_MAP.get(classify_http_status(c), "invalid_response"), c)
        if not isinstance(raw_list := (data.get("data") if isinstance(data := resp.json(), dict) else None), list):
            return _fail("invalid_response", resp.status_code)
        mids, mnames, mcws = [], {}, {}
        for it in raw_list:
            if isinstance(it, dict) and isinstance(rid := it.get("id"), str) and (cid := rid.strip()):
                mids.append(cid)
                if isinstance(dn := (it.get("display_name") or it.get("name")), str) and dn.strip() and dn.isprintable():
                    mnames[cid] = dn.strip()
                if (cw := next((v for k in _CW_KEYS if type(v := it.get(k)) is int and 512 <= v <= 10_000_000), None)) is not None:
                    mcws[cid] = cw
        ms = round((time.perf_counter() - t0) * 1000)
        kw: dict[str, Any] = dict(available=True, latency_ms=ms, upstream_status_code=resp.status_code, model_count=len(mids), models=mids)
        return ConnectionTestOut(**kw, model_names=mnames, model_context_windows=mcws)
    except Exception as exc:
        if (cat := classify_upstream_error(exc).category) in ("timeout", "connection"):
            return _fail(_CONN_MAP[cat])
        if isinstance(exc, (ValueError, KeyError, TypeError)):
            return _fail("invalid_response")
        raise


async def probe_model(
    model: ModelCatalog | None = None, provider: ProviderConnection | None = None, *, target: G.ModelTarget | None = None, chat_model: Model | None = None
) -> ModelTestOut:
    if target is None:
        if model is None or provider is None:
            raise ValueError("缺少有效的模型目标配置")
        target = G.build_model_target(model, provider)
    kind, t0, extra, failure = ModelKind(target.model_kind), time.perf_counter(), dict[str, Any](), cast(_MPF | None, None)
    try:
        if kind == ModelKind.EMBEDDING:
            emb = await G.embed_texts(target, ["hello world"])
            extra.update(input_tokens=emb.input_tokens, embedding_dimensions=emb.dimensions)
            failure = None if (emb.embeddings and emb.dimensions) else _MPF.INVALID_RESPONSE
        elif kind == ModelKind.RERANK:
            rr = await G.rerank_documents(target, "ping", ["ping"], top_n=1)
            extra["input_tokens"], failure = rr.input_tokens, (None if rr.results else _MPF.INVALID_RESPONSE)
        else:
            active = chat_model or G.build_chat_model(
                targets=[target], max_output_tokens=64, request_context=RequestContext(call_role=ModelCallRole.ADMIN_PROBE.value)
            )
            async with asyncio.timeout(float(max(target.first_token_timeout_seconds, 30) + 5)):
                resp = await model_request(active, [ModelRequest.user_text_prompt("Hi")], model_settings=ModelSettings(max_tokens=64))
            d, r_text = G.reported_detailed_usage(resp), public_reasoning_text(resp).strip()
            extra.update(
                **{k: d[k] for k in ("input_tokens", "output_tokens", "cached_input_tokens", "reasoning_tokens", "ttft_ms")},
                reasoning_detected=bool(r_text or (d["reasoning_tokens"] is not None and d["reasoning_tokens"] > 0)),
            )
            if not ((resp.text or "").strip() or r_text):
                failure = _MPF.OUTPUT_LIMIT if resp.finish_reason == "length" else _MPF.INVALID_RESPONSE
    except Exception as exc:
        if (info := classify_upstream_error(exc)).category in _PROBE_MAP:
            failure, extra["upstream_status_code"] = _PROBE_MAP[info.category], info.status_code
        elif isinstance(exc, (NotImplementedError, ValueError, TypeError, KeyError, AttributeError)):
            failure = _MPF.INVALID_RESPONSE
        else:
            raise
    ms = round((time.perf_counter() - t0) * 1000)
    return ModelTestOut(model_id=target.model_id, external_id=target.external_id, available=failure is None, latency_ms=ms, failure=failure, **extra)
