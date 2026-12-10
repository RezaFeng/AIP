# -*- coding: utf-8 -*-
"""验证 6 种内网鉴权策略、OAuth2 单飞缓存、HMAC 签名插件、HTTP/2 连接池热失效与结构化输出选项。"""

import asyncio
import json

import httpx
import pytest
from langchain_core.messages import HumanMessage
from pydantic import BaseModel

from app.core.credentials import encrypt_provider_credentials
from app.core.enums.model import ModelFamily, ProviderAuthType, ProviderKind
from app.models.provider import ModelCatalog, ProviderConnection
from app.services.providers.auth import (
    AuthSigner,
    RequestContext,
    build_auth_signer,
    register_hmac_signer,
)
from app.services.providers.client_pool import ProviderClientPool, TransportProfile, get_provider_client_pool
from app.services.providers.gateway import build_chat_model, resolve_single_endpoint
from app.services.providers.resilience import reset_resilience_state


def test_six_auth_strategies_and_passthrough_headers() -> None:
    async def scenario() -> None:
        ctx = RequestContext(user_id=7, username="alice", session_id="s-1", thread_id="t-1", run_id="r-1", trace_id="tr-9")
        passthrough = {"passthrough_headers": {"X-User-Id": "user_id", "X-User-Name": "username", "X-Trace-Id": "trace_id"}}

        # 1. none
        s_none = build_auth_signer(ProviderAuthType.NONE, passthrough, None)
        h_none = await s_none.sign("POST", "http://10.0.0.1/v1/chat/completions", {}, b"{}", context=ctx)
        assert "Authorization" not in h_none
        assert h_none["X-User-Id"] == "7"
        assert h_none["X-User-Name"] == "alice"
        assert h_none["X-Trace-Id"] == "tr-9"

        # 2. bearer
        s_bearer = build_auth_signer(ProviderAuthType.BEARER, passthrough, encrypt_provider_credentials({"api_key": "sk-intranet"}))
        h_bearer = await s_bearer.sign("POST", "http://10.0.0.1/v1/chat/completions", {}, b"{}", context=ctx)
        assert h_bearer["Authorization"] == "Bearer sk-intranet"

        # 3. api_key_header
        s_api_key = build_auth_signer(
            ProviderAuthType.API_KEY_HEADER,
            {"header_name": "X-Gateway-Key", "value_prefix": "Key "},
            encrypt_provider_credentials({"api_key": "gw-123"}),
        )
        h_api_key = await s_api_key.sign("POST", "http://10.0.0.1/v1/chat/completions", {}, b"{}")
        assert h_api_key["X-Gateway-Key"] == "Key gw-123"

        # 4. static_headers
        s_static = build_auth_signer(
            ProviderAuthType.STATIC_HEADERS,
            {"static_headers": {"X-App-Id": "ypoint"}},
            encrypt_provider_credentials({"secret_headers": {"X-App-Secret": "top-secret"}}),
        )
        h_static = await s_static.sign("POST", "http://10.0.0.1/v1/chat/completions", {}, b"{}")
        assert h_static["X-App-Id"] == "ypoint"
        assert h_static["X-App-Secret"] == "top-secret"

        # 5. oauth2_client_credentials (single-flight cache under concurrency)
        token_calls = 0

        async def token_handler(_request: httpx.Request) -> httpx.Response:
            nonlocal token_calls
            token_calls += 1
            await asyncio.sleep(0.02)
            return httpx.Response(200, json={"access_token": f"tok-{token_calls}", "expires_in": 300})

        s_oauth = build_auth_signer(
            ProviderAuthType.OAUTH2_CLIENT_CREDENTIALS,
            {"token_url": "http://10.0.0.2/oauth/token", "scope": "llm.invoke"},
            encrypt_provider_credentials({"client_id": "cid", "client_secret": "csec"}),
        )
        async with httpx.AsyncClient(transport=httpx.MockTransport(token_handler)) as token_client:
            results = await asyncio.gather(
                *(
                    s_oauth.sign("POST", "http://10.0.0.1/v1/chat/completions", {}, b"{}", client=token_client)
                    for _ in range(6)
                )
            )
        assert token_calls == 1
        assert all(h["Authorization"] == "Bearer tok-1" for h in results)

        # 6. hmac_ak_sk (canonical template + custom profile plugin)
        s_hmac = build_auth_signer(
            ProviderAuthType.HMAC_AK_SK,
            {"ak_header": "X-Corp-AK", "signature_header": "X-Corp-Sig"},
            encrypt_provider_credentials({"access_key": "AK001", "secret_key": "SK001"}),
        )
        h_hmac = await s_hmac.sign("POST", "http://10.0.0.1/v1/chat/completions?foo=1", {}, b'{"a":1}')
        assert h_hmac["X-Corp-AK"] == "AK001"
        assert len(h_hmac["X-Corp-Sig"]) == 64
        assert "X-Timestamp" in h_hmac and "X-Nonce" in h_hmac

        class _CustomCorpSigner:
            def __init__(self, _cfg, secrets):
                self._ak = secrets["access_key"]

            async def sign(self, method, url, headers, body, *, client=None, context=None):
                del method, url, body, client, context
                return {**headers, "X-Custom-Hmac": f"signed:{self._ak}"}

        register_hmac_signer("corp_v1", lambda cfg, sec: _CustomCorpSigner(cfg, sec))
        s_custom: AuthSigner = build_auth_signer(
            ProviderAuthType.HMAC_AK_SK,
            {"hmac_profile": "corp_v1"},
            encrypt_provider_credentials({"access_key": "AK999", "secret_key": "SK999"}),
        )
        h_custom = await s_custom.sign("POST", "http://10.0.0.1/v1/chat/completions", {}, b"{}")
        assert h_custom["X-Custom-Hmac"] == "signed:AK999"

    asyncio.run(scenario())


def test_client_pool_reuse_hot_invalidation_and_close_all() -> None:
    async def scenario() -> None:
        pool = ProviderClientPool()
        p1 = TransportProfile(provider_id=1, base_url="http://10.0.0.1:8000/v1", connect_timeout_seconds=5)
        c1 = pool.get_client(p1)
        c1_again = pool.get_client(p1)
        assert c1 is c1_again
        assert not c1.is_closed

        p1_updated = TransportProfile(provider_id=1, base_url="http://10.0.0.2:8000/v1", connect_timeout_seconds=10)
        c2 = pool.get_client(p1_updated)
        assert c2 is not c1
        await pool.drain_retired()
        assert c1.is_closed
        assert not c2.is_closed

        enc_old = encrypt_provider_credentials({"api_key": "old"})
        signer1 = pool.get_signer(1, ProviderAuthType.BEARER, {}, enc_old)
        signer1_same = pool.get_signer(1, ProviderAuthType.BEARER, {}, enc_old)
        assert signer1 is signer1_same

        pool.invalidate(1)
        await pool.drain_retired()
        assert c2.is_closed
        signer2 = pool.get_signer(1, ProviderAuthType.BEARER, {}, encrypt_provider_credentials({"api_key": "new"}))
        assert signer2 is not signer1

        c3 = pool.get_client(p1_updated)
        await pool.close_all()
        assert c3.is_closed

    asyncio.run(scenario())


class _StructuredAnswer(BaseModel):
    value: str


def test_structured_output_json_schema_and_tool_calling_modes(monkeypatch: pytest.MonkeyPatch) -> None:
    async def scenario() -> None:
        reset_resilience_state()
        seen_payloads: list[dict] = []

        def handler(request: httpx.Request) -> httpx.Response:
            body = json.loads(request.content.decode("utf-8"))
            seen_payloads.append(body)
            if "response_format" in body:
                return httpx.Response(
                    200,
                    json={
                        "id": "r-json",
                        "choices": [{"message": {"role": "assistant", "content": '{"value":"ping"}'}, "finish_reason": "stop"}],
                    },
                )
            return httpx.Response(
                200,
                json={
                    "id": "r-tool",
                    "choices": [
                        {
                            "message": {
                                "role": "assistant",
                                "content": None,
                                "tool_calls": [
                                    {
                                        "id": "call_1",
                                        "type": "function",
                                        "function": {"name": "_StructuredAnswer", "arguments": '{"value":"ping"}'},
                                    }
                                ],
                            },
                            "finish_reason": "tool_calls",
                        }
                    ],
                },
            )

        mock_client = httpx.AsyncClient(transport=httpx.MockTransport(handler))
        monkeypatch.setattr(get_provider_client_pool(), "get_client", lambda _profile: mock_client)

        vllm_provider = ProviderConnection(
            id=21, name="vllm", name_key="vllm", kind=ProviderKind.VLLM, base_url="http://10.0.0.21:8000/v1", auth_type="none", status=1, is_deleted=0
        )
        vllm_model = ModelCatalog(id=201, provider_id=21, external_id="Qwen3-32B", display_name="Qwen3", model_family=ModelFamily.QWEN, status=1, is_deleted=0)
        chat_vllm = build_chat_model(vllm_model, vllm_provider, endpoints=[resolve_single_endpoint(vllm_model, vllm_provider, endpoint_id=2001)])
        res_vllm = await chat_vllm.with_structured_output(_StructuredAnswer, include_raw=True).ainvoke([HumanMessage(content="test")])
        assert res_vllm["parsed"] == _StructuredAnswer(value="ping")
        assert seen_payloads[0]["response_format"]["type"] == "json_schema"

        mindie_provider = ProviderConnection(
            id=22, name="mindie", name_key="mindie", kind=ProviderKind.MINDIE, base_url="http://10.0.0.22:8000/v1", auth_type="none", status=1, is_deleted=0
        )
        mindie_model = ModelCatalog(
            id=202, provider_id=22, external_id="DeepSeek-R1", display_name="DS", model_family=ModelFamily.DEEPSEEK, status=1, is_deleted=0
        )
        chat_mindie = build_chat_model(mindie_model, mindie_provider, endpoints=[resolve_single_endpoint(mindie_model, mindie_provider, endpoint_id=2002)])
        res_mindie = await chat_mindie.with_structured_output(_StructuredAnswer, include_raw=True).ainvoke([HumanMessage(content="test")])
        assert res_mindie["parsed"] == _StructuredAnswer(value="ping")
        assert seen_payloads[1]["tool_choice"]["function"]["name"] == "_StructuredAnswer"

        await mock_client.aclose()

    asyncio.run(scenario())
