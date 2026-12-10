# -*- coding: utf-8 -*-
"""验证内网 6 种引擎方言矩阵、流式 <think> 跨 chunk 状态机、跨轮/轮内 reasoning 清洗与超窗指纹识别。"""

import asyncio
import json

import httpx
import pytest
from langchain_core.messages import AIMessage, HumanMessage, ToolMessage

from app.core.enums.model import ModelFamily, ModelThinkingMode, ProviderKind
from app.models.provider import ModelCatalog, ProviderConnection
from app.services.providers.client_pool import get_provider_client_pool
from app.services.providers.dialects import (
    InlineThinkStreamParser,
    ProviderContextOverflowError,
    ProviderStatusError,
    apply_reasoning_history_policy,
    build_thinking_payload,
    is_model_context_overflow,
    parse_completion_json,
    public_reasoning_text,
    resolve_dialect,
    split_inline_think_tags,
)
from app.services.providers.gateway import build_chat_model, resolve_single_endpoint
from app.services.providers.resilience import reset_resilience_state


def test_six_intranet_engine_dialects_and_family_overrides() -> None:
    vllm_qwen = resolve_dialect(ProviderKind.VLLM, ModelFamily.QWEN)
    assert vllm_qwen.thinking_param_style == "chat_template_kwargs"
    assert vllm_qwen.parse_inline_think_tags is True
    assert vllm_qwen.supports_stream_usage is True
    assert vllm_qwen.supports_parallel_tool_calls is True
    assert vllm_qwen.structured_output_mode == "json_schema"
    assert vllm_qwen.default_sampling == {"top_p": 0.95, "top_k": 20}

    sglang_ds = resolve_dialect(ProviderKind.SGLANG, ModelFamily.DEEPSEEK)
    assert sglang_ds.thinking_param_style == "chat_template_kwargs"
    assert sglang_ds.reasoning_history_policy == "keep_in_turn_strip_cross_turn"
    assert sglang_ds.default_sampling == {"top_p": 0.95}

    mindie = resolve_dialect(ProviderKind.MINDIE, ModelFamily.GENERAL)
    assert mindie.supports_stream_usage is False
    assert mindie.supports_parallel_tool_calls is False
    assert mindie.structured_output_mode == "tool_calling"

    tei = resolve_dialect(ProviderKind.TEI, ModelFamily.GENERAL)
    assert tei.thinking_param_style == "none"
    assert tei.parse_inline_think_tags is False
    assert tei.rerank_path == "/rerank"

    paddle = resolve_dialect(ProviderKind.PADDLEOCR, ModelFamily.PADDLEOCR)
    assert paddle.ocr_mode == "paddle_rest"
    assert paddle.ocr_path == "/ocr"

    compat_override = resolve_dialect(
        ProviderKind.OPENAI_COMPATIBLE,
        ModelFamily.MINIMAX,
        overrides={
            "thinking_param_style": "thinking_object",
            "rerank_path": "/v2/rerank",
            "default_sampling": {"top_p": 0.9, "min_p": 0.05},
        },
    )
    assert compat_override.thinking_param_style == "thinking_object"
    assert compat_override.rerank_path == "/v2/rerank"
    assert compat_override.default_sampling == {"top_p": 0.9, "min_p": 0.05}


@pytest.mark.parametrize(
    ("style", "mode", "expected"),
    [
        ("chat_template_kwargs", ModelThinkingMode.ENABLED, {"chat_template_kwargs": {"enable_thinking": True}}),
        ("chat_template_kwargs", ModelThinkingMode.DISABLED, {"chat_template_kwargs": {"enable_thinking": False}}),
        ("enable_thinking", ModelThinkingMode.ENABLED, {"enable_thinking": True}),
        ("thinking_object", ModelThinkingMode.DISABLED, {"thinking": {"type": "disabled"}}),
        ("reasoning_effort", ModelThinkingMode.ENABLED, {"reasoning_effort": "medium"}),
        ("reasoning_effort", ModelThinkingMode.DISABLED, {"reasoning_effort": "none"}),
        ("chat_template_kwargs", ModelThinkingMode.AUTO, {}),
        ("none", ModelThinkingMode.ENABLED, {}),
    ],
)
def test_build_thinking_payload_matrix(style: str, mode: ModelThinkingMode, expected: dict) -> None:
    profile = resolve_dialect(ProviderKind.VLLM, overrides={"thinking_param_style": style})
    assert build_thinking_payload(profile, mode) == expected


def test_inline_think_stream_parser_cross_chunk_boundaries() -> None:
    parser = InlineThinkStreamParser()
    chunks = ["前缀<th", "ink>思考第一段", "，继续</th", "ink>正式回答", "<thi", "nk>二段</think>", "尾声"]
    content_acc: list[str] = []
    reasoning_acc: list[str] = []
    for part in chunks:
        c, r = parser.feed(part)
        content_acc.append(c)
        reasoning_acc.append(r)
    fc, fr = parser.flush()
    content_acc.append(fc)
    reasoning_acc.append(fr)
    assert "".join(content_acc) == "前缀正式回答尾声"
    assert "".join(reasoning_acc) == "思考第一段，继续二段"

    clean, reasoning = split_inline_think_tags("<think>先分析</think>\n最终结论")
    assert clean == "最终结论"
    assert reasoning == "先分析"


def test_reasoning_history_policy_keeps_in_turn_and_strips_cross_turn() -> None:
    history = [
        {"role": "user", "content": "第一轮问题"},
        {"role": "assistant", "content": "第一轮回答", "reasoning_content": "第一轮旧思考"},
        {"role": "user", "content": "第二轮问题"},
        {"role": "assistant", "content": None, "reasoning_content": "第二轮轮内思考", "tool_calls": [{"id": "c1"}]},
        {"role": "tool", "tool_call_id": "c1", "content": "工具结果"},
    ]
    cleaned = apply_reasoning_history_policy(history, "keep_in_turn_strip_cross_turn")
    assert "reasoning_content" not in cleaned[1]
    assert cleaned[3]["reasoning_content"] == "第二轮轮内思考"

    stripped_all = apply_reasoning_history_policy(history, "strip_all")
    assert "reasoning_content" not in stripped_all[1]
    assert "reasoning_content" not in stripped_all[3]


@pytest.mark.parametrize(
    "status_code,body",
    [
        (400, {"error": {"code": "context_length_exceeded", "message": "This model's maximum context length is 32768 tokens."}}),
        (400, {"error": {"message": "decoder prompt is too long: 40000 > max_model_len 32768"}}),
        (400, {"error": {"message": "Input length exceeds max_input_len for MindIE engine"}}),
        (413, {"error": {"message": "Request input token count exceed limit"}}),
        (422, {"error": {"message": "SGLang maximum sequence length reached"}}),
    ],
)
def test_context_overflow_fingerprints_for_intranet_engines(status_code: int, body: dict) -> None:
    err = ProviderStatusError(status_code, body=body)
    assert is_model_context_overflow(err) is True


def test_parse_completion_json_supports_plain_and_sse_wrapped() -> None:
    plain = parse_completion_json('{"choices":[{"message":{"role":"assistant","content":"ok"}}]}')
    assert plain["choices"][0]["message"]["content"] == "ok"

    sse = parse_completion_json('data: {"choices":[{"message":{"role":"assistant","content":"hi"}}]}\ndata: [DONE]\n')
    assert sse["choices"][0]["message"]["content"] == "hi"


def test_gateway_chat_model_streams_inline_think_and_cleans_history(monkeypatch: pytest.MonkeyPatch) -> None:
    async def scenario() -> None:
        reset_resilience_state()
        captured_payloads: list[dict] = []

        def handler(request: httpx.Request) -> httpx.Response:
            captured_payloads.append(json.loads(request.content.decode("utf-8")))
            sse_lines = [
                'data: {"id":"cmpl-1","choices":[{"delta":{"content":"<th"}}]}\n\n',
                'data: {"id":"cmpl-1","choices":[{"delta":{"content":"ink>链式思考</th"}}]}\n\n',
                'data: {"id":"cmpl-1","choices":[{"delta":{"content":"ink>最终答复"},"finish_reason":"stop"}]}\n\n',
                'data: {"id":"cmpl-1","choices":[],"usage":{"prompt_tokens":120,"completion_tokens":30,"total_tokens":150,'
                '"prompt_tokens_details":{"cached_tokens":80},"completion_tokens_details":{"reasoning_tokens":12}}}\n\n',
                "data: [DONE]\n\n",
            ]
            return httpx.Response(200, headers={"Content-Type": "text/event-stream"}, content="".join(sse_lines).encode("utf-8"))

        mock_client = httpx.AsyncClient(transport=httpx.MockTransport(handler))
        monkeypatch.setattr(get_provider_client_pool(), "get_client", lambda _profile: mock_client)

        provider = ProviderConnection(
            id=11,
            name="vllm-local",
            name_key="vllm-local",
            kind=ProviderKind.VLLM,
            base_url="http://10.0.0.10:8000/v1",
            auth_type="none",
            status=1,
            is_deleted=0,
        )
        model = ModelCatalog(
            id=101,
            provider_id=11,
            external_id="Qwen3-32B",
            display_name="Qwen3 32B",
            model_family=ModelFamily.QWEN,
            status=1,
            is_deleted=0,
        )
        chat = build_chat_model(
            model,
            provider,
            endpoints=[resolve_single_endpoint(model, provider, endpoint_id=1001)],
            thinking_mode=ModelThinkingMode.ENABLED,
            session_id="sess-1",
        )

        messages = [
            HumanMessage(content="第一轮"),
            AIMessage(content="旧回复", additional_kwargs={"reasoning_content": "应被剥离"}),
            HumanMessage(content="第二轮"),
            AIMessage(
                content="",
                additional_kwargs={"reasoning_content": "轮内应保留"},
                tool_calls=[{"id": "tc1", "name": "lookup", "args": {"q": "x"}}],
            ),
            ToolMessage(content="工具输出", tool_call_id="tc1"),
        ]

        content_out = []
        reasoning_out = []
        last_usage = None
        async for chunk in chat.astream(messages):
            content_out.append(str(chunk.content))
            reasoning_out.append(public_reasoning_text(chunk))
            if chunk.usage_metadata:
                last_usage = chunk.usage_metadata

        await mock_client.aclose()

        assert "".join(content_out) == "最终答复"
        assert "".join(reasoning_out) == "链式思考"
        assert last_usage is not None
        assert last_usage["input_token_details"]["cache_read"] == 80
        assert last_usage["output_token_details"]["reasoning"] == 12

        sent = captured_payloads[0]
        assert sent["chat_template_kwargs"] == {"enable_thinking": True}
        assert sent["stream_options"] == {"include_usage": True}
        assert sent["user"] == "sess-1"
        assert "reasoning_content" not in sent["messages"][1]
        assert sent["messages"][3]["reasoning_content"] == "轮内应保留"

    asyncio.run(scenario())


def test_gateway_chat_model_raises_context_overflow_on_vllm_400(monkeypatch: pytest.MonkeyPatch) -> None:
    async def scenario() -> None:
        reset_resilience_state()

        def handler(_request: httpx.Request) -> httpx.Response:
            return httpx.Response(
                400,
                json={"error": {"message": "This model's maximum context length is 32768 tokens. However, you requested 40000 tokens."}},
            )

        mock_client = httpx.AsyncClient(transport=httpx.MockTransport(handler))
        monkeypatch.setattr(get_provider_client_pool(), "get_client", lambda _profile: mock_client)

        provider = ProviderConnection(
            id=12,
            name="vllm-overflow",
            name_key="vllm-overflow",
            kind=ProviderKind.VLLM,
            base_url="http://10.0.0.12:8000/v1",
            auth_type="none",
            status=1,
            is_deleted=0,
        )
        model = ModelCatalog(id=102, provider_id=12, external_id="Qwen3-32B", display_name="Qwen3", status=1, is_deleted=0)
        chat = build_chat_model(model, provider, endpoints=[resolve_single_endpoint(model, provider, endpoint_id=1002)])
        with pytest.raises(ProviderContextOverflowError):
            await chat.ainvoke([HumanMessage(content="too long")])
        await mock_client.aclose()

    asyncio.run(scenario())
