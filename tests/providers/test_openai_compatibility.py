# -*- coding: utf-8 -*-
"""验证 OpenAI Chat/Responses 官方 SDK 执行、Chunk 合并无污染、Multimodal ToolMessage、思考状态机与上下文清洗。"""

import asyncio
import json
import warnings

import httpx
import pytest
from pydantic_ai.direct import model_request, model_request_stream
from pydantic_ai.exceptions import ModelContextWindowExceededError, ModelHTTPError
from pydantic_ai.messages import (
    BinaryContent,
    ModelRequest,
    ModelResponse,
    PartDeltaEvent,
    PartStartEvent,
    TextPart,
    TextPartDelta,
    ThinkingPart,
    ToolCallPart,
    ToolReturnPart,
    UserPromptPart,
)
from pydantic_ai.models import ModelRequestParameters
from pydantic_ai.models.openai._reasoning import drop_sampling_params_for_reasoning
from pydantic_ai.tools import ToolDefinition

from app.core.enums.model import ModelCapability, ModelThinkingMode, ProviderKind
from app.models.provider import ModelCatalog, ProviderConnection
from app.services.harness.context import sanitize_messages_for_model
from app.services.providers.auth import build_auth_signer
from app.services.providers.client_pool import ProviderClientPool, TransportProfile, get_provider_client_pool
from app.services.providers.dialects import (
    DialectProfile,
    ProviderContextOverflowError,
    ProviderStatusError,
    ProviderTimeoutError,
    allows_sampling_params,
    build_thinking_payload,
    is_model_context_overflow,
    public_reasoning_text,
    resolve_dialect,
    strip_thinking_for_policy,
)
from app.services.providers.gateway import GatewayModel, ModelTarget, _build_target_profile, build_chat_model, embed_texts, reported_detailed_usage
from app.services.providers.resilience import reset_resilience_state
from tests.support.models import user_msg


def test_clean_dialect_profile_and_overrides() -> None:
    default_profile = resolve_dialect()
    assert default_profile.thinking_param_style == "auto"
    assert default_profile.parse_inline_think_tags is True
    assert default_profile.reasoning_history_policy == "keep_in_turn_strip_cross_turn"
    assert default_profile.supports_stream_usage is True
    assert default_profile.supports_parallel_tool_calls is True
    assert default_profile.structured_output_mode == "json_schema"
    assert default_profile.rerank_path == "/rerank"

    custom = resolve_dialect(
        {
            "thinking_param_style": "thinking_object",
            "rerank_path": "/v2/rerank",
            "structured_output_mode": "tool_calling",
            "supports_stream_usage": False,
        }
    )
    assert custom.thinking_param_style == "thinking_object"
    assert custom.rerank_path == "/v2/rerank"
    assert custom.structured_output_mode == "tool_calling"
    assert custom.supports_stream_usage is False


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
        ("auto", ModelThinkingMode.ENABLED, {}),
        ("none", ModelThinkingMode.ENABLED, {}),
    ],
)
def test_build_thinking_payload_matrix(style: str, mode: ModelThinkingMode, expected: dict) -> None:
    profile = resolve_dialect({"thinking_param_style": style})
    assert build_thinking_payload(profile, mode) == expected


def test_reasoning_history_policy_and_sanitize_messages_preserves_in_turn() -> None:
    messages = [
        ModelRequest(parts=[UserPromptPart(content="第一轮")]),
        ModelResponse(
            parts=[ThinkingPart(content="旧思考", signature="sig-old"), TextPart(content="旧回复")],
            provider_details={"thought_signature": "sig-old", "signature": "priv-old"},
        ),
        ModelRequest(parts=[UserPromptPart(content="第二轮")]),
        ModelResponse(
            parts=[
                ThinkingPart(content="轮内推理保留", signature="priv-cur"),
                ToolCallPart(tool_name="lookup", args={"q": "x"}, tool_call_id="tc1"),
            ],
            provider_details={"thought_signature": "sig-cur", "signature": "priv-cur"},
        ),
        ModelRequest(parts=[ToolReturnPart(tool_name="lookup", content="ok", tool_call_id="tc1")]),
    ]
    cleaned = strip_thinking_for_policy(messages, "keep_in_turn_strip_cross_turn")
    assert not any(isinstance(p, ThinkingPart) for p in cleaned[1].parts)
    assert [p.content for p in cleaned[3].parts if isinstance(p, ThinkingPart)] == ["轮内推理保留"]

    stripped_all = strip_thinking_for_policy(messages, "strip_all")
    assert not any(isinstance(p, ThinkingPart) for p in stripped_all[1].parts)
    assert not any(isinstance(p, ThinkingPart) for p in stripped_all[3].parts)

    # context.sanitize_messages_for_model 必须保留本轮 UserPromptPart 之后的 ThinkingPart 与 thought_signature，剥离前轮及私密 signature
    sanitized = sanitize_messages_for_model(messages)
    assert isinstance(sanitized[1], ModelResponse)
    assert isinstance(sanitized[3], ModelResponse)
    assert not any(isinstance(p, ThinkingPart) for p in sanitized[1].parts)
    assert "thought_signature" not in (sanitized[1].provider_details or {})
    assert "signature" not in (sanitized[1].provider_details or {})
    in_turn_thinking = [p for p in sanitized[3].parts if isinstance(p, ThinkingPart)]
    assert len(in_turn_thinking) == 1
    assert in_turn_thinking[0].content == "轮内推理保留"
    assert in_turn_thinking[0].signature is None
    assert (sanitized[3].provider_details or {}).get("thought_signature") == "sig-cur"
    assert "signature" not in (sanitized[3].provider_details or {})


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
def test_context_overflow_fingerprints(status_code: int, body: dict) -> None:
    err = ProviderStatusError(status_code, body=body)
    assert is_model_context_overflow(err) is True


@pytest.mark.anyio
async def test_openai_chat_streams_clean_chunks_and_multimodal_tool_message(monkeypatch: pytest.MonkeyPatch) -> None:
    """验证 Chunk 合并无 model_name 拼接/usage 翻倍、Chat 默认不发 prompt_cache_key，且 ToolMessage 多模态无损透传。"""

    reset_resilience_state()
    captured_payloads: list[dict] = []
    captured_headers: list[dict[str, str]] = []

    def handler(request: httpx.Request) -> httpx.Response:
        captured_payloads.append(json.loads(request.content.decode("utf-8")))
        captured_headers.append({k.lower(): v for k, v in request.headers.items()})
        sse_lines = [
            'data: {"id":"cmpl-1","choices":[{"delta":{"content":"<th"}}]}\n\n',
            'data: {"id":"cmpl-1","choices":[{"delta":{"content":"ink>链式思考</th"}}]}\n\n',
            'data: {"id":"cmpl-1","choices":[{"delta":{"content":"ink>最终"},"finish_reason":null}]}\n\n',
            'data: {"id":"cmpl-1","choices":[{"delta":{"content":"答复"},"finish_reason":"stop"}]}\n\n',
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
        kind=ProviderKind.OPENAI_CHAT,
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
        dialect_config={"thinking_param_style": "chat_template_kwargs"},
        status=1,
        is_deleted=0,
    )
    chat = build_chat_model(
        model,
        provider,
        thinking_mode=ModelThinkingMode.ENABLED,
        session_id="sess-1",
    )

    messages = [
        user_msg("第一轮"),
        ModelResponse(parts=[ThinkingPart(content="应被剥离"), TextPart(content="旧回复")]),
        user_msg("第二轮"),
        ModelResponse(
            parts=[
                ThinkingPart(content="轮内应保留"),
                ToolCallPart(tool_name="screenshot", args={"q": "x"}, tool_call_id="tc1"),
            ]
        ),
        ModelRequest(
            parts=[
                ToolReturnPart(
                    tool_name="screenshot",
                    content=[
                        "截图如下",
                        BinaryContent(data=b"AAA", media_type="image/png"),
                        BinaryContent(data=b"%PDF-1.7", media_type="application/pdf"),
                    ],
                    tool_call_id="tc1",
                )
            ]
        ),
    ]

    async with model_request_stream(chat, messages) as stream:
        _events = [event async for event in stream]
        merged = stream.get()

    # 显式开启 send_prompt_cache_key=True 的模型才在 Chat Completions 请求体注入 prompt_cache_key
    cache_model = ModelCatalog(
        id=1010,
        provider_id=11,
        external_id="gpt-4o",
        display_name="GPT-4o",
        dialect_config={"send_prompt_cache_key": True},
        status=1,
        is_deleted=0,
    )
    chat_with_key = build_chat_model(cache_model, provider, session_id="sess-cache")
    async with model_request_stream(chat_with_key, [user_msg("hi")]) as stream2:
        _ = [event async for event in stream2]

    await mock_client.aclose()

    assert merged.text == "最终答复"
    assert public_reasoning_text(merged) == "链式思考"
    assert merged.model_name == "Qwen3-32B"
    details = reported_detailed_usage(merged)
    assert details["served_model_id"] == 101
    assert details["served_provider_id"] == 11
    assert details["model_name"] == "Qwen3-32B"
    assert details["input_tokens"] == 120
    assert details["output_tokens"] == 30
    assert details["cached_input_tokens"] == 80
    assert details["reasoning_tokens"] == 12

    sent = captured_payloads[0]
    assert sent["chat_template_kwargs"] == {"enable_thinking": True}
    assert sent["stream_options"] == {"include_usage": True}
    assert sent["user"] == "sess-1"
    assert "prompt_cache_key" not in sent
    assert captured_headers[0]["x-session-id"] == "sess-1"
    assert captured_payloads[1]["prompt_cache_key"] == "sess-cache"
    assert "reasoning_content" not in sent["messages"][1]
    assert sent["messages"][3]["reasoning_content"] == "轮内应保留"
    # 原生 OpenAIChatModel 按 Chat Completions 规范将 ToolReturn 中的图片通过后续 user image_url 消息透传
    tool_msg = sent["messages"][4]
    assert tool_msg["role"] == "tool"
    assert "截图如下" in str(tool_msg["content"])
    followup_user = sent["messages"][5]
    assert followup_user["role"] == "user"
    assert any(part.get("type") == "text" and "PDF" in part["text"] for part in followup_user["content"])
    assert all(part.get("type") != "file" for part in followup_user["content"])
    assert any(
        isinstance(part, dict) and part.get("type") == "image_url" and part["image_url"]["url"] == "data:image/png;base64,QUFB"
        for part in followup_user["content"]
    )


@pytest.mark.anyio
async def test_openai_responses_protocol_streaming_and_tool_calls(monkeypatch: pytest.MonkeyPatch) -> None:
    """验证 ProviderKind.OPENAI_RESPONSES 对 /responses 的流式文本、推理摘要、工具调用与非流式调用解析。"""

    reset_resilience_state()
    seen_paths: list[str] = []
    seen_bodies: list[dict] = []

    def handler(request: httpx.Request) -> httpx.Response:
        seen_paths.append(request.url.path)
        body = json.loads(request.content.decode("utf-8"))
        seen_bodies.append(body)
        if body.get("stream"):
            sse = "\n".join(
                [
                    "event: response.reasoning_summary_text.delta",
                    'data: {"type":"response.reasoning_summary_text.delta","delta":"先检查步骤"}',
                    "",
                    "event: response.output_text.delta",
                    'data: {"type":"response.output_text.delta","delta":"已完成"}',
                    "",
                    "event: response.completed",
                    (
                        'data: {"type":"response.completed","response":{"id":"resp_1","status":"completed",'
                        '"output":[],"usage":{"input_tokens":40,"output_tokens":12,"total_tokens":52,'
                        '"input_tokens_details":{"cached_tokens":10},"output_tokens_details":{"reasoning_tokens":5}}}}'
                    ),
                    "",
                ]
            )
            return httpx.Response(200, headers={"Content-Type": "text/event-stream"}, content=(sse + "\n").encode("utf-8"))
        return httpx.Response(
            200,
            json={
                "id": "resp_2",
                "status": "completed",
                "output": [
                    {
                        "type": "function_call",
                        "id": "fc_1",
                        "call_id": "call_r1",
                        "name": "lookup_weather",
                        "arguments": '{"city":"Shanghai"}',
                    }
                ],
                "usage": {"input_tokens": 18, "output_tokens": 9, "total_tokens": 27},
            },
        )

    mock_client = httpx.AsyncClient(transport=httpx.MockTransport(handler))
    monkeypatch.setattr(get_provider_client_pool(), "get_client", lambda _profile: mock_client)

    provider = ProviderConnection(
        id=18,
        name="openai-resp",
        name_key="openai-resp",
        kind=ProviderKind.OPENAI_RESPONSES,
        base_url="https://api.openai.com/v1",
        auth_type="none",
        status=1,
        is_deleted=0,
    )
    model = ModelCatalog(id=108, provider_id=18, external_id="gpt-5", display_name="GPT-5", status=1, is_deleted=0)
    chat = build_chat_model(model, provider, session_id="resp-sess")

    async with model_request_stream(chat, [user_msg("测试 Responses")]) as stream:
        _ = [event async for event in stream]
        merged = stream.get()
    assert merged.text == "已完成"
    assert public_reasoning_text(merged) == "先检查步骤"
    details = reported_detailed_usage(merged)
    assert details["input_tokens"] == 40
    assert details["output_tokens"] == 12
    assert details["cached_input_tokens"] == 10
    assert details["reasoning_tokens"] == 5

    tool_msg = await model_request(
        chat,
        [user_msg("上海天气")],
        model_request_parameters=ModelRequestParameters(function_tools=[ToolDefinition(name="lookup_weather", parameters_json_schema={"type": "object"})]),
    )
    assert len(tool_msg.tool_calls) == 1
    tc = tool_msg.tool_calls[0]
    assert tc.tool_name == "lookup_weather"
    assert tc.args_as_dict() == {"city": "Shanghai"}
    assert tc.tool_call_id == "call_r1"
    assert all(p == "/v1/responses" for p in seen_paths)
    assert seen_bodies[0]["prompt_cache_key"] == "resp-sess"

    await mock_client.aclose()


@pytest.mark.anyio
async def test_gateway_chat_model_maps_400_and_midstream_error_packets(monkeypatch: pytest.MonkeyPatch) -> None:
    reset_resilience_state()
    call_no = 0

    def handler(_request: httpx.Request) -> httpx.Response:
        nonlocal call_no
        call_no += 1
        if call_no == 1:
            return httpx.Response(
                400,
                json={"error": {"message": "This model's maximum context length is 32768 tokens. However, you requested 40000 tokens."}},
            )
        sse = 'data: {"error":{"code":"server_error","message":"upstream internal fault"}}\n\n'
        return httpx.Response(200, headers={"Content-Type": "text/event-stream"}, content=sse.encode("utf-8"))

    mock_client = httpx.AsyncClient(transport=httpx.MockTransport(handler))
    monkeypatch.setattr(get_provider_client_pool(), "get_client", lambda _profile: mock_client)

    provider = ProviderConnection(
        id=12,
        name="vllm-overflow",
        name_key="vllm-overflow",
        kind=ProviderKind.OPENAI_CHAT,
        base_url="http://10.0.0.12:8000/v1",
        auth_type="none",
        status=1,
        is_deleted=0,
    )
    model = ModelCatalog(id=102, provider_id=12, external_id="Qwen3-32B", display_name="Qwen3", status=1, is_deleted=0)
    chat = build_chat_model(model, provider)
    with pytest.raises((ProviderContextOverflowError, ModelContextWindowExceededError)):
        await model_request(chat, [user_msg("too long")])

    with pytest.raises((ProviderStatusError, ModelHTTPError)):
        async with model_request_stream(chat, [user_msg("mid-stream error")]) as stream:
            async for _ in stream:
                pass

    await mock_client.aclose()


@pytest.mark.anyio
async def test_stream_idle_timeout_uses_phase_stream_idle(monkeypatch: pytest.MonkeyPatch) -> None:
    """验证原生 asyncio.timeout + reschedule 在首包后分片停顿超时时精确映射 phase='stream_idle'。"""

    reset_resilience_state()

    class _SlowSecondChunkStream(httpx.AsyncByteStream):
        async def __aiter__(self):
            yield b'data: {"id":"s1","choices":[{"delta":{"content":"first"}}]}\n\n'
            await asyncio.sleep(0.25)
            yield b"data: [DONE]\n\n"

    def handler(_request: httpx.Request) -> httpx.Response:
        return httpx.Response(200, headers={"Content-Type": "text/event-stream"}, stream=_SlowSecondChunkStream())

    mock_client = httpx.AsyncClient(transport=httpx.MockTransport(handler))
    monkeypatch.setattr(get_provider_client_pool(), "get_client", lambda _profile: mock_client)

    chat = build_chat_model(
        targets=[
            ModelTarget(
                model_id=190,
                provider_id=19,
                provider_kind=ProviderKind.OPENAI_CHAT,
                base_url="http://10.0.0.19:8000/v1",
                external_id="Qwen3-32B",
                auth_type="none",
                first_token_timeout_seconds=2,
                stream_idle_timeout_seconds=0.05,  # type: ignore[arg-type]
            )
        ]
    )
    seen: list[str] = []
    with pytest.raises(ProviderTimeoutError) as exc_info:
        async with model_request_stream(chat, [user_msg("idle")]) as stream:
            async for event in stream:
                if isinstance(event, PartStartEvent) and isinstance(event.part, TextPart) and event.part.content:
                    seen.append(event.part.content)
                elif isinstance(event, PartDeltaEvent) and isinstance(event.delta, TextPartDelta) and event.delta.content_delta:
                    seen.append(event.delta.content_delta)
    assert seen == ["first"]
    assert exc_info.value.phase == "stream_idle"
    await mock_client.aclose()


@pytest.mark.anyio
async def test_gateway_delegates_native_openai_initial_in_think_and_no_stream_usage(monkeypatch: pytest.MonkeyPatch) -> None:
    """验证原生 OpenAIChatModel 委托支持 initial_in_think 预填思考流与 supports_stream_usage=False 省略 stream_options。"""

    reset_resilience_state()
    captured_bodies: list[dict] = []

    def handler(request: httpx.Request) -> httpx.Response:
        captured_bodies.append(json.loads(request.content.decode("utf-8")))
        sse = (
            'data: {"id":"c-think","choices":[{"delta":{"content":"预填思考片段"}}]}\n\n'
            'data: {"id":"c-think","choices":[{"delta":{"content":"</think>正文回答"},"finish_reason":"stop"}]}\n\n'
            "data: [DONE]\n\n"
        )
        return httpx.Response(200, headers={"Content-Type": "text/event-stream"}, content=sse.encode("utf-8"))

    mock_client = httpx.AsyncClient(transport=httpx.MockTransport(handler))
    monkeypatch.setattr(get_provider_client_pool(), "get_client", lambda _profile: mock_client)

    provider = ProviderConnection(
        id=21,
        name="vllm-prefill",
        name_key="vllm-prefill",
        kind=ProviderKind.OPENAI_CHAT,
        base_url="http://10.0.0.21:8000/v1",
        auth_type="none",
        status=1,
        is_deleted=0,
    )
    model = ModelCatalog(
        id=201,
        provider_id=21,
        external_id="DeepSeek-R1",
        display_name="DeepSeek R1",
        dialect_config={"initial_in_think": True, "supports_stream_usage": False},
        status=1,
        is_deleted=0,
    )
    chat = build_chat_model(model, provider)
    async with model_request_stream(chat, [user_msg("思考测试")]) as stream:
        _ = [ev async for ev in stream]
        resp = stream.get()
    await mock_client.aclose()

    assert resp.text == "正文回答"
    assert public_reasoning_text(resp) == "预填思考片段"
    assert "stream_options" not in captured_bodies[0]


@pytest.mark.anyio
async def test_prefill_think_split_open_tag_non_str_and_existing_reasoning_content(monkeypatch: pytest.MonkeyPatch) -> None:
    """[Audit P0 #2] 验证 _PrefillThinkStreamedResponse/validate_completion：
    1) 拆分的 open_tag 分片 ('<', 'th', 'ink>') 不重复前置 <think>；
    2) delta.content 为 null/非 str 时安全无异常；
    3) 已有专用 reasoning_content 字段时不额外前置 <think>。
    """

    reset_resilience_state()
    call_no = 0

    def handler(request: httpx.Request) -> httpx.Response:
        nonlocal call_no
        call_no += 1
        body = json.loads(request.content.decode("utf-8"))
        if body.get("stream"):
            if call_no == 1:
                # 拆分 open_tag + null delta content
                sse = (
                    'data: {"id":"c1","choices":[{"delta":{"content":null}}]}\n\n'
                    'data: {"id":"c1","choices":[{"delta":{"content":"<"}}]}\n\n'
                    'data: {"id":"c1","choices":[{"delta":{"content":"th"}}]}\n\n'
                    'data: {"id":"c1","choices":[{"delta":{"content":"ink>链式推理"}}]}\n\n'
                    'data: {"id":"c1","choices":[{"delta":{"content":"</think>正文答案"},"finish_reason":"stop"}]}\n\n'
                    "data: [DONE]\n\n"
                )
                return httpx.Response(200, headers={"Content-Type": "text/event-stream"}, content=sse.encode("utf-8"))
            # 流式携带专用 reasoning_content 时不得前置 <think> 污染正文
            sse = (
                'data: {"id":"c2","choices":[{"delta":{"reasoning_content":"原生思考"}}]}\n\n'
                'data: {"id":"c2","choices":[{"delta":{"content":"纯正文"},"finish_reason":"stop"}]}\n\n'
                "data: [DONE]\n\n"
            )
            return httpx.Response(200, headers={"Content-Type": "text/event-stream"}, content=sse.encode("utf-8"))
        # 非流式携带专用 reasoning_content 时，validate_completion 不前置 <think>
        return httpx.Response(
            200,
            json={
                "id": "c3",
                "object": "chat.completion",
                "created": 0,
                "model": "DeepSeek-R1",
                "choices": [
                    {
                        "index": 0,
                        "message": {
                            "role": "assistant",
                            "reasoning_content": "非流式推理",
                            "content": "非流式结论",
                        },
                        "finish_reason": "stop",
                    }
                ],
                "usage": {"prompt_tokens": 5, "completion_tokens": 5, "total_tokens": 10},
            },
        )

    mock_client = httpx.AsyncClient(transport=httpx.MockTransport(handler))
    monkeypatch.setattr(get_provider_client_pool(), "get_client", lambda _profile: mock_client)

    provider = ProviderConnection(
        id=23,
        name="vllm-p0",
        name_key="vllm-p0",
        kind=ProviderKind.OPENAI_CHAT,
        base_url="http://10.0.0.23:8000/v1",
        auth_type="none",
        status=1,
        is_deleted=0,
    )
    model = ModelCatalog(
        id=203,
        provider_id=23,
        external_id="DeepSeek-R1",
        display_name="DeepSeek R1",
        dialect_config={"initial_in_think": True},
        status=1,
        is_deleted=0,
    )
    chat = build_chat_model(model, provider)

    async with model_request_stream(chat, [user_msg("split-open-tag")]) as s1:
        _ = [ev async for ev in s1]
        r1 = s1.get()
    assert r1.text == "正文答案"
    assert public_reasoning_text(r1) == "链式推理"

    async with model_request_stream(chat, [user_msg("dedicated-reasoning-stream")]) as s2:
        _ = [ev async for ev in s2]
        r2 = s2.get()
    assert r2.text == "纯正文"
    assert public_reasoning_text(r2) == "原生思考"

    r3 = await model_request(chat, [user_msg("dedicated-reasoning-nonstream")])
    assert r3.text == "非流式结论"
    assert public_reasoning_text(r3) == "非流式推理"

    await mock_client.aclose()


@pytest.mark.anyio
async def test_fallback_uses_each_target_own_openai_model_profile(monkeypatch: pytest.MonkeyPatch) -> None:
    """[Audit P1] 验证主模型失败切换备选目标时，每个候选目标独立使用自身的 OpenAIModelProfile 与 dialect 配置。"""

    reset_resilience_state()
    sent_by_host: dict[str, dict] = {}

    def handler(request: httpx.Request) -> httpx.Response:
        body = json.loads(request.content.decode("utf-8"))
        sent_by_host[str(request.url.host)] = body
        if request.url.host == "10.0.2.1":
            return httpx.Response(503, json={"error": {"message": "primary overloaded"}})
        sse = (
            'data: {"id":"fb","choices":[{"delta":{"content":"来自备选"},"finish_reason":"stop"}]}\n\n'
            'data: {"id":"fb","choices":[],"usage":{"prompt_tokens":10,"completion_tokens":4,"total_tokens":14}}\n\n'
            "data: [DONE]\n\n"
        )
        return httpx.Response(200, headers={"Content-Type": "text/event-stream"}, content=sse.encode("utf-8"))

    mock_client = httpx.AsyncClient(transport=httpx.MockTransport(handler))
    monkeypatch.setattr(get_provider_client_pool(), "get_client", lambda _profile: mock_client)

    t1 = ModelTarget(
        model_id=601,
        provider_id=61,
        provider_kind=ProviderKind.OPENAI_CHAT,
        base_url="http://10.0.2.1/v1",
        external_id="m-primary",
        auth_type="none",
        dialect=resolve_dialect({"supports_stream_usage": False, "thinking_param_style": "none"}),
    )
    t2 = ModelTarget(
        model_id=602,
        provider_id=62,
        provider_kind=ProviderKind.OPENAI_CHAT,
        base_url="http://10.0.2.2/v1",
        external_id="m-secondary",
        auth_type="none",
        dialect=resolve_dialect({"supports_stream_usage": True, "thinking_param_style": "chat_template_kwargs"}),
    )
    chat = build_chat_model(targets=[t1, t2], thinking_mode=ModelThinkingMode.ENABLED)
    async with model_request_stream(chat, [user_msg("fallback-profile")]) as stream:
        _ = [ev async for ev in stream]
        resp = stream.get()
    await mock_client.aclose()

    assert resp.text == "来自备选"
    assert "stream_options" not in sent_by_host["10.0.2.1"]
    assert sent_by_host["10.0.2.2"]["stream_options"] == {"include_usage": True}
    assert sent_by_host["10.0.2.2"]["chat_template_kwargs"] == {"enable_thinking": True}


@pytest.mark.anyio
async def test_embed_texts_uses_native_openai_embedding_model_and_records_breaker(monkeypatch: pytest.MonkeyPatch) -> None:
    """验证 embed_texts 基于原生 pydantic_ai.embeddings.OpenAIEmbeddingModel 批处理与熔断记账。"""
    from app.services.providers.resilience import get_resilience_registry

    reset_resilience_state()
    call_no = 0

    def handler(request: httpx.Request) -> httpx.Response:
        nonlocal call_no
        call_no += 1
        assert request.url.path == "/v1/embeddings"
        if call_no == 2:
            return httpx.Response(503, json={"error": {"message": "embed overloaded"}})
        body = json.loads(request.content.decode("utf-8"))
        inputs = body["input"]
        return httpx.Response(
            200,
            json={
                "object": "list",
                "model": body["model"],
                "data": [{"object": "embedding", "index": idx, "embedding": [0.1, 0.2, 0.3]} for idx in range(len(inputs))],
                "usage": {"prompt_tokens": 8, "total_tokens": 8},
            },
        )

    mock_client = httpx.AsyncClient(transport=httpx.MockTransport(handler))
    monkeypatch.setattr(get_provider_client_pool(), "get_client", lambda _profile: mock_client)

    target = ModelTarget(
        model_id=701,
        provider_id=71,
        provider_kind=ProviderKind.OPENAI_CHAT,
        base_url="http://10.0.7.1/v1",
        external_id="bge-m3",
        auth_type="none",
        model_kind="embedding",
    )
    res = await embed_texts(target, ["hello", "world"])
    assert res.dimensions == 3
    assert len(res.embeddings) == 2
    assert res.input_tokens == 8

    with pytest.raises(ModelHTTPError) as exc_info:
        await embed_texts(target, ["fail-trip"])
    assert exc_info.value.status_code == 503
    assert get_resilience_registry().is_cooling(701) is True
    await mock_client.aclose()


def test_auto_inferred_thinking_payload_and_effort_support() -> None:
    """验证默认 auto 方言在推理模型下按协议/模型族自动推断关闭与强度参数，且非推理模型与 auto 档位不注入字段。"""
    from app.services.providers.dialects import infer_thinking_param_style, supports_reasoning_effort

    auto_profile = resolve_dialect()

    # 1) DeepSeek openai_chat 推理模型：支持 disabled 与 low/medium/high，auto 不注入
    ds_chat = {"provider_kind": ProviderKind.OPENAI_CHAT, "external_id": "deepseek-flash", "has_reasoning": True}
    assert infer_thinking_param_style(auto_profile, **ds_chat) == "deepseek"
    assert supports_reasoning_effort(auto_profile, **ds_chat) is True
    assert build_thinking_payload(auto_profile, ModelThinkingMode.AUTO, **ds_chat) == {}
    assert build_thinking_payload(auto_profile, ModelThinkingMode.DISABLED, **ds_chat) == {"thinking": {"type": "disabled"}}
    assert build_thinking_payload(auto_profile, ModelThinkingMode.LOW, **ds_chat) == {
        "thinking": {"type": "enabled"},
        "reasoning_effort": "low",
    }
    assert build_thinking_payload(auto_profile, ModelThinkingMode.HIGH, **ds_chat) == {
        "thinking": {"type": "enabled"},
        "reasoning_effort": "high",
    }

    # 2) Qwen3 / vLLM openai_chat 推理模型：自动走 chat_template_kwargs 二值开关
    qwen_chat = {"provider_kind": ProviderKind.OPENAI_CHAT, "external_id": "Qwen3_5", "has_reasoning": True}
    assert infer_thinking_param_style(auto_profile, **qwen_chat) == "chat_template_kwargs"
    assert supports_reasoning_effort(auto_profile, **qwen_chat) is False
    assert build_thinking_payload(auto_profile, ModelThinkingMode.DISABLED, **qwen_chat) == {"chat_template_kwargs": {"enable_thinking": False}}
    assert build_thinking_payload(auto_profile, ModelThinkingMode.HIGH, **qwen_chat) == {"chat_template_kwargs": {"enable_thinking": True}}

    # 3) OpenAI Responses 推理模型：原生 reasoning_effort
    resp_ds = {
        "provider_kind": ProviderKind.OPENAI_RESPONSES,
        "external_id": "workbuddy-ai/deepseek-v4.1-flash",
        "has_reasoning": True,
    }
    assert infer_thinking_param_style(auto_profile, **resp_ds) == "reasoning_effort"
    assert supports_reasoning_effort(auto_profile, **resp_ds) is True
    assert build_thinking_payload(auto_profile, ModelThinkingMode.DISABLED, **resp_ds) == {"reasoning_effort": "none"}
    assert build_thinking_payload(auto_profile, ModelThinkingMode.MEDIUM, **resp_ds) == {"reasoning_effort": "medium"}

    # 4) 非推理模型：无论传什么思考档位都绝不注入思考字段
    assert supports_reasoning_effort(auto_profile, provider_kind=ProviderKind.OPENAI_CHAT, external_id="gpt-4o", has_reasoning=False) is False
    assert (
        build_thinking_payload(
            auto_profile, ModelThinkingMode.DISABLED, provider_kind=ProviderKind.OPENAI_CHAT, external_id="deepseek-flash", has_reasoning=False
        )
        == {}
    )
    assert (
        build_thinking_payload(auto_profile, ModelThinkingMode.HIGH, provider_kind=ProviderKind.OPENAI_RESPONSES, external_id="gpt-5", has_reasoning=False)
        == {}
    )


def test_openai_o_series_clamps_disabled_to_low_vs_gpt5_and_responses_none() -> None:
    """验证 o1/o3/o4（含 Responses 与带前缀模型 ID）在 DISABLED 时钳位为 low，而 gpt-5 / Responses deepseek 保持 none。"""
    from app.services.providers.dialects import infer_thinking_param_style, supports_reasoning_effort

    auto_profile = resolve_dialect()

    for kind in (ProviderKind.OPENAI_CHAT, ProviderKind.OPENAI_RESPONSES):
        for ext_id in ("o1", "o3-mini", "openai/o4-mini"):
            kw = {"provider_kind": kind, "external_id": ext_id, "has_reasoning": True}
            assert infer_thinking_param_style(auto_profile, **kw) == "openai_o_series"
            assert supports_reasoning_effort(auto_profile, **kw) is True
            assert build_thinking_payload(auto_profile, ModelThinkingMode.DISABLED, **kw) == {"reasoning_effort": "low"}
            assert build_thinking_payload(auto_profile, ModelThinkingMode.ENABLED, **kw) == {"reasoning_effort": "medium"}
            assert build_thinking_payload(auto_profile, ModelThinkingMode.HIGH, **kw) == {"reasoning_effort": "high"}

    gpt5_kw = {"provider_kind": ProviderKind.OPENAI_CHAT, "external_id": "gpt-5", "has_reasoning": True}
    assert infer_thinking_param_style(auto_profile, **gpt5_kw) == "reasoning_effort"
    assert build_thinking_payload(auto_profile, ModelThinkingMode.DISABLED, **gpt5_kw) == {"reasoning_effort": "none"}

    resp_ds_kw = {"provider_kind": ProviderKind.OPENAI_RESPONSES, "external_id": "deepseek-reasoner", "has_reasoning": True}
    assert infer_thinking_param_style(auto_profile, **resp_ds_kw) == "reasoning_effort"
    assert build_thinking_payload(auto_profile, ModelThinkingMode.DISABLED, **resp_ds_kw) == {"reasoning_effort": "none"}


def test_auto_thinking_unknown_family_does_not_inject_chat_template_kwargs() -> None:
    """验证未知商业兼容模型在 auto 下返回空负载，仅已知开源家族（如 Qwen / GLM）注入 chat_template_kwargs。"""
    from app.services.providers.dialects import infer_thinking_param_style

    auto_profile = resolve_dialect()

    for unknown_id in ("claude-sonnet-4", "gemini-2.5-pro", "mistral-large-latest"):
        kw = {"provider_kind": ProviderKind.OPENAI_CHAT, "external_id": unknown_id, "has_reasoning": True}
        assert infer_thinking_param_style(auto_profile, **kw) == "none"
        assert build_thinking_payload(auto_profile, ModelThinkingMode.ENABLED, **kw) == {}
        assert build_thinking_payload(auto_profile, ModelThinkingMode.DISABLED, **kw) == {}

    for known_id in ("Qwen/Qwen3-32B", "glm-4.5"):
        kw = {"provider_kind": ProviderKind.OPENAI_CHAT, "external_id": known_id, "has_reasoning": True}
        assert infer_thinking_param_style(auto_profile, **kw) == "chat_template_kwargs"
        assert build_thinking_payload(auto_profile, ModelThinkingMode.ENABLED, **kw) == {"chat_template_kwargs": {"enable_thinking": True}}
        assert build_thinking_payload(auto_profile, ModelThinkingMode.DISABLED, **kw) == {"chat_template_kwargs": {"enable_thinking": False}}


def test_build_target_profile_capability_honest_structured_output_fallback() -> None:
    """验证 _build_target_profile 按真实能力降级结构化输出模式，并正确设置推理与 max_completion_tokens 标记。"""
    from app.services.providers.gateway import _build_target_profile

    base_kwargs = dict(
        model_id=901,
        provider_id=91,
        provider_kind=ProviderKind.OPENAI_CHAT,
        base_url="http://10.0.9.1/v1",
        external_id="openai/o3-mini",
        auth_type="none",
        has_reasoning=True,
    )

    # 1) 缺 STRUCTURED_OUTPUT 但有 TOOLS -> 降级为 tool
    tool_only = _build_target_profile(ModelTarget(**base_kwargs, capabilities=frozenset({ModelCapability.TOOLS.value, ModelCapability.REASONING.value})))
    assert tool_only["supports_tools"] is True
    assert tool_only["supports_json_schema_output"] is False
    assert tool_only["default_structured_output_mode"] == "tool"
    assert tool_only["openai_supports_reasoning"] is True
    assert tool_only["openai_chat_supports_max_completion_tokens"] is True

    # 2) 既缺 STRUCTURED_OUTPUT 又缺 TOOLS -> 降级为 prompted
    prompted_only = _build_target_profile(ModelTarget(**base_kwargs, capabilities=frozenset({ModelCapability.REASONING.value})))
    assert prompted_only["supports_tools"] is False
    assert prompted_only["supports_json_schema_output"] is False
    assert prompted_only["default_structured_output_mode"] == "prompted"

    # 3) 显式方言 prompted 优先于能力
    explicit_prompted = _build_target_profile(
        ModelTarget(
            **base_kwargs,
            dialect=resolve_dialect({"structured_output_mode": "prompted"}),
            capabilities=frozenset({ModelCapability.STRUCTURED_OUTPUT.value, ModelCapability.TOOLS.value}),
        )
    )
    assert explicit_prompted["default_structured_output_mode"] == "prompted"
    assert explicit_prompted["supports_json_schema_output"] is False

    # 4) capabilities=None 保持传统默认不限制
    legacy_default = _build_target_profile(ModelTarget(**{**base_kwargs, "external_id": "gpt-4o", "has_reasoning": False}))
    assert legacy_default["supports_tools"] is True
    assert legacy_default["supports_json_schema_output"] is True
    assert legacy_default["default_structured_output_mode"] == "native"
    assert legacy_default["openai_supports_reasoning"] is False
    assert legacy_default["openai_chat_supports_max_completion_tokens"] is False


def _make_sampling_target(*, external_id: str, has_reasoning: bool, style: str = "auto") -> ModelTarget:
    return ModelTarget(
        model_id=1,
        provider_id=1,
        provider_kind=ProviderKind.OPENAI_CHAT,
        base_url="http://127.0.0.1:9999/v1",
        external_id=external_id,
        auth_type="api_key",
        dialect=DialectProfile(thinking_param_style=style),
        has_reasoning=has_reasoning,
        context_window=262144,
    )


def test_allows_sampling_params_respects_reasoning_capability_and_mode() -> None:
    d = DialectProfile()
    # 非推理模型始终允许采样参数
    assert allows_sampling_params(d, ModelThinkingMode.AUTO, external_id="gpt-4o", has_reasoning=False) is True
    assert allows_sampling_params(d, ModelThinkingMode.HIGH, external_id="gpt-4o", has_reasoning=False) is True

    # 推理模型在开启/自动思考模式下禁止下发 temperature
    for mode in (ModelThinkingMode.AUTO, ModelThinkingMode.ENABLED, ModelThinkingMode.LOW, ModelThinkingMode.MEDIUM, ModelThinkingMode.HIGH):
        assert allows_sampling_params(d, mode, external_id="qwen4-35b-a3b-fp8", has_reasoning=True) is False

    # 非 o 系列推理模型在显式关闭思考时允许采样参数；o 系列即使 DISABLED 也保持关闭
    assert allows_sampling_params(d, ModelThinkingMode.DISABLED, external_id="qwen4-35b-a3b-fp8", has_reasoning=True) is True
    assert allows_sampling_params(d, ModelThinkingMode.DISABLED, external_id="o3-mini", has_reasoning=True) is False


def test_gateway_build_target_settings_omits_temperature_for_reasoning_without_warnings() -> None:
    reasoning_target = _make_sampling_target(external_id="qwen4-35b-a3b-fp8", has_reasoning=True)
    gw_reasoning = GatewayModel(
        model_name="qwen4-35b-a3b-fp8",
        targets=[reasoning_target],
        temperature=1.0,
        thinking_mode=ModelThinkingMode.AUTO,
    )
    assert "temperature" not in (gw_reasoning.settings or {})
    built = gw_reasoning.build_target_settings(reasoning_target, {"temperature": 0.7, "top_p": 0.9}, stream=True)
    assert "temperature" not in built
    assert "top_p" not in built

    # 传入 pydantic_ai 的 _reasoning 校验逻辑，确认零 UserWarning
    profile = _build_target_profile(reasoning_target)
    with warnings.catch_warnings(record=True) as caught:
        warnings.simplefilter("always")
        drop_sampling_params_for_reasoning(profile, built, ModelRequestParameters())
    assert not [w for w in caught if issubclass(w.category, UserWarning)]

    # 非推理模型保留 temperature
    plain_target = _make_sampling_target(external_id="gpt-4o", has_reasoning=False)
    gw_plain = GatewayModel(
        model_name="gpt-4o",
        targets=[plain_target],
        temperature=0.6,
        thinking_mode=ModelThinkingMode.AUTO,
    )
    built_plain = gw_plain.build_target_settings(plain_target, {}, stream=True)
    assert built_plain["temperature"] == 0.6


@pytest.mark.anyio
async def test_gateway_openai_client_with_options_and_copy_preserve_auth_without_env_keys(monkeypatch: pytest.MonkeyPatch) -> None:
    """验证 pydantic_ai RetryOnModelErrors 调用 with_options/copy 时不会丢弃 _enforce_credentials=False 与 custom_auth。"""
    monkeypatch.delenv("OPENAI_API_KEY", raising=False)
    monkeypatch.delenv("OPENAI_ADMIN_KEY", raising=False)
    pool = ProviderClientPool()
    try:
        profile = TransportProfile(provider_id=1, base_url="http://127.0.0.1:9999/v1")
        signer = build_auth_signer("none", {}, None)
        orig = pool.get_openai_client(profile, signer)
        opt_client = orig.with_options(max_retries=0)
        copied = orig.copy(max_retries=1)
        assert opt_client.max_retries == 0
        assert copied.max_retries == 1
        assert opt_client.custom_auth is orig.custom_auth
        assert copied.custom_auth is orig.custom_auth
        assert opt_client._client is orig._client
        assert copied._client is orig._client
    finally:
        await pool.close_all()
