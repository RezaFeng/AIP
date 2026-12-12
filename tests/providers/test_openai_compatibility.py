# -*- coding: utf-8 -*-
"""验证 OpenAI Chat/Responses 官方 SDK 执行、Chunk 合并无污染、Multimodal ToolMessage、思考状态机与上下文清洗。"""

import asyncio
import json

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
from pydantic_ai.tools import ToolDefinition

from app.core.enums.model import ModelThinkingMode, ProviderKind
from app.models.provider import ModelCatalog, ProviderConnection
from app.services.harness.context import sanitize_messages_for_model
from app.services.providers.client_pool import get_provider_client_pool
from app.services.providers.dialects import (
    ProviderContextOverflowError,
    ProviderStatusError,
    ProviderTimeoutError,
    StreamingThinkParser,
    build_thinking_payload,
    is_model_context_overflow,
    public_reasoning_text,
    resolve_dialect,
    strip_thinking_for_policy,
)
from app.services.providers.gateway import ModelTarget, build_chat_model, reported_detailed_usage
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


def test_streaming_think_parser_cross_chunk_and_explicit_prefill() -> None:
    parser = StreamingThinkParser()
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

    # 仅在显式配置 initial_in_think=True 时从头按预填思考流解析，避免逐 token </think> 误吞正文
    close_only_stream = StreamingThinkParser(initial_in_think=True)
    c_out: list[str] = []
    r_out: list[str] = []
    for part in ["这是预填", "思考内容", "</th", "ink>正式结论"]:
        c, r = close_only_stream.feed(part)
        c_out.append(c)
        r_out.append(r)
    fc2, fr2 = close_only_stream.flush()
    c_out.append(fc2)
    r_out.append(fr2)
    assert "".join(r_out) == "这是预填思考内容"
    assert "".join(c_out) == "正式结论"

    # initial_in_think=False 时遇孤立 </think> 不得污染或拆分前置正文
    default_parser = StreamingThinkParser()
    c_def, r_def = default_parser.feed("普通文本</think>继续")
    fc3, fr3 = default_parser.flush()
    assert c_def + fc3 == "普通文本</think>继续"
    assert r_def + fr3 == ""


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


def test_openai_chat_streams_clean_chunks_and_multimodal_tool_message(monkeypatch: pytest.MonkeyPatch) -> None:
    """验证 Chunk 合并无 model_name 拼接/usage 翻倍、Chat 默认不发 prompt_cache_key，且 ToolMessage 多模态无损透传。"""

    async def scenario() -> None:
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
        assert any(
            isinstance(part, dict)
            and part.get("type") == "image_url"
            and part["image_url"]["url"] == "data:image/png;base64,QUFB"
            for part in followup_user["content"]
        )

    asyncio.run(scenario())


def test_openai_responses_protocol_streaming_and_tool_calls(monkeypatch: pytest.MonkeyPatch) -> None:
    """验证 ProviderKind.OPENAI_RESPONSES 对 /responses 的流式文本、推理摘要、工具调用与非流式调用解析。"""

    async def scenario() -> None:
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
                        'event: response.reasoning_summary_text.delta',
                        'data: {"type":"response.reasoning_summary_text.delta","delta":"先检查步骤"}',
                        "",
                        'event: response.output_text.delta',
                        'data: {"type":"response.output_text.delta","delta":"已完成"}',
                        "",
                        'event: response.completed',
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
            model_request_parameters=ModelRequestParameters(
                function_tools=[ToolDefinition(name="lookup_weather", parameters_json_schema={"type": "object"})]
            ),
        )
        assert len(tool_msg.tool_calls) == 1
        tc = tool_msg.tool_calls[0]
        assert tc.tool_name == "lookup_weather"
        assert tc.args_as_dict() == {"city": "Shanghai"}
        assert tc.tool_call_id == "call_r1"
        assert all(p == "/v1/responses" for p in seen_paths)
        assert seen_bodies[0]["prompt_cache_key"] == "resp-sess"

        await mock_client.aclose()

    asyncio.run(scenario())


def test_gateway_chat_model_maps_400_and_midstream_error_packets(monkeypatch: pytest.MonkeyPatch) -> None:
    async def scenario() -> None:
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

    asyncio.run(scenario())


def test_stream_idle_timeout_uses_phase_stream_idle(monkeypatch: pytest.MonkeyPatch) -> None:
    """验证原生 asyncio.timeout + reschedule 在首包后分片停顿超时时精确映射 phase='stream_idle'。"""

    async def scenario() -> None:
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

    asyncio.run(scenario())


def test_gateway_delegates_native_openai_initial_in_think_and_no_stream_usage(monkeypatch: pytest.MonkeyPatch) -> None:
    """验证原生 OpenAIChatModel 委托支持 initial_in_think 预填思考流与 supports_stream_usage=False 省略 stream_options。"""

    async def scenario() -> None:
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
            id=21, name="vllm-prefill", name_key="vllm-prefill", kind=ProviderKind.OPENAI_CHAT,
            base_url="http://10.0.0.21:8000/v1", auth_type="none", status=1, is_deleted=0,
        )
        model = ModelCatalog(
            id=201, provider_id=21, external_id="DeepSeek-R1", display_name="DeepSeek R1",
            dialect_config={"initial_in_think": True, "supports_stream_usage": False}, status=1, is_deleted=0,
        )
        chat = build_chat_model(model, provider)
        async with model_request_stream(chat, [user_msg("思考测试")]) as stream:
            _ = [ev async for ev in stream]
            resp = stream.get()
        await mock_client.aclose()

        assert resp.text == "正文回答"
        assert public_reasoning_text(resp) == "预填思考片段"
        assert "stream_options" not in captured_bodies[0]

    asyncio.run(scenario())


def test_probe_structured_output_uses_native_agent_with_retry(monkeypatch: pytest.MonkeyPatch) -> None:
    """验证 probe.py 的 STRUCTURED_OUTPUT 探活通过原生 pydantic_ai.Agent + AgentRetries(output=1) 自动纠偏重试。"""
    from app.core.enums.model import ModelCapability
    from app.services.providers.probe import probe_capability

    async def scenario() -> None:
        reset_resilience_state()
        call_no = 0
        seen_response_formats: list[object] = []

        def handler(request: httpx.Request) -> httpx.Response:
            nonlocal call_no
            call_no += 1
            body = json.loads(request.content.decode("utf-8"))
            seen_response_formats.append(body.get("response_format"))
            content = "not-valid-json" if call_no == 1 else json.dumps({"value": "ping"})
            return httpx.Response(
                200,
                json={
                    "id": f"probe-{call_no}",
                    "choices": [{"message": {"role": "assistant", "content": content}, "finish_reason": "stop"}],
                    "usage": {"prompt_tokens": 12, "completion_tokens": 6, "total_tokens": 18},
                },
            )

        mock_client = httpx.AsyncClient(transport=httpx.MockTransport(handler))
        monkeypatch.setattr(get_provider_client_pool(), "get_client", lambda _profile: mock_client)

        target = ModelTarget(
            model_id=202, provider_id=22, provider_kind=ProviderKind.OPENAI_CHAT,
            base_url="http://10.0.0.22:8000/v1", external_id="Qwen3-32B", auth_type="none",
        )
        out = await probe_capability(None, None, ModelCapability.STRUCTURED_OUTPUT, target=target)
        await mock_client.aclose()

        assert out.available is True, out.failure
        assert call_no == 2
        assert seen_response_formats[0] is not None

    asyncio.run(scenario())
