# -*- coding: utf-8 -*-
"""验证 OpenAI Chat/Responses 官方 SDK 执行、Chunk 合并无污染、Multimodal ToolMessage、思考状态机与上下文清洗。"""

import asyncio
import json

import httpx
import pytest
from langchain_core.messages import AIMessage, AIMessageChunk, HumanMessage, ToolMessage

from app.core.enums.model import ModelThinkingMode, ProviderKind
from app.models.provider import ModelCatalog, ProviderConnection
from app.services.harness.context import sanitize_messages_for_model
from app.services.providers.client_pool import get_provider_client_pool
from app.services.providers.dialects import (
    ProviderContextOverflowError,
    ProviderStatusError,
    ProviderTimeoutError,
    StreamingThinkParser,
    apply_reasoning_history_policy,
    build_thinking_payload,
    is_model_context_overflow,
    public_reasoning_text,
    resolve_dialect,
    split_inline_think_tags,
)
from app.services.providers.gateway import ModelTarget, build_chat_model, reported_detailed_usage
from app.services.providers.resilience import reset_resilience_state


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

    # 非流式完整文本仍自动识别仅含 </think> 的预填思考模板
    clean, reasoning = split_inline_think_tags("<think>先分析</think>\n最终结论")
    assert clean == "最终结论"
    assert reasoning == "先分析"

    clean_close, reasoning_close = split_inline_think_tags("先分析过程</think>最终结论")
    assert clean_close == "最终结论"
    assert reasoning_close == "先分析过程"


def test_reasoning_history_policy_and_sanitize_messages_preserves_in_turn() -> None:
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

    # context.sanitize_messages_for_model 必须保留本轮 HumanMessage 之后的 reasoning_content，剥离前轮
    lc_messages = [
        HumanMessage(content="第一轮"),
        AIMessage(content="旧回复", additional_kwargs={"reasoning_content": "旧思考", "thought_signature": "sig-old"}),
        HumanMessage(content="第二轮"),
        AIMessage(
            content="",
            additional_kwargs={"reasoning_content": "轮内推理保留", "thought_signature": "sig-cur"},
            tool_calls=[{"id": "tc1", "name": "lookup", "args": {"q": "x"}}],
        ),
        ToolMessage(content="ok", tool_call_id="tc1"),
    ]
    sanitized = sanitize_messages_for_model(lc_messages)
    assert "reasoning_content" not in sanitized[1].additional_kwargs
    assert "thought_signature" not in sanitized[1].additional_kwargs
    assert sanitized[3].additional_kwargs["reasoning_content"] == "轮内推理保留"
    assert sanitized[3].additional_kwargs["thought_signature"] == "sig-cur"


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
            HumanMessage(content="第一轮"),
            AIMessage(content="旧回复", additional_kwargs={"reasoning_content": "应被剥离"}),
            HumanMessage(content="第二轮"),
            AIMessage(
                content="",
                additional_kwargs={"reasoning_content": "轮内应保留"},
                tool_calls=[{"id": "tc1", "name": "screenshot", "args": {"q": "x"}}],
            ),
            ToolMessage(
                content=[
                    {"type": "text", "text": "截图如下"},
                    {"type": "image_url", "image_url": {"url": "data:image/png;base64,QUFB"}},
                ],
                tool_call_id="tc1",
            ),
        ]

        chunks: list[AIMessageChunk] = []
        async for chunk in chat.astream(messages):
            chunks.append(chunk)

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
        _ = [c async for c in chat_with_key.astream([HumanMessage(content="hi")])]

        await mock_client.aclose()

        # 只有 1 条 summary chunk 携带 model_name / usage_metadata / finish_reason（LangChain astream 尾部会附带空 chunk）
        meta_chunks = [c for c in chunks if "model_name" in c.response_metadata]
        usage_chunks = [c for c in chunks if c.usage_metadata is not None]
        assert len(meta_chunks) == 1
        assert len(usage_chunks) == 1
        assert meta_chunks[0].response_metadata["model_name"] == "Qwen3-32B"
        assert meta_chunks[0].response_metadata["served_model_id"] == 101
        assert meta_chunks[0].response_metadata["served_provider_id"] == 11

        # 使用 LangChain 原生 + 累加所有 chunk，不会出现 Qwen3-32BQwen3-32B 或 token 翻倍
        merged = chunks[0]
        for c in chunks[1:]:
            merged = merged + c
        assert merged.content == "最终答复"
        assert public_reasoning_text(merged) == "链式思考"
        assert merged.response_metadata["model_name"] == "Qwen3-32B"
        details = reported_detailed_usage(merged)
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
        # ToolMessage 多模态内容保留结构化 list（未 json.dumps）
        tool_msg = sent["messages"][4]
        assert isinstance(tool_msg["content"], list)
        assert tool_msg["content"][0] == {"type": "text", "text": "截图如下"}
        assert tool_msg["content"][1] == {"type": "image_url", "image_url": {"url": "data:image/png;base64,QUFB"}}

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
                        'data: {"type":"response.completed","response":{"id":"resp_1","status":"completed","output":[],"usage":{"input_tokens":40,"output_tokens":12,"total_tokens":52,"input_tokens_details":{"cached_tokens":10},"output_tokens_details":{"reasoning_tokens":5}}}}',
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

        chunks = [c async for c in chat.astream([HumanMessage(content="测试 Responses")])]
        merged = chunks[0]
        for c in chunks[1:]:
            merged = merged + c
        assert merged.content == "已完成"
        assert public_reasoning_text(merged) == "先检查步骤"
        details = reported_detailed_usage(merged)
        assert details["input_tokens"] == 40
        assert details["output_tokens"] == 12
        assert details["cached_input_tokens"] == 10
        assert details["reasoning_tokens"] == 5

        tool_msg = await chat.bind_tools([{"type": "function", "function": {"name": "lookup_weather", "parameters": {"type": "object"}}}]).ainvoke(
            [HumanMessage(content="上海天气")]
        )
        assert tool_msg.tool_calls == [{"name": "lookup_weather", "args": {"city": "Shanghai"}, "id": "call_r1", "type": "tool_call"}]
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
        with pytest.raises(ProviderContextOverflowError):
            await chat.ainvoke([HumanMessage(content="too long")])

        with pytest.raises(ProviderStatusError):
            async for _ in chat.astream([HumanMessage(content="mid-stream error")]):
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
            async for chunk in chat.astream([HumanMessage(content="idle")]):
                if chunk.content:
                    seen.append(str(chunk.content))
        assert seen == ["first"]
        assert exc_info.value.phase == "stream_idle"
        await mock_client.aclose()

    asyncio.run(scenario())
