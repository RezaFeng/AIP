# -*- coding: utf-8 -*-
"""验证上游模型连接重试、流式中断与上下文超限错误分类。"""

import asyncio
import httpx2
import json
import os
import pytest
import socket
import struct
from contextlib import suppress
from datetime import timedelta
from openai import APIConnectionError, APIStatusError, APITimeoutError
from pathlib import Path
from sqlalchemy import select
from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine
from app.core.config import get_config
from app.core.enums.model import UpstreamRetryOperation
from app.core.enums.run import RunEventType
from app.models.auth import Admin
from app.models.base import Base, shanghai_now
from app.models.provider import ModelCatalog, ProviderConnection, ProviderRetryCooldown
from app.models.run import AgentRun, AgentRunEvent
from app.services.harness.engine import execute_text_run
from app.services.harness.graph import build_run_attempt_callbacks
from app.services.providers.invocation import invoke_with_provider_retry, reported_model_usage
from app.services.providers.model_adapter import build_chat_model
from app.services.providers.retry_cooldown import UpstreamCoolingDown
from app.services.runs.events import replay_events
from app.services.runs.lifecycle import claim_run, create_run


# ── test_model_connection_retry ──

@pytest.mark.parametrize("failure_phase", ["before_headers", "empty_chunk", "text_chunk", "429", "503", "401", "403", "long_retry_after"])
def test_sdk_tcp_reset_retry_boundary(tmp_path: Path, monkeypatch: pytest.MonkeyPatch, failure_phase: str) -> None:
    """让真实 SDK 遇到 TCP reset，确认仅响应前断连重试且逐次计数，部分流不会重发。"""
    monkeypatch.setattr(get_config(), "AGENT_MODEL_CONNECTION_MAX_RETRIES", 1)
    monkeypatch.setattr(get_config(), "AGENT_MODEL_CONNECTION_RETRY_DELAY_SECONDS", 0)

    async def exercise() -> None:
        """在本地 HTTP 服务注入实际断连，不使用外部模型或认证信息。"""
        requests = []
        engine = create_async_engine(f"sqlite+aiosqlite:///{tmp_path / 'sdk-reset.db'}")
        sessions = async_sessionmaker(engine, expire_on_commit=False)

        async def serve(reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
            """首次请求按阶段复位连接，后续请求返回符合协议的完整 SSE 回复。"""
            try:
                headers = (await reader.readuntil(b"\r\n\r\n")).decode("latin1")
                length = next(int(line.split(":", 1)[1]) for line in headers.split("\r\n") if line.lower().startswith("content-length:"))
                body = json.loads(await reader.readexactly(length))
                assert body["stream"] is True
                requests.append(1)
                if len(requests) == 1 and failure_phase in {"429", "503", "401", "403", "long_retry_after"}:
                    status = 429 if failure_phase == "long_retry_after" else int(failure_phase)
                    payload = b'{"error":{"message":"local fault"}}'
                    retry_after = 3600 if failure_phase == "long_retry_after" else 0
                    writer.write(
                        f"HTTP/1.1 {status} Error\r\nContent-Type: application/json\r\n"
                        f"Content-Length: {len(payload)}\r\nRetry-After: {retry_after}\r\nConnection: close\r\n\r\n".encode()
                        + payload,
                    )
                    await writer.drain()
                    return
                if len(requests) == 1 and failure_phase == "before_headers":
                    writer.get_extra_info("socket").setsockopt(socket.SOL_SOCKET, socket.SO_LINGER, struct.pack("ii", 1, 0))
                    writer.transport.abort()
                    return
                writer.write(b"HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nConnection: close\r\n\r\n")
                chunk = {
                    "id": "chatcmpl-local-reset",
                    "object": "chat.completion.chunk",
                    "created": 1,
                    "model": "local-model",
                    "choices": [
                        {
                            "index": 0,
                            "delta": {
                                "role": "assistant",
                                "content": "" if failure_phase == "empty_chunk" and len(requests) == 1 else "OK",
                            },
                            "finish_reason": None,
                        },
                    ],
                }
                writer.write(b"data: " + json.dumps(chunk).encode() + b"\n\n")
                await writer.drain()
                if len(requests) == 1 and failure_phase in {"empty_chunk", "text_chunk"}:
                    await asyncio.sleep(0.02)
                    writer.get_extra_info("socket").setsockopt(socket.SOL_SOCKET, socket.SO_LINGER, struct.pack("ii", 1, 0))
                    writer.transport.abort()
                    return
                chunk["choices"][0]["delta"] = {}
                chunk["choices"][0]["finish_reason"] = "stop"
                writer.write(b"data: " + json.dumps(chunk).encode() + b"\n\ndata: [DONE]\n\n")
                await writer.drain()
            finally:
                writer.close()
                with suppress(ConnectionError):
                    await writer.wait_closed()

        try:
            async with engine.begin() as connection:
                await connection.run_sync(Base.metadata.create_all)
            async with sessions.begin() as db:
                db.add(Admin(id=1, username="local-reset-owner", password="unused", role="user"))
                run = await create_run(db, 1)
                run = await claim_run(db, run.id)
            async with await asyncio.start_server(serve, "127.0.0.1", 0) as server:
                port = server.sockets[0].getsockname()[1]
                simulation = os.environ.get("IT02_MODEL_SIMULATION_URL") if failure_phase == "429" else None
                if simulation is not None:
                    assert simulation.startswith("http://127.0.0.1:")
                provider = ProviderConnection(
                    id=1,
                    kind="openai_compatible",
                    base_url=simulation or f"http://127.0.0.1:{port}/v1",
                    timeout_seconds=2,
                    status=1,
                    is_deleted=0,
                )
                catalog = ModelCatalog(id=1, provider_id=1, external_id="local-model", status=1, is_deleted=0)
                model = build_chat_model(catalog, provider, max_output_tokens=64)

                async def invoke():
                    """由正式适配器发出真实流式 HTTP 请求。"""
                    return await model.ainvoke("只回复 OK", stream=True)

                on_start, on_data, on_finish = build_run_attempt_callbacks(sessions, run.id, run.lease_token)
                try:
                    async with asyncio.timeout(5):
                        if failure_phase in {"before_headers", "429", "503"}:
                            result = await invoke_with_provider_retry(
                                invoke,
                                sessions,
                                reported_usage=reported_model_usage,
                                max_retries=1,
                                retry_delay_seconds=0,
                                on_attempt_start=on_start,
                                on_first_data=on_data,
                                on_attempt_finish=on_finish,
                            )
                            assert result.content == "OK"
                        elif failure_phase in {"empty_chunk", "text_chunk"}:
                            with pytest.raises((httpx2.ReadError, httpx2.RemoteProtocolError, APIConnectionError)) as error:
                                await invoke_with_provider_retry(
                                    invoke,
                                    sessions,
                                    reported_usage=reported_model_usage,
                                    max_retries=1,
                                    retry_delay_seconds=0,
                                    on_attempt_start=on_start,
                                    on_first_data=on_data,
                                    on_attempt_finish=on_finish,
                                )
                            assert not isinstance(error.value, APITimeoutError)
                        else:
                            with pytest.raises(APIStatusError):
                                await invoke_with_provider_retry(
                                    invoke,
                                    sessions,
                                    reported_usage=reported_model_usage,
                                    max_retries=1,
                                    retry_delay_seconds=0,
                                    on_attempt_start=on_start,
                                    on_first_data=on_data,
                                    on_attempt_finish=on_finish,
                                )
                finally:
                    await model.async_client._client.close()
            expected = 2 if failure_phase in {"before_headers", "429", "503"} else 1
            if simulation is None:
                assert len(requests) == expected
            async with sessions() as db:
                saved = await db.get(AgentRun, run.id)
                assert saved.model_call_count == expected
                events = [event for event in await replay_events(db, run.id, 1) if event.event_type.startswith("model_attempt_")]
                assert [event.event_type for event in events] == [
                    *([RunEventType.MODEL_ATTEMPT_STARTED, RunEventType.MODEL_ATTEMPT_FINISHED] if expected == 2 else []),
                    RunEventType.MODEL_ATTEMPT_STARTED,
                    *([] if failure_phase in {"401", "403", "long_retry_after"} else [RunEventType.MODEL_ATTEMPT_RESPONDING]),
                    RunEventType.MODEL_ATTEMPT_FINISHED,
                ]
                started = next(event for event in reversed(events) if event.event_type == RunEventType.MODEL_ATTEMPT_STARTED)
                assert events[-1].details["attempt_sequence"] == started.sequence
        finally:
            await engine.dispose()

    asyncio.run(exercise())


def test_cooldown_isolated_admission_and_recovery(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """校验供应商连接和操作独立、冷却期零发送、到期仅一个探测及正常恢复。"""
    import httpx

    monkeypatch.setattr(get_config(), "AGENT_MODEL_CONNECTION_MAX_RETRIES", 1)

    async def exercise() -> None:
        """从同一数据库的不同会话模拟多个 worker 竞争恢复探测。"""
        engine = create_async_engine(f"sqlite+aiosqlite:///{tmp_path / 'cooldown.db'}")
        sessions = async_sessionmaker(engine, expire_on_commit=False)
        requests = []
        probe_entered = asyncio.Event()
        probe_release = asyncio.Event()

        async def reject():
            """模拟明确限流，且供应商提示超出本轮可等待的时间。"""
            requests.append("429")
            response = httpx.Response(429, headers={"Retry-After": "7"}, request=httpx.Request("POST", "http://local.invalid"))
            raise APIStatusError("rate limited", response=response, body=None)

        async def recover():
            """模拟通过实际调用入口成功获得响应。"""
            requests.append("200")
            return "OK"

        async def probe():
            """持有第一个恢复请求并等待另一请求尝试领取。"""
            probe_entered.set()
            await probe_release.wait()
            return await recover()

        async def send(invoke, provider_id=1, operation=UpstreamRetryOperation.CHAT):
            """模拟独立 Run，冷却未放行时不增加模型尝试次数。"""
            async with sessions.begin() as db:
                run = await create_run(db, 1)
                run = await claim_run(db, run.id)
            on_start, on_data, on_finish = build_run_attempt_callbacks(sessions, run.id, run.lease_token)
            try:
                return await invoke_with_provider_retry(
                    invoke,
                    sessions,
                    provider_id=provider_id,
                    operation=operation,
                    deadline=asyncio.get_running_loop().time() + 2,
                    reported_usage=reported_model_usage,
                    max_retries=1,
                    retry_delay_seconds=1.0,
                    on_attempt_start=on_start,
                    on_first_data=on_data,
                    on_attempt_finish=on_finish,
                )
            except UpstreamCoolingDown:
                async with sessions() as db:
                    assert (await db.get(AgentRun, run.id)).model_call_count == 0
                raise

        try:
            async with engine.begin() as connection:
                await connection.run_sync(Base.metadata.create_all)
            async with sessions.begin() as db:
                db.add(Admin(id=1, username="cooldown-owner", password="unused", role="user"))
            with pytest.raises(APIStatusError):
                await send(reject)
            with pytest.raises(UpstreamCoolingDown):
                await send(recover)
            assert requests == ["429"]
            assert await send(recover, provider_id=2) == "OK"
            assert await send(recover, operation=UpstreamRetryOperation.SUMMARY) == "OK"
            async with sessions.begin() as db:
                row = await db.get(ProviderRetryCooldown, (1, UpstreamRetryOperation.CHAT))
                row.blocked_until = shanghai_now(naive=True) - timedelta(seconds=1)
            async with asyncio.TaskGroup() as tasks:
                recovered = tasks.create_task(send(probe))
                try:
                    await asyncio.wait_for(probe_entered.wait(), timeout=2)
                    with pytest.raises(UpstreamCoolingDown):
                        await send(recover)
                finally:
                    probe_release.set()
            assert recovered.result() == "OK"
            assert await send(recover) == "OK"
            assert requests == ["429", "200", "200", "200", "200"]
        finally:
            await engine.dispose()

    asyncio.run(exercise())


# ── test_model_context_errors ──

@pytest.mark.parametrize(
    ("error_body", "expected"),
    [
        (
            {
                "message": (
                    "This model's maximum context length is 65536 tokens. However, you requested 32768 output tokens "
                    "and your prompt contains at least 32769 input tokens. Please reduce the length of the input prompt "
                    "or the number of requested output tokens. private-context-marker"
                ),
                "param": "input_tokens",
                "code": 400,
            },
            "context_window_exceeded",
        ),
        (
            {
                "error": {
                    "message": "private-context-marker",
                    "code": "context_length_exceeded",
                },
            },
            "context_window_exceeded",
        ),
        (
            {
                "message": "Unsupported parameter: max_completion_tokens. private-context-marker",
                "param": "max_completion_tokens",
                "code": 400,
            },
            "model_error",
        ),
        (
            {
                "message": "Invalid input_tokens parameter. private-context-marker",
                "param": "input_tokens",
                "code": 400,
            },
            "model_error",
        ),
    ],
    ids=["vllm-context-window", "standard-context-code", "unsupported-output-option", "unrelated-input-option"],
)
@pytest.mark.parametrize("output_limit", [32768, None])
def test_sdk_context_rejection_is_classified_without_retry(tmp_path: Path, error_body: dict, expected: str, output_limit: int | None) -> None:
    """将真实服务的 400 文案送入 SDK 和完整执行器，验证原因码、请求次数和错误正文不落库。"""

    async def exercise() -> None:
        """用本地 HTTP 服务重放供应商拒绝，避免依赖外部模型。"""
        requests = []
        engine = create_async_engine(f"sqlite+aiosqlite:///{tmp_path / 'context-errors.db'}")
        sessions = async_sessionmaker(engine, expire_on_commit=False)

        async def serve(reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
            """接收完整请求并返回固定的供应商错误，不输出请求中的正文。"""
            try:
                headers = (await reader.readuntil(b"\r\n\r\n")).decode("latin1")
                length = next(int(line.split(":", 1)[1]) for line in headers.split("\r\n") if line.lower().startswith("content-length:"))
                payload = json.loads(await reader.readexactly(length))
                if output_limit is None:
                    assert not {"max_tokens", "max_completion_tokens", "max_output_tokens"} & payload.keys()
                requests.append(1)
                body = json.dumps(error_body).encode()
                writer.write(
                    b"HTTP/1.1 400 Bad Request\r\nContent-Type: application/json\r\nConnection: close\r\nContent-Length: "
                    + str(len(body)).encode()
                    + b"\r\n\r\n"
                    + body,
                )
                await writer.drain()
            finally:
                writer.close()
                with suppress(ConnectionError):
                    await writer.wait_closed()

        try:
            async with engine.begin() as connection:
                await connection.run_sync(Base.metadata.create_all)
            async with sessions.begin() as db:
                db.add(Admin(id=1, username="context-owner", password="unused", role="user"))
                run = await create_run(db, 1, input_text="审核文档", agent_max_output_tokens=output_limit)
            async with await asyncio.start_server(serve, "127.0.0.1", 0) as server:
                port = server.sockets[0].getsockname()[1]
                provider = ProviderConnection(id=1, kind="openai_compatible", base_url=f"http://127.0.0.1:{port}/v1", timeout_seconds=2, status=1, is_deleted=0)
                catalog = ModelCatalog(id=1, provider_id=1, external_id="context-model", status=1, is_deleted=0)
                model = build_chat_model(catalog, provider, max_output_tokens=output_limit)
                try:
                    async with asyncio.timeout(10):
                        result = await execute_text_run(sessions, run.id, model, tmp_path / "checkpoint.db")
                finally:
                    await model.async_client._client.close()
            assert result.state == "failed" and result.failure_code == expected
            assert result.model_call_count == 1 and result.tool_call_count == 0 and len(requests) == 1
            async with sessions() as db:
                events = list(await db.scalars(select(AgentRunEvent).where(AgentRunEvent.run_id == run.id)))
                assert "private-context-marker" not in repr([event.__dict__ for event in events])
        finally:
            await engine.dispose()

    asyncio.run(exercise())
