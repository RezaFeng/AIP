# -*- coding: utf-8 -*-
"""验证思考流回放、展示权限、调用失败原因脱敏与会话总计指标。"""

import app.services.sessions.service as session_lifecycle
import asyncio
import httpx
import json
import pytest
from datetime import timedelta
from langchain_core.messages import AIMessageChunk, ToolMessage
from pathlib import Path
from sqlalchemy import select
from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine
from uuid import uuid4
from app.core.enums.model import ModelThinkingMode
from app.core.enums.run import RunCallFailure, RunCallKind, RunEventType, RunModelFailureReason, RunState, call_failure_message
from app.core.enums.tool import RecoveryPolicy, ToolEffect
from app.core.settings import AppSettings
from app.models.auth import Admin
from app.models.base import Base, shanghai_now
from app.models.run import AgentRun, AgentRunEvent, AgentRunMessage
from app.services.harness.engine import stream_graph_events
from app.services.providers.model_stream import ReasoningChatOpenAI, public_reasoning_text
from app.services.runs.events import append_reasoning_delta, append_text_delta, append_tool_event, replay_events
from app.services.runs.lifecycle import RunConflictError, claim_run, complete_run, create_run
from app.services.runs.queries import load_run_calls, load_run_presentation
from app.services.sandbox.script_runner import SandboxConfigurationError
from app.services.sessions.service import load_session_metrics
from app.services.tools.call_runner import ToolExecutionTimeoutError, execute_governed_tool_call
from app.services.tools.execution import RemoteToolError, ToolArgumentsError, ToolExecutionError, tool_exception_failure, tool_result_failure
from app.services.tools.registry import ToolSpec
from tests.support.ag_ui import read_thread_messages


# ── test_chat_presentation ──

@pytest.mark.parametrize("enabled", [True, False])
@pytest.mark.parametrize("reasoning_field", ["reasoning_content", "reasoning"])
def test_sdk_reasoning_stream_replay_and_metrics(tmp_path: Path, enabled: bool, reasoning_field: str) -> None:
    """真实 SDK 解析兼容 SSE，正文和思考分流，停用时不保存思考，终态可恢复统计。"""

    async def exercise() -> None:
        """用隔离数据库和真实 SDK 的内存 HTTP 流完成授权写入及回放。"""
        packets = [
            {
                reasoning_field: "先核对资料。" * 500,
                "signature": "不得泄露的签名",
                "encrypted_content": "不得泄露的密文",
            },
            {
                reasoning_field: "再形成结论。",
            },
            {
                "content": "最终回答",
            },
        ]
        body = (
            "".join(
                "data: "
                + json.dumps(
                    {
                        "id": "chat-fixture",
                        "object": "chat.completion.chunk",
                        "model": "fixture",
                        "choices": [
                            {
                                "index": 0,
                                "delta": delta,
                                "finish_reason": None,
                            },
                        ],
                    },
                )
                + "\n\n"
                for delta in packets
            )
            + "data: [DONE]\n\n"
        )

        def respond(request: httpx.Request) -> httpx.Response:
            """仅在内存中返回兼容模型数据，不调用真实供应商。"""
            return httpx.Response(
                200,
                headers={
                    "content-type": "text/event-stream",
                },
                content=body,
            )

        engine = create_async_engine(f"sqlite+aiosqlite:///{tmp_path / 'presentation.db'}")
        sessions = async_sessionmaker(engine, expire_on_commit=False)
        try:
            async with engine.begin() as connection:
                await connection.run_sync(Base.metadata.create_all)
            async with sessions.begin() as db:
                db.add(Admin(id=1, username="reader", password="not-used"))
                run = await create_run(db, 1, input_text="请核对")
                run.agent_thinking_mode = ModelThinkingMode.AUTO if enabled else ModelThinkingMode.DISABLED
                run.reported_total_tokens = 1234
                await db.flush()
                run = await claim_run(db, run.id)
                token = run.lease_token
            async with httpx.AsyncClient(transport=httpx.MockTransport(respond)) as client:
                model = ReasoningChatOpenAI(model="fixture", api_key="fixture", base_url="https://fixture.invalid/v1", http_async_client=client)

                class Runtime:
                    """只替换图封装，使用真实 SDK 消费网络协议。"""

                    async def events(self, invocation):
                        """模型节点向运行执行器提供实际 SDK 消息。"""
                        async for chunk in model.astream("请核对"):
                            yield (
                                "messages",
                                (
                                    chunk,
                                    {
                                        "langgraph_node": "model",
                                    },
                                ),
                            )
                        yield (
                            "messages",
                            (
                                AIMessageChunk(
                                    content="工具节点秘密",
                                    additional_kwargs={
                                        "reasoning_content": "不公开的其他节点",
                                    },
                                ),
                                {
                                    "langgraph_node": "tools",
                                },
                            ),
                        )

                await stream_graph_events(Runtime(), {}, sessions, run.id, token, publish_reasoning=enabled)
            async with sessions.begin() as db:
                await complete_run(db, run.id, token, checkpoint_id="checkpoint-fixture", final_text="最终回答")
            async with sessions() as db:
                events = await replay_events(db, run.id, 1)
                assert [event.sequence for event in events] == list(range(1, len(events) + 1))
                assert all(len(event.content or "") <= 2048 for event in events)
                assert "".join(event.content or "" for event in events if event.event_type == RunEventType.TEXT_DELTA) == "最终回答"
                expected = packets[0][reasoning_field] + packets[1][reasoning_field] if enabled else ""
                assert "".join(event.content or "" for event in events if event.event_type == RunEventType.REASONING_DELTA) == expected
                public = await load_run_presentation(db, 1, [run.id])
                assert public[run.id]["reasoning_content"] == expected
                assert public[run.id]["metrics"]["total_tokens"] == 1234
                assert public[run.id]["metrics"]["elapsed_ms"] >= 0
                assert await load_run_presentation(db, 2, [run.id]) == {}
                assert not any("秘密" in (event.content or "") or "不得泄露" in (event.content or "") for event in events)
                tail = await replay_events(db, run.id, 1, after=events[-2].sequence)
                assert len(tail) == 1
            with pytest.raises(RunConflictError):
                async with sessions.begin() as db:
                    await append_reasoning_delta(db, run.id, "expired-token", "无效租约不可发布")
        finally:
            await engine.dispose()

    asyncio.run(exercise())


@pytest.mark.parametrize(
    "block",
    [
        {
            "type": "reasoning",
            "reasoning": "公开摘要",
        },
        {
            "type": "thinking",
            "thinking": "公开摘要",
            "signature": "不得公开签名",
        },
    ],
)
def test_standard_reasoning_blocks_only_extract_text(block: dict) -> None:
    """标准和供应商思考块只提取文字，不混入签名、工具参数和正文。"""
    message = AIMessageChunk(
        content=[
            block,
            {
                "type": "text",
                "text": "正文",
            },
        ]
    )
    assert public_reasoning_text(message) == "公开摘要"
    assert (
        public_reasoning_text(
            AIMessageChunk(
                content="普通回答",
                additional_kwargs={
                    "encrypted_content": "密文",
                },
            )
        )
        == ""
    )


def test_call_timing_mcp_and_missing_usage(tmp_path: Path) -> None:
    """分别计算调用耗时，缺失开始事件不推算，终态时间不受后续更新时间干扰。"""

    async def exercise() -> None:
        """以确定性时间和固定工具关联验证汇总及所有权边界。"""
        engine = create_async_engine(f"sqlite+aiosqlite:///{tmp_path / 'timing.db'}")
        sessions = async_sessionmaker(engine, expire_on_commit=False)
        origin = shanghai_now(naive=True)
        try:
            async with engine.begin() as connection:
                await connection.run_sync(Base.metadata.create_all)
            async with sessions.begin() as db:
                db.add(Admin(id=1, username="reader", password="not-used"))
                run = await create_run(db, 1)
                run.create_time = origin
                run.update_time = origin + timedelta(hours=1)
                run.state = RunState.COMPLETED
                from app.models.mcp import RunMcpTool

                db.add(
                    RunMcpTool(
                        run_id=run.id,
                        connection_id=1,
                        remote_name="lookup",
                        display_name="srv · lookup",
                        description="检索",
                        input_schema={"type": "object"},
                        annotations={},
                        effect="read",
                    )
                )
                call_id = str(uuid4())
                rows = [
                    (RunEventType.TOOL_STARTED, "mcp_1_lookup", call_id, 1, {"version": 1, "call_kind": RunCallKind.MCP, "display_name": "srv · lookup"}),
                    (RunEventType.TOOL_COMPLETED, "mcp_1_lookup", call_id, 3.5, {"version": 1, "call_kind": RunCallKind.MCP, "display_name": "srv · lookup"}),
                    (RunEventType.TOOL_FAILED, "load_skill", str(uuid4()), 4, {"version": 1, "call_kind": RunCallKind.SKILL, "display_name": "report@v1"}),
                    (RunEventType.STATE, None, None, 10, None),
                ]
                for sequence, (kind, name, identifier, seconds, details) in enumerate(rows, start=2):
                    db.add(
                        AgentRunEvent(
                            run_id=run.id,
                            sequence=sequence,
                            event_type=kind,
                            state=RunState.COMPLETED if kind == RunEventType.STATE else RunState.RUNNING,
                            tool_name=name,
                            tool_call_id=identifier,
                            details=details,
                            create_time=origin + timedelta(seconds=seconds),
                        )
                    )
            async with sessions() as db:
                calls = (await load_run_calls(db, 1, [run.id]))[run.id]
                assert calls[0].kind == RunCallKind.MCP
                assert calls[0].elapsed_ms == 2500
                assert calls[1].elapsed_ms is None
                assert calls[1].started_at is None
                assert await load_run_calls(db, 2, [run.id]) == {}
                metrics = (await load_run_presentation(db, 1, [run.id]))[run.id]["metrics"]
                assert metrics == {
                    "elapsed_ms": 10000,
                    "total_tokens": None,
                }
                assert (await db.scalars(select(AgentRunEvent).where(AgentRunEvent.run_id == run.id))).all()
        finally:
            await engine.dispose()

    asyncio.run(exercise())


@pytest.mark.parametrize("state", [RunState.FAILED, RunState.TIMED_OUT, RunState.CANCELLED, RunState.COMPLETED, RunState.RUNNING])
def test_failed_public_text_is_restored_without_success_message(tmp_path: Path, state: RunState) -> None:
    """失败、超时和取消保留已公开正文，成功与进行中不生成部分回答，跨用户不能读取。"""

    async def exercise() -> None:
        """通过正式正文事件恢复展示，不创建助手成功消息或读取私有检查点。"""
        engine = create_async_engine(f"sqlite+aiosqlite:///{tmp_path / 'partial.db'}")
        sessions = async_sessionmaker(engine, expire_on_commit=False)
        try:
            async with engine.begin() as connection:
                await connection.run_sync(Base.metadata.create_all)
            async with sessions.begin() as db:
                run = await create_run(db, 1, input_text="请审查")
                run = await claim_run(db, run.id)
                await append_text_delta(db, run.id, run.lease_token, "已经检查第一节。")
                await append_reasoning_delta(db, run.id, run.lease_token, "先核对依据。")
                await append_text_delta(db, run.id, run.lease_token, "第二节尚未完成。")
                run.state = state
                run.failure_code = RunModelFailureReason.OUTPUT_LIMIT if state == RunState.FAILED else None
            async with sessions() as db:
                data = (await load_run_presentation(db, 1, [run.id]))[run.id]
                expected = "已经检查第一节。第二节尚未完成。" if state in {RunState.FAILED, RunState.TIMED_OUT, RunState.CANCELLED} else ""
                assert data["partial_content"] == expected
                assert data["run_state"] == state
                assert data["failure_code"] == run.failure_code
                assert data["reasoning_content"] == "先核对依据。"
                assert await load_run_presentation(db, 2, [run.id]) == {}
        finally:
            await engine.dispose()

    asyncio.run(exercise())


def test_session_http_restores_failed_text_from_public_events(tmp_path: Path) -> None:
    """正式历史接口在用户消息上附带未完成正文，刷新可恢复且不伪造助手消息或跨用户访问。"""
    from decimal import Decimal

    from app.core.security import get_current_admin
    from app.db.session import get_db_session
    from app.main import app
    from app.models.agent import AgentConfig
    from app.models.session import AgentSession
    from app.services.runs.lifecycle import fail_run

    async def exercise() -> None:
        """使用隔离身份依赖和数据库验证 HTTP 契约、游标及权限，不读取生产数据。"""
        engine = create_async_engine(f"sqlite+aiosqlite:///{tmp_path / 'partial-http.db'}")
        sessions = async_sessionmaker(engine, expire_on_commit=False)
        actor = Admin(id=1, username="partial-owner", password="unused")

        async def current_actor():
            """提供可切换的测试用户，授权仍由正式会话服务校验。"""
            return actor

        async def database():
            """将正式请求连接到隔离数据库。"""
            async with sessions() as db:
                yield db

        try:
            async with engine.begin() as connection:
                await connection.run_sync(Base.metadata.create_all)
            async with sessions.begin() as db:
                db.add(actor)
                db.add(AgentConfig(id=11, owner_id=1, name="审查助手", default_model_id=1))
                db.add(AgentSession(id="partial-http", owner_id=1, agent_id=11, thread_id="partial-http-thread", title="失败内容保留"))
                run = await create_run(
                    db,
                    1,
                    input_text="请审查",
                    agent_id=11,
                    session_id="partial-http",
                    thread_id="partial-http-thread",
                    agent_config_version=1,
                    agent_system_prompt="",
                    agent_temperature=Decimal("0.5"),
                    agent_max_output_tokens=None,
                )
                run = await claim_run(db, run.id)
                await append_text_delta(db, run.id, run.lease_token, "此前公开的分析，尚未完成。")
                await fail_run(db, run.id, run.lease_token, RunModelFailureReason.OUTPUT_LIMIT)
            app.dependency_overrides[get_db_session] = database
            app.dependency_overrides[get_current_admin] = current_actor
            async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://test") as client:
                path = "/api/v1/agents/11/sessions/partial-http/messages"
                response = await read_thread_messages(client, path)
                assert response.status_code == 200
                rows = response.json()["data"]
                assert len(rows) == 1 and rows[0]["role"] == "user" and rows[0]["content"] == "请审查"
                assert rows[0]["partial_content"] == "此前公开的分析，尚未完成。"
                assert rows[0]["run_state"] == RunState.FAILED and rows[0]["failure_code"] == RunModelFailureReason.OUTPUT_LIMIT
                assert (await read_thread_messages(client, path)).json()["data"][0]["partial_content"] == rows[0]["partial_content"]
                assert (await read_thread_messages(client, path + f"?after={rows[0]['id']}")).json()["data"] == []
                actor = Admin(id=2, username="other", password="unused")
                assert (await read_thread_messages(client, path)).status_code == 404
        finally:
            app.dependency_overrides.pop(get_db_session, None)
            app.dependency_overrides.pop(get_current_admin, None)
            await engine.dispose()

    asyncio.run(exercise())


# ── test_chat_totals_failures ──

@pytest.mark.parametrize(
    ("failure", "expected"),
    [
        (TimeoutError("private-token"), RunCallFailure.TIMEOUT),
        (PermissionError("private-token"), RunCallFailure.PERMISSION_DENIED),
        (ConnectionError("private-token"), RunCallFailure.CONNECTION_FAILED),
        (SandboxConfigurationError("private-token"), RunCallFailure.CONFIGURATION_ERROR),
        (ToolArgumentsError("private-token"), RunCallFailure.INVALID_ARGUMENTS),
        (ValueError("private-token"), RunCallFailure.EXECUTION_ERROR),
        (ValueError("脚本执行失败"), RunCallFailure.SCRIPT_FAILED),
        (ValueError("脚本必须输出一个 JSON 值"), RunCallFailure.INVALID_OUTPUT),
        (RemoteToolError("private-token", failure_code=RunCallFailure.RESPONSE_LIMIT), RunCallFailure.RESPONSE_LIMIT),
        (RemoteToolError("private-token", failure_code=RunCallFailure.TOOL_CHANGED), RunCallFailure.TOOL_CHANGED),
        (RemoteToolError("private-token", failure_code=RunCallFailure.REMOTE_ERROR), RunCallFailure.REMOTE_ERROR),
        (asyncio.CancelledError("private-token"), RunCallFailure.INTERRUPTED),
        (ExceptionGroup("private-token", [TimeoutError("secret")]), RunCallFailure.TIMEOUT),
    ],
)
def test_failure_categories_never_expose_exception(failure: BaseException, expected: RunCallFailure) -> None:
    """根据异常类型归类，异常正文与未知历史原因码都不进入公开文案。"""
    assert tool_exception_failure(failure) == expected
    assert "private-token" not in call_failure_message(expected)
    assert "private-token" not in call_failure_message("private-token")


@pytest.mark.parametrize("status, expected", [(401, "authentication_failed"), (403, "authentication_failed"), (429, "rate_limited"), (503, "remote_error")])
def test_remote_http_failure_without_private_url(status: int, expected: str) -> None:
    """HTTP 错误只展示认证、限流或服务异常类别，私有地址与凭据不外传。"""
    request = httpx.Request("GET", "https://private.invalid/?token=secret")
    response = httpx.Response(status, request=request)
    with pytest.raises(httpx.HTTPStatusError) as failure:
        response.raise_for_status()
    assert tool_exception_failure(failure.value) == expected
    assert "private.invalid" not in call_failure_message(expected)


@pytest.mark.parametrize("mode", ["exception", "error-result", "script-rejected", "unknown-result", "timeout", "write-exception", "write-timeout"])
def test_failure_event_and_summary_roundtrip(tmp_path: Path, mode: str) -> None:
    """通过真实工具中间件保存异常与错误结果的原因，可读故障脱敏交回模型，未知写入才终止整轮。"""

    async def exercise() -> None:
        """使用独立数据库验证失败事件、公共摘要和受控原因码的写入约束。"""
        engine = create_async_engine(f"sqlite+aiosqlite:///{tmp_path / 'failure.db'}")
        sessions = async_sessionmaker(engine, expire_on_commit=False)
        try:
            async with engine.begin() as connection:
                await connection.run_sync(Base.metadata.create_all)
            async with sessions.begin() as db:
                db.add(Admin(id=1, username="owner", password="unused"))
                run = await create_run(db, 1)
            async with sessions.begin() as db:
                claimed = await claim_run(db, run.id, lease_seconds=30)
            is_write = mode.startswith("write-")
            specs = (
                {
                    "fixture_tool": ToolSpec(
                        name="fixture_tool",
                        factory=lambda _ctx: None,
                        enabled=lambda _run: True,
                        requires_approval=False,
                        effect=ToolEffect.WRITE if is_write else ToolEffect.READ,
                        recovery=RecoveryPolicy.MANUAL if is_write else RecoveryPolicy.SAFE,
                    ),
                }
            )
            payload = {
                "error": "script_input_rejected" if mode == "script-rejected" else "invalid_tool_arguments",
                "message": "private-output",
                "retryable": True,
            }

            class _FakeFixtureTool:
                name = "fixture_tool"

                async def ainvoke(self, call_payload, config=None):
                    del config
                    if mode in {"exception", "write-exception"}:
                        raise PermissionError("private-token")
                    if mode in {"timeout", "write-timeout"}:
                        await asyncio.sleep(10)
                    return ToolMessage(
                        content="private-output" if mode == "unknown-result" else json.dumps(payload),
                        status="error",
                        tool_call_id=call_payload["id"],
                        name="fixture_tool",
                    )

            call = {
                "name": "fixture_tool",
                "id": "model-call",
                "args": {
                    "secret": "private-input",
                },
            }

            async def run_call():
                return await execute_governed_tool_call(
                    sessions=sessions,
                    run_id=run.id,
                    owner_id=run.owner_id,
                    lease_token=claimed.lease_token,
                    settings=AppSettings(),
                    state={},
                    call=call,
                    tools_by_name={"fixture_tool": _FakeFixtureTool()},
                    tool_specs=specs,
                    allowed_names=frozenset({"fixture_tool"}),
                    deferred_tools={},
                    managed_tool_names=frozenset(),
                    active_skill_allowed=None,
                    session_allowed_names=frozenset(),
                    approved_call_ids=set(),
                    tool_call_semaphore=asyncio.Semaphore(2),
                    tool_timeout_seconds=1,
                    batch_size=1,
                    action_batch_size=1,
                    control_plane=False,
                )

            if mode == "write-exception":
                with pytest.raises(ToolExecutionError):
                    await run_call()
                expected = RunCallFailure.RESULT_UNKNOWN
            elif mode == "write-timeout":
                with pytest.raises(ToolExecutionTimeoutError):
                    await run_call()
                expected = RunCallFailure.RESULT_UNKNOWN
            elif mode in {"exception", "timeout"}:
                tool_message = await run_call()
                assert isinstance(tool_message, ToolMessage)
                assert tool_message.status == "error"
                expected = RunCallFailure.PERMISSION_DENIED if mode == "exception" else RunCallFailure.TIMEOUT
                body = json.loads(tool_message.content)
                assert body["error"] == expected.value
                assert all(secret not in tool_message.content for secret in ["private-token", "private-input", "private-output"])
            else:
                await run_call()
                expected = tool_result_failure("private-output" if mode == "unknown-result" else json.dumps(payload))
            async with sessions.begin() as db:
                calls = (await load_run_calls(db, 1, [run.id]))[run.id]
                assert len(calls) == 1 and calls[0].status == ("interrupted" if is_write else "failed")
                assert calls[0].failure_code == expected
                assert calls[0].failure_reason == call_failure_message(expected)
                assert calls[0].elapsed_ms is not None
                dumped = calls[0].model_dump_json()
                assert all(secret not in dumped for secret in ["private-token", "private-input", "private-output"])
                with pytest.raises(ValueError, match="不允许的工具失败原因"):
                    await append_tool_event(
                        db, run.id, claimed.lease_token, RunEventType.TOOL_FAILED, calls[0].call_id, "fixture_tool", failure_code="private-token"
                    )
        finally:
            await engine.dispose()

    asyncio.run(exercise())


def test_entire_session_metrics_include_all_rounds(tmp_path: Path, monkeypatch) -> None:
    """统计超过一页消息与运行的全部轮次，去重用户和助手消息并保留未知历史边界。"""

    async def exercise() -> None:
        """构造成功、失败、取消、进行中及缺少终态的轮次，检查聚合与用户隔离。"""
        engine = create_async_engine(f"sqlite+aiosqlite:///{tmp_path / 'totals.db'}")
        sessions = async_sessionmaker(engine, expire_on_commit=False)
        now = shanghai_now().replace(microsecond=0)
        monkeypatch.setattr(session_lifecycle, "shanghai_now", lambda: now)
        try:
            async with engine.begin() as connection:
                await connection.run_sync(Base.metadata.create_all)
            async with sessions.begin() as db:
                for index in range(109):
                    run = await create_run(db, 1, input_text="question")
                    run.agent_id = 11
                    run.session_id = "entire-session"
                    run.create_time = now.replace(tzinfo=None) - timedelta(seconds=10)
                    run.reported_total_tokens = 10 if index < 105 else 20 if index == 105 else 5 if index == 107 else 0
                    run.state = RunState.COMPLETED if index < 105 else [RunState.FAILED, RunState.CANCELLED, RunState.RUNNING, RunState.FAILED][index - 105]
                    if index < 107:
                        duration = 2 if index < 105 else 3 if index == 105 else 4
                        run.finished_at = run.create_time + timedelta(seconds=duration)
                        db.add(
                            AgentRunEvent(
                                run_id=run.id,
                                sequence=10,
                                event_type=RunEventType.STATE,
                                state=run.state,
                                create_time=run.create_time + timedelta(seconds=duration),
                            ),
                        )
                        db.add(
                            AgentRunEvent(
                                run_id=run.id,
                                sequence=11,
                                event_type=RunEventType.STATE,
                                state=run.state,
                                create_time=run.create_time + timedelta(seconds=duration + 1),
                            ),
                        )
                    if index == 107:
                        active_id = run.id
                    if index < 105:
                        db.add(AgentRunMessage(run_id=run.id, owner_id=1, role="assistant", content="answer"))
                foreign = await create_run(db, 2)
                foreign.agent_id, foreign.session_id, foreign.reported_total_tokens = 11, "entire-session", 999999
                wrong_agent = await create_run(db, 1)
                wrong_agent.agent_id, wrong_agent.session_id, wrong_agent.reported_total_tokens = 12, "entire-session", 999999
            async with sessions() as db:
                totals = await load_session_metrics(db, 1, 11, "entire-session")
                assert totals.run_count == 109
                assert totals.active_run_count == 1 and totals.missing_duration_runs == 1
                assert totals.elapsed_ms == 227000 and totals.total_tokens == 1075
                empty = await load_session_metrics(db, 1, 11, "empty-session")
                assert empty.elapsed_ms == 0 and empty.total_tokens == 0 and empty.run_count == 0
                unknown = await load_session_metrics(db, 99, 11, "entire-session")
                assert unknown.run_count == 0
            async with sessions.begin() as db:
                unreported = await create_run(db, 1)
                unreported.agent_id, unreported.session_id, unreported.state = 11, "unreported-session", RunState.FAILED
            async with sessions() as db:
                unknown = await load_session_metrics(db, 1, 11, "unreported-session")
                assert unknown.total_tokens is None and unknown.missing_duration_runs == 1
            async with sessions.begin() as db:
                active = await db.get(AgentRun, active_id)
                active.state = RunState.COMPLETED
                active.finished_at = now.replace(tzinfo=None) + timedelta(seconds=1)
                active.reported_total_tokens = 7
                db.add(
                    AgentRunEvent(
                        run_id=active_id,
                        sequence=10,
                        event_type=RunEventType.STATE,
                        state=active.state,
                        create_time=now.replace(tzinfo=None) + timedelta(seconds=1),
                    )
                )
            async with sessions() as db:
                totals = await load_session_metrics(db, 1, 11, "entire-session")
                assert totals.elapsed_ms == 228000 and totals.total_tokens == 1077
                assert totals.active_run_count == 0
        finally:
            await engine.dispose()

    asyncio.run(exercise())
