# -*- coding: utf-8 -*-

"""工具执行异常交回模型恢复与 RESULT_UNKNOWN 写保护端到端回归测试。"""

import asyncio
import json
from pathlib import Path

import httpx
import pytest
from langchain_core.language_models.fake_chat_models import FakeMessagesListChatModel
from langchain_core.messages import AIMessage, ToolMessage
from langchain_core.outputs import ChatGeneration, ChatResult
from langchain_core.tools import tool
from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine

from app.core.enums.run import RunCallFailure, RunRuntimeFailureReason, RunState, RunTimeoutReason
from app.core.enums.tool import RecoveryPolicy, ToolEffect
from app.core.settings import AppSettings
from app.models.auth import Admin
from app.models.base import Base
from app.services.harness.engine import execute_text_run
from app.services.runs.lifecycle import RunConflictError, claim_run, create_run
from app.services.tools.call_runner import execute_governed_tool_call
from app.services.tools.execution import ToolNotSentError
from app.services.tools.registry import ToolSpec, attach_tool_spec


class _InspectingModel(FakeMessagesListChatModel):
    """记录每轮接收到的 ToolMessage 并按剧本响应。"""

    def __init__(self, handler) -> None:
        super().__init__(responses=[])
        self._handler = handler

    def bind_tools(self, tools, **kwargs):
        return self

    def _generate(self, messages, stop=None, run_manager=None, **kwargs):
        reply = self._handler(messages)
        return ChatResult(generations=[ChatGeneration(message=reply)])


def test_read_tool_exceptions_return_sanitized_tool_message_for_model_recovery(tmp_path: Path) -> None:
    """只读工具抛出异常或超时时交回脱敏错误消息，模型可修正调用并完成运行。"""

    async def exercise() -> None:
        engine = create_async_engine(f"sqlite+aiosqlite:///{tmp_path / 'recovery.db'}")
        sessions = async_sessionmaker(engine, expire_on_commit=False)
        try:
            async with engine.begin() as connection:
                await connection.run_sync(Base.metadata.create_all)
            async with sessions.begin() as db:
                db.add(Admin(id=1, username="u", password="unused"))
                run = await create_run(db, 1, input_text="尝试恢复工具异常", tool_timeout_seconds=1)

            @tool
            async def flaky_read(mode: str) -> str:
                """模拟异常、HTTP 错误、超时和最终成功。"""
                if mode == "secret_boom":
                    raise ValueError("secret-dsn://internal:pw")
                if mode == "http_400":
                    req = httpx.Request("GET", "https://internal.local/api?key=secret")
                    resp = httpx.Response(400, request=req)
                    resp.raise_for_status()
                if mode == "slow":
                    await asyncio.sleep(5)
                return "final-ok"

            observed: list[tuple[str, dict]] = []

            def on_model(messages) -> AIMessage:
                tool_msgs = [m for m in messages if isinstance(m, ToolMessage)]
                step = len(tool_msgs)
                if step == 0:
                    return AIMessage(content="", tool_calls=[{"id": "c1", "name": "flaky_read", "args": {"mode": "secret_boom"}}])
                if step >= 4:
                    return AIMessage(content="全部恢复完成")
                last = tool_msgs[-1]
                payload = json.loads(last.content)
                observed.append((last.status, payload))
                if step == 1:
                    return AIMessage(content="", tool_calls=[{"id": "c2", "name": "flaky_read", "args": {"mode": "http_400"}}])
                if step == 2:
                    return AIMessage(content="", tool_calls=[{"id": "c3", "name": "flaky_read", "args": {"mode": "slow"}}])
                return AIMessage(content="", tool_calls=[{"id": "c4", "name": "flaky_read", "args": {"mode": "ok"}}])

            async def resolve_tools(_db, _run):
                return [flaky_read], {}

            result = await execute_text_run(
                sessions,
                run.id,
                _InspectingModel(on_model),
                tmp_path / "cp.db",
                resolve_tools=resolve_tools,
                timeout_seconds=15,
                lease_seconds=2,
                poll_seconds=0.1,
            )
            assert result.state == RunState.COMPLETED
            assert observed[0][0] == "error" and observed[0][1]["error"] == RunCallFailure.EXECUTION_ERROR
            assert observed[0][1]["retryable"] is False and "secret-dsn" not in json.dumps(observed[0][1])
            assert observed[1][1]["error"] == RunCallFailure.REMOTE_ERROR and observed[1][1]["retryable"] is True
            assert "internal.local" not in json.dumps(observed[1][1]) and "secret" not in json.dumps(observed[1][1])
            assert observed[2][1]["error"] == RunCallFailure.TIMEOUT and observed[2][1]["retryable"] is True
        finally:
            await engine.dispose()

    asyncio.run(exercise())


def test_write_tool_behavior_not_sent_vs_result_unknown_and_run_conflict(tmp_path: Path) -> None:
    """写工具确认未发送交回模型，已发出未知异常/超时终止整轮，RunConflictError 仍向外传播。"""

    async def exercise() -> None:
        engine = create_async_engine(f"sqlite+aiosqlite:///{tmp_path / 'write-effects.db'}")
        sessions = async_sessionmaker(engine, expire_on_commit=False)
        try:
            async with engine.begin() as connection:
                await connection.run_sync(Base.metadata.create_all)
            async with sessions.begin() as db:
                db.add(Admin(id=1, username="u", password="unused"))
                run_not_sent = await create_run(db, 1, input_text="未发送失败")
                run_unknown = await create_run(db, 1, input_text="已发送未知结果", tool_timeout_seconds=1)
                run_timeout = await create_run(db, 1, input_text="已发送超时", tool_timeout_seconds=1)

            @tool
            async def write_not_sent() -> str:
                """调用尚未发出前在预检阶段失败。"""
                raise ToolNotSentError("MCP 凭据未授权共享")

            @tool
            async def write_boom() -> str:
                """远端执行失败导致结果不明。"""
                raise RuntimeError("remote side-effect unknown")

            @tool
            async def write_slow() -> str:
                """写入请求超时导致结果不明。"""
                await asyncio.sleep(5)
                return "ok"

            def make_write_resolver(target_tool):
                async def resolve(_db, _run):
                    spec = ToolSpec(
                        name=target_tool.name,
                        factory=lambda _ctx: target_tool,
                        enabled=lambda _run: True,
                        requires_approval=False,
                        effect=ToolEffect.WRITE,
                        recovery=RecoveryPolicy.IDEMPOTENT,
                        policy_verified=True,
                    )
                    return [attach_tool_spec(target_tool, spec)], {}

                return resolve

            not_sent_seen: list[tuple[str, dict]] = []

            def model_not_sent(messages) -> AIMessage:
                tool_msgs = [m for m in messages if isinstance(m, ToolMessage)]
                if not tool_msgs:
                    return AIMessage(content="", tool_calls=[{"id": "w1", "name": "write_not_sent", "args": {}}])
                not_sent_seen.append((tool_msgs[-1].status, json.loads(tool_msgs[-1].content)))
                return AIMessage(content="未写入已说明")

            done = await execute_text_run(
                sessions,
                run_not_sent.id,
                _InspectingModel(model_not_sent),
                tmp_path / "cp1.db",
                resolve_tools=make_write_resolver(write_not_sent),
            )
            assert done.state == RunState.COMPLETED
            assert not_sent_seen[0][0] == "error"
            assert not_sent_seen[0][1]["error"] == RunCallFailure.PERMISSION_DENIED

            boom_turns = 0

            def model_unknown(messages) -> AIMessage:
                nonlocal boom_turns
                boom_turns += 1
                if boom_turns == 1:
                    return AIMessage(content="", tool_calls=[{"id": "w2", "name": "write_boom", "args": {}}])
                raise AssertionError("result_unknown write error must abort without handing back to model")

            failed = await execute_text_run(
                sessions,
                run_unknown.id,
                _InspectingModel(model_unknown),
                tmp_path / "cp2.db",
                resolve_tools=make_write_resolver(write_boom),
            )
            assert failed.state == RunState.FAILED
            assert failed.failure_code == RunRuntimeFailureReason.TOOL

            timed_out = await execute_text_run(
                sessions,
                run_timeout.id,
                _InspectingModel(
                    lambda _msgs: AIMessage(content="", tool_calls=[{"id": "w3", "name": "write_slow", "args": {}}]),
                ),
                tmp_path / "cp3.db",
                resolve_tools=make_write_resolver(write_slow),
            )
            assert timed_out.state == RunState.TIMED_OUT
            assert timed_out.failure_code == RunTimeoutReason.TOOL

            async with sessions.begin() as db:
                run_conflict = await create_run(db, 1, input_text="租约冲突")
            async with sessions.begin() as db:
                claimed = await claim_run(db, run_conflict.id, lease_seconds=30)
            class _ConflictTool:
                name = "fixture"

                async def ainvoke(self, _payload, config=None):
                    del config
                    raise RunConflictError("lease lost")

            with pytest.raises(RunConflictError):
                await execute_governed_tool_call(
                    sessions=sessions,
                    run_id=run_conflict.id,
                    owner_id=run_conflict.owner_id,
                    lease_token=claimed.lease_token,
                    settings=AppSettings(),
                    state={},
                    call={"name": "fixture", "id": "c-conflict", "args": {}},
                    tools_by_name={"fixture": _ConflictTool()},
                    tool_specs={},
                    allowed_names=frozenset({"fixture"}),
                    deferred_tools={},
                    managed_tool_names=frozenset(),
                    active_skill_allowed=None,
                    session_allowed_names=frozenset(),
                    approved_call_ids=set(),
                    tool_call_semaphore=asyncio.Semaphore(2),
                    tool_timeout_seconds=5,
                    batch_size=1,
                    action_batch_size=1,
                    control_plane=False,
                )
        finally:
            await engine.dispose()

    asyncio.run(exercise())
