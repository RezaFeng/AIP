# -*- coding: utf-8 -*-
"""验证工具参数同轮自纠、脚本拒绝反馈与执行异常写保护恢复。"""

import asyncio
import httpx
import json
import pytest
from pathlib import Path
from pydantic import BaseModel
from pydantic_ai.messages import ToolCallPart, ToolReturnPart
from sqlalchemy import select
from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine
from typing import ClassVar
from app.core.config import get_config
from app.core.enums.common import UserRole, Visibility
from app.core.enums.run import RunCallFailure, RunEventType, RunRuntimeFailureReason, RunState, RunTimeoutReason
from app.core.enums.tool import RecoveryPolicy, ScriptLanguage, ToolEffect, ToolFeedbackFailure, ToolInvocationState, ToolKind
from app.core.settings import AppSettings
from app.models.agent import AgentConfig
from app.models.auth import Admin
from app.models.base import Base
from app.models.run import AgentRunEvent
from app.models.tool import AgentTool, ToolInvocation, UserTool, UserToolVersion
from app.services.harness.engine import execute_text_run
from app.services.runs.lifecycle import RunConflictError, claim_run, create_run
from app.services.sandbox.script_runner import run_script
from app.services.tools.assembly import make_worker_tool_resolver
from app.services.tools.call_runner import execute_governed_tool_call
from app.services.tools.execution import ToolFeedbackError, ToolNotSentError
from app.services.tools.user_tools import snapshot_run_tools
from app.services.worker.lease import make_single_run_lease_watcher
from tests.support.models import (
    ScriptedChatModel,
    ai_text,
    ai_tool_calls,
    extract_tool_returns,
    make_test_bound_tool,
    resolved_toolset,
)


# ── test_tool_arguments ──

def report_schema() -> dict:
    """保留真实失败的五个字段与必填约束，不复制施工文档或模型审查结论。"""
    return {
        "type": "object",
        "properties": {
            "plan_name": {
                "type": "string",
            },
            "summary": {
                "type": "string",
            },
            "review_complete": {
                "type": "boolean",
            },
            "unchecked_scope": {
                "type": "string",
            },
            "findings": {
                "type": "array",
            },
        },
        "required": ["plan_name", "summary", "review_complete", "unchecked_scope", "findings"],
        "additionalProperties": False,
    }


class ArgumentRepairModel(ScriptedChatModel):
    """从工具错误中读取字段问题，再生成完整参数。"""

    errors: ClassVar[list[ToolReturnPart]] = []

    async def _next_response(self, messages, model_settings, model_request_parameters):
        """检查反馈能指导修正，且没有泄漏原始输入值与内部异常。"""
        failures = [part for part in extract_tool_returns(messages) if part.outcome != "success"]
        if failures:
            self.errors.extend(failures)
            first = json.loads(str(failures[0].content))
            assert first["error"] == "invalid_tool_arguments"
            assert first["retryable"] is True
            feedback = json.dumps(first, ensure_ascii=False)
            assert "unchecked_scope" in feedback and "findings" in feedback
            assert "PRIVATE-REVIEW-TEXT" not in feedback and "ValidationError" not in feedback
            if len(failures) > 1:
                latest = json.loads(str(failures[-1].content))
                assert latest["error"] == "execution_error"
                assert "PRIVATE-RUNTIME-DIAGNOSTIC" not in str(failures[-1].content)
        return await super()._next_response(messages, model_settings, model_request_parameters)


@pytest.mark.parametrize("kind", ["script", "mcp"])
@pytest.mark.parametrize("execution_fails", [False, True])
def test_missing_script_fields_can_be_repaired_in_same_run(tmp_path: Path, monkeypatch, kind: str, execution_fails: bool) -> None:
    """复现本次缺少 unchecked_scope/findings 的失败，校验修正前不启动脚本。"""

    async def exercise() -> None:
        """执行真实运行时和正式 worker 工具，仅替代最后的沙箱执行边界。"""
        engine = create_async_engine(f"sqlite+aiosqlite:///{tmp_path / 'arguments.db'}")
        sessions = async_sessionmaker(engine, expire_on_commit=False)
        executed = []
        ArgumentRepairModel.errors.clear()

        async def sandbox(language, source, arguments, timeout, **kwargs):
            """只接受完整参数，错误输入不得穿过执行边界。"""
            assert arguments["unchecked_scope"] == "" and arguments["findings"] == []
            executed.append(arguments)
            if execution_fails:
                raise RuntimeError("PRIVATE-RUNTIME-DIAGNOSTIC")
            return '{"checked": true}'

        from mcp.types import CallToolResult, TextContent

        async def remote(auth, name, arguments, timeout, **kwargs):
            text = await sandbox("mcp", "", arguments, timeout)
            return CallToolResult(content=[TextContent(type="text", text=text)], isError=False)

        import app.services.tools.user_tools as managed_tools

        monkeypatch.setattr(managed_tools, "run_script", sandbox)
        monkeypatch.setattr("app.services.mcp.tool_source.call_mcp_tool", remote)
        try:
            async with engine.begin() as connection:
                await connection.run_sync(Base.metadata.create_all)
            async with sessions.begin() as db:
                from app.models.mcp import AgentMcpConnection, McpConnection, McpConnectionTool
                from app.services.mcp.bindings import mcp_model_tool_name, snapshot_run_mcp_tools

                db.add(Admin(id=1, username="argument-user", password="unused", role="user"))
                db.add(AgentConfig(id=1, owner_id=1, name="参数修正测试", default_model_id=1))
                schema = report_schema()
                if kind == "mcp":
                    db.add(
                        McpConnection(
                            id=1,
                            owner_id=1,
                            name="review_srv",
                            version=1,
                            config={"transport": "streamable_http", "url": "https://example.invalid/mcp", "auth_type": "none", "headers": {}},
                            enabled=True,
                            approval_mode="never",
                            share_credentials=False,
                        )
                    )
                    db.add(
                        McpConnectionTool(
                            id=1,
                            connection_id=1,
                            remote_name="review",
                            description="校验报告字段",
                            input_schema=schema,
                            annotations={},
                            effect="write",
                            enabled=True,
                        )
                    )
                    db.add(AgentMcpConnection(agent_id=1, connection_id=1, selection_mode="all", allowed_tool_names=[], approval_mode="never"))
                    await db.flush()
                    run = await create_run(db, 1, agent_id=1, input_text="检查参数修正", max_model_calls=3, max_tool_calls=2)
                    await snapshot_run_mcp_tools(db, run.id, 1, 1)
                    called_name = mcp_model_tool_name(1, "review")
                else:
                    db.add(
                        UserTool(
                            id=1,
                            owner_id=1,
                            name="check_report",
                            description="校验报告字段",
                            kind="script",
                            visibility="private",
                            enabled=True,
                            current_version=1,
                        ),
                    )
                    db.add(
                        UserToolVersion(
                            tool_id=1,
                            version=1,
                            content_hash="a" * 64,
                            input_schema=schema,
                            effect="read",
                            requires_approval=False,
                            verified=True,
                            script_language="python",
                            source_code="print('{}')",
                            environment_image="sha256:" + "a" * 64,
                        ),
                    )
                    db.add(AgentTool(agent_id=1, tool_id=1, tool_version=1))
                    await db.flush()
                    run = await create_run(db, 1, agent_id=1, input_text="检查参数修正", max_model_calls=3, max_tool_calls=2)
                    await snapshot_run_tools(db, run.id, 1, 1)
                    called_name = "check_report"
            invalid = {
                "plan_name": "测试方案",
                "summary": "PRIVATE-REVIEW-TEXT",
                "review_complete": True,
            }
            valid = {
                **invalid,
                "unchecked_scope": "",
                "findings": [],
            }
            model = ArgumentRepairModel(
                responses=[
                    ai_tool_calls([{"name": called_name, "args": invalid, "id": "missing-fields"}]),
                    ai_tool_calls([{"name": called_name, "args": valid, "id": "corrected-fields"}]),
                    ai_text("参数已修正且校验完成"),
                ],
            )
            result = await execute_text_run(
                sessions,
                run.id,
                model,
                resolve_tools=make_worker_tool_resolver(sessions),
                lease_seconds=10,
                poll_seconds=1,
            )
            if execution_fails and kind == "mcp":
                assert result.state == "failed" and result.failure_code == "tool_error"
                assert result.tool_call_count == 2 and result.model_call_count == 2
            else:
                assert result.state == "completed", result.failure_code
                assert result.tool_call_count == 2 and result.model_call_count == 3
            assert len(executed) == 1 and ArgumentRepairModel.errors
            async with sessions() as db:
                invocations = (await db.scalars(select(ToolInvocation).where(ToolInvocation.run_id == run.id).order_by(ToolInvocation.id))).all()
                assert [(item.state, item.failure_code) for item in invocations] == [
                    ("failed", "invalid_tool_arguments"),
                    (
                        ("unknown" if kind == "mcp" else "failed") if execution_fails else "completed",
                        ("external_result_unknown" if kind == "mcp" else "execution_error") if execution_fails else None,
                    ),
                ]
                events = list(await db.scalars(select(AgentRunEvent.event_type).where(AgentRunEvent.run_id == run.id)))
                assert events.count("tool_failed") == (2 if execution_fails else 1)
                assert events.count("tool_completed") == (0 if execution_fails else 1)
                if execution_fails and kind == "mcp":
                    failed_event = await db.scalar(
                        select(AgentRunEvent)
                        .where(AgentRunEvent.run_id == run.id, AgentRunEvent.event_type == "tool_failed")
                        .order_by(AgentRunEvent.sequence.desc()),
                    )
                    assert failed_event.failure_code == "external_result_unknown"
        finally:
            await engine.dispose()

    asyncio.run(exercise())


def test_argument_feedback_is_bounded_and_contains_no_values() -> None:
    """大量嵌套类型错误只返回有限字段路径与规则，不回显私有业务值。"""
    from app.services.tools.execution import ToolArgumentsError, validate_tool_arguments

    schema = {
        "type": "object",
        "properties": {
            "findings": {
                "type": "array",
                "items": {
                    "type": "integer",
                },
            },
        },
    }
    with pytest.raises(ToolArgumentsError) as error:
        validate_tool_arguments(
            schema,
            {
                "findings": ["PRIVATE-REVIEW-TEXT" * 100] * 1000,
            },
        )
    payload = json.loads(str(error.value))
    assert payload["truncated"] is True and len(payload["issues"]) == 8
    assert all(issue["rule"] == "type" and issue["path"].startswith("/findings/") for issue in payload["issues"])
    assert "PRIVATE-REVIEW-TEXT" not in str(error.value) and len(str(error.value)) < 2048


def test_only_argument_errors_are_recoverable() -> None:
    """依赖、授权及外部执行错误不能被参数修正通道误吞或泄露给模型；Pydantic 校验异常转受控 ToolArgumentsError。"""
    from pydantic import ValidationError as PydanticValidationError
    from app.services.tools.execution import (
        ToolArgumentsError,
        format_pydantic_validation_error,
        is_tool_argument_error,
    )

    class _StrictPayload(BaseModel):
        count: int
        label: str

    with pytest.raises(PydanticValidationError) as exc_info:
        _StrictPayload.model_validate({"count": "PRIVATE-BAD-VALUE"})
    formatted = format_pydantic_validation_error(exc_info.value)
    assert isinstance(formatted, ToolArgumentsError)
    assert isinstance(formatted, ToolFeedbackError)
    assert is_tool_argument_error(str(formatted)) is True
    assert "PRIVATE-BAD-VALUE" not in str(formatted)
    assert not is_tool_argument_error("not-json")
    assert not is_tool_argument_error('{"error":"upstream"}')


# ── test_tool_error_recovery ──

def _make_inspecting_model(handler) -> ScriptedChatModel:
    """记录每轮接收到的 ToolReturnPart 并按剧本响应。"""
    return ScriptedChatModel(handler=lambda messages, _settings, _params: handler(messages))


class _FlakyReadArgs(BaseModel):
    mode: str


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

            flaky_tool = make_test_bound_tool("flaky_read", flaky_read, args_model=_FlakyReadArgs)

            observed: list[tuple[str, dict]] = []

            def on_model(messages):
                tool_parts = extract_tool_returns(messages)
                step = len(tool_parts)
                if step == 0:
                    return ai_tool_calls([{"id": "c1", "name": "flaky_read", "args": {"mode": "secret_boom"}}])
                if step >= 4:
                    return ai_text("全部恢复完成")
                last = tool_parts[-1]
                payload = json.loads(str(last.content))
                observed.append((last.outcome, payload))
                if step == 1:
                    return ai_tool_calls([{"id": "c2", "name": "flaky_read", "args": {"mode": "http_400"}}])
                if step == 2:
                    return ai_tool_calls([{"id": "c3", "name": "flaky_read", "args": {"mode": "slow"}}])
                return ai_tool_calls([{"id": "c4", "name": "flaky_read", "args": {"mode": "ok"}}])

            async def resolve_tools(_db, _run):
                return resolved_toolset([flaky_tool])

            result = await execute_text_run(
                sessions,
                run.id,
                _make_inspecting_model(on_model),
                resolve_tools=resolve_tools,
                timeout_seconds=15,
                lease_seconds=2,
                poll_seconds=0.1,
                lease_watcher=make_single_run_lease_watcher,
            )
            assert result.state == RunState.COMPLETED
            assert observed[0][0] == "failed" and observed[0][1]["error"] == RunCallFailure.EXECUTION_ERROR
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

            async def write_not_sent() -> str:
                """调用尚未发出前在预检阶段失败。"""
                raise ToolNotSentError("MCP 凭据未授权共享", failure_code=RunCallFailure.PERMISSION_DENIED)

            async def write_boom() -> str:
                """远端执行失败导致结果不明。"""
                raise RuntimeError("remote side-effect unknown")

            async def write_slow() -> str:
                """写入请求超时导致结果不明。"""
                await asyncio.sleep(5)
                return "ok"

            def make_write_resolver(name: str, fn):
                bound = make_test_bound_tool(
                    name,
                    fn,
                    requires_approval=False,
                    effect=ToolEffect.WRITE,
                    recovery=RecoveryPolicy.IDEMPOTENT,
                    policy_verified=True,
                )

                async def resolve(_db, _run):
                    return resolved_toolset([bound])

                return resolve

            not_sent_seen: list[tuple[str, dict]] = []

            def model_not_sent(messages):
                tool_parts = extract_tool_returns(messages)
                if not tool_parts:
                    return ai_tool_calls([{"id": "w1", "name": "write_not_sent", "args": {}}])
                not_sent_seen.append((tool_parts[-1].outcome, json.loads(str(tool_parts[-1].content))))
                return ai_text("未写入已说明")

            done = await execute_text_run(
                sessions,
                run_not_sent.id,
                _make_inspecting_model(model_not_sent),
                resolve_tools=make_write_resolver("write_not_sent", write_not_sent),
            )
            assert done.state == RunState.COMPLETED
            assert not_sent_seen[0][0] == "failed"
            assert not_sent_seen[0][1]["error"] == RunCallFailure.PERMISSION_DENIED

            boom_turns = 0

            def model_unknown(messages):
                nonlocal boom_turns
                boom_turns += 1
                if boom_turns == 1:
                    return ai_tool_calls([{"id": "w2", "name": "write_boom", "args": {}}])
                raise AssertionError("result_unknown write error must abort without handing back to model")

            failed = await execute_text_run(
                sessions,
                run_unknown.id,
                _make_inspecting_model(model_unknown),
                resolve_tools=make_write_resolver("write_boom", write_boom),
            )
            assert failed.state == RunState.FAILED
            assert failed.failure_code == RunRuntimeFailureReason.TOOL

            timed_out = await execute_text_run(
                sessions,
                run_timeout.id,
                _make_inspecting_model(
                    lambda _msgs: ai_tool_calls([{"id": "w3", "name": "write_slow", "args": {}}]),
                ),
                resolve_tools=make_write_resolver("write_slow", write_slow),
            )
            assert timed_out.state == RunState.TIMED_OUT
            assert timed_out.failure_code == RunTimeoutReason.TOOL

            async with sessions.begin() as db:
                run_conflict = await create_run(db, 1, input_text="租约冲突")
            async with sessions.begin() as db:
                claimed = await claim_run(db, run_conflict.id, lease_seconds=30)

            async def _raise_conflict() -> str:
                raise RunConflictError("lease lost")

            conflict_tool = make_test_bound_tool("fixture", _raise_conflict)

            with pytest.raises(RunConflictError):
                await execute_governed_tool_call(
                    sessions=sessions,
                    run_id=run_conflict.id,
                    owner_id=run_conflict.owner_id,
                    lease_token=claimed.lease_token,
                    settings=AppSettings(),
                    state={},
                    call=ToolCallPart(tool_name="fixture", args={}, tool_call_id="c-conflict"),
                    tools_by_name={"fixture": conflict_tool},
                    tool_specs={"fixture": conflict_tool.spec},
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


# ── test_script_feedback ──

SOURCE = """import json, sys
payload = json.load(sys.stdin)
if payload['unchecked_scope'] not in payload['summary']:
    print('部分审查须在 summary 中逐字写明 unchecked_scope', file=sys.stderr)
    sys.exit(1)
print(json.dumps({'issue_count': len(payload['findings'])}))
"""


class ScriptRepairModel(ScriptedChatModel):
    """确认正式 ToolReturnPart 带有业务修正提示。"""

    async def _next_response(self, messages, model_settings, model_request_parameters):
        """检查脚本主动拒绝输入的受控反馈后返回下一条预设响应。"""
        errors = [part for part in extract_tool_returns(messages) if part.outcome != "success"]
        if errors:
            feedback = json.loads(str(errors[-1].content))
            assert feedback["error"] == "script_input_rejected"
            assert feedback["retryable"] is True
            assert "summary" in feedback["message"] and "unchecked_scope" in feedback["message"]
        return await super()._next_response(messages, model_settings, model_request_parameters)


@pytest.mark.parametrize("effect", [ToolEffect.READ, ToolEffect.WRITE])
def test_script_business_validation_can_be_repaired(tmp_path: Path, effect: ToolEffect) -> None:
    """使用真实 Docker、worker、图和调用审计复现跨字段校验错误后的修正。"""

    async def exercise():
        """使用隔离数据库及真实沙箱核对只读纠正与写工具禁止重放。"""
        engine = create_async_engine(f"sqlite+aiosqlite:///{tmp_path / 'feedback.db'}")
        sessions = async_sessionmaker(engine, expire_on_commit=False)
        try:
            image = get_config().SCRIPT_SANDBOX_IMAGE
            async with engine.begin() as connection:
                await connection.run_sync(Base.metadata.create_all)
            async with sessions.begin() as db:
                db.add(Admin(id=1, username="script-feedback-user", password="unused", role=UserRole.USER))
                db.add(AgentConfig(id=1, owner_id=1, name="脚本反馈测试", default_model_id=1))
                db.add(
                    UserTool(
                        id=1,
                        owner_id=1,
                        name="check_report",
                        description="校验报告",
                        kind=ToolKind.SCRIPT,
                        visibility=Visibility.PRIVATE,
                        enabled=True,
                        current_version=1,
                    ),
                )
                db.add(
                    UserToolVersion(
                        tool_id=1,
                        version=1,
                        content_hash="a" * 64,
                        effect=effect,
                        recovery_policy=RecoveryPolicy.MANUAL if effect == ToolEffect.WRITE else RecoveryPolicy.SAFE,
                        requires_approval=False,
                        verified=True,
                        script_language=ScriptLanguage.PYTHON,
                        source_code=SOURCE,
                        environment_image=image,
                        input_schema={
                            "type": "object",
                            "properties": {
                                "summary": {
                                    "type": "string",
                                },
                                "unchecked_scope": {
                                    "type": "string",
                                },
                                "findings": {
                                    "type": "array",
                                },
                            },
                            "required": ["summary", "unchecked_scope", "findings"],
                        },
                    ),
                )
                db.add(AgentTool(agent_id=1, tool_id=1, tool_version=1))
                await db.flush()
                run = await create_run(db, 1, agent_id=1, input_text="审查方案", max_model_calls=3, max_tool_calls=2)
                await snapshot_run_tools(db, run.id, 1, 1)
            invalid = {
                "summary": "本次仅核查部分内容",
                "unchecked_scope": "附件计算书",
                "findings": [
                    {
                        "problem": "示例问题",
                    },
                ],
            }
            repaired = {
                **invalid,
                "summary": "本次未核查附件计算书",
            }
            model = ScriptRepairModel(
                responses=[
                    ai_tool_calls([{"name": "check_report", "args": invalid, "id": "scope-mismatch"}]),
                    ai_tool_calls([{"name": "check_report", "args": repaired, "id": "scope-repaired"}]),
                    ai_text("报告校验完成"),
                ],
            )
            result = await execute_text_run(
                sessions,
                run.id,
                model,
                resolve_tools=make_worker_tool_resolver(sessions),
                lease_seconds=10,
                poll_seconds=1,
            )
            assert result.state == (RunState.COMPLETED if effect == ToolEffect.READ else RunState.FAILED), result.failure_code
            assert result.tool_call_count == (2 if effect == ToolEffect.READ else 1)
            assert result.model_call_count == (3 if effect == ToolEffect.READ else 1)
            assert invalid["findings"] == repaired["findings"]
            async with sessions() as db:
                invocations = list(await db.scalars(select(ToolInvocation).where(ToolInvocation.run_id == run.id).order_by(ToolInvocation.id)))
                expected = (
                    [(ToolInvocationState.FAILED, ToolFeedbackFailure.SCRIPT_INPUT_REJECTED), (ToolInvocationState.COMPLETED, None)]
                    if effect == ToolEffect.READ
                    else [(ToolInvocationState.UNKNOWN, RunCallFailure.RESULT_UNKNOWN)]
                )
                assert [(item.state, item.failure_code) for item in invocations] == expected
                events = list(await db.scalars(select(AgentRunEvent.event_type).where(AgentRunEvent.run_id == run.id)))
                assert events.count(RunEventType.TOOL_FAILED) == 1
                assert events.count(RunEventType.TOOL_COMPLETED) == (1 if effect == ToolEffect.READ else 0)
                failed_event = await db.scalar(
                    select(AgentRunEvent).where(AgentRunEvent.run_id == run.id, AgentRunEvent.event_type == RunEventType.TOOL_FAILED),
                )
                assert failed_event.failure_code == (ToolFeedbackFailure.SCRIPT_INPUT_REJECTED if effect == ToolEffect.READ else RunCallFailure.RESULT_UNKNOWN)
        finally:
            await engine.dispose()

    asyncio.run(exercise())


@pytest.mark.parametrize(
    "source",
    [
        "raise RuntimeError('PRIVATE-TRACEBACK')",
        "import sys; print('line1\\nline2', file=sys.stderr); sys.exit(1)",
        "import sys; print('x' * 513, file=sys.stderr); sys.exit(1)",
        "import sys; print('{}'); print('rejection', file=sys.stderr); sys.exit(1)",
        "import sys; print('rejection', file=sys.stderr); sys.exit(2)",
        "import sys; sys.stderr.buffer.write(b'\\xff'); sys.exit(1)",
        "import sys; sys.stderr.buffer.write(b'\\x1b[31mprivate'); sys.exit(1)",
    ],
)
def test_script_crashes_and_logs_stay_opaque(source: str) -> None:
    """堆栈、多行日志、混杂输出及其他退出码不自动成为可重试业务反馈。"""
    with pytest.raises(ValueError, match="^脚本执行失败$"):
        asyncio.run(run_script(ScriptLanguage.PYTHON, source, {}, 10))
