import asyncio
import hashlib
import json
import time
from collections.abc import Callable, Mapping
from contextlib import suppress
from typing import Any, Literal
from uuid import NAMESPACE_URL, uuid5

from loguru import logger
from pydantic_ai.messages import ToolCallPart, ToolReturnPart
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from app.core.enums.observability import SpanKind, SpanStatus
from app.core.enums.run import RunCallFailure, RunCallKind, RunEventType, call_failure_message
from app.core.enums.skill import SkillActivityPhase
from app.core.enums.tool import ToolEffect, ToolFeedbackFailure, ToolInvocationState
from app.core.settings import AppSettings
from app.models.run import AgentRun, AgentRunEvent
from app.models.tool import ToolInvocation
from app.services.agents.access import can_access_run_agent
from app.services.runs.events import append_tool_event
from app.services.runs.hooks import (
    RunTraceScope,
    new_trace_id,
    now_ms,
    run_root_span_id,
    trace_span,
)
from app.services.tools.approval import denied_in_run
from app.services.runs.lifecycle import RunConflictError, reserve_tool_call
from app.services.runs.streaming.bus import notify_run_event
from app.services.tools.execution import (
    DeferredToolCallSignal,
    RemoteCallTimeoutError,
    RemoteToolError,
    ScriptInputToolError,
    ToolArgumentsError,
    ToolExecutionError,
    ToolFeedbackError,
    ToolInvocationRuntime,
    ToolLeaseKind,
    build_tool_event_preview,
    effective_tool_timeout,
    extract_stored_result_artifact_id,
    is_confirmed_tool_error,
    is_tool_argument_error,
    record_tool_execution_metric,
    redact_sensitive_value,
    request_not_sent,
    summarize_tool_call_activity,
    tool_exception_failure,
    tool_execution_slot,
    tool_result_failure,
)
from app.services.tools.registry import (
    BoundTool,
    ToolContext,
    ToolResultPayload,
    ToolSpec,
    selected_deferred_tools,
)

_RETRYABLE_TOOL_FAILURES = frozenset(
    {
        RunCallFailure.TIMEOUT,
        RunCallFailure.INVALID_ARGUMENTS,
        RunCallFailure.INPUT_REJECTED,
        RunCallFailure.RATE_LIMITED,
        RunCallFailure.CONNECTION_FAILED,
        RunCallFailure.REMOTE_ERROR,
        RunCallFailure.RESPONSE_LIMIT,
    }
)


class ToolExecutionTimeoutError(Exception):
    pass


def tool_error_part(
    exc: Exception,
    failure_code: RunCallFailure,
    *,
    tool_call_id: str,
    tool_name: str,
    outcome: Literal["failed", "denied"] = "failed",
) -> ToolReturnPart:
    if isinstance(exc, (ToolArgumentsError, ScriptInputToolError, RemoteToolError, RemoteCallTimeoutError)):
        content = str(exc)
    else:
        raw_detail = str(exc).strip()
        if isinstance(exc, ToolFeedbackError) and raw_detail:
            redacted_detail = redact_sensitive_value(raw_detail)
            detail_str = redacted_detail if isinstance(redacted_detail, str) else str(redacted_detail)
            parsed_feedback = None
            if detail_str.startswith("{") and len(detail_str) <= 16 * 1024:
                with suppress(ValueError, TypeError):
                    candidate = json.loads(detail_str)
                    if isinstance(candidate, dict) and isinstance(candidate.get("error"), str):
                        parsed_feedback = candidate
            if parsed_feedback is not None:
                content = detail_str
            else:
                content = json.dumps(
                    {
                        "error": failure_code.value,
                        "message": detail_str[:2000],
                        "retryable": failure_code in _RETRYABLE_TOOL_FAILURES,
                    },
                    ensure_ascii=False,
                )
        elif raw_detail and failure_code in {RunCallFailure.INVALID_ARGUMENTS, RunCallFailure.INPUT_REJECTED}:
            detail = str(redact_sensitive_value(raw_detail))[:2000]
            content = json.dumps(
                {
                    "error": failure_code.value,
                    "message": detail,
                    "retryable": failure_code in _RETRYABLE_TOOL_FAILURES,
                },
                ensure_ascii=False,
            )
        else:
            content = json.dumps(
                {
                    "error": failure_code.value,
                    "message": call_failure_message(failure_code),
                    "retryable": failure_code in _RETRYABLE_TOOL_FAILURES,
                },
                ensure_ascii=False,
            )
    return ToolReturnPart(
        tool_name=tool_name,
        content=content,
        tool_call_id=tool_call_id,
        metadata={"is_error": True},
        outcome=outcome,
    )


async def record_deferred_tool_completed(
    *,
    sessions: async_sessionmaker[AsyncSession],
    run_id: str,
    lease_token: str,
    call_id: str,
    tool_name: str,
    content: Any,
    spec: ToolSpec | None = None,
    task_id: str | None = None,
    settings: AppSettings | None = None,
) -> None:
    """在非重放恢复延迟工具（ask_user / delegation）后补写 TOOL_COMPLETED 事件。"""
    active = settings if settings is not None else AppSettings()
    tool_call_id = str(uuid5(NAMESPACE_URL, f"{run_id}:{call_id}"))
    call_kind = spec.call_kind if spec is not None else RunCallKind.TOOL
    display_name = (spec.display_name or tool_name) if spec is not None else tool_name
    output_preview, output_truncated = build_tool_event_preview(content)
    with suppress(RunConflictError):
        async with sessions.begin() as db:
            await append_tool_event(
                db,
                run_id,
                lease_token,
                RunEventType.TOOL_COMPLETED,
                tool_call_id,
                tool_name,
                call_kind=call_kind,
                display_name=display_name,
                task_id=task_id,
                output_preview=output_preview,
                output_truncated=output_truncated,
                ts_ms=now_ms(),
            )
    await notify_run_event(run_id, redis_enabled=active.run.redis_enabled)


async def execute_governed_tool_call(
    *,
    sessions: async_sessionmaker[AsyncSession],
    run_id: str,
    owner_id: int | None,
    lease_token: str,
    settings: AppSettings,
    state: Mapping[str, Any],
    call: ToolCallPart,
    tools_by_name: Mapping[str, BoundTool],
    tool_specs: Mapping[str, ToolSpec],
    allowed_names: frozenset[str],
    deferred_tools: Mapping[str, BoundTool],
    managed_tool_names: frozenset[str],
    active_skill_allowed: set[str] | None,
    session_allowed_names: frozenset[str],
    approved_call_ids: set[str],
    tool_call_semaphore: asyncio.Semaphore,
    tool_timeout_seconds: int,
    batch_size: int,
    action_batch_size: int,
    control_plane: bool,
    task_id: str | None = None,
    trace_scope: RunTraceScope | None = None,
    step_index: int | None = None,
    on_tool_span: Callable[[str], None] | None = None,
) -> ToolReturnPart:
    tool_name = call.tool_name
    spec = tool_specs.get(tool_name)

    async def run_inner() -> ToolReturnPart:
        return await _execute_authorized_call(
            sessions=sessions,
            run_id=run_id,
            lease_token=lease_token,
            settings=settings,
            state=state,
            call=call,
            tools_by_name=tools_by_name,
            tool_specs=tool_specs,
            allowed_names=allowed_names,
            deferred_tools=deferred_tools,
            managed_tool_names=managed_tool_names,
            active_skill_allowed=active_skill_allowed,
            session_allowed_names=session_allowed_names,
            approved_call_ids=approved_call_ids,
            tool_timeout_seconds=tool_timeout_seconds,
            batch_size=batch_size,
            action_batch_size=action_batch_size,
            control_plane=control_plane,
            task_id=task_id,
            trace_scope=trace_scope,
            step_index=step_index,
            on_tool_span=on_tool_span,
        )

    is_unknown_or_unbound = tool_name not in allowed_names or (
        tool_name not in tools_by_name and tool_name not in deferred_tools
    )
    if control_plane or is_unknown_or_unbound or (spec is not None and not spec.uses_execution_slot):
        return await run_inner()

    async with tool_call_semaphore:
        resolved_owner = owner_id
        if resolved_owner is None:
            async with sessions() as db:
                run = await db.get(AgentRun, run_id)
                if run is None:
                    raise PermissionError("运行不存在")
                resolved_owner = run.owner_id
        async with tool_execution_slot(
            sessions,
            resolved_owner,
            run_id,
            ToolLeaseKind.CALL,
            tool_timeout_seconds,
            settings=settings.run,
        ):
            return await run_inner()


async def _execute_authorized_call(
    *,
    sessions: async_sessionmaker[AsyncSession],
    run_id: str,
    lease_token: str,
    settings: AppSettings,
    state: Mapping[str, Any],
    call: ToolCallPart,
    tools_by_name: Mapping[str, BoundTool],
    tool_specs: Mapping[str, ToolSpec],
    allowed_names: frozenset[str],
    deferred_tools: Mapping[str, BoundTool],
    managed_tool_names: frozenset[str],
    active_skill_allowed: set[str] | None,
    session_allowed_names: frozenset[str],
    approved_call_ids: set[str],
    tool_timeout_seconds: int,
    batch_size: int,
    action_batch_size: int,
    control_plane: bool,
    task_id: str | None = None,
    trace_scope: RunTraceScope | None = None,
    step_index: int | None = None,
    on_tool_span: Callable[[str], None] | None = None,
) -> ToolReturnPart:
    tool_name = call.tool_name
    call_id = call.tool_call_id
    args_error: ToolArgumentsError | None = None
    try:
        args = call.args_as_dict(raise_if_invalid=True)
    except (ValueError, AssertionError, TypeError):
        args = {}
        args_error = ToolArgumentsError(
            json.dumps(
                {
                    "error": ToolFeedbackFailure.INVALID_ARGUMENTS,
                    "message": "工具参数不是合法的 JSON 对象，工具未执行。请检查参数格式并使用新的调用 ID 重试。",
                    "retryable": True,
                    "issues": [{"path": "/", "rule": "type"}],
                    "truncated": False,
                },
                ensure_ascii=False,
            )
        )
    if (
        tool_name in deferred_tools
        and tool_name in allowed_names
        and tool_name not in selected_deferred_tools(state, run_id)
    ):
        return ToolReturnPart(
            tool_name=tool_name,
            content="该工具尚未加载。先用 tool_search 搜索其用途或完整调用标识，取得完整参数 Schema 后再调用；本次未执行。",
            tool_call_id=call_id,
            metadata={"is_error": True},
            outcome="failed",
        )
    if tool_name not in allowed_names or tools_by_name.get(tool_name) is None:
        available_names = sorted(tools_by_name.keys())
        available_str = ", ".join(available_names) if available_names else "无"
        deferred_hint = "（另有延迟加载工具可通过 tool_search 按关键词检索）" if deferred_tools else ""
        return ToolReturnPart(
            tool_name=tool_name,
            content=(
                f"工具 '{tool_name}' 不存在或当前运行未启用，本次调用未执行。"
                f"当前可直接调用的工具：{available_str}{deferred_hint}。请改用上述合法工具名称重试。"
            ),
            tool_call_id=call_id,
            metadata={"is_error": True},
            outcome="failed",
        )
    if active_skill_allowed is not None and tool_name in managed_tool_names and tool_name not in active_skill_allowed:
        return ToolReturnPart(
            tool_name=tool_name,
            content=f"当前激活 Skill 的 allowed-tools 未授权调用工具 {tool_name}，本次未执行。",
            tool_call_id=call_id,
            metadata={"is_error": True},
            outcome="denied",
        )
    spec = tool_specs.get(tool_name)
    if spec is not None and spec.exclusive_scope == "turn" and batch_size > 1:
        return ToolReturnPart(
            tool_name=tool_name,
            content=f"{tool_name} 禁止在同一轮与其他工具或重复调用并行执行。请先完成自动工具或在下一轮单独调用 {tool_name}。",
            tool_call_id=call_id,
            metadata={"is_error": True},
            outcome="failed",
        )
    if spec is not None and spec.exclusive_scope == "action" and action_batch_size > 1:
        return ToolReturnPart(
            tool_name=tool_name,
            content=f"{tool_name} 禁止在同一轮与其他执行类工具并行调用（允许与控制面工具同轮调用）。请单独调用 {tool_name}。",
            tool_call_id=call_id,
            metadata={"is_error": True},
            outcome="failed",
        )

    tool_obj = tools_by_name[tool_name]
    tool_call_id = str(uuid5(NAMESPACE_URL, f"{run_id}:{call_id}"))
    event_name = tool_name
    invocation_id = None
    invocation_effect = ToolEffect.READ
    verified_snapshot = None
    active_run_verified = False
    call_timeout = effective_tool_timeout(
        tool_timeout_seconds,
        kind=spec.tool_kind if spec is not None else None,
        timeout_cap=spec.timeout_cap if spec is not None else None,
        settings=settings,
    )
    skill_phase = None
    call_kind = spec.call_kind if spec is not None else RunCallKind.TOOL
    display_name = (spec.display_name or tool_name) if spec is not None else tool_name
    exec_started = time.perf_counter()
    started_at_ms = now_ms()
    owner_id = 0
    resolved_scope = trace_scope

    async with sessions.begin() as db:
        run = await db.get(AgentRun, run_id)
        if not control_plane and await denied_in_run(
            db,
            run_id,
            tool_name,
            call_id,
            args,
            secret_key=settings.run.secret_key,
        ):
            return ToolReturnPart(
                tool_name=tool_name,
                content="用户已拒绝该操作；本轮禁止以新的调用 ID、修改参数或等价工具绕过。该工具未执行，请继续汇总已完成的结果。",
                tool_call_id=call_id,
                metadata={"is_error": True},
                outcome="denied",
            )
        if run is None or not await can_access_run_agent(db, run.agent_id, run.owner_id):
            raise PermissionError("运行授权已失效")
        owner_id = run.owner_id
        if resolved_scope is None:
            resolved_scope = RunTraceScope(
                trace_id=run.trace_id or new_trace_id(),
                run_id=run_id,
                owner_id=run.owner_id,
                parent_span_id=run_root_span_id(run_id),
                parent_run_id=run.parent_run_id,
                session_id=run.session_id,
                agent_id=run.agent_id,
                automation_id=run.automation_id,
            )
        active_run_verified = (
            await ToolContext(sessions, run.id, run.owner_id, lease_token, settings=settings).check_active(
                db,
                enabled=lambda _current: True,
                run=run,
                skip_agent_access=True,
            )
            is not None
        )
        if spec is not None and spec.authorize_call is not None:
            auth = await spec.authorize_call(
                db,
                run,
                tool_call_id,
                call_id,
                lease_token,
                session_allowed_names,
                approved_call_ids,
            )
            call_kind = auth.call_kind
            if auth.display_name is not None:
                display_name = auth.display_name
            if auth.skill_phase is not None:
                skill_phase = auth.skill_phase
            if auth.call_timeout is not None:
                call_timeout = auth.call_timeout
            verified_snapshot = auth.verified_snapshot
            target = auth.audit_target
            if auth.record_invocation and target is not None and target.is_valid:
                invocation_id = tool_call_id
                invocation_effect = auth.invocation_effect
                existing = await db.scalar(select(ToolInvocation).where(ToolInvocation.run_id == run_id, ToolInvocation.call_id == invocation_id))
                if existing is not None:
                    raise PermissionError("该工具调用已有执行记录，禁止自动重放")
                arguments_hash = hashlib.sha256(
                    json.dumps(args, sort_keys=True, ensure_ascii=False, separators=(",", ":"), default=str).encode()
                ).hexdigest()
                if invocation_effect == ToolEffect.WRITE:
                    unknown_query = select(ToolInvocation.id).where(
                        ToolInvocation.run_id == run_id,
                        ToolInvocation.arguments_hash == arguments_hash,
                        ToolInvocation.state == ToolInvocationState.UNKNOWN,
                    )
                    if target.mcp_connection_id is not None:
                        unknown_query = unknown_query.where(
                            ToolInvocation.mcp_connection_id == target.mcp_connection_id,
                            ToolInvocation.mcp_tool_name == target.mcp_tool_name,
                        )
                    else:
                        unknown_query = unknown_query.where(ToolInvocation.tool_id == target.tool_id)
                    if await db.scalar(unknown_query.limit(1)) is not None:
                        raise PermissionError("同一写操作已有结果未知记录，禁止更换调用 ID 自动补做")
                db.add(
                    ToolInvocation(
                        run_id=run_id,
                        call_id=invocation_id,
                        tool_id=target.tool_id,
                        tool_version=target.tool_version,
                        mcp_connection_id=target.mcp_connection_id,
                        mcp_tool_name=target.mcp_tool_name,
                        state=ToolInvocationState.RUNNING,
                        arguments_hash=arguments_hash,
                        is_deleted=0,
                        status=1,
                    )
                )
        if not control_plane and (spec is None or spec.consumes_tool_budget):
            await reserve_tool_call(db, run_id, lease_token)
        existing_started = (
            await db.scalar(
                select(AgentRunEvent.id)
                .where(
                    AgentRunEvent.run_id == run_id,
                    AgentRunEvent.tool_call_id == tool_call_id,
                    AgentRunEvent.event_type == RunEventType.TOOL_STARTED,
                )
                .limit(1)
            )
            if control_plane or (spec is not None and not spec.uses_execution_slot)
            else None
        )
        redacted_args = redact_sensitive_value(args) if isinstance(args, Mapping) else {}
        action_summary = summarize_tool_call_activity(
            tool_name,
            display_name,
            redacted_args if isinstance(redacted_args, Mapping) else None,
            call_kind=call_kind,
        )
        input_preview, input_truncated = build_tool_event_preview(redacted_args)
        if existing_started is None:
            await append_tool_event(
                db,
                run_id,
                lease_token,
                RunEventType.TOOL_STARTED,
                tool_call_id,
                event_name,
                skill_phase=skill_phase,
                call_kind=call_kind,
                display_name=display_name,
                task_id=task_id,
                action_summary=action_summary,
                input_preview=input_preview,
                input_truncated=input_truncated,
                ts_ms=started_at_ms,
            )
    if existing_started is None:
        await notify_run_event(run_id, redis_enabled=settings.run.redis_enabled)

    async with trace_span(
        resolved_scope,
        kind=SpanKind.TOOL.value,
        name=tool_name,
        step_index=step_index,
        tool_call_id=tool_call_id,
        call_kind=call_kind.value if isinstance(call_kind, RunCallKind) else str(call_kind),
        attributes={
            "display_name": display_name,
            "call_kind": call_kind.value if isinstance(call_kind, RunCallKind) else str(call_kind),
            "action_summary": action_summary,
        },
        interrupt_exc_types=(DeferredToolCallSignal,),
    ) as tool_span:
        if on_tool_span is not None:
            on_tool_span(tool_span.record_id)

        try:
            if args_error is not None:
                raise args_error
            tool_runtime = ToolInvocationRuntime(
                tool_call_id=tool_call_id,
                verified_snapshot=verified_snapshot,
                active_run_verified=active_run_verified,
            )
            invoke_ctx = ToolContext(
                sessions,
                run_id,
                owner_id,
                lease_token,
                settings=settings,
                active_call_id=tool_call_id,
                runtime=tool_runtime,
            )
            raw_output = await asyncio.wait_for(
                tool_obj.invoke(invoke_ctx, args),
                timeout=call_timeout,
            )
            if isinstance(raw_output, ToolReturnPart):
                result = raw_output
            elif isinstance(raw_output, ToolResultPayload):
                artifact = dict(raw_output.artifact) if raw_output.artifact is not None else None
                if raw_output.is_error:
                    result = ToolReturnPart(
                        tool_name=tool_name,
                        content=raw_output.content,
                        tool_call_id=call_id,
                        metadata={**(artifact or {}), "is_error": True},
                        outcome="failed",
                    )
                else:
                    result = ToolReturnPart(
                        tool_name=tool_name,
                        content=raw_output.content,
                        tool_call_id=call_id,
                        metadata=artifact,
                        outcome="success",
                    )
            elif isinstance(raw_output, (list, tuple)):
                result = ToolReturnPart(
                    tool_name=tool_name,
                    content=list(raw_output),
                    tool_call_id=call_id,
                    outcome="success",
                )
            else:
                result = ToolReturnPart(
                    tool_name=tool_name,
                    content=str(raw_output),
                    tool_call_id=call_id,
                    outcome="success",
                )
        except DeferredToolCallSignal as signal:
            if signal.tool_call_id is None:
                signal.tool_call_id = call_id
            if signal.tool_name is None:
                signal.tool_name = tool_name
            raise
        except BaseException as exc:
            confirmed_success = False
            is_write_effect = invocation_effect == ToolEffect.WRITE or (spec is not None and spec.effect == ToolEffect.WRITE)
            is_confirmed_feedback = (
                isinstance(exc, (ToolArgumentsError, ScriptInputToolError, RemoteCallTimeoutError))
                or (
                    isinstance(exc, RemoteToolError)
                    and (is_confirmed_tool_error(str(exc)) or exc.failure_code == RunCallFailure.INVALID_OUTPUT)
                )
                or (isinstance(exc, ToolFeedbackError) and invocation_id is None)
                or request_not_sent(exc)
            )
            result_unknown = is_write_effect and not is_confirmed_feedback
            failure_code = tool_exception_failure(exc)
            if invocation_id is not None:
                async with sessions.begin() as db:
                    invocation = await db.scalar(
                        select(ToolInvocation).where(ToolInvocation.run_id == run_id, ToolInvocation.call_id == invocation_id)
                    )
                    if invocation is not None:
                        confirmed_success = invocation.state == ToolInvocationState.COMPLETED
                        result_unknown = result_unknown and not confirmed_success
                        if not confirmed_success:
                            invocation.state = ToolInvocationState.UNKNOWN if result_unknown else ToolInvocationState.FAILED
                            invocation.failure_code = RunCallFailure.RESULT_UNKNOWN if result_unknown else failure_code
            effective_failure = None if confirmed_success else (RunCallFailure.RESULT_UNKNOWN if result_unknown else failure_code)
            if not confirmed_success:
                logger.warning(
                    "工具执行失败 run_id={} tool={} call_id={} failure_code={} result_unknown={} exc_type={} duration_ms={:.1f}",
                    run_id,
                    tool_name,
                    tool_call_id,
                    effective_failure,
                    result_unknown,
                    type(exc).__name__,
                    (time.perf_counter() - exec_started) * 1000,
                )
            err_preview_source = (
                str(exc).strip()
                if isinstance(exc, ToolFeedbackError) and str(exc).strip()
                else (call_failure_message(effective_failure) if effective_failure else None)
            )
            err_output_preview, err_output_truncated = build_tool_event_preview(err_preview_source)
            err_ended_ms = now_ms()
            err_duration_ms = round((time.perf_counter() - exec_started) * 1000)
            with suppress(RunConflictError):
                async with sessions.begin() as db:
                    await append_tool_event(
                        db,
                        run_id,
                        lease_token,
                        RunEventType.TOOL_COMPLETED if confirmed_success else RunEventType.TOOL_FAILED,
                        tool_call_id,
                        event_name,
                        failure_code=effective_failure,
                        skill_phase=skill_phase,
                        call_kind=call_kind,
                        display_name=display_name,
                        task_id=task_id,
                        action_summary=action_summary,
                        output_preview=err_output_preview,
                        output_truncated=err_output_truncated,
                        ts_ms=err_ended_ms,
                    )
            await notify_run_event(run_id, redis_enabled=settings.run.redis_enabled)
            tool_span.status = SpanStatus.OK.value if confirmed_success else SpanStatus.ERROR.value
            tool_span.failure_code = effective_failure.value if isinstance(effective_failure, RunCallFailure) else effective_failure
            tool_span.attributes = {
                "display_name": display_name,
                "call_kind": call_kind.value if isinstance(call_kind, RunCallKind) else str(call_kind),
                "succeeded": confirmed_success,
            }
            if spec is not None:
                record_tool_execution_metric(
                    tool_name=tool_name,
                    tool_kind=spec.tool_kind,
                    call_kind=call_kind,
                    effect=spec.effect,
                    succeeded=confirmed_success,
                    duration_ms=err_duration_ms,
                    owner_id=owner_id,
                )
            if not isinstance(exc, Exception):
                raise
            if isinstance(exc, RunConflictError):
                raise
            if isinstance(exc.__cause__, RunConflictError):
                raise exc.__cause__
            if result_unknown or confirmed_success:
                if isinstance(exc, TimeoutError):
                    raise ToolExecutionTimeoutError("单次工具执行超时") from None
                raise ToolExecutionError("工具执行失败") from None
            return tool_error_part(exc, failure_code, tool_call_id=call_id, tool_name=tool_name)

        result_artifact = result.metadata if isinstance(result.metadata, dict) else None
        is_error_result = result.outcome != "success" or bool(result_artifact and result_artifact.get("is_error"))
        event_type = RunEventType.TOOL_FAILED if is_error_result else RunEventType.TOOL_COMPLETED
        if result_artifact is not None:
            artifact_phase = result_artifact.get("skill_phase")
            if isinstance(artifact_phase, str) and artifact_phase in set(SkillActivityPhase):
                skill_phase = SkillActivityPhase(artifact_phase)
            artifact_display = result_artifact.get("display_name")
            if isinstance(artifact_display, str) and artifact_display.strip():
                display_name = artifact_display.strip()
        argument_error = event_type == RunEventType.TOOL_FAILED and is_tool_argument_error(result.content)
        confirmed_error = event_type == RunEventType.TOOL_FAILED and is_confirmed_tool_error(result.content)
        result_unknown = (
            invocation_id is not None
            and invocation_effect == ToolEffect.WRITE
            and event_type == RunEventType.TOOL_FAILED
            and not argument_error
            and not confirmed_error
        )
        result_artifact_id = extract_stored_result_artifact_id(result.content)
        output_preview, output_truncated = build_tool_event_preview(result.content)
        done_ended_ms = now_ms()
        done_duration_ms = round((time.perf_counter() - exec_started) * 1000)
        done_failure = (
            RunCallFailure.RESULT_UNKNOWN
            if result_unknown
            else tool_result_failure(result.content)
            if event_type == RunEventType.TOOL_FAILED
            else None
        )
        async with sessions.begin() as db:
            if spec is not None and spec.on_result is not None:
                await spec.on_result(db, None, tool_call_id, result)
            await append_tool_event(
                db,
                run_id,
                lease_token,
                event_type,
                tool_call_id,
                event_name,
                skill_phase=skill_phase,
                call_kind=call_kind,
                display_name=display_name,
                task_id=task_id,
                action_summary=action_summary,
                output_preview=output_preview,
                output_truncated=output_truncated,
                result_artifact_id=result_artifact_id,
                failure_code=done_failure,
                ts_ms=done_ended_ms,
            )
            if invocation_id is not None:
                invocation = await db.scalar(select(ToolInvocation).where(ToolInvocation.run_id == run_id, ToolInvocation.call_id == invocation_id))
                if invocation is not None:
                    invocation.state = (
                        (
                            ToolInvocationState.UNKNOWN
                            if invocation_effect == ToolEffect.WRITE and not argument_error and not confirmed_error
                            else ToolInvocationState.FAILED
                        )
                        if event_type == RunEventType.TOOL_FAILED
                        else ToolInvocationState.COMPLETED
                    )
                    invocation.failure_code = (
                        (RunCallFailure.RESULT_UNKNOWN if result_unknown else tool_result_failure(result.content))
                        if event_type == RunEventType.TOOL_FAILED
                        else None
                    )
        await notify_run_event(run_id, redis_enabled=settings.run.redis_enabled)
        succeeded = event_type == RunEventType.TOOL_COMPLETED
        tool_span.status = SpanStatus.OK.value if succeeded else SpanStatus.ERROR.value
        tool_span.failure_code = done_failure.value if isinstance(done_failure, RunCallFailure) else done_failure
        tool_span.attributes = {
            "display_name": display_name,
            "call_kind": call_kind.value if isinstance(call_kind, RunCallKind) else str(call_kind),
            "succeeded": succeeded,
        }
        if spec is not None:
            record_tool_execution_metric(
                tool_name=tool_name,
                tool_kind=spec.tool_kind,
                call_kind=call_kind,
                effect=spec.effect,
                succeeded=succeeded,
                duration_ms=done_duration_ms,
                owner_id=owner_id,
            )
        return result
