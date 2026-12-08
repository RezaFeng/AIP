import asyncio
from collections.abc import Iterable
from contextlib import suppress
import hashlib
import json
import time
from typing import Any
from uuid import NAMESPACE_URL, uuid5

from langchain_core.messages import AIMessage, ToolMessage
from langchain_core.runnables import RunnableConfig
from langchain_core.tools import BaseTool, ToolException
from langgraph.errors import GraphBubbleUp
from langgraph.types import interrupt
from loguru import logger
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from app.core.enums.run import RunCallFailure, RunCallKind, RunEventType
from app.core.enums.skill import SkillActivityPhase
from app.core.enums.tool import ToolEffect, ToolInvocationState, ToolResultCacheOutcome
from app.models.run import AgentRun, AgentRunEvent
from app.models.tool import ToolInvocation
from app.schemas.ask_user import ASK_USER_TOOL_NAME
from app.schemas.task_list import TASK_LIST_TOOL_NAME, active_task_id, has_unfinished_tasks
from app.services.agents.access import can_access_run_agent
from app.services.mcp.results import redact_result
from app.services.mcp.tool_search import selected_mcp_tools
from app.services.runtime.approval_policy import denied_in_run, denied_tool_names
from app.services.runtime.call_failures import (
    ToolExecutionError,
    call_failure_message,
    tool_exception_failure,
    tool_result_failure,
)
from app.services.runtime.context_engine import HarnessState, build_skill_read_file_tool
from app.services.runtime.event_stream import notify_run_event
from app.services.runtime.execution_context import RunContext
from app.services.runtime.manager import RunConflictError, append_tool_event, reserve_tool_call
from app.services.sessions.approval import allowed_session_tools
from app.services.skills.reports import activate_skill_report
from app.services.skills.service import authorize_run_skill_read
from app.services.tools.arguments import (
    ScriptInputToolError,
    ToolArgumentsError,
    is_confirmed_tool_error,
    is_tool_argument_error,
)
from app.services.tools.call_timeouts import effective_tool_timeout
from app.services.tools.delivery import request_not_sent
from app.services.tools.execution import (
    CURRENT_TOOL_CALL_ID,
    CURRENT_VERIFIED_MCP_TOOL,
    CURRENT_VERIFIED_TOOL,
    ToolLeaseKind,
    tool_execution_slot,
)
from app.services.tools.metrics import record_tool_execution_metric
from app.services.tools.result_cache import resolve_tool_result_cache

CONTROL_PLANE_TOOLS = frozenset({"update_task_list", "tool_search", "search_skills", "load_skill"})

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


def latest_tool_calling_message(messages: list[Any]) -> AIMessage | None:
    for msg in reversed(messages):
        if isinstance(msg, AIMessage) and msg.tool_calls:
            return msg
        if not isinstance(msg, ToolMessage):
            return None
    return None


def tool_error_message(
    exc: Exception,
    failure_code: RunCallFailure,
    *,
    tool_call_id: str,
    tool_name: str,
) -> ToolMessage:
    if isinstance(exc, (ToolArgumentsError, ScriptInputToolError)):
        content = str(exc)
    else:
        raw_detail = str(exc).strip()
        if isinstance(exc, ToolException) and raw_detail:
            detail = redact_result(raw_detail, secrets=())[:2000]
        elif raw_detail and failure_code in {RunCallFailure.INVALID_ARGUMENTS, RunCallFailure.INPUT_REJECTED, RunCallFailure.REMOTE_ERROR}:
            detail = redact_result(raw_detail, secrets=())[:2000]
        else:
            detail = call_failure_message(failure_code)
        content = json.dumps(
            {
                "error": failure_code.value,
                "message": detail,
                "retryable": failure_code in _RETRYABLE_TOOL_FAILURES,
            },
            ensure_ascii=False,
        )
    return ToolMessage(content=content, tool_call_id=tool_call_id, name=tool_name, status="error")


class HarnessToolPipeline:
    def __init__(
        self,
        context: RunContext,
        *,
        sessions: async_sessionmaker[AsyncSession],
        tools: list[BaseTool],
        interrupt_on: dict[str, bool],
        skill_files: dict[str, str],
        session_allowed_names: Iterable[str],
        resuming_call_ids: set[str],
    ) -> None:
        self.context = context
        self.sessions = sessions
        self.run_id = context.run_id
        self.lease_token = context.lease_token
        self.owner_id = context.owner_id
        self.tool_call_semaphore = asyncio.Semaphore(context.budgets.tool_call_concurrency)
        self.tool_timeout_seconds = context.budgets.tool_timeout_seconds
        self.allowed_names = context.authorization.allowed_names
        self.deferred_tools = dict(context.authorization.deferred_tools)
        self.tool_specs = dict(context.authorization.tool_specs)
        self.skill_paths = context.authorization.skill_paths
        self.skill_allowed_tools = dict(context.authorization.skill_allowed_tools)
        self.managed_tool_names = frozenset(name for name, spec in self.tool_specs.items() if spec.tool_id is not None)
        self.interrupt_on = dict(interrupt_on)
        self.session_allowed_names: frozenset[str] = frozenset(session_allowed_names)
        self.resuming_call_ids = set(resuming_call_ids)
        self.approved_call_ids: set[str] = set()
        self.tools_by_name: dict[str, BaseTool] = {item.name: item for item in tools}
        if skill_files and "read_file" not in self.tools_by_name:
            self.tools_by_name["read_file"] = build_skill_read_file_tool(skill_files)

    async def execute_control_calls(self, state: HarnessState, config: RunnableConfig) -> dict[str, Any]:
        ai_msg = latest_tool_calling_message(state.get("messages", []))
        if ai_msg is None:
            return {}
        calls = [call for call in ai_msg.tool_calls if call["name"] in CONTROL_PLANE_TOOLS]
        if not calls:
            return {}
        out_messages: list[ToolMessage] = []
        state_updates: dict[str, Any] = {}
        loaded_names: list[str] = []
        active_skill_allowed = self._state_skill_allowed_tools(state)
        for call in calls:
            msg, skill_allowed = await self._run_single_call(state, call, batch_size=len(ai_msg.tool_calls), control_plane=True)
            out_messages.append(msg)
            if call["name"] == TASK_LIST_TOOL_NAME and msg.status != "error":
                artifact = getattr(msg, "artifact", None)
                if isinstance(artifact, dict) and isinstance(artifact.get("items"), list):
                    state_updates["task_list"] = artifact
                    state_updates["steps_since_task_update"] = 0
            if call["name"] == "tool_search" and msg.status != "error":
                artifact = getattr(msg, "artifact", None)
                if isinstance(artifact, dict) and isinstance(artifact.get("loaded_names"), list):
                    loaded_names.extend(n for n in artifact["loaded_names"] if isinstance(n, str))
                else:
                    try:
                        parsed = json.loads(str(msg.content))
                        if isinstance(parsed, dict) and isinstance(parsed.get("loaded_names"), list):
                            loaded_names.extend(n for n in parsed["loaded_names"] if isinstance(n, str))
                    except (TypeError, ValueError):
                        pass
            if skill_allowed is not None:
                if active_skill_allowed is None:
                    active_skill_allowed = set(skill_allowed)
                else:
                    active_skill_allowed.update(skill_allowed)
        state_updates["messages"] = out_messages
        if loaded_names:
            state_updates["mcp_tool_selection"] = {"run_id": self.run_id, "names": loaded_names}
        if active_skill_allowed is not None:
            state_updates["active_skill_state"] = {"run_id": self.run_id, "allowed_tools": sorted(active_skill_allowed)}
        return state_updates

    async def execute_action_calls(self, state: HarnessState, config: RunnableConfig) -> dict[str, Any]:
        ai_msg = latest_tool_calling_message(state.get("messages", []))
        if ai_msg is None:
            return {}
        calls = [call for call in ai_msg.tool_calls if call["name"] not in CONTROL_PLANE_TOOLS]
        if not calls:
            return {}

        async with self.sessions() as db:
            current_run = await db.get(AgentRun, self.run_id)
            denied_names = await denied_tool_names(db, self.run_id, self.allowed_names)
            allowed = await allowed_session_tools(db, current_run, settings=self.context.settings.mcp) if current_run else {}
            self.session_allowed_names = frozenset(allowed)

        approval_calls: list[dict] = []
        for call in calls:
            name = call["name"]
            if call["id"] in self.resuming_call_ids or (
                self.interrupt_on.get(name)
                and call["id"] not in self.approved_call_ids
                and name not in self.session_allowed_names
                and name not in denied_names
            ):
                approval_calls.append(call)

        rejected_ids: set[str] = set()
        if approval_calls:
            resume_payload = interrupt(
                {
                    "action_requests": [
                        {"name": call["name"], "args": call.get("args", {})}
                        for call in approval_calls
                    ]
                }
            )
            self.resuming_call_ids.clear()
            decisions = resume_payload.get("decisions", []) if isinstance(resume_payload, dict) else []
            for call, decision in zip(approval_calls, decisions, strict=False):
                dec_type = decision.get("type") if isinstance(decision, dict) else str(decision)
                if dec_type == "approve":
                    self.approved_call_ids.add(call["id"])
                else:
                    rejected_ids.add(call["id"])

        indexed_results: dict[int, tuple[ToolMessage, frozenset[str] | None]] = {}
        runnable: list[tuple[int, dict[str, Any]]] = []
        for idx, call in enumerate(calls):
            if call["id"] in rejected_ids:
                indexed_results[idx] = (
                    ToolMessage(
                        content="用户已拒绝该操作；该工具未执行，请根据已完成的结果继续或向用户说明。",
                        tool_call_id=call["id"],
                        name=call["name"],
                        status="error",
                    ),
                    None,
                )
            else:
                runnable.append((idx, call))

        current_task_id = active_task_id(state.get("task_list"))
        if len(runnable) == 1:
            idx, call = runnable[0]
            indexed_results[idx] = await self._run_single_call(
                state,
                call,
                batch_size=len(ai_msg.tool_calls),
                action_batch_size=len(calls),
                control_plane=False,
                task_id=current_task_id,
            )
        elif runnable:
            gathered = await asyncio.gather(
                *(
                    self._run_single_call(
                        state,
                        call,
                        batch_size=len(ai_msg.tool_calls),
                        action_batch_size=len(calls),
                        control_plane=False,
                        task_id=current_task_id,
                    )
                    for _, call in runnable
                )
            )
            for (idx, _), outcome in zip(runnable, gathered, strict=True):
                indexed_results[idx] = outcome

        out_messages: list[ToolMessage] = []
        active_skill_allowed = self._state_skill_allowed_tools(state)
        noop_count = int(state.get("consecutive_noop_code_calls") or 0)
        initial_noop = noop_count
        for idx, call in enumerate(calls):
            msg, skill_allowed = indexed_results[idx]
            msg, noop_count = self._apply_noop_code_guard(call["name"], msg, noop_count)
            out_messages.append(msg)
            if skill_allowed is not None:
                if active_skill_allowed is None:
                    active_skill_allowed = set(skill_allowed)
                else:
                    active_skill_allowed.update(skill_allowed)
        result: dict[str, Any] = {"messages": out_messages}
        if active_skill_allowed is not None:
            result["active_skill_state"] = {"run_id": self.run_id, "allowed_tools": sorted(active_skill_allowed)}
        if noop_count != initial_noop:
            result["consecutive_noop_code_calls"] = noop_count
        if has_unfinished_tasks(state.get("task_list")):
            result["steps_since_task_update"] = int(state.get("steps_since_task_update") or 0) + 1
        return result

    def _state_skill_allowed_tools(self, state: HarnessState) -> set[str] | None:
        raw = state.get("active_skill_state")
        if isinstance(raw, dict) and raw.get("run_id") == self.run_id and isinstance(raw.get("allowed_tools"), list):
            return {name for name in raw["allowed_tools"] if isinstance(name, str)}
        return None

    async def _run_single_call(
        self,
        state: HarnessState,
        call: dict[str, Any],
        *,
        batch_size: int,
        control_plane: bool,
        action_batch_size: int = 1,
        task_id: str | None = None,
    ) -> tuple[ToolMessage, frozenset[str] | None]:
        spec = self.tool_specs.get(call["name"])

        async def run_inner() -> tuple[ToolMessage, frozenset[str] | None]:
            token = CURRENT_TOOL_CALL_ID.set(str(uuid5(NAMESPACE_URL, f"{self.run_id}:{call['id']}")))
            verified_token = CURRENT_VERIFIED_TOOL.set(None)
            verified_mcp_token = CURRENT_VERIFIED_MCP_TOOL.set(None)
            try:
                return await self._execute_authorized_call(
                    state,
                    call,
                    batch_size=batch_size,
                    action_batch_size=action_batch_size,
                    control_plane=control_plane,
                    task_id=task_id,
                )
            finally:
                CURRENT_VERIFIED_MCP_TOOL.reset(verified_mcp_token)
                CURRENT_VERIFIED_TOOL.reset(verified_token)
                CURRENT_TOOL_CALL_ID.reset(token)

        is_unknown_or_unbound = (
            (call["name"] not in self.allowed_names and call["name"] != "read_file")
            or (
                call["name"] not in self.tools_by_name
                and call["name"] not in self.deferred_tools
                and call["name"] != "read_file"
            )
        )
        if control_plane or is_unknown_or_unbound or (spec is not None and not spec.uses_execution_slot):
            return await run_inner()

        async with self.tool_call_semaphore:
            owner_id = self.owner_id
            if owner_id is None:
                async with self.sessions() as db:
                    run = await db.get(AgentRun, self.run_id)
                    if run is None:
                        raise PermissionError("运行不存在")
                    owner_id = run.owner_id
            async with tool_execution_slot(
                self.sessions,
                owner_id,
                self.run_id,
                ToolLeaseKind.CALL,
                self.tool_timeout_seconds,
                settings=self.context.settings.run,
            ):
                return await run_inner()

    async def _execute_authorized_call(
        self,
        state: HarnessState,
        call: dict[str, Any],
        *,
        batch_size: int,
        control_plane: bool,
        action_batch_size: int = 1,
        task_id: str | None = None,
    ) -> tuple[ToolMessage, frozenset[str] | None]:
        tool_name = call["name"]
        call_id = call["id"]
        args = call.get("args", {}) or {}
        if (
            tool_name in self.deferred_tools
            and tool_name in self.allowed_names
            and tool_name not in selected_mcp_tools(state, self.run_id)
        ):
            return (
                ToolMessage(
                    content="该工具尚未加载。先用 tool_search 搜索其用途或完整调用标识，取得完整参数 Schema 后再调用；本次未执行。",
                    tool_call_id=call_id,
                    name=tool_name,
                    status="error",
                ),
                None,
            )
        if (tool_name not in self.allowed_names and tool_name != "read_file") or (
            tool_name != "read_file" and self.tools_by_name.get(tool_name) is None
        ):
            available_names = sorted(self.tools_by_name.keys())
            available_str = ", ".join(available_names) if available_names else "无"
            deferred_hint = "（另有延迟加载工具可通过 tool_search 按关键词检索）" if self.deferred_tools else ""
            return (
                ToolMessage(
                    content=(
                        f"工具 '{tool_name}' 不存在或当前运行未启用，本次调用未执行。"
                        f"当前可直接调用的工具：{available_str}{deferred_hint}。请改用上述合法工具名称重试。"
                    ),
                    tool_call_id=call_id,
                    name=tool_name,
                    status="error",
                ),
                None,
            )
        active_skill_allowed = self._state_skill_allowed_tools(state)
        if active_skill_allowed is not None and tool_name in self.managed_tool_names and tool_name not in active_skill_allowed:
            return (
                ToolMessage(
                    content=f"当前激活 Skill 的 allowed-tools 未授权调用工具 {tool_name}，本次未执行。",
                    tool_call_id=call_id,
                    name=tool_name,
                    status="error",
                ),
                None,
            )
        if tool_name == ASK_USER_TOOL_NAME and batch_size > 1:
            return (
                ToolMessage(
                    content="ask_user 禁止在同一轮与其他工具或第二个 ask_user 并行调用。请先完成自动工具或下一轮单独调用 ask_user。",
                    tool_call_id=call_id,
                    name=tool_name,
                    status="error",
                ),
                None,
            )
        if tool_name == "delegate_to_agent" and action_batch_size > 1:
            return (
                ToolMessage(
                    content=(
                        "delegate_to_agent 禁止在同一轮与其他执行类工具并行调用"
                        "（允许与 update_task_list 同时调用）；请在单次 delegate_to_agent 的 tasks 数组中批量委派多位成员。"
                    ),
                    tool_call_id=call_id,
                    name=tool_name,
                    status="error",
                ),
                None,
            )
        if tool_name == "read_file":
            path = args.get("file_path")
            if not isinstance(path, str) or path not in self.skill_paths:
                return (
                    ToolMessage(
                        content="文件未授权或不存在。请只读取已挂载的 Skill 文件路径。",
                        tool_call_id=call_id,
                        name="read_file",
                        status="error",
                    ),
                    None,
                )

        tool_obj = self.tools_by_name.get(tool_name)
        if tool_obj is None:
            available_names = sorted(self.tools_by_name.keys())
            available_str = ", ".join(available_names) if available_names else "无"
            deferred_hint = "（另有延迟加载工具可通过 tool_search 按关键词检索）" if self.deferred_tools else ""
            return (
                ToolMessage(
                    content=(
                        f"工具 '{tool_name}' 未装配或不可用，本次调用未执行。"
                        f"当前可直接调用的工具：{available_str}{deferred_hint}。请改用上述合法工具名称重试。"
                    ),
                    tool_call_id=call_id,
                    name=tool_name,
                    status="error",
                ),
                None,
            )

        tool_call_id = CURRENT_TOOL_CALL_ID.get() or str(uuid5(NAMESPACE_URL, f"{self.run_id}:{call_id}"))
        spec = self.tool_specs.get(tool_name)
        event_name = tool_name
        invocation_id = None
        invocation_effect = ToolEffect.READ
        call_timeout = effective_tool_timeout(self.tool_timeout_seconds, tool_name=tool_name, settings=self.context.settings)
        activated_skill_id = None
        newly_allowed_skill_tools: frozenset[str] | None = None
        skill_phase = None
        call_kind = spec.call_kind if spec is not None else RunCallKind.TOOL
        display_name = (spec.display_name or tool_name) if spec is not None else tool_name
        exec_started = time.perf_counter()
        cache_entry = None
        cache_outcome = ToolResultCacheOutcome.BYPASS
        cached_output = None
        owner_id = 0

        async with self.sessions.begin() as db:
            run = await db.get(AgentRun, self.run_id)
            if not control_plane and await denied_in_run(
                db,
                self.run_id,
                tool_name,
                call_id,
                args,
                secret_key=self.context.settings.run.secret_key,
            ):
                return (
                    ToolMessage(
                        content="用户已拒绝该操作；本轮禁止以新的调用 ID、修改参数或等价工具绕过。该工具未执行，请继续汇总已完成的结果。",
                        tool_call_id=call_id,
                        name=tool_name,
                        status="error",
                    ),
                    None,
                )
            if run is None or not await can_access_run_agent(db, run.agent_id, run.owner_id):
                raise PermissionError("运行授权已失效")
            owner_id = run.owner_id
            if tool_name == "read_file":
                path = args["file_path"]
                auth_skill = await authorize_run_skill_read(db, self.run_id, run.owner_id, path)
                event_name = f"skill:{auth_skill.skill_name}@v{auth_skill.skill_version}"
                skill_phase = SkillActivityPhase.INSTRUCTIONS if path.endswith("/SKILL.md") else SkillActivityPhase.RESOURCE
                call_kind = RunCallKind.SKILL
                display_name = f"{auth_skill.skill_name}@v{auth_skill.skill_version}"
                if path.endswith("/SKILL.md"):
                    activated_skill_id = auth_skill.skill_id
                    if auth_skill.skill_name in self.skill_allowed_tools:
                        newly_allowed_skill_tools = self.skill_allowed_tools[auth_skill.skill_name]
            elif spec is not None and spec.authorize_call is not None:
                auth = await spec.authorize_call(
                    db,
                    run,
                    tool_call_id,
                    call_id,
                    self.lease_token,
                    self.session_allowed_names,
                    self.approved_call_ids,
                )
                call_kind = auth.call_kind
                if auth.display_name is not None:
                    display_name = auth.display_name
                if auth.skill_phase is not None:
                    skill_phase = auth.skill_phase
                if auth.call_timeout is not None:
                    call_timeout = auth.call_timeout
                if auth.record_invocation and (
                    (auth.tool_id is not None and auth.tool_version is not None)
                    or (auth.mcp_connection_id is not None and auth.mcp_tool_name is not None)
                ):
                    invocation_id = tool_call_id
                    invocation_effect = auth.invocation_effect
                    existing = await db.scalar(select(ToolInvocation).where(ToolInvocation.run_id == self.run_id, ToolInvocation.call_id == invocation_id))
                    if existing is not None:
                        raise PermissionError("该工具调用已有执行记录，禁止自动重放")
                    arguments_hash = hashlib.sha256(
                        json.dumps(args, sort_keys=True, ensure_ascii=False, separators=(",", ":"), default=str).encode()
                    ).hexdigest()
                    if invocation_effect == ToolEffect.WRITE:
                        unknown_query = select(ToolInvocation.id).where(
                            ToolInvocation.run_id == self.run_id,
                            ToolInvocation.arguments_hash == arguments_hash,
                            ToolInvocation.state == ToolInvocationState.UNKNOWN,
                        )
                        if auth.mcp_connection_id is not None:
                            unknown_query = unknown_query.where(
                                ToolInvocation.mcp_connection_id == auth.mcp_connection_id,
                                ToolInvocation.mcp_tool_name == auth.mcp_tool_name,
                            )
                        else:
                            unknown_query = unknown_query.where(ToolInvocation.tool_id == auth.tool_id)
                        if await db.scalar(unknown_query.limit(1)) is not None:
                            raise PermissionError("同一写操作已有结果未知记录，禁止更换调用 ID 自动补做")
                    db.add(
                        ToolInvocation(
                            run_id=self.run_id,
                            call_id=invocation_id,
                            tool_id=auth.tool_id,
                            tool_version=auth.tool_version,
                            mcp_connection_id=auth.mcp_connection_id,
                            mcp_tool_name=auth.mcp_tool_name,
                            state=ToolInvocationState.RUNNING,
                            arguments_hash=arguments_hash,
                            is_deleted=0,
                            status=1,
                        )
                    )
            if spec is not None and spec.cache_policy is not None:
                cache_entry = await resolve_tool_result_cache(db, run, spec, args, settings=self.context.settings.run)
            if not control_plane and (spec is None or spec.consumes_tool_budget):
                await reserve_tool_call(db, self.run_id, self.lease_token)
            existing_started = (
                await db.scalar(
                    select(AgentRunEvent.id)
                    .where(
                        AgentRunEvent.run_id == self.run_id,
                        AgentRunEvent.tool_call_id == tool_call_id,
                        AgentRunEvent.event_type == RunEventType.TOOL_STARTED,
                    )
                    .limit(1)
                )
                if control_plane or (spec is not None and not spec.uses_execution_slot)
                else None
            )
            if existing_started is None:
                await append_tool_event(
                    db,
                    self.run_id,
                    self.lease_token,
                    RunEventType.TOOL_STARTED,
                    tool_call_id,
                    event_name,
                    skill_phase=skill_phase,
                    call_kind=call_kind,
                    display_name=display_name,
                    task_id=task_id,
                )
        if existing_started is None:
            await notify_run_event(self.run_id, redis_enabled=self.context.settings.run.redis_enabled)

        if cache_entry is not None:
            cache_outcome, cached_output = await cache_entry.read()
        if cached_output is not None:
            result = ToolMessage(content=cached_output, tool_call_id=call_id, name=tool_name)
        else:
            try:
                raw_output = await asyncio.wait_for(
                    tool_obj.ainvoke({"id": call_id, "name": tool_name, "args": args, "type": "tool_call"}),
                    timeout=call_timeout,
                )
                if isinstance(raw_output, ToolMessage):
                    result = raw_output
                else:
                    result = ToolMessage(content=str(raw_output), tool_call_id=call_id, name=tool_name)
            except GraphBubbleUp:
                raise
            except BaseException as exc:
                confirmed_success = False
                is_write_effect = invocation_effect == ToolEffect.WRITE or (spec is not None and spec.effect == ToolEffect.WRITE)
                result_unknown = is_write_effect and not isinstance(exc, ToolArgumentsError) and not request_not_sent(exc)
                failure_code = tool_exception_failure(exc)
                if invocation_id is not None:
                    async with self.sessions.begin() as db:
                        invocation = await db.scalar(
                            select(ToolInvocation).where(ToolInvocation.run_id == self.run_id, ToolInvocation.call_id == invocation_id)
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
                        self.run_id,
                        tool_name,
                        tool_call_id,
                        effective_failure,
                        result_unknown,
                        type(exc).__name__,
                        (time.perf_counter() - exec_started) * 1000,
                    )
                with suppress(RunConflictError):
                    async with self.sessions.begin() as db:
                        await append_tool_event(
                            db,
                            self.run_id,
                            self.lease_token,
                            RunEventType.TOOL_COMPLETED if confirmed_success else RunEventType.TOOL_FAILED,
                            tool_call_id,
                            event_name,
                            failure_code=effective_failure,
                            skill_phase=skill_phase,
                            task_id=task_id,
                        )
                await notify_run_event(self.run_id, redis_enabled=self.context.settings.run.redis_enabled)
                if spec is not None:
                    record_tool_execution_metric(
                        tool_name=tool_name,
                        tool_kind=spec.tool_kind,
                        call_kind=call_kind,
                        effect=spec.effect,
                        cache_outcome=cache_outcome,
                        succeeded=confirmed_success,
                        duration_ms=(time.perf_counter() - exec_started) * 1000,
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
                return tool_error_message(exc, failure_code, tool_call_id=call_id, tool_name=tool_name), None
            if (
                cache_entry is not None
                and cache_outcome == ToolResultCacheOutcome.MISS
                and result.status != "error"
                and isinstance(result.content, str)
                and await cache_entry.fill(result.content) is False
            ):
                cache_outcome = ToolResultCacheOutcome.UNAVAILABLE

        event_type = RunEventType.TOOL_FAILED if result.status == "error" else RunEventType.TOOL_COMPLETED
        argument_error = event_type == RunEventType.TOOL_FAILED and is_tool_argument_error(result.content)
        confirmed_error = event_type == RunEventType.TOOL_FAILED and is_confirmed_tool_error(result.content)
        result_unknown = (
            invocation_id is not None
            and invocation_effect == ToolEffect.WRITE
            and event_type == RunEventType.TOOL_FAILED
            and not argument_error
            and not confirmed_error
        )
        async with self.sessions.begin() as db:
            if spec is not None and spec.on_result is not None:
                await spec.on_result(db, None, tool_call_id, result)
            await append_tool_event(
                db,
                self.run_id,
                self.lease_token,
                event_type,
                tool_call_id,
                event_name,
                skill_phase=skill_phase,
                task_id=task_id,
                failure_code=(
                    RunCallFailure.RESULT_UNKNOWN
                    if result_unknown
                    else tool_result_failure(result.content)
                    if event_type == RunEventType.TOOL_FAILED
                    else None
                ),
            )
            if activated_skill_id is not None and event_type == RunEventType.TOOL_COMPLETED:
                await activate_skill_report(db, self.run_id, activated_skill_id)
            if invocation_id is not None:
                invocation = await db.scalar(select(ToolInvocation).where(ToolInvocation.run_id == self.run_id, ToolInvocation.call_id == invocation_id))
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
        await notify_run_event(self.run_id, redis_enabled=self.context.settings.run.redis_enabled)
        if spec is not None:
            record_tool_execution_metric(
                tool_name=tool_name,
                tool_kind=spec.tool_kind,
                call_kind=call_kind,
                effect=spec.effect,
                cache_outcome=cache_outcome,
                succeeded=event_type == RunEventType.TOOL_COMPLETED,
                duration_ms=(time.perf_counter() - exec_started) * 1000,
                owner_id=owner_id,
            )
        return result, newly_allowed_skill_tools

    def _apply_noop_code_guard(self, tool_name: str, msg: ToolMessage, noop_count: int) -> tuple[ToolMessage, int]:
        if tool_name != "execute_python":
            return msg, noop_count
        if msg.status == "error" or not isinstance(msg.content, str):
            return msg, 0
        try:
            payload = json.loads(msg.content)
        except (TypeError, ValueError):
            return msg, noop_count
        if not isinstance(payload, dict):
            return msg, noop_count
        exit_code = payload.get("exit_code")
        artifacts = payload.get("artifacts")
        changed_files = payload.get("workspace_changed_files")
        has_artifacts = isinstance(artifacts, list) and len(artifacts) > 0
        has_workspace_changes = isinstance(changed_files, list) and len(changed_files) > 0
        if exit_code == 0 and not has_artifacts and not has_workspace_changes:
            noop_count += 1
            if noop_count >= 2:
                updated = dict(payload)
                updated["harness_notice"] = (
                    f"连续 {noop_count} 次 execute_python 返回 exit_code=0 且未产生任何 /workspace 文件变动或 /output 交付物"
                    "（常见原因为单次长脚本触发模型输出长度截断或仅执行了测试打印）。"
                    "请改用模块化流程：先通过 write_workspace_file（长文使用 append=True）将结构化正文写入 /workspace/，"
                    "再用简短脚本读取该文件生成最终交付物到 /output/。"
                )
                return msg.model_copy(update={"content": json.dumps(updated, ensure_ascii=False)}), noop_count
        else:
            noop_count = 0
        return msg, noop_count
