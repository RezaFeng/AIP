import asyncio
import hashlib
import hmac
import json
import time
from collections.abc import AsyncIterator, Awaitable, Callable, Iterable, Mapping, Sequence
from contextlib import asynccontextmanager
from dataclasses import dataclass, field
from pathlib import Path
from typing import Annotated, Any, NotRequired, Protocol, TypedDict
from uuid import uuid4

from langchain_core.language_models.chat_models import BaseChatModel
from langchain_core.messages import AIMessage, AnyMessage, BaseMessage, HumanMessage, ToolMessage
from langchain_core.runnables import RunnableConfig
from langchain_core.tools import BaseTool
import aiosqlite
from langgraph.checkpoint.postgres.aio import AsyncPostgresSaver
from langgraph.checkpoint.sqlite.aio import AsyncSqliteSaver
from langgraph.graph import END, START, StateGraph
from langgraph.graph.message import add_messages
from langgraph.types import Command, interrupt
from loguru import logger
from psycopg.rows import dict_row
from psycopg_pool import AsyncConnectionPool
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from app.core.enums.automation import AutomationApprovalPolicy
from app.core.enums.model import ModelOutputLimitReason, UpstreamRetryOperation
from app.core.enums.observability import SpanKind, SpanStatus
from app.core.enums.run import InterruptKind
from app.core.settings import CONTEXT_OVERHEAD_TOKENS, MIN_CONTEXT_INPUT_TOKENS, AppSettings, RunRuntimeSettings
from app.models.run import AgentRun, RunInterrupt
from app.schemas.ask_user import AskUserQuestionIn
from app.schemas.task_list import active_task_id
from app.services.harness.context import (
    DEFAULT_COMPACTION_INPUT_BUDGET,
    ModelExecutionTimeout,
    ModelProviderTimeout,
    PreparedModelInput,
    count_context_tokens,
    prepare_step_context,
)
from app.services.harness.prompts import build_system_prompt
from app.services.providers.gateway import (
    ModelRetryWindowExpired,
    invoke_with_provider_retry,
    reported_detailed_usage,
    reported_model_usage,
)
from app.services.runs.hooks import (
    TraceSpanEnd,
    TraceSpanStart,
    emit_span_end,
    emit_span_start,
    new_span_id,
    new_trace_id,
    now_ms,
)
from app.services.runs.lifecycle import (
    TokenBudgetExceeded,
    ack_run_steering,
    peek_run_steering,
    record_model_tokens,
    reserve_model_call,
)
from app.services.tools.approval import allowed_session_tools, approval_preview, denied_tool_names, is_automation_auto_approved
from app.services.tools.call_runner import execute_governed_tool_call
from app.services.tools.registry import ControlStateContext, ToolSpec, get_tool_spec, merge_deferred_tool_selection


class TokenUsageUnavailableError(Exception):
    pass


class ModelOutputLimitExceeded(Exception):
    pass


class DoomLoopDetectedError(Exception):
    pass


class HarnessState(TypedDict):
    messages: Annotated[list[AnyMessage], add_messages]
    deferred_tool_selection: Annotated[dict, merge_deferred_tool_selection]
    active_skill_state: dict
    summary: str
    task_list: NotRequired[dict[str, Any] | None]
    steps_since_task_update: NotRequired[int]
    completion_guard_retries: NotRequired[int]
    recent_tool_signatures: NotRequired[list[dict[str, Any]]]
    stall_strikes: NotRequired[int]


_DOOM_LOOP_REPEAT_THRESHOLD = 3
_DOOM_LOOP_FAILING_THRESHOLD = 4
_DOOM_LOOP_HISTORY_LIMIT = 16


def _same_tool_outcome_signature(a: Mapping[str, Any], b: Mapping[str, Any]) -> bool:
    return (
        a.get("tool") == b.get("tool")
        and a.get("args_hash") == b.get("args_hash")
        and a.get("output_hash") is not None
        and a.get("output_hash") == b.get("output_hash")
    )


def _tool_call_signature(call: Mapping[str, Any], *, is_error: bool, output_text: Any = "") -> dict[str, Any]:
    raw_args = call.get("args") or {}
    canonical_args = json.dumps(raw_args, sort_keys=True, ensure_ascii=False, separators=(",", ":"), default=str)
    if isinstance(output_text, str):
        canonical_output = output_text.strip()
    else:
        canonical_output = json.dumps(
            output_text, sort_keys=True, ensure_ascii=False, separators=(",", ":"), default=str
        ).strip()
    return {
        "tool": str(call.get("name") or ""),
        "args_hash": hashlib.sha256(canonical_args.encode("utf-8")).hexdigest(),
        "output_hash": hashlib.sha256(canonical_output.encode("utf-8")).hexdigest(),
        "is_error": bool(is_error),
    }


def _detect_doom_loop_streak(history: Sequence[dict[str, Any]]) -> str | None:
    if not history:
        return None
    last = history[-1]
    same_call_streak = 0
    for entry in reversed(history):
        if _same_tool_outcome_signature(entry, last):
            same_call_streak += 1
        else:
            break
    if same_call_streak >= _DOOM_LOOP_REPEAT_THRESHOLD:
        return f"连续 {same_call_streak} 次以完全相同参数与相同结果重复调用 {last.get('tool')}"

    if len(history) >= 6:
        window = history[-6:]
        first, second = window[0], window[1]
        if (
            not _same_tool_outcome_signature(first, second)
            and _same_tool_outcome_signature(window[2], first)
            and _same_tool_outcome_signature(window[4], first)
            and _same_tool_outcome_signature(window[3], second)
            and _same_tool_outcome_signature(window[5], second)
        ):
            return f"检测到 {first.get('tool')} 与 {second.get('tool')} 连续 3 个周期零进展往复空转"

    if last.get("is_error"):
        same_failing_streak = 0
        for entry in reversed(history):
            if entry.get("is_error") and entry.get("tool") == last.get("tool"):
                same_failing_streak += 1
            else:
                break
        if same_failing_streak >= _DOOM_LOOP_FAILING_THRESHOLD:
            return f"工具 {last.get('tool')} 连续 {same_failing_streak} 次调用均以错误失败"
    return None


@dataclass(frozen=True)
class RuntimeRunConfig:
    run_id: str
    owner_id: int
    thread_id: str
    model_id: int | None
    tool_names: tuple[str, ...]
    lease_token: str | None = None
    system_prompt: str | None = None
    context_window: int | None = None
    max_output_tokens: int | None = None
    model_name: str | None = None
    model_external_id: str | None = None
    tool_prompt_groups: tuple[str, ...] = ()
    tool_prompt_fragments: tuple[str, ...] = ()
    recursion_limit: int = 9999

    @classmethod
    def from_run(
        cls,
        run: AgentRun,
        tools: Sequence[BaseTool],
        *,
        tool_specs: Mapping[str, ToolSpec] | None = None,
        context_window: int | None = None,
        model_name: str | None = None,
        model_external_id: str | None = None,
        recursion_limit: int = 9999,
    ) -> "RuntimeRunConfig":
        groups: list[str] = []
        fragments: list[str] = []
        for tool in tools:
            spec = (tool_specs.get(tool.name) if tool_specs is not None else None) or get_tool_spec(tool)
            if spec is None:
                continue
            if spec.prompt_group and spec.prompt_group not in groups:
                groups.append(spec.prompt_group)
            if spec.prompt_fragment and spec.prompt_fragment not in fragments:
                fragments.append(spec.prompt_fragment)
        return cls(
            run_id=run.id,
            owner_id=run.owner_id,
            thread_id=run.thread_id,
            model_id=run.model_id,
            tool_names=tuple(tool.name for tool in tools),
            lease_token=run.lease_token,
            system_prompt=run.agent_system_prompt,
            context_window=context_window,
            max_output_tokens=run.agent_max_output_tokens,
            model_name=model_name,
            model_external_id=model_external_id,
            tool_prompt_groups=tuple(groups),
            tool_prompt_fragments=tuple(fragments),
            recursion_limit=recursion_limit,
        )

    def input_budget(self) -> int | None:
        if self.context_window is None:
            return None
        output_reserve = self.max_output_tokens if self.max_output_tokens is not None else self.context_window // 4
        budget = self.context_window - output_reserve - CONTEXT_OVERHEAD_TOKENS
        if budget < MIN_CONTEXT_INPUT_TOKENS:
            raise ValueError("模型上下文窗口无法容纳输出上限和最低输入空间")
        return budget

    def request_input_budget(self) -> int | None:
        budget = self.input_budget()
        if budget is None:
            return None
        return max(MIN_CONTEXT_INPUT_TOKENS, int(budget * 0.9))

    def summarization_limits(self) -> tuple[int, int] | None:
        budget = self.input_budget()
        if budget is None:
            return None
        trigger = max(MIN_CONTEXT_INPUT_TOKENS, int(budget * 0.85))
        keep = max(256, min(int(budget * 0.3), trigger - 128))
        return trigger, keep

    def compaction_input_budget(self) -> int:
        explicit = self.request_input_budget()
        if explicit is not None:
            return explicit
        return DEFAULT_COMPACTION_INPUT_BUDGET

    def compaction_summarization_limits(self) -> tuple[int, int]:
        explicit = self.summarization_limits()
        if explicit is not None:
            return explicit
        trigger = max(MIN_CONTEXT_INPUT_TOKENS, int(DEFAULT_COMPACTION_INPUT_BUDGET * 0.85))
        keep = max(256, min(int(DEFAULT_COMPACTION_INPUT_BUDGET * 0.3), trigger - 128))
        return trigger, keep

    def graph_config(self) -> dict[str, Any]:
        return {
            "configurable": {
                "thread_id": self.thread_id,
            },
            "recursion_limit": self.recursion_limit,
            "metadata": {
                "run_id": self.run_id,
                "owner_id": self.owner_id,
                "model_id": self.model_id,
                "tool_count": len(self.tool_names),
            },
        }


@dataclass(frozen=True, slots=True)
class RunBudgets:
    tool_timeout_seconds: int
    model_timeout_seconds: int | None = None
    max_total_tokens: int | None = None
    recursion_limit: int = 9999
    tool_call_concurrency: int = 2
    lease_seconds: int = 30
    poll_seconds: float = 5.0
    execution_timeout_seconds: float | None = None


@dataclass(frozen=True, slots=True)
class RunAuthorizationSnapshot:
    allowed_names: frozenset[str] = frozenset()
    tool_specs: Mapping[str, ToolSpec] = field(default_factory=dict)
    tool_aliases: Mapping[str, str] = field(default_factory=dict)
    deferred_tools: Mapping[str, BaseTool] = field(default_factory=dict)


@dataclass(frozen=True, slots=True)
class RunContext:
    run_id: str
    owner_id: int | None
    lease_token: str
    thread_id: str
    session_id: str | None = None
    agent_id: int | None = None
    provider_id: int | None = None
    trace_id: str = ""
    root_span_id: str | None = None
    parent_run_id: str | None = None
    automation_id: str | None = None
    model_id: int | None = None
    model_name: str | None = None
    budgets: RunBudgets = field(default_factory=lambda: RunBudgets(tool_timeout_seconds=120))
    authorization: RunAuthorizationSnapshot = field(default_factory=RunAuthorizationSnapshot)
    settings: AppSettings = field(default_factory=AppSettings)


@asynccontextmanager
async def open_async_checkpointer(
    database_path: Path,
    *,
    settings: RunRuntimeSettings | None = None,
    max_pool_size: int | None = None,
) -> AsyncIterator[AsyncSqliteSaver | AsyncPostgresSaver]:
    """统一的异步 Checkpointer 打开入口（SQLite 统一开启 WAL 与 busy_timeout；PG 按需启用共享连接池）。"""
    active = settings or RunRuntimeSettings()
    backend = active.checkpoint_backend.lower()
    if backend == "sqlite":
        if database_path == Path(":memory:"):
            raise ValueError("持久化检查点必须使用文件路径")
        database_path.parent.mkdir(parents=True, exist_ok=True, mode=0o700)
        async with aiosqlite.connect(str(database_path)) as conn:
            await conn.execute("PRAGMA journal_mode=WAL")
            await conn.execute("PRAGMA busy_timeout=10000")
            await conn.execute("PRAGMA synchronous=NORMAL")
            saver = AsyncSqliteSaver(conn)
            await saver.setup()
            yield saver
    elif backend == "postgres":
        if not active.checkpoint_postgres_dsn:
            raise ValueError("PostgreSQL 检查点必须配置独立连接地址")
        if max_pool_size is not None:
            pool_max = max(1, int(max_pool_size))
            pool = AsyncConnectionPool(
                conninfo=active.checkpoint_postgres_dsn,
                min_size=1,
                max_size=pool_max,
                open=False,
                kwargs={"autocommit": True, "prepare_threshold": 0, "row_factory": dict_row},
            )
            await pool.open()
            try:
                saver = AsyncPostgresSaver(pool)
                await saver.setup()
                yield saver
            finally:
                await pool.close()
        else:
            async with AsyncPostgresSaver.from_conn_string(active.checkpoint_postgres_dsn) as checkpointer:
                yield checkpointer
    else:
        raise ValueError("不支持的检查点存储后端")


class RuntimeAdapter(Protocol):
    async def state(self) -> Any: ...

    def events(self, invocation: dict | Command) -> AsyncIterator[tuple[str, Any]]: ...


def build_readonly_checkpoint_graph(checkpointer: Any) -> Any:
    def noop_node(_state: HarnessState) -> dict[str, Any]:
        return {}

    def noop_route(_state: HarnessState) -> str:
        return END

    graph = StateGraph(HarnessState)
    graph.add_node("model", noop_node)
    graph.add_node("control", noop_node)
    graph.add_node("action", noop_node)
    graph.add_node("guard", noop_node)
    graph.add_edge(START, "model")
    graph.add_conditional_edges("model", noop_route, {"control": "control", "action": "action", "guard": "guard", END: END})
    graph.add_conditional_edges("guard", noop_route, {"model": "model", END: END})
    graph.add_edge("control", "model")
    graph.add_edge("action", "model")
    return graph.compile(checkpointer=checkpointer)


async def fork_checkpoint_state(
    source_thread_id: str,
    source_checkpoint_id: str,
    new_thread_id: str,
    *,
    expected_run_id: str | None = None,
    allow_intermediate: bool = False,
    settings: RunRuntimeSettings | None = None,
) -> tuple[str | None, list[Any]]:
    """从源检查点完整克隆消息、摘要、技能激活状态、延迟工具选择与任务清单到新线程。"""
    active = settings or RunRuntimeSettings()
    path = active.checkpoint_sqlite_path
    if active.checkpoint_backend.lower() == "sqlite" and not path.is_file():
        raise ValueError("来源检查点文件不可用")
    source_key = {
        "configurable": {
            "thread_id": source_thread_id,
            "checkpoint_id": source_checkpoint_id,
        },
    }
    async with open_async_checkpointer(path, settings=active) as saver:
        graph = build_readonly_checkpoint_graph(saver)
        snapshot = await graph.aget_state(source_key)
        has_pending_interrupts = bool(
            snapshot is not None
            and any(getattr(task, "interrupts", None) for task in (getattr(snapshot, "tasks", None) or ()))
        )
        if (
            snapshot is None
            or (not allow_intermediate and snapshot.next)
            or has_pending_interrupts
            or snapshot.config.get("configurable", {}).get("checkpoint_id") != source_checkpoint_id
            or (expected_run_id is not None and (snapshot.metadata or {}).get("run_id") != expected_run_id)
        ):
            raise ValueError("来源终态检查点不可用或状态不完整")
        values = snapshot.values or {}
        messages = list(values.get("messages") or [])
        if allow_intermediate:
            while messages and isinstance(messages[-1], AIMessage) and getattr(messages[-1], "tool_calls", None):
                messages.pop()
        state_payload: dict[str, Any] = {
            "messages": messages,
            "summary": values.get("summary") or "",
            "active_skill_state": dict(values.get("active_skill_state") or {}),
            "deferred_tool_selection": dict(values.get("deferred_tool_selection") or {}),
        }
        if "task_list" in values:
            state_payload["task_list"] = values.get("task_list")
        if "steps_since_task_update" in values:
            state_payload["steps_since_task_update"] = int(values.get("steps_since_task_update") or 0)
        updated_cfg = await graph.aupdate_state(
            {"configurable": {"thread_id": new_thread_id}},
            state_payload,
            as_node="model",
        )
    return updated_cfg.get("configurable", {}).get("checkpoint_id"), messages


def latest_tool_calling_message(messages: list[Any]) -> AIMessage | None:
    for msg in reversed(messages):
        if isinstance(msg, AIMessage) and msg.tool_calls:
            return msg
        if not isinstance(msg, ToolMessage):
            return None
    return None


def _exception_cause_types(error: BaseException) -> list[str]:
    names = []
    seen = {id(error)}
    current = error.__cause__ or error.__context__
    while current is not None and id(current) not in seen and len(names) < 5:
        seen.add(id(current))
        names.append(type(current).__name__[:80])
        current = current.__cause__ or current.__context__
    return names


def build_model_call_reserver(
    run_id: str,
    lease_token: str,
) -> Callable[[AsyncSession, UpstreamRetryOperation], Awaitable[None]]:
    async def on_attempt_start(db: AsyncSession, _operation: UpstreamRetryOperation) -> None:
        await reserve_model_call(db, run_id, lease_token)

    return on_attempt_start


async def account_model_response(
    message: AIMessage,
    sessions: async_sessionmaker[AsyncSession],
    run_id: str,
    lease_token: str,
    max_total_tokens: int | None,
) -> None:
    tokens, _, _ = reported_model_usage(message)
    token_exceeded = False
    if tokens is not None:
        async with sessions.begin() as db:
            token_exceeded = await record_model_tokens(db, run_id, lease_token, tokens)
    if tokens is None and max_total_tokens is not None:
        raise TokenUsageUnavailableError("上游未报告完整 Token 用量")
    if token_exceeded:
        raise TokenBudgetExceeded("总 Token 用量已超过上限")


def check_model_output(message: AIMessage) -> None:
    metadata = message.response_metadata
    reason = metadata.get("finish_reason") or metadata.get("stop_reason") or metadata.get("stopReason")
    if isinstance(reason, str) and reason.casefold() in set(ModelOutputLimitReason):
        raise ModelOutputLimitExceeded("模型输出额度耗尽，请调整智能体单次最大输出 Token")


async def invoke_step_model(
    *,
    model: BaseChatModel,
    context: RunContext,
    sessions: async_sessionmaker[AsyncSession],
    prepared: PreparedModelInput,
    runnable_config: RunnableConfig,
    step_index: int | None = None,
    on_span_finished: Callable[[str, dict[str, Any], int], None] | None = None,
) -> AIMessage:
    input_messages: list[BaseMessage] = ([prepared.system_message] if prepared.system_message is not None else []) + list(prepared.messages)
    bound_model = model.bind_tools(prepared.tools) if prepared.tools else model
    context_tokens = count_context_tokens(input_messages, tools=prepared.tools)

    async def invoke() -> AIMessage:
        return await bound_model.ainvoke(input_messages)

    on_start = build_model_call_reserver(context.run_id, context.lease_token)
    started = time.perf_counter()
    started_at_ms = now_ms()
    model_span_record_id = str(uuid4())
    timeout_seconds = context.budgets.model_timeout_seconds
    await emit_span_start(
        TraceSpanStart(
            id=model_span_record_id,
            trace_id=context.trace_id or new_trace_id(),
            span_id=new_span_id(),
            parent_span_id=context.root_span_id,
            run_id=context.run_id,
            parent_run_id=context.parent_run_id,
            session_id=context.session_id,
            owner_id=context.owner_id or 0,
            agent_id=context.agent_id,
            automation_id=context.automation_id,
            span_kind=SpanKind.MODEL.value,
            name=f"model.step.{step_index}" if step_index is not None else "model.invoke",
            step_index=step_index,
            model_id=context.model_id,
            provider_id=context.provider_id,
            model_name=context.model_name,
            started_at_ms=started_at_ms,
            attributes={"context_tokens": context_tokens},
        )
    )
    logger.info("模型调用开始 run_id={} timeout_seconds={}", context.run_id, timeout_seconds)
    model_deadline = asyncio.timeout(timeout_seconds)
    try:
        async with model_deadline:
            response = await invoke_with_provider_retry(
                invoke,
                sessions,
                deadline=model_deadline.when(),
                max_retries=context.settings.run.model_retry_max_attempts,
                retry_delay_seconds=context.settings.run.model_retry_delay_seconds,
                log_context=f"run_id={context.run_id}",
                on_attempt_start=on_start,
                config=runnable_config,
            )
        logger.info(
            "模型调用完成 run_id={} timeout_seconds={} elapsed_ms={}",
            context.run_id,
            timeout_seconds,
            round((time.perf_counter() - started) * 1000),
        )
    except TimeoutError as exc:
        elapsed_ms = round((time.perf_counter() - started) * 1000)
        failure_code = "provider_timeout" if (not model_deadline.expired() and not isinstance(exc, ModelRetryWindowExpired)) else "model_execution_timeout"
        await emit_span_end(
            TraceSpanEnd(
                id=model_span_record_id,
                run_id=context.run_id,
                status=SpanStatus.ERROR.value,
                ended_at_ms=now_ms(),
                duration_ms=elapsed_ms,
                failure_code=failure_code,
            )
        )
        if not model_deadline.expired() and not isinstance(exc, ModelRetryWindowExpired):
            logger.warning(
                "模型上游读取超时 run_id={} timeout_seconds={} elapsed_ms={} cause_types={}",
                context.run_id,
                timeout_seconds,
                elapsed_ms,
                _exception_cause_types(exc),
            )
            raise ModelProviderTimeout("模型上游读取超时") from exc
        logger.warning(
            "模型调用超时 run_id={} timeout_seconds={} elapsed_ms={}",
            context.run_id,
            timeout_seconds,
            elapsed_ms,
        )
        raise ModelExecutionTimeout("单次模型调用超过时限") from exc
    except Exception as exc:
        elapsed_ms = round((time.perf_counter() - started) * 1000)
        await emit_span_end(
            TraceSpanEnd(
                id=model_span_record_id,
                run_id=context.run_id,
                status=SpanStatus.ERROR.value,
                ended_at_ms=now_ms(),
                duration_ms=elapsed_ms,
                failure_code=type(exc).__name__[:64],
            )
        )
        logger.warning(
            "模型调用失败 run_id={} timeout_seconds={} elapsed_ms={} error_type={} cause_types={}",
            context.run_id,
            timeout_seconds,
            elapsed_ms,
            type(exc).__name__,
            _exception_cause_types(exc),
        )
        raise

    aliases = {
        name: target
        for name, target in context.authorization.tool_aliases.items()
        if target in context.authorization.allowed_names and name not in context.authorization.allowed_names
    }
    if isinstance(response, AIMessage) and response.tool_calls and aliases:
        normalized = [{**call, "name": aliases.get(call["name"], call["name"])} for call in response.tool_calls]
        response = response.model_copy(update={"tool_calls": normalized})
    detailed = reported_detailed_usage(response)
    resp_meta = getattr(response, "response_metadata", None) or {}
    finish_reason = resp_meta.get("finish_reason") or resp_meta.get("stop_reason") or resp_meta.get("stopReason")
    duration_ms = round((time.perf_counter() - started) * 1000)
    try:
        await account_model_response(response, sessions, context.run_id, context.lease_token, context.budgets.max_total_tokens)
        check_model_output(response)
    except Exception as exc:
        await emit_span_end(
            TraceSpanEnd(
                id=model_span_record_id,
                run_id=context.run_id,
                status=SpanStatus.ERROR.value,
                ended_at_ms=now_ms(),
                duration_ms=duration_ms,
                failure_code=type(exc).__name__[:64],
                ttft_ms=detailed["ttft_ms"],
                model_id=detailed["served_model_id"] if detailed["served_model_id"] is not None else context.model_id,
                provider_id=detailed["served_provider_id"] if detailed["served_provider_id"] is not None else context.provider_id,
                model_name=detailed["model_name"] or context.model_name,
                input_tokens=detailed["input_tokens"],
                output_tokens=detailed["output_tokens"],
                cached_input_tokens=detailed["cached_input_tokens"],
                reasoning_tokens=detailed["reasoning_tokens"],
                total_tokens=detailed["total_tokens"],
                attributes={
                    "finish_reason": str(finish_reason) if finish_reason is not None else None,
                    "context_tokens": context_tokens,
                },
            )
        )
        raise
    await emit_span_end(
        TraceSpanEnd(
            id=model_span_record_id,
            run_id=context.run_id,
            status=SpanStatus.OK.value,
            ended_at_ms=now_ms(),
            duration_ms=duration_ms,
            ttft_ms=detailed["ttft_ms"],
            model_id=detailed["served_model_id"] if detailed["served_model_id"] is not None else context.model_id,
            provider_id=detailed["served_provider_id"] if detailed["served_provider_id"] is not None else context.provider_id,
            model_name=detailed["model_name"] or context.model_name,
            input_tokens=detailed["input_tokens"],
            output_tokens=detailed["output_tokens"],
            cached_input_tokens=detailed["cached_input_tokens"],
            reasoning_tokens=detailed["reasoning_tokens"],
            total_tokens=detailed["total_tokens"],
            attributes={
                "finish_reason": str(finish_reason) if finish_reason is not None else None,
                "context_tokens": context_tokens,
                "tool_call_count": len(response.tool_calls or ()) if isinstance(response, AIMessage) else 0,
            },
        )
    )
    if on_span_finished is not None:
        on_span_finished(model_span_record_id, detailed, duration_ms)
    return response


class HarnessToolScheduler:
    def __init__(
        self,
        context: RunContext,
        *,
        sessions: async_sessionmaker[AsyncSession],
        tools: list[BaseTool],
        interrupt_on: dict[str, bool],
        session_allowed_names: Iterable[str],
        resuming_call_ids: set[str],
        on_tool_span: Callable[[str], None] | None = None,
    ) -> None:
        self.context = context
        self.sessions = sessions
        self.run_id = context.run_id
        self.lease_token = context.lease_token
        self.owner_id = context.owner_id
        self.on_tool_span = on_tool_span
        self.tool_call_semaphore = asyncio.Semaphore(context.budgets.tool_call_concurrency)
        self.tool_timeout_seconds = context.budgets.tool_timeout_seconds
        self.allowed_names = context.authorization.allowed_names
        self.deferred_tools = dict(context.authorization.deferred_tools)
        self.tool_specs = dict(context.authorization.tool_specs)
        self.control_state_context = ControlStateContext(
            run_id=self.run_id,
            allowed_names=self.allowed_names,
            tool_aliases=dict(context.authorization.tool_aliases),
            tool_specs=self.tool_specs,
        )
        self.managed_tool_names = frozenset(name for name, spec in self.tool_specs.items() if spec.tool_id is not None)
        self.interrupt_on = dict(interrupt_on)
        self.session_allowed_names: frozenset[str] = frozenset(session_allowed_names)
        self.resuming_call_ids = set(resuming_call_ids)
        self.approved_call_ids: set[str] = set()
        self.tools_by_name: dict[str, BaseTool] = {item.name: item for item in tools}

    def is_control_tool(self, name: str) -> bool:
        spec = self.tool_specs.get(name)
        return bool(spec is not None and spec.control_plane)

    def _state_skill_allowed_tools(self, state: HarnessState) -> set[str] | None:
        raw = state.get("active_skill_state")
        if isinstance(raw, dict) and raw.get("run_id") == self.run_id and isinstance(raw.get("allowed_tools"), list):
            return {name for name in raw["allowed_tools"] if isinstance(name, str)}
        return None

    async def execute_control_calls(self, state: HarnessState, config: RunnableConfig) -> dict[str, Any]:
        del config
        ai_msg = latest_tool_calling_message(state.get("messages", []))
        if ai_msg is None:
            return {}
        calls = [call for call in ai_msg.tool_calls if self.is_control_tool(call["name"])]
        if not calls:
            return {}
        out_messages: list[ToolMessage] = []
        state_updates: dict[str, Any] = {}
        working_state: dict[str, Any] = dict(state)
        for call in calls:
            active_skill_allowed = self._state_skill_allowed_tools(working_state)
            msg = await execute_governed_tool_call(
                sessions=self.sessions,
                run_id=self.run_id,
                owner_id=self.owner_id,
                lease_token=self.lease_token,
                settings=self.context.settings,
                state=working_state,
                call=call,
                tools_by_name=self.tools_by_name,
                tool_specs=self.tool_specs,
                allowed_names=self.allowed_names,
                deferred_tools=self.deferred_tools,
                managed_tool_names=self.managed_tool_names,
                active_skill_allowed=active_skill_allowed,
                session_allowed_names=self.session_allowed_names,
                approved_call_ids=self.approved_call_ids,
                tool_call_semaphore=self.tool_call_semaphore,
                tool_timeout_seconds=self.tool_timeout_seconds,
                batch_size=len(ai_msg.tool_calls),
                action_batch_size=0,
                control_plane=True,
                task_id=None,
                trace_id=self.context.trace_id or None,
                parent_span_id=self.context.root_span_id,
                on_tool_span=self.on_tool_span,
            )
            out_messages.append(msg)
            if msg.status != "error":
                tool_obj = self.tools_by_name.get(call["name"])
                spec = self.tool_specs.get(call["name"]) or (get_tool_spec(tool_obj) if tool_obj is not None else None)
                if spec is not None and spec.extract_control_state is not None:
                    extracted = spec.extract_control_state(
                        self.control_state_context,
                        msg,
                        working_state,
                    )
                    if extracted:
                        state_updates.update(extracted)
                        working_state.update(extracted)
        state_updates["messages"] = out_messages
        return state_updates

    async def execute_action_calls(self, state: HarnessState, config: RunnableConfig) -> dict[str, Any]:
        del config
        ai_msg = latest_tool_calling_message(state.get("messages", []))
        if ai_msg is None:
            return {}
        calls = [call for call in ai_msg.tool_calls if not self.is_control_tool(call["name"])]
        if not calls:
            return {}

        async with self.sessions() as db:
            current_run = await db.get(AgentRun, self.run_id)
            denied_names = await denied_tool_names(db, self.run_id, self.allowed_names)
            allowed = await allowed_session_tools(db, current_run, run_settings=self.context.settings.run) if current_run else {}
            self.session_allowed_names = frozenset(allowed)

        auto_approve_automation = is_automation_auto_approved(current_run, run_settings=self.context.settings.run)
        deny_unapproved_automation = (
            current_run is not None
            and current_run.automation_id is not None
            and current_run.automation_approval_policy == AutomationApprovalPolicy.DENY_UNAPPROVED.value
        )

        approval_calls: list[dict] = []
        for call in calls:
            name = call["name"]
            if call["id"] in self.resuming_call_ids or (
                self.interrupt_on.get(name)
                and call["id"] not in self.approved_call_ids
                and name not in self.session_allowed_names
                and name not in denied_names
            ):
                if auto_approve_automation:
                    self.approved_call_ids.add(call["id"])
                else:
                    approval_calls.append(call)

        rejected_ids: set[str] = set()
        policy_denied_ids: set[str] = set()
        if approval_calls:
            if deny_unapproved_automation:
                for call in approval_calls:
                    policy_denied_ids.add(call["id"])
            else:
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

        indexed_results: dict[int, ToolMessage] = {}
        runnable: list[tuple[int, dict[str, Any]]] = []
        for idx, call in enumerate(calls):
            if call["id"] in policy_denied_ids:
                indexed_results[idx] = ToolMessage(
                    content="当前自动化配置为严格无人工审批模式（deny_unapproved），未预先授予常驻放行权限的写操作已自动拦截；请勿重试该写操作，直接基于已有只读信息汇总结果。",
                    tool_call_id=call["id"],
                    name=call["name"],
                    status="error",
                )
            elif call["id"] in rejected_ids:
                indexed_results[idx] = ToolMessage(
                    content="用户已拒绝该操作；该工具未执行，请根据已完成的结果继续或向用户说明。",
                    tool_call_id=call["id"],
                    name=call["name"],
                    status="error",
                )
            else:
                runnable.append((idx, call))

        active_skill_allowed = self._state_skill_allowed_tools(state)
        current_task_id = active_task_id(state.get("task_list"))

        async def dispatch_one(call: dict[str, Any]) -> ToolMessage:
            return await execute_governed_tool_call(
                sessions=self.sessions,
                run_id=self.run_id,
                owner_id=self.owner_id,
                lease_token=self.lease_token,
                settings=self.context.settings,
                state=state,
                call=call,
                tools_by_name=self.tools_by_name,
                tool_specs=self.tool_specs,
                allowed_names=self.allowed_names,
                deferred_tools=self.deferred_tools,
                managed_tool_names=self.managed_tool_names,
                active_skill_allowed=active_skill_allowed,
                session_allowed_names=self.session_allowed_names,
                approved_call_ids=self.approved_call_ids,
                tool_call_semaphore=self.tool_call_semaphore,
                tool_timeout_seconds=self.tool_timeout_seconds,
                batch_size=len(ai_msg.tool_calls),
                action_batch_size=len(calls),
                control_plane=False,
                task_id=current_task_id,
                trace_id=self.context.trace_id or None,
                parent_span_id=self.context.root_span_id,
                on_tool_span=self.on_tool_span,
            )

        if len(runnable) == 1:
            idx, call = runnable[0]
            indexed_results[idx] = await dispatch_one(call)
        elif runnable:
            gathered = await asyncio.gather(*(dispatch_one(call) for _, call in runnable))
            for (idx, _), outcome in zip(runnable, gathered, strict=True):
                indexed_results[idx] = outcome

        out_messages: list[AnyMessage] = [indexed_results[idx] for idx in range(len(calls))]
        batch_sigs = [
            _tool_call_signature(
                calls[idx],
                is_error=(indexed_results[idx].status == "error"),
                output_text=indexed_results[idx].content,
            )
            for idx in range(len(calls))
        ]
        recent_sigs = [*list(state.get("recent_tool_signatures") or ()), *batch_sigs][-_DOOM_LOOP_HISTORY_LIMIT:]
        strikes = int(state.get("stall_strikes") or 0)
        loop_reason = _detect_doom_loop_streak(recent_sigs)
        if loop_reason is not None:
            guard_record_id = str(uuid4())
            guard_ts = now_ms()
            terminated = strikes >= 1
            await emit_span_start(
                TraceSpanStart(
                    id=guard_record_id,
                    trace_id=self.context.trace_id or new_trace_id(),
                    span_id=new_span_id(),
                    parent_span_id=self.context.root_span_id,
                    run_id=self.run_id,
                    parent_run_id=self.context.parent_run_id,
                    session_id=self.context.session_id,
                    owner_id=self.owner_id or 0,
                    agent_id=self.context.agent_id,
                    automation_id=self.context.automation_id,
                    span_kind=SpanKind.GUARD.value,
                    name="guard.doom_loop",
                    started_at_ms=guard_ts,
                    attributes={"reason": loop_reason, "strikes": strikes + 1, "terminated": terminated},
                )
            )
            await emit_span_end(
                TraceSpanEnd(
                    id=guard_record_id,
                    run_id=self.run_id,
                    status=SpanStatus.ERROR.value if terminated else SpanStatus.OK.value,
                    ended_at_ms=guard_ts,
                    duration_ms=0,
                    failure_code="doom_loop_detected" if terminated else None,
                    attributes={"reason": loop_reason, "strikes": strikes + 1, "terminated": terminated},
                )
            )
            if terminated:
                raise DoomLoopDetectedError(f"检测到死循环停滞，已终止执行：{loop_reason}")
            strikes += 1
            out_messages.append(
                HumanMessage(
                    content=(
                        f"[系统防死循环提醒] {loop_reason}，当前方向未产生有效推进。"
                        "请立即停止重复相同调用，更换工具、排查路径/参数，或直接汇总已确认事实与受阻原因。"
                    ),
                    id=f"doom-loop-strike-{strikes}-{self.run_id}-{len(recent_sigs)}",
                    additional_kwargs={"is_system_guard": True, "is_doom_loop_warning": True},
                )
            )
        result: dict[str, Any] = {
            "messages": out_messages,
            "steps_since_task_update": int(state.get("steps_since_task_update") or 0) + 1,
            "recent_tool_signatures": recent_sigs,
            "stall_strikes": strikes,
        }
        return result


class HarnessRuntimeAdapter:
    def __init__(
        self,
        config: RuntimeRunConfig,
        *,
        model: BaseChatModel,
        tools: Sequence[BaseTool],
        checkpointer: Any,
        sessions: async_sessionmaker[AsyncSession],
        tool_scheduler: HarnessToolScheduler,
        model_caller: Callable[[PreparedModelInput, RunnableConfig], Awaitable[AIMessage]],
        deferred_tools: Mapping[str, BaseTool],
        tool_specs: Mapping[str, ToolSpec],
        allowed_names: frozenset[str],
        summarizer: Callable[[list[BaseMessage]], Awaitable[str]] | None = None,
        completion_guard: Callable[[], Awaitable[str | None]] | None = None,
    ) -> None:
        run_config = config
        self.config = run_config.graph_config()
        if run_config.context_window is not None:
            model.profile = {**(model.profile or {}), "max_input_tokens": run_config.context_window}
        all_tools = list(tools)
        static_system_prompt = build_system_prompt(
            agent_instructions=run_config.system_prompt,
            tool_names=run_config.tool_names,
            tool_prompt_groups=run_config.tool_prompt_groups,
            tool_prompt_fragments=run_config.tool_prompt_fragments,
            model_id=run_config.model_id,
            model_name=run_config.model_name,
            model_external_id=run_config.model_external_id,
        )
        request_input_budget = run_config.request_input_budget()
        compaction_input_budget = run_config.compaction_input_budget()
        compaction_trigger_tokens, _ = run_config.compaction_summarization_limits()

        async def model_node(state: HarnessState, config: RunnableConfig) -> dict[str, Any]:
            pending_steers: list[dict] = []
            if run_config.lease_token:
                async with sessions() as db:
                    pending_steers = await peek_run_steering(db, run_config.run_id, run_config.lease_token)
            existing_ids = {
                msg.id for msg in state.get("messages", []) if isinstance(msg, HumanMessage) and isinstance(msg.id, str)
            }
            seen_steer_ids: list[str] = []
            steering_messages: list[HumanMessage] = []
            for item in pending_steers:
                steer_id = item["id"]
                seen_steer_ids.append(steer_id)
                msg_id = f"steer:{steer_id}"
                if msg_id not in existing_ids:
                    steering_messages.append(
                        HumanMessage(
                            content=f"[用户中途补充引导]\n{item['content']}",
                            id=msg_id,
                            additional_kwargs={"is_steering": True},
                        )
                    )
            effective_state: HarnessState | dict[str, Any] = (
                {**state, "messages": [*list(state.get("messages", [])), *steering_messages]}
                if steering_messages
                else state
            )
            prepared, removals, updated_summary = await prepare_step_context(
                effective_state,
                system_prompt_text=static_system_prompt,
                context_window=run_config.context_window,
                max_output_tokens=run_config.max_output_tokens,
                request_input_budget=request_input_budget,
                compaction_input_budget=compaction_input_budget,
                compaction_trigger_tokens=compaction_trigger_tokens,
                sessions=sessions,
                run_id=run_config.run_id,
                all_tools=all_tools,
                deferred_tools=deferred_tools,
                tool_specs=tool_specs,
                allowed_names=allowed_names,
                summarizer=summarizer,
                trace_id=tool_scheduler.context.trace_id or None,
                parent_span_id=tool_scheduler.context.root_span_id,
                owner_id=tool_scheduler.context.owner_id,
                session_id=tool_scheduler.context.session_id,
                agent_id=tool_scheduler.context.agent_id,
                parent_run_id=tool_scheduler.context.parent_run_id,
                automation_id=tool_scheduler.context.automation_id,
            )
            ai_message = await model_caller(prepared, config)
            if seen_steer_ids and run_config.lease_token:
                async with sessions.begin() as db:
                    await ack_run_steering(db, run_config.run_id, run_config.lease_token, seen_steer_ids)
            updates: dict[str, Any] = {"messages": [*steering_messages, *removals, ai_message]}
            if updated_summary is not None:
                updates["summary"] = updated_summary
            return updates

        def route_after_model(state: HarnessState) -> str:
            messages = state.get("messages", [])
            if not messages:
                return END
            last = messages[-1]
            if not isinstance(last, AIMessage) or not last.tool_calls:
                if completion_guard is not None and int(state.get("completion_guard_retries") or 0) < 1:
                    return "guard"
                return END
            if any(tool_scheduler.is_control_tool(call["name"]) for call in last.tool_calls):
                return "control"
            return "action"

        async def guard_node(state: HarnessState) -> dict[str, Any]:
            retries = int(state.get("completion_guard_retries") or 0) + 1
            if completion_guard is None:
                return {"completion_guard_retries": retries}
            guard_record_id = str(uuid4())
            guard_started = time.perf_counter()
            await emit_span_start(
                TraceSpanStart(
                    id=guard_record_id,
                    trace_id=tool_scheduler.context.trace_id or new_trace_id(),
                    span_id=new_span_id(),
                    parent_span_id=tool_scheduler.context.root_span_id,
                    run_id=run_config.run_id,
                    parent_run_id=tool_scheduler.context.parent_run_id,
                    session_id=tool_scheduler.context.session_id,
                    owner_id=run_config.owner_id,
                    agent_id=tool_scheduler.context.agent_id,
                    automation_id=tool_scheduler.context.automation_id,
                    span_kind=SpanKind.GUARD.value,
                    name="guard.completion",
                    started_at_ms=now_ms(),
                    attributes={"retries": retries},
                )
            )
            correction = await completion_guard()
            triggered = bool(correction and correction.strip())
            await emit_span_end(
                TraceSpanEnd(
                    id=guard_record_id,
                    run_id=run_config.run_id,
                    status=SpanStatus.OK.value,
                    ended_at_ms=now_ms(),
                    duration_ms=round((time.perf_counter() - guard_started) * 1000),
                    attributes={"retries": retries, "triggered": triggered},
                )
            )
            if triggered:
                assert correction is not None
                return {
                    "messages": [
                        HumanMessage(
                            content=correction.strip(),
                            additional_kwargs={"is_system_guard": True},
                        )
                    ],
                    "completion_guard_retries": retries,
                }
            return {"completion_guard_retries": retries}

        def route_after_guard(state: HarnessState) -> str:
            messages = state.get("messages", [])
            if messages and isinstance(messages[-1], HumanMessage) and messages[-1].additional_kwargs.get("is_system_guard"):
                return "model"
            return END

        def route_after_control(state: HarnessState) -> str:
            ai_msg = latest_tool_calling_message(state.get("messages", []))
            if ai_msg is None:
                return "model"
            if any(not tool_scheduler.is_control_tool(call["name"]) for call in ai_msg.tool_calls):
                return "action"
            return "model"

        graph = StateGraph(HarnessState)
        graph.add_node("model", model_node)
        graph.add_node("control", tool_scheduler.execute_control_calls)
        graph.add_node("action", tool_scheduler.execute_action_calls)
        graph.add_node("guard", guard_node)
        graph.add_edge(START, "model")
        graph.add_conditional_edges("model", route_after_model, {"control": "control", "action": "action", "guard": "guard", END: END})
        graph.add_conditional_edges("guard", route_after_guard, {"model": "model", END: END})
        graph.add_conditional_edges("control", route_after_control, {"action": "action", "model": "model"})
        graph.add_edge("action", "model")
        self.agent = graph.compile(checkpointer=checkpointer)

    async def state(self) -> Any:
        return await self.agent.aget_state(self.config)

    async def update_messages(
        self,
        messages: Sequence[BaseMessage],
        *,
        as_node: str = "model",
        heal_tag: str | None = None,
    ) -> str | None:
        base_meta = dict(self.config.get("metadata") or {})
        current_rid = str(base_meta.get("run_id") or "")
        base_meta["run_id"] = heal_tag or f"heal:{current_rid}"
        heal_config: RunnableConfig = {**self.config, "metadata": base_meta}
        updated_cfg = await self.agent.aupdate_state(heal_config, {"messages": list(messages)}, as_node=as_node)
        return updated_cfg.get("configurable", {}).get("checkpoint_id")

    async def rewind_to_empty_start(self) -> bool:
        history = self.agent.aget_state_history(self.config, filter={"source": "input"})
        async for snapshot in history:
            if snapshot.parent_config is not None or snapshot.values.get("messages"):
                continue
            self.config["configurable"]["checkpoint_id"] = snapshot.config["configurable"]["checkpoint_id"]
            return True
        return False

    async def events(self, invocation: dict | Command) -> AsyncIterator[tuple[str, Any]]:
        async for event in self.agent.astream(invocation, self.config, stream_mode=["messages", "updates"]):
            yield event


def _approval_actions(snapshot: Any, *, secret_key: str) -> tuple[str | None, list[dict]]:
    actions: list[dict] = []
    graph_interrupt_ids: list[str] = []
    calls = next(
        (
            message.tool_calls
            for message in reversed((getattr(snapshot, "values", {}) or {}).get("messages", []))
            if isinstance(message, AIMessage) and message.tool_calls
        ),
        [],
    )
    used_calls: set[str] = set()
    for task in snapshot.tasks:
        for item in task.interrupts:
            value = item.value
            if not isinstance(value, dict) or not isinstance(value.get("action_requests"), list):
                raise ValueError("不支持的中断格式")
            if getattr(item, "id", None):
                graph_interrupt_ids.append(str(item.id))
            for action in value["action_requests"]:
                if not isinstance(action, dict) or not isinstance(action.get("name"), str) or not isinstance(action.get("args"), dict):
                    raise ValueError("不支持的审批动作格式")
                arguments = json.dumps(action["args"], sort_keys=True, ensure_ascii=False, separators=(",", ":"))
                digest = hmac.new(secret_key.encode(), arguments.encode(), hashlib.sha256).hexdigest()
                approved_action: dict[str, Any] = {
                    "name": action["name"],
                    "arguments_hash": digest,
                }
                preview = approval_preview(action["args"], tool_name=action["name"])
                if preview:
                    approved_action["preview"] = preview
                for call in calls:
                    if call["id"] not in used_calls and call["name"] == action["name"] and call["args"] == action["args"]:
                        approved_action["call_id"] = call["id"]
                        used_calls.add(call["id"])
                        break
                actions.append(approved_action)
    if not actions:
        raise ValueError("审批中断没有待审核动作")
    graph_interrupt_id = graph_interrupt_ids[0] if len(graph_interrupt_ids) == 1 else None
    return graph_interrupt_id, actions


def extract_graph_interrupt(snapshot: Any, *, secret_key: str = "change-me") -> tuple[InterruptKind, str | None, dict]:
    questions: list[tuple[str | None, dict]] = []
    delegations: list[tuple[str | None, dict]] = []
    has_actions = False
    for task in snapshot.tasks:
        for item in task.interrupts:
            value = item.value
            if isinstance(value, dict) and value.get("kind") == InterruptKind.USER_QUESTION:
                questions.append((getattr(item, "id", None), {k: v for k, v in value.items() if k != "kind"}))
            elif isinstance(value, dict) and value.get("kind") == InterruptKind.DELEGATION:
                delegations.append((getattr(item, "id", None), {k: v for k, v in value.items() if k != "kind"}))
            elif isinstance(value, dict) and isinstance(value.get("action_requests"), list):
                has_actions = True
            else:
                raise ValueError("不支持的中断格式")
    if delegations:
        if has_actions or questions or len(delegations) != 1:
            raise ValueError("不支持混合或多项委派中断")
        graph_interrupt_id, raw_delegation = delegations[0]
        return InterruptKind.DELEGATION, str(graph_interrupt_id) if graph_interrupt_id else None, raw_delegation
    if questions:
        if has_actions or len(questions) != 1:
            raise ValueError("不支持混合或多项提问中断")
        graph_interrupt_id, raw_question = questions[0]
        parsed = AskUserQuestionIn.model_validate(raw_question)
        return InterruptKind.USER_QUESTION, str(graph_interrupt_id) if graph_interrupt_id else None, parsed.model_dump(mode="json")
    graph_interrupt_id, actions = _approval_actions(snapshot, secret_key=secret_key)
    return InterruptKind.TOOL_APPROVAL, graph_interrupt_id, {"actions": actions}


def build_graph_resume_command(interrupt: RunInterrupt) -> Command:
    kind = InterruptKind(interrupt.kind)
    if kind == InterruptKind.USER_QUESTION:
        answer = (interrupt.resolution or {}).get("answer")
        if interrupt.graph_interrupt_id:
            return Command(resume={interrupt.graph_interrupt_id: answer})
        return Command(resume=answer)
    if kind == InterruptKind.DELEGATION:
        resolution = interrupt.resolution or {}
        results = resolution.get("results") or []
        wait_mode = resolution.get("wait_mode") or (interrupt.payload or {}).get("wait_mode") or "all"
        if wait_mode == "any":
            resume_value: Any = {
                "wait": "any",
                "results": results,
                "pending_run_ids": list(resolution.get("pending_run_ids") or ()),
            }
        else:
            resume_value = results
        if interrupt.graph_interrupt_id:
            return Command(resume={interrupt.graph_interrupt_id: resume_value})
        return Command(resume=resume_value)
    actions = list((interrupt.payload or {}).get("actions") or [])
    decisions = list((interrupt.resolution or {}).get("decisions") or (["approve"] * len(actions)))
    return Command(
        resume={
            "decisions": [
                {
                    "type": decision,
                    **(
                        {
                            "message": "用户拒绝了本次操作，工具未执行。继续整理已完成的结果；本轮禁止更换调用 ID、参数或等价工具绕过拒绝。",
                        }
                        if decision == "reject"
                        else {}
                    ),
                }
                for decision in decisions
            ],
        },
    )
