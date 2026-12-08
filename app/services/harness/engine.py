import asyncio
import time
from anthropic import APITimeoutError as AnthropicTimeoutError
from collections.abc import Callable, Sequence
from contextlib import suppress
from dataclasses import dataclass
from functools import partial
from httpx import TimeoutException as HttpTimeoutError
from langchain_core.language_models.chat_models import BaseChatModel
from langchain_core.messages import AIMessage, BaseMessage, HumanMessage
from langchain_core.tools import BaseTool
from langgraph.errors import GraphRecursionError
from langgraph.types import Command
from openai import APITimeoutError as OpenAITimeoutError
from pathlib import Path
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from app.core.enums.common import MessageRole
from app.core.enums.mcp import McpToolSchemaMode
from app.core.enums.model import ContextBudgetScope, ModelCapability, ModelThinkingMode
from app.core.enums.run import (
    RunCallKind,
    RunEventType,
    RunModelFailureReason,
    RunRuntimeFailureReason,
    RunState,
    RunTimeoutReason,
)
from app.core.enums.tool import RecoveryPolicy, ToolEffect, ToolKind
from app.core.settings import AppSettings
from app.models.agent import AgentConfig
from app.models.auth import Admin
from app.models.provider import ModelCatalog, ProviderConnection
from app.models.run import AgentRun, AgentRunMessage, RunInterrupt
from app.models.session import AgentSession
from app.models.workspace import WorkspaceDispatch
from app.schemas.task_list import prepare_inherited_task_list
from app.services.agents.access import can_access_run_agent
from app.services.artifacts.message_attachments import (
    AttachmentContextUnavailable,
    load_model_attachment_context,
    load_model_image_context,
)
from app.services.harness.budget import ATTACHMENT_MARKER, estimate_context_budget
from app.services.harness.context import (
    LoopOutcome,
    ModelResolver,
    PostTurnProcessor,
    PreparedInvocation,
    RunAuthorizationSnapshot,
    RunBudgets,
    RunContext,
    RunExecutionContext,
    RuntimeRunConfig,
    STATIC_DYNAMIC_TOOL_THRESHOLD,
    ToolResolver,
    UntrustedDocument,
    build_tape_healing_updates,
    build_untrusted_context_message,
    default_post_turn_processors,
    load_incomplete_runs_since,
)
from app.services.harness.graph import HarnessRuntimeAdapter, open_async_checkpointer
from app.services.harness.model_step import (
    LeaseMonitorError,
    ModelExecutionTimeout,
    ModelOutputLimitExceeded,
    ModelProviderTimeout,
    SummaryModelError,
    TokenUsageUnavailableError,
    finish_interrupted,
    invoke_step_model,
    observe_context_budget,
    record_runtime_call,
    stream_model_text,
    summarize_history,
)
from app.services.harness.tool_step import HarnessToolPipeline, ToolExecutionTimeoutError
from app.services.mcp.agent_binding import load_run_mcp_tools, mcp_model_tool_name
from app.services.mcp.tool_search import make_tool_search
from app.services.providers.model_adapter import classify_model_failure
from app.services.runs.approval import allowed_session_tools, denied_tool_names
from app.services.runs.interrupts import extract_graph_interrupt, get_interrupt_handler, persist_interrupt
from app.services.runs.lifecycle import (
    ModelCallBudgetExceeded,
    RunConflictError,
    RunningEventDraft,
    TokenBudgetExceeded,
    ToolCallBudgetExceeded,
    acknowledge_cancel,
    append_running_events,
    claim_run,
    complete_run,
    fail_run,
    heartbeat_run,
    persist_run_task_list,
    request_cancel,
    resume_interrupted_run,
)
from app.services.runs.streaming.ag_ui import register_ag_ui_delivery_hook
from app.services.runs.streaming.bus import notify_run_event
from app.services.sessions.models import handoff_messages
from app.services.skills.package_runtime import load_run_skill_files
from app.services.skills.reports import required_report_skill_ids
from app.services.skills.service import parse_skill_frontmatter
from app.services.tools.definitions import model_tool_name, skill_tool_catalog, tool_display_name, tool_name_aliases
from app.services.tools.execution import ToolCapacityError
from app.services.tools.failures import ToolExecutionError
from app.services.tools.registry import RESERVED_TOOL_NAMES, RunSessionCloseAware, ToolContext, ToolSpec, get_tool_spec
from app.services.tools.user_tools import load_run_tools
from app.services.workspace.handoff import (
    HANDOFF_ARTIFACT_GUIDANCE,
    WorkspaceHandoffUnavailable,
    can_read_workspace_sources,
    workspace_assignment_context,
    workspace_handoff_documents,
    workspace_predecessors,
)


def collect_tool_specs(tools: Sequence[BaseTool], available_tools: Sequence) -> dict[str, ToolSpec]:
    by_model_name = {model_tool_name(item): item for item in available_tools}
    specs: dict[str, ToolSpec] = {}
    for item in tools:
        spec = get_tool_spec(item)
        if spec is None:
            matched = by_model_name.get(item.name)
            is_mcp = matched is not None and matched.kind == ToolKind.MCP
            spec = ToolSpec(
                name=item.name,
                factory=lambda _ctx, _t=item: _t,
                enabled=lambda _run: True,
                requires_approval=False,
                effect=ToolEffect.READ,
                recovery=RecoveryPolicy.SAFE,
                call_kind=RunCallKind.MCP if is_mcp else RunCallKind.TOOL,
                display_name=tool_display_name(matched) if matched is not None else item.name,
                defer_schema=is_mcp,
                tool_id=matched.id if matched is not None else None,
                tool_kind=matched.kind if matched is not None else None,
                checks_skill_reports=item.name == "render_skill_document",
            )
        specs[item.name] = spec
    return specs


def compute_skill_allowed_tools(
    skill_files: dict[str, str],
    tools: Sequence[BaseTool],
    aliases: dict[str, str],
    available_tools: Sequence,
    mcp_rows: Sequence,
) -> dict[str, frozenset[str]]:
    authorized_names = {item.name for item in tools}
    raw_to_model = {item.name: model_tool_name(item) for item in available_tools}
    for row, _conn in mcp_rows:
        model_name = mcp_model_tool_name(row.connection_id, row.remote_name)
        raw_to_model.setdefault(row.remote_name, model_name)
        raw_to_model.setdefault(row.display_name, model_name)
    result: dict[str, frozenset[str]] = {}
    for path, content in skill_files.items():
        if not path.endswith("/SKILL.md"):
            continue
        parts = path.split("/")
        if len(parts) < 4:
            continue
        skill_name = parts[2]
        try:
            frontmatter = parse_skill_frontmatter(content)
        except ValueError:
            continue
        if not frontmatter.allowed_tools:
            continue
        allowed: set[str] = set()
        for declared in frontmatter.allowed_tools:
            if declared in authorized_names:
                allowed.add(declared)
            elif declared in aliases and aliases[declared] in authorized_names:
                allowed.add(aliases[declared])
            elif declared in raw_to_model and raw_to_model[declared] in authorized_names:
                allowed.add(raw_to_model[declared])
        result[skill_name] = frozenset(allowed)
    return result


async def resolve_prepared_tools(
    db: AsyncSession,
    sessions: async_sessionmaker[AsyncSession],
    run: AgentRun,
    lease_token: str,
    resolve_tools: ToolResolver | None,
    *,
    resume: bool,
    settings: AppSettings,
) -> tuple[list[BaseTool], dict[str, bool], dict[str, BaseTool], dict[str, str], dict[str, object]] | str:
    tools: list[BaseTool] = []
    interrupt_on: dict[str, bool] = {}
    if resolve_tools is not None:
        try:
            tools, interrupt_on = await resolve_tools(db, run)
        except Exception:
            return "runtime_error"
        tool_names = [item.name for item in tools]
        if len(tool_names) != len(set(tool_names)) or set(tool_names) & RESERVED_TOOL_NAMES:
            return "runtime_error"
        if not set(interrupt_on) <= set(tool_names):
            return "runtime_error"
    try:
        available_tools = [item for item, _ in await load_run_tools(db, run.id, run.owner_id, run=run)]
        available_mcp = await load_run_mcp_tools(db, run.id, run.owner_id, run=run)
    except Exception:
        return "tool_access_revoked"
    tool_specs = collect_tool_specs(tools, available_tools)
    dynamic_candidates = [
        item
        for item in tools
        if (spec := tool_specs.get(item.name)) is not None
        and (spec.defer_schema or (spec.tool_id is not None and spec.tool_kind == ToolKind.SCRIPT))
    ]
    use_dynamic = (
        settings.mcp.tool_schema_mode == McpToolSchemaMode.DYNAMIC
        or len(dynamic_candidates) > STATIC_DYNAMIC_TOOL_THRESHOLD
    )
    deferred_tools = {item.name: item for item in dynamic_candidates} if use_dynamic else {}
    if deferred_tools:
        if any(item.name == "tool_search" for item in tools):
            return "runtime_error"
        search_tool = make_tool_search(ToolContext(sessions, run.id, run.owner_id, lease_token, settings=settings), deferred_tools)
        tools.append(search_tool)
        search_spec = get_tool_spec(search_tool)
        if search_spec is not None:
            tool_specs[search_tool.name] = search_spec
    existing_names = {item.name for item in tools} | RESERVED_TOOL_NAMES | {"tool_search"}
    aliases = tool_name_aliases(available_tools, existing_names)
    for row, _conn in available_mcp:
        target = mcp_model_tool_name(row.connection_id, row.remote_name)
        if target in existing_names and row.remote_name not in existing_names and row.remote_name not in aliases:
            aliases[row.remote_name] = target
    if resume and not tools:
        return "runtime_error"
    catalog = skill_tool_catalog(available_tools, aliases)
    if available_mcp:
        mcp_lines = [
            f"- {row.display_name} -> `{mcp_model_tool_name(row.connection_id, row.remote_name)}`"
            for row, _conn in available_mcp
        ]
        catalog = (catalog + "\n" if catalog else "\n本轮授权 MCP 工具：\n") + "\n".join(mcp_lines)
    return (
        tools,
        interrupt_on,
        deferred_tools,
        aliases,
        {"catalog": catalog, "tool_specs": tool_specs, "available_tools": available_tools, "available_mcp": available_mcp},
    )


async def prepare_run_context(
    sessions: async_sessionmaker[AsyncSession],
    run_id: str,
    model: BaseChatModel | None,
    *,
    resolve_model: ModelResolver | None = None,
    resolve_tools: ToolResolver | None = None,
    resume: bool = False,
    timeout_seconds: float | None = None,
    lease_seconds: int = 30,
    poll_seconds: float = 5,
    settings: AppSettings | None = None,
) -> RunExecutionContext | AgentRun:
    active_settings = settings if settings is not None else AppSettings()
    if timeout_seconds is not None and timeout_seconds <= 0 or lease_seconds <= 0 or not 0 < poll_seconds < lease_seconds / 2:
        raise ValueError("无效的执行超时或租约参数")
    if (model is None) == (resolve_model is None):
        raise ValueError("必须且只能指定一种模型来源")
    if resume and resolve_tools is None:
        raise ValueError("恢复审批运行必须重新解析可用工具")
    claimed = False
    try:
        async with sessions.begin() as db:
            run = await (resume_interrupted_run if resume else claim_run)(db, run_id, lease_seconds=lease_seconds)
            claimed = True
            lease_token = run.lease_token
            thread_id = run.thread_id
            catalog_model = await db.get(ModelCatalog, run.model_id) if run.model_id is not None else None
            skill_files = await load_run_skill_files(db, run_id, run.owner_id)
            required_report_ids = await required_report_skill_ids(db, run_id)
            input_text = await db.scalar(
                select(AgentRunMessage.content).where(AgentRunMessage.run_id == run_id, AgentRunMessage.role == MessageRole.USER)
            )
            if not input_text:
                return await fail_run(db, run_id, lease_token, "runtime_error")
            if run.agent_id is not None:
                agent = await db.get(AgentConfig, run.agent_id)
                if agent is None or agent.is_deleted != 0 or not agent.enabled or not await can_access_run_agent(db, run.agent_id, run.owner_id):
                    return await fail_run(db, run_id, lease_token, "agent_access_revoked")
            workspace_thread_id = None
            if run.agent_id is None and run.session_id is None:
                workspace_thread_id = await db.scalar(select(WorkspaceDispatch.thread_id).where(WorkspaceDispatch.fallback_run_id == run.id))
            image_blocks: list[dict] = []
            context_messages: list[BaseMessage] = []
            try:
                if resume:
                    await workspace_predecessors(db, run)
                    if not await can_read_workspace_sources(db, run):
                        raise WorkspaceHandoffUnavailable("交付资料的访问权限已变化")
                else:
                    assignment_docs, assignment_guidance = await workspace_assignment_context(db, run)
                    if assignment_docs:
                        context_messages.append(build_untrusted_context_message(assignment_docs, guidance=assignment_guidance))
                    handoff_docs = await workspace_handoff_documents(
                        db,
                        run,
                        default_max_output_tokens=active_settings.run.agent_default_max_output_tokens,
                    )
                    if handoff_docs:
                        context_messages.append(build_untrusted_context_message(handoff_docs, guidance=HANDOFF_ARTIFACT_GUIDANCE))
            except WorkspaceHandoffUnavailable:
                return await fail_run(db, run_id, lease_token, RunRuntimeFailureReason.WORKSPACE_HANDOFF_UNAVAILABLE)
            if not resume:
                try:
                    attachment_context = await asyncio.wait_for(
                        load_model_attachment_context(db, run_id, run.owner_id, settings=active_settings.artifact),
                        timeout=min(10, lease_seconds / 2),
                    )
                    image_blocks = await asyncio.wait_for(
                        load_model_image_context(db, run_id, run.owner_id, settings=active_settings.artifact),
                        timeout=min(10, lease_seconds / 2),
                    )
                except (AttachmentContextUnavailable, TimeoutError):
                    return await fail_run(db, run_id, lease_token, "attachment_unavailable")
                if attachment_context is not None:
                    context_messages.append(
                        build_untrusted_context_message(
                            [UntrustedDocument(source_type="user_attachment", content=attachment_context, owned_by_actor=True)],
                            prefix=ATTACHMENT_MARKER,
                        )
                    )
            if resolve_model is not None:
                try:
                    model = await resolve_model(db, run)
                except Exception:
                    return await fail_run(db, run_id, lease_token, "runtime_error")
            resolved_tools = await resolve_prepared_tools(
                db,
                sessions,
                run,
                lease_token,
                resolve_tools,
                resume=resume,
                settings=active_settings,
            )
            if isinstance(resolved_tools, str):
                return await fail_run(db, run_id, lease_token, resolved_tools)
            tools, interrupt_on, deferred_tools, aliases, extra = resolved_tools
            catalog = extra["catalog"]
            tool_specs = extra["tool_specs"]
            skill_allowed_tools = compute_skill_allowed_tools(
                skill_files,
                tools,
                aliases,
                extra["available_tools"],
                extra["available_mcp"],
            )
            skill_files = {path: content + catalog if path.endswith("/SKILL.md") else content for path, content in skill_files.items()}
            interrupt = (
                await db.scalar(select(RunInterrupt).where(RunInterrupt.run_id == run_id, RunInterrupt.checkpoint_id == run.checkpoint_id))
                if resume
                else None
            )
            denied_names = await denied_tool_names(db, run_id, (item.name for item in tools))
            original_calls = {action.get("call_id") for action in (interrupt.payload or {}).get("actions", [])} if interrupt is not None else set()
            session_allowed_names = frozenset(await allowed_session_tools(db, run, settings=active_settings.mcp))
            if image_blocks and (catalog_model is None or ModelCapability.VISION not in (catalog_model.verified_capabilities or [])):
                return await fail_run(db, run_id, lease_token, "attachment_unavailable")
    finally:
        if claimed:
            await notify_run_event(run_id, redis_enabled=active_settings.run.redis_enabled)

    if catalog_model is not None and catalog_model.availability_failure:
        return await finish_interrupted(
            sessions,
            run_id,
            lease_token,
            catalog_model.availability_failure,
            redis_enabled=active_settings.run.redis_enabled,
        )
    assert model is not None
    runtime_config = RuntimeRunConfig.from_run(
        run,
        tools,
        context_window=catalog_model.context_window if catalog_model is not None else None,
        model_name=catalog_model.display_name if catalog_model is not None else None,
        model_external_id=catalog_model.external_id if catalog_model is not None else None,
        recursion_limit=active_settings.run.recursion_limit,
    )
    input_content = (
        [{"type": "text", "text": input_text}, *image_blocks]
        if image_blocks
        else input_text
    )
    try:
        runtime_config.input_budget()
    except ValueError:
        output_reserve = runtime_config.max_output_tokens if runtime_config.max_output_tokens is not None else (runtime_config.context_window or 0) // 4
        budget = estimate_context_budget(
            [*context_messages, HumanMessage(content=input_content)],
            None,
            [],
            context_window=runtime_config.context_window,
            output_reserve=output_reserve,
            input_limit=max(0, (runtime_config.context_window or 0) - output_reserve - 512),
        )
        budget["scope"] = ContextBudgetScope.CURRENT_INPUT_LOWER_BOUND
        budget["fits"] = False
        budget["notice"] += " 当前输出配置未留下最小输入空间；本次仅统计当前输入下限，尚未构造系统提示和工具集合。"
        budget["suggestions"] = ["降低输出预留或选择更大窗口模型"]
        await observe_context_budget(sessions, run_id, lease_token, budget)
        return await finish_interrupted(sessions, run_id, lease_token, RunModelFailureReason.CONTEXT, redis_enabled=active_settings.run.redis_enabled)

    current_budget = estimate_context_budget(
        [*context_messages, HumanMessage(content=input_content)],
        None,
        [],
        context_window=runtime_config.context_window,
        output_reserve=(
            runtime_config.max_output_tokens
            if runtime_config.max_output_tokens is not None
            else (runtime_config.context_window // 4 if runtime_config.context_window else None)
        ),
        input_limit=runtime_config.request_input_budget(),
    )
    if current_budget["fits"] is False:
        current_budget["scope"] = ContextBudgetScope.CURRENT_INPUT_LOWER_BOUND
        current_budget["notice"] += " 当前输入本身已超限；本次仅统计当前输入下限，尚未构造系统提示和工具集合。"
        await observe_context_budget(sessions, run_id, lease_token, current_budget)
        return await finish_interrupted(sessions, run_id, lease_token, RunModelFailureReason.CONTEXT, redis_enabled=active_settings.run.redis_enabled)

    run_context = RunContext(
        run_id=run_id,
        owner_id=run.owner_id,
        lease_token=lease_token,
        thread_id=thread_id,
        session_id=run.session_id,
        agent_id=run.agent_id,
        workspace_thread_id=workspace_thread_id,
        provider_id=catalog_model.provider_id if catalog_model is not None else None,
        budgets=RunBudgets(
            tool_timeout_seconds=run.tool_timeout_seconds,
            model_timeout_seconds=run.model_timeout_seconds,
            max_total_tokens=run.max_total_tokens,
            recursion_limit=active_settings.run.recursion_limit,
            tool_call_concurrency=active_settings.run.tool_call_concurrency,
            lease_seconds=lease_seconds,
            poll_seconds=poll_seconds,
            execution_timeout_seconds=timeout_seconds,
        ),
        authorization=RunAuthorizationSnapshot(
            allowed_names=frozenset(item.name for item in tools),
            tool_specs=tool_specs,
            tool_aliases=aliases,
            skill_paths=frozenset(skill_files),
            skill_allowed_tools=skill_allowed_tools,
            deferred_tools=deferred_tools,
        ),
        settings=active_settings,
    )
    return RunExecutionContext(
        context=run_context,
        sessions=sessions,
        run=run,
        model=model,
        catalog_model=catalog_model,
        tools=tools,
        interrupt_on=interrupt_on,
        skill_files=skill_files,
        interrupt=interrupt,
        denied_names=denied_names,
        original_calls=original_calls,
        session_allowed_names=session_allowed_names,
        required_report_ids=required_report_ids,
        input_content=input_content,
        runtime_config=runtime_config,
        resume=resume,
        resolve_tools=resolve_tools,
        context_messages=context_messages,
    )


async def reconcile_checkpoint(ctx: RunExecutionContext, runtime: HarnessRuntimeAdapter) -> PreparedInvocation | AgentRun:
    snapshot = await runtime.state()
    actual_checkpoint_id = snapshot.config.get("configurable", {}).get("checkpoint_id")
    if ctx.resume:
        if ctx.interrupt is None or not snapshot.next:
            return await finish_interrupted(ctx.sessions, ctx.run_id, ctx.lease_token, "checkpoint_mismatch", redis_enabled=ctx.settings.run.redis_enabled)
        try:
            kind, graph_interrupt_id, raw_payload = extract_graph_interrupt(snapshot, secret_key=ctx.settings.run.secret_key)
        except ValueError:
            return await finish_interrupted(ctx.sessions, ctx.run_id, ctx.lease_token, "checkpoint_mismatch", redis_enabled=ctx.settings.run.redis_enabled)
        handler = get_interrupt_handler(ctx.interrupt.kind)
        async with ctx.sessions() as db:
            checkpoint_valid = bool(
                actual_checkpoint_id == ctx.run.checkpoint_id
                and (not ctx.interrupt.graph_interrupt_id or not graph_interrupt_id or ctx.interrupt.graph_interrupt_id == graph_interrupt_id)
                and await handler.verify_checkpoint(
                    db,
                    ctx.run,
                    ctx.interrupt,
                    actual_checkpoint_id,
                    kind,
                    raw_payload,
                    tools=ctx.tools,
                    interrupt_on=ctx.interrupt_on,
                    secret_key=ctx.settings.run.secret_key,
                )
            )
        if not checkpoint_valid:
            return await finish_interrupted(ctx.sessions, ctx.run_id, ctx.lease_token, "checkpoint_mismatch", redis_enabled=ctx.settings.run.redis_enabled)
        previous_message_count = len(snapshot.values.get("messages", []))
        async with ctx.sessions.begin() as db:
            await handler.before_resume(db, ctx.run, ctx.interrupt, lease_token=ctx.lease_token)
        return PreparedInvocation(invocation=handler.build_resume_command(ctx.interrupt), previous_message_count=previous_message_count)

    latest_checkpoint_run_id = (snapshot.metadata or {}).get("run_id") if snapshot is not None else None
    async with ctx.sessions() as db:
        expected_checkpoint_id: str | None = None
        expected_run: AgentRun | None = None
        if ctx.run.session_id is not None:
            session = await db.get(AgentSession, ctx.run.session_id)
            if session is not None and session.thread_id == ctx.thread_id and session.committed_checkpoint_id:
                expected_checkpoint_id = session.committed_checkpoint_id
        expected_run = await db.scalar(
            select(AgentRun)
            .where(
                AgentRun.thread_id == ctx.thread_id,
                AgentRun.owner_id == ctx.run.owner_id,
                AgentRun.state == RunState.COMPLETED,
                AgentRun.checkpoint_id.is_not(None),
            )
            .order_by(AgentRun.update_time.desc(), AgentRun.id.desc())
            .limit(1)
        )
        if expected_checkpoint_id is None and expected_run is not None:
            expected_checkpoint_id = expected_run.checkpoint_id
        incomplete_runs = await load_incomplete_runs_since(db, ctx.run, expected_run)

    incomplete_ids = {rec.run.id for rec in incomplete_runs}
    has_unhealed_tape = (
        bool(incomplete_runs)
        and actual_checkpoint_id is not None
        and actual_checkpoint_id != expected_checkpoint_id
        and (latest_checkpoint_run_id in incomplete_ids or latest_checkpoint_run_id is None)
    )

    if has_unhealed_tape:
        state_updates, extra_seed = build_tape_healing_updates(
            snapshot.values.get("messages", []),
            incomplete_runs,
            latest_checkpoint_run_id=latest_checkpoint_run_id,
        )
        if state_updates:
            await runtime.update_messages(
                state_updates,
                as_node="model",
                heal_tag=f"heal:{incomplete_runs[-1].run.id}",
            )
            snapshot = await runtime.state()
            healed_checkpoint_id = snapshot.config.get("configurable", {}).get("checkpoint_id")
            if ctx.run.session_id is not None and healed_checkpoint_id:
                async with ctx.sessions.begin() as db:
                    session = await db.get(AgentSession, ctx.run.session_id)
                    if session is not None and session.thread_id == ctx.thread_id:
                        session.committed_checkpoint_id = healed_checkpoint_id
        history_seed = extra_seed
    else:
        if expected_checkpoint_id is not None:
            runtime.config["configurable"]["checkpoint_id"] = expected_checkpoint_id
            snapshot = await runtime.state()
            actual_checkpoint_id = snapshot.config.get("configurable", {}).get("checkpoint_id")
            if actual_checkpoint_id != expected_checkpoint_id:
                return await finish_interrupted(
                    ctx.sessions,
                    ctx.run_id,
                    ctx.lease_token,
                    "checkpoint_mismatch",
                    redis_enabled=ctx.settings.run.redis_enabled,
                )
        elif actual_checkpoint_id is not None:
            if await runtime.rewind_to_empty_start():
                snapshot = await runtime.state()

        existing_msg_ids = {str(getattr(m, "id", "")) for m in snapshot.values.get("messages", [])}
        unrecorded_incomplete = [
            rec
            for rec in incomplete_runs
            if f"healed:{rec.run.id}:assistant" not in existing_msg_ids
            and f"incomplete:{rec.run.id}:assistant" not in existing_msg_ids
        ]
        async with ctx.sessions() as db:
            if expected_run is None and (ctx.run.session_id is not None or ctx.workspace_thread_id is not None):
                history_seed = await handoff_messages(db, ctx.run, workspace_thread_id=ctx.workspace_thread_id)
                non_cancelled = [rec for rec in unrecorded_incomplete if rec.run.state != RunState.CANCELLED]
                if non_cancelled:
                    _, extra_non_cancelled = build_tape_healing_updates([], non_cancelled, latest_checkpoint_run_id=None)
                    history_seed = [*history_seed, *extra_non_cancelled]
            elif unrecorded_incomplete:
                _, history_seed = build_tape_healing_updates([], unrecorded_incomplete, latest_checkpoint_run_id=None)
            else:
                history_seed = []
    if incomplete_runs:
        last_incomplete = incomplete_runs[-1].run
        prior_task_list = last_incomplete.task_list or snapshot.values.get("task_list")
        prior_state = last_incomplete.state
    elif expected_run is not None:
        prior_task_list = expected_run.task_list
        prior_state = expected_run.state
    else:
        prior_task_list = snapshot.values.get("task_list")
        prior_state = RunState.COMPLETED
    inherited_task_list = prepare_inherited_task_list(prior_task_list, prior_state)
    if inherited_task_list is not None:
        if isinstance(ctx.run.task_list, dict):
            inherited_task_list = ctx.run.task_list
        else:
            async with ctx.sessions.begin() as db:
                await persist_run_task_list(db, ctx.run_id, ctx.lease_token, inherited_task_list)
            await notify_run_event(ctx.run_id, redis_enabled=ctx.settings.run.redis_enabled)
    previous_message_count = len(snapshot.values.get("messages", [])) + len(history_seed) + len(ctx.context_messages)
    invocation = {
        "messages": [*history_seed, *ctx.context_messages, HumanMessage(content=ctx.input_content)],
        "mcp_tool_selection": {"run_id": ctx.run_id, "names": []},
        "active_skill_state": {"run_id": ctx.run_id, "allowed_tools": None},
        "task_list": inherited_task_list,
        "steps_since_task_update": 0,
    }
    return PreparedInvocation(invocation=invocation, previous_message_count=previous_message_count)


register_ag_ui_delivery_hook()

__all__ = [
    "EXECUTION_EXCEPTION_POLICIES",
    "LeaseMonitorError",
    "ModelExecutionTimeout",
    "ModelOutputLimitExceeded",
    "ModelProviderTimeout",
    "ModelResolver",
    "SummaryModelError",
    "TokenUsageUnavailableError",
    "ToolExecutionTimeoutError",
    "ToolResolver",
    "execute_text_run",
    "finalize_run",
    "finish_interrupted",
    "handle_execution_exception",
    "prepare_run_context",
    "reconcile_checkpoint",
    "resolve_prepared_tools",
    "run_loop",
    "stream_model_text",
    "watch_run",
]


async def watch_run(
    sessions: async_sessionmaker[AsyncSession],
    run_id: str,
    lease_token: str,
    task: asyncio.Task,
    *,
    poll_seconds: float,
    lease_seconds: int,
    stop_event: asyncio.Event | None = None,
) -> None:
    while not task.done() and (stop_event is None or not stop_event.is_set()):
        if stop_event is None:
            await asyncio.sleep(poll_seconds)
        else:
            with suppress(TimeoutError):
                await asyncio.wait_for(stop_event.wait(), timeout=poll_seconds)
        if task.done() or (stop_event is not None and stop_event.is_set()):
            return
        try:
            should_cancel = False
            async with sessions.begin() as db:
                row = (
                    await db.execute(
                        select(
                            AgentRun,
                            Admin.status.label("user_status"),
                            Admin.is_deleted.label("user_deleted"),
                            ModelCatalog.status.label("model_status"),
                            ModelCatalog.is_deleted.label("model_deleted"),
                            ProviderConnection.status.label("provider_status"),
                            ProviderConnection.is_deleted.label("provider_deleted"),
                        )
                        .outerjoin(Admin, Admin.id == AgentRun.owner_id)
                        .outerjoin(ModelCatalog, ModelCatalog.id == AgentRun.model_id)
                        .outerjoin(ProviderConnection, ProviderConnection.id == ModelCatalog.provider_id)
                        .where(AgentRun.id == run_id)
                    )
                ).first()
                run = row[0] if row is not None else None
                if run is None or run.state != RunState.RUNNING or run.lease_token != lease_token:
                    should_cancel = True
                else:
                    invalid_model = False
                    if run.model_id is not None:
                        invalid_model = (
                            row.model_status != 1
                            or row.model_deleted != 0
                            or row.provider_status != 1
                            or row.provider_deleted != 0
                        )
                    if (
                        row.user_status != 1
                        or row.user_deleted != 0
                        or invalid_model
                        or not await can_access_run_agent(db, run.agent_id, run.owner_id)
                        or not await can_read_workspace_sources(db, run)
                    ):
                        await request_cancel(db, run_id, run.owner_id)
                        should_cancel = True
                    else:
                        await heartbeat_run(db, run_id, lease_token, lease_seconds=lease_seconds)
            if should_cancel:
                task.cancel()
                return
        except RunConflictError as exc:
            task.cancel()
            raise LeaseMonitorError("运行租约状态已变化") from exc
        except Exception as exc:
            task.cancel()
            raise LeaseMonitorError("运行租约监视失败") from exc


@dataclass(frozen=True, slots=True)
class _ExceptionPolicy:
    exc_type: type[BaseException] | tuple[type[BaseException], ...]
    failure_code: str
    include_model_usage: bool = False


EXECUTION_EXCEPTION_POLICIES: tuple[_ExceptionPolicy, ...] = (
    _ExceptionPolicy(ModelCallBudgetExceeded, "model_call_budget_exceeded"),
    _ExceptionPolicy(ModelOutputLimitExceeded, RunModelFailureReason.OUTPUT_LIMIT, include_model_usage=True),
    _ExceptionPolicy(GraphRecursionError, RunRuntimeFailureReason.GRAPH_STEP_LIMIT),
    _ExceptionPolicy(SummaryModelError, RunModelFailureReason.SUMMARY),
    _ExceptionPolicy(TokenBudgetExceeded, "token_budget_exceeded"),
    _ExceptionPolicy(TokenUsageUnavailableError, "token_usage_unavailable"),
    _ExceptionPolicy(ToolCallBudgetExceeded, "tool_call_budget_exceeded"),
    _ExceptionPolicy(ToolCapacityError, RunRuntimeFailureReason.TOOL_CAPACITY),
    _ExceptionPolicy(ToolExecutionError, RunRuntimeFailureReason.TOOL),
    _ExceptionPolicy(ToolExecutionTimeoutError, RunTimeoutReason.TOOL),
    _ExceptionPolicy(LeaseMonitorError, "lease_monitor_error"),
    _ExceptionPolicy((ModelProviderTimeout, OpenAITimeoutError, AnthropicTimeoutError, HttpTimeoutError), RunTimeoutReason.PROVIDER),
    _ExceptionPolicy(ModelExecutionTimeout, RunTimeoutReason.MODEL),
    _ExceptionPolicy(TimeoutError, RunTimeoutReason.EXECUTION),
)


async def handle_execution_exception(ctx: RunExecutionContext, exc: BaseException) -> AgentRun:
    if isinstance(exc, asyncio.CancelledError):
        async with ctx.sessions() as db:
            run = await db.get(AgentRun, ctx.run_id)
            cancel_requested = run is not None and run.state == RunState.CANCEL_REQUESTED
        if cancel_requested:
            return await finish_interrupted(
                ctx.sessions,
                ctx.run_id,
                ctx.lease_token,
                "runtime_error",
                catalog_model=ctx.catalog_model,
                started=ctx.started,
                redis_enabled=ctx.settings.run.redis_enabled,
            )
        if run is not None and (run.state != RunState.RUNNING or run.lease_token != ctx.lease_token):
            return run
        raise exc
    if isinstance(exc, RunConflictError):
        cancelled_result: AgentRun | None = None
        async with ctx.sessions.begin() as db:
            run = await db.get(AgentRun, ctx.run_id)
            if run is not None and run.state == RunState.CANCEL_REQUESTED and run.lease_token == ctx.lease_token:
                cancelled_result = await acknowledge_cancel(db, ctx.run_id, ctx.lease_token)
                record_runtime_call(db, run, ctx.catalog_model, ctx.started, failure="cancelled")
            else:
                return run
        await notify_run_event(ctx.run_id, terminal=True, redis_enabled=ctx.settings.run.redis_enabled)
        return cancelled_result
    for policy in EXECUTION_EXCEPTION_POLICIES:
        if isinstance(exc, policy.exc_type):
            return await finish_interrupted(
                ctx.sessions,
                ctx.run_id,
                ctx.lease_token,
                policy.failure_code,
                catalog_model=ctx.catalog_model,
                started=ctx.started,
                model_usage=ctx.model_usage if policy.include_model_usage else None,
                redis_enabled=ctx.settings.run.redis_enabled,
            )
    reason, status = classify_model_failure(exc)
    return await finish_interrupted(
        ctx.sessions,
        ctx.run_id,
        ctx.lease_token,
        reason,
        catalog_model=ctx.catalog_model,
        started=ctx.started,
        upstream_status_code=status,
        redis_enabled=ctx.settings.run.redis_enabled,
    )


async def _await_stream_with_watcher(ctx: RunExecutionContext, runtime: HarnessRuntimeAdapter, invocation: dict | Command) -> None:
    task = asyncio.create_task(
        stream_model_text(
            runtime,
            invocation,
            ctx.sessions,
            ctx.run_id,
            ctx.lease_token,
            publish_text=ctx.publish_text_live(),
            check_skill_reports=any(spec.checks_skill_reports for spec in ctx.tool_specs.values()),
            publish_reasoning=ctx.run.agent_thinking_mode != ModelThinkingMode.DISABLED,
            flush_interval_ms=ctx.settings.run.stream_flush_interval_ms,
            flush_max_chars=ctx.settings.run.stream_flush_max_chars,
            redis_enabled=ctx.settings.run.redis_enabled,
        )
    )
    stop_watcher = asyncio.Event()
    watcher = asyncio.create_task(
        watch_run(
            ctx.sessions,
            ctx.run_id,
            ctx.lease_token,
            task,
            poll_seconds=ctx.poll_seconds,
            lease_seconds=ctx.lease_seconds,
            stop_event=stop_watcher,
        )
    )
    try:
        await asyncio.wait_for(task, timeout=max(0, ctx.deadline - time.monotonic()) if ctx.deadline is not None else None)
    finally:
        stop_watcher.set()
        try:
            await asyncio.wait_for(watcher, timeout=5.0)
        except TimeoutError:
            watcher.cancel()
            with suppress(asyncio.CancelledError):
                await watcher
        except asyncio.CancelledError:
            watcher.cancel()
            with suppress(asyncio.CancelledError):
                await watcher
            raise


async def run_loop(
    ctx: RunExecutionContext,
    runtime: HarnessRuntimeAdapter,
    build_runtime: Callable[[], HarnessRuntimeAdapter],
    prepared: PreparedInvocation,
    processors: Sequence[PostTurnProcessor],
) -> LoopOutcome | AgentRun:
    ctx.started = time.perf_counter()
    ctx.deadline = time.monotonic() + ctx.timeout_seconds if ctx.timeout_seconds is not None else None
    invocation: dict | Command = prepared.invocation
    for attempt in range(2):
        await _await_stream_with_watcher(ctx, runtime, invocation)
        runtime.config["configurable"].pop("checkpoint_id", None)
        snapshot = await runtime.state()
        checkpoint_id = snapshot.config.get("configurable", {}).get("checkpoint_id")
        if not checkpoint_id:
            return await finish_interrupted(
                ctx.sessions,
                ctx.run_id,
                ctx.lease_token,
                "checkpoint_error",
                catalog_model=ctx.catalog_model,
                started=ctx.started,
                redis_enabled=ctx.settings.run.redis_enabled,
            )
        messages = snapshot.values.get("messages", [])
        new_messages = messages[prepared.previous_message_count :]
        if snapshot.next:
            kind, graph_interrupt_id, raw_payload = extract_graph_interrupt(snapshot, secret_key=ctx.settings.run.secret_key)
            async with ctx.sessions.begin() as db:
                await persist_interrupt(
                    db,
                    ctx.run_id,
                    ctx.lease_token,
                    checkpoint_id,
                    kind,
                    raw_payload,
                    graph_interrupt_id=graph_interrupt_id,
                    secret_key=ctx.settings.run.secret_key,
                )
                record_runtime_call(db, ctx.run, ctx.catalog_model, ctx.started, failure=None, messages=new_messages)
                paused_run = await db.get(AgentRun, ctx.run_id)
            await notify_run_event(ctx.run_id, redis_enabled=ctx.settings.run.redis_enabled)
            return paused_run
        retry_invocation = None
        for processor in processors:
            decision = await processor.before_finalize(ctx, attempt=attempt)
            if decision is not None and decision.retry_invocation is not None:
                retry_invocation = decision.retry_invocation
                break
        if retry_invocation is not None:
            invocation = retry_invocation
            runtime = build_runtime()
            runtime.config["metadata"]["run_id"] = f"{ctx.run_id}:retry"
            continue
        return LoopOutcome(checkpoint_id=checkpoint_id, messages=messages, new_messages=new_messages)
    raise AssertionError("执行循环未产生终止结果")


async def finalize_run(
    ctx: RunExecutionContext,
    outcome: LoopOutcome,
    processors: Sequence[PostTurnProcessor],
) -> AgentRun:
    final_text = str(outcome.messages[-1].text) if outcome.messages and isinstance(outcome.messages[-1], AIMessage) else ""
    allow_empty = any(processor.allow_empty_final_text(ctx) for processor in processors)
    if not final_text.strip() and not allow_empty:
        return await finish_interrupted(
            ctx.sessions,
            ctx.run_id,
            ctx.lease_token,
            RunModelFailureReason.EMPTY,
            catalog_model=ctx.catalog_model,
            started=ctx.started,
            redis_enabled=ctx.settings.run.redis_enabled,
        )
    final_result: AgentRun | None = None
    async with ctx.sessions.begin() as db:
        user = await db.get(Admin, ctx.run.owner_id)
        if user is None or user.status != 1 or user.is_deleted != 0:
            await request_cancel(db, ctx.run_id, ctx.run.owner_id)
            final_result = await acknowledge_cancel(db, ctx.run_id, ctx.lease_token)
            record_runtime_call(db, ctx.run, ctx.catalog_model, ctx.started, failure="cancelled", messages=outcome.new_messages)
        else:
            failure_code = None
            for processor in processors:
                check = await processor.on_finalize(db, ctx, final_text)
                final_text = check.final_text
                if check.failure_code is not None:
                    failure_code = check.failure_code
                    break
            if failure_code is not None:
                final_result = await fail_run(db, ctx.run_id, ctx.lease_token, failure_code, checkpoint_id=outcome.checkpoint_id)
                record_runtime_call(db, ctx.run, ctx.catalog_model, ctx.started, failure=failure_code, messages=outcome.new_messages)
            else:
                if ctx.should_emit_buffered_text():
                    await append_running_events(
                        db,
                        ctx.run_id,
                        ctx.lease_token,
                        [
                            RunningEventDraft(event_type=RunEventType.TEXT_DELTA, content=final_text[offset : offset + 2048])
                            for offset in range(0, len(final_text), 2048)
                        ],
                    )
                final_result = await complete_run(
                    db,
                    ctx.run_id,
                    ctx.lease_token,
                    checkpoint_id=outcome.checkpoint_id,
                    final_text=final_text,
                    artifact_settings=ctx.settings.artifact,
                )
                record_runtime_call(db, ctx.run, ctx.catalog_model, ctx.started, failure=None, messages=outcome.new_messages)
    await notify_run_event(ctx.run_id, terminal=True, redis_enabled=ctx.settings.run.redis_enabled)
    assert final_result is not None
    return final_result


async def execute_text_run(
    sessions: async_sessionmaker[AsyncSession],
    run_id: str,
    model: BaseChatModel | None,
    checkpoint_path: Path,
    *,
    resolve_model: ModelResolver | None = None,
    resolve_tools: ToolResolver | None = None,
    resume: bool = False,
    timeout_seconds: float | None = None,
    lease_seconds: int = 30,
    poll_seconds: float = 5,
    processors: Sequence[PostTurnProcessor] | None = None,
    settings: AppSettings | None = None,
) -> AgentRun:
    ctx = await prepare_run_context(
        sessions,
        run_id,
        model,
        resolve_model=resolve_model,
        resolve_tools=resolve_tools,
        resume=resume,
        timeout_seconds=timeout_seconds,
        lease_seconds=lease_seconds,
        poll_seconds=poll_seconds,
        settings=settings,
    )
    if isinstance(ctx, AgentRun):
        return ctx
    active_processors = default_post_turn_processors() if processors is None else processors
    try:
        async with open_async_checkpointer(checkpoint_path, settings=ctx.context.settings.run) as checkpointer:
            def build_runtime() -> HarnessRuntimeAdapter:
                pipeline = HarnessToolPipeline(
                    ctx.context,
                    sessions=ctx.sessions,
                    tools=ctx.tools,
                    interrupt_on=ctx.interrupt_on,
                    skill_files=ctx.skill_files,
                    session_allowed_names=ctx.session_allowed_names,
                    resuming_call_ids=ctx.original_calls,
                )
                return HarnessRuntimeAdapter(
                    ctx.runtime_config,
                    model=ctx.model,
                    tools=ctx.tools,
                    checkpointer=checkpointer,
                    sessions=ctx.sessions,
                    tool_pipeline=pipeline,
                    model_caller=partial(invoke_step_model, ctx),
                    deferred_tools=ctx.context.authorization.deferred_tools,
                    tool_specs=ctx.context.authorization.tool_specs,
                    allowed_names=ctx.context.authorization.allowed_names,
                    skill_files=ctx.skill_files,
                    summarizer=partial(summarize_history, ctx),
                    budget_observer=partial(observe_context_budget, ctx.sessions, ctx.run_id, ctx.lease_token),
                )

            runtime = build_runtime()
            prepared = await reconcile_checkpoint(ctx, runtime)
            if isinstance(prepared, AgentRun):
                return prepared
            outcome = await run_loop(ctx, runtime, build_runtime, prepared, active_processors)
            if isinstance(outcome, AgentRun):
                return outcome
            return await finalize_run(ctx, outcome, active_processors)
    except (Exception, asyncio.CancelledError) as exc:
        return await handle_execution_exception(ctx, exc)
    finally:
        if isinstance(ctx.resolve_tools, RunSessionCloseAware):
            with suppress(Exception):
                await ctx.resolve_tools.close_run(ctx.run_id)
