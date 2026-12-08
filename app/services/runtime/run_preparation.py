import asyncio
from collections.abc import Sequence

from langchain_core.language_models.chat_models import BaseChatModel
from langchain_core.messages import BaseMessage, HumanMessage
from langchain_core.tools import BaseTool
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from app.core.enums.common import MessageRole
from app.core.enums.mcp import McpToolSchemaMode
from app.core.enums.model import ContextBudgetScope, ModelCapability
from app.core.enums.run import RunCallKind, RunEventType, RunModelFailureReason, RunRuntimeFailureReason, RunState
from app.core.enums.tool import RecoveryPolicy, ToolEffect, ToolKind
from app.core.settings import AppSettings
from app.models.agent import AgentConfig
from app.models.provider import ModelCatalog
from app.models.run import AgentRun, AgentRunMessage, RunInterrupt
from app.models.session import AgentSession
from app.models.workspace import WorkspaceDispatch
from app.schemas.task_list import TASK_LIST_TOOL_NAME, prepare_inherited_task_list
from app.services.agents.access import can_access_run_agent
from app.services.artifacts.message_attachments import (
    AttachmentContextUnavailable,
    load_model_attachment_context,
    load_model_image_context,
)
from app.services.mcp.agent_binding import load_run_mcp_tools, mcp_model_tool_name
from app.services.mcp.tool_search import make_tool_search
from app.services.runtime.adapter import HarnessRuntimeAdapter, RuntimeRunConfig
from app.services.runtime.approval_policy import denied_tool_names
from app.services.runtime.context_budget import ATTACHMENT_MARKER, estimate_context_budget
from app.services.runtime.context_engine import STATIC_DYNAMIC_TOOL_THRESHOLD
from app.services.runtime.conversation_history import build_tape_healing_updates, load_incomplete_runs_since
from app.services.runtime.event_stream import notify_run_event
from app.services.runtime.execution_context import (
    ModelResolver,
    PreparedInvocation,
    RunAuthorizationSnapshot,
    RunBudgets,
    RunContext,
    RunExecutionContext,
    ToolResolver,
)
from app.services.runtime.interrupts import extract_graph_interrupt, get_interrupt_handler
from app.services.runtime.manager import append_running_event, claim_run, fail_run, resume_interrupted_run
from app.services.runtime.model_execution import finish_interrupted, observe_context_budget
from app.services.runtime.prompt_assembly import UntrustedDocument, build_untrusted_context_message
from app.services.sessions.approval import allowed_session_tools
from app.services.sessions.models import handoff_messages
from app.services.skills.package_runtime import load_run_skill_files
from app.services.skills.reports import required_report_skill_ids
from app.services.skills.service import parse_skill_frontmatter
from app.services.tools.definitions import model_tool_name, skill_tool_catalog, tool_display_name, tool_name_aliases
from app.services.tools.registry import RESERVED_TOOL_NAMES, ToolContext, ToolSpec, get_tool_spec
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
        inherited_event = None
        async with ctx.sessions.begin() as db:
            current_run = await db.get(AgentRun, ctx.run_id)
            if current_run is not None and current_run.task_list is None:
                current_run.task_list = inherited_task_list
                inherited_event = await append_running_event(
                    db,
                    ctx.run_id,
                    ctx.lease_token,
                    RunEventType.TASK_LIST_UPDATED,
                    tool_name=TASK_LIST_TOOL_NAME,
                    details=inherited_task_list,
                )
            elif current_run is not None and isinstance(current_run.task_list, dict):
                inherited_task_list = current_run.task_list
        if inherited_event is not None:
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
