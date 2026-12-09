import asyncio
import json
import time
from collections.abc import Sequence
from typing import Annotated

from langchain_core.runnables import RunnableConfig
from langchain_core.tools import BaseTool, StructuredTool, tool
from pydantic import Field
from sqlalchemy import select, tuple_, update
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from app.core.credentials import decrypt_credentials
from app.core.enums.run import RunCallKind, RunEventType, RunState
from app.core.enums.skill import SkillActivityPhase
from app.core.enums.tool import RecoveryPolicy, ToolEffect, ToolFeedbackFailure, ToolInvocationState, ToolKind
from app.core.settings import AppSettings
from app.models.mcp import RunMcpTool
from app.models.run import AgentRun
from app.models.skill import RunSkill, Skill, SkillScript, SkillVersion
from app.models.tool import RunTool, ToolInvocation, UserTool
from app.services.tools.sources_builtin import supports_tools
from app.services.mcp.agent_binding import load_run_mcp_tool, load_run_mcp_tools, mcp_model_tool_name
from app.services.mcp.auth import assemble_headers
from app.services.mcp.policy import script_tool_callability
from app.services.mcp.provider import McpToolProvider
from app.services.mcp.results import deliver_mcp_result, redact_result
from app.services.runs.events import append_running_event
from app.services.runs.streaming.bus import notify_run_event
from app.services.tools.approval import is_session_mcp_tool_allowed
from app.services.skills.package_runtime import (
    managed_script_resources,
    run_skill_script_resources,
    unmanaged_skill_scripts,
)
from app.services.tools.builtin.tool_results import deliver_script_result, result_reader_tool
from app.services.tools.definitions import model_tool_name, tool_display_name
from app.services.tools.execution import (
    MCPCallTimeoutError,
    ScriptInputToolError,
    ToolArgumentsError,
    ToolNotSentError,
    ToolNotSentTimeoutError,
    VerifiedMcpToolSnapshot,
    VerifiedToolSnapshot,
    effective_tool_timeout,
    extract_tool_runtime,
    mark_request_not_sent,
    tool_argument_error_content,
    validate_tool_arguments,
)
from app.services.tools.registry import ToolCachePolicy, ToolCallAuthResult, ToolContext, ToolSourceContext, ToolSpec
from app.services.tools.sandbox.script_runner import ScriptInputRejected, require_script_environment, run_script
from app.services.tools.user_tools import load_run_tool, load_run_tools


async def confirm_invocation_success(sessions: async_sessionmaker[AsyncSession], run_id: str, call_id: str | None) -> None:
    if not call_id:
        return
    async with sessions.begin() as audit_db:
        await audit_db.execute(
            update(ToolInvocation)
            .where(
                ToolInvocation.run_id == run_id,
                ToolInvocation.call_id == call_id,
                ToolInvocation.state == ToolInvocationState.RUNNING,
            )
            .values(state=ToolInvocationState.COMPLETED, failure_code=None)
        )


async def authorize_user_tool_call(
    db: AsyncSession,
    run: AgentRun,
    tool_call_id: str,
    request_call_id: str,
    lease_token: str,
    session_allowed_names: frozenset[str] | set[str],
    approved_call_ids: frozenset[str] | set[str],
    *,
    tool_id: int,
    settings: AppSettings | None = None,
) -> ToolCallAuthResult:
    active = settings if settings is not None else AppSettings()
    try:
        item, version = await load_run_tool(db, run.id, run.owner_id, tool_id, run=run, settings=active.mcp)
    except Exception as exc:
        raise PermissionError("Tool 授权已失效") from exc
    display_name = tool_display_name(item)
    call_kind = RunCallKind.TOOL
    skill_phase = None
    if item.skill_id is not None:
        binding = await db.execute(
            select(SkillScript, Skill, RunSkill)
            .join(Skill, Skill.id == SkillScript.skill_id)
            .join(RunSkill, RunSkill.skill_id == Skill.id)
            .where(
                SkillScript.tool_id == item.id,
                SkillScript.package_hash == version.content_hash,
                RunSkill.run_id == run.id,
            ),
        )
        fixed_script = binding.first()
        if fixed_script is not None:
            script, skill, fixed = fixed_script
            call_kind = RunCallKind.SKILL
            skill_phase = SkillActivityPhase.SCRIPT
            display_name = f"{skill.name}@v{fixed.skill_version} / {script.path}"
    call_timeout = effective_tool_timeout(run.tool_timeout_seconds, kind=ToolKind.SCRIPT, settings=settings)
    verified = VerifiedToolSnapshot(
        run_id=run.id,
        tool_id=item.id,
        tool=item,
        version=version,
        tool_timeout_seconds=run.tool_timeout_seconds,
    )
    return ToolCallAuthResult(
        call_kind=call_kind,
        display_name=display_name,
        skill_phase=skill_phase,
        call_timeout=call_timeout,
        record_invocation=True,
        tool_id=item.id,
        tool_version=version.version,
        invocation_effect=version.effect,
        verified_tool=verified,
    )


async def authorize_mcp_tool_call(
    db: AsyncSession,
    run: AgentRun,
    tool_call_id: str,
    request_call_id: str,
    lease_token: str,
    session_allowed_names: frozenset[str] | set[str],
    approved_call_ids: frozenset[str] | set[str],
    *,
    connection_id: int,
    remote_name: str,
    settings: AppSettings | None = None,
) -> ToolCallAuthResult:
    active = settings if settings is not None else AppSettings()
    try:
        row, connection = await load_run_mcp_tool(db, run.id, run.owner_id, connection_id, remote_name, run=run, settings=active.mcp)
    except Exception as exc:
        raise PermissionError("MCP 工具授权已失效") from exc
    tool_name = mcp_model_tool_name(row.connection_id, row.remote_name)
    if tool_name in session_allowed_names and request_call_id not in approved_call_ids:
        if not await is_session_mcp_tool_allowed(db, run, row, connection, settings=active.mcp):
            raise PermissionError("会话放行已撤销或策略已变化，请重新确认工具调用")
        await append_running_event(
            db,
            run.id,
            lease_token,
            RunEventType.MCP_APPROVAL_ALLOWED,
            tool_name=tool_name,
            tool_call_id=tool_call_id,
            details={
                "connection_id": row.connection_id,
                "remote_name": row.remote_name,
                "source": "session",
            },
        )
    base_timeout = effective_tool_timeout(run.tool_timeout_seconds, kind=ToolKind.MCP, settings=settings)
    call_timeout = base_timeout + 2 if base_timeout is not None else None
    verified = VerifiedMcpToolSnapshot(
        run_id=run.id,
        connection_id=row.connection_id,
        remote_name=row.remote_name,
        row=row,
        connection=connection,
        tool_timeout_seconds=run.tool_timeout_seconds,
    )
    return ToolCallAuthResult(
        call_kind=RunCallKind.MCP,
        display_name=row.display_name,
        call_timeout=call_timeout,
        record_invocation=True,
        mcp_connection_id=row.connection_id,
        mcp_tool_name=row.remote_name,
        invocation_effect=ToolEffect(row.effect),
        verified_mcp_tool=verified,
    )


async def run_unmanaged_skill_script_entries(db: AsyncSession, run_id: str) -> list[tuple[int, str]]:
    rows = list(await db.scalars(select(RunSkill).where(RunSkill.run_id == run_id).order_by(RunSkill.id)))
    if not rows:
        return []
    pairs = [(row.skill_id, row.skill_version) for row in rows]
    versions = list(await db.scalars(select(SkillVersion).where(tuple_(SkillVersion.skill_id, SkillVersion.version).in_(pairs))))
    if not versions:
        return []
    hash_pairs = [(version.skill_id, version.content_hash) for version in versions]
    bindings = list(await db.scalars(select(SkillScript).where(tuple_(SkillScript.skill_id, SkillScript.package_hash).in_(hash_pairs))))
    managed_by_skill: dict[int, set[str]] = {}
    for binding in bindings:
        managed_by_skill.setdefault(binding.skill_id, set()).add(binding.path)
    entries: list[tuple[int, str]] = []
    for version in versions:
        for script_path in unmanaged_skill_scripts(version, managed_by_skill.get(version.skill_id, frozenset())):
            entries.append((version.skill_id, script_path))
    return entries


class SkillScriptRunnerToolSource:
    async def specs(self, db: AsyncSession, run: AgentRun, *, context: ToolSourceContext) -> Sequence[ToolSpec]:
        if not supports_tools(context.model):
            return ()
        entries = await run_unmanaged_skill_script_entries(db, run.id)
        if not entries:
            return ()

        def runner_factory(tool_ctx: ToolContext) -> BaseTool:
            @tool(
                "run_skill_script",
                description=(
                    "在独立、临时、无外网且只读的脚本沙箱中运行当前已挂载 Skill 包内 scripts/ 下的 Python 或 Bash 脚本。\n"
                    "参数来源：请先通过 load_skill 读取目标 Skill 以确认其 skill_id、脚本相对路径（如 scripts/run.py）及入参约定；"
                    "arguments 以 JSON 形式通过标准输入（stdin）传入脚本，cli_args 作为命令行位置参数传入。\n"
                    "环境边界：本工具运行于隔离临时脚本沙箱，不挂载会话的 /workspace 与 /input 目录；"
                    "若需运行会读写 /workspace 文件的 Skill 脚本，请改用 execute_python 或 execute_bash 执行 /workspace/skills/<技能名>/scripts/...。"
                ),
            )
            async def run_skill_script(
                skill_id: Annotated[int, Field(description="已挂载技能的整数 skill_id（可从 load_skill 返回结果获取）")],
                path: Annotated[str, Field(description="技能包内位于 scripts/ 下的相对脚本路径，如 scripts/check.py")],
                arguments: Annotated[dict | None, Field(default=None, description="可选；作为 JSON 序列化后经标准输入（stdin）传给脚本的参数对象")] = None,
                cli_args: Annotated[list[str] | None, Field(default=None, description="可选；追加传给脚本的命令行参数字符串列表")] = None,
                runnable_config: RunnableConfig = None,
            ) -> str:
                runtime = extract_tool_runtime(runnable_config)
                async with tool_ctx.sessions() as current_db:
                    current = await tool_ctx.require_active(current_db, enabled=lambda item: item.id == tool_ctx.run_id)
                    timeout = effective_tool_timeout(current.tool_timeout_seconds, kind=ToolKind.SCRIPT, settings=tool_ctx.settings)
                    resource = await run_skill_script_resources(
                        current_db,
                        tool_ctx.run_id,
                        tool_ctx.owner_id,
                        skill_id,
                        path,
                        sandbox_storage_dir=tool_ctx.settings.script_sandbox.storage_dir,
                    )
                try:
                    output = await run_script(
                        resource["language"],
                        resource["source"],
                        arguments or {},
                        timeout,
                        package_dir=resource["package_dir"],
                        entrypoint=resource["entrypoint"],
                        args=cli_args,
                        allow_plain_output=True,
                        settings=tool_ctx.settings.script_sandbox,
                        sandbox_backend=context.sandbox_manager.backend if context.sandbox_manager is not None else None,
                    )
                except ScriptInputRejected as exc:
                    raise ScriptInputToolError(
                        json.dumps(
                            {
                                "error": ToolFeedbackFailure.SCRIPT_INPUT_REJECTED,
                                "message": str(exc),
                                "retryable": True,
                            },
                            ensure_ascii=False,
                        ),
                    ) from None
                return await deliver_script_result(
                    output,
                    tool_ctx.with_call_id(runtime.tool_call_id),
                    tool_id=None,
                    skill_id=skill_id,
                    tool_name="run_skill_script",
                    call_id=runtime.tool_call_id,
                )

            return run_skill_script

        return (
            ToolSpec(
                name="run_skill_script",
                factory=runner_factory,
                enabled=lambda current: current.id == run.id,
                requires_approval=False,
                effect=ToolEffect.READ,
                recovery=RecoveryPolicy.SAFE,
                call_kind=RunCallKind.SKILL,
                display_name="Skill 脚本运行",
            ),
        )


class ToolResultReaderSource:
    async def specs(self, db: AsyncSession, run: AgentRun, *, context: ToolSourceContext) -> Sequence[ToolSpec]:
        has_script = await db.scalar(select(RunTool.id).where(RunTool.run_id == run.id).limit(1)) is not None
        has_mcp = await db.scalar(select(RunMcpTool.id).where(RunMcpTool.run_id == run.id).limit(1)) is not None
        if not has_script and not has_mcp and not await run_unmanaged_skill_script_entries(db, run.id):
            return ()
        return (
            ToolSpec(
                name="read_tool_result",
                factory=result_reader_tool,
                enabled=lambda current: current.state == RunState.RUNNING,
                requires_approval=False,
                effect=ToolEffect.READ,
                recovery=RecoveryPolicy.SAFE,
                display_name="分页读取工具结果",
            ),
        )


class _UserToolSourceBase:
    tool_kind: ToolKind
    defer_schema: bool = False
    call_kind: RunCallKind = RunCallKind.TOOL

    async def specs(self, db: AsyncSession, run: AgentRun, *, context: ToolSourceContext) -> Sequence[ToolSpec]:
        user_tools = list(context.run_tools) if context.run_tools is not None else await load_run_tools(db, run.id, run.owner_id, run=run, settings=context.settings.mcp)
        selected_pairs = [(definition, version) for definition, version in user_tools if definition.kind == self.tool_kind]
        if not selected_pairs:
            return ()
        approval_policies = dict((await db.execute(select(RunTool.tool_id, RunTool.requires_approval).where(RunTool.run_id == run.id))).all())
        result: list[ToolSpec] = []
        for definition, version in selected_pairs:
            tool_name = model_tool_name(definition)
            schema = dict(version.input_schema)
            requires_approval = approval_policies.get(definition.id)
            if requires_approval is None:
                decision = script_tool_callability(definition, version, run.owner_id)
                requires_approval = bool(decision["policy"]["requires_approval"] if decision["policy"] else version.requires_approval)
            runner = self._make_runner(context, run, definition, tool_name)
            description = f"工具名称：{tool_display_name(definition)}。{definition.description}"
            tool_id = definition.id

            async def authorize_call(
                auth_db: AsyncSession,
                auth_run: AgentRun,
                tool_call_id: str,
                request_call_id: str,
                lease_token: str,
                session_allowed_names: frozenset[str] | set[str],
                approved_call_ids: frozenset[str] | set[str],
                *,
                _tool_id: int = tool_id,
                _settings: AppSettings = context.settings,
            ) -> ToolCallAuthResult:
                return await authorize_user_tool_call(
                    auth_db,
                    auth_run,
                    tool_call_id,
                    request_call_id,
                    lease_token,
                    session_allowed_names,
                    approved_call_ids,
                    tool_id=_tool_id,
                    settings=_settings,
                )

            def build_tool(
                _tool_ctx: ToolContext,
                *,
                _runner=runner,
                _name: str = tool_name,
                _description: str = description,
                _schema: dict = schema,
            ) -> BaseTool:
                return StructuredTool.from_function(
                    coroutine=_runner,
                    name=_name,
                    description=_description,
                    args_schema=_schema,
                    handle_tool_error=tool_argument_error_content,
                )

            effect = ToolEffect(version.effect)
            cache_policy = (
                ToolCachePolicy(
                    namespace=self.tool_kind.value,
                    version_token=":".join(
                        (
                            str(definition.id),
                            str(version.version),
                            version.content_hash,
                            version.environment_image or "",
                            version.environment_key or "",
                        )
                    ),
                )
                if effect == ToolEffect.READ
                else None
            )
            result.append(
                ToolSpec(
                    name=tool_name,
                    factory=build_tool,
                    enabled=lambda current: current.id == run.id,
                    requires_approval=bool(requires_approval),
                    effect=effect,
                    recovery=RecoveryPolicy(version.recovery_policy),
                    call_kind=self.call_kind,
                    display_name=tool_display_name(definition),
                    defer_schema=self.defer_schema,
                    tool_id=definition.id,
                    tool_kind=self.tool_kind,
                    record_invocation=True,
                    policy_verified=True,
                    require_active_on_resolve=False,
                    authorize_call=authorize_call,
                    cache_policy=cache_policy,
                ),
            )
        return result

    def _make_runner(self, context: ToolSourceContext, run: AgentRun, definition: UserTool, tool_name: str):
        raise NotImplementedError


class ScriptToolSource(_UserToolSourceBase):
    tool_kind = ToolKind.SCRIPT
    defer_schema = False
    call_kind = RunCallKind.TOOL

    def _make_runner(self, source_context: ToolSourceContext, run: AgentRun, definition: UserTool, tool_name: str):
        sessions = source_context.sessions
        tool_id = definition.id
        active_settings = source_context.settings

        async def invoke(runnable_config: RunnableConfig = None, **arguments):
            runtime = extract_tool_runtime(runnable_config)
            tool_ctx = ToolContext(
                sessions,
                run.id,
                run.owner_id,
                run.lease_token,
                settings=active_settings,
                active_call_id=runtime.tool_call_id,
            )
            verified = runtime.verified_tool
            package_options = {}
            try:
                if verified is not None and verified.run_id == run.id and verified.tool_id == tool_id:
                    selected, selected_version = verified.tool, verified.version
                    timeout = effective_tool_timeout(verified.tool_timeout_seconds, kind=selected.kind, settings=active_settings)
                    if selected.skill_id is not None:
                        async with sessions() as current_db:
                            package_options = await managed_script_resources(
                                current_db,
                                run.id,
                                run.owner_id,
                                selected,
                                selected_version,
                                sandbox_storage_dir=active_settings.script_sandbox.storage_dir,
                            )
                else:
                    async with sessions() as current_db:
                        current = await tool_ctx.require_active(current_db, enabled=lambda item: item.id == run.id)
                        selected, selected_version = await load_run_tool(current_db, run.id, run.owner_id, tool_id, run=current)
                        timeout = effective_tool_timeout(current.tool_timeout_seconds, kind=selected.kind, settings=active_settings)
                        if selected.skill_id is not None:
                            package_options = await managed_script_resources(
                                current_db,
                                run.id,
                                run.owner_id,
                                selected,
                                selected_version,
                                sandbox_storage_dir=active_settings.script_sandbox.storage_dir,
                            )
                validate_tool_arguments(selected_version.input_schema, arguments)
                language, source = selected_version.script_language, selected_version.source_code
                environment = await require_script_environment(selected_version, settings=active_settings.script_sandbox)
            except (ToolArgumentsError, ToolNotSentError):
                raise
            except asyncio.CancelledError as exc:
                mark_request_not_sent(exc)
                raise
            except Exception as exc:
                raise ToolNotSentError("工具执行前核对失败，业务调用尚未发送") from exc

            options = {"environment": environment} if environment is not None else {}
            try:
                output = await run_script(
                    language,
                    source,
                    arguments,
                    timeout,
                    **options,
                    **package_options,
                    settings=active_settings.script_sandbox,
                    sandbox_backend=source_context.sandbox_manager.backend if source_context.sandbox_manager is not None else None,
                )
            except ScriptInputRejected as exc:
                if selected_version.effect != ToolEffect.READ:
                    raise
                raise ScriptInputToolError(
                    json.dumps(
                        {
                            "error": ToolFeedbackFailure.SCRIPT_INPUT_REJECTED,
                            "message": str(exc),
                            "retryable": True,
                            "guidance": "脚本已执行并拒绝本次输入。请依据校验提示和 Skill 规则修正真实参数，"
                            "使用新的调用 ID 再调用；不要删除真实发现项或编造审核依据。",
                        },
                        ensure_ascii=False,
                    ),
                ) from None
            if len(output.encode(errors="backslashreplace")) > active_settings.run.script_result_preview_bytes:
                await confirm_invocation_success(sessions, tool_ctx.run_id, runtime.tool_call_id)
            return await deliver_script_result(
                output,
                tool_ctx,
                tool_id=selected.id,
                tool_name=tool_name,
                call_id=runtime.tool_call_id,
            )

        return invoke


class McpToolSource:
    async def specs(self, db: AsyncSession, run: AgentRun, *, context: ToolSourceContext) -> Sequence[ToolSpec]:
        rows = list(context.run_mcp_tools) if context.run_mcp_tools is not None else await load_run_mcp_tools(db, run.id, run.owner_id, run=run, settings=context.settings.mcp)
        if not rows:
            return ()
        result: list[ToolSpec] = []
        for row, connection in rows:
            tool_name = mcp_model_tool_name(row.connection_id, row.remote_name)
            schema = dict(row.input_schema)
            description = f"工具名称：{row.display_name}。{row.description}"
            runner = self._make_runner(context, run, row, tool_name)
            conn_id = row.connection_id
            remote_name = row.remote_name

            async def authorize_call(
                auth_db: AsyncSession,
                auth_run: AgentRun,
                tool_call_id: str,
                request_call_id: str,
                lease_token: str,
                session_allowed_names: frozenset[str] | set[str],
                approved_call_ids: frozenset[str] | set[str],
                *,
                _connection_id: int = conn_id,
                _remote_name: str = remote_name,
                _settings: AppSettings = context.settings,
            ) -> ToolCallAuthResult:
                return await authorize_mcp_tool_call(
                    auth_db,
                    auth_run,
                    tool_call_id,
                    request_call_id,
                    lease_token,
                    session_allowed_names,
                    approved_call_ids,
                    connection_id=_connection_id,
                    remote_name=_remote_name,
                    settings=_settings,
                )

            def build_tool(
                _tool_ctx: ToolContext,
                *,
                _runner=runner,
                _name: str = tool_name,
                _description: str = description,
                _schema: dict = schema,
            ) -> BaseTool:
                return StructuredTool.from_function(
                    coroutine=_runner,
                    name=_name,
                    description=_description,
                    args_schema=_schema,
                    handle_tool_error=tool_argument_error_content,
                )

            effect = ToolEffect(row.effect)
            cache_policy = (
                ToolCachePolicy(
                    namespace=ToolKind.MCP.value,
                    version_token=f"{row.connection_id}:{connection.version}:{row.remote_name}",
                )
                if effect == ToolEffect.READ
                else None
            )
            result.append(
                ToolSpec(
                    name=tool_name,
                    factory=build_tool,
                    enabled=lambda current: current.id == run.id,
                    requires_approval=bool(row.requires_approval),
                    effect=effect,
                    recovery=RecoveryPolicy.SAFE if effect == ToolEffect.READ else RecoveryPolicy.MANUAL,
                    call_kind=RunCallKind.MCP,
                    display_name=row.display_name,
                    defer_schema=True,
                    tool_id=row.connection_tool_id,
                    tool_kind=ToolKind.MCP,
                    record_invocation=True,
                    policy_verified=True,
                    require_active_on_resolve=False,
                    authorize_call=authorize_call,
                    cache_policy=cache_policy,
                )
            )
        return result

    def _make_runner(self, source_context: ToolSourceContext, run: AgentRun, row: RunMcpTool, tool_name: str):
        sessions = source_context.sessions
        active_settings = source_context.settings
        mcp_provider = source_context.mcp_provider if source_context.mcp_provider is not None else McpToolProvider(settings=active_settings.mcp)
        connection_id = row.connection_id
        remote_name = row.remote_name

        async def invoke(runnable_config: RunnableConfig = None, **arguments):
            runtime = extract_tool_runtime(runnable_config)
            tool_ctx = ToolContext(
                sessions,
                run.id,
                run.owner_id,
                run.lease_token,
                settings=active_settings,
                active_call_id=runtime.tool_call_id,
            )
            try:
                verified = runtime.verified_mcp_tool
                if (
                    verified is not None
                    and verified.run_id == run.id
                    and verified.connection_id == connection_id
                    and verified.remote_name == remote_name
                ):
                    fixed = verified.row
                    live_connection = verified.connection
                    timeout = effective_tool_timeout(verified.tool_timeout_seconds, kind=ToolKind.MCP, settings=active_settings)
                else:
                    async with sessions() as current_db:
                        current = await tool_ctx.require_active(current_db, enabled=lambda item: item.id == run.id)
                        fixed, live_connection = await load_run_mcp_tool(
                            current_db,
                            run.id,
                            run.owner_id,
                            connection_id,
                            remote_name,
                            run=current,
                            settings=active_settings.mcp,
                        )
                        timeout = effective_tool_timeout(current.tool_timeout_seconds, kind=ToolKind.MCP, settings=active_settings)
                if fixed.effect == ToolEffect.WRITE and runtime.tool_call_id is None:
                    raise ValueError("外部写工具必须经过正式执行上下文")
                config = dict(live_connection.config)
                credentials = live_connection.encrypted_credentials
                config_version = live_connection.version
                expected_schema = fixed.input_schema
                expected_output_schema = fixed.output_schema
                expected_annotations = fixed.annotations
                is_read_only = fixed.effect == ToolEffect.READ
                lease_token = run.lease_token
                validate_tool_arguments(expected_schema, arguments)
            except (ToolArgumentsError, ToolNotSentError):
                raise
            except asyncio.CancelledError as exc:
                mark_request_not_sent(exc)
                raise
            except Exception as exc:
                raise ToolNotSentError("工具执行前核对失败，业务调用尚未发送") from exc

            active_call_id = runtime.tool_call_id or ""
            key, sensitive_headers = decrypt_credentials(credentials)
            progress_secrets = [
                key,
                *sensitive_headers.values(),
                *assemble_headers(config, credentials, require_key=False).values(),
            ]
            progress_state = {"count": 0, "last_at": 0.0}

            async def on_progress(progress: float, total: float | None, message: str | None) -> None:
                if progress_state["count"] >= 20:
                    return
                now_tick = time.monotonic()
                terminal = total is not None and progress >= total
                if progress_state["count"] > 0 and not terminal and now_tick - progress_state["last_at"] < 0.5:
                    return
                progress_state["count"] += 1
                progress_state["last_at"] = now_tick
                try:
                    clean_message = str(redact_result(message, secrets=progress_secrets))[:256] if message is not None else None
                    async with sessions.begin() as event_db:
                        await append_running_event(
                            event_db,
                            run.id,
                            lease_token,
                            RunEventType.TOOL_PROGRESS,
                            tool_call_id=active_call_id,
                            tool_name=tool_name,
                            details={
                                "progress": progress,
                                "total": total,
                                "message": clean_message,
                            },
                        )
                    await notify_run_event(run.id, redis_enabled=active_settings.run.redis_enabled)
                except Exception:
                    return

            async def deliver(response):
                await confirm_invocation_success(sessions, tool_ctx.run_id, runtime.tool_call_id)
                return await deliver_mcp_result(
                    response,
                    tool_ctx,
                    tool_name=tool_name,
                    config=config,
                    credentials=credentials,
                    call_id=runtime.tool_call_id,
                )

            try:
                return await mcp_provider.call(
                    config=config,
                    tool_name=remote_name,
                    arguments=arguments,
                    encrypted_credentials=credentials,
                    timeout_seconds=timeout,
                    expected_schema=expected_schema,
                    expected_read_only=is_read_only,
                    expected_annotations=expected_annotations,
                    expected_output_schema=expected_output_schema,
                    progress_callback=on_progress,
                    result_handler=deliver,
                    session_identity={
                        "run_id": run.id,
                        "owner_id": run.owner_id,
                        "lease_token": lease_token,
                        "connection_id": connection_id,
                        "config_version": config_version,
                        "tool_id": fixed.connection_tool_id,
                    },
                )
            except ToolNotSentTimeoutError:
                if not is_read_only:
                    raise
                raise MCPCallTimeoutError(
                    json.dumps(
                        {
                            "error": "tool_timeout",
                            "message": "只读 MCP 工具在调用发送前超时，会话保持可用，可修正或重试。",
                            "retryable": True,
                        },
                        ensure_ascii=False,
                    ),
                ) from None
            except TimeoutError:
                if not is_read_only:
                    await mcp_provider.close_run(run.id)
                    raise
                raise MCPCallTimeoutError(
                    json.dumps(
                        {
                            "error": "tool_timeout",
                            "message": "只读 MCP 工具单次调用超时，会话保持可用；如需继续可使用新的调用 ID 重试。",
                            "retryable": True,
                        },
                        ensure_ascii=False,
                    ),
                ) from None

        return invoke
