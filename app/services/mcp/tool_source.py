import asyncio
from collections.abc import Sequence
from dataclasses import dataclass
import json
import time
from typing import Any

from langchain_core.runnables import RunnableConfig
from langchain_core.tools import BaseTool, StructuredTool
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.credentials import decrypt_credentials
from app.core.enums.run import RunCallKind, RunEventType
from app.core.enums.tool import RecoveryPolicy, ToolEffect, ToolKind
from app.core.settings import AppSettings, McpSettings
from app.models.mcp import RunMcpTool
from app.models.run import AgentRun
from app.services.mcp.agent_binding import (
    load_run_mcp_tool,
    load_run_mcp_tools,
    mcp_model_tool_name,
    snapshot_run_mcp_tools,
)
from app.services.mcp.auth import assemble_headers
from app.services.mcp.provider import McpToolProvider
from app.services.mcp.results import deliver_mcp_result, redact_result
from app.services.runs.events import append_running_event
from app.services.runs.streaming.bus import notify_run_event
from app.services.tools.approval import is_session_mcp_tool_allowed
from app.services.tools.execution import (
    MCPCallTimeoutError,
    ToolArgumentsError,
    ToolNotSentError,
    ToolNotSentTimeoutError,
    effective_tool_timeout,
    extract_tool_runtime,
    mark_request_not_sent,
    tool_argument_error_content,
    validate_tool_arguments,
)
from app.services.tools.registry import (
    InvocationAuditTarget,
    ToolCachePolicy,
    ToolCallAuthResult,
    ToolCatalogEntry,
    ToolContext,
    ToolSearchMetadata,
    ToolSourceContext,
    ToolSpec,
    register_tool_source,
)
from app.services.tools.user_tools import confirm_invocation_success, register_run_tool_snapshotter


@dataclass(frozen=True, slots=True)
class VerifiedMcpToolSnapshot:
    run_id: str
    connection_id: int
    remote_name: str
    row: Any
    connection: Any
    tool_timeout_seconds: int | None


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
        audit_target=InvocationAuditTarget(mcp_connection_id=row.connection_id, mcp_tool_name=row.remote_name),
        invocation_effect=ToolEffect(row.effect),
        verified_snapshot=verified,
    )


class McpToolSource:
    catalog_entries: tuple[ToolCatalogEntry, ...] = ()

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
                    uses_execution_slot=True,
                    search_metadata=ToolSearchMetadata(
                        raw_name=row.remote_name,
                        connection_id=row.connection_id,
                        remote_name=row.remote_name,
                    ),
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
                verified = runtime.verified_snapshot if isinstance(runtime.verified_snapshot, VerifiedMcpToolSnapshot) else None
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


async def _snapshot_mcp_tools(
    db: AsyncSession,
    run_id: str,
    agent_id: int,
    actor_id: int,
    settings: McpSettings | None,
) -> None:
    await snapshot_run_mcp_tools(db, run_id, agent_id, actor_id, settings=settings)


def register_mcp_tool_source() -> None:
    register_tool_source("mcp", McpToolSource())
    register_run_tool_snapshotter("mcp", _snapshot_mcp_tools)
