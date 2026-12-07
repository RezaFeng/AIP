import asyncio
import json
from typing import Annotated

from langchain_core.tools import BaseTool, ToolException, tool
from pydantic import Field

from app.core.enums.tool import BuiltinCapability
from app.core.settings import AppSettings
from app.services.tools.call_timeouts import effective_tool_timeout
from app.services.tools.code_execution import (
    collect_publish_outputs_from_instance,
    collect_run_input_artifacts,
    stage_sandbox_outputs,
    sync_artifacts_to_sandbox,
)
from app.services.tools.registry import ToolContext
from app.services.tools.sandbox_provider import MAX_CODE_BYTES, SandboxOutputFile, validate_sandbox_relpath
from app.services.tools.sandbox_sessions import SandboxSessionManager


def _normalize_bash_cwd(cwd: str) -> str:
    cleaned = (cwd or "/workspace").strip()
    if not cleaned or cleaned in {".", "/workspace", "/workspace/"}:
        return "/workspace"
    if cleaned.startswith("/workspace/"):
        rel = validate_sandbox_relpath(cleaned[len("/workspace/") :], allow_inputs=False)
        return f"/workspace/{rel}"
    if not cleaned.startswith("/"):
        rel = validate_sandbox_relpath(cleaned, allow_inputs=False)
        return f"/workspace/{rel}"
    raise ValueError("cwd 必须位于 /workspace 目录内")


def bash_execution_tool(
    context: ToolContext,
    *,
    sandbox_manager: SandboxSessionManager | None = None,
) -> BaseTool:
    settings = getattr(context, "settings", None) or AppSettings()
    manager = sandbox_manager if sandbox_manager is not None else SandboxSessionManager(settings=settings)

    @tool(
        "execute_bash",
        description="会话沙箱 /workspace 无外网 Bash（交付写 /output/ 或 publish_files）。",
    )
    async def execute_bash(
        command: Annotated[str, Field(description="Bash 命令")],
        cwd: Annotated[str, Field(default="/workspace", description="工作目录")] = "/workspace",
        publish_files: Annotated[
            list[str] | None,
            Field(default=None, description="发布交付的相对路径"),
        ] = None,
    ) -> str:
        if not isinstance(command, str) or not command.strip():
            raise ToolException("待执行的 Bash 命令不能为空")
        if len(command.encode("utf-8")) > MAX_CODE_BYTES:
            raise ToolException("Bash 命令不能超过 64 KiB")
        try:
            clean_cwd = _normalize_bash_cwd(cwd)
        except ValueError as exc:
            raise ToolException(str(exc)) from None
        publish_list = list(dict.fromkeys(item.strip() for item in (publish_files or []) if isinstance(item, str) and item.strip()))
        max_input_bytes = settings.code_sandbox.max_input_bytes

        async with context.sessions() as db:
            run = await context.require_active(
                db,
                enabled=lambda current: current.id == context.run_id
                and BuiltinCapability.CODE_EXECUTION.value in (current.agent_builtin_capabilities or ()),
            )
            to_read, _ = await collect_run_input_artifacts(
                db,
                run,
                context,
                extra_ids=(),
                max_input_bytes=max_input_bytes,
            )

        timeout_seconds = effective_tool_timeout(run.tool_timeout_seconds, tool_name="execute_bash", settings=settings)
        handle = await manager.acquire_for_run(context.sessions, run, settings)
        await sync_artifacts_to_sandbox(handle, manager, context, to_read, settings=settings)

        before_files = {item.path: item.byte_size for item in await handle.instance.list_files(include_inputs=False)}
        try:
            async with asyncio.timeout(timeout_seconds + 5):
                execution = await handle.instance.exec_bash(command, cwd=clean_cwd, timeout_seconds=timeout_seconds)
        except ValueError as exc:
            raise ToolException(str(exc)) from None
        after_files = {item.path: item.byte_size for item in await handle.instance.list_files(include_inputs=False)}
        workspace_changed_files = sorted(
            rel_path for rel_path, size in after_files.items() if before_files.get(rel_path) != size
        )

        all_outputs: list[SandboxOutputFile] = list(execution.output_files)
        if execution.exit_code == 0 and publish_list:
            try:
                extra_outputs = await collect_publish_outputs_from_instance(handle.instance, publish_list)
            except ValueError as exc:
                raise ToolException(str(exc)) from None
            existing_names = {item.filename for item in all_outputs}
            for item in extra_outputs:
                if item.filename not in existing_names:
                    all_outputs.append(item)
                    existing_names.add(item.filename)

        async with context.sessions() as db:
            await context.require_active(
                db,
                enabled=lambda current: current.id == context.run_id
                and BuiltinCapability.CODE_EXECUTION.value in (current.agent_builtin_capabilities or ()),
            )

        staged_outputs, skipped_outputs = await stage_sandbox_outputs(context, all_outputs, settings=settings)

        return json.dumps(
            {
                "exit_code": execution.exit_code,
                "stdout": execution.stdout,
                "stderr": execution.stderr,
                "stdout_truncated": execution.stdout_truncated,
                "stderr_truncated": execution.stderr_truncated,
                "duration_ms": execution.duration_ms,
                "workspace_changed_files": workspace_changed_files[:20],
                "artifacts": staged_outputs,
                "skipped_outputs": skipped_outputs,
            },
            ensure_ascii=False,
        )

    execute_bash.handle_tool_error = True
    return execute_bash
