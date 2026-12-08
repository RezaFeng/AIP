from typing import Annotated

from langchain_core.tools import BaseTool, ToolException, tool
from pydantic import Field

from app.core.settings import AppSettings
from app.services.tools.code_execution import run_sandbox_execution
from app.services.tools.registry import ToolContext
from app.services.tools.sandbox_provider import MAX_CODE_BYTES, validate_sandbox_relpath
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
        return await run_sandbox_execution(
            context,
            manager,
            tool_name="execute_bash",
            settings=settings,
            runner=lambda instance, timeout_seconds: instance.exec_bash(command, cwd=clean_cwd, timeout_seconds=timeout_seconds),
            publish_files=publish_files or (),
            include_mounted_inputs=False,
        )

    execute_bash.handle_tool_error = True
    return execute_bash
