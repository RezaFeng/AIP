import asyncio
import json
from collections.abc import Awaitable, Callable, Sequence
from typing import Any

from pydantic import BaseModel, Field
from pydantic_ai.exceptions import ModelRetry
from pydantic_ai.tools import Tool
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.enums.tool import BuiltinCapability, RecoveryPolicy, ToolEffect
from app.core.settings import AppSettings
from app.models.run import AgentRun
from app.services.artifacts.access import normalize_extra_input_ids
from app.services.sandbox.contract import (
    MAX_COMMAND_BYTES,
    SandboxExecResult,
    SandboxInstance,
    validate_sandbox_relpath,
)
from app.services.sandbox.sessions import SandboxSessionManager
from app.services.tools.execution import effective_tool_timeout
from app.services.tools.registry import (
    ToolCatalogEntry,
    ToolContext,
    ToolSourceContext,
    ToolSpec,
    make_native_tool,
    supports_tools,
)

_EXECUTE_PYTHON_ENTRY = ToolCatalogEntry(
    model_name="execute_python",
    display_name="Python 代码执行",
    description="在独立无外网会话沙箱中运行 Python 数据分析、绘图与文档生成",
    tier="capability",
    capability_key="code_execution",
    prompt_group="sandbox",
)
_EXECUTE_BASH_ENTRY = ToolCatalogEntry(
    model_name="execute_bash",
    display_name="沙箱 Bash 命令",
    description="在独立无外网会话沙箱 /workspace 中执行受控 Bash 命令",
    tier="capability",
    capability_key="code_execution",
    prompt_group="sandbox",
)


def _code_sandbox_timeout_cap(active: AppSettings) -> int:
    return active.code_sandbox.timeout_seconds


async def run_sandbox_execution(
    context: ToolContext,
    manager: SandboxSessionManager,
    *,
    tool_name: str,
    settings: AppSettings,
    runner: Callable[[SandboxInstance, int], Awaitable[SandboxExecResult]],
    extra_input_ids: Sequence[str] = (),
) -> str:
    del tool_name
    async with context.sessions() as db:
        run = await context.require_active(
            db,
            enabled=lambda current: current.id == context.run_id
            and BuiltinCapability.CODE_EXECUTION.value in (current.agent_builtin_capabilities or ()),
        )

    timeout_seconds = effective_tool_timeout(
        run.tool_timeout_seconds,
        timeout_cap=_code_sandbox_timeout_cap,
        settings=settings,
    )
    try:
        handle = await manager.acquire_for_run(
            context.sessions,
            run,
            settings,
            extra_input_ids=extra_input_ids,
        )
    except ValueError as exc:
        raise ModelRetry(str(exc)) from None

    before_files = {item.path: (item.byte_size, item.mtime_ns) for item in await handle.instance.list_files()}
    try:
        async with asyncio.timeout(timeout_seconds + 5):
            execution = await runner(handle.instance, timeout_seconds)
    except ValueError as exc:
        raise ModelRetry(str(exc)) from None
    after_files = {item.path: (item.byte_size, item.mtime_ns) for item in await handle.instance.list_files()}
    workspace_changed_files = sorted(
        rel_path
        for rel_path, sig in after_files.items()
        if before_files.get(rel_path) != sig
    )

    async with context.sessions() as db:
        await context.require_active(
            db,
            enabled=lambda current: current.id == context.run_id
            and BuiltinCapability.CODE_EXECUTION.value in (current.agent_builtin_capabilities or ()),
        )

    payload: dict[str, object] = {
        "exit_code": execution.exit_code,
        "stdout": execution.stdout,
        "stderr": execution.stderr,
        "stdout_truncated": execution.stdout_truncated,
        "stderr_truncated": execution.stderr_truncated,
        "duration_ms": execution.duration_ms,
        "workspace_changed_files": workspace_changed_files[:20],
        "mounted_inputs": handle.mounted_inputs[:8],
    }
    if len(handle.mounted_inputs) > 8:
        payload["mounted_inputs_total"] = len(handle.mounted_inputs)
    return json.dumps(payload, ensure_ascii=False)


class _ExecutePythonArgs(BaseModel):
    code: str = Field(description="待在会话沙箱中执行的完整 Python 代码（如需跨调用保留中间结果，请写入 /workspace 文件）")
    input_artifact_ids: list[str] | None = Field(
        default=None,
        max_length=10,
        description="可选；额外只读挂载至 /input/ 的历史已固化文件或跨成员交付 artifact_id 列表（最多 10 个，来自 list_session_files）",
    )


class _ExecuteBashArgs(BaseModel):
    command: str = Field(description="待执行的非交互式 Bash 命令字符串（最大 16 KiB）")
    cwd: str = Field(default="/workspace", description="命令执行工作目录，必须位于 /workspace 内，默认 /workspace")
    input_artifact_ids: list[str] | None = Field(
        default=None,
        max_length=10,
        description="可选；额外只读挂载至 /input/ 的历史已固化文件或跨成员交付 artifact_id 列表（最多 10 个，来自 list_session_files）",
    )


def code_execution_tool(context: ToolContext) -> Tool[Any]:
    manager = context.require_sandbox_manager()

    async def execute_python(ctx: ToolContext, args: dict[str, Any]) -> str:
        code: str = args["code"]
        input_artifact_ids: list[str] | None = args["input_artifact_ids"]
        active_settings = getattr(ctx, "settings", None) or AppSettings()
        active_manager = ctx.sandbox_manager if ctx.sandbox_manager is not None else manager
        try:
            extra_ids = normalize_extra_input_ids(input_artifact_ids)
        except ValueError as exc:
            raise ModelRetry(str(exc)) from None
        return await run_sandbox_execution(
            ctx,
            active_manager,
            tool_name="execute_python",
            settings=active_settings,
            runner=lambda instance, timeout_seconds: instance.exec_python(code, timeout_seconds=timeout_seconds),
            extra_input_ids=extra_ids,
        )

    return make_native_tool(
        name="execute_python",
        description=(
            "在当前会话专属的无外网沙箱中执行 Python 代码（工作目录 /workspace）。\n"
            "环境与能力：每次调用启动干净的独立 Python 进程（不依赖易脏的内存会话状态），所有数据与中间产物通过持久化 /workspace 文件跨调用共享；"
            "内置预装 pandas、numpy、matplotlib、openpyxl、python-docx、python-pptx、reportlab、"
            "pymupdf (fitz)、pdfplumber、Pillow 及中文字体（soe_fonts），"
            "适合数据分析、数值计算、图表绘制、复杂 PDF 解析/表格抽取（pdfplumber）/"
            "页面渲染为 PNG（pymupdf，保存至 /workspace 后可配合 read_workspace_file 查看扫描页）"
            "与生成 DOCX/XLSX/PPTX/PDF/图片等二进制文件。\n"
            "目录与交付契约：沙箱无外网连接，切勿在代码内执行 pip install 或请求外部 URL（外部资料须先经联网或 MCP 工具获取并写入 /workspace）；"
            "外部上传附件、外部大工具结果快照及按需挂载的历史已固化文件位于独立只读目录 /input/<文件名>（绝不包含本轮工作区自身生成的文件）；"
            "已激活 Skill 的参考资料、模板与脚本位于独立只读目录 /skills/<技能名>/；"
            "所有代码生成的草稿、图表与最终文档均保存到 /workspace，确认无误后通过唯一交付入口 publish_workspace_file 发布为用户下载卡片。"
        ),
        handler=execute_python,
        args_model=_ExecutePythonArgs,
        base_context=context,
    )


def _normalize_bash_cwd(cwd: str) -> str:
    cleaned = (cwd or "/workspace").strip()
    if not cleaned or cleaned in {".", "/workspace", "/workspace/"}:
        return "/workspace"
    if cleaned.startswith("/workspace/"):
        rel = validate_sandbox_relpath(cleaned[len("/workspace/") :])
        return f"/workspace/{rel}"
    if not cleaned.startswith("/"):
        rel = validate_sandbox_relpath(cleaned)
        return f"/workspace/{rel}"
    raise ValueError("cwd 必须位于 /workspace 目录内")


def bash_execution_tool(context: ToolContext) -> Tool[Any]:
    manager = context.require_sandbox_manager()

    async def execute_bash(ctx: ToolContext, args: dict[str, Any]) -> str:
        command: str = args["command"]
        cwd: str = args["cwd"]
        input_artifact_ids: list[str] | None = args["input_artifact_ids"]
        active_settings = getattr(ctx, "settings", None) or AppSettings()
        active_manager = ctx.sandbox_manager if ctx.sandbox_manager is not None else manager
        if not isinstance(command, str) or not command.strip():
            raise ModelRetry("待执行的 Bash 命令不能为空")
        if len(command.encode("utf-8")) > MAX_COMMAND_BYTES:
            raise ModelRetry("Bash 命令不能超过 16 KiB")
        try:
            extra_ids = normalize_extra_input_ids(input_artifact_ids)
        except ValueError as exc:
            raise ModelRetry(str(exc)) from None
        try:
            clean_cwd = _normalize_bash_cwd(cwd)
        except ValueError as exc:
            raise ModelRetry(str(exc)) from None
        return await run_sandbox_execution(
            ctx,
            active_manager,
            tool_name="execute_bash",
            settings=active_settings,
            runner=lambda instance, timeout_seconds: instance.exec_bash(command, cwd=clean_cwd, timeout_seconds=timeout_seconds),
            extra_input_ids=extra_ids,
        )

    return make_native_tool(
        name="execute_bash",
        description=(
            "在当前会话沙箱中执行非交互式 Bash 命令（默认工作目录 /workspace，无外网访问）。\n"
            "环境特性：每次调用启动独立子 Shell，/workspace 中的文件改动持久保留，但单次命令内的 cd 与导出环境变量不跨调用保留；"
            "外部上传附件与按需挂载的历史文件位于独立只读目录 /input/<文件名>，"
            "已激活 Skill 静态资产与脚本位于独立只读目录 /skills/<技能名>/；"
            "沙箱无外网连接，curl、wget、pip install、apt、npm install 等联网命令将失败。\n"
            "工具选择与交付规范：检索、读取与局部编辑 /workspace 文本文件时优先使用专用结构化工具"
            "（glob_workspace_files、grep_workspace_files、read_workspace_file、write_workspace_file、edit_workspace_file），"
            "避免使用 find、grep、cat、head、sed、awk 或重定向拼接文件；"
            "数据分析、绘图及生成 Office/PDF 二进制文件优先使用 execute_python；"
            "本工具生成在 /workspace 下的最终文件请通过唯一入口 publish_workspace_file 发布交付。"
        ),
        handler=execute_bash,
        args_model=_ExecuteBashArgs,
        base_context=context,
    )


class CodeExecutionToolSource:
    catalog_entries: tuple[ToolCatalogEntry, ...] = (
        _EXECUTE_PYTHON_ENTRY,
        _EXECUTE_BASH_ENTRY,
    )

    async def specs(self, _db: AsyncSession, run: AgentRun, *, context: ToolSourceContext) -> Sequence[ToolSpec]:
        if not supports_tools(context.model):
            return ()
        if not context.settings.code_sandbox.enabled:
            return ()
        if BuiltinCapability.CODE_EXECUTION.value not in (run.agent_builtin_capabilities or ()):
            return ()
        return (
            ToolSpec(
                name=_EXECUTE_PYTHON_ENTRY.model_name,
                factory=code_execution_tool,
                enabled=lambda current: current.model_id is not None
                and BuiltinCapability.CODE_EXECUTION.value in (current.agent_builtin_capabilities or ()),
                requires_approval=False,
                effect=ToolEffect.READ,
                recovery=RecoveryPolicy.IDEMPOTENT,
                staged=True,
                display_name=_EXECUTE_PYTHON_ENTRY.display_name,
                prompt_group=_EXECUTE_PYTHON_ENTRY.prompt_group,
                timeout_cap=_code_sandbox_timeout_cap,
                uses_execution_slot=True,
            ),
            ToolSpec(
                name=_EXECUTE_BASH_ENTRY.model_name,
                factory=bash_execution_tool,
                enabled=lambda current: current.model_id is not None
                and BuiltinCapability.CODE_EXECUTION.value in (current.agent_builtin_capabilities or ()),
                requires_approval=False,
                effect=ToolEffect.READ,
                recovery=RecoveryPolicy.IDEMPOTENT,
                staged=True,
                display_name=_EXECUTE_BASH_ENTRY.display_name,
                prompt_group=_EXECUTE_BASH_ENTRY.prompt_group,
                timeout_cap=_code_sandbox_timeout_cap,
                uses_execution_slot=True,
            ),
        )
