import asyncio
from collections.abc import Sequence
import json
from typing import Any

from pydantic import BaseModel, Field
from pydantic_ai.capabilities import AbstractCapability
from pydantic_ai.exceptions import ModelRetry
from pydantic_ai.tools import Tool
from pydantic_ai_harness import Shell
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.enums.tool import BuiltinCapability, RecoveryPolicy, SandboxBackendMode, ToolActionDomain, ToolEffect
from app.core.settings import AppSettings
from app.models.run import AgentRun
from app.services.artifacts.access import normalize_extra_input_ids
from app.services.sandbox.contract import SandboxConfigurationError, SandboxExecutionError
from app.services.tools.authorization import ToolDefinition
from app.services.tools.builtin.workspace import is_readonly_workspace_run
from app.services.tools.execution import effective_tool_timeout
from app.services.tools.registry import (
    ToolCatalogEntry,
    ToolContext,
    ToolSourceContext,
    ToolSpec,
    build_tool_spec,
    make_native_tool,
    supports_tools,
)

_EXECUTE_PYTHON_ENTRY = ToolCatalogEntry(
    model_name="execute_python",
    display_name="Python 代码执行",
    description="在独立会话沙箱中运行 Python 数据分析、绘图与文档生成",
    tier="capability",
    capability_key="code_execution",
    prompt_group="sandbox",
)
_RUN_COMMAND_ENTRY = ToolCatalogEntry(
    model_name="run_command",
    display_name="沙箱 Shell 命令",
    description="在独立会话沙箱 /workspace 中执行受控非交互式 Shell 命令",
    tier="capability",
    capability_key="code_execution",
    prompt_group="sandbox",
)
_START_COMMAND_ENTRY = ToolCatalogEntry(
    model_name="start_command",
    display_name="后台启动沙箱命令",
    description="在独立会话沙箱 /workspace 中后台启动长耗时命令并返回 command_id，避免同步阻塞超时",
    tier="capability",
    capability_key="code_execution",
    prompt_group="sandbox_background",
)
_CHECK_COMMAND_ENTRY = ToolCatalogEntry(
    model_name="check_command",
    display_name="查询后台沙箱命令",
    description="按 command_id 查询后台沙箱命令运行状态、退出码与最新输出",
    tier="capability",
    capability_key="code_execution",
    prompt_group="sandbox_background",
)
_STOP_COMMAND_ENTRY = ToolCatalogEntry(
    model_name="stop_command",
    display_name="停止后台沙箱命令",
    description="按 command_id 终止后台沙箱命令并回收其临时日志",
    tier="capability",
    capability_key="code_execution",
    prompt_group="sandbox_background",
)
_SHELL_TOOL_ENTRIES = (
    _RUN_COMMAND_ENTRY,
    _START_COMMAND_ENTRY,
    _CHECK_COMMAND_ENTRY,
    _STOP_COMMAND_ENTRY,
)
# 仅作首词误操作护栏（非安全边界）；真实隔离由容器/bwrap 命名空间、非特权用户与只读挂载保障。
_SHELL_DENIED_COMMANDS = ("mkfs", "dd", "format", "shutdown", "reboot", "halt", "poweroff", "init")


def _code_sandbox_timeout_cap(active: AppSettings) -> int:
    return active.code_sandbox.timeout_seconds


def _code_execution_enabled(run: AgentRun, settings: AppSettings) -> bool:
    return settings.code_sandbox.enabled and BuiltinCapability.CODE_EXECUTION.value in (run.agent_builtin_capabilities or ())


def _supports_background_commands(context: ToolSourceContext) -> bool:
    if context.sandbox_manager is not None:
        backend = getattr(context.sandbox_manager, "backend", None)
        if backend is not None:
            explicit = getattr(backend, "supports_background_commands", None)
            if explicit is not None:
                return bool(explicit)
            return getattr(backend, "backend_name", "") != SandboxBackendMode.BWRAP.value
    mode = (context.settings.code_sandbox.backend or SandboxBackendMode.AUTO).strip().lower()
    if mode == SandboxBackendMode.BWRAP.value:
        return False
    if mode == SandboxBackendMode.AUTO.value and not context.settings.code_sandbox.service_url.strip():
        return False
    return True


class _ExecutePythonArgs(BaseModel):
    code: str = Field(description="待在会话沙箱中执行的完整 Python 代码（如需跨调用保留中间结果，请写入 /workspace 文件）")
    input_artifact_ids: list[str] | None = Field(
        default=None,
        max_length=10,
        description="可选；额外只读挂载至 /input/ 的历史已固化文件或跨成员交付 artifact_id 列表（最多 10 个）",
    )


def code_execution_tool(context: ToolContext, *, readonly: bool = False) -> Tool[Any]:
    manager = context.require_sandbox_manager()

    async def execute_python(ctx: ToolContext, args: dict[str, Any]) -> str:
        code: str = args["code"]
        input_artifact_ids: list[str] | None = args["input_artifact_ids"]
        active_settings = ctx.settings
        active_manager = ctx.sandbox_manager if ctx.sandbox_manager is not None else manager
        try:
            extra_ids = normalize_extra_input_ids(input_artifact_ids)
        except ValueError as exc:
            raise ModelRetry(str(exc)) from None

        async with ctx.sessions() as db:
            if ctx.runtime.active_run_verified:
                run = await db.get(AgentRun, ctx.run_id)
                if run is None:
                    raise PermissionError("运行已失效")
            else:
                run = await ctx.require_active(
                    db,
                    enabled=lambda current: current.id == ctx.run_id and BuiltinCapability.CODE_EXECUTION.value in (current.agent_builtin_capabilities or ()),
                )
        timeout_seconds = effective_tool_timeout(
            run.tool_timeout_seconds,
            timeout_cap=_code_sandbox_timeout_cap,
            settings=active_settings,
        )
        try:
            handle = await active_manager.acquire_for_run(
                ctx.sessions,
                run,
                active_settings,
                extra_input_ids=extra_ids,
            )
        except (SandboxExecutionError, SandboxConfigurationError):
            raise
        except ValueError as exc:
            raise ModelRetry(str(exc)) from None

        is_readonly = is_readonly_workspace_run(run)
        before_files = (
            {}
            if is_readonly
            else {item.path: (item.byte_size, item.mtime_ns) for item in await handle.instance.list_files()}
        )
        try:
            async with asyncio.timeout(timeout_seconds + 5):
                execution = await handle.instance.exec_python(code, timeout_seconds=timeout_seconds)
        except (SandboxExecutionError, SandboxConfigurationError):
            raise
        except ValueError as exc:
            raise ModelRetry(str(exc)) from None
        if is_readonly:
            workspace_changed_files: list[str] = []
        else:
            after_files = {item.path: (item.byte_size, item.mtime_ns) for item in await handle.instance.list_files()}
            workspace_changed_files = sorted(rel_path for rel_path, sig in after_files.items() if before_files.get(rel_path) != sig)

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

    network_desc = (
        "无外网沙箱"
        if context.settings.code_sandbox.enable_network_deny_policy
        else "沙箱（遵循部署宿主机网络与 DNS 策略）"
    )
    workspace_tail = (
        "当前运行处于工作区只读模式：/workspace 为只读挂载（禁止写入、修改或删除），临时计算中间文件可写入 /tmp。"
        if readonly
        else "最终需要交付给用户下载的文件请写入 /workspace/output/（本轮结束后自动发布为用户可下载交付物）。"
    )
    return make_native_tool(
        name=_EXECUTE_PYTHON_ENTRY.model_name,
        description=(
            f"在当前会话专属的{network_desc}中执行 Python 代码（工作目录 /workspace）。\n"
            "预装 pandas、numpy、matplotlib、openpyxl、python-docx、python-pptx、reportlab、pymupdf、pdfplumber、Pillow、httpx、requests、pyyaml 及中文字体，"
            "并内置 curl、jq、7z、pandoc、libreoffice、ffmpeg 等常用命令行与文档转换工具，适合数据分析、图表绘制、复杂 PDF 解析与二进制文档生成；"
            "外部附件位于只读 /input/<文件名>，已挂载技能位于只读 /skills/<技能名>/，"
            f"{workspace_tail}"
        ),
        handler=execute_python,
        args_model=_ExecutePythonArgs,
        base_context=context,
    )


class CodeExecutionToolSource:
    """会话沙箱代码执行工具源：原生 pydantic_ai_harness.Shell（按后端能力裁剪后台命令）+ Y-Point 专用 execute_python。"""

    catalog_entries: tuple[ToolCatalogEntry, ...] = (
        _EXECUTE_PYTHON_ENTRY,
        *_SHELL_TOOL_ENTRIES,
    )

    async def capabilities(self, _db: AsyncSession, run: AgentRun, *, context: ToolSourceContext) -> Sequence[AbstractCapability[Any]]:
        if not supports_tools(context.model) or not _code_execution_enabled(run, context.settings) or is_readonly_workspace_run(run):
            return ()
        timeout = float(
            effective_tool_timeout(
                run.tool_timeout_seconds,
                timeout_cap=_code_sandbox_timeout_cap,
                settings=context.settings,
            )
        )
        shell_entries = _SHELL_TOOL_ENTRIES if _supports_background_commands(context) else (_RUN_COMMAND_ENTRY,)
        return (
            Shell(
                tools=tuple(entry.model_name for entry in shell_entries),
                default_timeout=timeout,
                max_output_chars=256_000,
                denied_commands=_SHELL_DENIED_COMMANDS,
            ),
        )

    async def specs(self, _db: AsyncSession, run: AgentRun, *, context: ToolSourceContext) -> Sequence[ToolSpec]:
        if not supports_tools(context.model) or not _code_execution_enabled(run, context.settings):
            return ()
        readonly = is_readonly_workspace_run(run)
        py_effect = (
            ToolEffect.READ
            if (readonly and context.settings.code_sandbox.enable_network_deny_policy)
            else ToolEffect.WRITE
        )
        specs: list[ToolSpec] = [
            build_tool_spec(
                ToolDefinition(
                    name=_EXECUTE_PYTHON_ENTRY.model_name,
                    effect=py_effect,
                    recovery=RecoveryPolicy.IDEMPOTENT,
                    display_name=_EXECUTE_PYTHON_ENTRY.display_name,
                    prompt_group=_EXECUTE_PYTHON_ENTRY.prompt_group,
                    timeout_cap=_code_sandbox_timeout_cap,
                    uses_execution_slot=True,
                    action_domain=ToolActionDomain.EPHEMERAL_SANDBOX,
                ),
                factory=(lambda ctx: code_execution_tool(ctx, readonly=True)) if readonly else code_execution_tool,
                enabled=lambda current: current.model_id is not None and BuiltinCapability.CODE_EXECUTION.value in (current.agent_builtin_capabilities or ()),
                run=run,
                facts=context.policy_facts,
                resource_type="sandbox",
                resource_id=run.id,
            ),
        ]
        if not readonly:
            shell_entries = _SHELL_TOOL_ENTRIES if _supports_background_commands(context) else (_RUN_COMMAND_ENTRY,)
            for entry in shell_entries:
                is_check = entry.model_name == "check_command"
                specs.append(
                    build_tool_spec(
                        ToolDefinition(
                            name=entry.model_name,
                            effect=ToolEffect.READ if is_check else ToolEffect.WRITE,
                            recovery=RecoveryPolicy.SAFE if is_check else RecoveryPolicy.IDEMPOTENT,
                            display_name=entry.display_name,
                            prompt_group=entry.prompt_group,
                            timeout_cap=_code_sandbox_timeout_cap,
                            uses_execution_slot=True,
                            action_domain=ToolActionDomain.EPHEMERAL_SANDBOX,
                        ),
                        factory=None,
                        enabled=lambda current: (
                            current.model_id is not None and BuiltinCapability.CODE_EXECUTION.value in (current.agent_builtin_capabilities or ())
                        ),
                        run=run,
                        facts=context.policy_facts,
                        resource_type="sandbox",
                        resource_id=run.id,
                        require_active_on_resolve=False,
                    ),
                )
        return tuple(specs)
