import asyncio
from collections.abc import Sequence
from contextlib import suppress
from dataclasses import replace
import json
from typing import Any

from pydantic import BaseModel, Field
from pydantic_ai.capabilities import AbstractCapability
from pydantic_ai.exceptions import ModelRetry
from pydantic_ai.tools import Tool
from pydantic_ai_harness import Shell
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.enums.tool import BuiltinCapability, RecoveryPolicy, ToolActionDomain, ToolEffect
from app.core.settings import AppSettings
from app.core.tenant import TenantScopeMode, get_tenant_scope, tenant_scope
from app.models.run import AgentRun
from app.services.artifacts.access import normalize_extra_input_ids
from app.services.auth.authorization import resolve_run_policy_facts
from app.services.auth.delegation import ToolDefinition, ToolPolicyFacts
from app.services.sandbox.compute import ComputeExecRequest, SandboxConfigurationError, SandboxExecutionError
from app.services.sandbox.lifecycle import assert_compute_network_deny_satisfied
from app.services.sandbox.mounts import narrow_code_sandbox_settings
from app.services.tools.bindings import (
    ToolCatalogEntry,
    ToolContext,
    ToolSourceContext,
    ToolSpec,
    active_tool_context,
    build_tool_spec,
    make_native_tool,
    supports_tools,
)
from app.services.tools.builtin.workspace import (
    is_readonly_workspace_run,
    reconcile_pending_isolated_workspace_commits,
    resolve_effective_sandbox_constraints,
    resolve_tool_mount_plan,
)
from app.services.tools.definitions import effective_tool_timeout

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


class _ExecutePythonArgs(BaseModel):
    code: str = Field(description="待在会话沙箱中执行的完整 Python 代码（如需跨调用保留中间结果，请写入 /workspace 文件）")
    input_artifact_ids: list[str] | None = Field(
        default=None,
        max_length=10,
        description="可选；额外只读挂载至 /input/ 的历史已固化文件或跨成员交付 artifact_id 列表（最多 10 个）",
    )


def code_execution_tool(
    context: ToolContext,
    *,
    readonly: bool = False,
    network_deny: bool | None = None,
) -> Tool[Any]:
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

        bound_ctx = active_tool_context()
        auth_inv = ctx.runtime.authorized_invocation
        if auth_inv is None and bound_ctx is not None:
            auth_inv = bound_ctx.runtime.authorized_invocation

        policy_facts: ToolPolicyFacts | None = None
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
            if auth_inv is None:
                if get_tenant_scope().mode == TenantScopeMode.UNSET:
                    with tenant_scope(int(run.tenant_id)):
                        policy_facts = await resolve_run_policy_facts(db, run, settings=active_settings, skip_agent_access=True)
                else:
                    policy_facts = await resolve_run_policy_facts(db, run, settings=active_settings, skip_agent_access=True)

        constraints = resolve_effective_sandbox_constraints(
            settings=active_settings,
            run=run,
            authorized_invocation=auth_inv,
            policy_facts=policy_facts,
        )
        effective_cs = narrow_code_sandbox_settings(active_settings.code_sandbox, constraints)
        effective_settings = replace(active_settings, code_sandbox=effective_cs)
        timeout_seconds = effective_tool_timeout(
            run.tool_timeout_seconds,
            timeout_cap=_code_sandbox_timeout_cap,
            settings=effective_settings,
        )
        if constraints.timeout_seconds is not None and constraints.timeout_seconds > 0:
            timeout_seconds = min(timeout_seconds, int(constraints.timeout_seconds))

        if run.space_id is None:
            with suppress(Exception):
                await reconcile_pending_isolated_workspace_commits(
                    ctx.sessions,
                    parent_run=run,
                    manager=active_manager,
                    settings=active_settings,
                    include_pending=True,
                )

        try:
            handle = await active_manager.acquire_for_run(
                ctx.sessions,
                run,
                effective_settings,
                extra_input_ids=extra_ids,
                delegation_workspace_mode=constraints.workspace_mode,
            )
        except (SandboxExecutionError, SandboxConfigurationError):
            raise
        except ValueError as exc:
            raise ModelRetry(str(exc)) from None

        if effective_cs.enable_network_deny_policy:
            await assert_compute_network_deny_satisfied(handle.compute)

        is_readonly = is_readonly_workspace_run(run, delegation_workspace_mode=constraints.workspace_mode)
        before_files = (
            {}
            if is_readonly
            else {item.path: (item.byte_size, item.mtime_ns) for item in await handle.storage.list_entries("workspace")}
        )
        try:
            async with asyncio.timeout(timeout_seconds + 5):
                execution = await handle.compute.execute(
                    ComputeExecRequest(
                        language="python",
                        source=code,
                        cwd="/workspace",
                        timeout_seconds=timeout_seconds,
                    )
                )
        except (SandboxExecutionError, SandboxConfigurationError):
            raise
        except ValueError as exc:
            raise ModelRetry(str(exc)) from None
        if is_readonly:
            workspace_changed_files: list[str] = []
        else:
            after_files = {item.path: (item.byte_size, item.mtime_ns) for item in await handle.storage.list_entries("workspace")}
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

    effective_network_deny = (
        bool(network_deny)
        if network_deny is not None
        else bool(context.settings.code_sandbox.enable_network_deny_policy)
    )
    network_desc = (
        "无外网沙箱"
        if effective_network_deny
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
        if not supports_tools(context.model) or not _code_execution_enabled(run, context.settings):
            return ()
        plan = resolve_tool_mount_plan(run, context=context)
        if not plan.allow_shell_tools:
            return ()
        timeout = float(plan.limits.timeout_seconds)
        shell_entries = _SHELL_TOOL_ENTRIES if plan.allow_background_commands else (_RUN_COMMAND_ENTRY,)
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
        plan = resolve_tool_mount_plan(run, context=context)
        readonly = plan.workspace_mount.read_only
        py_effect = (
            ToolEffect.READ
            if (readonly and plan.network_deny)
            else ToolEffect.WRITE
        )
        specs: list[ToolSpec] = [
            build_tool_spec(
                ToolDefinition(
                    name=_EXECUTE_PYTHON_ENTRY.model_name,
                    effect=py_effect,
                    recovery=RecoveryPolicy.SAFE if py_effect == ToolEffect.READ else RecoveryPolicy.MANUAL,
                    display_name=_EXECUTE_PYTHON_ENTRY.display_name,
                    prompt_group=_EXECUTE_PYTHON_ENTRY.prompt_group,
                    timeout_cap=_code_sandbox_timeout_cap,
                    uses_execution_slot=True,
                    action_domain=ToolActionDomain.EPHEMERAL_SANDBOX,
                ),
                factory=lambda ctx, _ro=readonly, _nd=plan.network_deny: code_execution_tool(
                    ctx,
                    readonly=_ro,
                    network_deny=_nd,
                ),
                enabled=lambda current: current.model_id is not None and BuiltinCapability.CODE_EXECUTION.value in (current.agent_builtin_capabilities or ()),
                run=run,
                facts=context.policy_facts,
                resource_type="sandbox",
                resource_id=run.id,
            ),
        ]
        if plan.allow_shell_tools:
            shell_entries = _SHELL_TOOL_ENTRIES if plan.allow_background_commands else (_RUN_COMMAND_ENTRY,)
            for entry in shell_entries:
                is_check = entry.model_name == "check_command"
                specs.append(
                    build_tool_spec(
                        ToolDefinition(
                            name=entry.model_name,
                            effect=ToolEffect.READ if is_check else ToolEffect.WRITE,
                            recovery=RecoveryPolicy.SAFE if is_check else RecoveryPolicy.MANUAL,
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
