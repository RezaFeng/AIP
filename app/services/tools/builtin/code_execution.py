from __future__ import annotations
import asyncio
from collections.abc import Sequence
from contextlib import nullcontext
from dataclasses import dataclass, replace
import json
import time
from typing import Any
from pydantic import BaseModel, Field
from pydantic_ai.capabilities import AbstractCapability
from pydantic_ai.exceptions import ModelRetry
from pydantic_ai.tools import RunContext, Tool
from pydantic_ai.toolsets import AbstractToolset
from pydantic_ai_harness import Shell
from pydantic_ai_harness.shell._jobs import settle_job
from pydantic_ai_harness.shell._limits import format_exit_code
from pydantic_ai_harness.shell._policy import recoverable
from pydantic_ai_harness.shell._toolset import ShellToolset
from sqlalchemy.ext.asyncio import AsyncSession
import app.core.enums.tool as _et
from app.core.settings import AppSettings
from app.core.tenant import TenantScopeMode, get_tenant_scope, tenant_scope
from app.models.run import AgentRun
from app.services.artifacts.access import normalize_extra_input_ids
from app.services.auth.authorization import resolve_run_policy_facts
from app.services.auth.delegation import ToolDefinition, ToolPolicyFacts
from app.services.sandbox.compute import ComputeExecRequest
from app.services.sandbox.lifecycle import assert_compute_network_deny_satisfied
from app.services.sandbox.mounts import narrow_code_sandbox_settings
import app.services.tools.bindings as _tb
import app.services.tools.builtin.workspace as _bw
from app.services.tools.definitions import effective_tool_timeout

_ALL_ENTRIES = tuple(
    _tb.ToolCatalogEntry(n, dn, ds, "capability", capability_key="code_execution", prompt_group=g)
    for n, dn, ds, g in (
        ("execute_python", "Python 代码执行", "在独立会话沙箱中运行 Python 数据分析、绘图与文档生成", "sandbox"),
        ("run_command", "沙箱 Shell 命令", "在独立会话沙箱 /workspace 中执行受控非交互式 Shell 命令", "sandbox"),
        ("start_command", "后台启动沙箱命令", "在独立会话沙箱 /workspace 中后台启动长耗时命令并返回 command_id", "sandbox_background"),
        ("check_command", "查询后台沙箱命令", "查询后台命令状态与输出（支持 wait_seconds 阻塞等待，默认 20s，上限 60s）", "sandbox_background"),
        ("stop_command", "停止后台沙箱命令", "按 command_id 终止后台沙箱命令并回收其临时日志", "sandbox_background"),
    )
)
_EXECUTE_PYTHON_ENTRY, _SHELL_TOOL_ENTRIES = _ALL_ENTRIES[0], _ALL_ENTRIES[1:]
_SHELL_DENIED_COMMANDS = ("mkfs", "dd", "format", "shutdown", "reboot", "halt", "poweroff", "init")
_code_sandbox_timeout_cap = lambda active: active.code_sandbox.timeout_seconds  # noqa: E731


def _enabled(run: AgentRun, settings: AppSettings) -> bool:
    return settings.code_sandbox.enabled and _et.BuiltinCapability.CODE_EXECUTION.value in (run.agent_builtin_capabilities or ())


class _ExecutePythonArgs(BaseModel):
    code: str = Field(description="待在会话沙箱中执行的完整 Python 代码（中间结果请写入 /workspace 文件）")
    input_artifact_ids: list[str] | None = Field(default=None, max_length=10, description="额外只读挂载至 /input/ 的 artifact_id 列表（最多 10 个）")


def code_execution_tool(context: _tb.ToolContext, *, readonly: bool = False, network_deny: bool | None = None) -> Tool[Any]:
    mgr = context.require_sandbox_manager()

    async def execute_python(ctx: _tb.ToolContext, args: dict[str, Any]) -> str:
        st, active_mgr = ctx.settings, (ctx.sandbox_manager or mgr)
        try:
            extra_ids = normalize_extra_input_ids(args["input_artifact_ids"])
        except ValueError as exc:
            raise ModelRetry(str(exc)) from None
        bound = _tb.active_tool_context()
        auth_inv = ctx.runtime.authorized_invocation or (bound.runtime.authorized_invocation if bound else None)
        facts: ToolPolicyFacts | None = None
        async with ctx.sessions() as db:
            if ctx.runtime.active_run_verified:
                if (run := await db.get(AgentRun, ctx.run_id)) is None:
                    raise PermissionError("运行已失效")
            else:
                run = await ctx.require_active(
                    db, enabled=lambda c: c.id == ctx.run_id and _et.BuiltinCapability.CODE_EXECUTION.value in (c.agent_builtin_capabilities or ())
                )
            if auth_inv is None:
                with tenant_scope(int(run.tenant_id)) if get_tenant_scope().mode == TenantScopeMode.UNSET else nullcontext():
                    facts = await resolve_run_policy_facts(db, run, settings=st, skip_agent_access=True)
        c = _bw.resolve_effective_sandbox_constraints(settings=st, run=run, authorized_invocation=auth_inv, policy_facts=facts)
        eff_st = replace(st, code_sandbox=(eff_cs := narrow_code_sandbox_settings(st.code_sandbox, c)))
        to = effective_tool_timeout(run.tool_timeout_seconds, timeout_cap=_code_sandbox_timeout_cap, settings=eff_st)
        to = min(to, int(c.timeout_seconds)) if (c.timeout_seconds is not None and c.timeout_seconds > 0) else to
        try:
            handle = await active_mgr.acquire_for_run(ctx.sessions, run, eff_st, extra_input_ids=extra_ids, delegation_workspace_mode=c.workspace_mode)
            if eff_cs.enable_network_deny_policy:
                await assert_compute_network_deny_satisfied(handle.compute)
            is_ro = _bw.is_readonly_workspace_run(run, delegation_workspace_mode=c.workspace_mode)
            before = {} if is_ro else {it.path: (it.byte_size, it.mtime_ns) for it in await handle.storage.list_entries("workspace")}
            async with asyncio.timeout(to + 5):
                ex = await handle.compute.execute(ComputeExecRequest("python", args["code"], cwd="/workspace", timeout_seconds=to))
        except ValueError as exc:
            raise ModelRetry(str(exc)) from None
        changed = sorted(
            it.path for it in (() if is_ro else await handle.storage.list_entries("workspace")) if before.get(it.path) != (it.byte_size, it.mtime_ns)
        )
        return json.dumps(
            {
                "exit_code": ex.exit_code,
                "stdout": ex.stdout,
                "stderr": ex.stderr,
                "stdout_truncated": ex.stdout_truncated,
                "stderr_truncated": ex.stderr_truncated,
                "duration_ms": ex.duration_ms,
                "workspace_changed_files": changed[:20],
                "mounted_inputs": handle.mounted_inputs[:8],
                **({"mounted_inputs_total": len(handle.mounted_inputs)} if len(handle.mounted_inputs) > 8 else {}),
            },
            ensure_ascii=False,
        )

    nd = bool(network_deny) if network_deny is not None else bool(context.settings.code_sandbox.enable_network_deny_policy)
    tail = (
        "当前运行处于工作区只读模式：/workspace 为只读挂载，临时中间文件可写入 /tmp。"
        if readonly
        else "最终需要交付给用户下载的文件请写入 /workspace/output/（本轮结束后自动发布）。"
    )
    return _tb.make_native_tool(
        name=_EXECUTE_PYTHON_ENTRY.model_name,
        handler=execute_python,
        args_model=_ExecutePythonArgs,
        base_context=context,
        description=(
            f"在当前会话专属的{'无外网沙箱' if nd else '沙箱（遵循宿主机网络策略）'}中执行 Python 代码（工作目录 /workspace）。\n"
            f"预装常用数据分析与文档库，外部附件位于只读 /input/，技能位于只读 /skills/，{tail}"
        ),
    )


_MAX_CHECK_WAIT_SECONDS = 60.0
_CHECK_POLL_INTERVAL_SECONDS = 0.5


def _format_bg_output(stdout: str, stderr: str) -> str:
    sections: list[str] = []
    if stdout:
        sections.append(f"[stdout]\n{stdout}")
    if stderr:
        sections.append(f"[stderr]\n{stderr}")
    return "\n".join(sections) if sections else "(no output yet)"


class _WaitingShellToolset(ShellToolset[Any]):
    """支持短阻塞等待的后台命令查询工具集，避免零等待忙轮询与盲目长 sleep。"""

    async def for_run(self, ctx: RunContext[Any]) -> AbstractToolset[Any]:
        if not self._persist_cwd:
            return self
        return _WaitingShellToolset(
            allowed_commands=self._allowed_commands,
            denied_commands=self._denied_commands,
            denied_operators=self._denied_operators,
            default_timeout=self._default_timeout,
            max_output_chars=self._max_output_chars,
            max_file_bytes=self._max_file_bytes,
            max_log_bytes=self._max_log_bytes,
            persist_cwd=self._persist_cwd,
            allow_interactive=self._allow_interactive,
            env=self._env,
            denied_env_patterns=self._denied_env_patterns,
            secret_env=self._secret_env,
            tools=self._tools,
            id=self.id,
        )

    @recoverable
    async def check_command(self, ctx: RunContext[Any], command_id: str, wait_seconds: float = 20.0) -> str:
        """Check the status and recent output of a background command, optionally waiting briefly for completion.

        Args:
            ctx: The current agent run context.
            command_id: The ID returned by start_command.
            wait_seconds: Max seconds to wait for completion before returning running status (0-60, default 20).

        Returns:
            Status and recent output of the background command.
        """
        job = await self._job(ctx, command_id)
        if job is None:
            return f"[Error: unknown command ID {command_id!r}]"
        max_wait = max(0.0, min(float(wait_seconds), _MAX_CHECK_WAIT_SECONDS))
        if self._default_timeout > 4.0:
            max_wait = min(max_wait, float(self._default_timeout) - 2.0)
        deadline = time.monotonic() + max_wait
        while True:
            running, exit_code = await job.status()
            if not running:
                settle_job(ctx, command_id)
                break
            if (remaining := deadline - time.monotonic()) <= 0:
                break
            await asyncio.sleep(min(_CHECK_POLL_INTERVAL_SECONDS, remaining))
        stdout, stderr = await self._read_bg_output(job)
        parts = [_format_bg_output(stdout, stderr), f"[status: {'running' if running else 'finished'}]"]
        if exit_code is not None:
            parts.append(format_exit_code(exit_code, self._max_file_bytes))
        return "\n".join(parts)


@dataclass
class _WaitingShell(Shell[Any]):
    def _make_toolset(self) -> ShellToolset[Any]:
        return _WaitingShellToolset(
            allowed_commands=self.allowed_commands,
            denied_commands=self.denied_commands,
            denied_operators=self.denied_operators,
            default_timeout=self.default_timeout,
            max_output_chars=self.max_output_chars,
            max_file_bytes=self.max_file_bytes,
            max_log_bytes=self.max_log_bytes,
            persist_cwd=self.persist_cwd,
            allow_interactive=self.allow_interactive,
            env=self.env,
            denied_env_patterns=self.denied_env_patterns,
            secret_env=self.secret_env,
            tools=self.tools,
            id=self.id,
        )


class CodeExecutionToolSource:
    catalog_entries = _ALL_ENTRIES

    async def capabilities(self, _db: AsyncSession, run: AgentRun, *, context: _tb.ToolSourceContext) -> Sequence[AbstractCapability[Any]]:
        if not (_tb.supports_tools(context.model) and _enabled(run, context.settings)):
            return ()
        if not (plan := _bw.resolve_tool_mount_plan(run, context=context)).allow_shell_tools:
            return ()
        entries = _SHELL_TOOL_ENTRIES if plan.allow_background_commands else _SHELL_TOOL_ENTRIES[:1]
        return (
            _WaitingShell(
                tools=tuple(e.model_name for e in entries),
                default_timeout=float(plan.limits.timeout_seconds),
                max_output_chars=256_000,
                denied_commands=_SHELL_DENIED_COMMANDS,
            ),
        )

    async def specs(self, _db: AsyncSession, run: AgentRun, *, context: _tb.ToolSourceContext) -> Sequence[_tb.ToolSpec]:
        if not (_tb.supports_tools(context.model) and _enabled(run, context.settings)):
            return ()
        plan = _bw.resolve_tool_mount_plan(run, context=context)
        ro, nd = plan.workspace_mount.read_only, plan.network_deny

        def _spec(e: _tb.ToolCatalogEntry, eff: _et.ToolEffect, factory: Any = None, req: bool = False) -> _tb.ToolSpec:
            defn = ToolDefinition(
                name=e.model_name,
                effect=eff,
                recovery=_et.RecoveryPolicy.SAFE if eff == _et.ToolEffect.READ else _et.RecoveryPolicy.MANUAL,
                display_name=e.display_name,
                prompt_group=e.prompt_group,
                timeout_cap=_code_sandbox_timeout_cap,
                uses_execution_slot=True,
                action_domain=_et.ToolActionDomain.EPHEMERAL_SANDBOX,
            )
            return _tb.build_tool_spec(
                defn,
                factory=factory,
                run=run,
                facts=context.policy_facts,
                resource_type="sandbox",
                resource_id=run.id,
                enabled=lambda c: c.model_id is not None and _et.BuiltinCapability.CODE_EXECUTION.value in (c.agent_builtin_capabilities or ()),
                require_active_on_resolve=req,
            )

        py_f = lambda ctx, _r=ro, _n=nd: code_execution_tool(ctx, readonly=_r, network_deny=_n)  # noqa: E731
        sh = (_SHELL_TOOL_ENTRIES if plan.allow_background_commands else _SHELL_TOOL_ENTRIES[:1]) if plan.allow_shell_tools else ()
        return (
            _spec(_EXECUTE_PYTHON_ENTRY, _et.ToolEffect.READ if (ro and nd) else _et.ToolEffect.WRITE, py_f, True),
            *(_spec(e, _et.ToolEffect.READ if e.model_name == "check_command" else _et.ToolEffect.WRITE) for e in sh),
        )
