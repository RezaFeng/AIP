import asyncio
from collections.abc import AsyncGenerator, Sequence
from contextlib import asynccontextmanager
from dataclasses import dataclass, replace
import json
from pathlib import Path, PurePosixPath
import tempfile
from typing import Any, Literal
from uuid import uuid4

from loguru import logger
from pydantic import BaseModel, Field
from pydantic_ai.capabilities import AbstractCapability
from pydantic_ai.exceptions import ModelRetry
from pydantic_ai.tools import RunContext, Tool
from pydantic_ai.toolsets import ToolsetTool
from pydantic_ai.workspaces import FileEntry, ReadOnlyWorkspace, Workspace, WorkspaceReadOnlyError
from pydantic_ai_harness import FileSystem
from pydantic_ai_harness.file_system._toolset import FileSystemToolset
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from app.core.enums.agent import AgentWorkspaceMode
from app.core.enums.artifact import ArtifactVisibility
from app.core.enums.model import ModelCapability
from app.core.enums.tool import (
    BuiltinCapability,
    CapabilityOperation,
    CapabilityResource,
    RecoveryPolicy,
    ToolActionDomain,
    ToolEffect,
)
from app.core.settings import AppSettings
from app.core.tenant import TenantScopeMode, get_tenant_scope, tenant_scope
from app.models.run import AgentRun
from app.services.artifacts.codecs import (
    ArtifactQuotaExceededError,
    ArtifactValidationError,
    generated_max_bytes,
    is_generated_filename_allowed,
)
from app.services.artifacts.store import (
    hash_local_file,
    list_published_deliverable_digests,
    list_run_ready_deliverables_by_source,
    stage_generated_artifact_from_path,
)
from app.services.auth.authorization import resolve_run_policy_facts
from app.services.auth.delegation import (
    ArtifactPublishLimits as ArtifactPublishLimits,
    Capability,
    ToolDefinition,
    ToolPolicyFacts,
    artifact_capability,
    resolve_artifact_publish_limits,
)
from app.services.providers.availability import effective_capabilities
from app.core.execution import AttemptRef
from app.services.tools.definitions import AuthorizedInvocation
from app.services.sandbox.lifecycle import (
    SandboxScope,
    SandboxSessionManager,
    resolve_sandbox_scope,
    resolve_sandbox_scope_chain_from_db,
)
from app.services.sandbox.mounts import (
    MAX_WORKSPACE_IMAGE_BYTES,
    IsolatedWorkspaceCommitResult,
    MountPlan,
    SandboxExecutionConstraints,
    SandboxExecutionError,
    narrow_code_sandbox_settings,
    normalize_workspace_relpath,
    resolve_effective_workspace_mode,
    resolve_mount_plan,
)
from app.services.sandbox.workspace import (
    SandboxWorkspaceBackend,
    SandboxWorkspaceCapability,
    commit_isolated_run_deliverables_to_parent,
    mark_isolated_workspace_merge_pending_retry as mark_isolated_workspace_merge_pending_retry,
    read_isolated_workspace_merge_state as read_isolated_workspace_merge_state,
    reconcile_pending_isolated_workspace_commits as reconcile_pending_isolated_workspace_commits,
    resolve_run_skill_path_authority,
    wrap_run_workspace,
)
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

READONLY_INPUT_ERROR = "/input 为只读外部输入目录，请将生成或修改后的文件写入 /workspace"
READONLY_SKILLS_ERROR = "/skills 为只读技能包目录，请将生成或修改后的文件写入 /workspace"
WORKSPACE_OUTPUT_DIR = "/workspace/output"
MAX_AUTO_PUBLISH_DELIVERABLES = 20

_WORKSPACE_ALLOWED_PATTERNS = ("workspace", "workspace/**", "input", "input/**", "skills", "skills/**")
_WORKSPACE_READONLY_PATTERNS = ("input", "input/**", "skills", "skills/**", "**/.pydantic-ai-harness/**")


def is_readonly_workspace_run(run: AgentRun, *, delegation_workspace_mode: str | None = None) -> bool:
    """判断运行是否处于工作区只读模式（与 MountPlan 及工具授权共用同一求值规则）。"""
    return (
        resolve_effective_workspace_mode(
            getattr(run, "workspace_mode", None),
            delegation_workspace_mode=delegation_workspace_mode,
        )
        == AgentWorkspaceMode.READONLY.value
    )


def _narrow_sandbox_constraints_from_capability(
    cap: Capability,
    *,
    timeout_seconds: int,
    network_enabled: bool,
    max_cpu_cores: float,
    max_memory_mb: int,
    workspace_mode: str | None,
) -> tuple[int, bool, float, int, str | None]:
    cmap = cap.constraint_map()
    if cap.resource in (CapabilityResource.WORKSPACE, CapabilityResource.SANDBOX):
        raw_ws = cmap.get("workspace_mode")
        if isinstance(raw_ws, str) and raw_ws.strip():
            workspace_mode = (
                raw_ws.strip()
                if workspace_mode is None
                else resolve_effective_workspace_mode(workspace_mode, delegation_workspace_mode=raw_ws.strip())
            )
    if cap.resource != CapabilityResource.SANDBOX:
        return timeout_seconds, network_enabled, max_cpu_cores, max_memory_mb, workspace_mode
    for timeout_key in ("max_timeout_seconds", "timeout_seconds"):
        raw_timeout = cmap.get(timeout_key)
        if isinstance(raw_timeout, int) and not isinstance(raw_timeout, bool) and raw_timeout > 0:
            timeout_seconds = min(timeout_seconds, raw_timeout)
    for net_key in ("network_enabled", "allow_network"):
        raw_net = cmap.get(net_key)
        if isinstance(raw_net, bool):
            network_enabled = network_enabled and raw_net
    raw_cpu = cmap.get("max_cpu_cores")
    if isinstance(raw_cpu, (int, float)) and not isinstance(raw_cpu, bool) and float(raw_cpu) > 0:
        max_cpu_cores = min(max_cpu_cores, float(raw_cpu))
    raw_mem = cmap.get("max_memory_mb")
    if isinstance(raw_mem, int) and not isinstance(raw_mem, bool) and raw_mem > 0:
        max_memory_mb = min(max_memory_mb, raw_mem)
    return timeout_seconds, network_enabled, max_cpu_cores, max_memory_mb, workspace_mode


def resolve_effective_sandbox_constraints(
    *,
    settings: AppSettings,
    run: AgentRun | None = None,
    authorized_invocation: AuthorizedInvocation | None = None,
    policy_facts: ToolPolicyFacts | None = None,
) -> SandboxExecutionConstraints:
    """单源解析沙箱执行约束（配置上限 ∩ 运行超时 ∩ 租户/主体/委托能力层 ∩ AuthorizedInvocation）。"""
    timeout_seconds = max(1, int(settings.code_sandbox.timeout_seconds))
    if run is not None:
        run_timeout = getattr(run, "tool_timeout_seconds", None)
        if isinstance(run_timeout, int) and not isinstance(run_timeout, bool) and run_timeout > 0:
            timeout_seconds = min(timeout_seconds, run_timeout)
    network_enabled = not bool(settings.code_sandbox.enable_network_deny_policy)
    max_cpu_cores = float(settings.code_sandbox.platform_max_cpus)
    max_memory_mb = int(settings.code_sandbox.platform_max_memory_mib)
    workspace_mode: str | None = policy_facts.delegation_workspace_mode if policy_facts is not None else None

    if policy_facts is not None:
        for layer in (
            policy_facts.platform_capabilities,
            policy_facts.tenant_capabilities,
            policy_facts.principal_capabilities,
            policy_facts.delegation_capability_constraints,
        ):
            for cap in layer:
                timeout_seconds, network_enabled, max_cpu_cores, max_memory_mb, workspace_mode = (
                    _narrow_sandbox_constraints_from_capability(
                        cap,
                        timeout_seconds=timeout_seconds,
                        network_enabled=network_enabled,
                        max_cpu_cores=max_cpu_cores,
                        max_memory_mb=max_memory_mb,
                        workspace_mode=workspace_mode,
                    )
                )
        if (
            policy_facts.sandbox_max_cpu_cores is not None
            and float(policy_facts.sandbox_max_cpu_cores) > 0
        ):
            max_cpu_cores = min(max_cpu_cores, float(policy_facts.sandbox_max_cpu_cores))
        if (
            policy_facts.sandbox_max_memory_mb is not None
            and int(policy_facts.sandbox_max_memory_mb) > 0
        ):
            max_memory_mb = min(max_memory_mb, int(policy_facts.sandbox_max_memory_mb))

    if authorized_invocation is not None:
        timeout_seconds, network_enabled, max_cpu_cores, max_memory_mb, workspace_mode = (
            _narrow_sandbox_constraints_from_capability(
                authorized_invocation.capability,
                timeout_seconds=timeout_seconds,
                network_enabled=network_enabled,
                max_cpu_cores=max_cpu_cores,
                max_memory_mb=max_memory_mb,
                workspace_mode=workspace_mode,
            )
        )
        budget_timeout = getattr(authorized_invocation.execution_budget, "timeout_seconds", None)
        if isinstance(budget_timeout, int) and not isinstance(budget_timeout, bool) and budget_timeout > 0:
            timeout_seconds = min(timeout_seconds, budget_timeout)

    return SandboxExecutionConstraints(
        timeout_seconds=timeout_seconds,
        network_enabled=network_enabled,
        max_cpu_cores=max_cpu_cores,
        max_memory_mb=max_memory_mb,
        workspace_mode=workspace_mode,
    )


def resolve_tool_mount_plan(
    run: AgentRun,
    *,
    context: ToolSourceContext,
    scope: SandboxScope | None = None,
) -> MountPlan:
    """从 ToolSourceContext 构造唯一 MountPlan，保证工作区工具授权、代码执行工具授权与底层挂载一致。"""
    constraints = resolve_effective_sandbox_constraints(
        settings=context.settings,
        run=run,
        policy_facts=context.policy_facts,
    )
    delegation_ws = constraints.workspace_mode
    narrowed_cs = narrow_code_sandbox_settings(context.settings.code_sandbox, constraints)
    narrowed_settings = replace(context.settings, code_sandbox=narrowed_cs)
    if context.sandbox_manager is not None:
        return context.sandbox_manager.resolve_run_mount_plan(
            run,
            narrowed_settings,
            delegation_workspace_mode=delegation_ws,
            scope=scope,
        )
    resolved_scope = scope if scope is not None else resolve_sandbox_scope(run, delegation_workspace_mode=delegation_ws)
    return resolve_mount_plan(
        tenant_id=resolved_scope.tenant_id,
        scope_key=resolved_scope.scope_key,
        workspace_mode=getattr(run, "workspace_mode", None),
        delegation_workspace_mode=delegation_ws,
        settings=narrowed_cs,
        workspace_source_scope_key=resolved_scope.readonly_source_scope_key,
        run_timeout_seconds=constraints.timeout_seconds,
        persistent=resolved_scope.persistent,
        has_parent_fork=resolved_scope.parent_scope_key is not None,
    )


def has_ephemeral_workspace_acquired(capabilities: Sequence[AbstractCapability[Any]]) -> bool:
    """检查当前运行是否已实际获取了非持久化可写临时沙箱（临时沙箱会在 close_run 时销毁，不宜排空重排）。"""
    for cap in capabilities:
        if isinstance(cap, SandboxWorkspaceCapability) and cap.is_writable and cap.was_acquired and not cap.is_persistent:
            return True
    return False


async def has_workspace_file_access(db: AsyncSession, run: AgentRun, *, context: ToolSourceContext) -> bool:
    del db
    if not supports_tools(context.model):
        return False
    has_scope = run.session_id is not None or run.space_id is not None
    has_code_exec = context.settings.code_sandbox.enabled and BuiltinCapability.CODE_EXECUTION.value in (run.agent_builtin_capabilities or ())
    return has_scope or has_code_exec


def _fs_entry(model_name: str, display_name: str, description: str) -> ToolCatalogEntry:
    return ToolCatalogEntry(
        model_name=model_name,
        display_name=display_name,
        description=description,
        tier="system",
        prompt_group="sandbox",
    )


_NATIVE_FS_READ_ENTRIES: tuple[ToolCatalogEntry, ...] = (
    _fs_entry("read_file", "读取工作区文件", "按行号范围读取 /workspace、只读 /input 或 /skills 文件，视觉模型下可直接查看图片"),
    _fs_entry("list_directory", "列出工作区目录", "列出 /workspace、只读 /input 或 /skills 目录条目"),
    _fs_entry("grep", "检索工作区内容", "使用正则或字面量检索 /workspace、只读 /input 或 /skills 文本内容（支持上下文行与 glob/类型过滤）"),
    _fs_entry("list_files", "列出工作区文件", "按通配符列出 /workspace、只读 /input 或 /skills 文件清单"),
    _fs_entry("file_info", "查看文件元信息", "查看 /workspace、/input 或 /skills 文件路径与体积信息"),
)
_NATIVE_FS_WRITE_ENTRIES: tuple[ToolCatalogEntry, ...] = (
    _fs_entry(
        "write_file",
        "写入工作区文件",
        (
            "在会话沙箱 /workspace 中创建或覆写 UTF-8 文本文件"
            "（缺失父目录自动创建；拒绝写入 /input 与 /skills；放入 /workspace/output/ 的最终交付物将在本轮结束后自动发布）"
        ),
    ),
    _fs_entry("edit_file", "编辑工作区文件", "对会话沙箱 /workspace 文本文件执行精确片段替换"),
    _fs_entry("create_directory", "创建工作区目录", "在会话沙箱 /workspace 内创建目录"),
)
_NATIVE_FS_TOOL_NAMES: tuple[str, ...] = tuple(
    entry.model_name for entry in (*_NATIVE_FS_READ_ENTRIES, *_NATIVE_FS_WRITE_ENTRIES)
)
_DELETE_WORKSPACE_ENTRY = ToolCatalogEntry(
    model_name="delete_workspace_file",
    display_name="删除工作区文件",
    description="删除会话沙箱 /workspace 中的指定文件（拒绝操作只读 /input 与 /skills）",
    tier="system",
    prompt_group="sandbox",
)
_MOVE_WORKSPACE_ENTRY = ToolCatalogEntry(
    model_name="move_workspace_file",
    display_name="移动工作区文件",
    description="在会话沙箱 /workspace 内移动或重命名指定文件（拒绝操作只读 /input 与 /skills）",
    tier="system",
    prompt_group="sandbox",
)
_PRESENT_FILES_ENTRY = ToolCatalogEntry(
    model_name="present_files",
    display_name="发布交付文件",
    description="将 /workspace 中指定的一个或多个最终成果文件立即发布为用户可下载的交付物（拒绝操作只读 /input 与 /skills）",
    tier="system",
    prompt_group="sandbox",
)


def _resolve_writable_relpath(raw_path: str) -> str:
    stripped = raw_path.strip() if isinstance(raw_path, str) else ""
    if stripped == "/input" or stripped.startswith("/input/"):
        raise ModelRetry(READONLY_INPUT_ERROR)
    if stripped == "/skills" or stripped.startswith("/skills/"):
        raise ModelRetry(READONLY_SKILLS_ERROR)
    try:
        return normalize_workspace_relpath(raw_path)
    except ValueError as exc:
        raise ModelRetry(str(exc)) from None


async def _acquire_run_workspace_context(
    context: ToolContext,
    manager: SandboxSessionManager,
) -> tuple[AgentRun, Workspace, SandboxWorkspaceCapability]:
    async with context.sessions() as db:
        run = await context.require_active(db, enabled=lambda current: current.id == context.run_id)
        scope_chain = await resolve_sandbox_scope_chain_from_db(db, run)
    backend = SandboxWorkspaceBackend(
        manager=manager,
        sessions=context.sessions,
        run=run,
        settings=context.settings,
        scope=scope_chain[-1],
        ancestor_scopes=scope_chain[:-1],
    )
    workspace = wrap_run_workspace(backend, readonly=is_readonly_workspace_run(run))
    return run, workspace, SandboxWorkspaceCapability(workspace, backend=backend)


async def _acquire_run_workspace(
    context: ToolContext,
    manager: SandboxSessionManager,
) -> Workspace:
    _, workspace, _ = await _acquire_run_workspace_context(context, manager)
    return workspace


class UnrecoverableWorkspaceDeliverableError(RuntimeError):
    """工作区交付物在收尾或故障转移后不可恢复（如持久化目录读取异常或临时工作区丢失），必须失败关闭而非静默漏发。"""


def _resolve_publishable_workspace(
    workspace_or_caps: Workspace | SandboxWorkspaceCapability | Sequence[AbstractCapability[Any]] | None,
    *,
    allow_persistent_reattach: bool = False,
) -> tuple[Workspace | None, SandboxWorkspaceCapability | None]:
    if workspace_or_caps is None:
        return None, None
    if isinstance(workspace_or_caps, SandboxWorkspaceCapability):
        if not workspace_or_caps.is_writable:
            return None, None
        if not workspace_or_caps.was_acquired and not (allow_persistent_reattach and workspace_or_caps.is_persistent):
            return None, None
        return workspace_or_caps.workspace, workspace_or_caps
    if isinstance(workspace_or_caps, Workspace):
        return (None, None) if isinstance(workspace_or_caps, ReadOnlyWorkspace) else (workspace_or_caps, None)
    for cap in workspace_or_caps:
        if isinstance(cap, SandboxWorkspaceCapability):
            if not cap.is_writable:
                return None, None
            if not cap.was_acquired and not (allow_persistent_reattach and cap.is_persistent):
                return None, None
            return cap.workspace, cap
    return None, None


@asynccontextmanager
async def _open_publishable_file(
    workspace: Workspace,
    capability: SandboxWorkspaceCapability | None,
    path: str,
    *,
    max_bytes: int,
) -> AsyncGenerator[Path, None]:
    if capability is not None:
        async with capability.open_readable_file(path, max_bytes=max_bytes) as readable_path:
            yield readable_path
        return
    data = await workspace.read_bytes(path)
    if not data:
        raise ArtifactValidationError("文件为空")
    if len(data) > max_bytes:
        max_mib = max(1, max_bytes // (1024 * 1024))
        raise ValueError(f"超过单交付物大小上限（{max_mib} MiB）")

    def _write_tmp() -> Path:
        with tempfile.NamedTemporaryFile(
            mode="wb",
            prefix=f"yp-pub-{uuid4().hex}-",
            suffix=".tmp",
            delete=False,
        ) as stream:
            stream.write(data)
            return Path(stream.name)

    tmp_path = await asyncio.to_thread(_write_tmp)
    try:
        yield tmp_path
    finally:
        await asyncio.to_thread(tmp_path.unlink, True)


def _unique_delivery_filename(rel_under_output: str, used: set[str]) -> str:
    pure = PurePosixPath(rel_under_output)
    base_name = pure.name
    if base_name not in used and len(base_name) <= 120:
        used.add(base_name)
        return base_name
    stem = pure.stem
    suffix = pure.suffix
    flattened = "-".join(pure.parts)
    if len(flattened) <= 120 and flattened not in used:
        used.add(flattened)
        return flattened
    max_stem = max(1, 120 - len(suffix) - 6)
    trimmed_stem = stem[:max_stem]
    index = 2
    while True:
        candidate = f"{trimmed_stem}-{index}{suffix}"
        if candidate not in used:
            used.add(candidate)
            return candidate
        index += 1


async def _collect_output_files(
    workspace: Workspace,
    directory: str,
    found: list[FileEntry],
    *,
    fail_on_error: bool = False,
) -> None:
    try:
        entries = await workspace.list_dir(directory)
    except (FileNotFoundError, NotADirectoryError):
        return
    except (PermissionError, OSError, SandboxExecutionError) as exc:
        if fail_on_error:
            raise UnrecoverableWorkspaceDeliverableError(f"无法扫描工作区交付目录 {directory}: {type(exc).__name__}") from exc
        return
    for entry in entries:
        if len(found) >= MAX_AUTO_PUBLISH_DELIVERABLES:
            return
        if not entry.name or entry.name.startswith("."):
            continue
        if entry.is_dir:
            await _collect_output_files(workspace, entry.path, found, fail_on_error=fail_on_error)
        else:
            found.append(entry)


def _format_size_limit(max_bytes: int) -> str:
    if max_bytes >= 1024 * 1024 and max_bytes % (1024 * 1024) == 0:
        return f"{max_bytes // (1024 * 1024)} MiB"
    return f"{max_bytes} B"


async def resolve_effective_artifact_publish_limits(
    sessions: async_sessionmaker[AsyncSession],
    run: AgentRun,
    *,
    settings: AppSettings | None = None,
    authorized_invocation: AuthorizedInvocation | None = None,
    policy_facts: ToolPolicyFacts | None = None,
) -> ArtifactPublishLimits:
    """单源解析当前运行的交付物发布配额上限（原授权上限 ∩ 实时租户/主体/委托策略，绝不因放宽突破原授权上限）。"""
    active = settings if settings is not None else AppSettings()
    original_limits = resolve_artifact_publish_limits(
        default_max_single_bytes=generated_max_bytes(active.artifact),
        default_max_total_bytes=active.artifact.owner_max_bytes,
        default_max_file_count=active.artifact.owner_max_files,
        policy_facts=policy_facts,
        authorized_capability=authorized_invocation.capability if authorized_invocation is not None else None,
    )

    live_facts: ToolPolicyFacts | None = None
    if run.tenant_id is not None:
        async def _load_live_facts() -> ToolPolicyFacts:
            async with sessions() as db:
                fresh_run = await db.scalar(
                    select(AgentRun)
                    .where(AgentRun.id == run.id)
                    .execution_options(populate_existing=True)
                )
                return await resolve_run_policy_facts(
                    db,
                    fresh_run if fresh_run is not None else run,
                    settings=active,
                    skip_agent_access=True,
                )

        if get_tenant_scope().mode == TenantScopeMode.UNSET:
            with tenant_scope(int(run.tenant_id)):
                live_facts = await _load_live_facts()
        else:
            live_facts = await _load_live_facts()

    if live_facts is not None and not live_facts.principal_active:
        raise ArtifactQuotaExceededError(
            live_facts.principal_denial_message or "所属租户或执行主体授权已失效，拒绝发布交付物"
        )

    return resolve_artifact_publish_limits(
        default_max_single_bytes=generated_max_bytes(active.artifact),
        default_max_total_bytes=active.artifact.owner_max_bytes,
        default_max_file_count=active.artifact.owner_max_files,
        policy_facts=live_facts,
        explicit_limits=original_limits,
    )


def _check_artifact_publish_quota(
    limits: ArtifactPublishLimits,
    *,
    file_bytes: int | None,
    cumulative_bytes: int,
    cumulative_count: int,
) -> str | None:
    """校验单个候选交付物是否违反已解析的发布配额（单文件 / 总额 / 数量）。"""
    if file_bytes is not None and int(file_bytes) > limits.max_single_bytes:
        return f"超过单交付物大小上限（{_format_size_limit(limits.max_single_bytes)}）"
    if limits.max_total_bytes is not None and file_bytes is not None and cumulative_bytes + int(file_bytes) > limits.max_total_bytes:
        return f"超过交付物总大小能力配额上限（{_format_size_limit(limits.max_total_bytes)}）"
    if limits.max_file_count is not None and cumulative_count + 1 > limits.max_file_count:
        return f"超过交付物数量能力配额上限（{limits.max_file_count}）"
    return None


def _effective_single_file_cap(
    limits: ArtifactPublishLimits,
    *,
    cumulative_bytes: int,
    already_published_in_run: bool,
) -> int:
    """结合单文件上限与剩余总字节配额计算流式读取上限，防止未知大小文件绕过总额上限。"""
    cap = limits.max_single_bytes
    if not already_published_in_run and limits.max_total_bytes is not None:
        cap = min(cap, max(0, limits.max_total_bytes - cumulative_bytes))
    return cap


async def _publish_single_workspace_file(
    sessions: async_sessionmaker[AsyncSession],
    run: AgentRun,
    lease_token: str,
    workspace: Workspace,
    capability: SandboxWorkspaceCapability | None,
    *,
    workspace_path: str,
    source_path: str,
    delivery_name: str,
    known_size: int | None,
    active: AppSettings,
    publish_ready: bool = True,
    replace_pending: bool = False,
    action_id: str | None = None,
    checkpoint_id: str | None = None,
    prior_source_paths: set[str] | None = None,
    prior_digests: set[tuple[str, str]] | None = None,
    same_run_ready_map: dict[tuple[str, str], dict[str, Any]] | None = None,
    reuse_same_source_on_drift: bool = True,
    publish_limits: ArtifactPublishLimits | None = None,
    cumulative_bytes: int = 0,
    cumulative_count: int = 0,
    max_file_bytes_override: int | None = None,
) -> tuple[dict[str, Any] | None, bool, str | None]:
    """将工作区内的单个文件校验、读取并暂存/发布为交付物。

    返回 `(item, reused_existing, sha256)`：
    - `item is None` 表示命中跨轮去重跳过；
    - `reused_existing=True` 表示幂等复用本轮既有 READY 交付物（不新增数据库行，+0 字节/+0 文件数）；
    - `reused_existing=False` 表示实际写入了新交付物行，且写入前严格通过 `publish_limits` 配额校验。
    """
    filename = PurePosixPath(workspace_path).name
    suffix = Path(filename).suffix.lower()
    if not is_generated_filename_allowed(filename):
        raise ArtifactValidationError(f"不支持发布的文件格式（{suffix or '无扩展名'}）")
    max_bytes = generated_max_bytes(active.artifact)
    if publish_limits is not None:
        max_bytes = min(max_bytes, max(0, int(publish_limits.max_single_bytes)))
    if max_file_bytes_override is not None:
        max_bytes = min(max_bytes, max(0, int(max_file_bytes_override)))
    if known_size is not None:
        if known_size <= 0:
            raise ArtifactValidationError("文件为空")
        if known_size > max_bytes:
            raise ArtifactValidationError(f"超过单交付物大小上限（{_format_size_limit(max_bytes)}）")

    same_run_ready_by_source: dict[str, dict[str, Any]] = {}
    if same_run_ready_map:
        for (sp, _sha), item_meta in same_run_ready_map.items():
            # 按创建时间升序遍历，保留同一 source_path 的最新显式 READY 交付物
            same_run_ready_by_source[sp] = item_meta

    async with _open_publishable_file(workspace, capability, workspace_path, max_bytes=max_bytes) as readable_path:
        precomputed_stat: tuple[int, str] | None = None
        need_hash_check = bool(
            (prior_source_paths and prior_digests and source_path in prior_source_paths)
            or (source_path in same_run_ready_by_source)
        )
        if need_hash_check:
            precomputed_stat = await asyncio.to_thread(hash_local_file, readable_path)
            if same_run_ready_map and (source_path, precomputed_stat[1]) in same_run_ready_map:
                return dict(same_run_ready_map[(source_path, precomputed_stat[1])]), True, precomputed_stat[1]
            if reuse_same_source_on_drift and source_path in same_run_ready_by_source:
                # 本轮已通过 present_files 显式发布过同路径 READY 交付物，且后续可变磁盘内容发生漂移：
                # 终态自动扫描幂等复用最新显式发布的正式交付物，严禁再暂存一份未批准的覆写副本。
                return dict(same_run_ready_by_source[source_path]), True, None
            if prior_digests and (source_path, precomputed_stat[1]) in prior_digests:
                return None, False, precomputed_stat[1]
        if publish_limits is not None:
            actual_size = (
                precomputed_stat[0]
                if precomputed_stat is not None
                else int(await asyncio.to_thread(lambda: readable_path.stat().st_size))
            )
            quota_err = _check_artifact_publish_quota(
                publish_limits,
                file_bytes=actual_size,
                cumulative_bytes=cumulative_bytes,
                cumulative_count=cumulative_count,
            )
            if quota_err is not None:
                raise ArtifactValidationError(quota_err)
        artifact = await stage_generated_artifact_from_path(
            sessions,
            run.id,
            run.owner_id,
            lease_token,
            delivery_name,
            readable_path,
            publish_ready=publish_ready,
            replace_pending=replace_pending,
            visibility=ArtifactVisibility.DELIVERABLE,
            source_path=source_path,
            action_id=action_id,
            checkpoint_id=checkpoint_id,
            expected_lease_epoch=int(getattr(run, "lease_epoch", 0) or 0),
            precomputed_stat=precomputed_stat,
            max_single_bytes=publish_limits.max_single_bytes if publish_limits is not None else None,
            max_total_bytes=publish_limits.max_total_bytes if publish_limits is not None else None,
            max_file_count=publish_limits.max_file_count if publish_limits is not None else None,
            settings=active.artifact,
            redis_enabled=active.run.redis_enabled,
        )
    return (
        {
            "artifact_id": artifact.id,
            "filename": artifact.filename,
            "media_type": artifact.media_type,
            "byte_size": int(artifact.byte_size or 0),
            "visibility": artifact.visibility or ArtifactVisibility.DELIVERABLE.value,
            "source_path": artifact.source_path,
        },
        False,
        artifact.sha256,
    )


def _extract_workspace_capability(
    workspace_or_caps: Workspace | SandboxWorkspaceCapability | Sequence[AbstractCapability[Any]] | None,
) -> SandboxWorkspaceCapability | None:
    if isinstance(workspace_or_caps, SandboxWorkspaceCapability):
        return workspace_or_caps
    if isinstance(workspace_or_caps, Sequence):
        for cap in workspace_or_caps:
            if isinstance(cap, SandboxWorkspaceCapability):
                return cap
    return None


async def commit_completed_isolated_workspace_outputs(
    sessions: async_sessionmaker[AsyncSession],
    run_id: str,
    *,
    expected_checkpoint_id: str | None = None,
    declared_output_paths: Sequence[str] = (),
    workspace_or_caps: Workspace | SandboxWorkspaceCapability | Sequence[AbstractCapability[Any]] | None = None,
    attempt: AttemptRef | None = None,
    settings: AppSettings | None = None,
    conflict_policy: Literal["save_conflict_copy", "reject"] = "save_conflict_copy",
    expected_lease_epoch: int | None = None,
) -> IsolatedWorkspaceCommitResult | None:
    """隔离子工作区唯一受控终态输出合并入口：仅在 Run 已原子落盘 COMPLETED 且检查点与执行代次匹配时，
    从已提交的不可变 READY 交付物对象存储流式核验 SHA-256 并合入直接父工作区（绝不重读可变子工作区磁盘）。
    """
    cap = _extract_workspace_capability(workspace_or_caps)
    manager = cap.manager if cap is not None else None
    return await commit_isolated_run_deliverables_to_parent(
        sessions,
        run_id,
        manager=manager,
        expected_checkpoint_id=expected_checkpoint_id,
        declared_output_paths=declared_output_paths,
        attempt=attempt,
        settings=settings,
        conflict_policy=conflict_policy,
        expected_lease_epoch=expected_lease_epoch,
    )


def _find_unacquired_ephemeral_capability(
    workspace_or_caps: Workspace | SandboxWorkspaceCapability | Sequence[AbstractCapability[Any]] | None,
) -> SandboxWorkspaceCapability | None:
    if isinstance(workspace_or_caps, SandboxWorkspaceCapability):
        return workspace_or_caps if (workspace_or_caps.is_writable and not workspace_or_caps.was_acquired and not workspace_or_caps.is_persistent) else None
    if isinstance(workspace_or_caps, Sequence):
        for cap in workspace_or_caps:
            if isinstance(cap, SandboxWorkspaceCapability) and cap.is_writable and not cap.was_acquired and not cap.is_persistent:
                return cap
    return None


async def publish_workspace_output_deliverables(
    sessions: async_sessionmaker[AsyncSession],
    run: AgentRun,
    lease_token: str,
    workspace_or_caps: Workspace | SandboxWorkspaceCapability | Sequence[AbstractCapability[Any]] | None,
    *,
    settings: AppSettings | None = None,
    skipped_out: list[dict[str, Any]] | None = None,
    publish_ready: bool = True,
    replace_pending: bool = False,
    checkpoint_id: str | None = None,
    fail_on_unrecoverable: bool = False,
    expected_output_written: bool = False,
    policy_facts: ToolPolicyFacts | None = None,
) -> list[dict[str, Any]]:
    """扫描 /workspace/output/ 并将有效最终交付物暂存（PENDING）或发布（READY）；故障转移后对持久化工作区自动重挂，对已丢失临时工作区失败关闭。"""
    if is_readonly_workspace_run(run) or not lease_token:
        return []
    allow_reattach = bool(fail_on_unrecoverable and (int(run.tool_call_count or 0) > 0 or expected_output_written))
    workspace, capability = _resolve_publishable_workspace(workspace_or_caps, allow_persistent_reattach=allow_reattach)
    if workspace is None:
        if fail_on_unrecoverable and expected_output_written and _find_unacquired_ephemeral_capability(workspace_or_caps) is not None:
            raise UnrecoverableWorkspaceDeliverableError("临时工作区在故障转移中已丢失，无法恢复 /workspace/output/ 交付物")
        return []

    isolated_workspace = run.parent_run_id is not None and run.workspace_mode == AgentWorkspaceMode.ISOLATED.value
    # 严禁在 publish_ready=False（暂存阶段）向父工作区提交任何文件；父工作区合并仅允许在终态 COMPLETED 提交后执行。
    files: list[FileEntry] = []
    await _collect_output_files(workspace, WORKSPACE_OUTPUT_DIR, files, fail_on_error=fail_on_unrecoverable)
    if not files:
        return []

    def _record_skipped(entry_obj: FileEntry, size_val: int | None, reason: str, *, classification: str = "skippable") -> None:
        if skipped_out is not None:
            skipped_out.append(
                {
                    "path": entry_obj.path,
                    "filename": entry_obj.name,
                    "byte_size": int(size_val or 0),
                    "reason": reason,
                    "classification": classification,
                }
            )

    # 1) 可选跨轮历史去重查询：仅优化重复输出跳过，查询临时故障允许软降级为空集（绝不影响当前配额强校验）
    prior_digests: set[tuple[str, str]] = set()
    try:
        async with sessions() as db:
            prior_digests = await list_published_deliverable_digests(
                db,
                owner_id=run.owner_id,
                session_id=run.session_id,
                space_id=run.space_id,
                thread_id=run.thread_id,
                exclude_run_id=run.id,
                isolated_workspace=isolated_workspace,
            )
    except Exception as exc:
        logger.opt(exception=exc).warning("查询历史交付物摘要失败，降级为跳过跨轮去重 run_id={} err={}", run.id, type(exc).__name__)
    prior_source_paths = {sp for sp, _ in prior_digests}

    # 2) 强制当前运行已用额度与租户/能力强制策略查询：Fail-Closed，无法确认时立即停止新增发布，绝不按空用量或放大权限继续
    active = settings if settings is not None else AppSettings()
    try:
        async with sessions() as db:
            same_run_ready_map = await list_run_ready_deliverables_by_source(
                db,
                run_id=run.id,
                owner_id=run.owner_id,
            )
        publish_limits = await resolve_effective_artifact_publish_limits(
            sessions,
            run,
            settings=active,
            policy_facts=policy_facts,
        )
    except Exception as exc:
        logger.opt(exception=exc).error(
            "查询当前已用交付配额或租户强制策略失败，失败关闭停止新增自动发布 run_id={} err={}",
            run.id,
            type(exc).__name__,
        )
        for entry in files:
            if entry.path.startswith(f"{WORKSPACE_OUTPUT_DIR}/"):
                _record_skipped(entry, entry.size, "无法确认当前交付物已使用配额或租户策略，已停止新增发布")
        return []

    same_run_ready_sources = {sp for sp, _ in same_run_ready_map}
    cumulative_bytes = sum(int(item.get("byte_size") or 0) for item in same_run_ready_map.values())
    cumulative_count = len(same_run_ready_map)

    used_names: set[str] = set()
    published: list[dict[str, Any]] = []
    output_prefix = f"{WORKSPACE_OUTPUT_DIR}/"

    for entry in files:
        if not entry.path.startswith(output_prefix):
            continue
        rel_under_output = entry.path[len(output_prefix) :]
        source_path = f"output/{rel_under_output}"
        delivery_name = _unique_delivery_filename(rel_under_output, used_names)
        already_published_in_run = source_path in same_run_ready_sources
        if not already_published_in_run:
            quota_err = _check_artifact_publish_quota(
                publish_limits,
                file_bytes=entry.size,
                cumulative_bytes=cumulative_bytes,
                cumulative_count=cumulative_count,
            )
            if quota_err is not None:
                logger.warning("自动发布工作区交付物触发能力配额上限 run_id={} path={} reason={}", run.id, entry.path, quota_err)
                _record_skipped(entry, entry.size, quota_err)
                continue
        try:
            item, reused_existing, _published_sha = await _publish_single_workspace_file(
                sessions,
                run,
                lease_token,
                workspace,
                capability,
                workspace_path=entry.path,
                source_path=source_path,
                delivery_name=delivery_name,
                known_size=entry.size,
                active=active,
                publish_ready=publish_ready,
                replace_pending=replace_pending,
                checkpoint_id=checkpoint_id,
                prior_source_paths=prior_source_paths,
                prior_digests=prior_digests,
                same_run_ready_map=same_run_ready_map,
                reuse_same_source_on_drift=True,
                publish_limits=publish_limits,
                cumulative_bytes=cumulative_bytes,
                cumulative_count=cumulative_count,
                max_file_bytes_override=_effective_single_file_cap(
                    publish_limits,
                    cumulative_bytes=cumulative_bytes,
                    already_published_in_run=already_published_in_run,
                ),
            )
        except (ArtifactValidationError, ArtifactQuotaExceededError) as exc:
            logger.warning("自动发布工作区交付物校验或配额拦截 run_id={} path={} reason={}", run.id, entry.path, exc)
            _record_skipped(entry, entry.size, str(exc))
            continue
        except (FileNotFoundError, IsADirectoryError, PermissionError, OSError, SandboxExecutionError) as exc:
            logger.opt(exception=exc).warning("自动发布读取工作区交付文件失败 run_id={} path={} err={}", run.id, entry.path, type(exc).__name__)
            _record_skipped(entry, entry.size, f"读取工作区文件失败（{type(exc).__name__}）")
            continue
        except ValueError as exc:
            logger.warning("自动发布工作区交付物校验失败 run_id={} path={} reason={}", run.id, entry.path, exc)
            _record_skipped(entry, entry.size, str(exc))
            continue
        except Exception as exc:
            logger.opt(exception=exc).error("自动发布交付物异常（已单文件隔离降级） run_id={} path={} err={}", run.id, entry.path, type(exc).__name__)
            _record_skipped(entry, entry.size, "交付物持久化异常，请稍后重试")
            continue
        if item is None:
            logger.debug("跳过与历史已完成轮次内容一致的交付物 run_id={} path={}", run.id, entry.path)
            continue
        if not reused_existing:
            cumulative_bytes += int(item.get("byte_size") or 0)
            cumulative_count += 1
        published.append(item)
    return published


class _DeleteWorkspaceFileArgs(BaseModel):
    path: str = Field(description="相对于 /workspace 的待删除文件路径（不允许目录或 /input、/skills 路径）")


class _MoveWorkspaceFileArgs(BaseModel):
    source_path: str = Field(description="相对于 /workspace 的源文件路径")
    destination_path: str = Field(description="相对于 /workspace 的目标文件路径（自动创建父目录）")
    overwrite: bool = Field(default=False, description="为 True 时允许覆盖已存在的目标文件；为 False（默认）时目标已存在则拒绝")


class _PresentFilesArgs(BaseModel):
    paths: list[str] = Field(
        min_length=1,
        max_length=MAX_AUTO_PUBLISH_DELIVERABLES,
        description="待发布给用户下载的文件路径列表（相对于 /workspace 或以 /workspace/ 开头，每次最多 20 个，不支持目录以及只读 /input、/skills 路径）",
    )


def delete_workspace_file_tool(
    context: ToolContext,
    *,
    shared_capability: SandboxWorkspaceCapability | None = None,
) -> Tool[Any]:
    manager = context.require_sandbox_manager()

    async def delete_workspace_file(ctx: ToolContext, args: dict[str, Any]) -> str:
        active_manager = ctx.sandbox_manager if ctx.sandbox_manager is not None else manager
        rel_posix = _resolve_writable_relpath(args["path"])
        workspace_path = f"/workspace/{rel_posix}"
        if shared_capability is not None:
            async with ctx.sessions() as db:
                await ctx.require_active(db, enabled=lambda current: current.id == ctx.run_id)
            workspace = shared_capability.workspace
        else:
            workspace = await _acquire_run_workspace(ctx, active_manager)
        try:
            entry = await workspace.stat(workspace_path)
            if entry.is_dir:
                raise ModelRetry(f"不支持删除目录：{rel_posix}")
            await workspace.remove(workspace_path)
        except WorkspaceReadOnlyError as exc:
            raise ModelRetry(str(exc)) from None
        except FileNotFoundError:
            raise ModelRetry(f"工作区文件不存在：{rel_posix}") from None
        except ValueError as exc:
            raise ModelRetry(str(exc)) from None
        return json.dumps({"deleted": True, "path": rel_posix, "workspace_path": workspace_path}, ensure_ascii=False)

    return make_native_tool(
        name=_DELETE_WORKSPACE_ENTRY.model_name,
        description=(
            "删除会话沙箱 /workspace 内的单个工作文件（不支持删除目录，拒绝操作只读 /input 与 /skills 目录）。"
            "若某文件已写入 /workspace/output/ 但不需要作为最终交付物，可调用本工具删除。"
        ),
        handler=delete_workspace_file,
        args_model=_DeleteWorkspaceFileArgs,
        base_context=context,
    )


def move_workspace_file_tool(
    context: ToolContext,
    *,
    shared_capability: SandboxWorkspaceCapability | None = None,
) -> Tool[Any]:
    manager = context.require_sandbox_manager()

    async def move_workspace_file(ctx: ToolContext, args: dict[str, Any]) -> str:
        active_manager = ctx.sandbox_manager if ctx.sandbox_manager is not None else manager
        src_rel = _resolve_writable_relpath(args["source_path"])
        dst_rel = _resolve_writable_relpath(args["destination_path"])
        src_ws = f"/workspace/{src_rel}"
        dst_ws = f"/workspace/{dst_rel}"
        overwrite = bool(args["overwrite"])
        if shared_capability is not None:
            async with ctx.sessions() as db:
                await ctx.require_active(db, enabled=lambda current: current.id == ctx.run_id)
            workspace = shared_capability.workspace
        else:
            workspace = await _acquire_run_workspace(ctx, active_manager)
        try:
            src_stat = await workspace.stat(src_ws)
            if src_stat.is_dir:
                raise ModelRetry(f"不支持移动目录：{src_rel}")
            if not overwrite and await workspace.exists(dst_ws):
                raise ModelRetry(f"目标文件已存在：{dst_rel}（如需覆盖请传 overwrite=True）")
            await workspace.move(src_ws, dst_ws)
            byte_size = int(src_stat.size or 0)
        except WorkspaceReadOnlyError as exc:
            raise ModelRetry(str(exc)) from None
        except FileNotFoundError:
            raise ModelRetry(f"工作区源文件不存在：{src_rel}") from None
        except ValueError as exc:
            raise ModelRetry(str(exc)) from None
        result_payload: dict[str, Any] = {
            "moved": True,
            "source_path": src_rel,
            "source_workspace_path": src_ws,
            "destination_path": dst_rel,
            "destination_workspace_path": dst_ws,
            "byte_size": byte_size,
            "overwrite": overwrite,
        }
        if dst_rel.startswith("output/"):
            result_payload["output_path"] = dst_rel
        return json.dumps(result_payload, ensure_ascii=False)

    return make_native_tool(
        name=_MOVE_WORKSPACE_ENTRY.model_name,
        description=(
            "在会话沙箱 /workspace 内移动或重命名单个文件（自动创建目标父目录，拒绝操作只读 /input 与 /skills 目录；默认 overwrite=False 不覆盖已有目标）。"
        ),
        handler=move_workspace_file,
        args_model=_MoveWorkspaceFileArgs,
        base_context=context,
    )


def present_files_tool(context: ToolContext) -> Tool[Any]:
    manager = context.require_sandbox_manager()

    async def present_files(ctx: ToolContext, args: dict[str, Any]) -> str:
        active_manager = ctx.sandbox_manager if ctx.sandbox_manager is not None else manager
        run, workspace, capability = await _acquire_run_workspace_context(ctx, active_manager)
        if is_readonly_workspace_run(run):
            raise ModelRetry("当前工作区为只读模式，无法发布交付文件")

        auth_inv = ctx.runtime.authorized_invocation
        publish_limits = await resolve_effective_artifact_publish_limits(
            ctx.sessions,
            run,
            settings=ctx.settings,
            authorized_invocation=auth_inv,
        )

        async with ctx.sessions() as db:
            existing_ready = await list_run_ready_deliverables_by_source(
                db,
                run_id=run.id,
                owner_id=run.owner_id,
            )
        existing_ready_bytes = sum(int(item.get("byte_size") or 0) for item in existing_ready.values())
        existing_ready_count = len(existing_ready)
        existing_ready_sizes_by_source: dict[str, set[int]] = {}
        for (sp, _sha), meta in existing_ready.items():
            existing_ready_sizes_by_source.setdefault(sp, set()).add(int(meta.get("byte_size") or 0))

        raw_paths = args.get("paths") or []
        seen_relpaths: set[str] = set()
        used_names: set[str] = set()
        published: list[dict[str, Any]] = []
        failed: list[dict[str, str]] = []
        cumulative_bytes = existing_ready_bytes
        cumulative_count = existing_ready_count

        for raw_path in raw_paths:
            try:
                rel_posix = _resolve_writable_relpath(raw_path)
            except ModelRetry as exc:
                failed.append({"path": str(raw_path), "reason": str(exc)})
                continue
            if rel_posix in seen_relpaths:
                continue
            seen_relpaths.add(rel_posix)

            workspace_path = f"/workspace/{rel_posix}"
            rel_for_name = rel_posix[len("output/") :] if rel_posix.startswith("output/") else rel_posix
            delivery_name = _unique_delivery_filename(rel_for_name, used_names)

            try:
                entry = await workspace.stat(workspace_path)
            except WorkspaceReadOnlyError as exc:
                raise ModelRetry(str(exc)) from None
            except FileNotFoundError:
                failed.append({"path": workspace_path, "reason": f"工作区文件不存在：{rel_posix}"})
                continue
            except (PermissionError, OSError, SandboxExecutionError, ValueError) as exc:
                failed.append({"path": workspace_path, "reason": f"读取文件元信息失败：{exc}"})
                continue

            if entry.is_dir:
                failed.append({"path": workspace_path, "reason": f"不支持发布目录：{rel_posix}"})
                continue

            known_sizes = existing_ready_sizes_by_source.get(rel_posix)
            possible_exact_match = known_sizes is not None and (entry.size is None or int(entry.size) in known_sizes)
            if not possible_exact_match:
                quota_err = _check_artifact_publish_quota(
                    publish_limits,
                    file_bytes=entry.size,
                    cumulative_bytes=cumulative_bytes,
                    cumulative_count=cumulative_count,
                )
                if quota_err is not None:
                    failed.append({"path": workspace_path, "reason": quota_err})
                    continue
                single_file_cap = _effective_single_file_cap(
                    publish_limits,
                    cumulative_bytes=cumulative_bytes,
                    already_published_in_run=False,
                )
            else:
                if entry.size is not None and int(entry.size) > publish_limits.max_single_bytes:
                    failed.append(
                        {
                            "path": workspace_path,
                            "reason": f"超过单交付物大小上限（{_format_size_limit(publish_limits.max_single_bytes)}）",
                        }
                    )
                    continue
                single_file_cap = publish_limits.max_single_bytes

            try:
                stable_action_id = ctx.runtime.action_id or ctx.active_call_id
                item, reused_existing, published_sha = await _publish_single_workspace_file(
                    ctx.sessions,
                    run,
                    ctx.lease_token,
                    workspace,
                    capability,
                    workspace_path=workspace_path,
                    source_path=rel_posix,
                    delivery_name=delivery_name,
                    known_size=entry.size,
                    active=ctx.settings,
                    action_id=stable_action_id,
                    same_run_ready_map=existing_ready,
                    reuse_same_source_on_drift=False,
                    publish_limits=publish_limits,
                    cumulative_bytes=cumulative_bytes,
                    cumulative_count=cumulative_count,
                    max_file_bytes_override=single_file_cap,
                )
            except (ArtifactValidationError, ArtifactQuotaExceededError) as exc:
                reason = str(exc)
                if "同名生成文件内容冲突" in reason:
                    reason = f"{reason}（本轮已发布过同名交付物，如需发布更新版本请另存为新文件名后重试）"
                failed.append({"path": workspace_path, "reason": reason})
                continue
            except ValueError as exc:
                failed.append({"path": workspace_path, "reason": str(exc)})
                continue
            except (FileNotFoundError, IsADirectoryError, PermissionError, OSError, SandboxExecutionError) as exc:
                logger.opt(exception=exc).warning("present_files 读取工作区文件失败 run_id={} path={} err={}", run.id, workspace_path, type(exc).__name__)
                failed.append({"path": workspace_path, "reason": f"读取工作区文件失败（{type(exc).__name__}）"})
                continue

            if item is not None:
                if not reused_existing:
                    cumulative_bytes += int(item.get("byte_size") or 0)
                    cumulative_count += 1
                    if published_sha:
                        existing_ready[(rel_posix, published_sha)] = item
                        existing_ready_sizes_by_source.setdefault(rel_posix, set()).add(int(item.get("byte_size") or 0))
                published.append({**item, "workspace_path": workspace_path})

        if not published and failed:
            detail = "；".join(f"{item['path']}: {item['reason']}" for item in failed)
            raise ModelRetry(f"交付文件发布失败：{detail}")

        return json.dumps({"published": published, "failed": failed}, ensure_ascii=False)

    return make_native_tool(
        name=_PRESENT_FILES_ENTRY.model_name,
        description=(
            "将 /workspace 中指定的一个或多个最终成果文件立即发布为用户可下载的交付物"
            "（写入 /workspace/output/ 的文件在运行结束时也会自动发布，同一轮重复发布自动幂等去重；"
            "不支持目录与只读 /input、/skills 路径）。"
        ),
        handler=present_files,
        args_model=_PresentFilesArgs,
        base_context=context,
    )


class _AutoParentFileSystemToolset(FileSystemToolset[Any]):
    """为 FileSystemToolset.write_file 复用原生 create_directory 能力自动补齐缺失父目录（正常与崩溃恢复共用同一工具集边界）。"""

    async def get_tools(self, ctx: RunContext[Any]) -> dict[str, ToolsetTool[Any]]:
        tools = await super().get_tools(ctx)
        write_tool = tools.get("write_file")
        if write_tool is not None and write_tool.tool_def.description:
            desc = write_tool.tool_def.description
            if "missing parent" not in desc.lower():
                first_line, sep, rest = desc.partition("\n")
                updated_desc = (
                    f"{first_line.rstrip('.')} (missing parent directories are created automatically).{sep}{rest}"
                )
                tools = {
                    **tools,
                    "write_file": replace(write_tool, tool_def=replace(write_tool.tool_def, description=updated_desc)),
                }
        return tools

    async def _create_missing_parent(self, parent_path: str, ctx: RunContext[Any]) -> None:
        tools = await super().get_tools(ctx)
        mkdir_tool = tools.get("create_directory")
        if mkdir_tool is not None:
            await super().call_tool("create_directory", {"path": parent_path}, ctx, mkdir_tool)
            return
        if ctx.workspace is not None:
            await self.create_directory(parent_path, workspace=ctx.workspace)

    async def call_tool(
        self,
        name: str,
        tool_args: dict[str, Any],
        ctx: RunContext[Any],
        tool: ToolsetTool[Any],
    ) -> Any:
        try:
            return await super().call_tool(name, tool_args, ctx, tool)
        except ModelRetry as exc:
            if (
                name != "write_file"
                or not isinstance(exc.__cause__, FileNotFoundError)
                or not (exc.message or "").startswith("Parent directory ")
                or ctx.workspace is None
            ):
                raise
            raw_path = tool_args.get("path")
            if not isinstance(raw_path, str) or not raw_path.strip():
                raise
            paths = ctx.workspace.paths
            parent_path = paths.dirname(paths.normpath(raw_path))
            if not parent_path or parent_path in (".", paths.sep):
                raise
            await self._create_missing_parent(parent_path, ctx)
            return await super().call_tool(name, tool_args, ctx, tool)


@dataclass
class WorkspaceFileSystem(FileSystem[Any]):
    """工作区受控 FileSystem 能力：严格继承原生路径边界与只读校验，并在目标路径通过写校验后自动补齐缺失父目录。"""

    def _file_system_toolset(self) -> FileSystemToolset[Any]:
        if self._toolset is None:
            self._toolset = _AutoParentFileSystemToolset(
                root_dir=None if self.root_dir is None else Path(self.root_dir),
                allowed_patterns=self.allowed_patterns,
                denied_patterns=self.denied_patterns,
                read_only_patterns=self.read_only_patterns,
                max_read_lines=self.max_read_lines,
                max_read_chars=self.max_read_chars,
                max_line_chars=self.max_line_chars,
                max_list_results=self.max_list_results,
                max_search_results=self.max_search_results,
                max_find_results=self.max_find_results,
                id=self.id or "file_system",
                content_hashes=self.content_hashes,
                tools=self.tools,
                max_retries=self.max_retries,
                max_image_side=self.max_image_side,
                max_media_bytes=self.max_media_bytes,
            )
        return self._toolset


class WorkspaceToolSource:
    """基于 pydantic_ai_harness.FileSystem + 原生 WorkspaceBackend 的沙箱工作区工具源。"""

    catalog_entries: tuple[ToolCatalogEntry, ...] = (
        *_NATIVE_FS_READ_ENTRIES,
        *_NATIVE_FS_WRITE_ENTRIES,
        _DELETE_WORKSPACE_ENTRY,
        _MOVE_WORKSPACE_ENTRY,
        _PRESENT_FILES_ENTRY,
    )

    async def _get_or_create_workspace_capability(
        self,
        db: AsyncSession,
        run: AgentRun,
        *,
        context: ToolSourceContext,
        scope_chain: Sequence[SandboxScope],
        plan: MountPlan,
    ) -> SandboxWorkspaceCapability | None:
        if context.sandbox_manager is None:
            return None
        cache_key = f"workspace_capability:{run.id}"
        cached = context.cache.get(cache_key)
        if isinstance(cached, SandboxWorkspaceCapability):
            return cached
        delegation_ws = context.policy_facts.delegation_workspace_mode if context.policy_facts is not None else None
        base_constraints = resolve_effective_sandbox_constraints(
            settings=context.settings,
            run=run,
            policy_facts=context.policy_facts,
        )
        readonly = plan.workspace_mount.read_only

        def _live_runtime_constraints() -> SandboxExecutionConstraints | None:
            active_ctx = active_tool_context()
            if active_ctx is None or active_ctx.runtime.authorized_invocation is None:
                return None
            return resolve_effective_sandbox_constraints(
                settings=active_ctx.settings,
                run=run,
                authorized_invocation=active_ctx.runtime.authorized_invocation,
                policy_facts=context.policy_facts,
            )

        backend = SandboxWorkspaceBackend(
            manager=context.sandbox_manager,
            sessions=context.sessions,
            run=run,
            settings=context.settings,
            delegation_workspace_mode=delegation_ws,
            mount_plan=plan,
            scope=scope_chain[-1],
            ancestor_scopes=scope_chain[:-1],
            base_constraints=base_constraints,
            runtime_constraints_provider=_live_runtime_constraints,
        )
        skill_path_authority = await resolve_run_skill_path_authority(db, run)
        workspace = wrap_run_workspace(
            backend,
            readonly=readonly,
            skill_path_authority=skill_path_authority,
        )
        cap = SandboxWorkspaceCapability(workspace, backend=backend)
        context.cache[cache_key] = cap
        return cap

    async def capabilities(self, db: AsyncSession, run: AgentRun, *, context: ToolSourceContext) -> Sequence[AbstractCapability[Any]]:
        if not await has_workspace_file_access(db, run, context=context):
            return ()
        if context.sandbox_manager is None:
            return ()
        delegation_ws = context.policy_facts.delegation_workspace_mode if context.policy_facts is not None else None
        scope_chain = await resolve_sandbox_scope_chain_from_db(db, run, delegation_workspace_mode=delegation_ws)
        plan = resolve_tool_mount_plan(run, context=context, scope=scope_chain[-1])
        readonly = plan.workspace_mount.read_only
        supports_vision = ModelCapability.VISION in effective_capabilities(context.model)
        ws_cap = await self._get_or_create_workspace_capability(
            db,
            run,
            context=context,
            scope_chain=scope_chain,
            plan=plan,
        )
        if ws_cap is None:
            return ()
        fs_capability = WorkspaceFileSystem(
            root_dir="/",
            tools=_NATIVE_FS_TOOL_NAMES,
            allowed_patterns=_WORKSPACE_ALLOWED_PATTERNS,
            read_only_patterns=_WORKSPACE_READONLY_PATTERNS,
            read_only=readonly,
            content_hashes=False,
            max_read_lines=2000,
            max_read_chars=32_000,
            max_line_chars=2000,
            max_retries=5,
            max_media_bytes=MAX_WORKSPACE_IMAGE_BYTES if supports_vision else 1,
            max_find_results=500,
            max_search_results=200,
        )
        return (ws_cap, fs_capability)

    async def specs(self, db: AsyncSession, run: AgentRun, *, context: ToolSourceContext) -> Sequence[ToolSpec]:
        if not await has_workspace_file_access(db, run, context=context):
            return ()
        delegation_ws = context.policy_facts.delegation_workspace_mode if context.policy_facts is not None else None
        scope_chain = await resolve_sandbox_scope_chain_from_db(db, run, delegation_workspace_mode=delegation_ws)
        plan = resolve_tool_mount_plan(run, context=context, scope=scope_chain[-1])
        readonly = not plan.allow_workspace_write_tools
        ws_cap = await self._get_or_create_workspace_capability(
            db,
            run,
            context=context,
            scope_chain=scope_chain,
            plan=plan,
        )
        specs: list[ToolSpec] = [
            build_tool_spec(
                ToolDefinition(
                    name=entry.model_name,
                    effect=ToolEffect.READ,
                    recovery=RecoveryPolicy.SAFE,
                    display_name=entry.display_name,
                    prompt_group=entry.prompt_group,
                    uses_execution_slot=False,
                    action_domain=ToolActionDomain.EPHEMERAL_SANDBOX,
                ),
                factory=None,
                enabled=lambda current: current.id == run.id,
                run=run,
                facts=context.policy_facts,
                resource_type="workspace",
                resource_id=run.id,
                require_active_on_resolve=False,
            )
            for entry in _NATIVE_FS_READ_ENTRIES
        ]
        if readonly:
            return tuple(specs)
        specs.extend(
            build_tool_spec(
                ToolDefinition(
                    name=entry.model_name,
                    effect=ToolEffect.WRITE,
                    recovery=RecoveryPolicy.IDEMPOTENT,
                    display_name=entry.display_name,
                    prompt_group=entry.prompt_group,
                    uses_execution_slot=False,
                    action_domain=ToolActionDomain.EPHEMERAL_SANDBOX,
                ),
                factory=None,
                enabled=lambda current: current.id == run.id,
                run=run,
                facts=context.policy_facts,
                resource_type="workspace",
                resource_id=run.id,
                require_active_on_resolve=False,
            )
            for entry in _NATIVE_FS_WRITE_ENTRIES
        )
        specs.extend(
            (
                build_tool_spec(
                    ToolDefinition(
                        name=_DELETE_WORKSPACE_ENTRY.model_name,
                        effect=ToolEffect.WRITE,
                        recovery=RecoveryPolicy.IDEMPOTENT,
                        display_name=_DELETE_WORKSPACE_ENTRY.display_name,
                        prompt_group=_DELETE_WORKSPACE_ENTRY.prompt_group,
                        uses_execution_slot=False,
                        action_domain=ToolActionDomain.EPHEMERAL_SANDBOX,
                    ),
                    factory=lambda ctx, _cap=ws_cap: delete_workspace_file_tool(ctx, shared_capability=_cap),
                    enabled=lambda current: current.id == run.id,
                    run=run,
                    facts=context.policy_facts,
                    resource_type="workspace",
                    resource_id=run.id,
                ),
                build_tool_spec(
                    ToolDefinition(
                        name=_MOVE_WORKSPACE_ENTRY.model_name,
                        effect=ToolEffect.WRITE,
                        recovery=RecoveryPolicy.IDEMPOTENT,
                        display_name=_MOVE_WORKSPACE_ENTRY.display_name,
                        prompt_group=_MOVE_WORKSPACE_ENTRY.prompt_group,
                        uses_execution_slot=False,
                        action_domain=ToolActionDomain.EPHEMERAL_SANDBOX,
                    ),
                    factory=lambda ctx, _cap=ws_cap: move_workspace_file_tool(ctx, shared_capability=_cap),
                    enabled=lambda current: current.id == run.id,
                    run=run,
                    facts=context.policy_facts,
                    resource_type="workspace",
                    resource_id=run.id,
                ),
                build_tool_spec(
                    ToolDefinition(
                        name=_PRESENT_FILES_ENTRY.model_name,
                        effect=ToolEffect.WRITE,
                        recovery=RecoveryPolicy.IDEMPOTENT,
                        display_name=_PRESENT_FILES_ENTRY.display_name,
                        prompt_group=_PRESENT_FILES_ENTRY.prompt_group,
                        uses_execution_slot=False,
                        action_domain=ToolActionDomain.EPHEMERAL_SANDBOX,
                        capability=artifact_capability(CapabilityOperation.PUBLISH),
                    ),
                    factory=present_files_tool,
                    enabled=lambda current: current.id == run.id,
                    run=run,
                    facts=context.policy_facts,
                    resource_type="artifact",
                    resource_id=run.id,
                ),
            )
        )
        return tuple(specs)
