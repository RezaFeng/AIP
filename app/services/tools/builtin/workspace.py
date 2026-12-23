from __future__ import annotations
import asyncio
from collections.abc import AsyncGenerator, Awaitable, Callable, Sequence
from contextlib import asynccontextmanager, nullcontext
from dataclasses import dataclass, replace
import hashlib
import json
from pathlib import Path, PurePosixPath
import re
import tempfile
from typing import Any, Literal
from uuid import uuid4
from loguru import logger
from opentelemetry import trace
from pydantic import BaseModel, Field, ValidationError
from pydantic_ai.capabilities import AbstractCapability, OutputContext, WrapOutputProcessHandler
from pydantic_ai.exceptions import ModelRetry
from pydantic_ai.messages import ToolCallPart
from pydantic_ai.models import ModelRequestContext
from pydantic_ai.tools import RunContext, Tool, ToolDefinition as SDKToolDefinition
from pydantic_ai.toolsets import ToolsetTool
from pydantic_ai.workspaces import FileEntry, ReadOnlyWorkspace, Workspace, WorkspaceError, WorkspaceReadOnlyError
from pydantic_ai_harness.file_system import FileSystem, FileSystemToolset, Replacement
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker
import app.core.enums.tool as _et
from app.core.enums.agent import AgentWorkspaceMode
from app.core.enums.artifact import ArtifactVisibility
from app.core.enums.model import ModelCapability
from app.core.execution import AttemptRef
from app.core.settings import AppSettings
from app.core.telemetry import harness_span
from app.core.tenant import TenantScopeMode, get_tenant_scope, tenant_scope
from app.models.run import AgentRun
from app.schemas.task_list import DeliveryCheck
import app.services.artifacts.codecs as _ac
import app.services.artifacts.store as _as
from app.services.artifacts.store import list_run_ready_deliverables_by_source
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
import app.services.sandbox.lifecycle as _sl
import app.services.sandbox.mounts as _sm
import app.services.sandbox.workspace as _sw
from app.services.sandbox.workspace import (
    ensure_workspace_merge_intent_in_tx as ensure_workspace_merge_intent_in_tx,
    mark_isolated_workspace_merge_pending_retry as mark_isolated_workspace_merge_pending_retry,
    read_isolated_workspace_merge_state as read_isolated_workspace_merge_state,
    reconcile_pending_isolated_workspace_commits as reconcile_pending_isolated_workspace_commits,
)
import app.services.tools.bindings as _tb
from app.services.tools.definitions import AuthorizedInvocation, format_pydantic_validation_error

_C = _sm.SandboxExecutionConstraints
READONLY_INPUT_ERROR = "/input 为只读外部输入目录，请将生成或修改后的文件写入 /workspace"
READONLY_SKILLS_ERROR = "/skills 为只读技能包目录，请将生成或修改后的文件写入 /workspace"
WORKSPACE_OUTPUT_DIR, MAX_AUTO_PUBLISH_DELIVERABLES = "/workspace/output", 20
_PRESENT_FILES_DESCRIPTION = (
    "将已生成的文件发布给用户下载。多个相关文件可一次提交，主文件放在首位。"
    "只提交需要交付给用户的文件，跳过临时文件和中间产物。返回已发布的文件和发布失败的原因。"
)
_WORKSPACE_ALLOWED_PATTERNS = ("workspace", "workspace/**", "input", "input/**", "skills", "skills/**")
_WORKSPACE_READONLY_PATTERNS = ("input", "input/**", "skills", "skills/**", "**/.pydantic-ai-harness/**")
_FS_ENTRIES = tuple(
    _tb.ToolCatalogEntry(n, dn, ds, "system", prompt_group="sandbox")
    for n, dn, ds in (
        ("read_file", "读取工作区文件", "按行号范围读取 /workspace、只读 /input 或 /skills 文件，视觉模型下可直接查看图片"),
        ("list_directory", "列出工作区目录", "列出 /workspace、只读 /input 或 /skills 目录条目"),
        ("grep", "检索工作区内容", "使用正则或字面量检索 /workspace、只读 /input 或 /skills 文本内容"),
        ("list_files", "列出工作区文件", "按通配符列出 /workspace、只读 /input 或 /skills 文件清单"),
        ("file_info", "查看文件元信息", "查看 /workspace、/input 或 /skills 文件路径与体积信息"),
        ("write_file", "写入工作区文件", "在会话沙箱 /workspace 中创建或覆写 UTF-8 文本文件（缺失父目录自动创建；拒绝写入 /input 与 /skills）"),
        ("edit_file", "编辑工作区文件", "对会话沙箱 /workspace 文本文件执行精确片段替换"),
        ("create_directory", "创建工作区目录", "在会话沙箱 /workspace 内创建目录"),
        ("delete_workspace_file", "删除工作区文件", "删除会话沙箱 /workspace 中的指定文件（拒绝操作只读 /input 与 /skills）"),
        ("move_workspace_file", "移动工作区文件", "在会话沙箱 /workspace 内移动或重命名指定文件（拒绝操作只读 /input 与 /skills）"),
        ("present_files", "发布交付文件", _PRESENT_FILES_DESCRIPTION),
    )
)
_NATIVE_FS_TOOL_NAMES = tuple(e.model_name for e in _FS_ENTRIES[:8])


HAN_RUN = re.compile(r"[一-鿿]+")


def _han_count(path: Path) -> int:
    with path.open(encoding="utf-8") as stream:
        return sum(len(match[0]) for line in stream for match in HAN_RUN.finditer(line))


def check_values(checks: list[DeliveryCheck], facts: dict[str, int]) -> list[str]:
    failures = []
    for check in checks:
        value = facts.get(check.metric)
        if value is None:
            failures.append(f"{check.metric} 未能实测")
        elif value < check.minimum or (check.maximum is not None and value > check.maximum):
            target = f"{check.minimum}～{check.maximum}" if check.maximum is not None else f"至少 {check.minimum}"
            failures.append(f"{check.metric} 要求 {target}，实测 {value}")
    return failures


class DeliveryVerifier:
    def __init__(self) -> None:
        self.pages: dict[tuple[str, str], int] = {}
        self._locks: dict[tuple[str, str], asyncio.Lock] = {}
        self.published: dict[str, dict[str, int]] = {}
        self.failures: dict[str, str] = {}

    async def _measure_pages(self, ws: Workspace, source: str, local: Path, digest: str, *, sandbox: bool) -> int:
        suffix = Path(source).suffix.lower()
        key = (suffix, digest)
        # 同一 Run 的并行发布按内容串行测量，失败可重试，其他版本互不阻塞。
        async with self._locks.setdefault(key, asyncio.Lock()):
            if key in self.pages:
                return self.pages[key]
            if suffix == ".pdf":
                count = await asyncio.to_thread(_ac.pdf_pages, local)
            elif suffix == ".docx" and sandbox:
                count = await _sw.render_docx_pages(ws, source, digest)
            else:
                raise ValueError("缺少文档渲染能力")
            if count < 1:
                raise ValueError("无可读页面")
            self.pages[key] = count
            return count

    async def measure(self, ws: Workspace, source: str, local: Path, stat: tuple[int, str], checks: list[DeliveryCheck], *, sandbox: bool) -> dict[str, int]:
        facts = {"bytes": stat[0]}
        suffix = Path(source).suffix.lower()
        with harness_span("yp.delivery.verify", attributes={"yp.delivery.format": suffix}) as span:
            if suffix in {".docx", ".pdf"}:
                try:
                    facts["rendered_pages"] = await self._measure_pages(ws, source, local, stat[1], sandbox=sandbox)
                except (WorkspaceError, _sm.SandboxExecutionError, OSError, ValueError):
                    span.set_attribute("yp.delivery.pages_unverified", True)
            if suffix in {".txt", ".md", ".markdown"} or any(c.metric == "han_characters" for c in checks):
                try:
                    facts["han_characters"] = await asyncio.to_thread(_han_count, local)
                except UnicodeDecodeError:
                    pass
            span.set_attributes({f"yp.delivery.{name}": value for name, value in facts.items()})
            errors = check_values(checks, facts)
            span.set_attribute("yp.delivery.status", "failed" if errors else "passed" if checks else "measured")
            if errors:
                self.failures[source] = "；".join(errors)
                raise ValueError(self.failures[source])
            return facts

    def pending(self, snapshot: dict[str, Any] | None) -> list[str]:
        if snapshot and snapshot.get("inherited_from_run_id") and not (self.published or self.failures):
            return []
        missing = []
        for raw in (snapshot or {}).get("delivery_checks", []):
            check = DeliveryCheck.model_validate(raw)
            if check.path not in self.published:
                detail = self.failures.get(check.path, "尚未通过 present_files 发布验收")
                missing.append(f"{check.path} {detail}")
            elif errors := check_values([check], self.published[check.path]):
                missing.append(f"{check.path} {errors[0]}")
        return list(dict.fromkeys(missing))


class _DeliveryWorkspace(_sw.SandboxWorkspaceCapability):
    def __init__(self, workspace: Workspace, *, backend: _sw.SandboxWorkspaceBackend, sessions: async_sessionmaker[AsyncSession], run_id: str) -> None:
        super().__init__(workspace, backend=backend)
        self.verifier = DeliveryVerifier()
        self.sessions = sessions
        self.run_id = run_id

    async def wrap_output_process(self, ctx: RunContext[Any], *, output_context: OutputContext, output: Any, handler: WrapOutputProcessHandler) -> Any:
        if isinstance(output, str) and output.strip() and not ctx.partial_output and not ctx.retry and self.is_writable:
            async with self.sessions() as db:
                snapshot = await db.scalar(select(AgentRun.task_list).where(AgentRun.id == self.run_id))
            if pending := self.verifier.pending(snapshot):
                raise ModelRetry("交付验收尚未完成，请修复后调用 present_files，无法修复时说明差距。" + "；".join(pending))
        return await handler(output)


class UnrecoverableWorkspaceDeliverableError(RuntimeError):
    pass


def delivery_report(capabilities: Sequence[AbstractCapability[Any]], snapshot: dict[str, Any] | None) -> tuple[list[str], list[str]]:
    cap = _extract_ws_cap(capabilities)
    verifier = cap.verifier if isinstance(cap, _DeliveryWorkspace) else DeliveryVerifier()
    pages = []
    for path, facts in verifier.published.items():
        if Path(path).suffix.lower() in {".pdf", ".docx"}:
            count = facts.get("rendered_pages")
            pages.append(f"{Path(path).name} 实测 {count} 页" if count else f"{Path(path).name} 页数未能实测")
    return verifier.pending(snapshot), pages


def is_readonly_workspace_run(run: AgentRun, *, delegation_workspace_mode: str | None = None) -> bool:
    return (
        _sm.resolve_effective_workspace_mode(getattr(run, "workspace_mode", None), delegation_workspace_mode=delegation_workspace_mode)
        == AgentWorkspaceMode.READONLY.value
    )


def _cap_to_constraints(cap: Capability) -> _sm.SandboxExecutionConstraints | None:
    if cap.resource not in (_et.CapabilityResource.WORKSPACE, _et.CapabilityResource.SANDBOX):
        return None
    cm = cap.constraint_map()
    ws = cm["workspace_mode"].strip() if isinstance(cm.get("workspace_mode"), str) and cm["workspace_mode"].strip() else None
    if cap.resource != _et.CapabilityResource.SANDBOX:
        return _C(workspace_mode=ws) if ws else None
    pos = lambda v, t: t(v) if isinstance(v, (int, float) if t is float else int) and not isinstance(v, bool) and v > 0 else None  # noqa: E731
    ts = [x for k in ("max_timeout_seconds", "timeout_seconds") if (x := pos(cm.get(k), int)) is not None]
    nets = [v for k in ("network_enabled", "allow_network") if isinstance(v := cm.get(k), bool)]
    return _C(min(ts) if ts else None, all(nets) if nets else None, pos(cm.get("max_cpu_cores"), float), pos(cm.get("max_memory_mb"), int), ws)


def resolve_effective_sandbox_constraints(
    *,
    settings: AppSettings,
    run: AgentRun | None = None,
    authorized_invocation: AuthorizedInvocation | None = None,
    policy_facts: ToolPolicyFacts | None = None,
) -> _sm.SandboxExecutionConstraints:
    cs, rt = settings.code_sandbox, getattr(run, "tool_timeout_seconds", None) if run is not None else None
    base_to = max(1, int(cs.timeout_seconds))
    if isinstance(rt, int) and not isinstance(rt, bool) and rt > 0:
        base_to = min(base_to, rt)
    ws_mode = policy_facts.delegation_workspace_mode if policy_facts else None
    acc = _C(base_to, not bool(cs.enable_network_deny_policy), float(cs.platform_max_cpus), int(cs.platform_max_memory_mib), ws_mode)
    pf_caps = (
        (
            *policy_facts.platform_capabilities,
            *policy_facts.tenant_capabilities,
            *policy_facts.principal_capabilities,
            *policy_facts.delegation_capability_constraints,
        )
        if policy_facts
        else ()
    )
    extra: list[_sm.SandboxExecutionConstraints | None] = [_cap_to_constraints(c) for c in pf_caps]
    if policy_facts:
        extra.append(_C(max_cpu_cores=policy_facts.sandbox_max_cpu_cores, max_memory_mb=policy_facts.sandbox_max_memory_mb))
    if authorized_invocation is not None:
        extra.extend(
            (
                _cap_to_constraints(authorized_invocation.capability),
                _C(timeout_seconds=getattr(authorized_invocation.execution_budget, "timeout_seconds", None)),
            )
        )
    for item in extra:
        acc = _sm.intersect_sandbox_execution_constraints(acc, item) or acc
    return acc


def resolve_tool_mount_plan(run: AgentRun, *, context: _tb.ToolSourceContext, scope: _sl.SandboxScope | None = None) -> _sm.MountPlan:
    c = resolve_effective_sandbox_constraints(settings=context.settings, run=run, policy_facts=context.policy_facts)
    ncs = _sm.narrow_code_sandbox_settings(context.settings.code_sandbox, c)
    if context.sandbox_manager is not None:
        return context.sandbox_manager.resolve_run_mount_plan(
            run, replace(context.settings, code_sandbox=ncs), delegation_workspace_mode=c.workspace_mode, scope=scope
        )
    sc = scope or _sl.resolve_sandbox_scope(run, delegation_workspace_mode=c.workspace_mode)
    return _sm.resolve_mount_plan(
        tenant_id=sc.tenant_id,
        scope_key=sc.scope_key,
        workspace_mode=getattr(run, "workspace_mode", None),
        delegation_workspace_mode=c.workspace_mode,
        settings=ncs,
        workspace_source_scope_key=sc.readonly_source_scope_key,
        run_timeout_seconds=c.timeout_seconds,
        persistent=sc.persistent,
        has_parent_fork=sc.parent_scope_key is not None,
    )


def has_ephemeral_workspace_acquired(capabilities: Sequence[AbstractCapability[Any]]) -> bool:
    return any(isinstance(c, _sw.SandboxWorkspaceCapability) and c.is_writable and c.was_acquired and not c.is_persistent for c in capabilities)


def _resolve_writable_relpath(raw_path: str) -> str:
    s = raw_path.strip() if isinstance(raw_path, str) else ""
    if s == "/input" or s.startswith("/input/") or s == "/skills" or s.startswith("/skills/"):
        raise ModelRetry(READONLY_INPUT_ERROR if s.startswith("/input") else READONLY_SKILLS_ERROR)
    try:
        return _sm.normalize_workspace_relpath(raw_path)
    except ValueError as exc:
        raise ModelRetry(str(exc)) from None


async def _acquire_workspace_ctx(context: _tb.ToolContext, manager: _sl.SandboxSessionManager) -> tuple[AgentRun, Workspace, _sw.SandboxWorkspaceCapability]:
    async with context.sessions() as db:
        run = await context.require_active(db, enabled=lambda cur: cur.id == context.run_id)
        chain = await _sl.resolve_sandbox_scope_chain_from_db(db, run)
    backend = _sw.SandboxWorkspaceBackend(
        manager=manager, sessions=context.sessions, run=run, settings=context.settings, scope=chain[-1], ancestor_scopes=chain[:-1]
    )
    return run, (ws := _sw.wrap_run_workspace(backend, readonly=is_readonly_workspace_run(run))), _sw.SandboxWorkspaceCapability(ws, backend=backend)


def _extract_ws_cap(ws_or_caps: Workspace | _sw.SandboxWorkspaceCapability | Sequence[AbstractCapability[Any]] | None) -> _sw.SandboxWorkspaceCapability | None:
    return (
        ws_or_caps
        if isinstance(ws_or_caps, _sw.SandboxWorkspaceCapability)
        else (next((c for c in ws_or_caps if isinstance(c, _sw.SandboxWorkspaceCapability)), None) if isinstance(ws_or_caps, Sequence) else None)
    )


@asynccontextmanager
async def _open_publishable_file(ws: Workspace, cap: _sw.SandboxWorkspaceCapability | None, path: str, *, max_bytes: int) -> AsyncGenerator[Path, None]:
    if cap is not None:
        async with cap.open_readable_file(path, max_bytes=max_bytes) as p:
            yield p
        return
    if not (data := await ws.read_bytes(path)) or len(data) > max_bytes:
        raise (_ac.ArtifactValidationError("文件为空") if not data else ValueError(f"超过单交付物大小上限（{max(1, max_bytes // (1024 * 1024))} MiB）"))
    await asyncio.to_thread((tmp := Path(tempfile.gettempdir()) / f"yp-pub-{uuid4().hex}.tmp").write_bytes, data)
    try:
        yield tmp
    finally:
        await asyncio.to_thread(tmp.unlink, True)


def _unique_delivery_name(rel: str, used: set[str]) -> str:
    pure = PurePosixPath(rel)
    for cand in (pure.name, "-".join(pure.parts)):
        if cand not in used and len(cand) <= 120:
            used.add(cand)
            return cand
    trimmed, idx = pure.stem[: max(1, 120 - len(pure.suffix) - 6)], 2
    while (cand := f"{trimmed}-{idx}{pure.suffix}") in used:
        idx += 1
    used.add(cand)
    return cand


async def _collect_output_files(ws: Workspace, directory: str, found: list[FileEntry], *, fail_on_error: bool = False) -> None:
    try:
        entries = await ws.list_dir(directory)
    except (FileNotFoundError, NotADirectoryError):
        return
    except (PermissionError, OSError, _sm.SandboxExecutionError) as exc:
        if fail_on_error:
            raise UnrecoverableWorkspaceDeliverableError(f"无法扫描工作区交付目录 {directory}: {type(exc).__name__}") from exc
        return
    for e in entries:
        if len(found) >= MAX_AUTO_PUBLISH_DELIVERABLES:
            return
        if e.name and not e.name.startswith("."):
            await _collect_output_files(ws, e.path, found, fail_on_error=fail_on_error) if e.is_dir else found.append(e)


async def resolve_effective_artifact_publish_limits(
    sessions: async_sessionmaker[AsyncSession],
    run: AgentRun,
    *,
    settings: AppSettings | None = None,
    authorized_invocation: AuthorizedInvocation | None = None,
    policy_facts: ToolPolicyFacts | None = None,
) -> ArtifactPublishLimits:
    active = settings if settings is not None else AppSettings()
    d_s, d_t, d_c = _ac.generated_max_bytes(active.artifact), active.artifact.owner_max_bytes, active.artifact.owner_max_files
    orig = resolve_artifact_publish_limits(
        default_max_single_bytes=d_s,
        default_max_total_bytes=d_t,
        default_max_file_count=d_c,
        policy_facts=policy_facts,
        authorized_capability=authorized_invocation.capability if authorized_invocation else None,
    )
    live: ToolPolicyFacts | None = None
    if run.tenant_id is not None:
        with tenant_scope(int(run.tenant_id)) if get_tenant_scope().mode == TenantScopeMode.UNSET else nullcontext():
            async with sessions() as db:
                fresh = await db.scalar(select(AgentRun).where(AgentRun.id == run.id).execution_options(populate_existing=True))
                live = await resolve_run_policy_facts(db, fresh or run, settings=active, skip_agent_access=True)
    if live is not None and not live.principal_active:
        raise _ac.ArtifactQuotaExceededError(live.principal_denial_message or "所属租户或执行主体授权已失效，拒绝发布交付物")
    return resolve_artifact_publish_limits(
        default_max_single_bytes=d_s, default_max_total_bytes=d_t, default_max_file_count=d_c, policy_facts=live, explicit_limits=orig
    )


async def _load_publish_state(
    sessions: async_sessionmaker[AsyncSession],
    run: AgentRun,
    active: AppSettings,
    *,
    authorized_invocation: AuthorizedInvocation | None = None,
    policy_facts: ToolPolicyFacts | None = None,
) -> tuple[dict[tuple[str, str], dict[str, Any]], ArtifactPublishLimits]:
    async with sessions() as db:
        ready = await list_run_ready_deliverables_by_source(db, run_id=run.id, owner_id=run.owner_id)
    return ready, await resolve_effective_artifact_publish_limits(
        sessions, run, settings=active, authorized_invocation=authorized_invocation, policy_facts=policy_facts
    )


async def _try_publish_file(
    sessions: async_sessionmaker[AsyncSession],
    run: AgentRun,
    lease_token: str,
    ws: Workspace,
    cap: _sw.SandboxWorkspaceCapability | None,
    *,
    ws_path: str,
    source_path: str,
    delivery_name: str,
    known_size: int | None,
    active: AppSettings,
    publish_limits: ArtifactPublishLimits,
    publish_ready: bool = True,
    replace_pending: bool = False,
    action_id: str | None = None,
    checkpoint_id: str | None = None,
    prior_sources: set[str] | None = None,
    prior_digests: set[tuple[str, str]] | None = None,
    same_run_ready: dict[tuple[str, str], dict[str, Any]] | None = None,
    session_ready: dict[tuple[str, str], dict[str, Any]] | None = None,
    reuse_on_drift: bool = True,
    catch_unexpected: bool = False,
    verifier: DeliveryVerifier | None = None,
) -> tuple[dict[str, Any] | None, bool, str | None, str | None]:
    try:
        if not _ac.is_generated_filename_allowed(fname := PurePosixPath(ws_path).name) or (known_size is not None and known_size <= 0):
            raise _ac.ArtifactValidationError(
                "文件为空" if (known_size is not None and known_size <= 0) else f"不支持发布的文件格式（{Path(fname).suffix.lower() or '无扩展名'}）"
            )
        max_b = min(_ac.generated_max_bytes(active.artifact), max(0, int(publish_limits.max_single_bytes)))
        by_src = {sp: m for (sp, _), m in (same_run_ready or {}).items()}
        sess_srcs = {sp for sp, _ in (session_ready or {})}
        async with _open_publishable_file(ws, cap, ws_path, max_bytes=max_b) as readable:
            checks = [DeliveryCheck.model_validate(raw) for raw in (run.task_list or {}).get("delivery_checks", []) if raw["path"] == ws_path]
            stat = await asyncio.to_thread(_as.hash_local_file, readable)
            verifier = verifier or DeliveryVerifier()
            facts = await verifier.measure(ws, ws_path, readable, stat, checks, sandbox=cap is not None and cap.manager is not None)

            def verified(item: dict[str, Any]) -> dict[str, Any]:
                verifier.failures.pop(ws_path, None)
                verifier.published[ws_path] = facts
                return {**item, "sha256": stat[1], "measurements": facts}

            if (prior_sources and prior_digests and source_path in prior_sources) or source_path in by_src or source_path in sess_srcs:
                if same_run_ready and (source_path, stat[1]) in same_run_ready:
                    return verified(same_run_ready[(source_path, stat[1])]), True, stat[1], None
                if session_ready and (source_path, stat[1]) in session_ready:
                    return verified(session_ready[(source_path, stat[1])]), True, stat[1], None
                if reuse_on_drift and source_path in by_src:
                    if checks:
                        raise ValueError("已发布版本与当前文件不一致，无法复用验收结果")
                    return dict(by_src[source_path]), True, None, None
                if prior_digests and (source_path, stat[1]) in prior_digests:
                    return None, False, stat[1], None
            skw: dict[str, Any] = {
                "publish_ready": publish_ready,
                "replace_pending": replace_pending,
                "visibility": ArtifactVisibility.DELIVERABLE,
                "source_path": source_path,
                "action_id": action_id,
                "checkpoint_id": checkpoint_id,
                "expected_lease_epoch": int(getattr(run, "lease_epoch", 0) or 0),
                "precomputed_stat": stat,
                "max_single_bytes": publish_limits.max_single_bytes,
                "max_total_bytes": publish_limits.max_total_bytes,
                "max_file_count": publish_limits.max_file_count,
                "settings": active.artifact,
            }
            art = await _as.stage_generated_artifact_from_path(sessions, run.id, run.owner_id, lease_token, delivery_name, readable, **skw)
        meta = {
            "artifact_id": art.id,
            "filename": art.filename,
            "media_type": art.media_type,
            "byte_size": int(art.byte_size or 0),
            "visibility": art.visibility or ArtifactVisibility.DELIVERABLE.value,
            "source_path": art.source_path,
        }
        return verified(meta), False, art.sha256, None
    except (_ac.ArtifactValidationError, _ac.ArtifactQuotaExceededError, ValueError) as exc:
        r = str(exc)
        if not reuse_on_drift and "同名生成文件内容冲突" in r:
            r = f"{r}（本轮已发布过同名交付物，如需发布更新版本请另存为新文件名后重试）"
        return None, False, None, r
    except (FileNotFoundError, IsADirectoryError, PermissionError, OSError, _sm.SandboxExecutionError) as exc:
        return None, False, None, f"读取工作区文件失败（{type(exc).__name__}）"
    except Exception as exc:
        if not catch_unexpected:
            raise
        logger.opt(exception=exc).error("自动发布交付物异常 run_id={} path={} err={}", run.id, ws_path, type(exc).__name__)
        return None, False, None, "交付物持久化异常，请稍后重试"


async def commit_completed_isolated_workspace_outputs(
    sessions: async_sessionmaker[AsyncSession],
    run_id: str,
    *,
    expected_checkpoint_id: str | None = None,
    declared_output_paths: Sequence[str] = (),
    workspace_or_caps: Workspace | _sw.SandboxWorkspaceCapability | Sequence[AbstractCapability[Any]] | None = None,
    attempt: AttemptRef | None = None,
    settings: AppSettings | None = None,
    conflict_policy: Literal["save_conflict_copy", "reject"] = "save_conflict_copy",
    expected_lease_epoch: int | None = None,
) -> _sm.IsolatedWorkspaceCommitResult | None:
    cap = _extract_ws_cap(workspace_or_caps)
    ckw: dict[str, Any] = {
        "manager": cap.manager if cap is not None else None,
        "expected_checkpoint_id": expected_checkpoint_id,
        "declared_output_paths": declared_output_paths,
        "attempt": attempt,
        "settings": settings,
        "conflict_policy": conflict_policy,
        "expected_lease_epoch": expected_lease_epoch,
    }
    return await _sw.commit_isolated_run_deliverables_to_parent(sessions, run_id, **ckw)


async def publish_workspace_output_deliverables(
    sessions: async_sessionmaker[AsyncSession],
    run: AgentRun,
    lease_token: str,
    workspace_or_caps: Workspace | _sw.SandboxWorkspaceCapability | Sequence[AbstractCapability[Any]] | None,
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
    if is_readonly_workspace_run(run) or not lease_token:
        return []
    ws: Workspace | None = None if (not isinstance(workspace_or_caps, Workspace) or isinstance(workspace_or_caps, ReadOnlyWorkspace)) else workspace_or_caps
    cap: _sw.SandboxWorkspaceCapability | None = None
    if ws is None and (raw_cap := _extract_ws_cap(workspace_or_caps)) is not None:
        reattach = bool(fail_on_unrecoverable and (int(run.tool_call_count or 0) > 0 or expected_output_written))
        if raw_cap.is_writable and (raw_cap.was_acquired or (reattach and raw_cap.is_persistent)):
            ws, cap = raw_cap.workspace, raw_cap
        elif fail_on_unrecoverable and expected_output_written and raw_cap.is_writable and not raw_cap.was_acquired and not raw_cap.is_persistent:
            raise UnrecoverableWorkspaceDeliverableError("临时工作区在故障转移中已丢失，无法恢复 /workspace/output/ 交付物")
    if ws is None:
        return []
    files: list[FileEntry] = []
    await _collect_output_files(ws, WORKSPACE_OUTPUT_DIR, files, fail_on_error=fail_on_unrecoverable)
    if not files:
        return []
    prior_digests: set[tuple[str, str]] = set()
    try:
        async with sessions() as db:
            prior_digests = await _as.list_published_deliverable_digests(
                db,
                owner_id=run.owner_id,
                session_id=run.session_id,
                space_id=run.space_id,
                thread_id=run.thread_id,
                exclude_run_id=run.id,
                isolated_workspace=run.parent_run_id is not None and run.workspace_mode == AgentWorkspaceMode.ISOLATED.value,
            )
    except Exception as exc:
        logger.opt(exception=exc).warning("查询历史交付物摘要失败，跳过跨轮去重 run_id={} err={}", run.id, type(exc).__name__)
    active, prefix = settings or AppSettings(), f"{WORKSPACE_OUTPUT_DIR}/"
    try:
        same_run_ready, limits = await _load_publish_state(sessions, run, active, policy_facts=policy_facts)
    except Exception as exc:
        logger.opt(exception=exc).error("查询交付配额或租户策略失败，停止新增发布 run_id={} err={}", run.id, type(exc).__name__)
        if skipped_out is not None:
            skipped_out.extend(
                {
                    "path": e.path,
                    "filename": e.name,
                    "byte_size": int(e.size or 0),
                    "classification": "skippable",
                    "reason": "无法确认当前交付物已使用配额或租户策略，已停止新增发布",
                }
                for e in files
                if e.path.startswith(prefix)
            )
        return []
    prior_sources, used, published = {sp for sp, _ in prior_digests}, set(), []
    for e in files:
        if e.path.startswith(prefix):
            rel = e.path[len(prefix) :]
            item, _, _, err = await _try_publish_file(
                sessions,
                run,
                lease_token,
                ws,
                cap,
                ws_path=e.path,
                source_path=f"output/{rel}",
                delivery_name=_unique_delivery_name(rel, used),
                known_size=e.size,
                active=active,
                publish_limits=limits,
                publish_ready=publish_ready,
                replace_pending=replace_pending,
                checkpoint_id=checkpoint_id,
                prior_sources=prior_sources,
                prior_digests=prior_digests,
                same_run_ready=same_run_ready,
                catch_unexpected=True,
                verifier=cap.verifier if isinstance(cap, _DeliveryWorkspace) else None,
            )
            if err is not None and skipped_out is not None:
                skipped_out.append({"path": e.path, "filename": e.name, "byte_size": int(e.size or 0), "reason": err, "classification": "skippable"})
            elif err is None and item is not None:
                published.append(item)
    return published


class _DeleteWorkspaceFileArgs(BaseModel):
    path: str = Field(description="相对于 /workspace 的待删除文件路径（不允许目录或 /input、/skills 路径）")


class _MoveWorkspaceFileArgs(BaseModel):
    source_path: str = Field(description="相对于 /workspace 的源文件路径")
    destination_path: str = Field(description="相对于 /workspace 的目标文件路径（自动创建父目录）")
    overwrite: bool = Field(default=False, description="为 True 时允许覆盖已存在的目标文件；为 False 时拒绝")


class _PresentFilesArgs(BaseModel):
    paths: list[str] = Field(min_length=1, max_length=MAX_AUTO_PUBLISH_DELIVERABLES, description="/workspace 下的文件路径列表，支持绝对路径和相对路径。")


async def _run_ws_op(
    ctx: _tb.ToolContext,
    mgr: _sl.SandboxSessionManager,
    shared_cap: _sw.SandboxWorkspaceCapability | None,
    missing_msg: str,
    op: Callable[[Workspace], Awaitable[str]],
) -> str:
    if shared_cap is not None:
        async with ctx.sessions() as db:
            await ctx.require_active(db, enabled=lambda cur: cur.id == ctx.run_id)
        ws = shared_cap.workspace
    else:
        ws = (await _acquire_workspace_ctx(ctx, ctx.sandbox_manager or mgr))[1]
    try:
        return await op(ws)
    except (FileNotFoundError, WorkspaceReadOnlyError, ValueError) as exc:
        raise ModelRetry(missing_msg if isinstance(exc, FileNotFoundError) else str(exc)) from None


def delete_workspace_file_tool(context: _tb.ToolContext, *, shared_capability: _sw.SandboxWorkspaceCapability | None = None) -> Tool[Any]:
    mgr = context.require_sandbox_manager()

    async def delete_workspace_file(ctx: _tb.ToolContext, args: dict[str, Any]) -> str:
        rel, ws_path = (r := _resolve_writable_relpath(args["path"])), f"/workspace/{r}"

        async def _op(ws: Workspace) -> str:
            if (await ws.stat(ws_path)).is_dir:
                raise ModelRetry(f"不支持删除目录：{rel}")
            await ws.remove(ws_path)
            return json.dumps({"deleted": True, "path": rel, "workspace_path": ws_path}, ensure_ascii=False)

        return await _run_ws_op(ctx, mgr, shared_capability, f"工作区文件不存在：{rel}", _op)

    return _tb.make_native_tool(
        name="delete_workspace_file",
        description="删除会话沙箱 /workspace 内的单个工作文件（不支持目录，拒绝操作 /input 与 /skills）。",
        handler=delete_workspace_file,
        args_model=_DeleteWorkspaceFileArgs,
        base_context=context,
    )


def move_workspace_file_tool(context: _tb.ToolContext, *, shared_capability: _sw.SandboxWorkspaceCapability | None = None) -> Tool[Any]:
    mgr = context.require_sandbox_manager()

    async def move_workspace_file(ctx: _tb.ToolContext, args: dict[str, Any]) -> str:
        src_rel, dst_rel = _resolve_writable_relpath(args["source_path"]), _resolve_writable_relpath(args["destination_path"])
        src_ws, dst_ws, overwrite = f"/workspace/{src_rel}", f"/workspace/{dst_rel}", bool(args["overwrite"])

        async def _op(ws: Workspace) -> str:
            if (st := await ws.stat(src_ws)).is_dir:
                raise ModelRetry(f"不支持移动目录：{src_rel}")
            if not overwrite and await ws.exists(dst_ws):
                raise ModelRetry(f"目标文件已存在：{dst_rel}（如需覆盖请传 overwrite=True）")
            await ws.move(src_ws, dst_ws)
            out = {
                "moved": True,
                "source_path": src_rel,
                "source_workspace_path": src_ws,
                "destination_path": dst_rel,
                "destination_workspace_path": dst_ws,
                "byte_size": int(st.size or 0),
                "overwrite": overwrite,
                **({"output_path": dst_rel} if dst_rel.startswith("output/") else {}),
            }
            return json.dumps(out, ensure_ascii=False)

        return await _run_ws_op(ctx, mgr, shared_capability, f"工作区源文件不存在：{src_rel}", _op)

    return _tb.make_native_tool(
        name="move_workspace_file",
        description="在会话沙箱 /workspace 内移动或重命名单个文件（拒绝操作 /input 与 /skills；默认 overwrite=False）。",
        handler=move_workspace_file,
        args_model=_MoveWorkspaceFileArgs,
        base_context=context,
    )


def present_files_tool(context: _tb.ToolContext, *, shared_capability: _sw.SandboxWorkspaceCapability | None = None) -> Tool[Any]:
    mgr = context.require_sandbox_manager()
    verifier = shared_capability.verifier if isinstance(shared_capability, _DeliveryWorkspace) else DeliveryVerifier()

    async def present_files(ctx: _tb.ToolContext, args: dict[str, Any]) -> str:
        if shared_capability is None:
            run, ws, cap = await _acquire_workspace_ctx(ctx, ctx.sandbox_manager or mgr)
        else:
            async with ctx.sessions() as db:
                run = await ctx.require_active(db, enabled=lambda cur: cur.id == ctx.run_id)
            ws, cap = shared_capability.workspace, shared_capability
        if is_readonly_workspace_run(run):
            raise ModelRetry("当前工作区为只读模式，无法发布交付文件")
        ready, limits = await _load_publish_state(ctx.sessions, run, ctx.settings, authorized_invocation=ctx.runtime.authorized_invocation)
        session_ready: dict[tuple[str, str], dict[str, Any]] = {}
        if run.session_id and run.workspace_mode != AgentWorkspaceMode.ISOLATED.value:
            async with ctx.sessions() as db:
                session_ready = await _as.list_session_ready_deliverables_by_source(db, session_id=run.session_id, owner_id=run.owner_id, exclude_run_id=run.id)
        seen, used, published, failed = set(), set(), [], []
        for raw_path in args.get("paths") or []:
            try:
                rel = _resolve_writable_relpath(raw_path)
            except ModelRetry as exc:
                failed.append({"path": str(raw_path), "reason": str(exc)})
                continue
            if rel in seen:
                continue
            seen.add(rel)
            ws_path, entry, err = f"/workspace/{rel}", None, None
            try:
                entry = await ws.stat(ws_path)
                err = f"不支持发布目录：{rel}" if entry.is_dir else None
            except WorkspaceReadOnlyError as exc:
                raise ModelRetry(str(exc)) from None
            except (FileNotFoundError, PermissionError, OSError, _sm.SandboxExecutionError, ValueError) as exc:
                err = f"工作区文件不存在：{rel}" if isinstance(exc, FileNotFoundError) else f"读取文件元信息失败：{exc}"
            if err is not None:
                failed.append({"path": ws_path, "reason": err})
                continue
            item, reused, sha, err = await _try_publish_file(
                ctx.sessions,
                run,
                ctx.lease_token,
                ws,
                cap,
                ws_path=ws_path,
                source_path=rel,
                delivery_name=_unique_delivery_name(rel[7:] if rel.startswith("output/") else rel, used),
                known_size=entry.size if entry is not None else None,
                active=ctx.settings,
                publish_limits=limits,
                action_id=ctx.runtime.action_id or ctx.active_call_id,
                same_run_ready=ready,
                session_ready=session_ready,
                reuse_on_drift=False,
                verifier=verifier,
            )
            if err is not None:
                failed.append({"path": ws_path, "reason": err})
            elif item is not None:
                if not reused and sha:
                    ready[(rel, sha)] = item
                published.append({**item, "workspace_path": ws_path})
        if not published and failed:
            raise ModelRetry("交付文件发布失败：" + "；".join(f"{it['path']}: {it['reason']}" for it in failed))
        result: dict[str, Any] = {"published": published, "failed": failed}
        counts = [item["measurements"]["han_characters"] for item in published if "han_characters" in item["measurements"]]
        if counts:
            result["text_totals"] = {"files": len(counts), "han_characters": sum(counts)}
        return json.dumps(result, ensure_ascii=False)

    return _tb.make_native_tool(
        name="present_files",
        description=_PRESENT_FILES_DESCRIPTION,
        handler=present_files,
        args_model=_PresentFilesArgs,
        base_context=context,
    )


def _edit_failure_hint(message: str, args: dict[str, Any], raw: bytes) -> str:
    match = re.match(r"(?:replacement (\d+)|old_text) (?:not found|found \d+ times) in ", message)
    if not match:
        return ""
    index = int(match[1] or 1)
    edits = args.get("replacements")
    old = edits[index - 1].old_text if edits else args["old_text"]
    version = hashlib.sha256(raw).hexdigest()[:12]
    trace.get_current_span().set_attributes({"yp.file.failed_replacement": index, "yp.file.hash": version})
    # 仅返回原文件定位信息，正文读取仍走 read_file 的授权路径。
    anchors = [line.strip()[:60] for line in old.splitlines() if line.strip()][:3]
    hits = []
    for number, line in enumerate(raw.decode("utf-8", "replace").splitlines(), 1):
        if any(anchor in line for anchor in anchors):
            hits.append(number)
            if len(hits) == 3:
                break
    location = f" Candidate original lines: {hits}." if hits else ""
    return f" Failed replacement {index}. Original hash:{version}.{location} Read the affected range before retrying."


class _WorkspaceFileSystemToolset(FileSystemToolset[Any]):
    async def get_tools(self, ctx: RunContext[Any]) -> dict[str, ToolsetTool[Any]]:
        tools = await super().get_tools(ctx)
        if (wt := tools.get("write_file")) is not None and wt.tool_def.description and "missing parent" not in wt.tool_def.description.lower():
            first, sep, rest = wt.tool_def.description.partition("\n")
            desc = f"{first.rstrip('.')} (missing parent directories are created automatically).{sep}{rest}"
            tools["write_file"] = replace(wt, tool_def=replace(wt.tool_def, description=desc))
        if edit := tools.get("edit_file"):
            # 出站只展示 SDK 的有序批量形式，保留原生校验器以恢复已规划的单次替换。
            schema = edit.tool_def.parameters_json_schema
            props = schema["properties"]
            array = next(option for option in props["replacements"]["anyOf"] if option.get("type") == "array")
            batch = {
                **schema,
                "properties": {"path": props["path"], "expected_hash": props["expected_hash"], "replacements": {**array, "minItems": 1}},
                "required": ["path", "replacements"],
            }
            definition = replace(
                edit.tool_def,
                parameters_json_schema=batch,
                description="Apply one or more exact replacements to a file in order. Each old_text must match exactly once. All replacements commit together.",
            )
            tools["edit_file"] = replace(edit, tool_def=definition)
        return tools

    async def call_tool(self, name: str, tool_args: dict[str, Any], ctx: RunContext[Any], tool: ToolsetTool[Any]) -> Any:
        if name not in ("write_file", "edit_file", "file_info"):
            return await super().call_tool(name, tool_args, ctx, tool)
        reads: list[bytes] = []
        written: list[bytes] = []
        with _sw.observe_file_io(reads.append, written.append):
            try:
                result = await self._write_with_parents(name, tool_args, ctx, tool)
            except ModelRetry as exc:
                if name == "edit_file" and reads and (hint := _edit_failure_hint(exc.message, tool_args, reads[0])):
                    raise ModelRetry(exc.message + hint) from exc.__cause__
                raise
        data = reads if name == "file_info" and "binary: False" in result else written
        if not data:
            return result
        text = data[-1].decode("utf-8", errors="replace")
        han = sum(match.end() - match.start() for match in HAN_RUN.finditer(text))
        span = trace.get_current_span()
        span.set_attributes({"yp.file.chars": len(text), "yp.file.han_chars": han, "yp.file.bytes": len(data[-1])})
        if name == "edit_file":
            edits = tool_args.get("replacements") or [Replacement(old_text=tool_args["old_text"], new_text=tool_args["new_text"])]
            new_chars = sum(len(edit.new_text) for edit in edits)
            span.set_attributes(
                {
                    "yp.file.replacements": len(edits),
                    "yp.file.new_chars": new_chars,
                    "yp.file.delta_chars": new_chars - sum(len(edit.old_text) for edit in edits),
                }
            )
            span.set_attribute("yp.file.args_format", "batch" if tool_args.get("replacements") else "legacy")
            result = f"{result} Replacements: {len(edits)}."
        if name in ("edit_file", "file_info"):
            result = f"{result} File total: {len(text)} chars."
        return f"{result} {han} Han characters (U+4E00–U+9FFF)."

    async def _write_with_parents(self, name: str, tool_args: dict[str, Any], ctx: RunContext[Any], tool: ToolsetTool[Any]) -> Any:
        try:
            return await super().call_tool(name, tool_args, ctx, tool)
        except ModelRetry as exc:
            if (
                name != "write_file"
                or not isinstance(exc.__cause__, FileNotFoundError)
                or ctx.workspace is None
                or not (exc.message or "").startswith("Parent directory ")
                or not isinstance(raw := tool_args.get("path"), str)
                or not raw.strip()
            ):
                raise
            paths = ctx.workspace.paths
            if not (parent := paths.dirname(paths.normpath(raw))) or parent in (".", paths.sep):
                raise
            if (mk := (await super().get_tools(ctx)).get("create_directory")) is not None:
                await super().call_tool("create_directory", {"path": parent}, ctx, mk)
            else:
                await self.create_directory(parent, workspace=ctx.workspace)
            return await super().call_tool(name, tool_args, ctx, tool)


@dataclass
class _WorkspaceFileSystem(FileSystem[Any]):
    async def before_model_request(self, ctx: RunContext[Any], request_context: ModelRequestContext) -> ModelRequestContext:
        for tool in request_context.model_request_parameters.function_tools:
            if tool.name == "edit_file":
                schema = tool.parameters_json_schema
                digest = hashlib.sha256(json.dumps(schema, sort_keys=True).encode()).hexdigest()
                trace.get_current_span().set_attributes({"yp.edit.schema_sha256": digest, "yp.edit.fields": sorted(schema["properties"])})
        return request_context

    async def on_tool_validate_error(
        self, ctx: RunContext[Any], *, call: ToolCallPart, tool_def: SDKToolDefinition, args: str | dict[str, Any], error: ValidationError | ModelRetry
    ) -> dict[str, Any]:
        if call.tool_name in ("edit_file", "write_file") and isinstance(error, ValidationError):
            raise format_pydantic_validation_error(error) from error
        raise error

    def _file_system_toolset(self) -> FileSystemToolset[Any]:
        (ts := super()._file_system_toolset()).__class__ = _WorkspaceFileSystemToolset
        return ts


class WorkspaceToolSource:
    catalog_entries = _FS_ENTRIES

    @staticmethod
    def _enabled(run: AgentRun, context: _tb.ToolSourceContext) -> bool:
        return _tb.supports_tools(context.model) and (
            (run.session_id is not None or run.space_id is not None)
            or (context.settings.code_sandbox.enabled and _et.BuiltinCapability.CODE_EXECUTION.value in (run.agent_builtin_capabilities or ()))
        )

    async def _resolve_ws(
        self, db: AsyncSession, run: AgentRun, *, context: _tb.ToolSourceContext
    ) -> tuple[_sm.MountPlan, _sw.SandboxWorkspaceCapability | None]:
        if isinstance(cached := context.cache.get(key := f"ws_ctx:{run.id}"), tuple):
            return cached
        dws = context.policy_facts.delegation_workspace_mode if context.policy_facts is not None else None
        chain = await _sl.resolve_sandbox_scope_chain_from_db(db, run, delegation_workspace_mode=dws)
        plan, cap = resolve_tool_mount_plan(run, context=context, scope=chain[-1]), None
        if context.sandbox_manager is not None:
            base_c = resolve_effective_sandbox_constraints(settings=context.settings, run=run, policy_facts=context.policy_facts)

            def _live() -> _sm.SandboxExecutionConstraints | None:
                act = _tb.active_tool_context()
                return (
                    None
                    if (act is None or act.runtime.authorized_invocation is None)
                    else resolve_effective_sandbox_constraints(
                        settings=act.settings, run=run, authorized_invocation=act.runtime.authorized_invocation, policy_facts=context.policy_facts
                    )
                )

            bkw: dict[str, Any] = {
                "manager": context.sandbox_manager,
                "sessions": context.sessions,
                "run": run,
                "settings": context.settings,
                "delegation_workspace_mode": dws,
                "mount_plan": plan,
                "scope": chain[-1],
                "ancestor_scopes": chain[:-1],
                "base_constraints": base_c,
                "runtime_constraints_provider": _live,
            }
            backend = _sw.SandboxWorkspaceBackend(**bkw)
            wrapped = _sw.wrap_run_workspace(
                backend, readonly=plan.workspace_mount.read_only, skill_path_authority=await _sw.resolve_run_skill_path_authority(db, run)
            )
            cap = _DeliveryWorkspace(wrapped, backend=backend, sessions=context.sessions, run_id=run.id)
        context.cache[key] = (plan, cap)
        return plan, cap

    async def capabilities(self, db: AsyncSession, run: AgentRun, *, context: _tb.ToolSourceContext) -> Sequence[AbstractCapability[Any]]:
        if not self._enabled(run, context) or context.sandbox_manager is None or (res := await self._resolve_ws(db, run, context=context))[1] is None:
            return ()
        media_b = _sm.MAX_WORKSPACE_IMAGE_BYTES if ModelCapability.VISION in effective_capabilities(context.model) else 1
        fs_kw: dict[str, Any] = {
            "root_dir": "/",
            "tools": _NATIVE_FS_TOOL_NAMES,
            "allowed_patterns": _WORKSPACE_ALLOWED_PATTERNS,
            "read_only_patterns": _WORKSPACE_READONLY_PATTERNS,
            "read_only": res[0].workspace_mount.read_only,
            "content_hashes": True,
            "max_read_lines": 2000,
            "max_read_chars": 32_000,
            "max_line_chars": 2000,
            "max_retries": 5,
            "max_media_bytes": media_b,
            "max_find_results": 500,
            "max_search_results": 200,
        }
        return (res[1], _WorkspaceFileSystem(**fs_kw))

    async def specs(self, db: AsyncSession, run: AgentRun, *, context: _tb.ToolSourceContext) -> Sequence[_tb.ToolSpec]:
        if not self._enabled(run, context):
            return ()
        plan, ws_cap = await self._resolve_ws(db, run, context=context)

        def _spec(
            e: _tb.ToolCatalogEntry, eff: _et.ToolEffect, factory: Any = None, rtype: str = "workspace", cap: Capability | None = None, req: bool = True
        ) -> _tb.ToolSpec:
            rec = _et.RecoveryPolicy.SAFE if eff == _et.ToolEffect.READ else _et.RecoveryPolicy.IDEMPOTENT
            defn = ToolDefinition(
                name=e.model_name,
                effect=eff,
                recovery=rec,
                display_name=e.display_name,
                prompt_group=e.prompt_group,
                uses_execution_slot=False,
                action_domain=_et.ToolActionDomain.EPHEMERAL_SANDBOX,
                capability=cap,
            )
            return _tb.build_tool_spec(
                defn,
                factory=factory,
                enabled=lambda c: c.id == run.id,
                run=run,
                facts=context.policy_facts,
                resource_type=rtype,
                resource_id=run.id,
                require_active_on_resolve=req,
            )

        r_eff, w_eff = _et.ToolEffect.READ, _et.ToolEffect.WRITE
        specs = [_spec(e, r_eff, req=False) for e in _FS_ENTRIES[:5]]
        return (
            tuple(specs)
            if not plan.allow_workspace_write_tools
            else (
                *specs,
                *(_spec(e, w_eff, req=False) for e in _FS_ENTRIES[5:8]),
                _spec(_FS_ENTRIES[8], w_eff, lambda ctx, _c=ws_cap: delete_workspace_file_tool(ctx, shared_capability=_c)),
                _spec(_FS_ENTRIES[9], w_eff, lambda ctx, _c=ws_cap: move_workspace_file_tool(ctx, shared_capability=_c)),
                _spec(
                    _FS_ENTRIES[10],
                    w_eff,
                    lambda ctx: present_files_tool(ctx, shared_capability=ws_cap),
                    "artifact",
                    artifact_capability(_et.CapabilityOperation.PUBLISH),
                ),
            )
        )
