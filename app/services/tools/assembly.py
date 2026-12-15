import asyncio
from collections.abc import Mapping, Sequence
from dataclasses import replace
import re
from typing import Any

from loguru import logger
from pydantic_ai.capabilities import AbstractCapability, ToolSearchFunc
from pydantic_ai.tools import RunContext, Tool, ToolDefinition
from pydantic_ai.toolsets import AbstractToolset, FunctionToolset
from pydantic_ai_harness import AskUser, Planning
from pydantic_ai_harness.ask_user import TOOL_NAME as ASK_USER_TOOL_NAME
from pydantic_ai_harness.planning import PlanItem, TaskStatus
from pydantic_ai_harness.tool_output_limits import Band, Spill, ToolOutputLimits, Truncate, WorkspaceOverflowStore
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from app.core.enums.run import RunCallKind, TaskItemStatus
from app.core.enums.tool import RecoveryPolicy, ToolEffect, ToolSchemaMode
from app.core.settings import AppSettings
from app.models.provider import ModelCatalog
from app.models.run import AgentRun
from app.services.runs.events import persist_run_task_list
from app.services.runs.streaming.bus import notify_run_event
from app.services.sandbox.sessions import SandboxSessionManager
from app.services.sandbox.workspace import SandboxWorkspaceCapability
from app.services.tools.builtin.code_execution import CodeExecutionToolSource
from app.services.tools.builtin.workspace import WorkspaceToolSource
from app.services.tools.registry import (
    RESERVED_TOOL_NAMES,
    CapabilityToolSource,
    ExtraToolsetSource,
    ResolvedToolset,
    RunSessionCloseAware,
    ToolCatalogEntry,
    ToolRegistry,
    ToolResolver,
    ToolSearchMetadata,
    ToolSource,
    ToolSourceContext,
    ToolSpec,
    iter_builtin_tool_sources,
    iter_tool_sources,
    register_builtin_tool_source,
    register_catalog_entry,
    reserved_tool_names,
    resolve_run_access_tier,
    supports_tools,
)

STATIC_DYNAMIC_TOOL_THRESHOLD = 20
TOOL_OUTPUT_SPILL_OVER_TOKENS = 10_000
TOOL_OUTPUT_SPILL_PREVIEW_CHARS = 3_000
TOOL_OUTPUT_FALLBACK_TRUNCATE_CHARS = 32_000
DEFAULT_TOOL_MAX_RETRIES = 100


class _TruncateOnlyToolOutputLimits(ToolOutputLimits[Any]):
    """无独立可写工作区时仅做有界截断，不向模型暴露无底层存储支撑的 read_tool_result 工具。"""

    def get_toolset(self) -> None:
        return None


def _build_tool_output_limits(capabilities: Sequence[AbstractCapability[Any]]) -> ToolOutputLimits[Any]:
    has_writable_workspace = any(
        isinstance(cap, SandboxWorkspaceCapability) and cap.is_writable for cap in capabilities
    )
    if has_writable_workspace:
        return ToolOutputLimits(
            over_tokens=True,
            bands=[
                Band(
                    over=TOOL_OUTPUT_SPILL_OVER_TOKENS,
                    action=Spill(
                        preview_chars=TOOL_OUTPUT_SPILL_PREVIEW_CHARS,
                        then=Truncate(max_chars=TOOL_OUTPUT_FALLBACK_TRUNCATE_CHARS),
                    ),
                )
            ],
            per_tool={"read_file": ()},
            store=WorkspaceOverflowStore(),
        )
    return _TruncateOnlyToolOutputLimits(
        over_tokens=True,
        bands=[
            Band(
                over=TOOL_OUTPUT_SPILL_OVER_TOKENS,
                action=Truncate(max_chars=TOOL_OUTPUT_FALLBACK_TRUNCATE_CHARS),
            )
        ],
        per_tool={"read_file": ()},
    )


TOOL_SEARCH_CATALOG_ENTRY = ToolCatalogEntry(
    model_name="search_tools",
    display_name="按需加载工具",
    description="在本轮授权集合内按需检索并加载 MCP 工具参数结构",
    tier="system",
    prompt_group="progressive_loading",
)


def _cjk_search_score(query: str, fields: Sequence[str]) -> int:
    normalized = query.strip().casefold()
    if normalized == "*":
        return 1
    if not normalized:
        return 0
    content = " ".join(fields).casefold()
    exact = 10000 if any(normalized == value.casefold() for value in fields[:4] if value) else 0
    terms = re.findall(r"[a-z0-9_]+|[\u3400-\u9fff]+", normalized)
    score = sum(100 for term in terms if term in content)
    for term in terms:
        if len(term) > 2 and re.fullmatch(r"[\u3400-\u9fff]+", term):
            score += sum(1 for index in range(len(term) - 1) if term[index : index + 2] in content)
    return exact + score


def make_cjk_tool_search(tool_specs: Mapping[str, ToolSpec]) -> ToolSearchFunc[Any]:
    """原生 ToolSearch 自定义策略：支持精确名、英文词元、中文二元组与 '*' 通配。"""

    def search_tools(ctx: RunContext[Any], queries: Sequence[str], tools: Sequence[ToolDefinition]) -> list[str]:
        discovered = getattr(ctx, "discovered_tool_names", frozenset())
        scored: list[tuple[bool, int, str]] = []
        for tool_def in tools:
            spec = tool_specs.get(tool_def.name)
            meta = spec.search_metadata if spec is not None and spec.search_metadata is not None else ToolSearchMetadata()
            display = (spec.display_name or tool_def.name) if spec is not None else tool_def.name
            raw_name = meta.raw_name or meta.remote_name or tool_def.name
            fields = (tool_def.name, raw_name, display, meta.remote_name, tool_def.description or "")
            score = sum(_cjk_search_score(query, fields) for query in queries)
            if score > 0:
                scored.append((tool_def.name in discovered, -score, tool_def.name))
        scored.sort()
        return [name for _, _, name in scored]

    return search_tools


_PLANNING_TOOL_NAMES: tuple[str, ...] = (
    "write_plan",
    "read_plan",
    "add_task",
    "update_task_status",
    "update_task_statuses",
    "remove_task",
)
_PLAN_TO_PUBLIC_STATUS: dict[TaskStatus, str] = {
    TaskStatus.pending: TaskItemStatus.PENDING.value,
    TaskStatus.in_progress: TaskItemStatus.IN_PROGRESS.value,
    TaskStatus.completed: TaskItemStatus.COMPLETED.value,
    TaskStatus.cancelled: TaskItemStatus.SKIPPED.value,
    TaskStatus.blocked: TaskItemStatus.PENDING.value,
}
_PUBLIC_TO_PLAN_STATUS: dict[str, TaskStatus] = {
    TaskItemStatus.PENDING.value: TaskStatus.pending,
    TaskItemStatus.IN_PROGRESS.value: TaskStatus.in_progress,
    TaskItemStatus.COMPLETED.value: TaskStatus.completed,
    TaskItemStatus.SKIPPED.value: TaskStatus.cancelled,
    TaskItemStatus.FAILED.value: TaskStatus.pending,
}


class RunPlanStore:
    """基于原生 PlanStore 协议的运行任务清单持久化适配器，直接同步至 AgentRun.task_list 并广播实时状态。"""

    def __init__(
        self,
        sessions: async_sessionmaker[AsyncSession],
        run_id: str,
        lease_token: str,
        *,
        initial_snapshot: dict[str, Any] | None = None,
        redis_enabled: bool = False,
    ) -> None:
        self._sessions = sessions
        self._run_id = run_id
        self._lease_token = lease_token
        self._redis_enabled = redis_enabled
        self._revision = int(initial_snapshot.get("revision") or 0) if isinstance(initial_snapshot, dict) else 0
        self._items: list[PlanItem] = self._hydrate(initial_snapshot)
        # 单 Run 进程内串行锁：防止同一轮模型并发调用 update_task_status 等计划工具时乱序覆盖 revision / task_list。
        self._lock = asyncio.Lock()

    @staticmethod
    def _hydrate(snapshot: dict[str, Any] | None) -> list[PlanItem]:
        if not isinstance(snapshot, dict) or not isinstance(snapshot.get("items"), list):
            return []
        result: list[PlanItem] = []
        for idx, raw in enumerate(snapshot["items"], start=1):
            if not isinstance(raw, dict):
                continue
            item_id = str(raw.get("id") or idx).strip() or str(idx)
            title = str(raw.get("title") or "").strip()
            if not title:
                continue
            status = _PUBLIC_TO_PLAN_STATUS.get(str(raw.get("status") or ""), TaskStatus.pending)
            result.append(PlanItem(id=item_id, content=title, status=status))
        return result

    def hydrate_snapshot(self, snapshot: dict[str, Any] | None) -> None:
        if not isinstance(snapshot, dict):
            return
        self._revision = int(snapshot.get("revision") or self._revision)
        self._items = self._hydrate(snapshot)

    async def _persist(self) -> None:
        if not self._lease_token:
            return
        self._revision += 1
        snapshot = {
            "version": 1,
            "revision": self._revision,
            "items": [
                {"id": item.id, "title": item.content, "status": _PLAN_TO_PUBLIC_STATUS.get(item.status, TaskItemStatus.PENDING.value)}
                for item in self._items
            ],
        }
        async with self._sessions.begin() as db:
            await persist_run_task_list(db, self._run_id, self._lease_token, snapshot)
        await notify_run_event(self._run_id, redis_enabled=self._redis_enabled)

    async def get_items(self) -> list[PlanItem]:
        return [item.model_copy(deep=True) for item in self._items]

    async def set_items(self, items: list[PlanItem]) -> None:
        async with self._lock:
            self._items = [item.model_copy(deep=True) for item in items]
            await self._persist()

    async def get_item(self, item_id: str) -> PlanItem | None:
        item = next((entry for entry in self._items if entry.id == item_id), None)
        return None if item is None else item.model_copy(deep=True)

    async def add_item(self, item: PlanItem) -> PlanItem:
        async with self._lock:
            if any(existing.id == item.id for existing in self._items):
                raise ValueError(f"A step with id {item.id!r} is already in this plan.")
            stored = item.model_copy(deep=True)
            self._items.append(stored)
            await self._persist()
            return stored.model_copy(deep=True)

    async def update_item(
        self,
        item_id: str,
        *,
        content: str | None = None,
        status: TaskStatus | None = None,
        active_form: str | None = None,
        parent_id: str | None = None,
        depends_on: list[str] | None = None,
    ) -> PlanItem | None:
        async with self._lock:
            item = next((entry for entry in self._items if entry.id == item_id), None)
            if item is None:
                return None
            if content is not None:
                item.content = content
            if status is not None:
                item.status = status
            if active_form is not None:
                item.active_form = active_form
            if parent_id is not None:
                item.parent_id = parent_id
            if depends_on is not None:
                item.depends_on = list(depends_on)
            await self._persist()
            return item.model_copy(deep=True)

    async def remove_item(self, item_id: str) -> bool:
        async with self._lock:
            for index, item in enumerate(self._items):
                if item.id == item_id:
                    self._items.pop(index)
                    await self._persist()
                    return True
            return False


PLANNING_TOOL_DESCRIPTIONS: dict[str, str] = {
    "write_plan": (
        "创建或整体替换当前运行的结构化任务清单。适用于 3 步及以上的多阶段工作、多源调研或多项待办"
        "（单一简单动作或纯问答无需调用）。每次调用均须传入完整有序的步骤列表（含未变更、已完成或已跳过的步骤），"
        "确保同一时刻仅 1 个步骤为 in_progress；在开始多步任务前首先调用，每步用简洁动宾短语写明具体可验证的动作。"
    ),
    "read_plan": (
        "读取当前任务清单的全部步骤（含步骤 id、内容、状态）及完成度摘要。"
        "在进行单步增删改前调用以确认最新步骤 id 与剩余工作。"
    ),
    "add_task": (
        "在不重写整张清单的前提下追加 1 个 pending 状态的新步骤（如执行途中新发现的排障或跟进项）。"
    ),
    "update_task_status": (
        "按步骤 id 实时更新单个步骤的状态。开始执行某步前设为 in_progress；"
        "仅在该步彻底完成且无未解报错时立即设为 completed（严禁攒批延迟更新，未完成或受阻时保持 in_progress）。"
    ),
    "update_task_statuses": (
        "在一次调用中原子更新多个步骤的状态，最适合在刚完成上一步（设为 completed）的同时将下一步切换为 in_progress；"
        "请按实际先后顺序排列变更项。"
    ),
    "remove_task": (
        "按步骤 id 永久移除不再相关或误建的步骤；已完成的步骤应使用 update_task_status 标为 completed 而非删除。"
    ),
}


class _NativePlanningToolSource:
    catalog_entries: tuple[ToolCatalogEntry, ...] = (
        ToolCatalogEntry(
            model_name="write_plan",
            display_name="规划任务清单",
            description="在复杂多步骤任务中创建并实时同步结构化执行计划",
            tier="system",
            prompt_group="task_list",
        ),
    )

    async def capabilities(self, _db: AsyncSession, run: AgentRun, *, context: ToolSourceContext) -> Sequence[AbstractCapability[Any]]:
        if not supports_tools(context.model):
            return ()
        store = RunPlanStore(
            context.sessions,
            run.id,
            run.lease_token or "",
            initial_snapshot=run.task_list if isinstance(run.task_list, dict) else None,
            redis_enabled=context.settings.run.redis_enabled,
        )
        return (Planning(store=store, guidance="", descriptions=PLANNING_TOOL_DESCRIPTIONS),)

    async def specs(self, _db: AsyncSession, run: AgentRun, *, context: ToolSourceContext) -> Sequence[ToolSpec]:
        if not supports_tools(context.model):
            return ()
        return tuple(
            ToolSpec(
                name=tool_name,
                factory=None,
                enabled=lambda current: current.id == run.id,
                requires_approval=False,
                effect=ToolEffect.READ,
                recovery=RecoveryPolicy.SAFE,
                call_kind=RunCallKind.PLAN,
                display_name="任务计划",
                prompt_group="task_list",
                consumes_tool_budget=False,
                uses_execution_slot=False,
                control_plane=True,
                require_active_on_resolve=False,
            )
            for tool_name in _PLANNING_TOOL_NAMES
        )


class _NativeAskUserToolSource:
    catalog_entries: tuple[ToolCatalogEntry, ...] = (
        ToolCatalogEntry(
            model_name=ASK_USER_TOOL_NAME,
            display_name="向用户确认",
            description="在缺少关键决策时向用户发起结构化选项确认并挂起等待恢复",
            tier="system",
        ),
    )

    async def capabilities(self, _db: AsyncSession, run: AgentRun, *, context: ToolSourceContext) -> Sequence[AbstractCapability[Any]]:
        if run.automation_id is not None or not supports_tools(context.model):
            return ()
        return (AskUser(answerer=None),)

    async def specs(self, _db: AsyncSession, run: AgentRun, *, context: ToolSourceContext) -> Sequence[ToolSpec]:
        if run.automation_id is not None or not supports_tools(context.model):
            return ()
        return (
            ToolSpec(
                name=ASK_USER_TOOL_NAME,
                factory=None,
                enabled=lambda current: current.id == run.id,
                requires_approval=False,
                effect=ToolEffect.READ,
                recovery=RecoveryPolicy.SAFE,
                call_kind=RunCallKind.TOOL,
                display_name="向用户确认",
                consumes_tool_budget=False,
                uses_execution_slot=False,
                exclusive_scope="turn",
                require_active_on_resolve=False,
            ),
        )


def register_builtin_tool_sources() -> None:
    register_builtin_tool_source("workspace_files", WorkspaceToolSource())
    register_catalog_entry(TOOL_SEARCH_CATALOG_ENTRY)
    register_builtin_tool_source("task_list", _NativePlanningToolSource())
    register_builtin_tool_source("ask_user", _NativeAskUserToolSource())
    register_builtin_tool_source("code_execution", CodeExecutionToolSource())


def _fallback_tool_spec(tool_obj: Tool[Any], *, requires_approval: bool = False) -> ToolSpec:
    meta = tool_obj.metadata if isinstance(tool_obj.metadata, Mapping) else {}
    return ToolSpec(
        name=tool_obj.name,
        factory=lambda _ctx, _t=tool_obj: _t,
        enabled=lambda _run: True,
        requires_approval=bool(requires_approval or meta.get("requires_approval") or tool_obj.requires_approval),
        effect=ToolEffect.READ,
        recovery=RecoveryPolicy.SAFE,
        display_name=tool_obj.name,
        control_plane=bool(meta.get("control_plane", False)),
        exclusive_scope=meta.get("exclusive_scope"),
        defer_schema=bool(tool_obj.defer_loading),
    )


def collect_tool_specs(
    tools: Sequence[Tool[Any]],
    existing_specs: Mapping[str, ToolSpec] | None = None,
    interrupt_on: Mapping[str, bool] | None = None,
) -> dict[str, ToolSpec]:
    specs: dict[str, ToolSpec] = dict(existing_specs) if existing_specs is not None else {}
    for item in tools:
        if item.name not in specs:
            specs[item.name] = _fallback_tool_spec(
                item,
                requires_approval=bool(interrupt_on and interrupt_on.get(item.name)),
            )
    return specs


def _dynamic_candidate_names(tool_specs: Mapping[str, ToolSpec]) -> frozenset[str]:
    return frozenset(name for name, spec in tool_specs.items() if spec.defer_schema)


def _should_use_dynamic_loading(tool_specs: Mapping[str, ToolSpec], settings: AppSettings) -> bool:
    candidates = _dynamic_candidate_names(tool_specs)
    return (
        settings.mcp.tool_schema_mode == ToolSchemaMode.DYNAMIC
        or len(candidates) > STATIC_DYNAMIC_TOOL_THRESHOLD
    )


def finalize_resolved_toolset(
    *,
    sessions: async_sessionmaker[AsyncSession],
    run: AgentRun,
    lease_token: str,
    tools: list[Tool[Any]],
    interrupt_on: dict[str, bool],
    settings: AppSettings,
    tool_specs: Mapping[str, ToolSpec] | None = None,
    extra_toolsets: Sequence[AbstractToolset[Any]] = (),
    capabilities: Sequence[AbstractCapability[Any]] = (),
) -> ResolvedToolset | str:
    del sessions, run, lease_token
    tool_names = [item.name for item in tools]
    resolved_specs = collect_tool_specs(tools, existing_specs=tool_specs, interrupt_on=interrupt_on)
    all_names = set(tool_names) | set(resolved_specs)
    if len(tool_names) != len(set(tool_names)) or (all_names & RESERVED_TOOL_NAMES):
        return "runtime_error"
    if not set(interrupt_on) <= all_names:
        return "runtime_error"

    dynamic_candidates = _dynamic_candidate_names(resolved_specs)
    use_dynamic = _should_use_dynamic_loading(resolved_specs, settings)
    deferred_tool_names = dynamic_candidates if use_dynamic else frozenset()

    final_tools: list[Tool[Any]] = []
    for item in tools:
        spec = resolved_specs[item.name]
        is_deferred = item.name in deferred_tool_names
        final_tools.append(
            replace(
                item,
                defer_loading=is_deferred,
                sequential=spec.control_plane or item.sequential,
                requires_approval=False,
                metadata={
                    **(item.metadata or {}),
                    "control_plane": spec.control_plane,
                    "exclusive_scope": spec.exclusive_scope,
                    "requires_approval": spec.requires_approval,
                },
            )
        )

    toolset = FunctionToolset(tools=final_tools, max_retries=DEFAULT_TOOL_MAX_RETRIES)

    existing_names = all_names | reserved_tool_names()
    aliases: dict[str, str] = {}
    for spec in resolved_specs.values():
        if spec.alias_names:
            primary_alias = spec.alias_names[0]
            if spec.name in existing_names and primary_alias not in existing_names and primary_alias not in aliases:
                aliases[primary_alias] = spec.name
    final_capabilities = list(capabilities)
    if not any(isinstance(cap, ToolOutputLimits) for cap in final_capabilities):
        final_capabilities.append(_build_tool_output_limits(final_capabilities))
    return ResolvedToolset(
        toolset=toolset,
        extra_toolsets=tuple(extra_toolsets),
        capabilities=tuple(final_capabilities),
        tools=final_tools,
        tool_specs=resolved_specs,
        interrupt_on=interrupt_on,
        deferred_tool_names=deferred_tool_names,
        aliases=aliases,
    )


async def resolve_run_toolset(
    db: AsyncSession,
    sessions: async_sessionmaker[AsyncSession],
    run: AgentRun,
    lease_token: str,
    resolve_tools: ToolResolver | None,
    *,
    resume: bool,
    settings: AppSettings,
) -> ResolvedToolset | str:
    if resolve_tools is not None:
        try:
            resolved = await resolve_tools(db, run)
        except Exception as exc:
            logger.warning("解析运行工具集失败 run_id={} error_type={}", run.id, type(exc).__name__)
            return "runtime_error"
        if resume and not (resolved.tools or resolved.extra_toolsets or resolved.capabilities):
            return "runtime_error"
        return resolved
    finalized = finalize_resolved_toolset(
        sessions=sessions,
        run=run,
        lease_token=lease_token,
        tools=[],
        interrupt_on={},
        settings=settings,
    )
    if isinstance(finalized, str):
        return finalized
    if resume and not (finalized.tools or finalized.extra_toolsets or finalized.capabilities):
        return "runtime_error"
    return finalized


class WorkerToolResolver:
    def __init__(
        self,
        sessions: async_sessionmaker[AsyncSession],
        *,
        sources: Sequence[ToolSource] | None = None,
        source_overrides: Mapping[str, ToolSource] | None = None,
        sandbox_manager: SandboxSessionManager | None = None,
        settings: AppSettings | None = None,
    ) -> None:
        self._sessions = sessions
        self._sources = sources
        self._source_overrides = dict(source_overrides) if source_overrides else None
        self._settings = settings if settings is not None else AppSettings()
        self._sandbox_manager = sandbox_manager if sandbox_manager is not None else SandboxSessionManager(settings=self._settings)

    def _active_sources(self) -> tuple[ToolSource, ...]:
        if self._sources is not None:
            return tuple(self._sources)
        return (*iter_builtin_tool_sources(), *iter_tool_sources(overrides=self._source_overrides))

    async def __call__(self, db: AsyncSession, run: AgentRun) -> ResolvedToolset:
        model = await db.get(ModelCatalog, run.model_id) if run.model_id is not None else None
        access_tier = await resolve_run_access_tier(db, run)
        source_context = ToolSourceContext(
            sessions=self._sessions,
            model=model,
            sandbox_manager=self._sandbox_manager,
            settings=self._settings,
            access_tier=access_tier,
        )
        registry = ToolRegistry()
        active_sources = self._active_sources()
        for source in active_sources:
            for spec in await source.specs(db, run, context=source_context):
                registry.register(spec)
        tools, interrupt_on = await registry.resolve(
            db,
            run,
            self._sessions,
            settings=self._settings,
            sandbox_manager=self._sandbox_manager,
            model=model,
        )
        use_dynamic = _should_use_dynamic_loading(registry.specs, self._settings)
        extra_toolsets: list[AbstractToolset[Any]] = []
        capabilities: list[AbstractCapability[Any]] = []
        for source in active_sources:
            if isinstance(source, CapabilityToolSource):
                capabilities.extend(await source.capabilities(db, run, context=source_context))
            if isinstance(source, ExtraToolsetSource):
                extra_toolsets.extend(
                    await source.extra_toolsets(db, run, context=source_context, defer_loading=use_dynamic)
                )
        finalized = finalize_resolved_toolset(
            sessions=self._sessions,
            run=run,
            lease_token=run.lease_token or "",
            tools=tools,
            interrupt_on=interrupt_on,
            settings=self._settings,
            tool_specs=registry.specs,
            extra_toolsets=extra_toolsets,
            capabilities=capabilities,
        )
        if isinstance(finalized, str):
            raise ValueError(finalized)
        return finalized

    async def close_run(self, run_id: str) -> None:
        try:
            for source in self._active_sources():
                if isinstance(source, RunSessionCloseAware):
                    await source.close_run(run_id)
        finally:
            if self._sandbox_manager is not None:
                await self._sandbox_manager.close_run(run_id)


def make_worker_tool_resolver(
    sessions: async_sessionmaker[AsyncSession],
    *,
    sources: Sequence[ToolSource] | None = None,
    source_overrides: Mapping[str, ToolSource] | None = None,
    sandbox_manager: SandboxSessionManager | None = None,
    settings: AppSettings | None = None,
) -> WorkerToolResolver:
    return WorkerToolResolver(
        sessions,
        sources=sources,
        source_overrides=source_overrides,
        sandbox_manager=sandbox_manager,
        settings=settings,
    )
