from __future__ import annotations
from collections.abc import Awaitable, Callable, Generator, Mapping, Sequence
from contextlib import contextmanager
from contextvars import ContextVar
from dataclasses import dataclass, field, replace
import re
from typing import Any, NoReturn, Protocol, runtime_checkable
from loguru import logger
from pydantic import BaseModel, ValidationError as PydanticValidationError
from pydantic_ai.capabilities import AbstractCapability
from pydantic_ai.messages import BinaryContent, ToolReturn
from pydantic_ai.tools import RunContext, Tool
from pydantic_ai.toolsets import AbstractToolset, FunctionToolset, ToolsetTool, WrapperToolset
from pydantic_ai_harness import FileSystem, Shell
from pydantic_ai_harness.tool_output_limits import Band, Spill, ToolOutputLimits, Truncate, WorkspaceOverflowStore
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker
import app.core.enums.model as _em
import app.core.enums.run as _er
import app.core.enums.tool as _et
from app.core.execution import AttemptRef, RunConflictError, attempt_fencing_predicates, attempt_from_run
from app.core.registry import PluginRegistry
from app.core.security import ExecutionPrincipal, build_execution_principal_from_run
from app.core.settings import AppSettings, McpSettings
from app.models.auth import Admin
from app.models.provider import ModelCatalog, ProviderConnection
from app.models.run import AgentRun, RunStepSnapshot
import app.services.auth.authorization as _az
from app.services.auth.authorization import (
    RunAccessTierProvider as RunAccessTierProvider,
    ToolBinding as ToolBinding,
    ToolDefinition as ToolDefinition,
    ToolSearchMetadata as ToolSearchMetadata,
    register_run_access_tier_provider as register_run_access_tier_provider,
    resolve_run_access_tier as resolve_run_access_tier,
    unregister_run_access_tier_provider as unregister_run_access_tier_provider,
)
from app.services.providers.availability import effective_capabilities
from app.services.sandbox.lifecycle import SandboxSessionManager
from app.services.sandbox.workspace import SandboxWorkspaceCapability
import app.services.tools.definitions as _td
from app.services.tools.definitions import (
    READ_ONLY_DESCRIPTION_SUFFIX as READ_ONLY_DESCRIPTION_SUFFIX,
    ToolCatalogEntry as ToolCatalogEntry,
    ToolExecutionRuntime as ToolExecutionRuntime,
    build_read_only_refusal_json as build_read_only_refusal_json,
    supports_tools as supports_tools,
)

STATIC_DYNAMIC_TOOL_THRESHOLD, DEFAULT_TOOL_MAX_RETRIES = 20, 100
TOOL_OUTPUT_SPILL_OVER_TOKENS, TOOL_OUTPUT_SPILL_PREVIEW_CHARS, TOOL_OUTPUT_FALLBACK_TRUNCATE_CHARS = 10_000, 3_000, 32_000
ToolExecutionOutput = str | Sequence[str | BinaryContent] | ToolReturn[Any]
ToolHandler = Callable[["ToolContext", dict[str, Any]], Awaitable[ToolExecutionOutput]]
DeferredResumeFormatter = Callable[[Mapping[str, Any], Mapping[str, Any]], str]
ToolResolver = Callable[[AsyncSession, AgentRun], Awaitable["ResolvedToolset"]]
_ACTIVE_TOOL_CONTEXT: ContextVar["ToolContext | None"] = ContextVar("_ypoint_active_tool_context", default=None)


def active_tool_context() -> "ToolContext | None":
    return _ACTIVE_TOOL_CONTEXT.get()


@contextmanager
def bind_tool_context(ctx: "ToolContext") -> Generator[None, None, None]:
    tok = _ACTIVE_TOOL_CONTEXT.set(ctx)
    try:
        yield
    finally:
        _ACTIVE_TOOL_CONTEXT.reset(tok)


@dataclass(frozen=True)
class ToolContext:
    sessions: async_sessionmaker[AsyncSession]
    run_id: str
    owner_id: int
    lease_token: str
    settings: AppSettings = field(default_factory=AppSettings)
    sandbox_manager: SandboxSessionManager | None = None
    active_call_id: str | None = None
    supports_vision: bool | None = None
    runtime: ToolExecutionRuntime = field(default_factory=ToolExecutionRuntime)
    principal: ExecutionPrincipal | None = None

    def with_call_id(self, call_id: str | None) -> "ToolContext":
        return replace(self, active_call_id=call_id)

    def with_runtime(self, runtime: ToolExecutionRuntime) -> "ToolContext":
        return replace(self, runtime=runtime, active_call_id=runtime.tool_call_id if runtime.tool_call_id is not None else self.active_call_id)

    def require_sandbox_manager(self) -> SandboxSessionManager:
        if self.sandbox_manager is None:
            raise RuntimeError("ToolContext 缺少 sandbox_manager 依赖注入")
        return self.sandbox_manager

    def authoritative_principal(self) -> ExecutionPrincipal | None:
        return self.runtime.authorized_invocation.principal if self.runtime.authorized_invocation is not None else self.principal

    def authorized_denial_json(self, display_name: str) -> str | None:
        inv = self.runtime.authorized_invocation
        return _az.build_auth_denial_json(inv.decision, display_name) if (inv is not None and inv.decision.is_denied) else None

    def _pctx(self) -> tuple["ToolContext", ExecutionPrincipal | None]:
        p = self.authoritative_principal()
        return (replace(self, owner_id=int(p.run_owner_id)) if p is not None and int(p.run_owner_id) != self.owner_id else self), p

    async def check_active(
        self, db: AsyncSession, *, enabled: Callable[[AgentRun], bool], run: AgentRun | None = None, skip_agent_access: bool = False
    ) -> AgentRun | None:
        r, owner = (run if run is not None else await db.get(AgentRun, self.run_id)), await db.get(Admin, self.owner_id)
        if (
            r is None
            or r.owner_id != self.owner_id
            or r.state != _er.RunState.RUNNING
            or not self.lease_token
            or r.lease_token != self.lease_token
            or not enabled(r)
            or owner is None
            or owner.status != 1
            or owner.is_deleted != 0
            or (not skip_agent_access and not await _az.check_run_agent_execution_allowed(db, r))
        ):
            return None
        if r.model_id is not None:
            m = await db.get(ModelCatalog, r.model_id)
            prov = await db.get(ProviderConnection, m.provider_id) if m is not None else None
            if (
                m is None
                or m.status != 1
                or m.is_deleted != 0
                or _em.ModelCapability.TOOLS not in effective_capabilities(m)
                or prov is None
                or prov.status != 1
                or prov.is_deleted != 0
            ):
                return None
        return r

    async def require_active(self, db: AsyncSession, *, enabled: Callable[[AgentRun], bool]) -> AgentRun:
        if (run := await self.check_active(db, enabled=enabled)) is None:
            raise ValueError("工具授权已失效")
        return run

    async def _fail_conflict(self, db: AsyncSession, msg: str) -> NoReturn:
        await db.rollback()
        raise RunConflictError(msg)

    async def require_active_attempt(self, db: AsyncSession, *, enabled: Callable[[AgentRun], bool]) -> tuple[AgentRun, AttemptRef]:
        cctx, p = self._pctx()
        if (run := await cctx.check_active(db, enabled=enabled)) is None:
            await self._fail_conflict(db, "执行器租约已失效或运行授权已撤销")
        if (p is not None and int(run.tenant_id) != int(p.tenant_id)) or not (att := attempt_from_run(run)).token or att.token != self.lease_token:
            await self._fail_conflict(db, "运行租户与已授权执行主体不一致" if (p and int(run.tenant_id) != int(p.tenant_id)) else "执行器租约令牌已失效")
        return run, att

    async def verify_attempt_before_commit(
        self, db: AsyncSession, expected_attempt: AttemptRef, *, enabled: Callable[[AgentRun], bool] | None = None
    ) -> AgentRun:
        stmt = (
            select(AgentRun)
            .where(*attempt_fencing_predicates(AgentRun, expected_attempt), AgentRun.state == _er.RunState.RUNNING, AgentRun.is_deleted == 0)
            .execution_options(populate_existing=True)
        )
        stmt = stmt.with_for_update() if ((bind := db.get_bind()) is not None and bind.dialect.name == "postgresql") else stmt
        if (live := await db.scalar(stmt)) is None or not self.lease_token or live.lease_token != self.lease_token:
            await self._fail_conflict(db, "提交前复核执行器租约已失效，已回滚写入")
        if (active := await self._pctx()[0].check_active(db, enabled=enabled or (lambda c: c.id == expected_attempt.run_id), run=live)) is None:
            await self._fail_conflict(db, "提交前复核运行授权已失效，已回滚写入")
        return active


@runtime_checkable
class RunSessionCloseAware(Protocol):
    async def close_run(self, run_id: str) -> None: ...


@dataclass(frozen=True, slots=True)
class ToolSourceContext:
    sessions: async_sessionmaker[AsyncSession]
    model: ModelCatalog | None = None
    sandbox_manager: SandboxSessionManager | None = None
    settings: AppSettings = field(default_factory=AppSettings)
    access_tier: str | None = None
    policy_facts: _az.ToolPolicyFacts | None = None
    cache: dict[str, Any] = field(default_factory=dict)


def make_native_tool(
    *,
    name: str,
    description: str,
    handler: ToolHandler,
    args_model: type[BaseModel] | None = None,
    parameters_json_schema: dict[str, Any] | None = None,
    strict: bool | None = None,
    sequential: bool = False,
    requires_approval: bool = False,
    defer_loading: bool = False,
    timeout: float | None = None,
    metadata: dict[str, Any] | None = None,
    base_context: ToolContext | None = None,
) -> Tool[Any]:
    schema = (
        dict(parameters_json_schema)
        if parameters_json_schema is not None
        else ({k: v for k, v in args_model.model_json_schema().items() if k != "title"} if args_model else {"type": "object", "properties": {}})
    )

    async def _invoke(run_ctx: RunContext[Any], **kwargs: Any) -> ToolExecutionOutput:
        deps = getattr(run_ctx, "deps", None)
        cand = deps if isinstance(deps, ToolContext) else getattr(deps, "tool_context", None)
        if (ctx := active_tool_context() or (cand if isinstance(cand, ToolContext) else None)) is None:
            if base_context is None:
                raise RuntimeError(f"工具 {name} 缺少 ToolContext 依赖注入")
            cid = getattr(run_ctx, "tool_call_id", None)
            ctx = base_context.with_call_id(cid) if (base_context.active_call_id is None and isinstance(cid, str) and cid) else base_context
        if base_context is not None:
            ctx = replace(
                ctx,
                sandbox_manager=ctx.sandbox_manager or base_context.sandbox_manager,
                supports_vision=base_context.supports_vision if ctx.supports_vision is None else ctx.supports_vision,
            )
        if args_model is not None:
            try:
                val = args_model.model_validate(kwargs)
            except PydanticValidationError as exc:
                raise _td.format_pydantic_validation_error(exc) from None
            kwargs = {f: getattr(val, f) for f in type(val).model_fields}
        return await handler(ctx, dict(kwargs))

    return replace(
        Tool.from_schema(_invoke, name=name, description=description, json_schema=schema, takes_ctx=True, sequential=sequential),
        strict=strict,
        requires_approval=requires_approval,
        defer_loading=defer_loading,
        timeout=timeout,
        metadata=dict(metadata) if metadata else None,
    )


@dataclass(frozen=True)
class ToolSpec:
    definition: ToolDefinition
    binding: ToolBinding
    factory: Callable[[ToolContext], Tool[Any]] | None
    enabled: Callable[[AgentRun], bool]
    require_active_on_resolve: bool = True

    @property
    def decision(self) -> _az.ToolAuthorizationDecision:
        return self.binding.decision

    @property
    def requires_approval(self) -> bool:
        return self.binding.decision.outcome == _et.ToolAuthOutcome.REQUIRE_APPROVAL

    @property
    def tool_id(self) -> int | None:
        return self.binding.tool_id

    def __getattr__(self, name: str) -> Any:
        return getattr(self.definition, name)


def build_tool_spec(
    definition: ToolDefinition,
    *,
    factory: Callable[[ToolContext], Tool[Any]] | None,
    enabled: Callable[[AgentRun], bool],
    run: AgentRun | None = None,
    facts: _az.ToolPolicyFacts | None = None,
    access_tier: str | None = None,
    resource_type: str | None = None,
    resource_id: str | None = None,
    published_version: int | None = None,
    binding_version: str | None = None,
    credential_ref: str | None = None,
    tool_id: int | None = None,
    schema_hash: str | None = None,
    decision: _az.ToolAuthorizationDecision | None = None,
    require_active_on_resolve: bool = True,
) -> ToolSpec:
    if decision is None:
        ef = (
            (replace(facts, scope_access_tier=access_tier) if (access_tier is not None and facts.scope_access_tier is None) else facts)
            if facts
            else (
                _az.ToolPolicyFacts(
                    principal=build_execution_principal_from_run(
                        run or AgentRun(id="", tenant_id=1, owner_id=0, thread_id="", state=_er.RunState.RUNNING.value)
                    ),
                    scope_access_tier=access_tier,
                )
            )
        )
        decision = _az.compose_tool_authorization(definition, principal=ef.principal, facts=ef)
    b = ToolBinding(
        definition.name,
        decision,
        resource_type,
        resource_id,
        published_version,
        binding_version or f"{resource_type or 'builtin'}:{definition.name}:v{published_version or 1}",
        credential_ref,
        decision.constraints,
        tool_id,
        schema_hash,
    )
    return ToolSpec(definition, b, factory, enabled, require_active_on_resolve)


@dataclass(frozen=True, slots=True)
class ResolvedToolset:
    toolset: AbstractToolset[Any] = field(default_factory=FunctionToolset)
    extra_toolsets: tuple[AbstractToolset[Any], ...] = ()
    capabilities: tuple[AbstractCapability[Any], ...] = ()
    tools: list[Tool[Any]] = field(default_factory=list)
    tool_specs: dict[str, ToolSpec] = field(default_factory=dict)
    interrupt_on: dict[str, bool] = field(default_factory=dict)
    deferred_tool_names: frozenset[str] = frozenset()
    aliases: dict[str, str] = field(default_factory=dict)

    def snapshot_bindings(self) -> dict[str, Any]:
        return _az.snapshot_tool_bindings({name: spec.binding for name, spec in self.tool_specs.items()})

    @property
    def has_file_read_tool(self) -> bool:
        return any(isinstance(c, FileSystem) for c in self.capabilities)

    @property
    def has_code_sandbox(self) -> bool:
        return any(t.name == "execute_python" for t in self.tools) or any(isinstance(c, Shell) for c in self.capabilities)


class ToolSource(Protocol):
    @property
    def catalog_entries(self) -> Sequence[ToolCatalogEntry]: ...
    async def specs(self, db: AsyncSession, run: AgentRun, /, *, context: ToolSourceContext) -> Sequence[ToolSpec]: ...


_BUILTIN_TOOL_SOURCES: PluginRegistry[str, ToolSource] = PluginRegistry("tools.bindings.builtin_tool_sources")
_STATIC_CATALOG_ENTRIES: PluginRegistry[str, ToolCatalogEntry] = PluginRegistry("tools.bindings.static_catalog_entries")
_TOOL_SOURCES: PluginRegistry[str, ToolSource] = PluginRegistry("tools.bindings.tool_sources")
_DEFERRED_RESUME_FORMATTERS: PluginRegistry[_er.InterruptKind, DeferredResumeFormatter] = PluginRegistry("tools.bindings.deferred_resume_formatters")
_RUN_TOOL_SNAPSHOTTERS: PluginRegistry[str, Callable[..., Awaitable[Any]]] = PluginRegistry("tools.bindings.run_tool_snapshotters")
register_run_tool_snapshotter, unregister_run_tool_snapshotter = _RUN_TOOL_SNAPSHOTTERS.register, _RUN_TOOL_SNAPSHOTTERS.unregister
register_deferred_resume_formatter, unregister_tool_source = _DEFERRED_RESUME_FORMATTERS.register, _TOOL_SOURCES.unregister
register_builtin_tool_source, iter_builtin_tool_sources = _BUILTIN_TOOL_SOURCES.register, _BUILTIN_TOOL_SOURCES.values


def register_catalog_entry(entry: ToolCatalogEntry) -> None:
    _STATIC_CATALOG_ENTRIES.register(entry.model_name, entry)


def register_tool_source(name: str, source: ToolSource) -> None:
    _TOOL_SOURCES.register(name, source)


async def snapshot_run_tools(
    db: AsyncSession,
    run_id: str,
    agent_id: int,
    actor_id: int,
    *,
    settings: McpSettings | None = None,
    access_tier: str | None = None,
    graceful_degrade: bool = False,
    public_shared_only: bool = False,
    override_bindings: Sequence[Mapping[str, Any]] | None = None,
) -> None:
    for fn in _RUN_TOOL_SNAPSHOTTERS.values():
        await fn(
            db,
            run_id,
            agent_id,
            actor_id,
            settings,
            access_tier=access_tier,
            graceful_degrade=graceful_degrade,
            public_shared_only=public_shared_only,
            override_bindings=override_bindings,
        )


def format_deferred_resume_result(kind: _er.InterruptKind, payload: Mapping[str, Any], resolution: Mapping[str, Any]) -> str:
    if (formatter := _DEFERRED_RESUME_FORMATTERS.get(kind)) is None:
        raise ValueError(f"未注册的延迟工具恢复格式化器：{kind}")
    return formatter(payload, resolution)


def _catalog_entries() -> tuple[ToolCatalogEntry, ...]:
    ordered = {e.model_name: e for src in (*_BUILTIN_TOOL_SOURCES.values(), *_TOOL_SOURCES.values()) for e in getattr(src, "catalog_entries", ())}
    return tuple({**{e.model_name: e for e in _STATIC_CATALOG_ENTRIES.values()}, **ordered}.values())


def prompt_groups_for_tool_names(tool_names: Sequence[str]) -> tuple[str, ...]:
    t = set(tool_names)
    return tuple(dict.fromkeys(e.prompt_group for e in _catalog_entries() if e.model_name in t and e.prompt_group)) if t else ()


def list_builtin_capabilities() -> list[dict[str, Any]]:
    return [
        {"model_name": e.model_name, "display_name": e.display_name, "description": e.description, "tier": e.tier, "capability_key": e.capability_key}
        for e in _catalog_entries()
    ]


@dataclass
class _DeniedToolsToolset(WrapperToolset[Any]):
    denied_specs: Mapping[str, ToolSpec] = field(default_factory=dict)

    async def get_tools(self, ctx: RunContext[Any]) -> dict[str, ToolsetTool[Any]]:
        tools = await super().get_tools(ctx)
        if not self.denied_specs:
            return tools
        out: dict[str, ToolsetTool[Any]] = {}
        for name, tool in tools.items():
            if (spec := self.denied_specs.get(name)) is None:
                out[name] = tool
            else:
                desc = tool.tool_def.description or spec.display_name or spec.name
                if spec.decision.reason == _et.ToolAuthReason.READ_ONLY_PERMISSION and READ_ONLY_DESCRIPTION_SUFFIX not in desc:
                    desc = f"{desc}{READ_ONLY_DESCRIPTION_SUFFIX}"
                meta = {**(tool.tool_def.metadata or {}), "auth_outcome": spec.decision.outcome.value, "auth_reason": spec.decision.reason.value}
                out[name] = replace(tool, tool_def=replace(tool.tool_def, description=desc, metadata=meta))
        return out

    async def call_tool(self, name: str, tool_args: dict[str, Any], ctx: RunContext[Any], tool: ToolsetTool[Any]) -> Any:
        if (spec := self.denied_specs.get(name)) is not None:
            return _az.build_auth_denial_json(spec.decision, spec.display_name or spec.name)
        return await super().call_tool(name, tool_args, ctx, tool)


class ToolRegistry:
    def __init__(self) -> None:
        self._specs: dict[str, ToolSpec] = {}

    @property
    def specs(self) -> dict[str, ToolSpec]:
        return dict(self._specs)

    def register(self, spec: ToolSpec) -> None:
        if (
            re.fullmatch(r"[a-z][a-z0-9_]*", spec.name) is None
            or spec.name in _td.RESERVED_TOOL_NAMES
            or spec.name in self._specs
            or spec.effect not in _et.ToolEffect
            or spec.recovery not in _et.RecoveryPolicy
            or spec.binding.tool_name != spec.definition.name
            or (spec.effect == _et.ToolEffect.WRITE and (spec.recovery == _et.RecoveryPolicy.SAFE or spec.decision.outcome not in _et.ToolAuthOutcome))
        ):
            raise ValueError("工具名、定义、绑定或恢复/授权策略无效")
        self._specs[spec.name] = spec

    async def resolve(
        self,
        db: AsyncSession,
        run: AgentRun,
        sessions: async_sessionmaker[AsyncSession],
        *,
        settings: AppSettings | None = None,
        sandbox_manager: SandboxSessionManager | None = None,
        model: ModelCatalog | None = None,
        principal: ExecutionPrincipal | None = None,
    ) -> tuple[list[Tool[Any]], dict[str, bool]]:
        if not (selected := [s for s in self._specs.values() if s.enabled(run)]):
            return [], {}
        rm = model if model is not None else (await db.get(ModelCatalog, run.model_id) if run.model_id is not None else None)
        ctx = ToolContext(
            sessions,
            run.id,
            run.owner_id,
            run.lease_token or "",
            settings=settings or AppSettings(),
            sandbox_manager=sandbox_manager,
            supports_vision=_em.ModelCapability.VISION in effective_capabilities(rm),
            principal=principal or build_execution_principal_from_run(run),
        )
        if active_req := [s for s in selected if s.require_active_on_resolve]:
            await ctx.require_active(db, enabled=lambda cur: all(s.enabled(cur) for s in active_req))
        tools = [t for s in selected if s.factory is not None for t in (s.factory(ctx),)]
        if any(t.name != s.name for t, s in zip(tools, [x for x in selected if x.factory is not None])):
            raise ValueError("工具实现名称与注册声明不一致")
        return tools, {s.name: True for s in selected if s.decision.requires_approval}


class _TruncateOnlyToolOutputLimits(ToolOutputLimits[Any]):
    def get_toolset(self) -> None:
        return None


def _build_tool_output_limits(capabilities: Sequence[AbstractCapability[Any]]) -> ToolOutputLimits[Any]:
    trunc = Truncate(max_chars=TOOL_OUTPUT_FALLBACK_TRUNCATE_CHARS)
    if any(isinstance(c, SandboxWorkspaceCapability) and c.is_writable for c in capabilities):
        return ToolOutputLimits(
            over_tokens=True,
            per_tool={"read_file": ()},
            store=WorkspaceOverflowStore(),
            bands=[Band(over=TOOL_OUTPUT_SPILL_OVER_TOKENS, action=Spill(preview_chars=TOOL_OUTPUT_SPILL_PREVIEW_CHARS, then=trunc))],
        )
    return _TruncateOnlyToolOutputLimits(over_tokens=True, bands=[Band(over=TOOL_OUTPUT_SPILL_OVER_TOKENS, action=trunc)], per_tool={"read_file": ()})


def _should_use_dynamic_loading(specs: Mapping[str, ToolSpec], settings: AppSettings) -> bool:
    return (
        settings.mcp.tool_schema_mode == _et.ToolSchemaMode.DYNAMIC
        or sum(1 for s in specs.values() if s.definition.defer_schema) > STATIC_DYNAMIC_TOOL_THRESHOLD
    )


def finalize_resolved_toolset(
    *,
    tools: list[Tool[Any]],
    interrupt_on: dict[str, bool],
    settings: AppSettings,
    tool_specs: Mapping[str, ToolSpec] | None = None,
    extra_toolsets: Sequence[AbstractToolset[Any]] = (),
    capabilities: Sequence[AbstractCapability[Any]] = (),
) -> ResolvedToolset | str:
    specs = dict(tool_specs) if tool_specs is not None else {}
    for t in tools:
        if t.name not in specs:
            meta = t.metadata if isinstance(t.metadata, Mapping) else {}
            app, ctrl = bool(interrupt_on.get(t.name) or meta.get("requires_approval") or t.requires_approval), bool(meta.get("control_plane", False))
            specs[t.name] = build_tool_spec(
                ToolDefinition(
                    t.name,
                    _et.ToolEffect.READ,
                    _et.RecoveryPolicy.SAFE,
                    display_name=t.name,
                    control_plane=ctrl,
                    exclusive_scope=meta.get("exclusive_scope"),
                    defer_schema=bool(t.defer_loading),
                    default_requires_approval=app,
                    action_domain=_et.ToolActionDomain.CONTROL_PLANE if ctrl else _et.ToolActionDomain.PERSISTENT_ACTION,
                ),
                factory=lambda _ctx, _t=t: _t,
                enabled=lambda _r: True,
                decision=_az.ToolAuthorizationDecision(
                    _et.ToolAuthOutcome.REQUIRE_APPROVAL if app else _et.ToolAuthOutcome.ALLOW,
                    _et.ToolAuthReason.APPROVAL_REQUIRED if app else _et.ToolAuthReason.ALLOWED,
                    source="fallback",
                ),
            )
    tool_names = [t.name for t in tools]
    all_names = set(tool_names) | set(specs)
    if len(tool_names) != len(set(tool_names)) or (all_names & _td.RESERVED_TOOL_NAMES) or not (set(interrupt_on) <= all_names):
        return "runtime_error"
    deferred_names = frozenset(n for n, s in specs.items() if s.definition.defer_schema) if _should_use_dynamic_loading(specs, settings) else frozenset()

    def _denied_fn(spec: ToolSpec) -> Any:
        async def _deny(*_a: Any, **_kw: Any) -> str:
            return _az.build_auth_denial_json(spec.decision, spec.display_name or spec.name)

        return _deny

    final_tools = sorted(
        (
            replace(
                t,
                defer_loading=False,
                sequential=specs[t.name].control_plane or t.sequential,
                requires_approval=False,
                description=(
                    f"{t.description or specs[t.name].display_name or t.name}{READ_ONLY_DESCRIPTION_SUFFIX}"
                    if specs[t.name].decision.reason == _et.ToolAuthReason.READ_ONLY_PERMISSION and READ_ONLY_DESCRIPTION_SUFFIX not in (t.description or "")
                    else t.description
                ),
                function=(_denied_fn(specs[t.name]) if specs[t.name].decision.is_denied else t.function),
                metadata={
                    **(t.metadata or {}),
                    "control_plane": specs[t.name].control_plane,
                    "exclusive_scope": specs[t.name].definition.exclusive_scope,
                    "requires_approval": specs[t.name].decision.requires_approval,
                },
            )
            for t in tools
        ),
        key=lambda t: t.name,
    )
    toolset: AbstractToolset[Any] = FunctionToolset(tools=final_tools, max_retries=DEFAULT_TOOL_MAX_RETRIES)
    if deferred_in_base := deferred_names & set(tool_names):
        toolset = toolset.defer_loading(sorted(deferred_in_base))
    if denied_specs := {n: s for n, s in specs.items() if s.decision.is_denied and n in tool_names}:
        toolset = _DeniedToolsToolset(toolset, denied_specs=denied_specs)
    existing_names, aliases = all_names | _td.RESERVED_TOOL_NAMES | {e.model_name for e in _catalog_entries()}, {}
    for s in specs.values():
        if s.definition.alias_names and (al := s.definition.alias_names[0]) not in existing_names and al not in aliases and s.name in existing_names:
            aliases[al] = s.name
    final_caps = [*capabilities, *(() if any(isinstance(c, ToolOutputLimits) for c in capabilities) else (_build_tool_output_limits(capabilities),))]
    allow_dec = _az.ToolAuthorizationDecision(outcome=_et.ToolAuthOutcome.ALLOW, reason=_et.ToolAuthReason.ALLOWED, source="builtin_capability")
    for cap in final_caps:
        if isinstance(cap, ToolOutputLimits) and (cap_ts := cap.get_toolset()) is not None:
            cap_map = getattr(cap_ts, "tools", None)
            for name in tuple(cap_map.keys()) if isinstance(cap_map, Mapping) and cap_map else ("read_tool_result",):
                if name not in specs:
                    specs[name] = build_tool_spec(
                        ToolDefinition(
                            name,
                            _et.ToolEffect.READ,
                            _et.RecoveryPolicy.SAFE,
                            call_kind=_er.RunCallKind.TOOL,
                            display_name="读取溢出工具结果" if name == "read_tool_result" else name,
                            action_domain=_et.ToolActionDomain.EPHEMERAL_SANDBOX,
                        ),
                        factory=lambda _c, _n=name: Tool(lambda: "", name=_n),
                        enabled=lambda _r: True,
                        decision=allow_dec,
                        resource_type="workspace",
                        resource_id="tool_output_overflow",
                    )
    return ResolvedToolset(toolset, tuple(extra_toolsets), tuple(final_caps), final_tools, specs, interrupt_on, deferred_names, aliases)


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
    del sessions, lease_token
    if resolve_tools is None:
        return finalize_resolved_toolset(tools=[], interrupt_on={}, settings=settings)
    try:
        resolved = await resolve_tools(db, run)
        if run.checkpoint_id:
            metadata = await db.scalar(
                select(RunStepSnapshot.metadata_json).where(
                    RunStepSnapshot.tenant_id == run.tenant_id,
                    RunStepSnapshot.run_id == run.id,
                    RunStepSnapshot.step_index == 0,
                    RunStepSnapshot.node_name == "input",
                    RunStepSnapshot.is_deleted == 0,
                )
            )
            if metadata and "tool_bindings" in metadata:
                specs = resolved.tool_specs
                bindings = _az.restore_tool_bindings(metadata["tool_bindings"], {n: spec.binding for n, spec in specs.items()})
                resolved = replace(resolved, tool_specs={n: replace(spec, binding=bindings[n]) for n, spec in specs.items()})
        return "runtime_error" if (resume and not (resolved.tools or resolved.extra_toolsets or resolved.capabilities)) else resolved
    except Exception as exc:
        logger.warning("解析运行工具集失败 run_id={} error_type={}", run.id, type(exc).__name__)
        return "runtime_error"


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
        self._sessions, self._sources, self._source_overrides = sessions, sources, (dict(source_overrides) if source_overrides else None)
        self._settings = settings if settings is not None else AppSettings()
        self._sandbox_manager = sandbox_manager if sandbox_manager is not None else SandboxSessionManager(settings=self._settings)

    def _active_sources(self) -> tuple[ToolSource, ...]:
        return (
            tuple(self._sources)
            if self._sources is not None
            else (*_BUILTIN_TOOL_SOURCES.values(), *{**_TOOL_SOURCES.snapshot(), **(self._source_overrides or {})}.values())
        )

    async def __call__(self, db: AsyncSession, run: AgentRun) -> ResolvedToolset:
        model = await db.get(ModelCatalog, run.model_id) if run.model_id is not None else None
        facts = await _az.resolve_run_policy_facts(db, run, settings=self._settings, skip_agent_access=True)
        src_ctx = ToolSourceContext(self._sessions, model, self._sandbox_manager, self._settings, facts.scope_access_tier, facts)
        registry, active = ToolRegistry(), self._active_sources()
        for src in active:
            for spec in await src.specs(db, run, context=src_ctx):
                registry.register(spec)
        tools, interrupt_on = await registry.resolve(
            db, run, self._sessions, settings=self._settings, sandbox_manager=self._sandbox_manager, model=model, principal=facts.principal
        )
        use_dyn = _should_use_dynamic_loading(registry.specs, self._settings)
        extra_ts = [t for s in active if (fn := getattr(s, "extra_toolsets", None)) for t in await fn(db, run, context=src_ctx, defer_loading=use_dyn)]
        caps = [c for s in active if (fn := getattr(s, "capabilities", None)) for c in await fn(db, run, context=src_ctx)]
        if isinstance(
            fin := finalize_resolved_toolset(
                tools=tools, interrupt_on=interrupt_on, settings=self._settings, tool_specs=registry.specs, extra_toolsets=extra_ts, capabilities=caps
            ),
            str,
        ):
            raise ValueError(fin)
        return fin

    async def close_run(self, run_id: str) -> None:
        try:
            for s in self._active_sources():
                if isinstance(s, RunSessionCloseAware):
                    await s.close_run(run_id)
        finally:
            if self._sandbox_manager is not None:
                await self._sandbox_manager.close_run(run_id)


make_worker_tool_resolver = WorkerToolResolver
