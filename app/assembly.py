# -*- coding: utf-8 -*-
"""统一应用插件装配入口（API / Worker / Test 单一真相源，禁止领域服务反向导入本模块）。"""

from __future__ import annotations

from dataclasses import dataclass
from typing import Literal

from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from app.core.concurrency import QoSLane
from app.core.lifespan import freeze_lifespan_hooks, is_lifespan_hooks_frozen, unfreeze_lifespan_hooks
from app.core.settings import AppSettings
from app.services.agents.service import register_agent_governance_plugins
import app.services.artifacts.store as _artifacts_store_mod
from app.services.artifacts.store import register_artifact_plugins
from app.services.auth.hooks import (
    freeze_auth_hook_registries,
    is_auth_hook_registries_frozen,
    unfreeze_auth_hook_registries,
)
from app.services.automations.dispatcher import (
    freeze_automation_registries,
    is_automation_registries_frozen,
    register_automation_plugins,
    unfreeze_automation_registries,
)
import app.services.harness.context as _harness_context_mod
from app.services.mcp.tool_source import register_mcp_tool_source
from app.services.memory.extractor import build_default_memory_model_resolver
from app.services.memory.hooks import build_memory_deps, build_memory_runtime_settings, register_memory_plugins
from app.services.memory.jobs import (
    freeze_memory_source_loader_registry,
    is_memory_source_loader_registry_frozen,
    unfreeze_memory_source_loader_registry,
)
from app.services.memory.policy import register_builtin_scope_adapters
from app.services.memory.protocols import (
    freeze_memory_protocol_registries,
    is_memory_protocol_registries_frozen,
    unfreeze_memory_protocol_registries,
)
from app.services.memory.service import MemoryDeps
from app.services.projects.hooks import register_project_plugins, register_project_session_digest_updater
from app.services.projects.service import (
    freeze_project_registries,
    is_project_registries_frozen,
    unfreeze_project_registries,
)
from app.services.providers.catalog import register_provider_governance_plugins, register_provider_invalidation_broadcaster
from app.services.providers.gateway import RequestContext, register_provider_lifecycle
from app.services.runs.hooks import (
    freeze_run_hook_registries,
    is_run_hook_registries_frozen,
    unfreeze_run_hook_registries,
)
from app.services.runs.interrupts import (
    freeze_interrupt_handler_registry,
    is_interrupt_handler_registry_frozen,
    register_builtin_interrupt_handlers,
    unfreeze_interrupt_handler_registry,
)
from app.services.runs.streaming.ag_ui import register_ag_ui_delivery_hook
from app.services.runs.streaming.bus import (
    freeze_stream_bus_registries,
    is_stream_bus_registries_frozen,
    notify_provider_invalidation,
    register_stream_bus_lifecycle,
    unfreeze_stream_bus_registries,
)
import app.services.sandbox.sessions as _sandbox_sessions_mod
from app.services.sandbox.sessions import register_sandbox_plugins
import app.services.sandbox.workspace as _sandbox_workspace_mod
from app.services.sessions.blackboard import register_session_blackboard_plugin
from app.services.sessions.delegation import (
    freeze_delegation_registries,
    is_delegation_registries_frozen,
    register_delegation_plugins,
    set_delegation_artifact_settings,
    set_max_parallel_subagents,
    unfreeze_delegation_registries,
)
from app.services.sessions.service import register_session_plugins, update_session_reply_digest
from app.services.sessions.workspace_tasks import (
    freeze_workspace_task_registries,
    is_workspace_task_registries_frozen,
    register_workspace_task_plugins,
    unfreeze_workspace_task_registries,
)
from app.services.skills.tool_source import register_skill_tool_sources
from app.services.spaces.hooks import register_session_digest_updater, register_space_plugins
from app.services.spaces.router import (
    freeze_space_routing_registry,
    is_space_routing_registry_frozen,
    unfreeze_space_routing_registry,
)
from app.services.spaces.routing_executor import register_space_routing_plugins
from app.services.spaces.service import (
    freeze_space_lifecycle_registry,
    is_space_lifecycle_registry_frozen,
    unfreeze_space_lifecycle_registry,
)
from app.services.spaces.timeline import (
    freeze_space_timeline_registries,
    is_space_timeline_registries_frozen,
    unfreeze_space_timeline_registries,
)
import app.services.tools.approval as _tools_approval_mod
from app.services.tools.approval import register_tool_approval_interrupt_handler
from app.services.tools.assembly import register_builtin_tool_sources
import app.services.tools.authorization as _tools_authorization_mod
import app.services.tools.registry as _tools_registry_mod

AssemblyRole = Literal["api", "worker", "test"]

CORE_PLUGIN_ORDER: tuple[str, ...] = (
    "builtin_interrupt_handlers",
    "builtin_tool_sources",
    "harness_run_state",
    "artifacts",
    "sandbox",
    "sessions",
    "delegation",
    "skills",
    "mcp",
    "ag_ui_delivery",
    "tool_approval_interrupt",
    "memory_scope_adapters",
    "space_routing",
    "agent_governance",
    "provider_governance",
)

WORKSPACE_DOMAIN_PLUGIN_ORDER: tuple[str, ...] = (
    "session_blackboard",
    "workspace_tasks",
    "automations",
    "spaces",
    "space_session_digest_updater",
    "projects",
    "project_session_digest_updater",
)

_PLUGIN_REGISTRIES_FROZEN: bool = False


def _iter_peer_registry_controls() -> tuple[tuple[object, str, str, str], ...]:
    """收集跨分支工具/产物/沙箱域可选暴露的冻结控制三元组 (module, freeze_fn, unfreeze_fn, is_frozen_fn)。"""
    return (
        (_tools_registry_mod, "freeze_tool_registries", "unfreeze_tool_registries", "is_tool_registries_frozen"),
        (_tools_approval_mod, "freeze_approval_registries", "unfreeze_approval_registries", "is_approval_registries_frozen"),
        (_tools_authorization_mod, "freeze_authorization_registries", "unfreeze_authorization_registries", "is_authorization_registries_frozen"),
        (_artifacts_store_mod, "freeze_artifact_registries", "unfreeze_artifact_registries", "is_artifact_registries_frozen"),
        (_sandbox_sessions_mod, "freeze_sandbox_registries", "unfreeze_sandbox_registries", "is_sandbox_registries_frozen"),
        (_sandbox_workspace_mod, "freeze_workspace_registries", "unfreeze_workspace_registries", "is_workspace_registries_frozen"),
    )


def freeze_plugin_registries() -> None:
    """统一冻结全仓全局插件注册表，冻结后任何 register_* / unregister_* / clear_* 变更均直接抛 RuntimeError。"""
    global _PLUGIN_REGISTRIES_FROZEN
    freeze_lifespan_hooks()
    freeze_run_hook_registries()
    freeze_interrupt_handler_registry()
    freeze_stream_bus_registries()
    freeze_auth_hook_registries()
    freeze_memory_protocol_registries()
    freeze_memory_source_loader_registry()
    freeze_space_lifecycle_registry()
    freeze_space_timeline_registries()
    freeze_space_routing_registry()
    freeze_project_registries()
    freeze_automation_registries()
    freeze_delegation_registries()
    freeze_workspace_task_registries()
    for mod, freeze_name, _unfreeze_name, _check_name in _iter_peer_registry_controls():
        fn = getattr(mod, freeze_name, None)
        if callable(fn):
            fn()
    _PLUGIN_REGISTRIES_FROZEN = True


def unfreeze_plugin_registries() -> None:
    """统一解冻全仓全局插件注册表（仅供受控测试夹具打桩与重置使用）。"""
    global _PLUGIN_REGISTRIES_FROZEN
    unfreeze_lifespan_hooks()
    unfreeze_run_hook_registries()
    unfreeze_interrupt_handler_registry()
    unfreeze_stream_bus_registries()
    unfreeze_auth_hook_registries()
    unfreeze_memory_protocol_registries()
    unfreeze_memory_source_loader_registry()
    unfreeze_space_lifecycle_registry()
    unfreeze_space_timeline_registries()
    unfreeze_space_routing_registry()
    unfreeze_project_registries()
    unfreeze_automation_registries()
    unfreeze_delegation_registries()
    unfreeze_workspace_task_registries()
    for mod, _freeze_name, unfreeze_name, _check_name in _iter_peer_registry_controls():
        fn = getattr(mod, unfreeze_name, None)
        if callable(fn):
            fn()
    _PLUGIN_REGISTRIES_FROZEN = False


def is_plugin_registries_frozen() -> bool:
    """返回全仓插件注册表是否处于冻结态。"""
    core_frozen = all(
        (
            _PLUGIN_REGISTRIES_FROZEN,
            is_lifespan_hooks_frozen(),
            is_run_hook_registries_frozen(),
            is_interrupt_handler_registry_frozen(),
            is_stream_bus_registries_frozen(),
            is_auth_hook_registries_frozen(),
            is_memory_protocol_registries_frozen(),
            is_memory_source_loader_registry_frozen(),
            is_space_lifecycle_registry_frozen(),
            is_space_timeline_registries_frozen(),
            is_space_routing_registry_frozen(),
            is_project_registries_frozen(),
            is_automation_registries_frozen(),
            is_delegation_registries_frozen(),
            is_workspace_task_registries_frozen(),
        )
    )
    if not core_frozen:
        return False
    for mod, _freeze_name, _unfreeze_name, check_name in _iter_peer_registry_controls():
        check_fn = getattr(mod, check_name, None)
        if callable(check_fn) and not bool(check_fn()):
            return False
    return True


@dataclass(frozen=True, slots=True)
class PluginAssemblyResult:
    """单次插件装配结果摘要（记录角色、已注册项确定顺序、记忆依赖对象与冻结态）。"""

    role: AssemblyRole
    registered_plugins: tuple[str, ...]
    memory_deps: MemoryDeps | None = None
    frozen: bool = False


def build_runtime_memory_deps(
    *,
    settings: AppSettings,
    sessions: async_sessionmaker[AsyncSession],
    dialect_name: str,
) -> MemoryDeps:
    """按显式 AppSettings 与数据库会话工厂构造共享 MemoryDeps。"""
    mem = settings.memory
    redis_enabled = settings.run.redis_enabled
    return build_memory_deps(
        sessions,
        dialect_name=dialect_name,
        settings=build_memory_runtime_settings(mem, redis_enabled=redis_enabled),
        model_resolver=build_default_memory_model_resolver(
            sessions,
            redis_enabled=redis_enabled,
            rerank_enabled=mem.rerank_enabled,
            interactive_context=lambda tid: RequestContext(tenant_id=tid, qos_lane=QoSLane.P0_INTERACTIVE),
            background_context=lambda tid: RequestContext(tenant_id=tid, qos_lane=QoSLane.P2_BACKGROUND),
        ),
    )


def assemble_plugins(
    *,
    role: AssemblyRole,
    settings: AppSettings | None = None,
    sessions: async_sessionmaker[AsyncSession] | None = None,
    dialect_name: str | None = None,
    include_workspace_domains: bool | None = None,
    include_memory: bool | None = None,
    freeze: bool | None = None,
) -> PluginAssemblyResult:
    """按确定顺序幂等注册共享与角色差异插件，并在 API/Worker 角色装配完成后自动冻结全仓注册表：
    - `test`：仅注册核心域插件，默认保持未冻结态便于单测打桩；
    - `worker`：注册核心域 + 协作/项目/自动化工作区插件 + 记忆插件，完成后默认冻结；
    - `api`：在 `worker` 共享集基础上额外注册 API 专属 `provider_lifecycle` 与 `stream_bus_lifecycle` 关闭钩子，完成后默认冻结。
    """
    effective = settings if settings is not None else AppSettings()
    if settings is not None:
        set_max_parallel_subagents(settings.run.max_parallel_subagents)
        set_delegation_artifact_settings(settings.artifact)

    registered: list[str] = []

    # 1) 公共核心域插件（API / Worker / Test 共同依赖，固定确定顺序，消除所有模块导入期隐式注册）
    register_builtin_interrupt_handlers()
    registered.append("builtin_interrupt_handlers")
    register_builtin_tool_sources()
    registered.append("builtin_tool_sources")
    harness_listener_reg = getattr(_harness_context_mod, "register_harness_run_state_listeners", None)
    if callable(harness_listener_reg):
        harness_listener_reg()
    registered.append("harness_run_state")
    register_artifact_plugins()
    registered.append("artifacts")
    register_sandbox_plugins()
    registered.append("sandbox")
    register_session_plugins()
    registered.append("sessions")
    register_delegation_plugins()
    registered.append("delegation")
    register_skill_tool_sources()
    registered.append("skills")
    register_mcp_tool_source()
    registered.append("mcp")
    register_ag_ui_delivery_hook()
    registered.append("ag_ui_delivery")
    register_tool_approval_interrupt_handler()
    registered.append("tool_approval_interrupt")
    register_builtin_scope_adapters()
    registered.append("memory_scope_adapters")
    register_space_routing_plugins()
    registered.append("space_routing")
    register_agent_governance_plugins()
    registered.append("agent_governance")
    register_provider_governance_plugins()
    register_provider_invalidation_broadcaster(notify_provider_invalidation)
    registered.append("provider_governance")

    # 2) 运行态工作区/协作/自动化插件（API / Worker 默认启用；Test 按需启用）
    enable_workspace_domains = role in {"api", "worker"} if include_workspace_domains is None else include_workspace_domains
    if enable_workspace_domains:
        register_session_blackboard_plugin()
        registered.append("session_blackboard")
        register_workspace_task_plugins()
        registered.append("workspace_tasks")
        register_automation_plugins(settings=settings.automation if settings is not None else None)
        registered.append("automations")
        register_space_plugins(redis_enabled=effective.run.redis_enabled if settings is not None else False)
        registered.append("spaces")
        register_session_digest_updater(update_session_reply_digest)
        registered.append("space_session_digest_updater")
        register_project_plugins(max_input_bytes=effective.code_sandbox.max_input_bytes)
        registered.append("projects")
        register_project_session_digest_updater(update_session_reply_digest)
        registered.append("project_session_digest_updater")

    # 3) 记忆插件（需要显式会话工厂与数据库方言）
    enable_memory = role in {"api", "worker"} if include_memory is None else include_memory
    memory_deps: MemoryDeps | None = None
    if enable_memory:
        if sessions is None or not dialect_name:
            raise ValueError("启用记忆插件装配时必须显式传入 sessions 与 dialect_name")
        memory_deps = build_runtime_memory_deps(
            settings=effective,
            sessions=sessions,
            dialect_name=dialect_name,
        )
        register_memory_plugins(memory_deps)
        registered.append("memory")

    # 4) 角色专属钩子：仅 API 进程将供应商网关优雅排空与流复用中心关闭挂入 FastAPI lifespan（Worker 在退出阶段显式关闭）
    if role == "api":
        register_provider_lifecycle()
        registered.append("provider_lifecycle")
        register_stream_bus_lifecycle()
        registered.append("stream_bus_lifecycle")

    should_freeze = (role in {"api", "worker"}) if freeze is None else bool(freeze)
    if should_freeze:
        freeze_plugin_registries()

    return PluginAssemblyResult(
        role=role,
        registered_plugins=tuple(registered),
        memory_deps=memory_deps,
        frozen=should_freeze,
    )
