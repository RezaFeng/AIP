# -*- coding: utf-8 -*-
"""统一应用插件装配入口（API / Worker / Test 单一真相源，禁止领域服务反向导入本模块）。"""

from __future__ import annotations

from dataclasses import dataclass
from typing import Literal

from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from app.core.concurrency import QoSLane
from app.core.execution import (
    AttemptRef,
    register_action_budget_authority,
    register_run_event_sink,
    register_run_task_list_store,
    register_system_run_cancel_port,
)
from app.core.registry import (
    freeze_plugin_registries as freeze_plugin_registries,
    is_plugin_registries_frozen as is_plugin_registries_frozen,
    list_plugin_containers as list_plugin_containers,
    unfreeze_plugin_registries as unfreeze_plugin_registries,
)
from app.core.settings import AppSettings
from app.services.agents.service import register_agent_governance_plugins
from app.services.artifacts.store import promote_pending_run_artifacts, register_artifact_plugins
from app.services.automations.dispatcher import register_automation_plugins
from app.services.mcp.tool_source import register_mcp_tool_source
from app.services.memory.extractor import build_default_memory_model_resolver
from app.services.memory.hooks import build_memory_deps, build_memory_runtime_settings, register_memory_plugins
from app.services.memory.policy import register_builtin_scope_adapters
from app.services.memory.service import MemoryDeps
from app.services.projects.hooks import register_project_plugins, register_project_session_digest_updater
from app.services.providers.catalog import (
    register_provider_governance_plugins,
    register_provider_invalidation_broadcaster,
)
from app.services.providers.gateway import (
    RequestContext,
    register_provider_authority_sessions,
    register_provider_lifecycle,
)
from app.services.runtime.attempts import (
    allocate_event_sequences,
    append_running_event,
    persist_run_task_list,
    release_root_budget_action,
    reserve_root_budget_action,
    resolve_root_run_id,
    settle_root_budget_action,
)
from app.services.runtime.contracts import register_run_completion_hook
from app.services.runtime.interrupts import register_builtin_interrupt_handlers
from app.services.runtime.lifecycle import request_cancel_by_system
from app.services.runtime.steps import register_harness_run_state_listeners
from app.services.runtime.streaming.ag_ui import register_ag_ui_delivery_hook
from app.services.runtime.streaming.bus import (
    notify_provider_invalidation,
    notify_run_event,
    register_stream_bus_lifecycle,
)
from app.services.sandbox.lifecycle import register_sandbox_plugins
from app.services.sessions.blackboard import register_session_blackboard_plugin
from app.services.sessions.delegation import (
    register_delegation_plugins,
    set_delegation_artifact_settings,
    set_max_parallel_subagents,
)
from app.services.sessions.service import register_session_plugins, update_session_reply_digest
from app.services.sessions.workspace_tasks import register_workspace_task_plugins
from app.services.skills.tool_source import register_skill_tool_sources
from app.services.spaces.hooks import register_session_digest_updater, register_space_plugins
from app.services.spaces.routing_executor import register_space_routing_plugins
from app.services.tools.execution import register_builtin_tool_sources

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


@dataclass(frozen=True, slots=True)
class PluginAssemblyResult:
    """单次插件装配结果摘要（记录角色、已注册项确定顺序、记忆依赖对象与冻结态）。"""

    role: AssemblyRole
    registered_plugins: tuple[str, ...]
    memory_deps: MemoryDeps | None = None
    frozen: bool = False


class _RuntimeActionBudgetAuthority:
    resolve_root_run_id = staticmethod(resolve_root_run_id)
    reserve_root_budget_action = staticmethod(reserve_root_budget_action)
    settle_root_budget_action = staticmethod(settle_root_budget_action)
    release_root_budget_action = staticmethod(release_root_budget_action)


class _RuntimeEventSink:
    allocate_event_sequences = staticmethod(allocate_event_sequences)
    append_running_event = staticmethod(append_running_event)
    notify_run_event = staticmethod(notify_run_event)


class _RuntimeTaskListStore:
    @staticmethod
    async def persist_run_task_list(
        db: AsyncSession,
        run_id: str,
        attempt: AttemptRef,
        snapshot: dict[str, object],
        *,
        tool_call_id: str | None = None,
    ) -> object:
        return await persist_run_task_list(db, run_id, attempt, snapshot, tool_call_id=tool_call_id)


class _RuntimeSystemCancelPort:
    request_cancel_by_system = staticmethod(request_cancel_by_system)


def register_runtime_execution_ports() -> None:
    """将 Runtime 内核实现单向注入到 app.core.execution 抽象端口，消除下层领域反向导入 runtime。"""
    register_action_budget_authority(_RuntimeActionBudgetAuthority())
    register_run_event_sink(_RuntimeEventSink())
    register_run_task_list_store(_RuntimeTaskListStore())
    register_system_run_cancel_port(_RuntimeSystemCancelPort())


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
    register_runtime_execution_ports()
    if settings is not None:
        set_max_parallel_subagents(settings.run.max_parallel_subagents)
        set_delegation_artifact_settings(settings.artifact)

    registered: list[str] = []

    # 1) 公共核心域插件（API / Worker / Test 共同依赖，固定确定顺序，消除所有模块导入期隐式注册）
    register_builtin_interrupt_handlers()
    registered.append("builtin_interrupt_handlers")
    register_builtin_tool_sources()
    registered.append("builtin_tool_sources")
    register_harness_run_state_listeners()
    registered.append("harness_run_state")
    register_artifact_plugins()
    register_run_completion_hook("artifacts_promotion", promote_pending_run_artifacts)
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
    register_builtin_scope_adapters()
    registered.append("memory_scope_adapters")
    register_space_routing_plugins()
    registered.append("space_routing")
    register_agent_governance_plugins()
    registered.append("agent_governance")
    register_provider_governance_plugins()
    register_provider_invalidation_broadcaster(notify_provider_invalidation)
    if sessions is not None:
        register_provider_authority_sessions(sessions)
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
        register_space_plugins(
            redis_enabled=effective.run.redis_enabled if settings is not None else False,
            max_input_bytes=effective.code_sandbox.max_input_bytes,
        )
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
