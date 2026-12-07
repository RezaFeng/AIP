# -*- coding: utf-8 -*-
# @Time    : 2026-10-25 13:20:00
# @Author  : yangyuexiong
# @File    : tool_registry.py

"""为运行时工具声明权限、审批和恢复边界。"""

import re
from collections.abc import Awaitable, Callable, Sequence
from dataclasses import dataclass, field
from typing import Any, Protocol, runtime_checkable

from langchain_core.tools import BaseTool
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from app.core.settings import AppSettings

from app.core.enums.model import ModelCapability
from app.core.enums.run import RunCallKind, RunState
from app.core.enums.tool import RecoveryPolicy, ToolEffect, ToolKind
from app.core.enums.skill import SkillActivityPhase
from app.models.auth import Admin
from app.models.run import AgentRun
from app.models.base import shanghai_now
from app.models.provider import ModelCatalog
from app.models.provider import ProviderConnection
from app.services.agents.access import can_access_run_agent

RESERVED_TOOL_NAMES = frozenset({"ls", "read_file", "write_file", "edit_file", "glob", "grep", "execute", "task", "write_todos", "tool_search"})
TOOL_SPEC_METADATA_KEY = "y_point_tool_spec"


@dataclass(frozen=True)
class ToolContext:
    sessions: async_sessionmaker[AsyncSession]
    run_id: str
    owner_id: int
    lease_token: str
    settings: AppSettings = field(default_factory=AppSettings)

    async def require_active(self, db: AsyncSession, *, enabled: Callable[[AgentRun], bool]) -> AgentRun:
        """每次工具调用重新核对租约、用户、模型和当前功能开关。"""
        run = await db.get(AgentRun, self.run_id)
        owner = await db.get(Admin, self.owner_id)
        now = shanghai_now(naive=True)
        if (
            run is None
            or run.owner_id != self.owner_id
            or run.state != RunState.RUNNING
            or not self.lease_token
            or run.lease_token != self.lease_token
            or run.lease_expires_at is None
            or run.lease_expires_at <= now
            or not enabled(run)
            or owner is None
            or owner.status != 1
            or owner.is_deleted != 0
        ):
            raise ValueError("工具授权已失效")
        if not await can_access_run_agent(db, run.agent_id, self.owner_id):
            raise ValueError("工具授权已失效")
        if run.model_id is not None:
            model = await db.get(ModelCatalog, run.model_id)
            if model is None or model.status != 1 or model.is_deleted != 0 or ModelCapability.TOOLS not in (model.verified_capabilities or []):
                raise ValueError("工具授权已失效")
            provider = await db.get(ProviderConnection, model.provider_id)
            if provider is None or provider.status != 1 or provider.is_deleted != 0:
                raise ValueError("工具授权已失效")
        return run


@dataclass(frozen=True, slots=True)
class ToolCallAuthResult:
    """单次工具调用前授权与审计元数据结果。"""

    call_kind: RunCallKind = RunCallKind.TOOL
    display_name: str | None = None
    skill_phase: SkillActivityPhase | None = None
    call_timeout: int | None = None
    record_invocation: bool = False
    tool_id: int | None = None
    tool_version: int | None = None
    mcp_connection_id: int | None = None
    mcp_tool_name: str | None = None
    invocation_effect: ToolEffect = ToolEffect.READ


ToolCallAuthorizer = Callable[
    [AsyncSession, AgentRun, str, str, str, frozenset[str] | set[str], frozenset[str] | set[str]],
    Awaitable[ToolCallAuthResult],
]
ToolResultHook = Callable[[AsyncSession, ToolContext | None, str, Any], Awaitable[None]]


@runtime_checkable
class RunSessionCloseAware(Protocol):
    async def close_run(self, run_id: str) -> None: ...


@dataclass(frozen=True, slots=True)
class ToolSourceContext:
    """工具提供者收集本轮 ToolSpec 时的共享只读上下文。"""

    sessions: async_sessionmaker[AsyncSession]
    mcp_provider: Any = None
    model: ModelCatalog | None = None
    code_sandbox_backend: Any = None
    sandbox_manager: Any = None
    settings: AppSettings = field(default_factory=AppSettings)


@dataclass(frozen=True)
class ToolCachePolicy:
    """描述可缓存只读工具的命名空间、版本令牌与缓存约束。"""

    namespace: str
    version_token: str
    ttl_seconds: int | None = None
    max_bytes: int = 8192


@dataclass(frozen=True)
class ToolSpec:
    name: str
    factory: Callable[[ToolContext], BaseTool]
    enabled: Callable[[AgentRun], bool]
    requires_approval: bool
    effect: ToolEffect
    recovery: RecoveryPolicy
    staged: bool = False
    call_kind: RunCallKind = RunCallKind.TOOL
    display_name: str | None = None
    prompt_fragment: str | None = None
    defer_schema: bool = False
    tool_id: int | None = None
    tool_kind: ToolKind | None = None
    record_invocation: bool = False
    checks_skill_reports: bool = False
    policy_verified: bool = False
    require_active_on_resolve: bool = True
    is_available: Callable[[AsyncSession, AgentRun], Awaitable[bool]] | None = None
    authorize_call: ToolCallAuthorizer | None = None
    on_result: ToolResultHook | None = None
    cache_policy: ToolCachePolicy | None = None
    consumes_tool_budget: bool = True
    uses_execution_slot: bool = True


class ToolSource(Protocol):
    """统一工具来源协议：声明本轮运行可用的工具规格及运行时策略。"""

    async def specs(self, db: AsyncSession, run: AgentRun, *, context: ToolSourceContext) -> Sequence[ToolSpec]: ...


_TOOL_SOURCES: dict[str, ToolSource] = {}


def register_tool_source(name: str, source: ToolSource) -> None:
    """按名称幂等注册外部工具来源提供者。"""
    _TOOL_SOURCES[name] = source


def unregister_tool_source(name: str) -> None:
    """移除已注册的外部工具来源提供者。"""
    _TOOL_SOURCES.pop(name, None)


def iter_tool_sources() -> tuple[ToolSource, ...]:
    """返回当前注册的全部扩展工具来源提供者。"""
    return tuple(_TOOL_SOURCES.values())


def attach_tool_spec(tool: BaseTool, spec: ToolSpec) -> BaseTool:
    """在已构建的工具实例上挂载不可篡改的平台规格元数据。"""
    metadata = dict(tool.metadata or {})
    metadata[TOOL_SPEC_METADATA_KEY] = spec
    tool.metadata = metadata
    return tool


def get_tool_spec(tool: BaseTool) -> ToolSpec | None:
    """读取工具实例携带的平台规格元数据。"""
    spec = (getattr(tool, "metadata", None) or {}).get(TOOL_SPEC_METADATA_KEY)
    return spec if isinstance(spec, ToolSpec) else None


class ToolRegistry:
    """保持工具名唯一，并拒绝未声明可核对恢复策略的写工具。"""

    def __init__(self) -> None:
        """初始化按名称索引的工具规格集合。"""
        self._specs: dict[str, ToolSpec] = {}

    def register(self, spec: ToolSpec) -> None:
        """校验工具名称、审批与恢复声明后登记工具规格。"""
        if re.fullmatch(r"[a-z][a-z0-9_]*", spec.name) is None or spec.name in RESERVED_TOOL_NAMES:
            raise ValueError("工具名无效或与运行时内置工具冲突")
        if spec.name in self._specs:
            raise ValueError("工具名重复")
        if spec.effect not in ToolEffect or spec.recovery not in RecoveryPolicy:
            raise ValueError("工具副作用或恢复策略无效")
        if spec.effect == ToolEffect.WRITE and (
            spec.recovery == RecoveryPolicy.SAFE
            or (not spec.policy_verified and not spec.requires_approval and not (spec.staged and spec.recovery == RecoveryPolicy.IDEMPOTENT))
        ):
            raise ValueError("写工具必须经过审批，或仅暂存并具备幂等策略")
        self._specs[spec.name] = spec

    async def resolve(
        self,
        db: AsyncSession,
        run: AgentRun,
        sessions: async_sessionmaker[AsyncSession],
        *,
        settings: AppSettings | None = None,
    ) -> tuple[list[BaseTool], dict[str, bool]]:
        """仅实例化当前运行获准使用的工具，挂载规格元数据并返回审批配置。"""
        selected = [spec for spec in self._specs.values() if spec.enabled(run)]
        if not selected:
            return [], {}
        context = ToolContext(sessions, run.id, run.owner_id, run.lease_token, settings=settings if settings is not None else AppSettings())
        active_required = [spec for spec in selected if spec.require_active_on_resolve]
        if active_required:
            await context.require_active(db, enabled=lambda current: all(spec.enabled(current) for spec in active_required))
        tools = [attach_tool_spec(spec.factory(context), spec) for spec in selected]
        if any(tool.name != spec.name for tool, spec in zip(tools, selected, strict=True)):
            raise ValueError("工具实现名称与注册声明不一致")
        return tools, {spec.name: True for spec in selected if spec.requires_approval}
