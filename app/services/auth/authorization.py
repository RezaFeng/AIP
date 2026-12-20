# -*- coding: utf-8 -*-
"""统一工具授权入口、运行期策略事实解析与资源事实注册表（Stage 2A 单一真相源）。"""

from __future__ import annotations

from collections.abc import Awaitable, Callable, Mapping, Sequence
from dataclasses import dataclass
from typing import Any, Protocol

from sqlalchemy import inspect as sa_inspect, or_, select, tuple_
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.custom_exception import CustomException
from app.core.enums.agent import AgentWorkspaceMode
from app.core.enums.governance import PermissionCode, ResourceType, RoleSubjectType, TenantMemberStatus
from app.core.enums.run import RunCallKind, RunTriggerSource
from app.core.enums.tool import (
    ACCESS_TIER_RANK,
    CapabilityOperation,
    ToolApprovalMode,
    ToolAuthReason,
    ToolEffect,
    narrow_access_tier,
)
from app.core.registry import PluginRegistry
from app.core.security import build_actor_context, build_execution_principal_from_run, parse_org_path_ids
from app.core.settings import AppSettings
from app.core.tenant import TenantScopeMode, get_tenant_scope, system_cross_tenant_scope, tenant_scope
from app.models.agent import AgentConfig
from app.models.auth import Admin
from app.models.base import shanghai_now
from app.models.governance import ResourceGrant, Role, RoleBinding
from app.models.run import AgentRun
from app.models.tenant import MemberOrgAffiliation, OrgUnit, Tenant, TenantMember
from app.services.auth.delegation import (
    HARD_APPROVAL_CONSTRAINTS,
    ArtifactPublishLimits,
    Capability,
    DelegationLimits,
    ToolAuthorizationDecision,
    ToolBinding,
    ToolDefinition,
    ToolPolicyFacts,
    ToolSearchMetadata,
    agent_delegation_capability,
    artifact_capability,
    automation_capability,
    build_auth_denial_json,
    compose_tool_authorization,
    evaluate_required_capability,
    infer_tool_capability,
    intersect_capabilities,
    intersect_capability_constraints,
    intersect_capability_layers,
    mcp_capability,
    memory_capability,
    resolve_artifact_publish_limits,
    resolve_delegation_limits,
    sandbox_capability,
    tighten_authorization_decisions,
    workspace_capability,
)
from app.services.auth.grants import (
    GrantPrincipalContext,
    build_platform_principal_tuples,
    build_principal_tuples,
    load_effective_grants,
    resolve_principal_context,
)
from app.services.auth.identity import resolve_run_execution_principal
from app.services.auth.tenants import get_live_tenant_row, has_any_tenant_member_record, has_any_tenant_record

__all__ = [
    "HARD_APPROVAL_CONSTRAINTS",
    "ArtifactPublishLimits",
    "Capability",
    "DelegationLimits",
    "DomainExecutionFact",
    "LiveArtifactPublishPolicy",
    "ResourceAuthorizationFact",
    "RunAccessTierProvider",
    "RunExecutionFactProvider",
    "ToolAuthorizationDecision",
    "ToolBinding",
    "ToolDefinition",
    "ToolPolicyFacts",
    "ToolResourceFactResolver",
    "ToolSearchMetadata",
    "agent_delegation_capability",
    "artifact_capability",
    "automation_capability",
    "build_auth_denial_json",
    "check_run_agent_execution_allowed",
    "compose_tool_authorization",
    "evaluate_required_capability",
    "get_resource_fact_resolver",
    "infer_tool_capability",
    "intersect_capabilities",
    "intersect_capability_constraints",
    "intersect_capability_layers",
    "mcp_capability",
    "memory_capability",
    "register_resource_fact_resolver",
    "register_run_access_tier_provider",
    "register_run_execution_fact_provider",
    "resolve_artifact_publish_limits",
    "resolve_delegation_limits",
    "resolve_live_artifact_publish_policy",
    "resolve_run_access_tier",
    "resolve_run_policy_facts",
    "sandbox_capability",
    "tighten_authorization_decisions",
    "unregister_resource_fact_resolver",
    "unregister_run_access_tier_provider",
    "unregister_run_execution_fact_provider",
    "workspace_capability",
]


@dataclass(frozen=True, slots=True)
class ResourceAuthorizationFact:
    """资源域（如 MCP）在调用前实时解析的资源事实，统一交由 compose_tool_authorization 产出唯一决策。"""

    resource_valid: bool = True
    resource_denial_reason: ToolAuthReason | None = None
    resource_denial_message: str = ""
    resource_published: bool = True
    credentials_available: bool = True
    resource_ceiling_tier: str | None = None
    grant_access_tier: str | None = None
    binding_access_tier: str | None = None
    extra_constraints: tuple[str, ...] = ()
    require_all: bool = False
    policy_version: str | None = None
    credential_ref: str | None = None
    binding_version: str | None = None
    published_version: int | None = None
    effective_effect: ToolEffect | None = None
    call_kind: RunCallKind | None = None
    call_timeout: int | None = None
    display_name: str | None = None
    verified_snapshot: Any = None
    resource_capability: Capability | None = None
    session_grant_token: Mapping[str, Any] | None = None
    on_session_grant_allowed: Callable[[AsyncSession, AgentRun, str], Awaitable[None]] | None = None


@dataclass(frozen=True, slots=True)
class DomainExecutionFact:
    """资源域批量返回的运行期执行事实（供授权交集一次性消费，避免逐工具查询）。"""

    allowed: bool = True
    denial_reason: ToolAuthReason | None = None
    denial_message: str = ""
    access_tier: str | None = None
    delegator_user_id: int | None = None


RunAccessTierProvider = Callable[[AsyncSession, AgentRun], Awaitable[str | None]]


class RunExecutionFactProvider(Protocol):
    async def __call__(self, db: AsyncSession, run: AgentRun) -> DomainExecutionFact | None: ...


class ToolResourceFactResolver(Protocol):
    async def __call__(
        self,
        db: AsyncSession,
        run: AgentRun,
        spec: Any,
        *,
        facts: ToolPolicyFacts,
        settings: AppSettings,
        tool_call_id: str,
        request_call_id: str,
        lease_token: str,
        session_allowed_names: frozenset[str] | set[str],
        approved_call_ids: frozenset[str] | set[str],
    ) -> ResourceAuthorizationFact: ...


_RUN_ACCESS_TIER_PROVIDERS: PluginRegistry[str, RunAccessTierProvider] = PluginRegistry(
    "auth.authorization.run_access_tier_providers"
)
_RUN_EXECUTION_FACT_PROVIDERS: PluginRegistry[str, RunExecutionFactProvider] = PluginRegistry(
    "auth.authorization.run_execution_fact_providers"
)
_RESOURCE_FACT_RESOLVERS: PluginRegistry[str, ToolResourceFactResolver] = PluginRegistry(
    "auth.authorization.resource_fact_resolvers"
)


def register_run_access_tier_provider(name: str, provider: RunAccessTierProvider) -> None:
    _RUN_ACCESS_TIER_PROVIDERS.register(name, provider)


def unregister_run_access_tier_provider(name: str) -> None:
    _RUN_ACCESS_TIER_PROVIDERS.unregister(name)


def register_run_execution_fact_provider(name: str, provider: RunExecutionFactProvider) -> None:
    _RUN_EXECUTION_FACT_PROVIDERS.register(name, provider)


def unregister_run_execution_fact_provider(name: str) -> None:
    _RUN_EXECUTION_FACT_PROVIDERS.unregister(name)


def register_resource_fact_resolver(resource_type: str, resolver: ToolResourceFactResolver) -> None:
    _RESOURCE_FACT_RESOLVERS.register(resource_type, resolver)


def unregister_resource_fact_resolver(resource_type: str) -> None:
    _RESOURCE_FACT_RESOLVERS.unregister(resource_type)


def get_resource_fact_resolver(resource_type: str) -> ToolResourceFactResolver | None:
    return _RESOURCE_FACT_RESOLVERS.get(resource_type)


async def check_run_agent_execution_allowed(db: AsyncSession, run: AgentRun) -> bool:
    """复核已注册的智能体执行授权事实提供方（由 agents 域注入，确保 auth 零反向依赖）。"""
    provider = _RUN_EXECUTION_FACT_PROVIDERS.get("agent_access")
    if provider is None:
        return True
    fact = await provider(db, run)
    if fact is None:
        return True
    return bool(fact.allowed)


async def resolve_run_access_tier(db: AsyncSession, run: AgentRun) -> str | None:
    tiers: list[str] = []
    for provider in tuple(_RUN_ACCESS_TIER_PROVIDERS.values()):
        tier = await provider(db, run)
        if tier is not None:
            tiers.append(tier)
    if not tiers:
        return None
    # 保留无效档位原样透传给 compose_tool_authorization 做 fail-closed 拒绝，合法多档位取交集收紧
    if any(str(t) not in ACCESS_TIER_RANK and str(t) != ToolApprovalMode.INHERIT.value for t in tiers):
        return next(str(t) for t in tiers if str(t) not in ACCESS_TIER_RANK and str(t) != ToolApprovalMode.INHERIT.value)
    return narrow_access_tier(*tiers)


async def _walk_delegation_chain(
    db: AsyncSession,
    run: AgentRun,
    *,
    max_depth: int = 8,
    live: bool = False,
) -> tuple[tuple[str, ...], AgentRun | None, tuple[AgentRun, ...]]:
    """从数据库服务端追溯父运行/转交链路，返回 `(delegation_chain, immediate_origin_run, ancestors_from_root)`。"""
    hops: list[str] = [run.id]
    ancestors: list[AgentRun] = []
    seen: set[str] = {run.id}
    origin_id = run.parent_run_id or run.handoff_from_run_id
    immediate_origin: AgentRun | None = None
    cur_id = origin_id
    depth = 0
    while cur_id and cur_id not in seen and depth < max_depth:
        seen.add(cur_id)
        hops.append(cur_id)
        if live:
            parent = await db.scalar(
                select(AgentRun)
                .where(AgentRun.id == cur_id)
                .execution_options(populate_existing=True)
            )
        else:
            parent = await db.get(AgentRun, cur_id)
        if immediate_origin is None:
            immediate_origin = parent
        if parent is None:
            break
        ancestors.append(parent)
        cur_id = parent.parent_run_id or parent.handoff_from_run_id
        depth += 1
    hops.reverse()
    ancestors.reverse()
    return tuple(hops), immediate_origin, tuple(ancestors)


def _validate_delegation_boundary(run: AgentRun, origin: AgentRun | None) -> tuple[ToolAuthReason, str] | None:
    """校验子代理/受控转交不得跨租户、不得漂移作用域、不得突破父运行能力与工作区上限。"""
    if run.parent_run_id is None and run.handoff_from_run_id is None:
        return None
    if origin is None or origin.is_deleted != 0:
        return ToolAuthReason.DELEGATION_SCOPE_MISMATCH, "委派或转交来源运行不存在"
    if int(run.tenant_id) != int(origin.tenant_id):
        return ToolAuthReason.TENANT_MISMATCH, "子任务或转交运行禁止跨租户执行"
    if run.space_id != origin.space_id or run.project_id != origin.project_id:
        return ToolAuthReason.DELEGATION_SCOPE_MISMATCH, "子任务或转交运行与父任务作用域不匹配"
    # 父运行工作区为 readonly 时，子任务禁止扩大为 shared / isolated
    if (
        str(origin.workspace_mode or "") == AgentWorkspaceMode.READONLY.value
        and str(run.workspace_mode or "") != AgentWorkspaceMode.READONLY.value
    ):
        return ToolAuthReason.DELEGATION_CAPABILITY_ESCALATION, "子任务工作区权限超出父任务只读上限"
    # 委派子代理内置能力不得超出父任务能力上限（handoff 由目标专职 Agent 独立鉴权）
    if run.parent_run_id is not None and str(run.trigger_source or "") == RunTriggerSource.DELEGATION.value:
        parent_caps = set(origin.agent_builtin_capabilities or ())
        child_caps = set(run.agent_builtin_capabilities or ())
        if not child_caps.issubset(parent_caps):
            return ToolAuthReason.DELEGATION_CAPABILITY_ESCALATION, "子任务内置能力集合超出父任务可委托上限"
    return None


def _parse_optional_nonneg_int(raw: Any) -> int | None:
    if isinstance(raw, int) and not isinstance(raw, bool) and raw >= 0:
        return raw
    return None


def _parse_optional_positive_float(raw: Any) -> float | None:
    if isinstance(raw, (int, float)) and not isinstance(raw, bool) and float(raw) > 0:
        return float(raw)
    return None


def _parse_optional_str_tuple(raw: Any) -> tuple[str, ...] | None:
    if not isinstance(raw, (list, tuple, set, frozenset)):
        return None
    cleaned = tuple(sorted({str(item).strip() for item in raw if isinstance(item, str) and item.strip()}))
    return cleaned or None


def _parse_explicit_capabilities(raw: Any) -> list[Capability]:
    if not isinstance(raw, list):
        return []
    parsed: list[Capability] = []
    for item in raw:
        if not isinstance(item, Mapping):
            continue
        res = item.get("resource")
        op = item.get("operation")
        if not res or not op:
            continue
        constraints = item.get("constraints")
        kwargs = dict(constraints) if isinstance(constraints, Mapping) else {}
        try:
            parsed.append(Capability.of(str(res), str(op), **kwargs))
        except ValueError:
            continue
    return parsed


def _build_platform_capabilities(settings: AppSettings) -> tuple[Capability, ...]:
    """从服务端配置构造平台级安全上限 Capability 集合（沙箱计算/禁网、交付物配额、委派深度与单轮/窗口独立预算）。"""
    platform_per_window = max(1, int(settings.run.max_subagents_per_session_window))
    platform_per_run = min(max(1, int(settings.run.max_subagents_per_turn)), platform_per_window)
    return (
        sandbox_capability(
            network_enabled=not bool(settings.code_sandbox.enable_network_deny_policy),
            max_cpu_cores=float(settings.code_sandbox.platform_max_cpus),
            max_memory_mb=int(settings.code_sandbox.platform_max_memory_mib),
            max_timeout_seconds=int(settings.code_sandbox.timeout_seconds),
        ),
        artifact_capability(CapabilityOperation.READ),
        artifact_capability(
            CapabilityOperation.PUBLISH,
            max_file_bytes=int(settings.artifact.generated_max_bytes),
            max_total_bytes=int(settings.artifact.owner_max_bytes),
            max_file_count=int(settings.artifact.owner_max_files),
        ),
        agent_delegation_capability(
            max_depth=max(1, int(settings.run.max_delegation_depth)),
            max_children_per_run=platform_per_run,
            max_children_per_window=platform_per_window,
            max_subagent_budget=platform_per_window,
        ),
    )


@dataclass(frozen=True, slots=True)
class LiveArtifactPublishPolicy:
    """授权域实时终审产出的产物发布策略裁决（绕过 Session 缓存，拒绝态严格 fail-closed）。"""

    allowed: bool
    limits: ArtifactPublishLimits
    denial_reason: ToolAuthReason | None = None
    denial_message: str = ""
    policy_facts: ToolPolicyFacts | None = None


@dataclass(frozen=True, slots=True)
class _TenantPolicySnapshot:
    active: bool
    denial_message: str = ""
    tenant_ceiling: str | None = None
    workspace_mode_ceiling: str | None = None
    sandbox_network_enabled: bool = False
    sandbox_max_cpu_cores: float = 1.0
    sandbox_max_memory_mb: int = 512
    sandbox_max_timeout_seconds: int = 120
    artifact_max_file_bytes: int = 10 * 1024 * 1024
    artifact_max_total_bytes: int = 100 * 1024 * 1024
    artifact_max_file_count: int = 100
    raw_artifact_max_file_bytes: int | None = None
    raw_artifact_max_total_bytes: int | None = None
    raw_artifact_max_file_count: int | None = None
    max_delegation_depth: int = 2
    max_children_per_run: int = 24
    max_subagent_budget: int = 48
    allowed_builtin_capabilities: tuple[str, ...] | None = None
    capabilities: tuple[Capability, ...] = ()


async def _resolve_tenant_policy_snapshot(
    db: AsyncSession,
    tenant_id: int,
    settings: AppSettings,
    *,
    live: bool = False,
    fail_closed_missing: bool = False,
) -> _TenantPolicySnapshot:
    """从 Tenant.governance_policy / quota_policy 与平台配置交集构造租户层能力上限快照。"""
    tenant = await get_live_tenant_row(db, tenant_id) if live else await db.get(Tenant, tenant_id)
    if tenant is not None:
        if tenant.is_deleted != 0 or tenant.status != 1:
            return _TenantPolicySnapshot(active=False, denial_message="所属租户已停用或已删除")
    elif fail_closed_missing:
        bind = db.get_bind()
        is_sqlite = bind is not None and bind.dialect.name == "sqlite"
        is_bare_sqlite_unit_env = (
            is_sqlite
            and int(tenant_id) == 1
            and not await has_any_tenant_record(db)
            and not await has_any_tenant_member_record(db)
        )
        if not is_bare_sqlite_unit_env:
            return _TenantPolicySnapshot(active=False, denial_message="所属租户不存在或已删除")

    gov: dict[str, Any] = dict(tenant.governance_policy or {}) if tenant is not None else {}
    quota: dict[str, Any] = dict(tenant.quota_policy or {}) if tenant is not None else {}

    def _pick(key: str) -> Any:
        if key in gov and gov[key] is not None:
            return gov[key]
        if key in quota and quota[key] is not None:
            return quota[key]
        return None

    platform_net = not bool(settings.code_sandbox.enable_network_deny_policy)
    raw_net = _pick("sandbox_network_enabled")
    tenant_net = platform_net and (bool(raw_net) if isinstance(raw_net, bool) else True)

    platform_cpu = float(settings.code_sandbox.platform_max_cpus)
    raw_cpu = _parse_optional_positive_float(_pick("sandbox_max_cpu_cores"))
    tenant_cpu = min(platform_cpu, raw_cpu) if raw_cpu is not None else platform_cpu

    platform_mem = int(settings.code_sandbox.platform_max_memory_mib)
    raw_mem = _parse_optional_nonneg_int(_pick("sandbox_max_memory_mb"))
    tenant_mem = min(platform_mem, raw_mem) if raw_mem is not None and raw_mem > 0 else platform_mem

    platform_timeout = int(settings.code_sandbox.timeout_seconds)
    raw_timeout = _parse_optional_nonneg_int(_pick("sandbox_max_timeout_seconds"))
    tenant_timeout = min(platform_timeout, raw_timeout) if raw_timeout is not None and raw_timeout > 0 else platform_timeout

    platform_file_bytes = int(settings.artifact.generated_max_bytes)
    raw_file_bytes = _parse_optional_nonneg_int(_pick("artifact_max_file_bytes"))
    tenant_file_bytes = min(platform_file_bytes, raw_file_bytes) if raw_file_bytes is not None else platform_file_bytes

    platform_total_bytes = int(settings.artifact.owner_max_bytes)
    raw_total_bytes = _parse_optional_nonneg_int(_pick("artifact_max_total_bytes"))
    tenant_total_bytes = min(platform_total_bytes, raw_total_bytes) if raw_total_bytes is not None else platform_total_bytes

    platform_file_count = int(settings.artifact.owner_max_files)
    raw_file_count = _parse_optional_nonneg_int(_pick("artifact_max_file_count"))
    tenant_file_count = min(platform_file_count, raw_file_count) if raw_file_count is not None else platform_file_count

    platform_max_depth = max(1, int(settings.run.max_delegation_depth))
    raw_max_depth = _parse_optional_nonneg_int(_pick("max_delegation_depth"))
    tenant_max_depth = min(platform_max_depth, raw_max_depth) if raw_max_depth is not None else platform_max_depth

    platform_window_sub_budget = max(1, int(settings.run.max_subagents_per_session_window))
    raw_window_budget = _parse_optional_nonneg_int(_pick("max_children_per_window"))
    raw_sub_budget = _parse_optional_nonneg_int(_pick("max_subagent_budget"))
    tenant_sub_budget = platform_window_sub_budget
    if raw_window_budget is not None:
        tenant_sub_budget = min(tenant_sub_budget, raw_window_budget)
    if raw_sub_budget is not None:
        tenant_sub_budget = min(tenant_sub_budget, raw_sub_budget)

    platform_per_run_budget = min(max(1, int(settings.run.max_subagents_per_turn)), platform_window_sub_budget)
    raw_per_run_budget = _parse_optional_nonneg_int(_pick("max_children_per_run"))
    if raw_per_run_budget is None:
        raw_per_run_budget = _parse_optional_nonneg_int(_pick("max_subagents_per_turn"))
    tenant_per_run_budget = (
        min(platform_per_run_budget, raw_per_run_budget, tenant_sub_budget)
        if raw_per_run_budget is not None
        else min(platform_per_run_budget, tenant_sub_budget)
    )

    raw_ceiling = gov.get("tool_access_tier_ceiling")
    if raw_ceiling is None:
        raw_ceiling = gov.get("access_tier_ceiling")
    tenant_ceiling = str(raw_ceiling) if raw_ceiling is not None else None

    raw_ws_ceiling = gov.get("workspace_mode_ceiling")
    tenant_ws_ceiling = str(raw_ws_ceiling).strip() if isinstance(raw_ws_ceiling, str) and raw_ws_ceiling.strip() else None
    tenant_allowed_builtins = _parse_optional_str_tuple(gov.get("allowed_builtin_capabilities"))

    caps: list[Capability] = [
        sandbox_capability(
            network_enabled=tenant_net,
            max_cpu_cores=tenant_cpu,
            max_memory_mb=tenant_mem,
            max_timeout_seconds=tenant_timeout,
            workspace_mode=tenant_ws_ceiling,
        ),
        artifact_capability(CapabilityOperation.READ),
        artifact_capability(
            CapabilityOperation.PUBLISH,
            max_file_bytes=tenant_file_bytes,
            max_total_bytes=tenant_total_bytes,
            max_file_count=tenant_file_count,
        ),
        agent_delegation_capability(
            max_depth=tenant_max_depth,
            max_children_per_run=tenant_per_run_budget,
            max_children_per_window=tenant_sub_budget,
            max_subagent_budget=tenant_sub_budget,
            allowed_builtin_capabilities=tenant_allowed_builtins,
        ),
        memory_capability(CapabilityOperation.READ, tenant_id=tenant_id),
        memory_capability(CapabilityOperation.WRITE, tenant_id=tenant_id),
    ]
    if tenant_ws_ceiling is not None:
        caps.append(workspace_capability(CapabilityOperation.READ, workspace_mode=tenant_ws_ceiling))
        caps.append(workspace_capability(CapabilityOperation.WRITE, workspace_mode=tenant_ws_ceiling))

    explicit_caps = _parse_explicit_capabilities(gov.get("capabilities"))
    if explicit_caps:
        existing_resources = {c.resource for c in caps}
        caps = list(intersect_capability_layers(caps, explicit_caps))
        for ec in explicit_caps:
            if ec.resource not in existing_resources and ec not in caps:
                caps.append(ec)

    return _TenantPolicySnapshot(
        active=True,
        tenant_ceiling=tenant_ceiling,
        workspace_mode_ceiling=tenant_ws_ceiling,
        sandbox_network_enabled=tenant_net,
        sandbox_max_cpu_cores=tenant_cpu,
        sandbox_max_memory_mb=tenant_mem,
        sandbox_max_timeout_seconds=tenant_timeout,
        artifact_max_file_bytes=tenant_file_bytes,
        artifact_max_total_bytes=tenant_total_bytes,
        artifact_max_file_count=tenant_file_count,
        raw_artifact_max_file_bytes=raw_file_bytes,
        raw_artifact_max_total_bytes=raw_total_bytes,
        raw_artifact_max_file_count=raw_file_count,
        max_delegation_depth=tenant_max_depth,
        max_children_per_run=tenant_per_run_budget,
        max_subagent_budget=tenant_sub_budget,
        allowed_builtin_capabilities=tenant_allowed_builtins,
        capabilities=tuple(caps),
    )


_WS_MODE_RANK: dict[str, int] = {
    AgentWorkspaceMode.READONLY.value: 0,
    AgentWorkspaceMode.ISOLATED.value: 1,
    AgentWorkspaceMode.SHARED.value: 2,
}


def _narrow_ws_mode(a: str, b: str | None) -> str:
    if b is None:
        return a if a in _WS_MODE_RANK else AgentWorkspaceMode.READONLY.value
    sa, sb = str(a), str(b)
    if sa not in _WS_MODE_RANK or sb not in _WS_MODE_RANK:
        return AgentWorkspaceMode.READONLY.value
    return sa if _WS_MODE_RANK[sa] <= _WS_MODE_RANK[sb] else sb


def _merge_narrow_tier(current: str | None, extra: str | None) -> str | None:
    if extra is None or str(extra) == ToolApprovalMode.INHERIT.value:
        return current
    if current is None or str(current) == ToolApprovalMode.INHERIT.value:
        return str(extra)
    if str(current) not in ACCESS_TIER_RANK:
        return str(current)
    if str(extra) not in ACCESS_TIER_RANK:
        return str(extra)
    return narrow_access_tier(str(current), str(extra))


def _extract_agent_grant_narrowing(
    grants: Sequence[ResourceGrant],
) -> dict[str, Any]:
    """聚合主体在目标 Agent 上命中的多条 ResourceGrant 策略载荷（多授权取最宽授权并集，供上层求交收紧）。"""
    if not grants:
        return {}
    payloads = [dict(g.policy_payload or {}) for g in grants]
    result: dict[str, Any] = {}

    # access_tier：仅当所有命中授权均显式指定非 inherit 档位时收敛
    tier_values: list[str] = []
    all_have_tier = True
    for p in payloads:
        raw_t = p.get("access_tier")
        if raw_t is None or str(raw_t) == ToolApprovalMode.INHERIT.value:
            all_have_tier = False
            break
        tier_values.append(str(raw_t))
    if all_have_tier and tier_values:
        if any(t not in ACCESS_TIER_RANK for t in tier_values):
            result["access_tier"] = next(t for t in tier_values if t not in ACCESS_TIER_RANK)
        else:
            result["access_tier"] = max(tier_values, key=lambda t: ACCESS_TIER_RANK[t])

    # workspace_mode：仅当所有命中授权均声明 workspace_mode 时取最宽档位
    ws_rank = {
        AgentWorkspaceMode.READONLY.value: 0,
        AgentWorkspaceMode.ISOLATED.value: 1,
        AgentWorkspaceMode.SHARED.value: 2,
    }
    ws_values = [str(p["workspace_mode"]).strip() for p in payloads if isinstance(p.get("workspace_mode"), str) and str(p["workspace_mode"]).strip()]
    if len(ws_values) == len(payloads) and ws_values:
        result["workspace_mode"] = max(ws_values, key=lambda m: ws_rank.get(m, -1))

    for num_key in (
        "max_delegation_depth",
        "max_children_per_run",
        "max_children_per_window",
        "max_subagent_budget",
        "artifact_max_file_bytes",
        "artifact_max_total_bytes",
        "artifact_max_file_count",
    ):
        nums = [_parse_optional_nonneg_int(p.get(num_key)) for p in payloads]
        if all(n is not None for n in nums):
            result[num_key] = max(n for n in nums if n is not None)

    net_flags = [p.get("sandbox_network_enabled") for p in payloads if isinstance(p.get("sandbox_network_enabled"), bool)]
    if len(net_flags) == len(payloads) and not any(net_flags):
        result["sandbox_network_enabled"] = False

    builtin_sets = [_parse_optional_str_tuple(p.get("allowed_builtin_capabilities")) for p in payloads]
    if all(s is not None for s in builtin_sets):
        merged_builtins: set[str] = set()
        for s in builtin_sets:
            if s is not None:
                merged_builtins.update(s)
        if merged_builtins:
            result["allowed_builtin_capabilities"] = tuple(sorted(merged_builtins))

    return result


async def _principal_has_automation_create(
    db: AsyncSession,
    *,
    tenant_id: int,
    user_id: int,
) -> bool:
    """基于租户 RBAC 实时核验主体是否持有 PermissionCode.AUTOMATION_CREATE（平台管理员自动放行）。"""
    with system_cross_tenant_scope("automation_create_rbac_check"):
        user = await db.get(Admin, int(user_id))
    if user is None or user.status != 1 or user.is_deleted != 0:
        return False
    if user.is_platform_admin:
        return True
    try:
        if get_tenant_scope().mode == TenantScopeMode.UNSET:
            with tenant_scope(tenant_id):
                actor_ctx = await build_actor_context(db, user, tenant_id, session_id="runtime")
        else:
            actor_ctx = await build_actor_context(db, user, tenant_id, session_id="runtime")
    except CustomException:
        return False
    return actor_ctx.has_permission(PermissionCode.AUTOMATION_CREATE)


async def _refresh_clean_run_in_tx(db: AsyncSession, run: AgentRun) -> AgentRun:
    """在当前事务内对未修改的 AgentRun 定向执行 populate_existing=True 刷新，绝不覆盖同事务脏字段。"""
    if sa_inspect(run).modified:
        return run
    refreshed = await db.scalar(
        select(AgentRun)
        .where(AgentRun.id == run.id)
        .execution_options(populate_existing=True)
    )
    return refreshed if refreshed is not None else run


async def _verify_live_principal_active(
    db: AsyncSession,
    *,
    tenant_id: int,
    user_id: int,
    inactive_reason: str = "principal_inactive",
) -> tuple[bool, str | None, str]:
    """绕过 Session 缓存实时核验主体账号与租户成员资格活跃状态。"""
    with system_cross_tenant_scope("live_principal_status_check"):
        user = await db.scalar(
            select(Admin)
            .where(Admin.id == int(user_id))
            .execution_options(populate_existing=True)
        )
    if user is None or user.is_deleted != 0 or user.status != 1:
        return False, inactive_reason, "执行主体账号已停用或不存在"

    async def _check_member() -> tuple[bool, str | None, str]:
        member = await db.scalar(
            select(TenantMember)
            .where(
                TenantMember.tenant_id == int(tenant_id),
                TenantMember.user_id == int(user_id),
            )
            .execution_options(populate_existing=True)
        )
        if member is not None:
            if (
                member.is_deleted != 0
                or member.status != 1
                or member.member_status != TenantMemberStatus.ACTIVE.value
            ):
                return False, inactive_reason, "执行主体在当前租户中未激活或已停用"
            return True, None, ""
        any_member = await db.scalar(
            select(TenantMember.id)
            .where(TenantMember.tenant_id == int(tenant_id))
            .limit(1)
            .execution_options(populate_existing=True)
        )
        if any_member is not None:
            return False, inactive_reason, "执行主体在当前租户中未激活或已停用"
        return True, None, ""

    if get_tenant_scope().mode == TenantScopeMode.UNSET:
        with tenant_scope(int(tenant_id)):
            return await _check_member()
    return await _check_member()


async def _resolve_live_principal_context(
    db: AsyncSession,
    *,
    tenant_id: int,
    user_id: int,
    space_id: str | None = None,
) -> GrantPrincipalContext:
    """绕过 Session 缓存实时解析用户在租户内的组织归属与角色集合。"""
    member = await db.scalar(
        select(TenantMember)
        .where(
            TenantMember.tenant_id == int(tenant_id),
            TenantMember.user_id == int(user_id),
            TenantMember.is_deleted == 0,
        )
        .execution_options(populate_existing=True)
    )
    if member is not None and (member.status != 1 or member.member_status != TenantMemberStatus.ACTIVE.value):
        return GrantPrincipalContext(
            tenant_id=int(tenant_id),
            user_id=int(user_id),
            space_id=space_id,
        )

    aff_rows = (
        await db.execute(
            select(OrgUnit.id, OrgUnit.path)
            .join(MemberOrgAffiliation, MemberOrgAffiliation.org_unit_id == OrgUnit.id)
            .where(
                MemberOrgAffiliation.tenant_id == int(tenant_id),
                MemberOrgAffiliation.user_id == int(user_id),
                MemberOrgAffiliation.is_deleted == 0,
                OrgUnit.tenant_id == int(tenant_id),
                OrgUnit.is_deleted == 0,
            )
            .execution_options(populate_existing=True)
        )
    ).all()
    direct_org_ids: set[int] = set()
    ancestor_org_ids: set[int] = set()
    for org_id, org_path in aff_rows:
        direct_org_ids.add(int(org_id))
        ancestor_org_ids.update(parse_org_path_ids(str(org_path)))

    subject_filters = [
        (RoleBinding.subject_type == RoleSubjectType.USER.value) & (RoleBinding.subject_id == int(user_id)),
    ]
    if direct_org_ids:
        subject_filters.append(
            (RoleBinding.subject_type == RoleSubjectType.ORG_UNIT.value) & (RoleBinding.subject_id.in_(direct_org_ids))
        )
    if ancestor_org_ids:
        subject_filters.append(
            (RoleBinding.subject_type == RoleSubjectType.ORG_SUBTREE.value) & (RoleBinding.subject_id.in_(ancestor_org_ids))
        )

    role_id_rows = (
        await db.scalars(
            select(RoleBinding.role_id)
            .join(Role, Role.id == RoleBinding.role_id)
            .where(
                RoleBinding.tenant_id == int(tenant_id),
                RoleBinding.is_deleted == 0,
                Role.is_deleted == 0,
                or_(Role.tenant_id == int(tenant_id), Role.tenant_id.is_(None)),
                or_(*subject_filters),
            )
            .execution_options(populate_existing=True)
        )
    ).all()

    return GrantPrincipalContext(
        tenant_id=int(tenant_id),
        user_id=int(user_id),
        direct_org_ids=frozenset(direct_org_ids),
        ancestor_org_ids=frozenset(ancestor_org_ids),
        role_ids=frozenset(int(rid) for rid in role_id_rows),
        space_id=space_id,
    )


async def _load_live_effective_agent_grants(
    db: AsyncSession,
    ctx: GrantPrincipalContext,
    agent_id: int,
) -> list[ResourceGrant]:
    """绕过 Session 缓存实时加载主体对目标智能体的全部有效未过期 ResourceGrant。"""
    effective_now = shanghai_now(naive=True)
    principals = build_principal_tuples(ctx)
    stmt = (
        select(ResourceGrant)
        .where(
            ResourceGrant.resource_type == ResourceType.AGENT.value,
            ResourceGrant.resource_id == int(agent_id),
            ResourceGrant.is_deleted == 0,
            or_(ResourceGrant.tenant_id == ctx.tenant_id, ResourceGrant.tenant_id.is_(None)),
            or_(ResourceGrant.expires_at.is_(None), ResourceGrant.expires_at > effective_now),
            tuple_(ResourceGrant.grantee_type, ResourceGrant.grantee_id).in_(principals),
        )
        .order_by(ResourceGrant.id.asc())
        .execution_options(populate_existing=True)
    )
    return list((await db.scalars(stmt)).all())


async def _verify_live_shared_agent_access(
    db: AsyncSession,
    *,
    tenant_id: int,
    agent_id: int,
    effective_principal_id: int,
    effective_agent_grants: Sequence[ResourceGrant],
) -> tuple[bool, str]:
    """绕过 Session 缓存实时复核非自有共享智能体的启用状态与两层 ResourceGrant 授权，撤销即 fail-closed。"""
    with system_cross_tenant_scope("live_shared_agent_access_check"):
        agent = await db.scalar(
            select(AgentConfig)
            .where(AgentConfig.id == int(agent_id))
            .execution_options(populate_existing=True)
        )
    if agent is None:
        return False, "关联智能体不存在或已删除，拒绝发布交付物"
    if int(agent.owner_id) == int(effective_principal_id) or bool(agent.is_system_default) or agent.space_id is not None:
        return True, ""
    if agent.is_deleted != 0 or not bool(agent.enabled):
        return False, "共享智能体已停用或已删除，拒绝发布交付物"
    if agent.published_version is None or agent.published_snapshot is None:
        return False, "共享智能体已取消发布，拒绝发布交付物"
    if agent.tenant_id is not None:
        if int(agent.tenant_id) != int(tenant_id):
            return False, "共享智能体不属于当前租户，拒绝发布交付物"
        if not any(g.tenant_id == int(tenant_id) for g in effective_agent_grants):
            return False, "共享智能体访问授权已撤销或已过期，拒绝发布交付物"
        return True, ""

    platform_principals = set(build_platform_principal_tuples(int(tenant_id)))
    has_platform_grant = any(
        g.tenant_id is None and (g.grantee_type, g.grantee_id) in platform_principals
        for g in effective_agent_grants
    )
    if not has_platform_grant:
        return False, "平台共享智能体授权已撤销或已过期，拒绝发布交付物"

    now = shanghai_now(naive=True)
    has_tenant_layer_config = (
        await db.scalar(
            select(ResourceGrant.id)
            .where(
                ResourceGrant.tenant_id == int(tenant_id),
                ResourceGrant.resource_type == ResourceType.AGENT.value,
                ResourceGrant.resource_id == int(agent.id),
                ResourceGrant.is_deleted == 0,
                or_(ResourceGrant.expires_at.is_(None), ResourceGrant.expires_at > now),
            )
            .limit(1)
            .execution_options(populate_existing=True)
        )
        is not None
    )
    if has_tenant_layer_config and not any(g.tenant_id == int(tenant_id) for g in effective_agent_grants):
        return False, "平台共享智能体的租户二级白名单授权已撤销，拒绝发布交付物"
    return True, ""


async def _resolve_run_policy_facts_impl(
    db: AsyncSession,
    run: AgentRun,
    *,
    settings: AppSettings | None = None,
    skip_agent_access: bool = False,
    live: bool = False,
    verify_shared_agent_access: bool = False,
) -> ToolPolicyFacts:
    """按 Run 一次性批量拉取主体有效性、租户治理策略、ResourceGrant、委托链上限与细粒度能力集合（支持实时绕过缓存模式）。"""
    active_settings = settings or AppSettings()
    effective_run = await _refresh_clean_run_in_tx(db, run) if live else run
    walk_limit = max(8, int(active_settings.run.max_delegation_depth) + 2)
    chain, immediate_origin, ancestors = await _walk_delegation_chain(
        db,
        effective_run,
        max_depth=walk_limit,
        live=live,
    )
    force_approval = bool(active_settings.mcp.force_approval or active_settings.run.force_tool_approval)
    platform_caps = _build_platform_capabilities(active_settings)
    tenant_id = int(effective_run.tenant_id)
    tenant_snap = await _resolve_tenant_policy_snapshot(
        db,
        tenant_id,
        active_settings,
        live=live,
        fail_closed_missing=live,
    )

    # 1. 解析并核验有效主体与租户成员活跃状态（live 模式下定向 populate_existing=True 穿透缓存）
    if live:
        principal = build_execution_principal_from_run(effective_run, delegation_chain=chain)
        inactive_reason_code = (
            "automation_owner_inactive"
            if effective_run.automation_id is not None
            else (
                "space_delegator_inactive"
                if effective_run.space_id is not None and effective_run.credential_actor_id is not None
                else "principal_inactive"
            )
        )
        principal_active_ok, inactive_reason, inactive_message = await _verify_live_principal_active(
            db,
            tenant_id=tenant_id,
            user_id=int(principal.effective_principal_id),
            inactive_reason=inactive_reason_code,
        )
    else:
        principal_check = await resolve_run_execution_principal(db, effective_run, delegation_chain=chain)
        principal = principal_check.principal
        principal_active_ok = principal_check.active
        inactive_reason = principal_check.inactive_reason
        inactive_message = principal_check.inactive_message

    if not tenant_snap.active:
        return ToolPolicyFacts(
            principal=principal,
            principal_active=False,
            principal_denial_reason=ToolAuthReason.PRINCIPAL_INACTIVE,
            principal_denial_message=tenant_snap.denial_message or "所属租户已停用或不存在",
            force_approval=force_approval,
            platform_capabilities=platform_caps,
            max_delegation_depth=tenant_snap.max_delegation_depth,
        )
    if not principal_active_ok:
        denial_reason = (
            ToolAuthReason(inactive_reason)
            if inactive_reason in set(ToolAuthReason)
            else ToolAuthReason.PRINCIPAL_INACTIVE
        )
        return ToolPolicyFacts(
            principal=principal,
            principal_active=False,
            principal_denial_reason=denial_reason,
            principal_denial_message=inactive_message or "执行主体账号已停用或不存在",
            tenant_ceiling=tenant_snap.tenant_ceiling,
            force_approval=force_approval,
            platform_capabilities=platform_caps,
            tenant_capabilities=tenant_snap.capabilities,
            max_delegation_depth=tenant_snap.max_delegation_depth,
        )

    # 2. 校验子代理 / 受控转交边界（跨租户、作用域、能力上限）
    delegation_err = _validate_delegation_boundary(effective_run, immediate_origin)
    if delegation_err is not None:
        return ToolPolicyFacts(
            principal=principal,
            principal_active=False,
            principal_denial_reason=delegation_err[0],
            principal_denial_message=delegation_err[1],
            tenant_ceiling=tenant_snap.tenant_ceiling,
            force_approval=force_approval,
            platform_capabilities=platform_caps,
            tenant_capabilities=tenant_snap.capabilities,
            max_delegation_depth=tenant_snap.max_delegation_depth,
        )

    # 3. 批量汇聚各业务域执行事实（先评估 project / space / automation 域边界，再核验 agent_access）
    domain_tiers: list[str] = []
    delegator_user_id = principal.delegator_user_id
    ordered_providers = [
        (name, provider)
        for name, provider in _RUN_EXECUTION_FACT_PROVIDERS.items()
        if name != "agent_access"
    ]
    if not skip_agent_access:
        agent_provider = _RUN_EXECUTION_FACT_PROVIDERS.get("agent_access")
        if agent_provider is not None:
            ordered_providers.append(("agent_access", agent_provider))
    for _provider_name, provider in ordered_providers:
        fact = await provider(db, effective_run)
        if fact is None:
            continue
        if fact.delegator_user_id is not None:
            delegator_user_id = fact.delegator_user_id
        if not fact.allowed:
            return ToolPolicyFacts(
                principal=principal,
                principal_active=False,
                principal_denial_reason=fact.denial_reason or ToolAuthReason.PRINCIPAL_INACTIVE,
                principal_denial_message=fact.denial_message or "运行所属业务域授权已失效",
                tenant_ceiling=tenant_snap.tenant_ceiling,
                force_approval=force_approval,
                platform_capabilities=platform_caps,
                tenant_capabilities=tenant_snap.capabilities,
                max_delegation_depth=tenant_snap.max_delegation_depth,
            )
        if fact.access_tier is not None:
            domain_tiers.append(fact.access_tier)

    if delegator_user_id != principal.delegator_user_id:
        principal = build_execution_principal_from_run(
            effective_run,
            delegation_chain=chain,
            delegator_user_id=delegator_user_id,
        )

    # 4. 解析主体 ResourceGrant 细粒度约束（面向目标 Agent 的主体授权策略）
    grant_narrowing: dict[str, Any] = {}
    if effective_run.agent_id is not None:
        run_agent_id = int(effective_run.agent_id)

        async def _load_grants() -> list[ResourceGrant]:
            if live:
                live_ctx = await _resolve_live_principal_context(
                    db,
                    tenant_id=tenant_id,
                    user_id=int(principal.effective_principal_id),
                    space_id=effective_run.space_id,
                )
                return await _load_live_effective_agent_grants(db, live_ctx, run_agent_id)
            grant_ctx = await resolve_principal_context(
                db,
                tenant_id=tenant_id,
                user_id=int(principal.effective_principal_id),
                space_id=effective_run.space_id,
            )
            return await load_effective_grants(
                db,
                grant_ctx,
                ResourceType.AGENT,
                [run_agent_id],
            )

        if get_tenant_scope().mode == TenantScopeMode.UNSET:
            with tenant_scope(tenant_id):
                agent_grants = await _load_grants()
        else:
            agent_grants = await _load_grants()

        if verify_shared_agent_access:
            shared_ok, shared_denial_msg = await _verify_live_shared_agent_access(
                db,
                tenant_id=tenant_id,
                agent_id=run_agent_id,
                effective_principal_id=int(principal.effective_principal_id),
                effective_agent_grants=agent_grants,
            )
            if not shared_ok:
                return ToolPolicyFacts(
                    principal=principal,
                    principal_active=False,
                    principal_denial_reason=ToolAuthReason.AGENT_REVOKED,
                    principal_denial_message=shared_denial_msg,
                    tenant_ceiling=tenant_snap.tenant_ceiling,
                    force_approval=force_approval,
                    platform_capabilities=platform_caps,
                    tenant_capabilities=tenant_snap.capabilities,
                    max_delegation_depth=tenant_snap.max_delegation_depth,
                )
        grant_narrowing = _extract_agent_grant_narrowing(agent_grants)

    # 5. 解析当前运行作用域档位、主体能力与完整父运行委托链上限
    scope_tier = await resolve_run_access_tier(db, effective_run)
    if domain_tiers:
        for dt in domain_tiers:
            scope_tier = _merge_narrow_tier(scope_tier, dt)
    if "access_tier" in grant_narrowing:
        scope_tier = _merge_narrow_tier(scope_tier, str(grant_narrowing["access_tier"]))

    effective_max_depth = tenant_snap.max_delegation_depth
    if "max_delegation_depth" in grant_narrowing:
        effective_max_depth = min(effective_max_depth, int(grant_narrowing["max_delegation_depth"]))
    effective_window_sub_budget = tenant_snap.max_subagent_budget
    if "max_children_per_window" in grant_narrowing:
        effective_window_sub_budget = min(effective_window_sub_budget, int(grant_narrowing["max_children_per_window"]))
    if "max_subagent_budget" in grant_narrowing:
        effective_window_sub_budget = min(effective_window_sub_budget, int(grant_narrowing["max_subagent_budget"]))
    effective_per_run_sub_budget = min(tenant_snap.max_children_per_run, effective_window_sub_budget)
    if "max_children_per_run" in grant_narrowing:
        effective_per_run_sub_budget = min(effective_per_run_sub_budget, int(grant_narrowing["max_children_per_run"]))
    effective_sandbox_net = tenant_snap.sandbox_network_enabled and bool(grant_narrowing.get("sandbox_network_enabled", True))
    effective_file_bytes = tenant_snap.artifact_max_file_bytes
    if "artifact_max_file_bytes" in grant_narrowing:
        effective_file_bytes = min(effective_file_bytes, int(grant_narrowing["artifact_max_file_bytes"]))
    effective_total_bytes = tenant_snap.artifact_max_total_bytes
    if "artifact_max_total_bytes" in grant_narrowing:
        effective_total_bytes = min(effective_total_bytes, int(grant_narrowing["artifact_max_total_bytes"]))
    effective_file_count = tenant_snap.artifact_max_file_count
    if "artifact_max_file_count" in grant_narrowing:
        effective_file_count = min(effective_file_count, int(grant_narrowing["artifact_max_file_count"]))

    principal_ws_mode = _narrow_ws_mode(
        str(effective_run.workspace_mode or AgentWorkspaceMode.SHARED.value),
        tenant_snap.workspace_mode_ceiling,
    )
    if "workspace_mode" in grant_narrowing:
        principal_ws_mode = _narrow_ws_mode(
            principal_ws_mode,
            str(grant_narrowing["workspace_mode"]),
        )
    run_scope_id = effective_run.project_id or effective_run.space_id or effective_run.session_id
    run_timeout = (
        min(tenant_snap.sandbox_max_timeout_seconds, int(effective_run.tool_timeout_seconds))
        if getattr(effective_run, "tool_timeout_seconds", None)
        else tenant_snap.sandbox_max_timeout_seconds
    )
    principal_allowed_builtins = _parse_optional_str_tuple(grant_narrowing.get("allowed_builtin_capabilities"))
    if effective_run.agent_builtin_capabilities:
        run_builtins = tuple(sorted({str(c) for c in effective_run.agent_builtin_capabilities if str(c).strip()}))
        if run_builtins:
            if principal_allowed_builtins is not None:
                overlap = tuple(sorted(set(principal_allowed_builtins) & set(run_builtins)))
                principal_allowed_builtins = overlap or None
            else:
                principal_allowed_builtins = run_builtins

    can_create_automation = await _principal_has_automation_create(
        db,
        tenant_id=tenant_id,
        user_id=int(principal.initiator_user_id),
    )
    principal_caps_list: list[Capability] = [
        workspace_capability(CapabilityOperation.READ, workspace_mode=principal_ws_mode, scope_id=run_scope_id),
        workspace_capability(CapabilityOperation.WRITE, workspace_mode=principal_ws_mode, scope_id=run_scope_id),
        sandbox_capability(
            network_enabled=effective_sandbox_net,
            max_cpu_cores=tenant_snap.sandbox_max_cpu_cores,
            max_memory_mb=tenant_snap.sandbox_max_memory_mb,
            max_timeout_seconds=run_timeout,
            workspace_mode=principal_ws_mode,
        ),
        artifact_capability(CapabilityOperation.READ),
        artifact_capability(
            CapabilityOperation.PUBLISH,
            max_file_bytes=effective_file_bytes,
            max_total_bytes=effective_total_bytes,
            max_file_count=effective_file_count,
        ),
        memory_capability(CapabilityOperation.READ, tenant_id=tenant_id),
        memory_capability(CapabilityOperation.WRITE, tenant_id=tenant_id),
        automation_capability(CapabilityOperation.READ),
    ]
    if can_create_automation:
        principal_caps_list.append(
            automation_capability(
                CapabilityOperation.CREATE,
                approval_policy=principal.automation_approval_policy,
            )
        )
    principal_caps_list.append(
        agent_delegation_capability(
            max_depth=effective_max_depth,
            max_children_per_run=effective_per_run_sub_budget,
            max_children_per_window=effective_window_sub_budget,
            max_subagent_budget=effective_window_sub_budget,
            allowed_builtin_capabilities=principal_allowed_builtins,
        )
    )
    principal_caps: tuple[Capability, ...] = tuple(principal_caps_list)

    delegation_tier: str | None = None
    delegation_ws_mode: str | None = None
    delegation_caps: frozenset[str] | None = None
    delegation_cap_constraints: list[Capability] = []
    if immediate_origin is not None:
        for anc in ancestors:
            anc_tier = await resolve_run_access_tier(db, anc)
            delegation_tier = _merge_narrow_tier(delegation_tier, anc_tier)
            anc_ws = str(anc.workspace_mode or AgentWorkspaceMode.SHARED.value)
            delegation_ws_mode = (
                anc_ws
                if delegation_ws_mode is None
                else _narrow_ws_mode(delegation_ws_mode, anc_ws)
            )
        delegation_caps = frozenset(immediate_origin.agent_builtin_capabilities or ())
        for anc in ancestors:
            if anc.parent_run_id is not None and str(anc.trigger_source or "") == RunTriggerSource.DELEGATION.value:
                delegation_caps = delegation_caps & frozenset(anc.agent_builtin_capabilities or ())
        delegation_cap_constraints.append(
            workspace_capability(CapabilityOperation.WRITE, workspace_mode=delegation_ws_mode)
        )
        delegation_cap_constraints.append(
            workspace_capability(CapabilityOperation.READ, workspace_mode=delegation_ws_mode)
        )
        delegation_cap_constraints.append(
            sandbox_capability(
                network_enabled=effective_sandbox_net,
                workspace_mode=delegation_ws_mode,
            )
        )
        delegation_cap_constraints.append(
            agent_delegation_capability(
                max_depth=effective_max_depth,
                max_children_per_run=effective_per_run_sub_budget,
                max_children_per_window=effective_window_sub_budget,
                max_subagent_budget=effective_window_sub_budget,
                allowed_builtin_capabilities=tuple(sorted(delegation_caps)) if delegation_caps else None,
            )
        )

    return ToolPolicyFacts(
        principal=principal,
        principal_active=True,
        tenant_ceiling=tenant_snap.tenant_ceiling,
        scope_access_tier=scope_tier,
        delegation_ceiling_tier=delegation_tier,
        delegation_workspace_mode=delegation_ws_mode,
        delegation_capabilities=delegation_caps,
        force_approval=force_approval,
        policy_version=f"run:{effective_run.id}:v{int(effective_run.agent_config_version or 1)}",
        platform_capabilities=platform_caps,
        tenant_capabilities=tenant_snap.capabilities,
        principal_capabilities=principal_caps,
        delegation_capability_constraints=tuple(delegation_cap_constraints),
        max_delegation_depth=effective_max_depth,
        sandbox_network_enabled=effective_sandbox_net,
        sandbox_max_cpu_cores=tenant_snap.sandbox_max_cpu_cores,
        sandbox_max_memory_mb=tenant_snap.sandbox_max_memory_mb,
        artifact_max_file_bytes=effective_file_bytes,
        artifact_max_total_bytes=effective_total_bytes,
    )


async def resolve_run_policy_facts(
    db: AsyncSession,
    run: AgentRun,
    *,
    settings: AppSettings | None = None,
    skip_agent_access: bool = False,
) -> ToolPolicyFacts:
    """按 Run 一次性批量拉取主体有效性、租户治理策略、ResourceGrant、委托链上限与细粒度能力集合（零逐工具查询）。"""
    return await _resolve_run_policy_facts_impl(
        db,
        run,
        settings=settings,
        skip_agent_access=skip_agent_access,
        live=False,
        verify_shared_agent_access=False,
    )


async def resolve_live_artifact_publish_policy(
    db: AsyncSession,
    *,
    tenant_id: int,
    owner_id: int | None = None,
    run: AgentRun | None = None,
    settings: AppSettings | None = None,
    default_max_single_bytes: int | None = None,
    explicit_limits: ArtifactPublishLimits | None = None,
    max_single_bytes: int | None = None,
    max_total_bytes: int | None = None,
    max_file_count: int | None = None,
) -> LiveArtifactPublishPolicy:
    """授权域权威实时终审入口：绕过 Session 缓存复核租户、主体、共享智能体授权与动态配额，任一失效严格 fail-closed。"""
    active_settings = settings or AppSettings()
    base_single = (
        int(active_settings.artifact.generated_max_bytes)
        if default_max_single_bytes is None
        else int(default_max_single_bytes)
    )
    zero_limits = ArtifactPublishLimits(max_single_bytes=0, max_total_bytes=0, max_file_count=0)

    if run is not None and run.tenant_id is not None:
        effective_tid = int(run.tenant_id)
        if get_tenant_scope().mode == TenantScopeMode.UNSET:
            with tenant_scope(effective_tid):
                policy_facts = await _resolve_run_policy_facts_impl(
                    db,
                    run,
                    settings=active_settings,
                    skip_agent_access=True,
                    live=True,
                    verify_shared_agent_access=True,
                )
        else:
            policy_facts = await _resolve_run_policy_facts_impl(
                db,
                run,
                settings=active_settings,
                skip_agent_access=True,
                live=True,
                verify_shared_agent_access=True,
            )
        if not policy_facts.principal_active:
            return LiveArtifactPublishPolicy(
                allowed=False,
                limits=zero_limits,
                denial_reason=policy_facts.principal_denial_reason or ToolAuthReason.PRINCIPAL_INACTIVE,
                denial_message=policy_facts.principal_denial_message or "所属租户或执行主体授权已失效，拒绝发布交付物",
                policy_facts=policy_facts,
            )
        limits = resolve_artifact_publish_limits(
            default_max_single_bytes=base_single,
            default_max_total_bytes=active_settings.artifact.owner_max_bytes,
            default_max_file_count=active_settings.artifact.owner_max_files,
            policy_facts=policy_facts,
            explicit_limits=explicit_limits,
            max_single_bytes=max_single_bytes,
            max_total_bytes=max_total_bytes,
            max_file_count=max_file_count,
        )
        return LiveArtifactPublishPolicy(
            allowed=True,
            limits=limits,
            policy_facts=policy_facts,
        )

    effective_tid = int(tenant_id)
    tenant_snap = await _resolve_tenant_policy_snapshot(
        db,
        effective_tid,
        active_settings,
        live=True,
        fail_closed_missing=True,
    )
    if not tenant_snap.active:
        return LiveArtifactPublishPolicy(
            allowed=False,
            limits=zero_limits,
            denial_reason=ToolAuthReason.PRINCIPAL_INACTIVE,
            denial_message=tenant_snap.denial_message or "所属租户已停用或不存在，拒绝发布文件",
        )

    if owner_id is not None:
        owner_ok, inactive_reason, inactive_msg = await _verify_live_principal_active(
            db,
            tenant_id=effective_tid,
            user_id=int(owner_id),
        )
        if not owner_ok:
            denial_reason = (
                ToolAuthReason(inactive_reason)
                if inactive_reason in set(ToolAuthReason)
                else ToolAuthReason.PRINCIPAL_INACTIVE
            )
            return LiveArtifactPublishPolicy(
                allowed=False,
                limits=zero_limits,
                denial_reason=denial_reason,
                denial_message=inactive_msg or "执行主体账号或租户成员资格已失效，拒绝发布文件",
            )

    base = resolve_artifact_publish_limits(
        default_max_single_bytes=base_single,
        default_max_total_bytes=active_settings.artifact.owner_max_bytes,
        default_max_file_count=active_settings.artifact.owner_max_files,
        explicit_limits=explicit_limits,
        max_single_bytes=max_single_bytes,
        max_total_bytes=max_total_bytes,
        max_file_count=max_file_count,
    )
    eff_single = (
        base.max_single_bytes
        if tenant_snap.raw_artifact_max_file_bytes is None
        else min(base.max_single_bytes, tenant_snap.raw_artifact_max_file_bytes)
    )
    eff_total = base.max_total_bytes
    if tenant_snap.raw_artifact_max_total_bytes is not None:
        eff_total = (
            tenant_snap.raw_artifact_max_total_bytes
            if eff_total is None
            else min(eff_total, tenant_snap.raw_artifact_max_total_bytes)
        )
    eff_count = base.max_file_count
    if tenant_snap.raw_artifact_max_file_count is not None:
        eff_count = (
            tenant_snap.raw_artifact_max_file_count
            if eff_count is None
            else min(eff_count, tenant_snap.raw_artifact_max_file_count)
        )
    return LiveArtifactPublishPolicy(
        allowed=True,
        limits=ArtifactPublishLimits(
            max_single_bytes=eff_single,
            max_total_bytes=eff_total,
            max_file_count=eff_count,
        ),
    )
