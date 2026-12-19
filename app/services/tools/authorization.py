# -*- coding: utf-8 -*-
"""统一工具授权入口、运行期策略事实解析与资源事实注册表（Stage 2A 单一真相源）。"""

from __future__ import annotations

from collections.abc import Awaitable, Callable, Mapping
from dataclasses import dataclass
from typing import Any, Protocol

from sqlalchemy.ext.asyncio import AsyncSession

from app.core.enums.agent import AgentWorkspaceMode
from app.core.enums.run import RunCallKind, RunTriggerSource
from app.core.enums.tool import (
    ACCESS_TIER_RANK,
    CapabilityOperation,
    ToolApprovalMode,
    ToolAuthReason,
    ToolEffect,
    narrow_access_tier,
)
from app.core.security import build_execution_principal_from_run
from app.core.settings import AppSettings
from app.models.run import AgentRun
from app.services.agents.service import can_execute_run_agent
from app.services.auth.identity import resolve_run_execution_principal
from app.services.tools.policy import (
    HARD_APPROVAL_CONSTRAINTS,
    Capability,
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
    sandbox_capability,
    tighten_authorization_decisions,
    workspace_capability,
)

__all__ = [
    "HARD_APPROVAL_CONSTRAINTS",
    "Capability",
    "DomainExecutionFact",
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
    "compose_tool_authorization",
    "evaluate_required_capability",
    "freeze_authorization_registries",
    "get_resource_fact_resolver",
    "infer_tool_capability",
    "intersect_capabilities",
    "intersect_capability_constraints",
    "intersect_capability_layers",
    "is_authorization_registries_frozen",
    "mcp_capability",
    "memory_capability",
    "register_resource_fact_resolver",
    "register_run_access_tier_provider",
    "register_run_execution_fact_provider",
    "resolve_run_access_tier",
    "resolve_run_policy_facts",
    "sandbox_capability",
    "tighten_authorization_decisions",
    "unfreeze_authorization_registries",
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


_RUN_ACCESS_TIER_PROVIDERS: dict[str, RunAccessTierProvider] = {}
_RUN_EXECUTION_FACT_PROVIDERS: dict[str, RunExecutionFactProvider] = {}
_RESOURCE_FACT_RESOLVERS: dict[str, ToolResourceFactResolver] = {}
_AUTHORIZATION_REGISTRIES_FROZEN: bool = False


def _ensure_authorization_registries_mutable() -> None:
    if _AUTHORIZATION_REGISTRIES_FROZEN:
        raise RuntimeError("工具授权注册表已冻结，禁止在运行时修改")


def freeze_authorization_registries() -> None:
    """冻结授权域全局注册表（启动装配完成后调用）。"""
    global _AUTHORIZATION_REGISTRIES_FROZEN
    _AUTHORIZATION_REGISTRIES_FROZEN = True


def unfreeze_authorization_registries() -> None:
    """解冻授权域全局注册表（仅供受控测试夹具重置使用）。"""
    global _AUTHORIZATION_REGISTRIES_FROZEN
    _AUTHORIZATION_REGISTRIES_FROZEN = False


def is_authorization_registries_frozen() -> bool:
    return _AUTHORIZATION_REGISTRIES_FROZEN


def register_run_access_tier_provider(name: str, provider: RunAccessTierProvider) -> None:
    _ensure_authorization_registries_mutable()
    _RUN_ACCESS_TIER_PROVIDERS[name] = provider


def unregister_run_access_tier_provider(name: str) -> None:
    _ensure_authorization_registries_mutable()
    _RUN_ACCESS_TIER_PROVIDERS.pop(name, None)


def register_run_execution_fact_provider(name: str, provider: RunExecutionFactProvider) -> None:
    _ensure_authorization_registries_mutable()
    _RUN_EXECUTION_FACT_PROVIDERS[name] = provider


def unregister_run_execution_fact_provider(name: str) -> None:
    _ensure_authorization_registries_mutable()
    _RUN_EXECUTION_FACT_PROVIDERS.pop(name, None)


def register_resource_fact_resolver(resource_type: str, resolver: ToolResourceFactResolver) -> None:
    _ensure_authorization_registries_mutable()
    _RESOURCE_FACT_RESOLVERS[resource_type] = resolver


def unregister_resource_fact_resolver(resource_type: str) -> None:
    _ensure_authorization_registries_mutable()
    _RESOURCE_FACT_RESOLVERS.pop(resource_type, None)


def get_resource_fact_resolver(resource_type: str) -> ToolResourceFactResolver | None:
    return _RESOURCE_FACT_RESOLVERS.get(resource_type)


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


async def _walk_delegation_chain(db: AsyncSession, run: AgentRun, *, max_depth: int = 8) -> tuple[tuple[str, ...], AgentRun | None]:
    """从数据库服务端追溯父运行/转交链路，返回 `(delegation_chain, immediate_origin_run)`。"""
    hops: list[str] = [run.id]
    seen: set[str] = {run.id}
    origin_id = run.parent_run_id or run.handoff_from_run_id
    immediate_origin: AgentRun | None = None
    cur_id = origin_id
    depth = 0
    while cur_id and cur_id not in seen and depth < max_depth:
        seen.add(cur_id)
        hops.append(cur_id)
        parent = await db.get(AgentRun, cur_id)
        if immediate_origin is None:
            immediate_origin = parent
        if parent is None:
            break
        cur_id = parent.parent_run_id or parent.handoff_from_run_id
        depth += 1
    hops.reverse()
    return tuple(hops), immediate_origin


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


def _build_platform_capabilities(settings: AppSettings) -> tuple[Capability, ...]:
    """从服务端配置构造平台级安全上限 Capability 集合（沙箱计算/禁网、交付物配额、委派预算）。"""
    return (
        sandbox_capability(
            network_enabled=not bool(settings.code_sandbox.enable_network_deny_policy),
            max_cpu_cores=float(settings.code_sandbox.cpus),
            max_memory_mb=int(settings.code_sandbox.memory_mib),
            max_timeout_seconds=int(settings.code_sandbox.timeout_seconds),
        ),
        artifact_capability(
            CapabilityOperation.PUBLISH,
            max_file_bytes=int(settings.artifact.generated_max_bytes),
            max_total_bytes=int(settings.artifact.owner_max_bytes),
            max_file_count=int(settings.artifact.owner_max_files),
        ),
        agent_delegation_capability(
            max_subagent_budget=int(settings.run.max_subagents_per_turn),
        ),
    )


async def resolve_run_policy_facts(
    db: AsyncSession,
    run: AgentRun,
    *,
    settings: AppSettings | None = None,
    skip_agent_access: bool = False,
) -> ToolPolicyFacts:
    """按 Run 一次性批量拉取主体有效性、委托上限、域执行事实、细粒度能力上限与访问档位（零逐工具查询）。"""
    active_settings = settings or AppSettings()
    chain, immediate_origin = await _walk_delegation_chain(db, run)
    force_approval = bool(active_settings.mcp.force_approval or active_settings.run.force_tool_approval)
    platform_caps = _build_platform_capabilities(active_settings)

    # 1. 通过 auth.identity 权威入口解析并核验有效主体与租户成员活跃状态（SSOT）
    principal_check = await resolve_run_execution_principal(db, run, delegation_chain=chain)
    principal = principal_check.principal
    if not principal_check.active:
        denial_reason = (
            ToolAuthReason(principal_check.inactive_reason)
            if principal_check.inactive_reason in set(ToolAuthReason)
            else ToolAuthReason.PRINCIPAL_INACTIVE
        )
        return ToolPolicyFacts(
            principal=principal,
            principal_active=False,
            principal_denial_reason=denial_reason,
            principal_denial_message=principal_check.inactive_message or "执行主体账号已停用或不存在",
            force_approval=force_approval,
            platform_capabilities=platform_caps,
        )

    # 2. 校验子代理 / 受控转交边界（跨租户、作用域、能力上限）
    delegation_err = _validate_delegation_boundary(run, immediate_origin)
    if delegation_err is not None:
        return ToolPolicyFacts(
            principal=principal,
            principal_active=False,
            principal_denial_reason=delegation_err[0],
            principal_denial_message=delegation_err[1],
            force_approval=force_approval,
            platform_capabilities=platform_caps,
        )

    # 3. 批量汇聚各业务域执行事实（project / space / automation 等）
    domain_tiers: list[str] = []
    delegator_user_id = principal.delegator_user_id
    for provider in tuple(_RUN_EXECUTION_FACT_PROVIDERS.values()):
        fact = await provider(db, run)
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
                force_approval=force_approval,
                platform_capabilities=platform_caps,
            )
        if fact.access_tier is not None:
            domain_tiers.append(fact.access_tier)

    if delegator_user_id != principal.delegator_user_id:
        principal = build_execution_principal_from_run(
            run,
            delegation_chain=chain,
            delegator_user_id=delegator_user_id,
        )

    # 4. 校验智能体执行授权（撤销/停用/未发布）
    if not skip_agent_access and not await can_execute_run_agent(db, run):
        return ToolPolicyFacts(
            principal=principal,
            principal_active=False,
            principal_denial_reason=ToolAuthReason.AGENT_REVOKED,
            principal_denial_message="关联智能体不可用或执行授权已撤销",
            force_approval=force_approval,
            platform_capabilities=platform_caps,
        )

    # 5. 解析当前运行作用域档位与父运行委托档位/能力上限
    scope_tier = await resolve_run_access_tier(db, run)
    if domain_tiers:
        candidates = [t for t in (*domain_tiers, scope_tier) if t is not None]
        if any(str(t) not in ACCESS_TIER_RANK and str(t) != ToolApprovalMode.INHERIT.value for t in candidates):
            scope_tier = next(str(t) for t in candidates if str(t) not in ACCESS_TIER_RANK and str(t) != ToolApprovalMode.INHERIT.value)
        elif candidates:
            scope_tier = narrow_access_tier(*candidates)

    delegation_tier: str | None = None
    delegation_ws_mode: str | None = None
    delegation_caps: frozenset[str] | None = None
    delegation_cap_constraints: list[Capability] = []
    if immediate_origin is not None:
        delegation_tier = await resolve_run_access_tier(db, immediate_origin)
        delegation_ws_mode = str(immediate_origin.workspace_mode or AgentWorkspaceMode.SHARED.value)
        delegation_caps = frozenset(immediate_origin.agent_builtin_capabilities or ())
        delegation_cap_constraints.append(
            workspace_capability(CapabilityOperation.WRITE, workspace_mode=delegation_ws_mode)
        )
        delegation_cap_constraints.append(
            workspace_capability(CapabilityOperation.READ, workspace_mode=delegation_ws_mode)
        )
        if delegation_caps:
            delegation_cap_constraints.append(
                agent_delegation_capability(allowed_builtin_capabilities=tuple(sorted(delegation_caps)))
            )

    return ToolPolicyFacts(
        principal=principal,
        principal_active=True,
        scope_access_tier=scope_tier,
        delegation_ceiling_tier=delegation_tier,
        delegation_workspace_mode=delegation_ws_mode,
        delegation_capabilities=delegation_caps,
        force_approval=force_approval,
        policy_version=f"run:{run.id}:v{int(run.agent_config_version or 1)}",
        platform_capabilities=platform_caps,
        delegation_capability_constraints=tuple(delegation_cap_constraints),
        sandbox_network_enabled=not bool(active_settings.code_sandbox.enable_network_deny_policy),
        sandbox_max_cpu_cores=float(active_settings.code_sandbox.cpus),
        sandbox_max_memory_mb=int(active_settings.code_sandbox.memory_mib),
        artifact_max_file_bytes=int(active_settings.artifact.generated_max_bytes),
        artifact_max_total_bytes=int(active_settings.artifact.owner_max_bytes),
    )
