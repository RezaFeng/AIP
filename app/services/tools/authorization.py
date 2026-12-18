# -*- coding: utf-8 -*-
"""统一工具授权与 Definition/Binding 策略组合引擎（Stage 2A 单一真相源）。"""

from __future__ import annotations

from collections.abc import Awaitable, Callable, Sequence
from dataclasses import dataclass
import json
from typing import Literal, Protocol

from sqlalchemy.ext.asyncio import AsyncSession

from app.core.enums.agent import AgentWorkspaceMode
from app.core.enums.automation import AutomationApprovalPolicy
from app.core.enums.mcp import McpApprovalConstraint
from app.core.enums.run import RunCallKind, RunTriggerSource
from app.core.enums.tool import (
    ACCESS_TIER_RANK,
    RecoveryPolicy,
    ToolActionDomain,
    ToolApprovalMode,
    ToolAuthOutcome,
    ToolAuthReason,
    ToolEffect,
    ToolKind,
    narrow_access_tier,
)
from app.core.security import (
    ExecutionPrincipal,
    build_execution_principal_from_run,
    has_tenant_membership_records,
    is_active_tenant_member,
)
from app.core.settings import AppSettings
from app.models.auth import Admin
from app.models.run import AgentRun
from app.services.agents.service import can_execute_run_agent
from app.services.sandbox.contract import resolve_effective_workspace_mode

HARD_APPROVAL_CONSTRAINTS: frozenset[str] = frozenset(
    {
        McpApprovalConstraint.UNTRUSTED_TOOL.value,
        McpApprovalConstraint.CALLER.value,
        McpApprovalConstraint.DEPLOYMENT.value,
        ToolAuthReason.UNCONFIRMED_WRITE.value,
    }
)


@dataclass(frozen=True, slots=True)
class ToolSearchMetadata:
    raw_name: str = ""
    tool_id: int | None = None
    tool_version: int | None = None
    connection_id: int | None = None
    remote_name: str = ""


@dataclass(frozen=True, slots=True)
class ToolDefinition:
    """工具固有定义（与具体运行/资源实例无关，仅描述工具本质属性）。"""

    name: str
    effect: ToolEffect
    recovery: RecoveryPolicy
    call_kind: RunCallKind = RunCallKind.TOOL
    tool_kind: ToolKind | None = None
    display_name: str | None = None
    prompt_fragment: str | None = None
    prompt_group: str | None = None
    defer_schema: bool = False
    consumes_tool_budget: bool = True
    uses_execution_slot: bool = True
    control_plane: bool = False
    exclusive_scope: Literal["turn", "action"] | None = None
    timeout_cap: Callable[[AppSettings], int] | None = None
    search_metadata: ToolSearchMetadata | None = None
    alias_names: tuple[str, ...] = ()
    action_domain: ToolActionDomain = ToolActionDomain.PERSISTENT_ACTION
    default_requires_approval: bool = False


@dataclass(frozen=True, slots=True)
class ToolAuthorizationDecision:
    """统一单点工具授权决策结果（允许 / 拒绝 / 需审批 + 稳定原因、约束与策略版本）。"""

    outcome: ToolAuthOutcome
    reason: ToolAuthReason
    constraints: tuple[str, ...] = ()
    policy_version: str = "v1"
    effective_tier: str | None = None
    source: str = "policy"
    message: str = ""

    @property
    def is_allowed(self) -> bool:
        return self.outcome == ToolAuthOutcome.ALLOW

    @property
    def is_denied(self) -> bool:
        return self.outcome == ToolAuthOutcome.DENY

    @property
    def requires_approval(self) -> bool:
        return self.outcome == ToolAuthOutcome.REQUIRE_APPROVAL


@dataclass(frozen=True, slots=True)
class ToolBinding:
    """工具资源绑定（承载资源身份、发布版本、凭据引用、约束与当前授权决策，绝不保存明文凭据）。"""

    tool_name: str
    decision: ToolAuthorizationDecision
    resource_type: str | None = None
    resource_id: str | None = None
    published_version: int | None = None
    binding_version: str | None = None
    credential_ref: str | None = None
    constraints: tuple[str, ...] = ()
    tool_id: int | None = None
    schema_hash: str | None = None


@dataclass(frozen=True, slots=True)
class DomainExecutionFact:
    """资源域批量返回的运行期执行事实（供授权交集一次性消费，避免逐工具查询）。"""

    allowed: bool = True
    denial_reason: ToolAuthReason | None = None
    denial_message: str = ""
    access_tier: str | None = None
    delegator_user_id: int | None = None


@dataclass(frozen=True, slots=True)
class ToolPolicyFacts:
    """单次运行/装配或派发期批量拉取的主体与策略事实快照。"""

    principal: ExecutionPrincipal
    principal_active: bool = True
    principal_denial_reason: ToolAuthReason | None = None
    principal_denial_message: str = ""
    tenant_ceiling: str | None = None
    scope_access_tier: str | None = None
    delegation_ceiling_tier: str | None = None
    delegation_workspace_mode: str | None = None
    delegation_capabilities: frozenset[str] | None = None
    force_approval: bool = False
    policy_version: str = "v1"


RunAccessTierProvider = Callable[[AsyncSession, AgentRun], Awaitable[str | None]]


class RunExecutionFactProvider(Protocol):
    async def __call__(self, db: AsyncSession, run: AgentRun) -> DomainExecutionFact | None: ...


_RUN_ACCESS_TIER_PROVIDERS: dict[str, RunAccessTierProvider] = {}
_RUN_EXECUTION_FACT_PROVIDERS: dict[str, RunExecutionFactProvider] = {}


def register_run_access_tier_provider(name: str, provider: RunAccessTierProvider) -> None:
    _RUN_ACCESS_TIER_PROVIDERS[name] = provider


def unregister_run_access_tier_provider(name: str) -> None:
    _RUN_ACCESS_TIER_PROVIDERS.pop(name, None)


def register_run_execution_fact_provider(name: str, provider: RunExecutionFactProvider) -> None:
    _RUN_EXECUTION_FACT_PROVIDERS[name] = provider


def unregister_run_execution_fact_provider(name: str) -> None:
    _RUN_EXECUTION_FACT_PROVIDERS.pop(name, None)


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


def _normalize_optional_tier(raw: str | None) -> tuple[str | None, bool]:
    """规范化可选权限档位，返回 `(concrete_tier, is_invalid)`；遇到未知值绝不降级放行。"""
    if raw is None:
        return None, False
    val = str(raw)
    if val == ToolApprovalMode.INHERIT.value:
        return None, False
    if val not in ACCESS_TIER_RANK:
        return None, True
    return val, False


def compose_tool_authorization(
    definition: ToolDefinition,
    *,
    principal: ExecutionPrincipal,
    facts: ToolPolicyFacts,
    resource_valid: bool = True,
    resource_denial_reason: ToolAuthReason | None = None,
    resource_denial_message: str = "",
    resource_published: bool = True,
    credentials_available: bool = True,
    resource_ceiling_tier: str | None = None,
    grant_access_tier: str | None = None,
    binding_access_tier: str | None = None,
    extra_constraints: Sequence[str] = (),
    require_all: bool = False,
    policy_version: str | None = None,
) -> ToolAuthorizationDecision:
    """单一真相源策略组合：
    1) 先校验有效执行权、资源有效性与工作区只读约束（fail-closed）；
    2) 再求租户上限、资源上限、主体授权、绑定档位、任务作用域与委托上限的交集（遇到非法策略直接 DENY，绝不降级为只读放行）；
    3) 最后结合审批约束与无人值守自动化边界判定 ALLOW / DENY / REQUIRE_APPROVAL。
    """
    ver = policy_version or facts.policy_version or "v1"

    # --- 1. 有效执行权与资源有效性（无论读/写一律 fail-closed） ---
    if not facts.principal_active:
        return ToolAuthorizationDecision(
            outcome=ToolAuthOutcome.DENY,
            reason=facts.principal_denial_reason or ToolAuthReason.PRINCIPAL_INACTIVE,
            policy_version=ver,
            source="principal",
            message=facts.principal_denial_message or "执行主体或所属作用域授权已失效",
        )
    if not resource_valid:
        return ToolAuthorizationDecision(
            outcome=ToolAuthOutcome.DENY,
            reason=resource_denial_reason or ToolAuthReason.RESOURCE_UNBOUND,
            policy_version=ver,
            source="resource",
            message=resource_denial_message or "目标资源不可用或已解绑",
        )
    if not resource_published:
        return ToolAuthorizationDecision(
            outcome=ToolAuthOutcome.DENY,
            reason=ToolAuthReason.RESOURCE_UNPUBLISHED,
            policy_version=ver,
            source="resource",
            message="目标资源尚未发布或已下架",
        )
    if not credentials_available:
        return ToolAuthorizationDecision(
            outcome=ToolAuthOutcome.DENY,
            reason=ToolAuthReason.CREDENTIALS_UNAVAILABLE,
            policy_version=ver,
            source="credentials",
            message="缺少有效的工具执行凭据或未授权借用凭据",
        )

    # 工作区只读硬边界：与 MountPlan 共用 resolve_effective_workspace_mode 决策，对沙箱写工具无条件拒绝
    if (
        definition.action_domain == ToolActionDomain.EPHEMERAL_SANDBOX
        and definition.effect == ToolEffect.WRITE
        and resolve_effective_workspace_mode(
            principal.resource_scope.workspace_mode,
            delegation_workspace_mode=facts.delegation_workspace_mode,
        )
        == AgentWorkspaceMode.READONLY.value
    ):
        return ToolAuthorizationDecision(
            outcome=ToolAuthOutcome.DENY,
            reason=ToolAuthReason.READONLY_WORKSPACE,
            constraints=(ToolAuthReason.READONLY_WORKSPACE.value,),
            policy_version=ver,
            effective_tier=ToolApprovalMode.READ_ONLY.value,
            source="workspace",
            message="当前工作区处于只读模式（readonly），禁止执行写操作",
        )

    # --- 2. 交集求值（任何非法档位对读写均 fail-closed 为 DENY） ---
    tier_inputs: tuple[tuple[str, str | None], ...] = (
        ("tenant", facts.tenant_ceiling),
        ("connection", resource_ceiling_tier),
        ("grant", grant_access_tier),
        ("agent", binding_access_tier),
        ("space", facts.scope_access_tier),
        ("delegation", facts.delegation_ceiling_tier),
    )
    effective_tier: str | None = None
    tightest_source = "policy"
    for source_name, raw_tier in tier_inputs:
        concrete, invalid = _normalize_optional_tier(raw_tier)
        if invalid:
            return ToolAuthorizationDecision(
                outcome=ToolAuthOutcome.DENY,
                reason=ToolAuthReason.INVALID_POLICY,
                policy_version=ver,
                effective_tier=None,
                source="invalid_policy",
                message="检测到非法权限档位配置，已按 fail-closed 拒绝执行",
            )
        if concrete is not None and (
            effective_tier is None or ACCESS_TIER_RANK[concrete] < ACCESS_TIER_RANK[effective_tier]
        ):
            effective_tier = concrete
            tightest_source = source_name

    # 控制面与纯编排派发工具在主体/资源有效且策略无损时直接放行
    if definition.action_domain in (ToolActionDomain.CONTROL_PLANE, ToolActionDomain.ORCHESTRATION_DISPATCH):
        return ToolAuthorizationDecision(
            outcome=ToolAuthOutcome.ALLOW,
            reason=ToolAuthReason.ALLOWED,
            policy_version=ver,
            effective_tier=effective_tier,
            source=tightest_source,
        )

    # 沙箱暂存写工具仅受工作区只读边界约束（已在第 1 步核验），不受外部连接器/空间外发档位阻断
    if definition.action_domain == ToolActionDomain.EPHEMERAL_SANDBOX:
        return ToolAuthorizationDecision(
            outcome=ToolAuthOutcome.ALLOW,
            reason=ToolAuthReason.ALLOWED,
            policy_version=ver,
            effective_tier=effective_tier,
            source="workspace",
        )

    # --- 3. 读写分流、审批约束与无人值守自动化边界 ---
    constraints_list: list[str] = []
    for item in extra_constraints:
        text = str(item).strip()
        if text and text not in constraints_list:
            constraints_list.append(text)
    if require_all and McpApprovalConstraint.CALLER.value not in constraints_list:
        constraints_list.append(McpApprovalConstraint.CALLER.value)
    if facts.force_approval and definition.action_domain == ToolActionDomain.EXTERNAL_CONNECTOR:
        if McpApprovalConstraint.DEPLOYMENT.value not in constraints_list:
            constraints_list.append(McpApprovalConstraint.DEPLOYMENT.value)
    constraints = tuple(constraints_list)

    if definition.effect == ToolEffect.READ:
        if definition.action_domain == ToolActionDomain.EXTERNAL_CONNECTOR and (require_all or facts.force_approval):
            if principal.automation_approval_policy == AutomationApprovalPolicy.AUTO_APPROVE.value:
                return ToolAuthorizationDecision(
                    outcome=ToolAuthOutcome.DENY,
                    reason=ToolAuthReason.UNATTENDED_POLICY_EXCEEDS_GRANT,
                    constraints=constraints,
                    policy_version=ver,
                    effective_tier=effective_tier,
                    source="automation",
                    message="自动化无人值守自动放行策略超出当前强制审批授权边界",
                )
            if principal.automation_approval_policy == AutomationApprovalPolicy.DENY_UNAPPROVED.value:
                return ToolAuthorizationDecision(
                    outcome=ToolAuthOutcome.DENY,
                    reason=ToolAuthReason.DENY_UNAPPROVED,
                    constraints=constraints,
                    policy_version=ver,
                    effective_tier=effective_tier,
                    source="automation",
                    message="当前自动化为严格无人工审批模式，拒绝需审批工具",
                )
            return ToolAuthorizationDecision(
                outcome=ToolAuthOutcome.REQUIRE_APPROVAL,
                reason=ToolAuthReason.APPROVAL_REQUIRED,
                constraints=constraints,
                policy_version=ver,
                effective_tier=effective_tier,
                source=tightest_source,
            )
        return ToolAuthorizationDecision(
            outcome=ToolAuthOutcome.ALLOW,
            reason=ToolAuthReason.ALLOWED,
            constraints=constraints,
            policy_version=ver,
            effective_tier=effective_tier,
            source=tightest_source,
        )

    # WRITE 工具：交集为 read_only 时拒绝
    if effective_tier == ToolApprovalMode.READ_ONLY.value:
        return ToolAuthorizationDecision(
            outcome=ToolAuthOutcome.DENY,
            reason=ToolAuthReason.READ_ONLY_PERMISSION,
            constraints=constraints,
            policy_version=ver,
            effective_tier=effective_tier,
            source=tightest_source,
            message="当前运行处于只读权限（read_only），禁止执行写操作",
        )

    has_hard_constraint = any(c in HARD_APPROVAL_CONSTRAINTS for c in constraints)
    if effective_tier == ToolApprovalMode.CONTROLLED_WRITE.value:
        needs_approval = (
            True
            if definition.action_domain == ToolActionDomain.EXTERNAL_CONNECTOR
            else bool(definition.default_requires_approval or has_hard_constraint)
        )
    elif effective_tier == ToolApprovalMode.AUTO_APPROVE.value:
        needs_approval = has_hard_constraint
    else:
        needs_approval = bool(definition.default_requires_approval or has_hard_constraint)

    # 无人值守自动化策略校核：
    # - auto_approve 绝不可突破硬约束或显式收紧的 grant/space/connection/delegation 授权上限；
    # - deny_unapproved 对任何仍需审批的写操作直接拒绝。
    if principal.resource_scope.automation_id is not None:
        auto_pol = principal.automation_approval_policy
        if auto_pol == AutomationApprovalPolicy.AUTO_APPROVE.value:
            exceeds_grant = has_hard_constraint or effective_tier == ToolApprovalMode.CONTROLLED_WRITE.value
            if exceeds_grant:
                return ToolAuthorizationDecision(
                    outcome=ToolAuthOutcome.DENY,
                    reason=ToolAuthReason.UNATTENDED_POLICY_EXCEEDS_GRANT,
                    constraints=constraints,
                    policy_version=ver,
                    effective_tier=effective_tier,
                    source="automation",
                    message="自动化无人值守自动放行策略超出当前有效授权范围",
                )
            needs_approval = False
        elif auto_pol == AutomationApprovalPolicy.DENY_UNAPPROVED.value and needs_approval:
            return ToolAuthorizationDecision(
                outcome=ToolAuthOutcome.DENY,
                reason=ToolAuthReason.DENY_UNAPPROVED,
                constraints=constraints,
                policy_version=ver,
                effective_tier=effective_tier,
                source="automation",
                message="自动化策略为 deny_unapproved，未预先放行的写操作已拒绝",
            )

    if needs_approval:
        return ToolAuthorizationDecision(
            outcome=ToolAuthOutcome.REQUIRE_APPROVAL,
            reason=ToolAuthReason.APPROVAL_REQUIRED,
            constraints=constraints,
            policy_version=ver,
            effective_tier=effective_tier,
            source=tightest_source,
        )
    return ToolAuthorizationDecision(
        outcome=ToolAuthOutcome.ALLOW,
        reason=ToolAuthReason.ALLOWED,
        constraints=constraints,
        policy_version=ver,
        effective_tier=effective_tier,
        source=tightest_source,
    )


def tighten_authorization_decisions(
    base: ToolAuthorizationDecision,
    live: ToolAuthorizationDecision,
) -> ToolAuthorizationDecision:
    """运行期实时策略变更只能单调收紧，绝不允许扩权（DENY > REQUIRE_APPROVAL > ALLOW）。"""
    rank = {
        ToolAuthOutcome.ALLOW: 0,
        ToolAuthOutcome.REQUIRE_APPROVAL: 1,
        ToolAuthOutcome.DENY: 2,
    }
    if rank[live.outcome] >= rank[base.outcome]:
        return live
    return base


def build_auth_denial_json(decision: ToolAuthorizationDecision, tool_label: str) -> str:
    """将统一授权拒绝决策序列化为模型可读的结构化拒绝载荷（不含任何敏感凭据）。"""
    if decision.reason == ToolAuthReason.READ_ONLY_PERMISSION:
        return json.dumps(
            {
                "blocked": True,
                "reason": ToolAuthReason.READ_ONLY_PERMISSION.value,
                "tool": tool_label,
                "message": (
                    "当前运行处于只读权限（read_only），禁止执行写操作。"
                    "请告知用户当前为只读权限，如需执行请管理员将群/智能体或 MCP 连接权限调整为人工审批或自动审批。"
                ),
            },
            ensure_ascii=False,
        )
    return json.dumps(
        {
            "blocked": True,
            "reason": decision.reason.value,
            "tool": tool_label,
            "policy_version": decision.policy_version,
            "message": decision.message or f"工具 {tool_label} 未通过授权校验（{decision.reason.value}），禁止执行。",
        },
        ensure_ascii=False,
    )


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


async def resolve_run_policy_facts(
    db: AsyncSession,
    run: AgentRun,
    *,
    settings: AppSettings | None = None,
    skip_agent_access: bool = False,
) -> ToolPolicyFacts:
    """按 Run 一次性批量拉取主体有效性、委托上限、域执行事实与访问档位（零逐工具查询）。"""
    active_settings = settings or AppSettings()
    chain, immediate_origin = await _walk_delegation_chain(db, run)
    principal = build_execution_principal_from_run(run, delegation_chain=chain)
    force_approval = bool(active_settings.mcp.force_approval or active_settings.run.force_tool_approval)

    # 1. 核验有效主体与租户成员活跃状态
    inactive_reason = (
        ToolAuthReason.AUTOMATION_OWNER_INACTIVE
        if run.automation_id is not None
        else (
            ToolAuthReason.SPACE_DELEGATOR_INACTIVE
            if run.space_id is not None and run.credential_actor_id is not None
            else ToolAuthReason.PRINCIPAL_INACTIVE
        )
    )
    effective_user = await db.get(Admin, principal.effective_principal_id)
    if effective_user is None or effective_user.is_deleted != 0 or effective_user.status != 1:
        return ToolPolicyFacts(
            principal=principal,
            principal_active=False,
            principal_denial_reason=inactive_reason,
            principal_denial_message="执行主体账号已停用或不存在",
            force_approval=force_approval,
        )
    if not await is_active_tenant_member(db, principal.tenant_id, principal.effective_principal_id):
        if await has_tenant_membership_records(db, principal.tenant_id):
            return ToolPolicyFacts(
                principal=principal,
                principal_active=False,
                principal_denial_reason=inactive_reason,
                principal_denial_message="执行主体在当前租户中未激活或已停用",
                force_approval=force_approval,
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
        )

    # 5. 解析当前运行作用域档位与父运行委托档位上限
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
    if immediate_origin is not None:
        delegation_tier = await resolve_run_access_tier(db, immediate_origin)
        delegation_ws_mode = str(immediate_origin.workspace_mode or AgentWorkspaceMode.SHARED.value)
        delegation_caps = frozenset(immediate_origin.agent_builtin_capabilities or ())

    return ToolPolicyFacts(
        principal=principal,
        principal_active=True,
        scope_access_tier=scope_tier,
        delegation_ceiling_tier=delegation_tier,
        delegation_workspace_mode=delegation_ws_mode,
        delegation_capabilities=delegation_caps,
        force_approval=force_approval,
        policy_version=f"run:{run.id}:v{int(run.agent_config_version or 1)}",
    )
