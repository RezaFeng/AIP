# -*- coding: utf-8 -*-
"""统一工具授权入口、运行期策略事实解析与资源事实注册表（单一真相源）。"""

from __future__ import annotations

from collections.abc import Awaitable, Callable, Mapping, Sequence
from contextlib import nullcontext
from dataclasses import dataclass, field
from typing import Any, Protocol

from sqlalchemy import inspect as sa_inspect, select
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.custom_exception import CustomException
from app.core.enums.agent import AgentWorkspaceMode, resolve_effective_workspace_mode
from app.core.enums.governance import PermissionCode, ResourceType
from app.core.enums.run import RunCallKind, RunTriggerSource
from app.core.enums.tool import ACCESS_TIER_RANK, CapabilityOperation, ToolApprovalMode, ToolAuthReason, ToolEffect, narrow_access_tier
from app.core.registry import PluginRegistry
from app.core.security import ExecutionPrincipal, build_actor_context, build_execution_principal_from_run
from app.core.settings import AppSettings
from app.core.tenant import TenantScopeMode, get_tenant_scope, system_cross_tenant_scope, tenant_scope
from app.models.agent import AgentConfig
from app.models.auth import Admin
from app.models.governance import ResourceGrant
from app.models.run import AgentRun
from app.models.tenant import Tenant
from app.services.auth.delegation import (
    HARD_APPROVAL_CONSTRAINTS as HARD_APPROVAL_CONSTRAINTS, ArtifactPublishLimits as ArtifactPublishLimits,
    Capability as Capability, DelegationLimits as DelegationLimits, ToolAuthorizationDecision as ToolAuthorizationDecision,
    ToolBinding as ToolBinding, ToolDefinition as ToolDefinition, ToolPolicyFacts as ToolPolicyFacts,
    ToolSearchMetadata as ToolSearchMetadata, agent_delegation_capability as agent_delegation_capability,
    artifact_capability as artifact_capability, automation_capability as automation_capability,
    build_auth_denial_json as build_auth_denial_json, compose_tool_authorization as compose_tool_authorization,
    evaluate_required_capability as evaluate_required_capability, infer_tool_capability as infer_tool_capability,
    intersect_capabilities as intersect_capabilities, intersect_capability_constraints as intersect_capability_constraints,
    intersect_capability_layers as intersect_capability_layers, mcp_capability as mcp_capability,
    memory_capability as memory_capability, resolve_artifact_publish_limits as resolve_artifact_publish_limits,
    resolve_delegation_limits as resolve_delegation_limits, sandbox_capability as sandbox_capability,
    tighten_authorization_decisions as tighten_authorization_decisions, workspace_capability as workspace_capability,
)
from app.services.auth.grants import load_effective_grants, resolve_effective_layered_grants, resolve_principal_context
from app.services.auth.identity import resolve_run_execution_principal
from app.services.auth.tenants import get_live_tenant_row, has_any_tenant_member_record

_WS_RANK = {AgentWorkspaceMode.READONLY.value: 0, AgentWorkspaceMode.ISOLATED.value: 1, AgentWorkspaceMode.SHARED.value: 2}
_GRANT_NUM_KEYS = (
    "max_delegation_depth", "max_children_per_run", "max_children_per_window", "max_subagent_budget",
    "artifact_max_file_bytes", "artifact_max_total_bytes", "artifact_max_file_count",
)

@dataclass(frozen=True, slots=True)
class ResourceAuthorizationFact:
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
    allowed: bool = True
    denial_reason: ToolAuthReason | None = None
    denial_message: str = ""
    access_tier: str | None = None
    delegator_user_id: int | None = None

@dataclass(frozen=True, slots=True)
class LiveArtifactPublishPolicy:
    allowed: bool
    limits: ArtifactPublishLimits
    denial_reason: ToolAuthReason | None = None
    denial_message: str = ""
    policy_facts: ToolPolicyFacts | None = None

RunAccessTierProvider = Callable[[AsyncSession, AgentRun], Awaitable[str | None]]

class RunExecutionFactProvider(Protocol):
    async def __call__(self, db: AsyncSession, run: AgentRun) -> DomainExecutionFact | None: ...

class ToolResourceFactResolver(Protocol):
    async def __call__(
        self, db: AsyncSession, run: AgentRun, spec: Any, *, facts: ToolPolicyFacts, settings: AppSettings,
        tool_call_id: str, request_call_id: str, lease_token: str,
        session_allowed_names: frozenset[str] | set[str], approved_call_ids: frozenset[str] | set[str],
    ) -> ResourceAuthorizationFact: ...

_RUN_ACCESS_TIER_PROVIDERS: PluginRegistry[str, RunAccessTierProvider] = PluginRegistry("auth.authorization.run_access_tier_providers")
_RUN_EXECUTION_FACT_PROVIDERS: PluginRegistry[str, RunExecutionFactProvider] = PluginRegistry("auth.authorization.run_execution_fact_providers")
_RESOURCE_FACT_RESOLVERS: PluginRegistry[str, ToolResourceFactResolver] = PluginRegistry("auth.authorization.resource_fact_resolvers")

register_run_access_tier_provider = _RUN_ACCESS_TIER_PROVIDERS.register
unregister_run_access_tier_provider = _RUN_ACCESS_TIER_PROVIDERS.unregister
register_run_execution_fact_provider = _RUN_EXECUTION_FACT_PROVIDERS.register
unregister_run_execution_fact_provider = _RUN_EXECUTION_FACT_PROVIDERS.unregister
register_resource_fact_resolver = _RESOURCE_FACT_RESOLVERS.register
unregister_resource_fact_resolver = _RESOURCE_FACT_RESOLVERS.unregister
get_resource_fact_resolver = _RESOURCE_FACT_RESOLVERS.get

async def check_run_agent_execution_allowed(db: AsyncSession, run: AgentRun) -> bool:
    provider = _RUN_EXECUTION_FACT_PROVIDERS.get("agent_access")
    return True if provider is None or (fact := await provider(db, run)) is None else bool(fact.allowed)

async def resolve_run_access_tier(db: AsyncSession, run: AgentRun) -> str | None:
    tiers = [t for p in tuple(_RUN_ACCESS_TIER_PROVIDERS.values()) if (t := await p(db, run)) is not None]
    if not tiers:
        return None
    bad = next((str(t) for t in tiers if str(t) not in ACCESS_TIER_RANK and str(t) != ToolApprovalMode.INHERIT.value), None)
    return bad if bad is not None else narrow_access_tier(*tiers)

def _opt_int(v: Any) -> int | None: return v if isinstance(v, int) and not isinstance(v, bool) and v >= 0 else None
def _scope_ctx(tid: int) -> Any: return tenant_scope(tid) if get_tenant_scope().mode == TenantScopeMode.UNSET else nullcontext()
def _opt_strs(raw: Any) -> tuple[str, ...] | None:
    return tuple(sorted({str(x).strip() for x in raw if isinstance(x, str) and x.strip()})) or None if isinstance(raw, (list, tuple, set, frozenset)) else None

def _merge_tier(cur: str | None, ext: str | None) -> str | None:
    if ext is None or str(ext) == ToolApprovalMode.INHERIT.value:
        return cur
    if cur is None or str(cur) == ToolApprovalMode.INHERIT.value:
        return str(ext)
    return str(cur) if str(cur) not in ACCESS_TIER_RANK else (str(ext) if str(ext) not in ACCESS_TIER_RANK else narrow_access_tier(str(cur), str(ext)))

async def _walk_chain(
    db: AsyncSession, run: AgentRun, *, max_depth: int = 8, live: bool = False,
) -> tuple[tuple[str, ...], AgentRun | None, tuple[AgentRun, ...]]:
    hops, ancs, seen, imm = [run.id], [], {run.id}, None
    cur_id, depth = run.parent_run_id or run.handoff_from_run_id, 0
    while cur_id and cur_id not in seen and depth < max_depth:
        seen.add(cur_id)
        hops.append(cur_id)
        parent = (
            await db.scalar(select(AgentRun).where(AgentRun.id == cur_id).execution_options(populate_existing=True))
            if live else await db.get(AgentRun, cur_id)
        )
        imm = parent if imm is None else imm
        if parent is None:
            break
        ancs.append(parent)
        cur_id, depth = parent.parent_run_id or parent.handoff_from_run_id, depth + 1
    hops.reverse()
    ancs.reverse()
    return tuple(hops), imm, tuple(ancs)

def _check_delegation_boundary(run: AgentRun, origin: AgentRun | None) -> tuple[ToolAuthReason, str] | None:
    if run.parent_run_id is None and run.handoff_from_run_id is None:
        return None
    if origin is None or origin.is_deleted != 0:
        return ToolAuthReason.DELEGATION_SCOPE_MISMATCH, "委派或转交来源运行不存在"
    if int(run.tenant_id) != int(origin.tenant_id):
        return ToolAuthReason.TENANT_MISMATCH, "子任务或转交运行禁止跨租户执行"
    if run.space_id != origin.space_id or run.project_id != origin.project_id:
        return ToolAuthReason.DELEGATION_SCOPE_MISMATCH, "子任务或转交运行与父任务作用域不匹配"
    if str(origin.workspace_mode or "") == AgentWorkspaceMode.READONLY.value and str(run.workspace_mode or "") != AgentWorkspaceMode.READONLY.value:
        return ToolAuthReason.DELEGATION_CAPABILITY_ESCALATION, "子任务工作区权限超出父任务只读上限"
    if run.parent_run_id is not None and str(run.trigger_source or "") == RunTriggerSource.DELEGATION.value:
        if not set(run.agent_builtin_capabilities or ()).issubset(set(origin.agent_builtin_capabilities or ())):
            return ToolAuthReason.DELEGATION_CAPABILITY_ESCALATION, "子任务内置能力集合超出父任务可委托上限"
    return None

@dataclass(frozen=True, slots=True)
class _TenantSnap:
    active: bool
    denial_message: str = ""
    tenant_ceiling: str | None = None
    ws_ceiling: str | None = None
    limits: dict[str, Any] = field(default_factory=dict)
    capabilities: tuple[Capability, ...] = ()

def _build_layer_caps(
    lim: Mapping[str, Any], *, tid: int | None = None, ws_mode: str | None = None,
    scope_id: str | None = None, builtins: Sequence[str] | None = None, timeout: int | None = None,
) -> list[Capability]:
    Op = CapabilityOperation
    t_sec = lim["timeout"] if timeout is None else timeout
    caps: list[Capability] = [
        sandbox_capability(network_enabled=lim["net"], max_cpu_cores=lim["cpu"], max_memory_mb=lim["mem"], max_timeout_seconds=t_sec, workspace_mode=ws_mode),
        artifact_capability(Op.READ),
        artifact_capability(Op.PUBLISH, max_file_bytes=lim["file_b"], max_total_bytes=lim["total_b"], max_file_count=lim["file_c"]),
        agent_delegation_capability(
            max_depth=lim["max_d"], max_children_per_run=lim["per_run"], max_children_per_window=lim["win"],
            max_subagent_budget=lim["win"], allowed_builtin_capabilities=builtins,
        ),
    ]
    if tid is not None:
        caps.extend((memory_capability(Op.READ, tenant_id=tid), memory_capability(Op.WRITE, tenant_id=tid)))
    if ws_mode is not None:
        caps.append(workspace_capability(Op.READ, workspace_mode=ws_mode, scope_id=scope_id))
        caps.append(workspace_capability(Op.WRITE, workspace_mode=ws_mode, scope_id=scope_id))
    return caps

def _platform_limits(s: AppSettings) -> dict[str, Any]:
    win = max(1, int(s.run.max_subagents_per_session_window))
    return {
        "net": not bool(s.code_sandbox.enable_network_deny_policy), "cpu": float(s.code_sandbox.platform_max_cpus),
        "mem": int(s.code_sandbox.platform_max_memory_mib), "timeout": int(s.code_sandbox.timeout_seconds),
        "file_b": int(s.artifact.generated_max_bytes), "total_b": int(s.artifact.owner_max_bytes), "file_c": int(s.artifact.owner_max_files),
        "max_d": max(1, int(s.run.max_delegation_depth)), "win": win, "per_run": min(max(1, int(s.run.max_subagents_per_turn)), win),
    }

async def _resolve_tenant_snap(db: AsyncSession, tid: int, s: AppSettings, *, live: bool = False, fail_closed_missing: bool = False) -> _TenantSnap:
    tenant = await get_live_tenant_row(db, tid) if live else await db.get(Tenant, tid)
    if tenant is not None:
        if tenant.is_deleted != 0 or tenant.status != 1:
            return _TenantSnap(active=False, denial_message="所属租户已停用或已删除")
    elif fail_closed_missing and (int(tid) != 1 or await has_any_tenant_member_record(db)):
        return _TenantSnap(active=False, denial_message="所属租户不存在或已删除")
    gov, quota = (dict(tenant.governance_policy or {}), dict(tenant.quota_policy or {})) if tenant is not None else ({}, {})
    def _pick(k: str) -> Any:
        return gov[k] if gov.get(k) is not None else quota.get(k)
    lim = _platform_limits(s)
    if isinstance(rn := _pick("sandbox_network_enabled"), bool):
        lim["net"] = lim["net"] and rn
    if isinstance(rc := _pick("sandbox_max_cpu_cores"), (int, float)) and not isinstance(rc, bool) and float(rc) > 0:
        lim["cpu"] = min(lim["cpu"], float(rc))
    for k, lk, pos in (
        ("sandbox_max_memory_mb", "mem", True), ("sandbox_max_timeout_seconds", "timeout", True),
        ("artifact_max_file_bytes", "file_b", False), ("artifact_max_total_bytes", "total_b", False),
        ("artifact_max_file_count", "file_c", False), ("max_delegation_depth", "max_d", False),
        ("max_children_per_window", "win", False), ("max_subagent_budget", "win", False),
    ):
        if (rv := _opt_int(_pick(k))) is not None and (not pos or rv > 0):
            lim[lk] = min(lim[lk], rv)
    raw_run = _opt_int(_pick("max_children_per_run"))
    raw_run = _opt_int(_pick("max_subagents_per_turn")) if raw_run is None else raw_run
    lim["per_run"] = min(lim["per_run"], raw_run, lim["win"]) if raw_run is not None else min(lim["per_run"], lim["win"])
    lim["raw_fb"], lim["raw_tb"] = _opt_int(_pick("artifact_max_file_bytes")), _opt_int(_pick("artifact_max_total_bytes"))
    lim["raw_fc"] = _opt_int(_pick("artifact_max_file_count"))

    raw_ceil = gov.get("tool_access_tier_ceiling") if gov.get("tool_access_tier_ceiling") is not None else gov.get("access_tier_ceiling")
    t_ceil = str(raw_ceil) if raw_ceil is not None else None
    raw_ws = gov.get("workspace_mode_ceiling")
    ws_ceil = raw_ws.strip() if isinstance(raw_ws, str) and raw_ws.strip() else None
    caps = _build_layer_caps(lim, tid=tid, ws_mode=ws_ceil, builtins=_opt_strs(gov.get("allowed_builtin_capabilities")))
    if isinstance(raw_ec := gov.get("capabilities"), list):
        explicit = []
        for it in raw_ec:
            if isinstance(it, Mapping) and it.get("resource") and it.get("operation"):
                try:
                    kw = dict(it["constraints"]) if isinstance(it.get("constraints"), Mapping) else {}
                    explicit.append(Capability.of(str(it["resource"]), str(it["operation"]), **kw))
                except ValueError:
                    continue
        if explicit:
            ex_res = {c.resource for c in caps}
            caps = list(intersect_capability_layers(caps, explicit)) + [ec for ec in explicit if ec.resource not in ex_res]
    return _TenantSnap(True, tenant_ceiling=t_ceil, ws_ceiling=ws_ceil, limits=lim, capabilities=tuple(caps))

def _extract_grant_narrowing(grants: Sequence[ResourceGrant]) -> dict[str, Any]:
    if not grants:
        return {}
    payloads = [dict(g.policy_payload or {}) for g in grants]
    out: dict[str, Any] = {}
    tiers = [str(p["access_tier"]) for p in payloads if p.get("access_tier") is not None and str(p["access_tier"]) != ToolApprovalMode.INHERIT.value]
    if len(tiers) == len(payloads) and tiers:
        out["access_tier"] = next((t for t in tiers if t not in ACCESS_TIER_RANK), max(tiers, key=lambda t: ACCESS_TIER_RANK[t]))
    ws = [str(p["workspace_mode"]).strip() for p in payloads if isinstance(p.get("workspace_mode"), str) and str(p["workspace_mode"]).strip()]
    if len(ws) == len(payloads) and ws:
        out["workspace_mode"] = max(ws, key=lambda m: _WS_RANK.get(m, -1))
    for k in _GRANT_NUM_KEYS:
        nums = [_opt_int(p.get(k)) for p in payloads]
        if all(n is not None for n in nums):
            out[k] = max(n for n in nums if n is not None)
    net = [p.get("sandbox_network_enabled") for p in payloads if isinstance(p.get("sandbox_network_enabled"), bool)]
    if len(net) == len(payloads) and not any(net):
        out["sandbox_network_enabled"] = False
    b_sets = [_opt_strs(p.get("allowed_builtin_capabilities")) for p in payloads]
    if all(s is not None for s in b_sets) and (merged := sorted({x for s in b_sets if s for x in s})):
        out["allowed_builtin_capabilities"] = tuple(merged)
    return out

async def _has_automation_create(db: AsyncSession, *, tenant_id: int, user_id: int) -> bool:
    with system_cross_tenant_scope("automation_create_rbac_check"):
        user = await db.get(Admin, int(user_id))
    if user is None or user.status != 1 or user.is_deleted != 0:
        return False
    if user.is_platform_admin:
        return True
    try:
        with _scope_ctx(tenant_id):
            return (await build_actor_context(db, user, tenant_id, session_id="runtime")).has_permission(PermissionCode.AUTOMATION_CREATE)
    except CustomException:
        return False

def _inactive(
    principal: ExecutionPrincipal, reason: ToolAuthReason, msg: str, *,
    force: bool, pcaps: tuple[Capability, ...], snap: _TenantSnap | None = None,
) -> ToolPolicyFacts:
    return ToolPolicyFacts(
        principal=principal, principal_active=False, principal_denial_reason=reason, principal_denial_message=msg,
        tenant_ceiling=snap.tenant_ceiling if snap else None, force_approval=force, platform_capabilities=pcaps,
        tenant_capabilities=snap.capabilities if snap else (), max_delegation_depth=snap.limits.get("max_d") if snap else None,
    )

async def _load_agent_grants(
    db: AsyncSession, *, tid: int, aid: int, principal: ExecutionPrincipal, space_id: str | None, live: bool, verify_shared: bool,
) -> tuple[list[ResourceGrant], str | None]:
    with _scope_ctx(tid):
        gctx = await resolve_principal_context(db, tenant_id=tid, user_id=int(principal.effective_principal_id), space_id=space_id, live=live)
        if not verify_shared:
            return await load_effective_grants(db, gctx, ResourceType.AGENT, [aid], live=live), None
        with system_cross_tenant_scope("live_shared_agent_access_check"):
            agent = await db.scalar(select(AgentConfig).where(AgentConfig.id == aid).execution_options(populate_existing=True))
        if agent is None:
            return [], "关联智能体不存在或已删除，拒绝发布交付物"
        if int(agent.owner_id) == int(principal.effective_principal_id) or bool(agent.is_system_default) or agent.space_id is not None:
            return await load_effective_grants(db, gctx, ResourceType.AGENT, [aid], live=live), None
        if agent.is_deleted != 0 or not bool(agent.enabled):
            return [], "共享智能体已停用或已删除，拒绝发布交付物"
        if agent.published_version is None or agent.published_snapshot is None:
            return [], "共享智能体已取消发布，拒绝发布交付物"
        if agent.tenant_id is not None and int(agent.tenant_id) != tid:
            return [], "共享智能体不属于当前租户，拒绝发布交付物"
        layered = await resolve_effective_layered_grants(
            db, tenant_id=tid, ctx=gctx, resource_type=ResourceType.AGENT, resource_ids=[aid], asset_tenant_ids={aid: agent.tenant_id}, live=True,
        )
        return (layered[aid], None) if layered.get(aid) else ([], "共享智能体访问授权已撤销或已过期，拒绝发布交付物")

async def _resolve_facts(
    db: AsyncSession, run: AgentRun, *, settings: AppSettings | None = None,
    skip_agent_access: bool = False, live: bool = False, verify_shared_agent: bool = False,
) -> ToolPolicyFacts:
    s, R, Op = settings or AppSettings(), ToolAuthReason, CapabilityOperation
    eff_run = run
    if live and not sa_inspect(run).modified:
        eff_run = await db.scalar(select(AgentRun).where(AgentRun.id == run.id).execution_options(populate_existing=True)) or run
    chain, imm_origin, ancs = await _walk_chain(db, eff_run, max_depth=max(8, int(s.run.max_delegation_depth) + 2), live=live)
    force, pcaps, tid = bool(s.mcp.force_approval or s.run.force_tool_approval), tuple(_build_layer_caps(_platform_limits(s))), int(eff_run.tenant_id)
    snap = await _resolve_tenant_snap(db, tid, s, live=live, fail_closed_missing=live)
    pcheck = await resolve_run_execution_principal(db, eff_run, delegation_chain=chain, live=live)
    principal = pcheck.principal

    if not snap.active:
        return _inactive(principal, R.PRINCIPAL_INACTIVE, snap.denial_message or "所属租户已停用或不存在", force=force, pcaps=pcaps)
    if not pcheck.active:
        r = R(pcheck.inactive_reason) if pcheck.inactive_reason in set(R) else R.PRINCIPAL_INACTIVE
        return _inactive(principal, r, pcheck.inactive_message or "执行主体账号已停用或不存在", force=force, pcaps=pcaps, snap=snap)
    if (d_err := _check_delegation_boundary(eff_run, imm_origin)) is not None:
        return _inactive(principal, d_err[0], d_err[1], force=force, pcaps=pcaps, snap=snap)

    domain_tiers, delegator_uid = [], principal.delegator_user_id
    provs = [(n, p) for n, p in _RUN_EXECUTION_FACT_PROVIDERS.items() if n != "agent_access"]
    if not skip_agent_access and (ap := _RUN_EXECUTION_FACT_PROVIDERS.get("agent_access")) is not None:
        provs.append(("agent_access", ap))
    for _, prov in provs:
        if (fact := await prov(db, eff_run)) is None:
            continue
        delegator_uid = fact.delegator_user_id if fact.delegator_user_id is not None else delegator_uid
        if not fact.allowed:
            msg = fact.denial_message or "运行所属业务域授权已失效"
            return _inactive(principal, fact.denial_reason or R.PRINCIPAL_INACTIVE, msg, force=force, pcaps=pcaps, snap=snap)
        if fact.access_tier is not None:
            domain_tiers.append(fact.access_tier)
    if delegator_uid != principal.delegator_user_id:
        principal = build_execution_principal_from_run(eff_run, delegation_chain=chain, delegator_user_id=delegator_uid)

    gn: dict[str, Any] = {}
    if eff_run.agent_id is not None:
        agent_grants, denial_msg = await _load_agent_grants(
            db, tid=tid, aid=int(eff_run.agent_id), principal=principal, space_id=eff_run.space_id, live=live, verify_shared=verify_shared_agent,
        )
        if denial_msg is not None:
            return _inactive(principal, R.AGENT_REVOKED, denial_msg, force=force, pcaps=pcaps, snap=snap)
        gn = _extract_grant_narrowing(agent_grants)

    scope_tier = await resolve_run_access_tier(db, eff_run)
    for dt in (*domain_tiers, str(gn["access_tier"]) if "access_tier" in gn else None):
        scope_tier = _merge_tier(scope_tier, dt)

    lim = dict(snap.limits)
    for k, lk in (
        ("max_delegation_depth", "max_d"), ("max_children_per_window", "win"), ("max_subagent_budget", "win"),
        ("artifact_max_file_bytes", "file_b"), ("artifact_max_total_bytes", "total_b"), ("artifact_max_file_count", "file_c"),
    ):
        if k in gn:
            lim[lk] = min(lim[lk], int(gn[k]))
    lim["per_run"] = min(lim["per_run"], lim["win"], int(gn["max_children_per_run"])) if "max_children_per_run" in gn else min(lim["per_run"], lim["win"])
    lim["net"] = lim["net"] and bool(gn.get("sandbox_network_enabled", True))
    p_ws = resolve_effective_workspace_mode(str(eff_run.workspace_mode or AgentWorkspaceMode.SHARED.value), delegation_workspace_mode=snap.ws_ceiling)
    if "workspace_mode" in gn:
        p_ws = resolve_effective_workspace_mode(p_ws, delegation_workspace_mode=str(gn["workspace_mode"]))
    run_timeout = min(lim["timeout"], int(eff_run.tool_timeout_seconds)) if getattr(eff_run, "tool_timeout_seconds", None) else lim["timeout"]
    p_builtins = _opt_strs(gn.get("allowed_builtin_capabilities"))
    if eff_run.agent_builtin_capabilities and (rb := tuple(sorted({str(c) for c in eff_run.agent_builtin_capabilities if str(c).strip()}))):
        p_builtins = (tuple(sorted(set(p_builtins) & set(rb))) or None) if p_builtins is not None else rb

    scope_id = eff_run.project_id or eff_run.space_id or eff_run.session_id
    p_caps = _build_layer_caps(lim, tid=tid, ws_mode=p_ws, scope_id=scope_id, builtins=p_builtins, timeout=run_timeout)
    p_caps.append(automation_capability(Op.READ))
    if await _has_automation_create(db, tenant_id=tid, user_id=int(principal.initiator_user_id)):
        p_caps.append(automation_capability(Op.CREATE, approval_policy=principal.automation_approval_policy))

    del_tier, del_ws, del_caps, del_cc = None, None, None, []
    if imm_origin is not None:
        for anc in ancs:
            del_tier = _merge_tier(del_tier, await resolve_run_access_tier(db, anc))
            aws = str(anc.workspace_mode or AgentWorkspaceMode.SHARED.value)
            del_ws = resolve_effective_workspace_mode(aws) if del_ws is None else resolve_effective_workspace_mode(del_ws, delegation_workspace_mode=aws)
        del_caps = frozenset(imm_origin.agent_builtin_capabilities or ())
        for anc in ancs:
            if anc.parent_run_id is not None and str(anc.trigger_source or "") == RunTriggerSource.DELEGATION.value:
                del_caps &= frozenset(anc.agent_builtin_capabilities or ())
        del_cc = [
            workspace_capability(Op.WRITE, workspace_mode=del_ws), workspace_capability(Op.READ, workspace_mode=del_ws),
            sandbox_capability(network_enabled=lim["net"], workspace_mode=del_ws),
            agent_delegation_capability(
                max_depth=lim["max_d"], max_children_per_run=lim["per_run"], max_children_per_window=lim["win"],
                max_subagent_budget=lim["win"], allowed_builtin_capabilities=tuple(sorted(del_caps)) if del_caps else None,
            ),
        ]
    return ToolPolicyFacts(
        principal=principal, principal_active=True, tenant_ceiling=snap.tenant_ceiling, scope_access_tier=scope_tier,
        delegation_ceiling_tier=del_tier, delegation_workspace_mode=del_ws, delegation_capabilities=del_caps,
        force_approval=force, policy_version=f"run:{eff_run.id}:v{int(eff_run.agent_config_version or 1)}",
        platform_capabilities=pcaps, tenant_capabilities=snap.capabilities, principal_capabilities=tuple(p_caps),
        delegation_capability_constraints=tuple(del_cc), max_delegation_depth=lim["max_d"],
        sandbox_network_enabled=lim["net"], sandbox_max_cpu_cores=lim["cpu"], sandbox_max_memory_mb=lim["mem"],
        artifact_max_file_bytes=lim["file_b"], artifact_max_total_bytes=lim["total_b"],
    )

async def resolve_run_policy_facts(db: AsyncSession, run: AgentRun, *, settings: AppSettings | None = None, skip_agent_access: bool = False) -> ToolPolicyFacts:
    return await _resolve_facts(db, run, settings=settings, skip_agent_access=skip_agent_access)

async def resolve_live_artifact_publish_policy(
    db: AsyncSession, *, tenant_id: int, owner_id: int | None = None, run: AgentRun | None = None,
    settings: AppSettings | None = None, default_max_single_bytes: int | None = None,
    explicit_limits: ArtifactPublishLimits | None = None, max_single_bytes: int | None = None,
    max_total_bytes: int | None = None, max_file_count: int | None = None,
) -> LiveArtifactPublishPolicy:
    s, R, zero = settings or AppSettings(), ToolAuthReason, ArtifactPublishLimits(0, 0, 0)
    base_single = int(s.artifact.generated_max_bytes) if default_max_single_bytes is None else int(default_max_single_bytes)
    if run is not None and run.tenant_id is not None:
        with _scope_ctx(int(run.tenant_id)):
            facts = await _resolve_facts(db, run, settings=s, skip_agent_access=True, live=True, verify_shared_agent=True)
        if not facts.principal_active:
            msg = facts.principal_denial_message or "所属租户或执行主体授权已失效，拒绝发布交付物"
            return LiveArtifactPublishPolicy(False, zero, facts.principal_denial_reason or R.PRINCIPAL_INACTIVE, msg, facts)
        limits = resolve_artifact_publish_limits(
            default_max_single_bytes=base_single, default_max_total_bytes=s.artifact.owner_max_bytes,
            default_max_file_count=s.artifact.owner_max_files, policy_facts=facts, explicit_limits=explicit_limits,
            max_single_bytes=max_single_bytes, max_total_bytes=max_total_bytes, max_file_count=max_file_count,
        )
        return LiveArtifactPublishPolicy(True, limits, policy_facts=facts)

    tid = int(tenant_id)
    snap = await _resolve_tenant_snap(db, tid, s, live=True, fail_closed_missing=True)
    if not snap.active:
        return LiveArtifactPublishPolicy(False, zero, R.PRINCIPAL_INACTIVE, snap.denial_message or "所属租户已停用或不存在，拒绝发布文件")
    if owner_id is not None:
        pc = await resolve_run_execution_principal(db, AgentRun(id="", tenant_id=tid, owner_id=int(owner_id)), live=True)
        if not pc.active:
            r = R(pc.inactive_reason) if pc.inactive_reason in set(R) else R.PRINCIPAL_INACTIVE
            return LiveArtifactPublishPolicy(False, zero, r, pc.inactive_message or "执行主体账号或租户成员资格已失效，拒绝发布文件")
    def _min_opt(a: int | None, b: int | None) -> int | None:
        return b if a is None else (a if b is None else min(a, b))
    limits = resolve_artifact_publish_limits(
        default_max_single_bytes=base_single, default_max_total_bytes=s.artifact.owner_max_bytes,
        default_max_file_count=s.artifact.owner_max_files, explicit_limits=explicit_limits,
        max_single_bytes=_min_opt(max_single_bytes, snap.limits["raw_fb"]),
        max_total_bytes=_min_opt(max_total_bytes, snap.limits["raw_tb"]),
        max_file_count=_min_opt(max_file_count, snap.limits["raw_fc"]),
    )
    return LiveArtifactPublishPolicy(True, limits)
