# -*- coding: utf-8 -*-
"""统一工具授权入口、运行期策略事实解析与资源事实注册表（单一真相源）。"""

from __future__ import annotations

from collections.abc import Awaitable, Callable, Mapping, Sequence
from contextlib import nullcontext
from dataclasses import dataclass, field, replace
from typing import Any

from pydantic import TypeAdapter
from sqlalchemy import inspect as sa_inspect, select
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.custom_exception import CustomException
from app.core.enums.agent import AgentWorkspaceMode, resolve_effective_workspace_mode as _eff_ws
from app.core.enums.governance import PermissionCode, ResourceType
from app.core.enums.run import RunCallKind, RunTriggerSource
from app.core.enums.tool import ACCESS_TIER_RANK, CapabilityOperation, ToolApprovalMode, ToolAuthOutcome, ToolAuthReason, ToolEffect, narrow_access_tier
from app.core.registry import PluginRegistry
from app.core.security import ExecutionPrincipal, build_actor_context, build_execution_principal_from_run
from app.core.settings import AppSettings
from app.core.tenant import TenantScopeMode, get_tenant_scope, system_cross_tenant_scope, tenant_scope
from app.models.agent import AgentConfig
from app.models.auth import Admin
from app.models.governance import ResourceGrant
from app.models.run import AgentRun
from app.models.tenant import Tenant
from app.services.auth.approvals import ApprovedActionEvidence, is_session_tool_allowed, verify_action_approval_evidence
from app.services.auth.delegation import (
    ArtifactPublishLimits as ArtifactPublishLimits,
    Capability as Capability,
    DelegationLimits as DelegationLimits,
    ToolAuthorizationDecision as ToolAuthorizationDecision,
    ToolBinding as ToolBinding,
    ToolDefinition as ToolDefinition,
    ToolPolicyFacts as ToolPolicyFacts,
    ToolSearchMetadata as ToolSearchMetadata,
    agent_delegation_capability as agent_delegation_capability,
    artifact_capability as artifact_capability,
    automation_capability as automation_capability,
    build_auth_denial_json as build_auth_denial_json,
    compose_tool_authorization as compose_tool_authorization,
    infer_tool_capability as infer_tool_capability,
    intersect_capabilities as intersect_capabilities,
    intersect_capability_layers as intersect_capability_layers,
    mcp_capability as mcp_capability,
    memory_capability as memory_capability,
    resolve_artifact_publish_limits,
    resolve_delegation_limits as resolve_delegation_limits,
    sandbox_capability as sandbox_capability,
    tighten_authorization_decisions as tighten_authorization_decisions,
    workspace_capability as workspace_capability,
)
from app.services.auth.grants import load_effective_grants, resolve_effective_layered_grants, resolve_principal_context
from app.services.auth.identity import resolve_run_execution_principal
from app.services.auth.tenants import get_live_tenant_row, has_any_tenant_member_record

_WS_RANK = {AgentWorkspaceMode.READONLY.value: 0, AgentWorkspaceMode.ISOLATED.value: 1, AgentWorkspaceMode.SHARED.value: 2}
_GRANT_NUM_KEYS = (
    "max_delegation_depth max_children_per_run max_children_per_window max_subagent_budget "
    "artifact_max_file_bytes artifact_max_total_bytes artifact_max_file_count"
).split()
_LIMIT_MAP = (
    ("max_delegation_depth", "max_d"),
    ("max_children_per_window", "win"),
    ("max_subagent_budget", "win"),
    ("artifact_max_file_bytes", "file_b"),
    ("artifact_max_total_bytes", "total_b"),
    ("artifact_max_file_count", "file_c"),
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
RunExecutionFactProvider = Callable[[AsyncSession, AgentRun], Awaitable[DomainExecutionFact | None]]
ToolResourceFactResolver = Callable[..., Awaitable[ResourceAuthorizationFact]]

_RUN_ACCESS_TIER_PROVIDERS: PluginRegistry[str, RunAccessTierProvider] = PluginRegistry("auth.authorization.run_access_tier_providers")
_RUN_EXECUTION_FACT_PROVIDERS: PluginRegistry[str, RunExecutionFactProvider] = PluginRegistry("auth.authorization.run_execution_fact_providers")
_RESOURCE_FACT_RESOLVERS: PluginRegistry[str, ToolResourceFactResolver] = PluginRegistry("auth.authorization.resource_fact_resolvers")

register_run_access_tier_provider = _RUN_ACCESS_TIER_PROVIDERS.register
unregister_run_access_tier_provider = _RUN_ACCESS_TIER_PROVIDERS.unregister
register_run_execution_fact_provider = _RUN_EXECUTION_FACT_PROVIDERS.register
register_resource_fact_resolver = _RESOURCE_FACT_RESOLVERS.register
get_resource_fact_resolver = _RESOURCE_FACT_RESOLVERS.get


RunExecutionPolicy = Callable[[AsyncSession, AgentRun], Awaitable[bool | None]]
_RUN_EXECUTION_POLICIES: PluginRegistry[str, RunExecutionPolicy] = PluginRegistry("auth.authorization.run_execution_policies")
register_run_execution_policy, unregister_run_execution_policy = _RUN_EXECUTION_POLICIES.register, _RUN_EXECUTION_POLICIES.unregister


async def evaluate_run_execution_allowed(db: AsyncSession, run: AgentRun) -> bool | None:
    allowed_seen = False
    for policy in _RUN_EXECUTION_POLICIES.values():
        if (verdict := await policy(db, run)) is False:
            return False
        allowed_seen = allowed_seen or verdict is True
    return True if allowed_seen else None


async def check_run_agent_execution_allowed(db: AsyncSession, run: AgentRun) -> bool:
    provider = _RUN_EXECUTION_FACT_PROVIDERS.get("agent_access")
    return True if provider is None or (fact := await provider(db, run)) is None else bool(fact.allowed)


async def resolve_run_access_tier(db: AsyncSession, run: AgentRun) -> str | None:
    tiers = [t for p in tuple(_RUN_ACCESS_TIER_PROVIDERS.values()) if (t := await p(db, run)) is not None]
    if not tiers:
        return None
    bad = next((str(t) for t in tiers if str(t) not in ACCESS_TIER_RANK and str(t) != ToolApprovalMode.INHERIT.value), None)
    return bad if bad is not None else narrow_access_tier(*tiers)


def _opt_int(v: Any) -> int | None:
    return v if isinstance(v, int) and not isinstance(v, bool) and v >= 0 else None


def _min_opt(a: int | None, b: int | None) -> int | None:
    return b if a is None else (a if b is None else min(a, b))


def _scope_ctx(tid: int) -> Any:
    return tenant_scope(tid) if get_tenant_scope().mode == TenantScopeMode.UNSET else nullcontext()


def _opt_strs(raw: Any) -> tuple[str, ...] | None:
    return tuple(sorted({str(x).strip() for x in raw if isinstance(x, str) and x.strip()})) or None if isinstance(raw, (list, tuple, set, frozenset)) else None


def _merge_tier(cur: str | None, ext: str | None) -> str | None:
    if ext is None or str(ext) == ToolApprovalMode.INHERIT.value:
        return cur
    if cur is None or str(cur) == ToolApprovalMode.INHERIT.value:
        return str(ext)
    return str(cur) if str(cur) not in ACCESS_TIER_RANK else (str(ext) if str(ext) not in ACCESS_TIER_RANK else narrow_access_tier(str(cur), str(ext)))


def _del_cap(lim: Mapping[str, Any], builtins: Sequence[str] | None) -> Capability:
    return agent_delegation_capability(
        max_depth=lim["max_d"],
        max_children_per_run=lim["per_run"],
        max_children_per_window=lim["win"],
        max_subagent_budget=lim["win"],
        allowed_builtin_capabilities=builtins,
    )


async def _walk_chain(
    db: AsyncSession, run: AgentRun, *, max_depth: int = 8, live: bool = False
) -> tuple[tuple[str, ...], AgentRun | None, tuple[AgentRun, ...]]:
    hops, ancs, seen, imm = [run.id], [], {run.id}, None
    cur_id, depth = run.parent_run_id or run.handoff_from_run_id, 0
    while cur_id and cur_id not in seen and depth < max_depth:
        seen.add(cur_id)
        hops.append(cur_id)
        q = select(AgentRun).where(AgentRun.id == cur_id).execution_options(populate_existing=True)
        parent = await db.scalar(q) if live else await db.get(AgentRun, cur_id)
        imm = parent if imm is None else imm
        if parent is None:
            break
        ancs.append(parent)
        cur_id, depth = parent.parent_run_id or parent.handoff_from_run_id, depth + 1
    return tuple(reversed(hops)), imm, tuple(reversed(ancs))


def _check_delegation_boundary(run: AgentRun, origin: AgentRun | None) -> tuple[ToolAuthReason, str] | None:
    R, ro = ToolAuthReason, AgentWorkspaceMode.READONLY.value
    if run.parent_run_id is None and run.handoff_from_run_id is None:
        return None
    if origin is None or origin.is_deleted != 0:
        return R.DELEGATION_SCOPE_MISMATCH, "委派或转交来源运行不存在"
    if int(run.tenant_id) != int(origin.tenant_id):
        return R.TENANT_MISMATCH, "子任务或转交运行禁止跨租户执行"
    if run.space_id != origin.space_id or run.project_id != origin.project_id:
        return R.DELEGATION_SCOPE_MISMATCH, "子任务或转交运行与父任务作用域不匹配"
    if str(origin.workspace_mode or "") == ro and str(run.workspace_mode or "") != ro:
        return R.DELEGATION_CAPABILITY_ESCALATION, "子任务工作区权限超出父任务只读上限"
    if run.parent_run_id is not None and str(run.trigger_source or "") == RunTriggerSource.DELEGATION.value:
        if not set(run.agent_builtin_capabilities or ()).issubset(set(origin.agent_builtin_capabilities or ())):
            return R.DELEGATION_CAPABILITY_ESCALATION, "子任务内置能力集合超出父任务可委托上限"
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
    lim: Mapping[str, Any], *, tid: int | None = None, ws: str | None = None, sid: str | None = None, bi: Sequence[str] | None = None, to: int | None = None
) -> list[Capability]:
    Op, t_sec = CapabilityOperation, lim["timeout"] if to is None else to
    caps: list[Capability] = [
        sandbox_capability(network_enabled=lim["net"], max_cpu_cores=lim["cpu"], max_memory_mb=lim["mem"], max_timeout_seconds=t_sec, workspace_mode=ws),
        artifact_capability(Op.READ),
        artifact_capability(Op.PUBLISH, max_file_bytes=lim["file_b"], max_total_bytes=lim["total_b"], max_file_count=lim["file_c"]),
        _del_cap(lim, bi),
    ]
    if tid is not None:
        caps.extend((memory_capability(Op.READ, tenant_id=tid), memory_capability(Op.WRITE, tenant_id=tid)))
    if ws is not None:
        caps.extend((workspace_capability(Op.READ, workspace_mode=ws, scope_id=sid), workspace_capability(Op.WRITE, workspace_mode=ws, scope_id=sid)))
    return caps


def _platform_limits(s: AppSettings) -> dict[str, Any]:
    win, sb, art = s.run.max_subagents_per_session_window, s.code_sandbox, s.artifact
    vals = (not bool(sb.enable_network_deny_policy), float(sb.platform_max_cpus), int(sb.platform_max_memory_mib), int(sb.timeout_seconds))
    art_v = (int(art.generated_max_bytes), int(art.owner_max_bytes), int(art.owner_max_files))
    run_v = (max(1, int(s.run.max_delegation_depth)), win, _min_opt(s.run.max_subagents_per_turn, win))
    return dict(zip("net cpu mem timeout file_b total_b file_c max_d win per_run".split(), (*vals, *art_v, *run_v)))


async def _resolve_tenant_snap(db: AsyncSession, tid: int, s: AppSettings, *, live: bool = False, fail_closed_missing: bool = False) -> _TenantSnap:
    tenant = await get_live_tenant_row(db, tid) if live else await db.get(Tenant, tid)
    if tenant is not None:
        if tenant.is_deleted != 0 or tenant.status != 1:
            return _TenantSnap(False, "所属租户已停用或已删除")
    elif fail_closed_missing and (int(tid) != 1 or await has_any_tenant_member_record(db)):
        return _TenantSnap(False, "所属租户不存在或已删除")
    gov, quota = (dict(tenant.governance_policy or {}), dict(tenant.quota_policy or {})) if tenant is not None else ({}, {})
    merged_q = {**quota, **{k: v for k, v in gov.items() if v is not None}}
    lim = _platform_limits(s)
    if isinstance(rn := merged_q.get("sandbox_network_enabled"), bool):
        lim["net"] = lim["net"] and rn
    if isinstance(rc := merged_q.get("sandbox_max_cpu_cores"), (int, float)) and not isinstance(rc, bool) and float(rc) > 0:
        lim["cpu"] = min(lim["cpu"], float(rc))
    for k, lk, pos in (("sandbox_max_memory_mb", "mem", True), ("sandbox_max_timeout_seconds", "timeout", True), *((k, lk, False) for k, lk in _LIMIT_MAP)):
        if (rv := _opt_int(merged_q.get(k))) is not None and (not pos or rv > 0):
            lim[lk] = _min_opt(lim[lk], rv)
    raw_run = _opt_int(merged_q.get("max_children_per_run"))
    raw_run = _opt_int(merged_q.get("max_subagents_per_turn")) if raw_run is None else raw_run
    lim["per_run"] = _min_opt(_min_opt(lim["per_run"], raw_run), lim["win"])
    lim["raw_fb"], lim["raw_tb"], lim["raw_fc"] = (
        _opt_int(merged_q.get(k)) for k in ("artifact_max_file_bytes", "artifact_max_total_bytes", "artifact_max_file_count")
    )
    raw_ceil = gov.get("tool_access_tier_ceiling") if gov.get("tool_access_tier_ceiling") is not None else gov.get("access_tier_ceiling")
    t_ceil, raw_ws = str(raw_ceil) if raw_ceil is not None else None, gov.get("workspace_mode_ceiling")
    ws_ceil = raw_ws.strip() if isinstance(raw_ws, str) and raw_ws.strip() else None
    caps = _build_layer_caps(lim, tid=tid, ws=ws_ceil, bi=_opt_strs(gov.get("allowed_builtin_capabilities")))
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
            caps = [*intersect_capability_layers(caps, explicit), *(ec for ec in explicit if ec.resource not in ex_res)]
    return _TenantSnap(True, tenant_ceiling=t_ceil, ws_ceiling=ws_ceil, limits=lim, capabilities=tuple(caps))


def _extract_grant_narrowing(grants: Sequence[ResourceGrant]) -> dict[str, Any]:
    if not grants:
        return {}
    payloads, out = [dict(g.policy_payload or {}) for g in grants], {}
    tiers = [str(p["access_tier"]) for p in payloads if p.get("access_tier") is not None and str(p["access_tier"]) != ToolApprovalMode.INHERIT.value]
    if len(tiers) == len(payloads):
        out["access_tier"] = next((t for t in tiers if t not in ACCESS_TIER_RANK), max(tiers, key=lambda t: ACCESS_TIER_RANK[t]))
    ws = [str(p["workspace_mode"]).strip() for p in payloads if isinstance(p.get("workspace_mode"), str) and str(p["workspace_mode"]).strip()]
    if len(ws) == len(payloads):
        out["workspace_mode"] = max(ws, key=lambda m: _WS_RANK.get(m, -1))
    for k in _GRANT_NUM_KEYS:
        if all(_opt_int(p.get(k)) is not None for p in payloads):
            out[k] = max(int(p[k]) for p in payloads)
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
    principal: ExecutionPrincipal, reason: ToolAuthReason, msg: str, *, force: bool, pcaps: tuple[Capability, ...], snap: _TenantSnap | None = None
) -> ToolPolicyFacts:
    tc, tcaps, md = (snap.tenant_ceiling, snap.capabilities, snap.limits.get("max_d")) if snap else (None, (), None)
    return ToolPolicyFacts(
        principal, False, reason, msg, tc, force_approval=force, platform_capabilities=pcaps, tenant_capabilities=tcaps, max_delegation_depth=md
    )


async def _load_agent_grants(
    db: AsyncSession, tid: int, aid: int, principal: ExecutionPrincipal, space_id: str | None, live: bool, verify_shared: bool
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
        for bad, msg in (
            (agent.is_deleted != 0 or not bool(agent.enabled), "共享智能体已停用或已删除，拒绝发布交付物"),
            (agent.published_version is None or agent.published_snapshot is None, "共享智能体已取消发布，拒绝发布交付物"),
            (agent.tenant_id is not None and int(agent.tenant_id) != tid, "共享智能体不属于当前租户，拒绝发布交付物"),
        ):
            if bad:
                return [], msg
        layered = await resolve_effective_layered_grants(
            db, tenant_id=tid, ctx=gctx, resource_type=ResourceType.AGENT, resource_ids=[aid], asset_tenant_ids={aid: agent.tenant_id}, live=True
        )
        return (layered[aid], None) if layered.get(aid) else ([], "共享智能体访问授权已撤销或已过期，拒绝发布交付物")


async def verify_run_finalization_active(db: AsyncSession, run: AgentRun, *, settings: AppSettings | None = None) -> bool:
    """终态提交前的轻量实时活跃校验：完整核验租户存活、执行主体、委派边界与非 agent_access 业务域事实，免去工具/能力集构建。"""
    s = settings or AppSettings()
    eff_run = (
        (await db.scalar(select(AgentRun).where(AgentRun.id == run.id).execution_options(populate_existing=True)) or run)
        if not sa_inspect(run).modified
        else run
    )
    chain, imm_origin, _ancs = await _walk_chain(db, eff_run, max_depth=max(8, int(s.run.max_delegation_depth) + 2), live=True)
    tid = int(eff_run.tenant_id)
    snap = await _resolve_tenant_snap(db, tid, s, live=True, fail_closed_missing=True)
    if not snap.active:
        return False
    pcheck = await resolve_run_execution_principal(db, eff_run, delegation_chain=chain, live=True)
    if not pcheck.active:
        return False
    if _check_delegation_boundary(eff_run, imm_origin) is not None:
        return False
    for name, prov in _RUN_EXECUTION_FACT_PROVIDERS.items():
        if name == "agent_access":
            continue
        if (fact := await prov(db, eff_run)) is not None and not fact.allowed:
            return False
    return True


async def _resolve_facts(
    db: AsyncSession, run: AgentRun, s: AppSettings | None = None, skip_agent: bool = False, live: bool = False, verify_shared: bool = False
) -> ToolPolicyFacts:
    s, R, Op = s or AppSettings(), ToolAuthReason, CapabilityOperation
    eff_run = (
        (await db.scalar(select(AgentRun).where(AgentRun.id == run.id).execution_options(populate_existing=True)) or run)
        if live and not sa_inspect(run).modified
        else run
    )
    chain, imm_origin, ancs = await _walk_chain(db, eff_run, max_depth=max(8, int(s.run.max_delegation_depth) + 2), live=live)
    force, pcaps, tid = bool(s.mcp.force_approval or s.run.force_tool_approval), tuple(_build_layer_caps(_platform_limits(s))), int(eff_run.tenant_id)
    snap, pcheck = (
        await _resolve_tenant_snap(db, tid, s, live=live, fail_closed_missing=live),
        await resolve_run_execution_principal(db, eff_run, delegation_chain=chain, live=live),
    )
    p = pcheck.principal
    if not snap.active:
        return _inactive(p, R.PRINCIPAL_INACTIVE, snap.denial_message or "所属租户已停用或不存在", force=force, pcaps=pcaps)
    if not pcheck.active:
        r = R(pcheck.inactive_reason) if pcheck.inactive_reason in set(R) else R.PRINCIPAL_INACTIVE
        return _inactive(p, r, pcheck.inactive_message or "执行主体账号已停用或不存在", force=force, pcaps=pcaps, snap=snap)
    if (d_err := _check_delegation_boundary(eff_run, imm_origin)) is not None:
        return _inactive(p, d_err[0], d_err[1], force=force, pcaps=pcaps, snap=snap)

    domain_tiers, delegator_uid = [], p.delegator_user_id
    provs = [(n, fn) for n, fn in _RUN_EXECUTION_FACT_PROVIDERS.items() if n != "agent_access"]
    if not skip_agent and (ap := _RUN_EXECUTION_FACT_PROVIDERS.get("agent_access")) is not None:
        provs.append(("agent_access", ap))
    for _, prov in provs:
        if (fact := await prov(db, eff_run)) is None:
            continue
        delegator_uid = fact.delegator_user_id if fact.delegator_user_id is not None else delegator_uid
        if not fact.allowed:
            return _inactive(
                p, fact.denial_reason or R.PRINCIPAL_INACTIVE, fact.denial_message or "运行所属业务域授权已失效", force=force, pcaps=pcaps, snap=snap
            )
        if fact.access_tier is not None:
            domain_tiers.append(fact.access_tier)
    if delegator_uid != p.delegator_user_id:
        p = build_execution_principal_from_run(eff_run, delegation_chain=chain, delegator_user_id=delegator_uid)

    gn: dict[str, Any] = {}
    if eff_run.agent_id is not None:
        agent_grants, denial_msg = await _load_agent_grants(db, tid, int(eff_run.agent_id), p, eff_run.space_id, live, verify_shared)
        if denial_msg is not None:
            return _inactive(p, R.AGENT_REVOKED, denial_msg, force=force, pcaps=pcaps, snap=snap)
        gn = _extract_grant_narrowing(agent_grants)

    scope_tier, lim = await resolve_run_access_tier(db, eff_run), dict(snap.limits)
    for dt in (*domain_tiers, str(gn["access_tier"]) if "access_tier" in gn else None):
        scope_tier = _merge_tier(scope_tier, dt)
    for k, lk in _LIMIT_MAP:
        lim[lk] = _min_opt(lim[lk], int(gn[k])) if k in gn else lim[lk]
    lim["per_run"] = _min_opt(_min_opt(lim["per_run"], gn.get("max_children_per_run")), lim["win"])
    lim["net"] = lim["net"] and bool(gn.get("sandbox_network_enabled", True))
    p_ws = _eff_ws(str(eff_run.workspace_mode or AgentWorkspaceMode.SHARED.value), delegation_workspace_mode=snap.ws_ceiling)
    p_ws = _eff_ws(p_ws, delegation_workspace_mode=str(gn["workspace_mode"])) if "workspace_mode" in gn else p_ws
    run_to = min(lim["timeout"], int(eff_run.tool_timeout_seconds)) if getattr(eff_run, "tool_timeout_seconds", None) else lim["timeout"]
    p_builtins = _opt_strs(gn.get("allowed_builtin_capabilities"))
    if eff_run.agent_builtin_capabilities and (rb := tuple(sorted({str(c) for c in eff_run.agent_builtin_capabilities if str(c).strip()}))):
        p_builtins = (tuple(sorted(set(p_builtins) & set(rb))) or None) if p_builtins is not None else rb
    p_caps = _build_layer_caps(lim, tid=tid, ws=p_ws, sid=eff_run.project_id or eff_run.space_id or eff_run.session_id, bi=p_builtins, to=run_to)
    p_caps.append(automation_capability(Op.READ))
    if await _has_automation_create(db, tenant_id=tid, user_id=int(p.initiator_user_id)):
        p_caps.append(automation_capability(Op.CREATE, approval_policy=p.automation_approval_policy))

    del_tier, del_ws, del_caps, del_cc = None, None, None, []
    if imm_origin is not None:
        del_caps = frozenset(imm_origin.agent_builtin_capabilities or ())
        for anc in ancs:
            del_tier = _merge_tier(del_tier, await resolve_run_access_tier(db, anc))
            aws = str(anc.workspace_mode or AgentWorkspaceMode.SHARED.value)
            del_ws = _eff_ws(aws) if del_ws is None else _eff_ws(del_ws, delegation_workspace_mode=aws)
            if anc.parent_run_id is not None and str(anc.trigger_source or "") == RunTriggerSource.DELEGATION.value:
                del_caps &= frozenset(anc.agent_builtin_capabilities or ())
        del_cc = [workspace_capability(Op.WRITE, workspace_mode=del_ws), workspace_capability(Op.READ, workspace_mode=del_ws)]
        del_cc.extend((sandbox_capability(network_enabled=lim["net"], workspace_mode=del_ws), _del_cap(lim, tuple(sorted(del_caps)) if del_caps else None)))
    caps_t = (pcaps, snap.capabilities, tuple(p_caps), tuple(del_cc))
    nums_t = (lim["max_d"], lim["net"], lim["cpu"], lim["mem"], lim["file_b"], lim["total_b"])
    ver = f"run:{eff_run.id}:v{int(eff_run.agent_config_version or 1)}"
    return ToolPolicyFacts(p, True, None, "", snap.tenant_ceiling, scope_tier, del_tier, del_ws, del_caps, force, ver, *caps_t, *nums_t)


async def resolve_run_policy_facts(db: AsyncSession, run: AgentRun, *, settings: AppSettings | None = None, skip_agent_access: bool = False) -> ToolPolicyFacts:
    return await _resolve_facts(db, run, settings, skip_agent_access)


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
    s, R, zero, facts = settings or AppSettings(), ToolAuthReason, ArtifactPublishLimits(0, 0, 0), None
    ms, mt, mc = max_single_bytes, max_total_bytes, max_file_count
    if run is not None and run.tenant_id is not None:
        with _scope_ctx(int(run.tenant_id)):
            facts = await _resolve_facts(db, run, s, True, True, True)
        if not facts.principal_active:
            msg = facts.principal_denial_message or "所属租户或执行主体授权已失效，拒绝发布交付物"
            return LiveArtifactPublishPolicy(False, zero, facts.principal_denial_reason or R.PRINCIPAL_INACTIVE, msg, facts)
    else:
        tid = int(tenant_id)
        snap = await _resolve_tenant_snap(db, tid, s, live=True, fail_closed_missing=True)
        if not snap.active:
            return LiveArtifactPublishPolicy(False, zero, R.PRINCIPAL_INACTIVE, snap.denial_message or "所属租户已停用或不存在，拒绝发布文件")
        if owner_id is not None:
            pc = await resolve_run_execution_principal(db, AgentRun(id="", tenant_id=tid, owner_id=int(owner_id)), live=True)
            if not pc.active:
                r = R(pc.inactive_reason) if pc.inactive_reason in set(R) else R.PRINCIPAL_INACTIVE
                return LiveArtifactPublishPolicy(False, zero, r, pc.inactive_message or "执行主体账号或租户成员资格已失效，拒绝发布文件")
        ms, mt, mc = _min_opt(ms, snap.limits["raw_fb"]), _min_opt(mt, snap.limits["raw_tb"]), _min_opt(mc, snap.limits["raw_fc"])
    base_s = int(s.artifact.generated_max_bytes) if default_max_single_bytes is None else int(default_max_single_bytes)
    kw: dict[str, Any] = {
        "default_max_single_bytes": base_s,
        "default_max_total_bytes": s.artifact.owner_max_bytes,
        "default_max_file_count": s.artifact.owner_max_files,
    }
    kw |= {"policy_facts": facts, "explicit_limits": explicit_limits, "max_single_bytes": ms, "max_total_bytes": mt, "max_file_count": mc}
    return LiveArtifactPublishPolicy(True, resolve_artifact_publish_limits(**kw), policy_facts=facts)


def evaluate_tool_binding(
    definition: ToolDefinition,
    binding: ToolBinding,
    facts: ToolPolicyFacts,
    *,
    resource: ResourceAuthorizationFact | None = None,
    interrupt_on: bool = False,
) -> ToolBinding:
    """批量审批预判与派发共用规则。派发时纳入资源域实时事实。"""
    rf = resource or ResourceAuthorizationFact(extra_constraints=binding.constraints)
    if rf.effective_effect is not None:
        definition = replace(definition, effect=rf.effective_effect)
    live = compose_tool_authorization(
        definition,
        principal=facts.principal,
        facts=facts,
        resource_valid=rf.resource_valid,
        resource_denial_reason=rf.resource_denial_reason,
        resource_denial_message=rf.resource_denial_message,
        resource_published=rf.resource_published,
        credentials_available=rf.credentials_available,
        resource_ceiling_tier=rf.resource_ceiling_tier,
        grant_access_tier=rf.grant_access_tier,
        binding_access_tier=rf.binding_access_tier,
        extra_constraints=rf.extra_constraints,
        require_all=rf.require_all,
        policy_version=rf.policy_version,
        resource_capability=rf.resource_capability,
        credential_ref=rf.credential_ref or binding.credential_ref,
    )
    decision = tighten_authorization_decisions(binding.decision, live)
    if interrupt_on and decision.is_allowed:
        decision = replace(decision, outcome=ToolAuthOutcome.REQUIRE_APPROVAL, reason=ToolAuthReason.APPROVAL_REQUIRED)
    return replace(
        binding,
        decision=decision,
        constraints=decision.constraints,
        binding_version=rf.binding_version or binding.binding_version,
        published_version=rf.published_version if rf.published_version is not None else binding.published_version,
        credential_ref=rf.credential_ref or decision.credential_ref or binding.credential_ref,
    )


def preview_tool_approval(
    definition: ToolDefinition | None,
    binding: ToolBinding | None,
    facts: ToolPolicyFacts,
    *,
    interrupt_on: bool,
    session_granted: bool,
) -> ToolAuthOutcome:
    """只决定 SDK 是否需要暂停批次。资源可用性在派发时实时复核。"""
    if definition is not None and binding is not None:
        decision = evaluate_tool_binding(definition, binding, facts, interrupt_on=interrupt_on).decision
        if decision.is_denied and decision.reason in (ToolAuthReason.DENY_UNAPPROVED, ToolAuthReason.UNATTENDED_POLICY_EXCEEDS_GRANT):
            return ToolAuthOutcome.DENY
        interrupt_on = decision.requires_approval
    return ToolAuthOutcome.REQUIRE_APPROVAL if interrupt_on and not session_granted else ToolAuthOutcome.ALLOW


async def authorize_tool_dispatch(
    db: AsyncSession,
    run: AgentRun,
    *,
    facts: ToolPolicyFacts,
    settings: AppSettings,
    tool_name: str,
    call_id: str,
    args_digest: str,
    definition: ToolDefinition | None,
    binding: ToolBinding | None,
    resource: ResourceAuthorizationFact | None,
    evidence: ApprovedActionEvidence | None,
    session_granted: bool,
    interrupt_on: bool,
) -> ToolBinding:
    """执行前统一裁决。显式拒绝优先，审批只确认当前主体获准的动作。"""
    if definition is not None and binding is not None:
        binding = evaluate_tool_binding(definition, binding, facts, resource=resource, interrupt_on=interrupt_on)
    else:
        decision = (
            ToolAuthorizationDecision(ToolAuthOutcome.REQUIRE_APPROVAL, ToolAuthReason.APPROVAL_REQUIRED)
            if interrupt_on
            else ToolAuthorizationDecision(ToolAuthOutcome.ALLOW, ToolAuthReason.ALLOWED)
        )
        binding = ToolBinding(tool_name, decision, credential_ref=f"principal:{facts.principal.effective_principal_id}")
    decision = binding.decision
    if decision.is_denied:
        return binding
    if evidence is not None:
        if evidence.call_id != call_id or not verify_action_approval_evidence(evidence, binding=binding, principal=facts.principal, args_digest=args_digest):
            raise PermissionError("审批绑定校验失败：工具版本、凭据、主体、有效期或规范化参数已变化，请重新确认")
        source = "interrupt"
    elif session_granted:
        token = resource.session_grant_token if resource else None
        if (resource and token is None) or not await is_session_tool_allowed(
            db, run, binding.tool_name, token=dict(token) if token is not None else None, run_settings=settings.run
        ):
            raise PermissionError("会话放行已撤销或策略已变化，请重新确认工具调用")
        source = "session"
    else:
        return binding
    return replace(binding, decision=replace(decision, outcome=ToolAuthOutcome.ALLOW, reason=ToolAuthReason.ALLOWED, source=source))


# 仅首个输入检查点保存，沿用现有强类型绑定和能力交集。
_RUN_TOOL_BINDINGS = TypeAdapter(dict[str, ToolBinding])


def snapshot_tool_bindings(bindings: dict[str, ToolBinding]) -> dict[str, Any]:
    return _RUN_TOOL_BINDINGS.dump_python(bindings, mode="json", exclude={"__all__": {"decision": {"audit_context"}}})


def restore_tool_bindings(raw: object, current: Mapping[str, ToolBinding]) -> dict[str, ToolBinding]:
    frozen = _RUN_TOOL_BINDINGS.validate_python(raw)
    restored = {}
    for name, binding in current.items():
        previous = frozen.get(name)
        if previous is None or (
            previous.tool_name,
            previous.resource_type,
            previous.resource_id,
            previous.binding_version,
            previous.schema_hash,
        ) != (binding.tool_name, binding.resource_type, binding.resource_id, binding.binding_version, binding.schema_hash):
            decision = replace(
                binding.decision, outcome=ToolAuthOutcome.DENY, reason=ToolAuthReason.RESOURCE_UNBOUND, message="工具未在本轮授权或定义已变更，请重新发起任务"
            )
        else:
            decision = tighten_authorization_decisions(previous.decision, binding.decision)
        restored[name] = replace(binding, decision=decision, constraints=decision.constraints)
    return restored
