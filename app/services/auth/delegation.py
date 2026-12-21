# -*- coding: utf-8 -*-
"""纯领域工具权限模型、细粒度 Capability 求交引擎与统一策略组合规则（零数据库与上层业务依赖）。"""

from __future__ import annotations

from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass, replace
from functools import partial
import json
from typing import Any, Literal, TypeGuard

import app.core.enums.tool as _te
from app.core.enums.tool import CapabilityOperation as CapabilityOperation, CapabilityResource as CapabilityResource
from app.core.enums.agent import AgentWorkspaceMode, resolve_effective_workspace_mode as _eff_ws
from app.core.enums.automation import AutomationApprovalPolicy as _AutoPol
from app.core.enums.mcp import McpApprovalConstraint as _MAC
from app.core.enums.run import RunCallKind
from app.core.security import ExecutionPrincipal
from app.core.settings import AppSettings

_CR, _CO, _R, _Out, _M, _D = (
    _te.CapabilityResource,
    _te.CapabilityOperation,
    _te.ToolAuthReason,
    _te.ToolAuthOutcome,
    _te.ToolApprovalMode,
    _te.ToolActionDomain,
)
HARD_APPROVAL_CONSTRAINTS: frozenset[str] = frozenset({_MAC.UNTRUSTED_TOOL.value, _MAC.CALLER.value, _MAC.DEPLOYMENT.value, _R.UNCONFIRMED_WRITE.value})
_AUTO_RANK = {_AutoPol.AUTO_APPROVE.value: 0, _AutoPol.WAIT_APPROVAL.value: 1, _AutoPol.DENY_UNAPPROVED.value: 2}
_BOOL_ALLOW = frozenset("network_enabled allow_network allow_credentials writable".split())
_BOOL_RESTRICT = frozenset("require_human_approval readonly per_user_identity".split())
_NUM_S = "max_cpu_cores max_memory_mb max_timeout_seconds timeout_seconds max_file_bytes max_single_bytes max_total_bytes "
_NUM_MIN = frozenset((_NUM_S + "max_file_count max_files max_depth max_children_per_run max_children_per_window max_subagent_budget").split())
_SET_INTER = frozenset("allowed_tools allowed_target_agent_ids allowed_builtin_capabilities allowed_scopes allowed_hosts".split())
_EXACT = frozenset("tenant_id connection_id scope_id".split())
_SANDBOX_EXEC = frozenset("execute_python run_command execute_bash start_command check_command stop_command".split())


def _is_int(v: Any) -> TypeGuard[int]:
    return isinstance(v, int) and not isinstance(v, bool)


def _is_seq(v: Any) -> bool:
    return isinstance(v, Sequence) and not isinstance(v, (str, bytes))


def _min_nn(cur: int | None, *raws: Any) -> int | None:
    for r in raws:
        if _is_int(r):
            cur = max(0, r) if cur is None else min(cur, max(0, r))
    return cur


def _norm_path(path: str) -> str:
    return "/" + "/".join(p for p in str(path).strip().split("/") if p and p != ".")


def _as_seq(v: Any) -> Sequence[Any]:
    return v if _is_seq(v) else (v,)


def _freeze(val: Any) -> Any:
    if isinstance(val, (set, frozenset)):
        return tuple(sorted((_freeze(v) for v in val), key=str))
    if isinstance(val, (list, tuple)):
        return tuple(_freeze(v) for v in val)
    return tuple((str(k), _freeze(val[k])) for k in sorted(val, key=str)) if isinstance(val, Mapping) else val


@dataclass(frozen=True, slots=True)
class Capability:
    resource: _te.CapabilityResource
    operation: _te.CapabilityOperation
    constraints: tuple[tuple[str, Any], ...] = ()

    @classmethod
    def of(cls, resource: _te.CapabilityResource | str, operation: _te.CapabilityOperation | str, **constraints: Any) -> Capability:
        res = resource if isinstance(resource, _CR) else _CR(str(resource))
        op = operation if isinstance(operation, _CO) else _CO(str(operation))
        items = []
        for k, v in sorted(constraints.items()):
            if v is not None:
                if _is_seq(v) and k == "allowed_paths":
                    v = tuple(sorted({_norm_path(str(p)) for p in v if str(p).strip()}))
                elif _is_seq(v) and k == "allowed_target_agent_ids":
                    v = tuple(sorted({int(a) for a in v}))
                elif _is_seq(v) and k in _SET_INTER:
                    v = tuple(sorted({str(x) for x in v}))
                else:
                    v = _freeze(v)
                items.append((k, v))
        return cls(res, op, tuple(items))

    def constraint_map(self) -> dict[str, Any]:
        return dict(self.constraints)

    def to_dict(self) -> dict[str, Any]:
        c = {k: (list(v) if isinstance(v, tuple) else v) for k, v in self.constraints}
        return {"resource": self.resource.value, "operation": self.operation.value, "constraints": c}


def _op_cap(res: _te.CapabilityResource, default_op: _te.CapabilityOperation) -> Callable[..., Capability]:
    def factory(operation: _te.CapabilityOperation = default_op, **kw: Any) -> Capability:
        return Capability.of(res, operation, **kw)

    return factory


workspace_capability = _op_cap(_CR.WORKSPACE, _CO.READ)
sandbox_capability = partial(Capability.of, _CR.SANDBOX, _CO.EXECUTE)
artifact_capability = _op_cap(_CR.ARTIFACT, _CO.PUBLISH)
mcp_capability = partial(Capability.of, _CR.MCP, _CO.INVOKE)
agent_delegation_capability = partial(Capability.of, _CR.AGENT, _CO.DELEGATE)
memory_capability = _op_cap(_CR.MEMORY, _CO.READ)
automation_capability = _op_cap(_CR.AUTOMATION, _CO.CREATE)


def intersect_capability_constraints(a: Mapping[str, Any], b: Mapping[str, Any]) -> tuple[dict[str, Any] | None, _te.ToolAuthReason | None, str]:
    merged: dict[str, Any] = {}
    for k in sorted(set(a) | set(b)):
        va, vb = a.get(k), b.get(k)
        if va is None and vb is None:
            continue
        if va is None or vb is None:
            merged[k] = vb if va is None else va
        elif k in _BOOL_ALLOW or k in _BOOL_RESTRICT:
            merged[k] = (bool(va) and bool(vb)) if k in _BOOL_ALLOW else (bool(va) or bool(vb))
        elif k in _NUM_MIN:
            if (lo := min(va, vb)) < 0:
                return None, _R.CAPABILITY_DENIED, f"能力约束 {k} 配额不足"
            merged[k] = lo
        elif k == "allowed_paths":
            na, nb = [tuple(dict.fromkeys(_norm_path(str(p)) for p in _as_seq(x) if str(p).strip())) for x in (va, vb)]
            kept = {p for p in na if any(q == "/" or p == q or p.startswith(q + "/") for q in nb)}
            kept |= {q for q in nb if any(p == "/" or q == p or q.startswith(p + "/") for p in na)}
            if not kept:
                return None, _R.CAPABILITY_DENIED, "工作区路径能力交集为空"
            merged[k] = tuple(sorted(kept))
        elif k in _SET_INTER:
            if not (ov := tuple(sorted(set(_as_seq(va)) & set(_as_seq(vb)), key=str))):
                return None, _R.CAPABILITY_DENIED, f"能力白名单 {k} 交集为空"
            merged[k] = ov
        elif k in ("workspace_mode", "access_tier"):
            merged[k] = _eff_ws(str(va), delegation_workspace_mode=str(vb)) if k == "workspace_mode" else _te.narrow_access_tier(str(va), str(vb))
        elif k == "approval_policy":
            sa, sb = str(va), str(vb)
            if sa not in _AUTO_RANK or sb not in _AUTO_RANK:
                return None, _R.INVALID_POLICY, "自动化审批策略约束无效"
            merged[k] = sa if _AUTO_RANK[sa] >= _AUTO_RANK[sb] else sb
        elif va != vb:
            rsn = _R.TENANT_MISMATCH if k == "tenant_id" else _R.CAPABILITY_DENIED
            return None, rsn, f"能力{'作用域' if k in _EXACT else ''}约束 {k} {'不匹配' if k in _EXACT else '冲突'}"
        else:
            merged[k] = va
    return merged, None, ""


def intersect_capabilities(base: Capability, other: Capability) -> Capability | None:
    if base.resource != other.resource or base.operation != other.operation:
        return None
    m, rsn, _ = intersect_capability_constraints(base.constraint_map(), other.constraint_map())
    return None if m is None or rsn is not None else Capability.of(base.resource, base.operation, **m)


def intersect_capability_layers(*layers: Sequence[Capability] | None) -> tuple[Capability, ...]:
    if not (active := [tuple(layer) for layer in layers if layer]):
        return ()
    cur = list(active[0])
    for layer in active[1:]:
        by_res: dict[_te.CapabilityResource, list[Capability]] = {}
        for c in layer:
            by_res.setdefault(c.resource, []).append(c)
        nxt: list[Capability] = []
        for c in cur:
            cands = by_res.get(c.resource)
            add = [c] if not cands else [it for o in cands if o.operation == c.operation and (it := intersect_capabilities(c, o)) is not None]
            nxt.extend(x for x in add if x not in nxt)
        cur = nxt
    return tuple(cur)


def _check_hard_bounds(cap: Capability, *, delegation_depth: int | None = None) -> tuple[_te.ToolAuthReason, str] | None:
    cm, ro = cap.constraint_map(), (cap.resource, cap.operation)
    ro_ws = cm.get("workspace_mode") == AgentWorkspaceMode.READONLY.value or cm.get("readonly") is True or cm.get("writable") is False
    if ro == (_CR.WORKSPACE, _CO.WRITE) and ro_ws:
        return _R.READONLY_WORKSPACE, "当前工作区处于只读模式（readonly），禁止执行写操作"
    if cap.resource == _CR.MCP and cm.get("allow_credentials") is False:
        return _R.CREDENTIALS_UNAVAILABLE, "MCP 能力未授权使用凭据"
    if delegation_depth is not None and ro == (_CR.AGENT, _CO.DELEGATE) and _is_int(md := cm.get("max_depth")) and delegation_depth >= md:
        return _R.DELEGATION_DEPTH_EXCEEDED, f"当前委派深度（{delegation_depth}）已达到最大允许深度（{md}），禁止继续向下委派"
    return None


def evaluate_required_capability(req: Capability, *layers: Sequence[Capability] | None, delegation_depth: int = 0) -> tuple[Capability | None, Any, str]:
    cur = req
    for layer in layers:
        if not layer or not (same_r := [c for c in layer if c.resource == cur.resource]):
            continue
        if not (same_o := [c for c in same_r if c.operation == cur.operation]):
            return None, _R.CAPABILITY_DENIED, f"当前权限层未授予 {cur.resource.value}:{cur.operation.value} 能力"
        matched, last_r, last_m = None, None, ""
        for cand in same_o:
            m, last_r, last_m = intersect_capability_constraints(cur.constraint_map(), cand.constraint_map())
            if m is not None and last_r is None:
                matched = Capability.of(cur.resource, cur.operation, **m)
                break
        if matched is None:
            return None, last_r or _R.CAPABILITY_DENIED, last_m or f"能力 {cur.resource.value}:{cur.operation.value} 约束交集为空"
        cur = matched
    hard = _check_hard_bounds(cur, delegation_depth=delegation_depth)
    return (None, hard[0], hard[1]) if hard is not None else (cur, None, "")


@dataclass(frozen=True, slots=True)
class ToolSearchMetadata:
    raw_name: str = ""
    tool_id: int | None = None
    tool_version: int | None = None
    connection_id: int | None = None
    remote_name: str = ""


@dataclass(frozen=True, slots=True)
class ToolDefinition:
    name: str
    effect: _te.ToolEffect
    recovery: _te.RecoveryPolicy
    call_kind: RunCallKind = RunCallKind.TOOL
    tool_kind: _te.ToolKind | None = None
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
    action_domain: _te.ToolActionDomain = _D.PERSISTENT_ACTION
    default_requires_approval: bool = False
    capability: Capability | None = None


@dataclass(frozen=True, slots=True)
class ToolAuthorizationDecision:
    outcome: _te.ToolAuthOutcome
    reason: _te.ToolAuthReason
    constraints: tuple[str, ...] = ()
    policy_version: str = "v1"
    effective_tier: str | None = None
    source: str = "policy"
    message: str = ""
    effective_capabilities: tuple[Capability, ...] = ()
    effective_constraints: tuple[tuple[str, Any], ...] = ()
    credential_ref: str | None = None
    audit_context: tuple[tuple[str, Any], ...] = ()

    @property
    def is_allowed(self) -> bool:
        return self.outcome == _Out.ALLOW

    @property
    def is_denied(self) -> bool:
        return self.outcome == _Out.DENY

    @property
    def requires_approval(self) -> bool:
        return self.outcome == _Out.REQUIRE_APPROVAL


@dataclass(frozen=True, slots=True)
class ToolBinding:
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
class ToolPolicyFacts:
    principal: ExecutionPrincipal
    principal_active: bool = True
    principal_denial_reason: _te.ToolAuthReason | None = None
    principal_denial_message: str = ""
    tenant_ceiling: str | None = None
    scope_access_tier: str | None = None
    delegation_ceiling_tier: str | None = None
    delegation_workspace_mode: str | None = None
    delegation_capabilities: frozenset[str] | None = None
    force_approval: bool = False
    policy_version: str = "v1"
    platform_capabilities: tuple[Capability, ...] = ()
    tenant_capabilities: tuple[Capability, ...] = ()
    principal_capabilities: tuple[Capability, ...] = ()
    delegation_capability_constraints: tuple[Capability, ...] = ()
    max_delegation_depth: int | None = None
    sandbox_network_enabled: bool = False
    sandbox_max_cpu_cores: float | None = None
    sandbox_max_memory_mb: int | None = None
    artifact_max_file_bytes: int | None = None
    artifact_max_total_bytes: int | None = None


@dataclass(frozen=True, slots=True)
class ArtifactPublishLimits:
    max_single_bytes: int
    max_total_bytes: int | None = None
    max_file_count: int | None = None


@dataclass(frozen=True, slots=True)
class DelegationLimits:
    max_depth: int
    max_children_per_run: int
    max_children_per_window: int
    allowed_builtin_capabilities: frozenset[str] | None = None
    allowed_target_agent_ids: frozenset[int] | None = None
    explicit_zero_budget: bool = False

    @property
    def is_exhausted(self) -> bool:
        return self.explicit_zero_budget or min(self.max_depth, self.max_children_per_run, self.max_children_per_window) <= 0


def _pos(v: int | None) -> int | None:
    return max(0, int(v)) if v and int(v) > 0 else None


def _caps_for(f: ToolPolicyFacts | None, ac: Capability | None, r: _te.CapabilityResource, o: _te.CapabilityOperation) -> list[Capability]:
    layers = (*f.platform_capabilities, *f.tenant_capabilities, *f.principal_capabilities, *f.delegation_capability_constraints) if f else ()
    return [c for c in ((*([ac] if ac else ()), *layers)) if c.resource == r and c.operation == o]


def resolve_artifact_publish_limits(
    *,
    default_max_single_bytes: int,
    default_max_total_bytes: int | None = None,
    default_max_file_count: int | None = None,
    policy_facts: ToolPolicyFacts | None = None,
    authorized_capability: Capability | None = None,
    explicit_limits: ArtifactPublishLimits | None = None,
    max_single_bytes: int | None = None,
    max_total_bytes: int | None = None,
    max_file_count: int | None = None,
) -> ArtifactPublishLimits:
    f, el = policy_facts, explicit_limits
    ms = _min_nn(max(0, int(default_max_single_bytes)), f.artifact_max_file_bytes if f else None, el.max_single_bytes if el else None, max_single_bytes)
    mt = _min_nn(_pos(default_max_total_bytes), f.artifact_max_total_bytes if f else None, el.max_total_bytes if el else None, max_total_bytes)
    mc = _min_nn(_pos(default_max_file_count), el.max_file_count if el else None, max_file_count)
    for cap in _caps_for(f, authorized_capability, _CR.ARTIFACT, _CO.PUBLISH):
        cm = cap.constraint_map()
        ms = _min_nn(ms, cm.get("max_file_bytes"), cm.get("max_single_bytes"))
        mt, mc = _min_nn(mt, cm.get("max_total_bytes")), _min_nn(mc, cm.get("max_file_count"), cm.get("max_files"))
    return ArtifactPublishLimits(ms or 0, mt, mc)


def resolve_delegation_limits(
    *,
    max_delegation_depth: int = 2,
    max_subagents_per_turn: int = 24,
    max_subagents_per_session_window: int = 48,
    policy_facts: ToolPolicyFacts | None = None,
    authorized_capability: Capability | None = None,
    explicit_max_depth: int | None = None,
) -> DelegationLimits:
    f = policy_facts
    depth = _min_nn(max(1, int(max_delegation_depth)), explicit_max_depth, f.max_delegation_depth if f else None) or 0
    per_win, zero = max(1, int(max_subagents_per_session_window)), False
    per_run = min(max(1, int(max_subagents_per_turn)), per_win)
    builtins = frozenset(f.delegation_capabilities) if f and f.delegation_capabilities is not None else None
    targets: frozenset[int] | None = None
    for cap in _caps_for(f, authorized_capability, _CR.AGENT, _CO.DELEGATE):
        cm = cap.constraint_map()
        depth = _min_nn(depth, cm.get("max_depth")) or 0
        for k in ("max_children_per_window", "max_subagent_budget", "max_children_per_run"):
            if _is_int(v_raw := cm.get(k)):
                per_run, zero = min(per_run, max(0, v_raw)), zero or v_raw <= 0
                per_win = min(per_win, max(0, v_raw)) if k != "max_children_per_run" else per_win
        if isinstance(rb := cm.get("allowed_builtin_capabilities"), (list, tuple, set, frozenset)):
            bs = frozenset(str(x) for x in rb if str(x).strip())
            builtins = bs if builtins is None else (builtins & bs)
        if isinstance(rt := cm.get("allowed_target_agent_ids"), (list, tuple, set, frozenset)):
            ts = frozenset(int(x) for x in rt if _is_int(x))
            targets = ts if targets is None else (targets & ts)
    return DelegationLimits(depth, per_run, per_win, builtins, targets, zero)


def infer_tool_capability(
    d: ToolDefinition, *, principal: ExecutionPrincipal, facts: ToolPolicyFacts, resource_capability: Capability | None = None
) -> Capability:
    f, sc, nm = facts, principal.resource_scope, d.name
    eff_ws = _eff_ws(sc.workspace_mode, delegation_workspace_mode=f.delegation_workspace_mode)
    op_rw = _CO.WRITE if d.effect == _te.ToolEffect.WRITE else _CO.READ
    art_kw = {"max_file_bytes": f.artifact_max_file_bytes, "max_total_bytes": f.artifact_max_total_bytes}
    if d.capability is not None:
        base, ro = d.capability, (d.capability.resource, d.capability.operation)
        if ro == (_CR.ARTIFACT, _CO.PUBLISH):
            ex: Capability | None = artifact_capability(_CO.PUBLISH, **art_kw)
        else:
            ex = agent_delegation_capability(max_depth=f.max_delegation_depth) if ro == (_CR.AGENT, _CO.DELEGATE) else None
        base = m if ex is not None and (m := intersect_capabilities(base, ex)) is not None else base
    elif nm in {"present_files", "publish_artifact"}:
        base = artifact_capability(_CO.PUBLISH, **art_kw)
    elif d.tool_kind == _te.ToolKind.MCP or d.action_domain == _D.EXTERNAL_CONNECTOR:
        sm = d.search_metadata
        cid = str(sm.connection_id) if sm and sm.connection_id is not None else None
        base = mcp_capability(connection_id=cid, allowed_tools=(sm.remote_name if sm and sm.remote_name else nm,), allow_credentials=True)
    elif d.action_domain == _D.ORCHESTRATION_DISPATCH or nm in {"delegate_to_agent", "spawn_subagent"}:
        base = agent_delegation_capability(max_depth=f.max_delegation_depth)
    elif d.action_domain == _D.CONTROL_PLANE:
        base = Capability.of(_CR.CONTROL_PLANE, _CO.MANAGE)
    elif d.action_domain == _D.EPHEMERAL_SANDBOX:
        sb = {"network_enabled": f.sandbox_network_enabled, "max_cpu_cores": f.sandbox_max_cpu_cores, "max_memory_mb": f.sandbox_max_memory_mb}
        if nm in _SANDBOX_EXEC:
            base = sandbox_capability(**sb, workspace_mode=eff_ws)
        else:
            base = workspace_capability(op_rw, workspace_mode=eff_ws, scope_id=sc.project_id or sc.space_id or sc.session_id)
    elif "memory" in nm:
        base = memory_capability(op_rw, tenant_id=principal.tenant_id)
    elif "automation" in nm:
        base = automation_capability(_CO.CREATE if d.effect == _te.ToolEffect.WRITE else _CO.READ, approval_policy=principal.automation_approval_policy)
    else:
        base = workspace_capability(op_rw, workspace_mode=eff_ws)
    return m if resource_capability is not None and (m := intersect_capabilities(base, resource_capability)) is not None else base


def _norm_tier(raw: str | None) -> tuple[str | None, bool]:
    if raw is None or str(raw) == _M.INHERIT.value:
        return None, False
    return (str(raw), False) if str(raw) in _te.ACCESS_TIER_RANK else (None, True)


def compose_tool_authorization(
    definition: ToolDefinition,
    *,
    principal: ExecutionPrincipal,
    facts: ToolPolicyFacts,
    resource_valid: bool = True,
    resource_denial_reason: _te.ToolAuthReason | None = None,
    resource_denial_message: str = "",
    resource_published: bool = True,
    credentials_available: bool = True,
    resource_ceiling_tier: str | None = None,
    grant_access_tier: str | None = None,
    binding_access_tier: str | None = None,
    extra_constraints: Sequence[str] = (),
    require_all: bool = False,
    policy_version: str | None = None,
    credential_ref: str | None = None,
    resource_capability: Capability | None = None,
) -> ToolAuthorizationDecision:
    d, f, p, ver = definition, facts, principal, policy_version or facts.policy_version or "v1"
    cred = credential_ref if credential_ref is not None else f"principal:{p.effective_principal_id}"
    ac = tuple((k, _freeze(v)) for k, v in sorted(p.to_audit_context().items()))
    et: str | None = None
    ts, ec, ecc, cs = "policy", (), (), ()

    def _mk(out: Any, rsn: Any, src: str | None = None, msg: str = "", tier: str | None = None, ov: Any = None) -> ToolAuthorizationDecision:
        return ToolAuthorizationDecision(out, rsn, cs if ov is None else ov, ver, et if tier is None else tier, src or ts, msg, ec, ecc, cred, ac)

    checks = (
        (not f.principal_active, f.principal_denial_reason or _R.PRINCIPAL_INACTIVE, "principal", f.principal_denial_message or "执行主体授权失效"),
        (not resource_valid, resource_denial_reason or _R.RESOURCE_UNBOUND, "resource", resource_denial_message or "目标资源不可用或已解绑"),
        (not resource_published, _R.RESOURCE_UNPUBLISHED, "resource", resource_denial_message or "目标资源尚未发布或已下架"),
        (not credentials_available, resource_denial_reason or _R.CREDENTIALS_UNAVAILABLE, "credentials", resource_denial_message or "缺少有效工具凭据"),
    )
    for cond, rsn, src, msg in checks:
        if cond:
            return _mk(_Out.DENY, rsn, src, msg)
    eff_ws = _eff_ws(p.resource_scope.workspace_mode, delegation_workspace_mode=f.delegation_workspace_mode)
    if d.action_domain == _D.EPHEMERAL_SANDBOX and d.effect == _te.ToolEffect.WRITE and eff_ws == AgentWorkspaceMode.READONLY.value:
        return _mk(_Out.DENY, _R.READONLY_WORKSPACE, "workspace", "工作区只读，禁止写操作", _M.READ_ONLY.value, (_R.READONLY_WORKSPACE.value,))
    tiers = (("tenant", f.tenant_ceiling), ("connection", resource_ceiling_tier), ("grant", grant_access_tier))
    for src, raw_t in (*tiers, ("agent", binding_access_tier), ("space", f.scope_access_tier), ("delegation", f.delegation_ceiling_tier)):
        concrete, invalid = _norm_tier(raw_t)
        if invalid:
            return replace(_mk(_Out.DENY, _R.INVALID_POLICY, "invalid_policy", "检测到非法权限档位，已拒绝"), effective_tier=None)
        if concrete is not None and (et is None or _te.ACCESS_TIER_RANK[concrete] < _te.ACCESS_TIER_RANK[et]):
            et, ts = concrete, src
    req_cap = infer_tool_capability(d, principal=p, facts=f, resource_capability=resource_capability)
    res_l = (resource_capability,) if resource_capability else ()
    layers = (f.platform_capabilities, f.tenant_capabilities, f.principal_capabilities, f.delegation_capability_constraints, res_l)
    eff_cap, cap_r, cap_m = evaluate_required_capability(req_cap, *layers, delegation_depth=p.delegation_depth)
    if eff_cap is None or cap_r is not None:
        return _mk(_Out.DENY, cap_r or _R.CAPABILITY_DENIED, "capability", cap_m or "能力交集校验未通过")
    ec, ecc, cmap = (eff_cap,), eff_cap.constraints, eff_cap.constraint_map()
    if d.action_domain in (_D.CONTROL_PLANE, _D.EPHEMERAL_SANDBOX):
        return _mk(_Out.ALLOW, _R.ALLOWED, "workspace" if d.action_domain == _D.EPHEMERAL_SANDBOX else None)
    is_ext, raw_c = d.action_domain == _D.EXTERNAL_CONNECTOR, [str(i).strip() for i in extra_constraints if str(i).strip()]
    raw_c += [_MAC.CALLER.value] if require_all or cmap.get("require_human_approval") is True else []
    raw_c += [_MAC.DEPLOYMENT.value] if f.force_approval and is_ext else []
    cs = tuple(dict.fromkeys(raw_c))
    has_hard, is_read = any(c in HARD_APPROVAL_CONSTRAINTS for c in cs), d.effect == _te.ToolEffect.READ

    def _auto(ap: str | None, blocked: bool, needs: bool, m_exc: str, m_deny: str) -> Any:
        if ap == _AutoPol.AUTO_APPROVE.value and blocked:
            return _mk(_Out.DENY, _R.UNATTENDED_POLICY_EXCEEDS_GRANT, "automation", m_exc)
        return _mk(_Out.DENY, _R.DENY_UNAPPROVED, "automation", m_deny) if ap == _AutoPol.DENY_UNAPPROVED.value and needs else None

    if d.action_domain == _D.ORCHESTRATION_DISPATCH:
        if not is_read and et == _M.READ_ONLY.value:
            return _mk(_Out.DENY, _R.READ_ONLY_PERMISSION, msg="当前运行处于只读权限（read_only），禁止执行编排写操作")
        if is_read or (not d.default_requires_approval and not has_hard):
            return _mk(_Out.ALLOW, _R.ALLOWED)
    if is_read:
        if is_ext and (require_all or f.force_approval):
            d_r = _auto(p.automation_approval_policy, True, True, "无人值守策略超出强制审批边界", "严格无人工审批模式，拒绝需审批工具")
            return d_r or _mk(_Out.REQUIRE_APPROVAL, _R.APPROVAL_REQUIRED)
        return _mk(_Out.ALLOW, _R.ALLOWED)
    if et == _M.READ_ONLY.value:
        return _mk(_Out.DENY, _R.READ_ONLY_PERMISSION, msg="当前运行处于只读权限（read_only），禁止执行写操作")
    base_app = bool(d.default_requires_approval or has_hard)
    needs_app = (is_ext or base_app) if et == _M.CONTROLLED_WRITE.value else (has_hard if et == _M.AUTO_APPROVE.value else base_app)
    eff_auto = str(cmap["approval_policy"]) if cmap.get("approval_policy") is not None else p.automation_approval_policy
    if p.resource_scope.automation_id is not None or cmap.get("approval_policy") is not None:
        m_e, m_d = "无人值守策略超出有效授权范围", "自动化策略为 deny_unapproved，未预先放行的写操作已拒绝"
        if d_auto := _auto(eff_auto, has_hard or et == _M.CONTROLLED_WRITE.value, needs_app, m_e, m_d):
            return d_auto
        needs_app = False if eff_auto == _AutoPol.AUTO_APPROVE.value else needs_app
    return _mk(_Out.REQUIRE_APPROVAL, _R.APPROVAL_REQUIRED) if needs_app else _mk(_Out.ALLOW, _R.ALLOWED)


def tighten_authorization_decisions(base: ToolAuthorizationDecision, live: ToolAuthorizationDecision) -> ToolAuthorizationDecision:
    rank = {_Out.ALLOW: 0, _Out.REQUIRE_APPROVAL: 1, _Out.DENY: 2}
    winner, pc = (live if rank[live.outcome] >= rank[base.outcome] else base), tuple(dict.fromkeys((*base.constraints, *live.constraints)))
    (bt, bi), (lt, li) = _norm_tier(base.effective_tier), _norm_tier(live.effective_tier)
    tier = None if (bi or li) else (lt if bt is None else (bt if lt is None else _te.narrow_access_tier(bt, lt)))
    bc, lc = base.effective_capabilities, live.effective_capabilities
    caps = intersect_capability_layers(bc, lc) if (bc and lc) else (bc or lc)
    conflict, cr, cm = bool(bc and lc and not caps), _R.CAPABILITY_DENIED, "运行期能力交集为空，禁止执行"
    srcs = [dict(s) for s in (caps[0].constraints if len(caps) == 1 else (), base.effective_constraints, live.effective_constraints) if s]
    cc: tuple[tuple[str, Any], ...] = ()
    if not conflict and srcs:
        acc = srcs[0]
        for nxt in srcs[1:]:
            inter, ir, im = intersect_capability_constraints(acc, nxt)
            if inter is None or ir is not None:
                conflict, cr, cm = True, ir or _R.CAPABILITY_DENIED, im or cm
                break
            acc = inter
        if not conflict:
            cc = tuple((k, _freeze(acc[k])) for k in sorted(acc))
            caps = (replace(caps[0], constraints=cc),) if len(caps) == 1 else caps
    kw: dict[str, Any] = {"constraints": pc, "effective_tier": tier, "effective_capabilities": caps, "effective_constraints": cc}

    def _deny(rsn: _te.ToolAuthReason, src: str, msg: str, **ov: Any) -> ToolAuthorizationDecision:
        return replace(winner, **{**kw, **ov}, outcome=_Out.DENY, reason=rsn, source=src, message=msg)

    if winner.outcome != _Out.DENY:
        if bi or li:
            return _deny(_R.INVALID_POLICY, "invalid_policy", "非法权限档位", effective_tier=None)
        if conflict:
            return _deny(cr, "capability", cm, effective_capabilities=(), effective_constraints=())
        for cap in caps:
            if (hard := _check_hard_bounds(cap)) is not None:
                return _deny(hard[0], "capability", hard[1])
        if winner.outcome == _Out.ALLOW and any(c.constraint_map().get("require_human_approval") is True for c in caps):
            return replace(winner, **kw, outcome=_Out.REQUIRE_APPROVAL, reason=_R.APPROVAL_REQUIRED)
    return replace(winner, **kw)


def build_auth_denial_json(decision: ToolAuthorizationDecision, tool_label: str) -> str:
    is_ro = decision.reason == _R.READ_ONLY_PERMISSION
    msg = (
        "当前运行处于只读权限（read_only），禁止执行写操作。请告知用户当前为只读权限，如需执行请管理员调整为人工审批或自动审批。"
        if is_ro
        else (decision.message or f"工具 {tool_label} 未通过授权校验（{decision.reason.value}），禁止执行。")
    )
    ver = {} if is_ro else {"policy_version": decision.policy_version}
    return json.dumps({"blocked": True, "reason": decision.reason.value, "tool": tool_label, **ver, "message": msg}, ensure_ascii=False)
