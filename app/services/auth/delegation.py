# -*- coding: utf-8 -*-
"""纯领域工具权限模型、细粒度 Capability 求交引擎与统一策略组合规则（零数据库与上层业务依赖）。"""

from __future__ import annotations

from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass, replace
import json
from typing import Any, Literal

from app.core.enums.agent import AgentWorkspaceMode, resolve_effective_workspace_mode
from app.core.enums.automation import AutomationApprovalPolicy
from app.core.enums.mcp import McpApprovalConstraint
from app.core.enums.run import RunCallKind
from app.core.enums.tool import (
    ACCESS_TIER_RANK,
    CapabilityOperation,
    CapabilityResource,
    RecoveryPolicy,
    ToolActionDomain,
    ToolApprovalMode,
    ToolAuthOutcome,
    ToolAuthReason,
    ToolEffect,
    ToolKind,
    narrow_access_tier,
)
from app.core.security import ExecutionPrincipal
from app.core.settings import AppSettings

HARD_APPROVAL_CONSTRAINTS: frozenset[str] = frozenset(
    {
        McpApprovalConstraint.UNTRUSTED_TOOL.value,
        McpApprovalConstraint.CALLER.value,
        McpApprovalConstraint.DEPLOYMENT.value,
        ToolAuthReason.UNCONFIRMED_WRITE.value,
    }
)

_AUTOMATION_POLICY_RANK: dict[str, int] = {
    AutomationApprovalPolicy.AUTO_APPROVE.value: 0,
    AutomationApprovalPolicy.WAIT_APPROVAL.value: 1,
    AutomationApprovalPolicy.DENY_UNAPPROVED.value: 2,
}

_WORKSPACE_MODE_RANK: dict[str, int] = {
    AgentWorkspaceMode.READONLY.value: 0,
    AgentWorkspaceMode.ISOLATED.value: 1,
    AgentWorkspaceMode.SHARED.value: 2,
}


def _narrow_workspace_mode(a: str, b: str) -> str:
    sa, sb = str(a), str(b)
    if sa not in _WORKSPACE_MODE_RANK or sb not in _WORKSPACE_MODE_RANK:
        return AgentWorkspaceMode.READONLY.value
    return sa if _WORKSPACE_MODE_RANK[sa] <= _WORKSPACE_MODE_RANK[sb] else sb

_BOOL_ALLOW_KEYS: frozenset[str] = frozenset({"network_enabled", "allow_network", "allow_credentials", "writable"})
_BOOL_RESTRICT_KEYS: frozenset[str] = frozenset({"require_human_approval", "readonly", "per_user_identity"})
_NUMERIC_MIN_KEYS: frozenset[str] = frozenset(
    {
        "max_cpu_cores",
        "max_memory_mb",
        "max_timeout_seconds",
        "timeout_seconds",
        "max_file_bytes",
        "max_single_bytes",
        "max_total_bytes",
        "max_file_count",
        "max_files",
        "max_depth",
        "max_children_per_run",
        "max_children_per_window",
        "max_subagent_budget",
    }
)
_SET_INTERSECT_KEYS: frozenset[str] = frozenset(
    {
        "allowed_tools",
        "allowed_target_agent_ids",
        "allowed_builtin_capabilities",
        "allowed_scopes",
        "allowed_hosts",
    }
)
_EXACT_MATCH_KEYS: frozenset[str] = frozenset({"tenant_id", "connection_id", "scope_id"})


def _freeze_constraint_value(value: Any) -> Any:
    if isinstance(value, (set, frozenset)):
        items = [_freeze_constraint_value(v) for v in value]
        return tuple(sorted(items, key=lambda x: str(x)))
    if isinstance(value, (list, tuple)):
        items = [_freeze_constraint_value(v) for v in value]
        return tuple(items)
    if isinstance(value, Mapping):
        return tuple((str(k), _freeze_constraint_value(value[k])) for k in sorted(value.keys(), key=str))
    return value


def _normalize_path_prefix(path: str) -> str:
    cleaned = "/" + "/".join(part for part in str(path).strip().split("/") if part and part != ".")
    return cleaned if cleaned else "/"


def _path_is_within(child: str, parent: str) -> bool:
    c = _normalize_path_prefix(child)
    p = _normalize_path_prefix(parent)
    return p == "/" or c == p or c.startswith(p + "/")


def _intersect_path_allowlists(a: Sequence[str], b: Sequence[str]) -> tuple[str, ...]:
    norm_a = tuple(dict.fromkeys(_normalize_path_prefix(p) for p in a if str(p).strip()))
    norm_b = tuple(dict.fromkeys(_normalize_path_prefix(p) for p in b if str(p).strip()))
    kept: list[str] = []
    for pa in norm_a:
        if any(_path_is_within(pa, pb) for pb in norm_b):
            kept.append(pa)
    for pb in norm_b:
        if any(_path_is_within(pb, pa) for pa in norm_a) and pb not in kept:
            kept.append(pb)
    return tuple(sorted(set(kept)))


@dataclass(frozen=True, slots=True)
class Capability:
    """不可变细粒度权限能力：`Capability(resource, operation, constraints)`。"""

    resource: CapabilityResource
    operation: CapabilityOperation
    constraints: tuple[tuple[str, Any], ...] = ()

    @classmethod
    def of(
        cls,
        resource: CapabilityResource | str,
        operation: CapabilityOperation | str,
        **constraints: Any,
    ) -> Capability:
        res = resource if isinstance(resource, CapabilityResource) else CapabilityResource(str(resource))
        op = operation if isinstance(operation, CapabilityOperation) else CapabilityOperation(str(operation))
        items: list[tuple[str, Any]] = []
        for key in sorted(constraints.keys()):
            val = constraints[key]
            if val is None:
                continue
            if key == "allowed_paths" and isinstance(val, Sequence) and not isinstance(val, (str, bytes)):
                frozen = tuple(sorted(set(_normalize_path_prefix(str(p)) for p in val if str(p).strip())))
            else:
                frozen = _freeze_constraint_value(val)
            items.append((key, frozen))
        return cls(resource=res, operation=op, constraints=tuple(items))

    def constraint_map(self) -> dict[str, Any]:
        return dict(self.constraints)

    def to_dict(self) -> dict[str, Any]:
        return {
            "resource": self.resource.value,
            "operation": self.operation.value,
            "constraints": {k: (list(v) if isinstance(v, tuple) else v) for k, v in self.constraints},
        }


def workspace_capability(
    operation: CapabilityOperation = CapabilityOperation.READ,
    *,
    workspace_mode: str | None = None,
    allowed_paths: Sequence[str] | None = None,
    scope_id: str | None = None,
) -> Capability:
    return Capability.of(
        CapabilityResource.WORKSPACE,
        operation,
        workspace_mode=workspace_mode,
        allowed_paths=allowed_paths,
        scope_id=scope_id,
    )


def sandbox_capability(
    *,
    network_enabled: bool | None = None,
    max_cpu_cores: float | None = None,
    max_memory_mb: int | None = None,
    max_timeout_seconds: int | None = None,
    workspace_mode: str | None = None,
) -> Capability:
    return Capability.of(
        CapabilityResource.SANDBOX,
        CapabilityOperation.EXECUTE,
        network_enabled=network_enabled,
        max_cpu_cores=max_cpu_cores,
        max_memory_mb=max_memory_mb,
        max_timeout_seconds=max_timeout_seconds,
        workspace_mode=workspace_mode,
    )


def artifact_capability(
    operation: CapabilityOperation = CapabilityOperation.PUBLISH,
    *,
    max_file_bytes: int | None = None,
    max_total_bytes: int | None = None,
    max_file_count: int | None = None,
) -> Capability:
    return Capability.of(
        CapabilityResource.ARTIFACT,
        operation,
        max_file_bytes=max_file_bytes,
        max_total_bytes=max_total_bytes,
        max_file_count=max_file_count,
    )


def mcp_capability(
    *,
    connection_id: str | None = None,
    allowed_tools: Sequence[str] | None = None,
    allow_credentials: bool | None = None,
    per_user_identity: bool | None = None,
) -> Capability:
    return Capability.of(
        CapabilityResource.MCP,
        CapabilityOperation.INVOKE,
        connection_id=connection_id,
        allowed_tools=tuple(sorted(set(str(t) for t in allowed_tools))) if allowed_tools is not None else None,
        allow_credentials=allow_credentials,
        per_user_identity=per_user_identity,
    )


def agent_delegation_capability(
    *,
    max_depth: int | None = None,
    allowed_target_agent_ids: Sequence[int] | None = None,
    allowed_builtin_capabilities: Sequence[str] | None = None,
    max_children_per_run: int | None = None,
    max_children_per_window: int | None = None,
    max_subagent_budget: int | None = None,
) -> Capability:
    return Capability.of(
        CapabilityResource.AGENT,
        CapabilityOperation.DELEGATE,
        max_depth=max_depth,
        allowed_target_agent_ids=(
            tuple(sorted(set(int(a) for a in allowed_target_agent_ids)))
            if allowed_target_agent_ids is not None
            else None
        ),
        allowed_builtin_capabilities=(
            tuple(sorted(set(str(c) for c in allowed_builtin_capabilities)))
            if allowed_builtin_capabilities is not None
            else None
        ),
        max_children_per_run=max_children_per_run,
        max_children_per_window=max_children_per_window,
        max_subagent_budget=max_subagent_budget,
    )


def memory_capability(
    operation: CapabilityOperation = CapabilityOperation.READ,
    *,
    tenant_id: int | None = None,
    allowed_scopes: Sequence[str] | None = None,
) -> Capability:
    return Capability.of(
        CapabilityResource.MEMORY,
        operation,
        tenant_id=tenant_id,
        allowed_scopes=tuple(sorted(set(str(s) for s in allowed_scopes))) if allowed_scopes is not None else None,
    )


def automation_capability(
    operation: CapabilityOperation = CapabilityOperation.CREATE,
    *,
    approval_policy: str | None = None,
    require_human_approval: bool | None = None,
) -> Capability:
    return Capability.of(
        CapabilityResource.AUTOMATION,
        operation,
        approval_policy=approval_policy,
        require_human_approval=require_human_approval,
    )


def intersect_capability_constraints(
    a: Mapping[str, Any],
    b: Mapping[str, Any],
) -> tuple[dict[str, Any] | None, ToolAuthReason | None, str]:
    """对两组能力约束求单调收紧交集；冲突或交集为空时返回 `(None, reason, message)`。"""
    merged: dict[str, Any] = {}
    all_keys = sorted(set(a.keys()) | set(b.keys()))
    for key in all_keys:
        in_a = key in a and a[key] is not None
        in_b = key in b and b[key] is not None
        if not in_a and not in_b:
            continue
        if in_a and not in_b:
            merged[key] = a[key]
            continue
        if in_b and not in_a:
            merged[key] = b[key]
            continue
        va, vb = a[key], b[key]
        if key in _BOOL_ALLOW_KEYS:
            merged[key] = bool(va) and bool(vb)
        elif key in _BOOL_RESTRICT_KEYS:
            merged[key] = bool(va) or bool(vb)
        elif key in _NUMERIC_MIN_KEYS:
            lower = min(va, vb)
            if lower < 0:
                return None, ToolAuthReason.CAPABILITY_DENIED, f"能力约束 {key} 配额不足"
            merged[key] = lower
        elif key == "allowed_paths":
            seq_a = va if isinstance(va, Sequence) and not isinstance(va, (str, bytes)) else (str(va),)
            seq_b = vb if isinstance(vb, Sequence) and not isinstance(vb, (str, bytes)) else (str(vb),)
            overlap = _intersect_path_allowlists(seq_a, seq_b)
            if not overlap:
                return None, ToolAuthReason.CAPABILITY_DENIED, "工作区路径能力交集为空"
            merged[key] = overlap
        elif key in _SET_INTERSECT_KEYS:
            set_a = set(va) if isinstance(va, Sequence) and not isinstance(va, (str, bytes)) else {va}
            set_b = set(vb) if isinstance(vb, Sequence) and not isinstance(vb, (str, bytes)) else {vb}
            overlap = tuple(sorted(set_a & set_b, key=str))
            if not overlap:
                return None, ToolAuthReason.CAPABILITY_DENIED, f"能力白名单 {key} 交集为空"
            merged[key] = overlap
        elif key == "workspace_mode":
            merged[key] = _narrow_workspace_mode(str(va), str(vb))
        elif key == "access_tier":
            merged[key] = narrow_access_tier(str(va), str(vb))
        elif key == "approval_policy":
            sa, sb = str(va), str(vb)
            if sa not in _AUTOMATION_POLICY_RANK or sb not in _AUTOMATION_POLICY_RANK:
                return None, ToolAuthReason.INVALID_POLICY, "自动化审批策略约束无效"
            merged[key] = sa if _AUTOMATION_POLICY_RANK[sa] >= _AUTOMATION_POLICY_RANK[sb] else sb
        elif key in _EXACT_MATCH_KEYS:
            if va != vb:
                reason = ToolAuthReason.TENANT_MISMATCH if key == "tenant_id" else ToolAuthReason.CAPABILITY_DENIED
                return None, reason, f"能力作用域约束 {key} 不匹配"
            merged[key] = va
        else:
            if va != vb:
                return None, ToolAuthReason.CAPABILITY_DENIED, f"能力约束 {key} 冲突"
            merged[key] = va
    return merged, None, ""


def intersect_capabilities(base: Capability, other: Capability) -> Capability | None:
    """对同一 `(resource, operation)` 的两条能力求交集；不兼容或交集为空返回 `None`。"""
    if base.resource != other.resource or base.operation != other.operation:
        return None
    merged, reason, _ = intersect_capability_constraints(base.constraint_map(), other.constraint_map())
    if merged is None or reason is not None:
        return None
    return Capability.of(base.resource, base.operation, **merged)


def intersect_capability_layers(*layers: Sequence[Capability] | None) -> tuple[Capability, ...]:
    """按层级（平台上限 ∩ 租户策略 ∩ 主体授权 ∩ 任务/委托上限）对多组能力列表求交集。"""
    active_layers = [tuple(layer) for layer in layers if layer]
    if not active_layers:
        return ()
    current: list[Capability] = list(active_layers[0])
    for layer in active_layers[1:]:
        by_resource: dict[CapabilityResource, list[Capability]] = {}
        for cap in layer:
            by_resource.setdefault(cap.resource, []).append(cap)
        next_caps: list[Capability] = []
        for cap in current:
            candidates = by_resource.get(cap.resource)
            if not candidates:
                next_caps.append(cap)
                continue
            for other in candidates:
                if other.operation == cap.operation:
                    inter = intersect_capabilities(cap, other)
                    if inter is not None and inter not in next_caps:
                        next_caps.append(inter)
        current = next_caps
    return tuple(current)


def evaluate_required_capability(
    required: Capability,
    *layers: Sequence[Capability] | None,
    delegation_depth: int = 0,
) -> tuple[Capability | None, ToolAuthReason | None, str]:
    """校验工具所需能力在所有策略层交集后是否仍有效，返回 `(effective_capability, denial_reason, message)`。"""
    current = required
    for layer in layers:
        if not layer:
            continue
        same_resource = [cap for cap in layer if cap.resource == current.resource]
        if not same_resource:
            continue
        same_op = [cap for cap in same_resource if cap.operation == current.operation]
        if not same_op:
            return (
                None,
                ToolAuthReason.CAPABILITY_DENIED,
                f"当前权限层未授予 {current.resource.value}:{current.operation.value} 能力",
            )
        matched: Capability | None = None
        last_reason: ToolAuthReason | None = None
        last_message = ""
        for candidate in same_op:
            merged, reason, msg = intersect_capability_constraints(current.constraint_map(), candidate.constraint_map())
            if merged is not None and reason is None:
                matched = Capability.of(current.resource, current.operation, **merged)
                break
            last_reason = reason
            last_message = msg
        if matched is None:
            return (
                None,
                last_reason or ToolAuthReason.CAPABILITY_DENIED,
                last_message or f"能力 {current.resource.value}:{current.operation.value} 约束交集为空",
            )
        current = matched

    cmap = current.constraint_map()
    if current.resource == CapabilityResource.WORKSPACE and current.operation == CapabilityOperation.WRITE:
        if cmap.get("workspace_mode") == AgentWorkspaceMode.READONLY.value or cmap.get("readonly") is True or cmap.get("writable") is False:
            return None, ToolAuthReason.READONLY_WORKSPACE, "当前工作区处于只读模式（readonly），禁止执行写操作"
    if current.resource == CapabilityResource.MCP and cmap.get("allow_credentials") is False:
        return None, ToolAuthReason.CREDENTIALS_UNAVAILABLE, "MCP 能力未授权使用凭据"
    if current.resource == CapabilityResource.AGENT and current.operation == CapabilityOperation.DELEGATE:
        max_depth = cmap.get("max_depth")
        if isinstance(max_depth, int) and delegation_depth >= max_depth:
            return (
                None,
                ToolAuthReason.DELEGATION_DEPTH_EXCEEDED,
                f"当前委派深度（{delegation_depth}）已达到最大允许深度（{max_depth}），禁止继续向下委派",
            )
    return current, None, ""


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
    capability: Capability | None = None


@dataclass(frozen=True, slots=True)
class ToolAuthorizationDecision:
    """统一单点工具授权决策结果（允许 / 拒绝 / 需审批 + 有效能力、约束、凭据引用与策略版本）。"""

    outcome: ToolAuthOutcome
    reason: ToolAuthReason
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
class ToolPolicyFacts:
    """单次运行/装配或派发期批量拉取的主体、层级能力上限与策略事实快照。"""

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
    """交付物发布配额单一真相源（同时约束显式 present_files、自动扫描暂存、终态晋升与超长文本交付物）。"""

    max_single_bytes: int
    max_total_bytes: int | None = None
    max_file_count: int | None = None


def _narrow_artifact_publish_limits_from_capability(
    cap: Capability,
    *,
    max_single: int,
    max_total: int | None,
    max_count: int | None,
) -> tuple[int, int | None, int | None]:
    if cap.resource != CapabilityResource.ARTIFACT or cap.operation != CapabilityOperation.PUBLISH:
        return max_single, max_total, max_count
    cmap = cap.constraint_map()
    for single_key in ("max_file_bytes", "max_single_bytes"):
        raw_file = cmap.get(single_key)
        if isinstance(raw_file, int) and not isinstance(raw_file, bool):
            max_single = min(max_single, max(0, raw_file))
    raw_total = cmap.get("max_total_bytes")
    if isinstance(raw_total, int) and not isinstance(raw_total, bool):
        clamped_total = max(0, raw_total)
        max_total = clamped_total if max_total is None else min(max_total, clamped_total)
    for count_key in ("max_file_count", "max_files"):
        raw_count = cmap.get(count_key)
        if isinstance(raw_count, int) and not isinstance(raw_count, bool):
            clamped_count = max(0, raw_count)
            max_count = clamped_count if max_count is None else min(max_count, clamped_count)
    return max_single, max_total, max_count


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
    """单一真相源单调收窄交付物发布配额（平台默认 ∩ 租户/主体/委托能力层 ∩ 调用能力 ∩ 显式收窄）。"""
    max_single = max(0, int(default_max_single_bytes))
    max_total = max(0, int(default_max_total_bytes)) if default_max_total_bytes is not None and int(default_max_total_bytes) > 0 else None
    max_count = max(0, int(default_max_file_count)) if default_max_file_count is not None and int(default_max_file_count) > 0 else None

    if authorized_capability is not None:
        max_single, max_total, max_count = _narrow_artifact_publish_limits_from_capability(
            authorized_capability,
            max_single=max_single,
            max_total=max_total,
            max_count=max_count,
        )

    if policy_facts is not None:
        for layer in (
            policy_facts.platform_capabilities,
            policy_facts.tenant_capabilities,
            policy_facts.principal_capabilities,
            policy_facts.delegation_capability_constraints,
        ):
            for cap in layer:
                max_single, max_total, max_count = _narrow_artifact_publish_limits_from_capability(
                    cap,
                    max_single=max_single,
                    max_total=max_total,
                    max_count=max_count,
                )
        if policy_facts.artifact_max_file_bytes is not None:
            max_single = min(max_single, max(0, int(policy_facts.artifact_max_file_bytes)))
        if policy_facts.artifact_max_total_bytes is not None:
            clamped = max(0, int(policy_facts.artifact_max_total_bytes))
            max_total = clamped if max_total is None else min(max_total, clamped)

    for override_single in (
        explicit_limits.max_single_bytes if explicit_limits is not None else None,
        max_single_bytes,
    ):
        if override_single is not None:
            max_single = min(max_single, max(0, int(override_single)))
    for override_total in (
        explicit_limits.max_total_bytes if explicit_limits is not None else None,
        max_total_bytes,
    ):
        if override_total is not None:
            clamped_t = max(0, int(override_total))
            max_total = clamped_t if max_total is None else min(max_total, clamped_t)
    for override_count in (
        explicit_limits.max_file_count if explicit_limits is not None else None,
        max_file_count,
    ):
        if override_count is not None:
            clamped_c = max(0, int(override_count))
            max_count = clamped_c if max_count is None else min(max_count, clamped_c)

    return ArtifactPublishLimits(
        max_single_bytes=max_single,
        max_total_bytes=max_total,
        max_file_count=max_count,
    )


@dataclass(frozen=True, slots=True)
class DelegationLimits:
    """经平台配置、租户策略、主体授权与当前调用能力单调收窄后的强类型子代理委派约束。"""

    max_depth: int
    max_children_per_run: int
    max_children_per_window: int
    allowed_builtin_capabilities: frozenset[str] | None = None
    allowed_target_agent_ids: frozenset[int] | None = None
    explicit_zero_budget: bool = False

    @property
    def is_exhausted(self) -> bool:
        return (
            self.explicit_zero_budget
            or self.max_depth <= 0
            or self.max_children_per_run <= 0
            or self.max_children_per_window <= 0
        )


def _narrow_delegation_limits_from_capability(
    cap: Capability,
    *,
    max_depth: int,
    max_children_per_run: int,
    max_children_per_window: int,
    allowed_builtins: frozenset[str] | None,
    allowed_targets: frozenset[int] | None,
    explicit_zero_budget: bool,
) -> tuple[int, int, int, frozenset[str] | None, frozenset[int] | None, bool]:
    if cap.resource != CapabilityResource.AGENT or cap.operation != CapabilityOperation.DELEGATE:
        return (
            max_depth,
            max_children_per_run,
            max_children_per_window,
            allowed_builtins,
            allowed_targets,
            explicit_zero_budget,
        )
    cmap = cap.constraint_map()
    raw_d = cmap.get("max_depth")
    if isinstance(raw_d, int) and not isinstance(raw_d, bool):
        max_depth = min(max_depth, max(0, int(raw_d)))
    raw_per_run = cmap.get("max_children_per_run")
    if isinstance(raw_per_run, int) and not isinstance(raw_per_run, bool):
        per_run_val = max(0, int(raw_per_run))
        max_children_per_run = min(max_children_per_run, per_run_val)
        if per_run_val <= 0:
            explicit_zero_budget = True
    raw_per_win = cmap.get("max_children_per_window")
    if isinstance(raw_per_win, int) and not isinstance(raw_per_win, bool):
        per_win_val = max(0, int(raw_per_win))
        max_children_per_window = min(max_children_per_window, per_win_val)
        max_children_per_run = min(max_children_per_run, max_children_per_window)
        if per_win_val <= 0:
            explicit_zero_budget = True
    raw_budget = cmap.get("max_subagent_budget")
    if isinstance(raw_budget, int) and not isinstance(raw_budget, bool):
        budget_val = max(0, int(raw_budget))
        max_children_per_window = min(max_children_per_window, budget_val)
        max_children_per_run = min(max_children_per_run, max_children_per_window)
        if budget_val <= 0:
            explicit_zero_budget = True
    raw_builtins = cmap.get("allowed_builtin_capabilities")
    if isinstance(raw_builtins, (list, tuple, set, frozenset)):
        bset = frozenset(str(x) for x in raw_builtins if str(x).strip())
        allowed_builtins = bset if allowed_builtins is None else (allowed_builtins & bset)
    raw_targets = cmap.get("allowed_target_agent_ids")
    if isinstance(raw_targets, (list, tuple, set, frozenset)):
        tset = frozenset(int(x) for x in raw_targets if isinstance(x, int) and not isinstance(x, bool))
        allowed_targets = tset if allowed_targets is None else (allowed_targets & tset)
    return (
        max_depth,
        max_children_per_run,
        max_children_per_window,
        allowed_builtins,
        allowed_targets,
        explicit_zero_budget,
    )


def resolve_delegation_limits(
    *,
    max_delegation_depth: int = 2,
    max_subagents_per_turn: int = 24,
    max_subagents_per_session_window: int = 48,
    policy_facts: ToolPolicyFacts | None = None,
    authorized_capability: Capability | None = None,
    explicit_max_depth: int | None = None,
) -> DelegationLimits:
    """单一真相源计算子代理委派强类型限制（分别独立收窄单主 Run 上限与整个人类轮次窗口上限）。"""
    depth = max(1, int(max_delegation_depth))
    per_window = max(1, int(max_subagents_per_session_window))
    per_run = min(max(1, int(max_subagents_per_turn)), per_window)
    allowed_builtins: frozenset[str] | None = None
    allowed_targets: frozenset[int] | None = None
    explicit_zero_budget = False

    if explicit_max_depth is not None:
        depth = min(depth, max(0, int(explicit_max_depth)))

    if policy_facts is not None:
        if isinstance(policy_facts.max_delegation_depth, int) and not isinstance(
            policy_facts.max_delegation_depth, bool
        ):
            depth = min(depth, max(0, int(policy_facts.max_delegation_depth)))
        if policy_facts.delegation_capabilities is not None:
            allowed_builtins = frozenset(policy_facts.delegation_capabilities)
        for layer in (
            policy_facts.platform_capabilities,
            policy_facts.tenant_capabilities,
            policy_facts.principal_capabilities,
            policy_facts.delegation_capability_constraints,
        ):
            for cap in layer:
                depth, per_run, per_window, allowed_builtins, allowed_targets, explicit_zero_budget = (
                    _narrow_delegation_limits_from_capability(
                        cap,
                        max_depth=depth,
                        max_children_per_run=per_run,
                        max_children_per_window=per_window,
                        allowed_builtins=allowed_builtins,
                        allowed_targets=allowed_targets,
                        explicit_zero_budget=explicit_zero_budget,
                    )
                )

    if authorized_capability is not None:
        depth, per_run, per_window, allowed_builtins, allowed_targets, explicit_zero_budget = (
            _narrow_delegation_limits_from_capability(
                authorized_capability,
                max_depth=depth,
                max_children_per_run=per_run,
                max_children_per_window=per_window,
                allowed_builtins=allowed_builtins,
                allowed_targets=allowed_targets,
                explicit_zero_budget=explicit_zero_budget,
            )
        )

    return DelegationLimits(
        max_depth=depth,
        max_children_per_run=per_run,
        max_children_per_window=per_window,
        allowed_builtin_capabilities=allowed_builtins,
        allowed_target_agent_ids=allowed_targets,
        explicit_zero_budget=explicit_zero_budget,
    )


def infer_tool_capability(
    definition: ToolDefinition,
    *,
    principal: ExecutionPrincipal,
    facts: ToolPolicyFacts,
    resource_capability: Capability | None = None,
) -> Capability:
    """基于 ToolDefinition 与资源事实推导工具所需细粒度 Capability。"""
    if definition.capability is not None:
        base = definition.capability
        if base.resource == CapabilityResource.ARTIFACT and base.operation == CapabilityOperation.PUBLISH:
            fact_cap = artifact_capability(
                CapabilityOperation.PUBLISH,
                max_file_bytes=facts.artifact_max_file_bytes,
                max_total_bytes=facts.artifact_max_total_bytes,
            )
            merged_art, art_reason, _ = intersect_capability_constraints(base.constraint_map(), fact_cap.constraint_map())
            if merged_art is not None and art_reason is None:
                base = Capability.of(base.resource, base.operation, **merged_art)
        elif base.resource == CapabilityResource.AGENT and base.operation == CapabilityOperation.DELEGATE:
            fact_del = agent_delegation_capability(max_depth=facts.max_delegation_depth)
            merged_del, del_reason, _ = intersect_capability_constraints(base.constraint_map(), fact_del.constraint_map())
            if merged_del is not None and del_reason is None:
                base = Capability.of(base.resource, base.operation, **merged_del)
    elif definition.name in {"present_files", "publish_artifact"}:
        base = artifact_capability(
            CapabilityOperation.PUBLISH,
            max_file_bytes=facts.artifact_max_file_bytes,
            max_total_bytes=facts.artifact_max_total_bytes,
        )
    elif definition.tool_kind == ToolKind.MCP or definition.action_domain == ToolActionDomain.EXTERNAL_CONNECTOR:
        conn_id = (
            str(definition.search_metadata.connection_id)
            if definition.search_metadata is not None and definition.search_metadata.connection_id is not None
            else None
        )
        remote_name = (
            definition.search_metadata.remote_name
            if definition.search_metadata is not None and definition.search_metadata.remote_name
            else definition.name
        )
        base = mcp_capability(connection_id=conn_id, allowed_tools=(remote_name,), allow_credentials=True)
    elif (
        definition.action_domain == ToolActionDomain.ORCHESTRATION_DISPATCH
        or definition.name in {"delegate_to_agent", "spawn_subagent"}
    ):
        base = agent_delegation_capability(max_depth=facts.max_delegation_depth)
    elif definition.action_domain == ToolActionDomain.CONTROL_PLANE:
        base = Capability.of(CapabilityResource.CONTROL_PLANE, CapabilityOperation.MANAGE)
    elif definition.action_domain == ToolActionDomain.EPHEMERAL_SANDBOX:
        effective_ws_mode = resolve_effective_workspace_mode(
            principal.resource_scope.workspace_mode,
            delegation_workspace_mode=facts.delegation_workspace_mode,
        )
        if definition.name in {"execute_python", "run_command", "execute_bash", "start_command", "check_command", "stop_command"}:
            base = sandbox_capability(
                network_enabled=facts.sandbox_network_enabled,
                max_cpu_cores=facts.sandbox_max_cpu_cores,
                max_memory_mb=facts.sandbox_max_memory_mb,
                workspace_mode=effective_ws_mode,
            )
        else:
            op = CapabilityOperation.WRITE if definition.effect == ToolEffect.WRITE else CapabilityOperation.READ
            scope_id = (
                principal.resource_scope.project_id
                or principal.resource_scope.space_id
                or principal.resource_scope.session_id
            )
            base = workspace_capability(op, workspace_mode=effective_ws_mode, scope_id=scope_id)
    elif "memory" in definition.name:
        op = CapabilityOperation.WRITE if definition.effect == ToolEffect.WRITE else CapabilityOperation.READ
        base = memory_capability(op, tenant_id=principal.tenant_id)
    elif "automation" in definition.name:
        op = CapabilityOperation.CREATE if definition.effect == ToolEffect.WRITE else CapabilityOperation.READ
        base = automation_capability(
            op,
            approval_policy=principal.automation_approval_policy,
        )
    else:
        op = CapabilityOperation.WRITE if definition.effect == ToolEffect.WRITE else CapabilityOperation.READ
        effective_ws_mode = resolve_effective_workspace_mode(
            principal.resource_scope.workspace_mode,
            delegation_workspace_mode=facts.delegation_workspace_mode,
        )
        base = workspace_capability(op, workspace_mode=effective_ws_mode)

    if resource_capability is not None and resource_capability.resource == base.resource and resource_capability.operation == base.operation:
        merged, reason, _ = intersect_capability_constraints(base.constraint_map(), resource_capability.constraint_map())
        if merged is not None and reason is None:
            return Capability.of(base.resource, base.operation, **merged)
    return base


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


def _freeze_audit_context(principal: ExecutionPrincipal) -> tuple[tuple[str, Any], ...]:
    raw = principal.to_audit_context()
    return tuple((k, _freeze_constraint_value(raw[k])) for k in sorted(raw.keys()))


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
    credential_ref: str | None = None,
    resource_capability: Capability | None = None,
) -> ToolAuthorizationDecision:
    """单一真相源策略组合（覆盖内置工具与 MCP 工具）：
    1) 先校验有效执行权、资源有效性、发布态、凭据与工作区只读约束（fail-closed）；
    2) 再求平台上限、租户策略、主体授权、绑定档位、任务作用域、委托链上限的 `access_tier` 与细粒度 `Capability` 交集；
    3) 最后结合审批约束与无人值守自动化边界产出唯一 `ALLOW | DENY | REQUIRE_APPROVAL` 决策。
    """
    ver = policy_version or facts.policy_version or "v1"
    resolved_cred_ref = credential_ref if credential_ref is not None else f"principal:{principal.effective_principal_id}"
    audit_ctx = _freeze_audit_context(principal)

    # --- 1. 有效执行权与资源有效性（无论读/写一律 fail-closed） ---
    if not facts.principal_active:
        return ToolAuthorizationDecision(
            outcome=ToolAuthOutcome.DENY,
            reason=facts.principal_denial_reason or ToolAuthReason.PRINCIPAL_INACTIVE,
            policy_version=ver,
            source="principal",
            message=facts.principal_denial_message or "执行主体或所属作用域授权已失效",
            credential_ref=resolved_cred_ref,
            audit_context=audit_ctx,
        )
    if not resource_valid:
        return ToolAuthorizationDecision(
            outcome=ToolAuthOutcome.DENY,
            reason=resource_denial_reason or ToolAuthReason.RESOURCE_UNBOUND,
            policy_version=ver,
            source="resource",
            message=resource_denial_message or "目标资源不可用或已解绑",
            credential_ref=resolved_cred_ref,
            audit_context=audit_ctx,
        )
    if not resource_published:
        return ToolAuthorizationDecision(
            outcome=ToolAuthOutcome.DENY,
            reason=ToolAuthReason.RESOURCE_UNPUBLISHED,
            policy_version=ver,
            source="resource",
            message=resource_denial_message or "目标资源尚未发布或已下架",
            credential_ref=resolved_cred_ref,
            audit_context=audit_ctx,
        )
    if not credentials_available:
        return ToolAuthorizationDecision(
            outcome=ToolAuthOutcome.DENY,
            reason=resource_denial_reason or ToolAuthReason.CREDENTIALS_UNAVAILABLE,
            policy_version=ver,
            source="credentials",
            message=resource_denial_message or "缺少有效的工具执行凭据或未授权借用凭据",
            credential_ref=resolved_cred_ref,
            audit_context=audit_ctx,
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
            credential_ref=resolved_cred_ref,
            audit_context=audit_ctx,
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
                credential_ref=resolved_cred_ref,
                audit_context=audit_ctx,
            )
        if concrete is not None and (
            effective_tier is None or ACCESS_TIER_RANK[concrete] < ACCESS_TIER_RANK[effective_tier]
        ):
            effective_tier = concrete
            tightest_source = source_name

    # --- 2.5 细粒度 Capability 层级求交（平台上限 ∩ 租户策略 ∩ 主体授权 ∩ 委托链上限 ∩ 资源事实） ---
    required_cap = infer_tool_capability(
        definition,
        principal=principal,
        facts=facts,
        resource_capability=resource_capability,
    )
    resource_layer: tuple[Capability, ...] = (resource_capability,) if resource_capability is not None else ()
    effective_cap, cap_denial_reason, cap_denial_msg = evaluate_required_capability(
        required_cap,
        facts.platform_capabilities,
        facts.tenant_capabilities,
        facts.principal_capabilities,
        facts.delegation_capability_constraints,
        resource_layer,
        delegation_depth=principal.delegation_depth,
    )
    if effective_cap is None or cap_denial_reason is not None:
        return ToolAuthorizationDecision(
            outcome=ToolAuthOutcome.DENY,
            reason=cap_denial_reason or ToolAuthReason.CAPABILITY_DENIED,
            policy_version=ver,
            effective_tier=effective_tier,
            source="capability",
            message=cap_denial_msg or "细粒度能力交集校验未通过，禁止执行",
            credential_ref=resolved_cred_ref,
            audit_context=audit_ctx,
        )
    effective_caps: tuple[Capability, ...] = (effective_cap,)
    effective_cap_constraints = effective_cap.constraints
    cap_constraint_map = effective_cap.constraint_map()

    # 控制面工具（只读编排/计划/提问/休眠）在主体/资源与能力有效时直接放行
    if definition.action_domain == ToolActionDomain.CONTROL_PLANE:
        return ToolAuthorizationDecision(
            outcome=ToolAuthOutcome.ALLOW,
            reason=ToolAuthReason.ALLOWED,
            policy_version=ver,
            effective_tier=effective_tier,
            source=tightest_source,
            effective_capabilities=effective_caps,
            effective_constraints=effective_cap_constraints,
            credential_ref=resolved_cred_ref,
            audit_context=audit_ctx,
        )

    # 沙箱暂存执行/文件写工具仅受工作区只读边界与细粒度沙箱能力约束，不受外部连接器/空间外发档位阻断
    if definition.action_domain == ToolActionDomain.EPHEMERAL_SANDBOX:
        return ToolAuthorizationDecision(
            outcome=ToolAuthOutcome.ALLOW,
            reason=ToolAuthReason.ALLOWED,
            policy_version=ver,
            effective_tier=effective_tier,
            source="workspace",
            effective_capabilities=effective_caps,
            effective_constraints=effective_cap_constraints,
            credential_ref=resolved_cred_ref,
            audit_context=audit_ctx,
        )

    # --- 3. 读写分流、审批约束与无人值守自动化边界 ---
    constraints_list: list[str] = []
    for item in extra_constraints:
        text = str(item).strip()
        if text and text not in constraints_list:
            constraints_list.append(text)
    if require_all and McpApprovalConstraint.CALLER.value not in constraints_list:
        constraints_list.append(McpApprovalConstraint.CALLER.value)
    if cap_constraint_map.get("require_human_approval") is True and McpApprovalConstraint.CALLER.value not in constraints_list:
        constraints_list.append(McpApprovalConstraint.CALLER.value)
    if facts.force_approval and definition.action_domain == ToolActionDomain.EXTERNAL_CONNECTOR:
        if McpApprovalConstraint.DEPLOYMENT.value not in constraints_list:
            constraints_list.append(McpApprovalConstraint.DEPLOYMENT.value)
    constraints = tuple(constraints_list)

    # ORCHESTRATION_DISPATCH：WRITE 工具在 effective_tier == READ_ONLY 时必须拒绝（修复只读越权）；
    # 其余有效档位下若无显式审批/硬约束则直接放行。
    if definition.action_domain == ToolActionDomain.ORCHESTRATION_DISPATCH:
        if definition.effect == ToolEffect.WRITE and effective_tier == ToolApprovalMode.READ_ONLY.value:
            return ToolAuthorizationDecision(
                outcome=ToolAuthOutcome.DENY,
                reason=ToolAuthReason.READ_ONLY_PERMISSION,
                constraints=constraints,
                policy_version=ver,
                effective_tier=effective_tier,
                source=tightest_source,
                message="当前运行处于只读权限（read_only），禁止执行编排写操作",
                effective_capabilities=effective_caps,
                effective_constraints=effective_cap_constraints,
                credential_ref=resolved_cred_ref,
                audit_context=audit_ctx,
            )
        if definition.effect == ToolEffect.READ or (
            not definition.default_requires_approval
            and not any(c in HARD_APPROVAL_CONSTRAINTS for c in constraints)
        ):
            return ToolAuthorizationDecision(
                outcome=ToolAuthOutcome.ALLOW,
                reason=ToolAuthReason.ALLOWED,
                constraints=constraints,
                policy_version=ver,
                effective_tier=effective_tier,
                source=tightest_source,
                effective_capabilities=effective_caps,
                effective_constraints=effective_cap_constraints,
                credential_ref=resolved_cred_ref,
                audit_context=audit_ctx,
            )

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
                    effective_capabilities=effective_caps,
                    effective_constraints=effective_cap_constraints,
                    credential_ref=resolved_cred_ref,
                    audit_context=audit_ctx,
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
                    effective_capabilities=effective_caps,
                    effective_constraints=effective_cap_constraints,
                    credential_ref=resolved_cred_ref,
                    audit_context=audit_ctx,
                )
            return ToolAuthorizationDecision(
                outcome=ToolAuthOutcome.REQUIRE_APPROVAL,
                reason=ToolAuthReason.APPROVAL_REQUIRED,
                constraints=constraints,
                policy_version=ver,
                effective_tier=effective_tier,
                source=tightest_source,
                effective_capabilities=effective_caps,
                effective_constraints=effective_cap_constraints,
                credential_ref=resolved_cred_ref,
                audit_context=audit_ctx,
            )
        return ToolAuthorizationDecision(
            outcome=ToolAuthOutcome.ALLOW,
            reason=ToolAuthReason.ALLOWED,
            constraints=constraints,
            policy_version=ver,
            effective_tier=effective_tier,
            source=tightest_source,
            effective_capabilities=effective_caps,
            effective_constraints=effective_cap_constraints,
            credential_ref=resolved_cred_ref,
            audit_context=audit_ctx,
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
            effective_capabilities=effective_caps,
            effective_constraints=effective_cap_constraints,
            credential_ref=resolved_cred_ref,
            audit_context=audit_ctx,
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
    effective_auto_policy = (
        str(cap_constraint_map["approval_policy"])
        if cap_constraint_map.get("approval_policy") is not None
        else principal.automation_approval_policy
    )
    if principal.resource_scope.automation_id is not None or cap_constraint_map.get("approval_policy") is not None:
        if effective_auto_policy == AutomationApprovalPolicy.AUTO_APPROVE.value:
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
                    effective_capabilities=effective_caps,
                    effective_constraints=effective_cap_constraints,
                    credential_ref=resolved_cred_ref,
                    audit_context=audit_ctx,
                )
            needs_approval = False
        elif effective_auto_policy == AutomationApprovalPolicy.DENY_UNAPPROVED.value and needs_approval:
            return ToolAuthorizationDecision(
                outcome=ToolAuthOutcome.DENY,
                reason=ToolAuthReason.DENY_UNAPPROVED,
                constraints=constraints,
                policy_version=ver,
                effective_tier=effective_tier,
                source="automation",
                message="自动化策略为 deny_unapproved，未预先放行的写操作已拒绝",
                effective_capabilities=effective_caps,
                effective_constraints=effective_cap_constraints,
                credential_ref=resolved_cred_ref,
                audit_context=audit_ctx,
            )

    if needs_approval:
        return ToolAuthorizationDecision(
            outcome=ToolAuthOutcome.REQUIRE_APPROVAL,
            reason=ToolAuthReason.APPROVAL_REQUIRED,
            constraints=constraints,
            policy_version=ver,
            effective_tier=effective_tier,
            source=tightest_source,
            effective_capabilities=effective_caps,
            effective_constraints=effective_cap_constraints,
            credential_ref=resolved_cred_ref,
            audit_context=audit_ctx,
        )
    return ToolAuthorizationDecision(
        outcome=ToolAuthOutcome.ALLOW,
        reason=ToolAuthReason.ALLOWED,
        constraints=constraints,
        policy_version=ver,
        effective_tier=effective_tier,
        source=tightest_source,
        effective_capabilities=effective_caps,
        effective_constraints=effective_cap_constraints,
        credential_ref=resolved_cred_ref,
        audit_context=audit_ctx,
    )


def _tighten_effective_tier(base_tier: str | None, live_tier: str | None) -> tuple[str | None, bool]:
    """独立收紧两个授权决策的有效权限档位；任一侧出现非法档位时 fail-closed。"""
    b_tier, b_invalid = _normalize_optional_tier(base_tier)
    l_tier, l_invalid = _normalize_optional_tier(live_tier)
    if b_invalid or l_invalid:
        return None, True
    if b_tier is None:
        return l_tier, False
    if l_tier is None:
        return b_tier, False
    return narrow_access_tier(b_tier, l_tier), False


def tighten_authorization_decisions(
    base: ToolAuthorizationDecision,
    live: ToolAuthorizationDecision,
) -> ToolAuthorizationDecision:
    """运行期实时策略变更只能单调收紧，绝不允许扩权：
    1) 裁决严重度（DENY > REQUIRE_APPROVAL > ALLOW）与有效能力上限交集相互独立合并；
    2) 即使 base 与 live 同为 ALLOW 或 REQUIRE_APPROVAL，也强制对 effective_capabilities、
       effective_constraints、effective_tier 与审批 constraints 逐项取更严格交集/并集；
    3) 能力交集为空、档位非法或收紧后触发只读/无凭据硬边界时一律 fail-closed 为 DENY。
    """
    rank = {
        ToolAuthOutcome.ALLOW: 0,
        ToolAuthOutcome.REQUIRE_APPROVAL: 1,
        ToolAuthOutcome.DENY: 2,
    }
    winner = live if rank[live.outcome] >= rank[base.outcome] else base
    merged_policy_constraints = tuple(dict.fromkeys((*base.constraints, *live.constraints)))
    merged_tier, invalid_tier = _tighten_effective_tier(base.effective_tier, live.effective_tier)

    capability_conflict = False
    capability_conflict_reason: ToolAuthReason = ToolAuthReason.CAPABILITY_DENIED
    capability_conflict_message = "运行期能力交集为空，禁止执行"

    if base.effective_capabilities and live.effective_capabilities:
        merged_caps = intersect_capability_layers(base.effective_capabilities, live.effective_capabilities)
        if not merged_caps:
            capability_conflict = True
    else:
        merged_caps = base.effective_capabilities or live.effective_capabilities

    constraint_sources: list[dict[str, Any]] = []
    if len(merged_caps) == 1 and merged_caps[0].constraints:
        constraint_sources.append(dict(merged_caps[0].constraints))
    if base.effective_constraints:
        constraint_sources.append(dict(base.effective_constraints))
    if live.effective_constraints:
        constraint_sources.append(dict(live.effective_constraints))

    merged_cap_constraints: tuple[tuple[str, Any], ...] = ()
    if not capability_conflict and constraint_sources:
        acc_map: dict[str, Any] = constraint_sources[0]
        for next_map in constraint_sources[1:]:
            inter_map, inter_reason, inter_msg = intersect_capability_constraints(acc_map, next_map)
            if inter_map is None or inter_reason is not None:
                capability_conflict = True
                capability_conflict_reason = inter_reason or ToolAuthReason.CAPABILITY_DENIED
                capability_conflict_message = inter_msg or capability_conflict_message
                acc_map = {}
                break
            acc_map = inter_map
        if not capability_conflict:
            merged_cap_constraints = tuple((k, _freeze_constraint_value(acc_map[k])) for k in sorted(acc_map.keys()))
            if len(merged_caps) == 1:
                merged_caps = (replace(merged_caps[0], constraints=merged_cap_constraints),)

    if winner.outcome != ToolAuthOutcome.DENY:
        if invalid_tier:
            return replace(
                winner,
                outcome=ToolAuthOutcome.DENY,
                reason=ToolAuthReason.INVALID_POLICY,
                constraints=merged_policy_constraints,
                effective_tier=None,
                source="invalid_policy",
                message="检测到非法权限档位配置，已按 fail-closed 拒绝执行",
                effective_capabilities=merged_caps,
                effective_constraints=merged_cap_constraints,
            )
        if capability_conflict:
            return replace(
                winner,
                outcome=ToolAuthOutcome.DENY,
                reason=capability_conflict_reason,
                constraints=merged_policy_constraints,
                effective_tier=merged_tier,
                source="capability",
                message=capability_conflict_message,
                effective_capabilities=(),
                effective_constraints=(),
            )
        escalate_approval = False
        for cap in merged_caps:
            cmap = cap.constraint_map()
            if cap.resource == CapabilityResource.WORKSPACE and cap.operation == CapabilityOperation.WRITE:
                if (
                    cmap.get("workspace_mode") == AgentWorkspaceMode.READONLY.value
                    or cmap.get("readonly") is True
                    or cmap.get("writable") is False
                ):
                    return replace(
                        winner,
                        outcome=ToolAuthOutcome.DENY,
                        reason=ToolAuthReason.READONLY_WORKSPACE,
                        constraints=merged_policy_constraints,
                        effective_tier=merged_tier,
                        source="capability",
                        message="当前工作区处于只读模式（readonly），禁止执行写操作",
                        effective_capabilities=merged_caps,
                        effective_constraints=merged_cap_constraints,
                    )
            if cap.resource == CapabilityResource.MCP and cmap.get("allow_credentials") is False:
                return replace(
                    winner,
                    outcome=ToolAuthOutcome.DENY,
                    reason=ToolAuthReason.CREDENTIALS_UNAVAILABLE,
                    constraints=merged_policy_constraints,
                    effective_tier=merged_tier,
                    source="capability",
                    message="MCP 能力未授权使用凭据",
                    effective_capabilities=merged_caps,
                    effective_constraints=merged_cap_constraints,
                )
            if cmap.get("require_human_approval") is True:
                escalate_approval = True
        if escalate_approval and winner.outcome == ToolAuthOutcome.ALLOW:
            return replace(
                winner,
                outcome=ToolAuthOutcome.REQUIRE_APPROVAL,
                reason=ToolAuthReason.APPROVAL_REQUIRED,
                constraints=merged_policy_constraints,
                effective_tier=merged_tier,
                effective_capabilities=merged_caps,
                effective_constraints=merged_cap_constraints,
            )

    return replace(
        winner,
        constraints=merged_policy_constraints,
        effective_tier=merged_tier,
        effective_capabilities=merged_caps,
        effective_constraints=merged_cap_constraints,
    )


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
