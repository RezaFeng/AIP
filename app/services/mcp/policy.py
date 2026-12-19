from collections.abc import Mapping, Sequence
from contextlib import suppress
from dataclasses import dataclass
import hashlib
import json
from typing import Any

from sqlalchemy import func, select
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.custom_exception import CustomException
from app.core.enums.common import Visibility
from app.core.enums.governance import GranteeType, ResourceType
from app.core.enums.mcp import McpApprovalConstraint, McpSelectionMode, McpTransport, McpUserBindingMode
from app.core.enums.tool import (
    RecoveryPolicy,
    ToolActionDomain,
    ToolApprovalMode,
    ToolAuthOutcome,
    ToolAuthReason,
    ToolBlockReason,
    ToolCallability,
    ToolEffect,
    ToolKind,
    narrow_access_tier,
)
from app.core.security import ExecutionPrincipal, PrincipalResourceScope
from app.core.settings import McpSettings
from app.core.tenant import system_cross_tenant_scope
from app.models.base import shanghai_now
from app.models.mcp import AgentMcpConnection, McpConnection, McpConnectionTool, McpUserCredential, RunMcpTool
from app.models.run import AgentRun
from app.services.auth.grants import GrantPrincipalContext, evaluate_mcp_grant_access, list_resource_grants
from app.services.auth.hooks import (
    AssetPublicationMeta,
    register_asset_publication_adapter,
    register_grant_revoked_listener,
    register_grant_target_validator,
)
from app.core.execution import (
    TERMINAL_STATES,
    RunConflictError,
    RunNotFoundError,
    get_system_run_cancel_port,
)
from app.services.auth.delegation import (
    ToolDefinition,
    ToolPolicyFacts,
    compose_tool_authorization,
)


@dataclass(frozen=True, slots=True)
class StoredMcpPolicy:
    access_tier: str
    binding_mode: str
    scope_access_tier: str | None
    source: str
    grant_access_tier: str | None = None
    outcome: ToolAuthOutcome = ToolAuthOutcome.ALLOW
    reason: ToolAuthReason = ToolAuthReason.ALLOWED
    constraints: tuple[str, ...] = ()
    policy_version: str = "v1"

    @property
    def is_denied(self) -> bool:
        return self.outcome == ToolAuthOutcome.DENY

    @property
    def requires_approval(self) -> bool:
        return self.outcome == ToolAuthOutcome.REQUIRE_APPROVAL


def parse_stored_mcp_policy(raw: Mapping[str, Any] | None) -> StoredMcpPolicy:
    """单一真相源解析持久化在 RunMcpTool.approval_policy 中的策略快照。"""
    data = raw if isinstance(raw, Mapping) else {}
    access_tier = str(data.get("access_tier") or ToolApprovalMode.CONTROLLED_WRITE.value)
    binding_mode = str(data.get("binding_mode") or ToolApprovalMode.INHERIT.value)
    raw_scope = data.get("scope_access_tier")
    scope_access_tier = str(raw_scope) if raw_scope is not None else None
    raw_grant = data.get("grant_access_tier")
    grant_access_tier = str(raw_grant) if raw_grant is not None else None
    source = str(data.get("source") or "connection")
    legacy_write_blocked = bool(data.get("write_blocked"))
    raw_outcome = data.get("outcome")
    if isinstance(raw_outcome, str) and raw_outcome in set(ToolAuthOutcome):
        outcome = ToolAuthOutcome(raw_outcome)
    elif source == "invalid_policy" or legacy_write_blocked:
        outcome = ToolAuthOutcome.DENY
    elif bool(data.get("requires_approval")):
        outcome = ToolAuthOutcome.REQUIRE_APPROVAL
    else:
        outcome = ToolAuthOutcome.ALLOW
    raw_reason = data.get("reason")
    if isinstance(raw_reason, str) and raw_reason in set(ToolAuthReason):
        reason = ToolAuthReason(raw_reason)
    elif source == "invalid_policy":
        reason = ToolAuthReason.INVALID_POLICY
    elif legacy_write_blocked or outcome == ToolAuthOutcome.DENY:
        reason = ToolAuthReason.READ_ONLY_PERMISSION
    elif outcome == ToolAuthOutcome.REQUIRE_APPROVAL:
        reason = ToolAuthReason.APPROVAL_REQUIRED
    else:
        reason = ToolAuthReason.ALLOWED
    raw_constraints = data.get("constraints")
    constraints = tuple(str(c) for c in raw_constraints) if isinstance(raw_constraints, Sequence) and not isinstance(raw_constraints, str) else ()
    policy_version = str(data.get("policy_version") or f"v{data.get('connection_policy_version') or 1}")
    return StoredMcpPolicy(
        access_tier=access_tier,
        binding_mode=binding_mode,
        scope_access_tier=scope_access_tier,
        source=source,
        grant_access_tier=grant_access_tier,
        outcome=outcome,
        reason=reason,
        constraints=constraints,
        policy_version=policy_version,
    )


@dataclass(frozen=True, slots=True)
class ConnectionInvalidity:
    reason: ToolBlockReason
    message: str
    action: str


def inspect_connection_validity(
    connection: McpConnection | None,
    *,
    owner_id: int | None = None,
) -> ConnectionInvalidity | None:
    if connection is None or connection.is_deleted != 0 or connection.status != 1 or (owner_id is not None and connection.owner_id != owner_id):
        return ConnectionInvalidity(ToolBlockReason.CONNECTION_UNAVAILABLE, "MCP 连接不可用", "请检查 MCP 连接状态")
    if not connection.enabled:
        return ConnectionInvalidity(ToolBlockReason.CONNECTION_DISABLED, "MCP 连接已停用", "请所有者启用连接")
    if (connection.config or {}).get("transport") != McpTransport.STREAMABLE_HTTP:
        return ConnectionInvalidity(
            ToolBlockReason.CONNECTION_UNAVAILABLE,
            "MCP 传输方式已下线，仅支持 Streamable HTTP",
            "请改为 Streamable HTTP 连接",
        )
    return None


def is_public_connection(connection: McpConnection) -> bool:
    return (getattr(connection, "visibility", None) or Visibility.PRIVATE.value) == Visibility.PUBLIC.value


def connection_user_binding_mode(connection: McpConnection) -> str:
    return str((connection.config or {}).get("user_binding_mode") or McpUserBindingMode.NONE.value)


def connection_propagates_user_identity(connection: McpConnection) -> bool:
    return bool((connection.config or {}).get("propagate_user_identity", False))


def is_per_user_identity_connection(connection: McpConnection) -> bool:
    return connection_propagates_user_identity(connection) or connection_user_binding_mode(connection) != McpUserBindingMode.NONE.value


def is_personal_mcp_connection(connection: McpConnection) -> bool:
    return (not bool(connection.share_credentials)) or is_per_user_identity_connection(connection)


def resolve_mcp_actors(
    *,
    owner_id: int,
    credential_actor_id: int | None = None,
    triggered_by_user_id: int | None = None,
) -> tuple[int, int]:
    """解析运行态 MCP 的 (委托凭据主体, 触发调用主体) 二元组。"""
    return (int(credential_actor_id or owner_id), int(triggered_by_user_id or owner_id))


def effective_mcp_actor_for_connection(run: AgentRun, connection: McpConnection) -> int:
    """按连接身份模式解析生效主体：per-user 连接严格透传触发人，静态连接沿用委托凭据主体。"""
    delegator_id, caller_id = resolve_mcp_actors(
        owner_id=run.owner_id,
        credential_actor_id=run.credential_actor_id,
        triggered_by_user_id=run.triggered_by_user_id,
    )
    return caller_id if is_per_user_identity_connection(connection) else delegator_id


def can_access_connection(connection: McpConnection, share: Any | None, actor_id: int) -> bool:
    return connection.owner_id == actor_id or is_public_connection(connection) or (share is not None and bool(getattr(share, "is_shared", True)))


async def user_credential_record(db: AsyncSession, connection_id: int, actor_id: int) -> McpUserCredential | None:
    return await db.scalar(
        select(McpUserCredential).where(
            McpUserCredential.connection_id == connection_id,
            McpUserCredential.user_id == actor_id,
            McpUserCredential.is_deleted == 0,
            McpUserCredential.status == 1,
        )
    )


def share_allows_tool(share: Any | None, remote_name: str) -> bool:
    if share is None:
        return False
    if share.selection_mode == McpSelectionMode.ALL:
        return True
    return remote_name in (share.allowed_tool_names or ())


def binding_allows_tool(binding: AgentMcpConnection, remote_name: str) -> bool:
    if binding.selection_mode == McpSelectionMode.ALL:
        return True
    return remote_name in (binding.allowed_tool_names or ())


def can_borrow_connection_credentials(connection: McpConnection, share: Any | None, actor_id: int) -> bool:
    if is_per_user_identity_connection(connection):
        return True
    if connection.owner_id == actor_id or not connection.encrypted_credentials:
        return True
    if is_public_connection(connection) and connection.share_credentials:
        return True
    if share is not None and getattr(share, "is_shared", True) and getattr(share, "allow_credentials", False):
        return True
    return bool(connection.share_credentials)


def filter_authorized_connection_tools(
    catalog_tools: list[McpConnectionTool],
    *,
    is_owner: bool,
    share: Any | None,
    binding: AgentMcpConnection | None = None,
    is_public: bool = False,
) -> list[McpConnectionTool]:
    result: list[McpConnectionTool] = []
    for item in catalog_tools:
        if not item.enabled or item.is_deleted != 0:
            continue
        if not is_owner and not is_public and not share_allows_tool(share, item.remote_name):
            continue
        if binding is not None and not binding_allows_tool(binding, item.remote_name):
            continue
        result.append(item)
    return result


def is_mcp_connection_published(connection: McpConnection | None) -> bool:
    """判定 MCP 连接是否已对外发布且具备有效配置快照。"""
    return (
        connection is not None
        and connection.published_version is not None
        and isinstance(connection.published_snapshot, Mapping)
    )


def project_mcp_connection_for_consumer(
    connection: McpConnection,
    *,
    is_owner: bool,
) -> McpConnection:
    """草稿/发布分离投影（SSOT）：所有者返回主列草稿，非所有者返回基于 published_snapshot 与 published_encrypted_credentials 的离线投影。"""
    if is_owner:
        return connection
    if not is_mcp_connection_published(connection):
        raise CustomException(status_code=404, custom_code=10002, detail="MCP 连接不存在或尚未发布")
    snap = connection.published_snapshot or {}
    snap_config = snap.get("config")
    projected_config = dict(snap_config) if isinstance(snap_config, Mapping) else {}
    assert connection.published_version is not None
    return McpConnection(
        id=connection.id,
        tenant_id=connection.tenant_id,
        owner_id=connection.owner_id,
        name=str(snap.get("name") or connection.name),
        version=int(connection.published_version),
        config=projected_config,
        encrypted_credentials=connection.published_encrypted_credentials,
        enabled=bool(connection.enabled) and bool(snap.get("enabled", True)),
        share_credentials=bool(snap.get("share_credentials", False)),
        approval_mode=str(snap.get("approval_mode") or connection.approval_mode),
        published_version=connection.published_version,
        published_snapshot=connection.published_snapshot,
        published_encrypted_credentials=connection.published_encrypted_credentials,
        status=connection.status,
        is_deleted=connection.is_deleted,
        create_time=connection.create_time,
        update_time=connection.update_time,
    )


async def filter_layered_mcp_grants(
    db: AsyncSession,
    ctx: GrantPrincipalContext,
    connection: McpConnection,
    effective_grants: Sequence[Any],
) -> list[Any]:
    """按平台/租户两层授权规则收敛非所有者对 MCP 连接生效的授权列表。"""
    if not effective_grants:
        return []
    if connection.tenant_id is not None:
        return [g for g in effective_grants if getattr(g, "tenant_id", None) == ctx.tenant_id]

    platform_eff = [g for g in effective_grants if getattr(g, "tenant_id", -1) is None]
    if not platform_eff:
        return []

    now = shanghai_now(naive=True)
    all_grants = await list_resource_grants(db, resource_type=ResourceType.MCP_CONNECTION, resource_id=connection.id)
    has_tenant_layer_config = any(
        g.tenant_id == ctx.tenant_id and (g.expires_at is None or g.expires_at > now)
        for g in all_grants
    )
    if not has_tenant_layer_config:
        return platform_eff

    tenant_eff = [g for g in effective_grants if getattr(g, "tenant_id", None) == ctx.tenant_id]
    if not tenant_eff:
        return []
    return [*platform_eff, *tenant_eff]


def evaluate_connection_tool_grants(
    connection: McpConnection,
    *,
    tool_name: str,
    actor_id: int,
    grants: Sequence[Any],
    has_user_secret: bool = False,
) -> dict[str, Any]:
    """基于统一 ResourceGrant 集合评估调用者对某 MCP 工具的访问、凭据借用与强制审批策略（支持平台/租户两层交集收敛）。"""
    if connection.owner_id == actor_id:
        return {
            "allowed": True,
            "allow_credentials": True,
            "grant_access_tier": ToolApprovalMode.INHERIT.value,
        }
    is_per_user = is_per_user_identity_connection(connection)
    if connection.tenant_id is None:
        platform_grants = [g for g in grants if getattr(g, "tenant_id", -1) is None]
        tenant_grants = [g for g in grants if getattr(g, "tenant_id", -1) is not None]
        if platform_grants and tenant_grants:
            p_dec = evaluate_mcp_grant_access(
                platform_grants,
                tool_name=tool_name,
                connection_share_credentials=bool(connection.share_credentials),
                has_user_secret=has_user_secret or is_per_user,
                connection_has_credentials=bool(connection.encrypted_credentials),
            )
            t_dec = evaluate_mcp_grant_access(
                tenant_grants,
                tool_name=tool_name,
                connection_share_credentials=bool(connection.share_credentials),
                has_user_secret=has_user_secret or is_per_user,
                connection_has_credentials=bool(connection.encrypted_credentials),
            )
            allowed = bool(p_dec.get("allowed") and t_dec.get("allowed"))
            allow_creds = bool(p_dec.get("allow_credentials") and t_dec.get("allow_credentials"))
            if is_per_user and allowed:
                allow_creds = True
            return {
                "allowed": allowed,
                "allow_credentials": allow_creds,
                "grant_access_tier": narrow_access_tier(
                    str(p_dec.get("grant_access_tier") or ToolApprovalMode.INHERIT.value),
                    str(t_dec.get("grant_access_tier") or ToolApprovalMode.INHERIT.value),
                ),
            }
    decision = evaluate_mcp_grant_access(
        grants,
        tool_name=tool_name,
        connection_share_credentials=bool(connection.share_credentials),
        has_user_secret=has_user_secret or is_per_user,
        connection_has_credentials=bool(connection.encrypted_credentials),
    )
    if is_per_user and decision.get("allowed"):
        decision = {**decision, "allow_credentials": True}
    return decision


def filter_authorized_connection_tools_by_grants(
    catalog_tools: list[McpConnectionTool],
    *,
    connection: McpConnection,
    actor_id: int,
    grants: Sequence[Any],
    has_user_secret: bool = False,
    binding: AgentMcpConnection | None = None,
) -> list[tuple[McpConnectionTool, dict[str, Any]]]:
    """按统一 ResourceGrant 集合与 Agent 绑定白名单过滤可调用工具，并返回每项的授权评估结果。"""
    result: list[tuple[McpConnectionTool, dict[str, Any]]] = []
    for item in catalog_tools:
        if not item.enabled or item.is_deleted != 0:
            continue
        if binding is not None and not binding_allows_tool(binding, item.remote_name):
            continue
        decision = evaluate_connection_tool_grants(
            connection,
            tool_name=item.remote_name,
            actor_id=actor_id,
            grants=grants,
            has_user_secret=has_user_secret,
        )
        if not decision.get("allowed"):
            continue
        result.append((item, decision))
    return result


def mcp_approval_policy(
    connection: McpConnection,
    *,
    effect: str,
    actor_id: int,
    binding_approval_mode: str = ToolApprovalMode.INHERIT,
    grant_access_tier: str | None = None,
    scope_access_tier: str | None = None,
    require_all: bool = False,
    settings: McpSettings | None = None,
    principal: ExecutionPrincipal | None = None,
    facts: ToolPolicyFacts | None = None,
) -> dict:
    """将 MCP 连接策略与主体事实统一委托给 compose_tool_authorization 产出唯一决策快照（消除双轨授权与 write_blocked 布尔传递）。"""
    active = settings or McpSettings()
    conn_mode = str(connection.approval_mode or "")
    raw_grant = str(grant_access_tier) if grant_access_tier is not None else None
    raw_binding = str(binding_approval_mode or ToolApprovalMode.INHERIT.value)
    raw_scope = str(scope_access_tier) if scope_access_tier is not None else None
    resolved_effect = ToolEffect.READ if effect == ToolEffect.READ else ToolEffect.WRITE

    extra_constraints: list[str] = []
    if actor_id != connection.owner_id and resolved_effect == ToolEffect.WRITE and not is_per_user_identity_connection(connection):
        extra_constraints.append(McpApprovalConstraint.UNTRUSTED_TOOL.value)

    if facts is not None:
        effective_principal = principal or facts.principal
        effective_facts = ToolPolicyFacts(
            principal=effective_principal,
            principal_active=facts.principal_active,
            principal_denial_reason=facts.principal_denial_reason,
            principal_denial_message=facts.principal_denial_message,
            tenant_ceiling=facts.tenant_ceiling,
            scope_access_tier=raw_scope if raw_scope is not None else facts.scope_access_tier,
            delegation_ceiling_tier=facts.delegation_ceiling_tier,
            delegation_workspace_mode=facts.delegation_workspace_mode,
            delegation_capabilities=facts.delegation_capabilities,
            force_approval=bool(facts.force_approval or active.force_approval),
            policy_version=f"mcp:{connection.id}:v{connection.version}",
            platform_capabilities=facts.platform_capabilities,
            tenant_capabilities=facts.tenant_capabilities,
            principal_capabilities=facts.principal_capabilities,
            delegation_capability_constraints=facts.delegation_capability_constraints,
            max_delegation_depth=facts.max_delegation_depth,
        )
    else:
        effective_principal = principal or ExecutionPrincipal(
            tenant_id=int(getattr(connection, "tenant_id", None) or 1),
            initiator_user_id=actor_id,
            effective_principal_id=actor_id,
            run_owner_id=actor_id,
            delegated_agent_id=None,
            delegation_chain=(),
            trigger_source="user",
            resource_scope=PrincipalResourceScope(scope_kind="personal"),
            require_mcp_approval=bool(require_all),
        )
        effective_facts = ToolPolicyFacts(
            principal=effective_principal,
            scope_access_tier=raw_scope,
            force_approval=bool(active.force_approval),
            policy_version=f"mcp:{connection.id}:v{connection.version}",
        )

    defn = ToolDefinition(
        name=f"mcp_{connection.id}_tool",
        effect=resolved_effect,
        recovery=RecoveryPolicy.SAFE if resolved_effect == ToolEffect.READ else RecoveryPolicy.MANUAL,
        tool_kind=ToolKind.MCP,
        action_domain=ToolActionDomain.EXTERNAL_CONNECTOR,
    )
    # 连接器 approval_mode 必须为合法具体档位（禁止 inherit 或非法字符串）
    resource_ceiling_invalid = not conn_mode or conn_mode == ToolApprovalMode.INHERIT.value
    decision = compose_tool_authorization(
        defn,
        principal=effective_principal,
        facts=effective_facts,
        resource_ceiling_tier="__invalid__" if resource_ceiling_invalid else conn_mode,
        grant_access_tier=raw_grant,
        binding_access_tier=raw_binding,
        extra_constraints=extra_constraints,
        require_all=require_all,
        policy_version=f"mcp:{connection.id}:v{connection.version}",
    )
    return {
        "schema_version": 5,
        "outcome": decision.outcome.value,
        "reason": decision.reason.value,
        "policy_version": decision.policy_version,
        "access_tier": decision.effective_tier or ToolApprovalMode.READ_ONLY.value,
        "grant_access_tier": raw_grant,
        "binding_mode": raw_binding,
        "scope_access_tier": raw_scope,
        "source": decision.source,
        "connection_policy_version": connection.version,
        "requires_approval": decision.requires_approval,
        "constraints": list(decision.constraints),
    }


def mcp_tool_callability(
    connection: McpConnection,
    tool: McpConnectionTool,
    actor_id: int,
    *,
    share: Any | None = None,
    grant_decision: dict[str, Any] | None = None,
    binding_approval_mode: str = ToolApprovalMode.INHERIT,
    scope_access_tier: str | None = None,
    require_all: bool = False,
    settings: McpSettings | None = None,
) -> dict:
    invalidity = inspect_connection_validity(connection)
    if invalidity is not None:
        return {
            "status": ToolCallability.BLOCKED,
            "reason": invalidity.reason,
            "message": invalidity.message,
            "action": invalidity.action,
            "policy": None,
        }
    if tool.is_deleted != 0 or not tool.enabled:
        return {
            "status": ToolCallability.BLOCKED,
            "reason": ToolBlockReason.DISABLED,
            "message": "工具已下线或停用",
            "action": "请重新同步连接工具",
            "policy": None,
        }
    if grant_decision is not None:
        can_borrow = bool(grant_decision.get("allow_credentials", False))
        grant_tier = grant_decision.get("grant_access_tier")
    else:
        can_borrow = can_borrow_connection_credentials(connection, share, actor_id)
        grant_tier = None
    if not can_borrow:
        return {
            "status": ToolCallability.BLOCKED,
            "reason": ToolBlockReason.CREDENTIALS_NOT_SHARED,
            "message": "未授权借用连接凭据",
            "action": "请所有者在连接共享中授予凭据借用权限",
            "policy": None,
        }
    policy = mcp_approval_policy(
        connection,
        effect=tool.effect,
        actor_id=actor_id,
        binding_approval_mode=binding_approval_mode,
        grant_access_tier=grant_tier,
        scope_access_tier=scope_access_tier,
        require_all=require_all,
        settings=settings,
    )
    if policy.get("outcome") == ToolAuthOutcome.DENY.value:
        is_invalid = policy.get("reason") == ToolAuthReason.INVALID_POLICY.value
        return {
            "status": ToolCallability.BLOCKED,
            "reason": ToolBlockReason.ACCESS_DENIED,
            "message": "权限策略配置无效，已按 fail-closed 拒绝调用" if is_invalid else "当前权限档位为只读，禁止执行写操作",
            "action": "请检查并修复连接器、智能体或协作空间权限档位",
            "policy": policy,
        }
    return {
        "status": ToolCallability.APPROVAL_REQUIRED if policy["requires_approval"] else ToolCallability.DIRECT,
        "reason": None,
        "message": "审批后可调用" if policy["requires_approval"] else "可直接调用",
        "action": "在对话中确认本次操作" if policy["requires_approval"] else None,
        "policy": policy,
    }


async def cancel_affected_mcp_runs(
    db: AsyncSession,
    connection: McpConnection,
    *,
    user_id: int | None = None,
    others_only: bool = False,
    remote_names: Sequence[str] | None = None,
    only_newly_requiring_approval: bool = False,
    effect_overrides: dict[str, str] | None = None,
    settings: McpSettings | None = None,
) -> None:
    if remote_names is not None and not remote_names:
        return
    query = (
        select(AgentRun, RunMcpTool)
        .join(RunMcpTool, RunMcpTool.run_id == AgentRun.id)
        .where(
            RunMcpTool.connection_id == connection.id,
            AgentRun.state.not_in(TERMINAL_STATES),
        )
    )
    effective_actor_expr = (
        func.coalesce(AgentRun.triggered_by_user_id, AgentRun.owner_id)
        if is_per_user_identity_connection(connection)
        else func.coalesce(AgentRun.credential_actor_id, AgentRun.owner_id)
    )
    if user_id is not None:
        query = query.where(effective_actor_expr == user_id)
    elif others_only:
        query = query.where(effective_actor_expr != connection.owner_id)
    if remote_names is not None:
        query = query.where(RunMcpTool.remote_name.in_(list(remote_names)))
    rows = (await db.execute(query)).all()
    cancelled: set[str] = set()
    for run, fixed in rows:
        if run.id in cancelled:
            continue
        effective_actor_id = effective_mcp_actor_for_connection(run, connection)
        if only_newly_requiring_approval:
            stored = parse_stored_mcp_policy(fixed.approval_policy)
            effective_effect = (effect_overrides or {}).get(fixed.remote_name, fixed.effect)
            policy = mcp_approval_policy(
                connection,
                effect=effective_effect,
                actor_id=effective_actor_id,
                binding_approval_mode=stored.binding_mode,
                grant_access_tier=stored.grant_access_tier,
                scope_access_tier=stored.scope_access_tier,
                require_all=run.require_mcp_approval,
                settings=settings,
            )
            newly_denied = (not stored.is_denied) and policy.get("outcome") == ToolAuthOutcome.DENY.value
            newly_approval = (not fixed.requires_approval) and bool(policy["requires_approval"])
            if not (newly_denied or newly_approval):
                continue
        with suppress(RunNotFoundError, RunConflictError):
            await get_system_run_cancel_port().request_cancel_by_system(db, run.id)
        cancelled.add(run.id)


def _canonical_mcp_snapshot_sha256(snapshot: dict[str, Any]) -> str:
    encoded = json.dumps(snapshot, ensure_ascii=False, sort_keys=True, separators=(",", ":")).encode("utf-8")
    return hashlib.sha256(encoded).hexdigest()


def _build_mcp_publish_snapshot(conn: McpConnection) -> dict[str, Any]:
    return {
        "name": conn.name,
        "config": dict(conn.config or {}),
        "enabled": bool(conn.enabled),
        "share_credentials": bool(conn.share_credentials),
        "approval_mode": conn.approval_mode,
    }


async def _validate_mcp_grant_target(
    db: AsyncSession,
    tenant_id: int | None,
    resource_id: str,
    policy_payload: dict[str, Any] | None = None,
) -> bool:
    if not str(resource_id).isdecimal():
        return False
    conn_id = int(resource_id)
    conn = await db.scalar(
        select(McpConnection).where(
            McpConnection.id == conn_id,
            McpConnection.is_deleted == 0,
            McpConnection.status == 1,
        )
    )
    if conn is None:
        return False
    if tenant_id is None:
        if conn.tenant_id is not None:
            return False
    elif conn.tenant_id not in (tenant_id, None):
        return False
    if isinstance(policy_payload, dict):
        allowed_names = policy_payload.get("allowed_tool_names")
        if isinstance(allowed_names, list) and allowed_names:
            catalog_names = set(
                (
                    await db.scalars(
                        select(McpConnectionTool.remote_name).where(
                            McpConnectionTool.connection_id == conn_id,
                            McpConnectionTool.is_deleted == 0,
                            McpConnectionTool.enabled.is_(True),
                        )
                    )
                ).all()
            )
            if any(str(name) not in catalog_names for name in allowed_names):
                return False
    return True


async def _on_mcp_grant_revoked(
    db: AsyncSession,
    tenant_id: int | None,
    resource_type: str,
    resource_id: str,
    grantee_type: str,
    grantee_id: str,
) -> None:
    if resource_type != ResourceType.MCP_CONNECTION.value or not str(resource_id).isdecimal():
        return
    conds = [
        McpConnection.id == int(resource_id),
        McpConnection.is_deleted == 0,
    ]
    if tenant_id is None:
        conds.append(McpConnection.tenant_id.is_(None))
    else:
        conds.append(McpConnection.tenant_id.in_((tenant_id, None)) if False else (McpConnection.tenant_id == tenant_id) | McpConnection.tenant_id.is_(None))
    conn = await db.scalar(select(McpConnection).where(*conds))
    if conn is None:
        return
    if grantee_type == GranteeType.USER.value and str(grantee_id).isdecimal():
        await cancel_affected_mcp_runs(db, conn, user_id=int(grantee_id))
    else:
        await cancel_affected_mcp_runs(db, conn, others_only=True)


class McpPublicationAdapter:
    """MCP 连接资产发布生命周期适配器（快照不含凭据明文，commit 时独立固化 published_encrypted_credentials）。"""

    async def inspect_asset(
        self,
        db: AsyncSession,
        resource_id: int,
    ) -> AssetPublicationMeta | None:
        conn = await db.scalar(
            select(McpConnection).where(
                McpConnection.id == int(resource_id),
                McpConnection.is_deleted == 0,
                McpConnection.status == 1,
            )
        )
        if conn is None:
            return None
        is_publishable = bool(conn.enabled)
        reason = None if is_publishable else "MCP 连接已停用，请先启用后再发布"
        has_unpublished = conn.published_version is not None and int(conn.version) != int(conn.published_version)
        return AssetPublicationMeta(
            resource_type=ResourceType.MCP_CONNECTION.value,
            resource_id=conn.id,
            tenant_id=conn.tenant_id,
            owner_id=conn.owner_id,
            name=conn.name,
            current_version=int(conn.version),
            published_version=int(conn.published_version) if conn.published_version is not None else None,
            has_unpublished_changes=has_unpublished,
            enabled=bool(conn.enabled),
            has_scripts=False,
            is_publishable=is_publishable,
            non_publishable_reason=reason,
        )

    async def capture_publish_snapshot(
        self,
        db: AsyncSession,
        resource_id: int,
    ) -> tuple[int, dict[str, Any], str]:
        conn = await db.scalar(
            select(McpConnection).where(
                McpConnection.id == int(resource_id),
                McpConnection.is_deleted == 0,
                McpConnection.status == 1,
            )
        )
        if conn is None:
            raise CustomException(status_code=404, custom_code=10002, detail="MCP 连接不存在")
        snapshot = _build_mcp_publish_snapshot(conn)
        return int(conn.version), snapshot, _canonical_mcp_snapshot_sha256(snapshot)

    async def commit_publication(
        self,
        db: AsyncSession,
        resource_id: int,
        *,
        target_version: int,
        snapshot: dict[str, Any] | None,
        snapshot_sha256: str | None,
    ) -> int:
        conn = await db.scalar(
            select(McpConnection).where(
                McpConnection.id == int(resource_id),
                McpConnection.is_deleted == 0,
                McpConnection.status == 1,
            )
        )
        if conn is None:
            raise CustomException(status_code=404, custom_code=10002, detail="MCP 连接不存在")
        effective_snapshot = dict(snapshot) if snapshot is not None else _build_mcp_publish_snapshot(conn)
        if snapshot_sha256 is not None and _canonical_mcp_snapshot_sha256(effective_snapshot) != snapshot_sha256:
            raise CustomException(status_code=409, error_code="SNAPSHOT_MISMATCH", detail="MCP 发布快照完整性校验失败")
        published_ver = int(target_version)
        conn.published_version = published_ver
        conn.published_snapshot = effective_snapshot
        conn.published_encrypted_credentials = conn.encrypted_credentials
        if conn.tenant_id is None:
            with system_cross_tenant_scope("commit_platform_mcp_publication"):
                await db.flush()
        else:
            await db.flush()
        return published_ver

    async def clear_publication(
        self,
        db: AsyncSession,
        resource_id: int,
    ) -> None:
        conn = await db.scalar(
            select(McpConnection).where(
                McpConnection.id == int(resource_id),
                McpConnection.is_deleted == 0,
            )
        )
        if conn is None:
            return
        conn.published_version = None
        conn.published_snapshot = None
        conn.published_encrypted_credentials = None
        if conn.tenant_id is None:
            with system_cross_tenant_scope("clear_platform_mcp_publication"):
                await db.flush()
        else:
            await db.flush()
        await cancel_affected_mcp_runs(db, conn, others_only=True)

    async def inspect_publish_dependencies(
        self,
        db: AsyncSession,
        resource_id: int,
        *,
        target_tenant_id: int | None,
        grants: Sequence[dict[str, Any]],
    ) -> list[dict[str, Any]]:
        del target_tenant_id
        conn = await db.scalar(
            select(McpConnection).where(
                McpConnection.id == int(resource_id),
                McpConnection.is_deleted == 0,
                McpConnection.status == 1,
            )
        )
        if conn is None:
            return []
        warnings: list[dict[str, Any]] = []
        if (
            conn.encrypted_credentials
            and not conn.share_credentials
            and not is_per_user_identity_connection(conn)
            and not any(bool((g.get("policy_payload") or {}).get("allow_credentials", False)) for g in grants)
        ):
            warnings.append(
                {
                    "code": "MCP_CREDENTIALS_NOT_SHARED",
                    "resource_type": ResourceType.MCP_CONNECTION.value,
                    "resource_id": conn.id,
                    "name": conn.name,
                    "message": "该静态凭据连接未开启 share_credentials，且授权未显式允许借用凭据，共享成员可能无法直接调用工具",
                }
            )
        return warnings


def register_mcp_governance_plugins() -> None:
    """注册 MCP 领域的统一资产授权校验器、撤销联动监听器与发布生命周期适配器。"""
    register_grant_target_validator(ResourceType.MCP_CONNECTION.value, _validate_mcp_grant_target)
    register_grant_revoked_listener("mcp_connection_revoked", _on_mcp_grant_revoked)
    register_asset_publication_adapter(ResourceType.MCP_CONNECTION.value, McpPublicationAdapter())
