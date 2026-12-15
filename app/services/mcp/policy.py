from collections.abc import Mapping, Sequence
from contextlib import suppress
from dataclasses import dataclass
from typing import Any

from sqlalchemy import func, select
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.enums.common import Visibility
from app.core.enums.mcp import McpApprovalConstraint, McpSelectionMode, McpTransport, McpUserBindingMode
from app.core.enums.tool import ACCESS_TIER_RANK, ToolApprovalMode, ToolBlockReason, ToolCallability, ToolEffect
from app.core.settings import McpSettings
from app.models.mcp import AgentMcpConnection, McpConnection, McpConnectionShare, McpConnectionTool, RunMcpTool
from app.models.run import AgentRun
from app.services.runs.lifecycle import TERMINAL_STATES, RunConflictError, RunNotFoundError, request_cancel_by_system


@dataclass(frozen=True, slots=True)
class StoredMcpPolicy:
    access_tier: str
    binding_mode: str
    scope_access_tier: str | None
    write_blocked: bool
    source: str


def parse_stored_mcp_policy(raw: Mapping[str, Any] | None) -> StoredMcpPolicy:
    """单一真相源解析持久化在 RunMcpTool.approval_policy 中的策略快照。"""
    data = raw if isinstance(raw, Mapping) else {}
    access_tier = str(data.get("access_tier") or ToolApprovalMode.CONTROLLED_WRITE.value)
    binding_mode = str(data.get("binding_mode") or ToolApprovalMode.INHERIT.value)
    raw_scope = data.get("scope_access_tier")
    scope_access_tier = str(raw_scope) if raw_scope is not None else None
    return StoredMcpPolicy(
        access_tier=access_tier,
        binding_mode=binding_mode,
        scope_access_tier=scope_access_tier,
        write_blocked=bool(data.get("write_blocked")),
        source=str(data.get("source") or "connection"),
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


def can_access_connection(connection: McpConnection, share: McpConnectionShare | None, actor_id: int) -> bool:
    return connection.owner_id == actor_id or is_public_connection(connection) or (share is not None and bool(share.is_shared))


async def user_credential_record(db: AsyncSession, connection_id: int, actor_id: int) -> McpConnectionShare | None:
    return await db.scalar(
        select(McpConnectionShare).where(
            McpConnectionShare.connection_id == connection_id,
            McpConnectionShare.user_id == actor_id,
            McpConnectionShare.is_deleted == 0,
            McpConnectionShare.status == 1,
        )
    )


async def connection_share(db: AsyncSession, connection_id: int, actor_id: int) -> McpConnectionShare | None:
    return await db.scalar(
        select(McpConnectionShare).where(
            McpConnectionShare.connection_id == connection_id,
            McpConnectionShare.user_id == actor_id,
            McpConnectionShare.is_shared.is_(True),
            McpConnectionShare.is_deleted == 0,
            McpConnectionShare.status == 1,
        )
    )


def share_allows_tool(share: McpConnectionShare | None, remote_name: str) -> bool:
    if share is None:
        return False
    if share.selection_mode == McpSelectionMode.ALL:
        return True
    return remote_name in (share.allowed_tool_names or ())


def binding_allows_tool(binding: AgentMcpConnection, remote_name: str) -> bool:
    if binding.selection_mode == McpSelectionMode.ALL:
        return True
    return remote_name in (binding.allowed_tool_names or ())


def can_borrow_connection_credentials(connection: McpConnection, share: McpConnectionShare | None, actor_id: int) -> bool:
    if is_per_user_identity_connection(connection):
        return True
    if connection.owner_id == actor_id or not connection.encrypted_credentials:
        return True
    if is_public_connection(connection) and connection.share_credentials:
        return True
    if share is not None and share.is_shared and share.allow_credentials:
        return True
    return bool(connection.share_credentials)


def filter_authorized_connection_tools(
    catalog_tools: list[McpConnectionTool],
    *,
    is_owner: bool,
    share: McpConnectionShare | None,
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


def mcp_approval_policy(
    connection: McpConnection,
    *,
    effect: str,
    actor_id: int,
    binding_approval_mode: str = ToolApprovalMode.INHERIT,
    scope_access_tier: str | None = None,
    require_all: bool = False,
    settings: McpSettings | None = None,
) -> dict:
    active = settings or McpSettings()
    conn_mode = str(connection.approval_mode or "")
    raw_binding = str(binding_approval_mode or ToolApprovalMode.INHERIT.value)
    raw_scope = str(scope_access_tier) if scope_access_tier is not None else None

    invalid = conn_mode not in ACCESS_TIER_RANK
    bind_concrete: str | None = None
    if raw_binding != ToolApprovalMode.INHERIT.value:
        if raw_binding not in ACCESS_TIER_RANK:
            invalid = True
        else:
            bind_concrete = raw_binding
    scope_concrete: str | None = None
    if raw_scope is not None and raw_scope != ToolApprovalMode.INHERIT.value:
        if raw_scope not in ACCESS_TIER_RANK:
            invalid = True
        else:
            scope_concrete = raw_scope

    if invalid:
        effective_tier = ToolApprovalMode.READ_ONLY.value
        source = "invalid_policy"
    else:
        effective_tier = conn_mode
        source = "connection"
        if bind_concrete is not None and ACCESS_TIER_RANK[bind_concrete] < ACCESS_TIER_RANK[effective_tier]:
            effective_tier = bind_concrete
            source = "agent"
        if scope_concrete is not None and ACCESS_TIER_RANK[scope_concrete] < ACCESS_TIER_RANK[effective_tier]:
            effective_tier = scope_concrete
            source = "space"

    readonly = effect == ToolEffect.READ
    write_blocked = effective_tier == ToolApprovalMode.READ_ONLY.value and not readonly
    required = effective_tier == ToolApprovalMode.CONTROLLED_WRITE.value and not readonly
    constraints: list[str] = []
    if actor_id != connection.owner_id and not readonly and not is_per_user_identity_connection(connection):
        constraints.append(McpApprovalConstraint.UNTRUSTED_TOOL)
        if not write_blocked:
            required = True
    if require_all:
        constraints.append(McpApprovalConstraint.CALLER)
        if not write_blocked:
            required = True
    if active.force_approval:
        constraints.append(McpApprovalConstraint.DEPLOYMENT)
        if not write_blocked:
            required = True
    return {
        "schema_version": 3,
        "access_tier": effective_tier,
        "binding_mode": raw_binding,
        "scope_access_tier": raw_scope,
        "source": source,
        "connection_policy_version": connection.version,
        "write_blocked": bool(write_blocked),
        "requires_approval": bool(required),
        "constraints": constraints,
    }


def mcp_tool_callability(
    connection: McpConnection,
    tool: McpConnectionTool,
    actor_id: int,
    *,
    share: McpConnectionShare | None = None,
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
    if not can_borrow_connection_credentials(connection, share, actor_id):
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
        scope_access_tier=scope_access_tier,
        require_all=require_all,
        settings=settings,
    )
    if policy["write_blocked"]:
        return {
            "status": ToolCallability.BLOCKED,
            "reason": ToolBlockReason.ACCESS_DENIED,
            "message": "当前权限档位为只读，禁止执行写操作",
            "action": "请调整连接器、智能体或协作空间权限档位",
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
                scope_access_tier=stored.scope_access_tier,
                require_all=run.require_mcp_approval,
                settings=settings,
            )
            newly_blocked = (not stored.write_blocked) and bool(policy["write_blocked"])
            newly_approval = (not fixed.requires_approval) and bool(policy["requires_approval"])
            if not (newly_blocked or newly_approval):
                continue
        with suppress(RunNotFoundError, RunConflictError):
            await request_cancel_by_system(db, run.id)
        cancelled.add(run.id)
