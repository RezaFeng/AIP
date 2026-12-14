from collections.abc import Sequence
from contextlib import suppress
from dataclasses import dataclass
from typing import Any

from sqlalchemy import func, select
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.enums.common import Visibility
from app.core.enums.governance import GranteeType, ResourceType
from app.core.enums.mcp import McpApprovalConstraint, McpSelectionMode, McpTransport, McpUserBindingMode
from app.core.enums.tool import ToolApprovalMode, ToolBlockReason, ToolCallability, ToolEffect
from app.core.settings import McpSettings
from app.models.mcp import AgentMcpConnection, McpConnection, McpConnectionTool, McpUserCredential, RunMcpTool
from app.models.run import AgentRun
from app.services.auth.grants import evaluate_mcp_grant_access
from app.services.auth.hooks import register_grant_revoked_listener, register_grant_target_validator
from app.services.runs.lifecycle import TERMINAL_STATES, RunConflictError, RunNotFoundError, request_cancel_by_system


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


def evaluate_connection_tool_grants(
    connection: McpConnection,
    *,
    tool_name: str,
    actor_id: int,
    grants: Sequence[Any],
    has_user_secret: bool = False,
) -> dict[str, Any]:
    """基于统一 ResourceGrant 集合评估调用者对某 MCP 工具的访问、凭据借用与强制审批策略。"""
    if connection.owner_id == actor_id:
        return {
            "allowed": True,
            "allow_credentials": True,
            "forced_approval_mode": ToolApprovalMode.INHERIT,
        }
    is_per_user = is_per_user_identity_connection(connection)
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
    forced_approval_mode: str = ToolApprovalMode.INHERIT,
    require_all: bool = False,
    settings: McpSettings | None = None,
) -> dict:
    active = settings or McpSettings()
    if binding_approval_mode and binding_approval_mode != ToolApprovalMode.INHERIT:
        mode = binding_approval_mode
        source = "agent"
    else:
        mode = connection.approval_mode
        source = "connection"
    if mode not in (ToolApprovalMode.ALWAYS, ToolApprovalMode.WRITES, ToolApprovalMode.NEVER):
        mode, source = ToolApprovalMode.ALWAYS, "invalid_policy"
    readonly = effect == ToolEffect.READ
    required = mode == ToolApprovalMode.ALWAYS or (mode == ToolApprovalMode.WRITES and not readonly)
    constraints: list[str] = []
    if forced_approval_mode == ToolApprovalMode.ALWAYS or (forced_approval_mode == ToolApprovalMode.WRITES and not readonly):
        required = True
        constraints.append(McpApprovalConstraint.CALLER)
    if actor_id != connection.owner_id and not readonly and not is_per_user_identity_connection(connection):
        required = True
        constraints.append(McpApprovalConstraint.UNTRUSTED_TOOL)
    if require_all:
        required = True
        if McpApprovalConstraint.CALLER not in constraints:
            constraints.append(McpApprovalConstraint.CALLER)
    if active.force_approval:
        required = True
        constraints.append(McpApprovalConstraint.DEPLOYMENT)
    return {
        "schema_version": 2,
        "mode": mode,
        "source": source,
        "connection_policy_version": connection.version,
        "requires_approval": bool(required),
        "constraints": constraints,
    }


def mcp_tool_callability(
    connection: McpConnection,
    tool: McpConnectionTool,
    actor_id: int,
    *,
    share: Any | None = None,
    grant_decision: dict[str, Any] | None = None,
    binding_approval_mode: str = ToolApprovalMode.INHERIT,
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
        forced_mode = str(grant_decision.get("forced_approval_mode") or ToolApprovalMode.INHERIT)
    else:
        can_borrow = can_borrow_connection_credentials(connection, share, actor_id)
        forced_mode = ToolApprovalMode.INHERIT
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
        forced_approval_mode=forced_mode,
        require_all=require_all,
        settings=settings,
    )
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
    effective_actor_expr = func.coalesce(AgentRun.credential_actor_id, AgentRun.owner_id)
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
        effective_actor_id = int(run.credential_actor_id or run.owner_id)
        if only_newly_requiring_approval:
            if fixed.requires_approval:
                continue
            binding_mode = (fixed.approval_policy or {}).get("mode") if (fixed.approval_policy or {}).get("source") == "agent" else ToolApprovalMode.INHERIT
            effective_effect = (effect_overrides or {}).get(fixed.remote_name, fixed.effect)
            policy = mcp_approval_policy(
                connection,
                effect=effective_effect,
                actor_id=effective_actor_id,
                binding_approval_mode=binding_mode or ToolApprovalMode.INHERIT,
                require_all=run.require_mcp_approval,
                settings=settings,
            )
            if not policy["requires_approval"]:
                continue
        with suppress(RunNotFoundError, RunConflictError):
            await request_cancel_by_system(db, run.id)
        cancelled.add(run.id)


async def _validate_mcp_grant_target(
    db: AsyncSession,
    tenant_id: int,
    resource_id: str,
    policy_payload: dict[str, Any] | None = None,
) -> bool:
    if not str(resource_id).isdecimal():
        return False
    conn_id = int(resource_id)
    conn = await db.scalar(
        select(McpConnection).where(
            McpConnection.id == conn_id,
            McpConnection.tenant_id == tenant_id,
            McpConnection.is_deleted == 0,
            McpConnection.status == 1,
        )
    )
    if conn is None:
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
    tenant_id: int,
    resource_type: str,
    resource_id: str,
    grantee_type: str,
    grantee_id: str,
) -> None:
    if resource_type != ResourceType.MCP_CONNECTION.value or not str(resource_id).isdecimal():
        return
    conn = await db.scalar(
        select(McpConnection).where(
            McpConnection.id == int(resource_id),
            McpConnection.tenant_id == tenant_id,
            McpConnection.is_deleted == 0,
        )
    )
    if conn is None:
        return
    if grantee_type == GranteeType.USER.value and str(grantee_id).isdecimal():
        await cancel_affected_mcp_runs(db, conn, user_id=int(grantee_id))
    else:
        await cancel_affected_mcp_runs(db, conn, others_only=True)


def register_mcp_governance_plugins() -> None:
    """注册 MCP 领域的统一资产授权校验器与撤销联动监听器。"""
    register_grant_target_validator(ResourceType.MCP_CONNECTION.value, _validate_mcp_grant_target)
    register_grant_revoked_listener("mcp_connection_revoked", _on_mcp_grant_revoked)
