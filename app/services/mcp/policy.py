from collections.abc import Sequence
from contextlib import suppress
from dataclasses import dataclass

from sqlalchemy import func, select
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.enums.common import Visibility
from app.core.enums.mcp import McpApprovalConstraint, McpSelectionMode, McpTransport, McpUserBindingMode
from app.core.enums.tool import ToolApprovalMode, ToolBlockReason, ToolCallability, ToolEffect
from app.core.settings import McpSettings
from app.models.mcp import AgentMcpConnection, McpConnection, McpConnectionShare, McpConnectionTool, RunMcpTool
from app.models.run import AgentRun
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
    if actor_id != connection.owner_id and not readonly and not is_per_user_identity_connection(connection):
        required = True
        constraints.append(McpApprovalConstraint.UNTRUSTED_TOOL)
    if require_all:
        required = True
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
    share: McpConnectionShare | None = None,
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
