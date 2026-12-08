from dataclasses import dataclass

from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.enums.common import Visibility
from app.core.enums.mcp import McpSelectionMode, McpTransport
from app.core.enums.tool import ToolBlockReason
from app.models.mcp import AgentMcpConnection, McpConnection, McpConnectionShare, McpConnectionTool
from app.models.tool import UserTool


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


async def connection_share(db: AsyncSession, connection_id: int, actor_id: int) -> McpConnectionShare | None:
    return await db.scalar(
        select(McpConnectionShare).where(
            McpConnectionShare.connection_id == connection_id,
            McpConnectionShare.user_id == actor_id,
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
    if connection.owner_id == actor_id or not connection.encrypted_credentials:
        return True
    if share is not None and share.allow_credentials:
        return True
    return bool(connection.share_credentials)


def filter_authorized_connection_tools(
    catalog_tools: list[McpConnectionTool],
    *,
    is_owner: bool,
    share: McpConnectionShare | None,
    binding: AgentMcpConnection | None = None,
) -> list[McpConnectionTool]:
    result: list[McpConnectionTool] = []
    for item in catalog_tools:
        if not item.enabled or item.is_deleted != 0:
            continue
        if not is_owner and not share_allows_tool(share, item.remote_name):
            continue
        if binding is not None and not binding_allows_tool(binding, item.remote_name):
            continue
        result.append(item)
    return result


def can_access_script_tool(tool: UserTool, actor_id: int) -> bool:
    return tool.owner_id == actor_id or tool.visibility == Visibility.PUBLIC
