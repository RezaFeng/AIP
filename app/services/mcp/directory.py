from sqlalchemy import or_, select, update
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.custom_exception import CustomException
from app.core.enums.mcp import McpSelectionMode
from app.core.settings import McpSettings
from app.models.auth import Admin
from app.models.mcp import McpConnection, McpConnectionShare, McpConnectionTool, RunMcpTool
from app.models.run import AgentRun
from app.services.auth.identity import audit
from app.services.mcp.access import can_borrow_connection_credentials, filter_authorized_connection_tools
from app.services.mcp.connections import owned_connection
from app.services.mcp.policy import mcp_tool_callability
from app.services.mcp.sync import serialize_connection_tool
from app.services.runs.lifecycle import TERMINAL_STATES, request_cancel


async def connection_directory(db: AsyncSession, actor_id: int, *, settings: McpSettings | None = None) -> list[dict]:
    granted = select(McpConnectionShare.connection_id).where(
        McpConnectionShare.user_id == actor_id,
        McpConnectionShare.is_deleted == 0,
        McpConnectionShare.status == 1,
    )
    connections = (
        await db.scalars(
            select(McpConnection)
            .where(
                McpConnection.is_deleted == 0,
                McpConnection.status == 1,
                or_(McpConnection.owner_id == actor_id, McpConnection.id.in_(granted)),
            )
            .order_by(McpConnection.id.desc())
        )
    ).all()
    if not connections:
        return []
    conn_ids = [item.id for item in connections]
    non_owned_ids = [item.id for item in connections if item.owner_id != actor_id]
    shares_by_conn: dict[int, McpConnectionShare] = {}
    if non_owned_ids:
        shares = (
            await db.scalars(
                select(McpConnectionShare).where(
                    McpConnectionShare.connection_id.in_(non_owned_ids),
                    McpConnectionShare.user_id == actor_id,
                    McpConnectionShare.is_deleted == 0,
                    McpConnectionShare.status == 1,
                )
            )
        ).all()
        shares_by_conn = {share.connection_id: share for share in shares}
    catalog_rows = (
        await db.scalars(
            select(McpConnectionTool)
            .where(
                McpConnectionTool.connection_id.in_(conn_ids),
                McpConnectionTool.is_deleted == 0,
                McpConnectionTool.enabled.is_(True),
            )
            .order_by(McpConnectionTool.connection_id, McpConnectionTool.remote_name)
        )
    ).all()
    catalog_by_conn: dict[int, list[McpConnectionTool]] = {}
    for tool in catalog_rows:
        catalog_by_conn.setdefault(tool.connection_id, []).append(tool)
    result = []
    for item in connections:
        is_owner = item.owner_id == actor_id
        share = None if is_owner else shares_by_conn.get(item.id)
        visible_tools = filter_authorized_connection_tools(catalog_by_conn.get(item.id, []), is_owner=is_owner, share=share)
        allow_creds = can_borrow_connection_credentials(item, share, actor_id)
        tools = []
        for tool in visible_tools:
            serialized = serialize_connection_tool(tool)
            serialized["callability"] = mcp_tool_callability(item, tool, actor_id, share=share, settings=settings)
            tools.append(serialized)
        result.append(
            {
                "id": item.id,
                "name": item.name,
                "version": item.version,
                "owner_id": item.owner_id,
                "enabled": item.enabled,
                "approval_mode": item.approval_mode,
                "can_edit": is_owner,
                "share_version": share.version if share is not None else None,
                "share_selection_mode": share.selection_mode if share is not None else McpSelectionMode.ALL,
                "allow_credentials": allow_creds,
                "tools": tools,
            }
        )
    return result


def share_output(share: McpConnectionShare, user: Admin) -> dict:
    return {
        "user_id": user.id,
        "username": user.username,
        "version": share.version,
        "selection_mode": share.selection_mode,
        "allowed_tool_names": list(share.allowed_tool_names or ()),
        "allow_credentials": share.allow_credentials,
    }


async def cancel_shared_runs(
    db: AsyncSession,
    connection_id: int,
    user_id: int,
    removed_names: list[str] | None = None,
) -> None:
    query = select(RunMcpTool.run_id).where(RunMcpTool.connection_id == connection_id)
    if removed_names is not None:
        if not removed_names:
            return
        query = query.where(RunMcpTool.remote_name.in_(removed_names))
    runs = (
        await db.scalars(
            select(AgentRun).where(
                AgentRun.owner_id == user_id,
                AgentRun.state.not_in(TERMINAL_STATES),
                AgentRun.id.in_(query),
            )
        )
    ).all()
    for run in runs:
        await request_cancel(db, run.id, user_id)


async def save_connection_share(db: AsyncSession, connection_id: int, user_id: int, owner_id: int, body) -> dict:
    connection = await owned_connection(db, connection_id, owner_id, lock=True)
    user = await db.get(Admin, user_id)
    if user is None or user.id == owner_id or user.is_deleted != 0 or user.status != 1:
        raise CustomException(status_code=404, custom_code=10002, detail="用户不存在或不可共享")
    share = await db.scalar(select(McpConnectionShare).where(McpConnectionShare.connection_id == connection_id, McpConnectionShare.user_id == user_id))
    active = share is not None and share.is_deleted == 0 and share.status == 1
    if body.expected_version != (share.version if active else 0):
        raise CustomException(status_code=409, custom_code=10005, detail="连接共享授权已变化，请刷新后重试")
    catalog_names = set(
        (
            await db.scalars(
                select(McpConnectionTool.remote_name).where(
                    McpConnectionTool.connection_id == connection.id,
                    McpConnectionTool.is_deleted == 0,
                    McpConnectionTool.enabled.is_(True),
                )
            )
        ).all()
    )
    allowed_names = sorted(set(body.allowed_tool_names)) if body.selection_mode == McpSelectionMode.SELECTED else []
    unknown = [name for name in allowed_names if name not in catalog_names]
    if unknown:
        raise CustomException(status_code=409, custom_code=10005, detail=f"以下工具不在连接已同步目录中：{', '.join(unknown)}")
    if share is None:
        share = McpConnectionShare(
            connection_id=connection_id,
            user_id=user_id,
            version=1,
            selection_mode=body.selection_mode,
            allowed_tool_names=allowed_names,
            allow_credentials=body.allow_credentials,
            is_deleted=0,
            status=1,
        )
        db.add(share)
    else:
        previous_version = share.version
        tightened_creds = share.allow_credentials and not body.allow_credentials
        if tightened_creds:
            await cancel_shared_runs(db, connection_id, user_id, None)
        elif body.selection_mode == McpSelectionMode.SELECTED:
            if share.selection_mode == McpSelectionMode.ALL:
                removed = sorted(catalog_names - set(allowed_names))
            else:
                removed = sorted(set(share.allowed_tool_names or ()) - set(allowed_names))
            if removed:
                await cancel_shared_runs(db, connection_id, user_id, removed)
        changed = await db.execute(
            update(McpConnectionShare)
            .where(McpConnectionShare.id == share.id, McpConnectionShare.version == previous_version)
            .values(
                version=previous_version + 1,
                selection_mode=body.selection_mode,
                allowed_tool_names=allowed_names,
                allow_credentials=body.allow_credentials,
                is_deleted=0,
                status=1,
            )
            .execution_options(synchronize_session=False)
        )
        if changed.rowcount != 1:
            raise CustomException(status_code=409, custom_code=10005, detail="连接共享授权已变化，请刷新后重试")
        await db.refresh(share)
    audit(db, "mcp_connection.shared", actor_id=owner_id, target_id=user_id, subject=str(connection_id))
    await db.flush()
    return share_output(share, user)
