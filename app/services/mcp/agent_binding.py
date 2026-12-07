import hashlib
import re

from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.custom_exception import CustomException
from app.core.enums.mcp import McpSelectionMode
from app.core.settings import McpSettings
from app.models.mcp import AgentMcpConnection, McpConnection, McpConnectionTool, RunMcpTool
from app.models.run import AgentRun
from app.services.mcp.access import (
    can_borrow_connection_credentials,
    connection_share,
    filter_authorized_connection_tools,
    inspect_connection_validity,
    share_allows_tool,
)
from app.services.mcp.policy import mcp_approval_policy


def mcp_model_tool_name(connection_id: int, remote_name: str) -> str:
    prefix = f"mcp_{connection_id}_"
    sanitized = re.sub(r"[^a-z0-9_]+", "_", remote_name.lower()).strip("_") or "tool"
    candidate = f"{prefix}{sanitized}"
    if sanitized == remote_name and len(candidate) <= 64:
        return candidate
    suffix = hashlib.sha256(remote_name.encode()).hexdigest()[:8]
    max_body = max(1, 64 - len(prefix) - len(suffix) - 1)
    return f"{prefix}{sanitized[:max_body]}_{suffix}"


def mcp_display_name(connection_name: str, remote_name: str) -> str:
    return f"{connection_name} · {remote_name}"[:128]


async def agent_mcp_connections(db: AsyncSession, agent_id: int) -> list[AgentMcpConnection]:
    return list(
        (
            await db.scalars(
                select(AgentMcpConnection)
                .where(AgentMcpConnection.agent_id == agent_id, AgentMcpConnection.is_deleted == 0)
                .order_by(AgentMcpConnection.id)
            )
        ).all()
    )


async def agent_mcp_connection_output(db: AsyncSession, agent_id: int) -> list[dict]:
    return [
        {
            "connection_id": row.connection_id,
            "selection_mode": row.selection_mode,
            "allowed_tool_names": list(row.allowed_tool_names or ()),
            "approval_mode": row.approval_mode,
        }
        for row in await agent_mcp_connections(db, agent_id)
    ]


async def validate_agent_mcp_connections(
    db: AsyncSession,
    selections: list[dict],
    actor_id: int,
) -> list[dict]:
    seen_connections: set[int] = set()
    validated: list[dict] = []
    for item in selections:
        connection_id = item["connection_id"]
        if connection_id in seen_connections:
            raise CustomException(status_code=400, custom_code=10005, detail="MCP 连接不能重复绑定")
        seen_connections.add(connection_id)
        connection = await db.get(McpConnection, connection_id)
        invalidity = inspect_connection_validity(connection)
        if invalidity is not None:
            raise CustomException(status_code=409, custom_code=10005, detail=f"MCP 连接 #{connection_id}：{invalidity.message}")
        assert connection is not None
        is_owner = connection.owner_id == actor_id
        share = None if is_owner else await connection_share(db, connection_id, actor_id)
        if not is_owner and share is None:
            raise CustomException(status_code=404, custom_code=10002, detail=f"MCP 连接 #{connection_id} 未授权")
        if not can_borrow_connection_credentials(connection, share, actor_id):
            raise CustomException(status_code=409, custom_code=10005, detail=f"MCP 连接 #{connection_id} 未授权借用凭据")
        mode = item.get("selection_mode") or McpSelectionMode.ALL
        allowed_names = sorted(set(item.get("allowed_tool_names") or ())) if mode == McpSelectionMode.SELECTED else []
        if mode == McpSelectionMode.SELECTED:
            if not allowed_names:
                raise CustomException(status_code=400, custom_code=10005, detail="指定白名单模式至少需要选择一个工具")
            catalog_rows = list(
                (
                    await db.scalars(
                        select(McpConnectionTool).where(
                            McpConnectionTool.connection_id == connection_id,
                            McpConnectionTool.is_deleted == 0,
                            McpConnectionTool.enabled.is_(True),
                        )
                    )
                ).all()
            )
            authorized_names = {tool.remote_name for tool in filter_authorized_connection_tools(catalog_rows, is_owner=is_owner, share=share)}
            missing = [name for name in allowed_names if name not in authorized_names]
            if missing:
                raise CustomException(status_code=409, custom_code=10005, detail=f"连接 #{connection_id} 工具不可用或未授权：{', '.join(missing)}")
        validated.append(
            {
                "connection_id": connection_id,
                "selection_mode": mode,
                "allowed_tool_names": allowed_names,
                "approval_mode": item.get("approval_mode") or "inherit",
            }
        )
    return validated


async def snapshot_run_mcp_tools(
    db: AsyncSession,
    run_id: str,
    agent_id: int,
    actor_id: int,
    *,
    settings: McpSettings | None = None,
) -> list[RunMcpTool]:
    bindings = await agent_mcp_connections(db, agent_id)
    if not bindings:
        return []
    run = await db.get(AgentRun, run_id)
    require_all = bool(run and run.require_mcp_approval)
    created: list[RunMcpTool] = []
    for binding in bindings:
        connection = await db.get(McpConnection, binding.connection_id)
        invalidity = inspect_connection_validity(connection)
        if invalidity is not None:
            raise CustomException(status_code=409, custom_code=10005, detail=f"MCP 连接 #{binding.connection_id}：{invalidity.message}")
        assert connection is not None
        is_owner = connection.owner_id == actor_id
        share = None if is_owner else await connection_share(db, connection.id, actor_id)
        if not is_owner and share is None:
            raise CustomException(status_code=409, custom_code=10005, detail=f"MCP 连接 #{connection.id} 未授权，请所有者共享后重试")
        if not can_borrow_connection_credentials(connection, share, actor_id):
            raise CustomException(status_code=409, custom_code=10005, detail=f"MCP 连接 #{connection.id} 未授权借用凭据")
        catalog_rows = list(
            (
                await db.scalars(
                    select(McpConnectionTool)
                    .where(McpConnectionTool.connection_id == connection.id, McpConnectionTool.is_deleted == 0, McpConnectionTool.enabled.is_(True))
                    .order_by(McpConnectionTool.remote_name)
                )
            ).all()
        )
        selected = filter_authorized_connection_tools(catalog_rows, is_owner=is_owner, share=share, binding=binding)
        if binding.selection_mode == McpSelectionMode.SELECTED:
            selected_names = {item.remote_name for item in selected}
            missing = [name for name in (binding.allowed_tool_names or ()) if name not in selected_names]
            if missing:
                raise CustomException(status_code=409, custom_code=10005, detail=f"连接 {connection.name} 的工具已失效或未同步：{', '.join(missing)}")
        for tool in selected:
            policy = mcp_approval_policy(
                connection,
                effect=tool.effect,
                actor_id=actor_id,
                binding_approval_mode=binding.approval_mode,
                require_all=require_all,
                settings=settings,
            )
            snapshot = RunMcpTool(
                run_id=run_id,
                connection_id=connection.id,
                connection_tool_id=tool.id,
                remote_name=tool.remote_name,
                display_name=mcp_display_name(connection.name, tool.remote_name),
                description=tool.description or tool.remote_name,
                input_schema=tool.input_schema,
                output_schema=tool.output_schema,
                annotations=dict(tool.annotations or {}),
                effect=tool.effect,
                requires_approval=bool(policy["requires_approval"]),
                approval_policy=policy,
                is_deleted=0,
                status=1,
            )
            db.add(snapshot)
            created.append(snapshot)
    return created


async def _validate_run_mcp_tool(
    db: AsyncSession,
    row: RunMcpTool,
    actor_id: int,
    *,
    run: AgentRun | None = None,
    settings: McpSettings | None = None,
) -> tuple[RunMcpTool, McpConnection]:
    connection = await db.get(McpConnection, row.connection_id)
    invalidity = inspect_connection_validity(connection)
    if invalidity is not None:
        raise CustomException(status_code=409, custom_code=10005, detail=invalidity.message)
    assert connection is not None
    is_owner = connection.owner_id == actor_id
    share = None if is_owner else await connection_share(db, connection.id, actor_id)
    if not is_owner and (share is None or not share_allows_tool(share, row.remote_name)):
        raise CustomException(status_code=409, custom_code=10005, detail="MCP 工具授权已失效")
    if not can_borrow_connection_credentials(connection, share, actor_id):
        raise CustomException(status_code=409, custom_code=10005, detail="MCP 凭据未授权共享")
    active_run = run if run is not None else await db.get(AgentRun, row.run_id)
    binding_mode = (row.approval_policy or {}).get("mode") if (row.approval_policy or {}).get("source") == "agent" else "inherit"
    policy = mcp_approval_policy(
        connection,
        effect=row.effect,
        actor_id=actor_id,
        binding_approval_mode=binding_mode or "inherit",
        require_all=bool(active_run and active_run.require_mcp_approval),
        settings=settings,
    )
    if row.requires_approval is False and policy["requires_approval"]:
        raise CustomException(status_code=409, custom_code=10005, detail="MCP 审批策略已收紧，请重新提交运行")
    return row, connection


async def load_run_mcp_tools(
    db: AsyncSession,
    run_id: str,
    actor_id: int,
    *,
    run: AgentRun | None = None,
    settings: McpSettings | None = None,
) -> list[tuple[RunMcpTool, McpConnection]]:
    rows = list((await db.scalars(select(RunMcpTool).where(RunMcpTool.run_id == run_id).order_by(RunMcpTool.id))).all())
    if not rows:
        return []
    active_run = run if run is not None else await db.get(AgentRun, run_id)
    return [await _validate_run_mcp_tool(db, row, actor_id, run=active_run, settings=settings) for row in rows]


async def load_run_mcp_tool(
    db: AsyncSession,
    run_id: str,
    actor_id: int,
    connection_id: int,
    remote_name: str,
    *,
    run: AgentRun | None = None,
    settings: McpSettings | None = None,
) -> tuple[RunMcpTool, McpConnection]:
    row = await db.scalar(
        select(RunMcpTool).where(
            RunMcpTool.run_id == run_id,
            RunMcpTool.connection_id == connection_id,
            RunMcpTool.remote_name == remote_name,
        )
    )
    if row is None:
        raise CustomException(status_code=409, custom_code=10005, detail="MCP 工具授权已失效")
    return await _validate_run_mcp_tool(db, row, actor_id, run=run, settings=settings)
