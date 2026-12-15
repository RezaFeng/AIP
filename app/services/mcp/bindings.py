from collections.abc import Sequence
from dataclasses import dataclass
import hashlib
import re
from typing import Any

from sqlalchemy import delete, select
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.custom_exception import CustomException
from app.core.enums.mcp import McpSelectionMode
from app.core.enums.tool import ToolApprovalMode, ToolEffect, narrow_access_tier
from app.core.settings import McpSettings
from app.models.mcp import AgentMcpConnection, McpConnection, McpConnectionShare, McpConnectionTool, RunMcpTool
from app.models.run import AgentRun
from app.services.mcp.client import compute_mcp_schema_hash
from app.services.mcp.policy import (
    can_borrow_connection_credentials,
    connection_share,
    effective_mcp_actor_for_connection,
    filter_authorized_connection_tools,
    inspect_connection_validity,
    is_per_user_identity_connection,
    is_personal_mcp_connection,
    is_public_connection,
    mcp_approval_policy,
    parse_stored_mcp_policy,
    resolve_mcp_actors,
    share_allows_tool,
)

_UNSET = object()


@dataclass(frozen=True, slots=True)
class ResolvedRunMcpTool:
    """校验通过后的运行态 MCP 工具解析结果（含从连接目录还原的入参 Schema）。"""

    row: RunMcpTool
    connection: McpConnection
    input_schema: dict[str, Any]


def _catalog_schema_hash(tool: McpConnectionTool) -> str:
    return tool.input_schema_hash or compute_mcp_schema_hash(tool.input_schema)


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
                select(AgentMcpConnection).where(AgentMcpConnection.agent_id == agent_id, AgentMcpConnection.is_deleted == 0).order_by(AgentMcpConnection.id)
            )
        ).all()
    )


async def has_active_agent_mcp_bindings(db: AsyncSession, agent_id: int) -> bool:
    return (
        await db.scalar(select(AgentMcpConnection.id).where(AgentMcpConnection.agent_id == agent_id, AgentMcpConnection.is_deleted == 0).limit(1)) is not None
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


async def batch_agent_mcp_connection_outputs(db: AsyncSession, agent_ids: Sequence[int]) -> dict[int, list[dict]]:
    """批量读取多个 Agent 的 MCP 连接绑定输出，避免列表序列化 N+1。"""
    unique_ids = list(dict.fromkeys(agent_ids))
    if not unique_ids:
        return {}
    rows = list(
        (
            await db.scalars(
                select(AgentMcpConnection)
                .where(AgentMcpConnection.agent_id.in_(unique_ids), AgentMcpConnection.is_deleted == 0)
                .order_by(AgentMcpConnection.agent_id, AgentMcpConnection.id)
            )
        ).all()
    )
    result: dict[int, list[dict]] = {aid: [] for aid in unique_ids}
    for row in rows:
        result.setdefault(int(row.agent_id), []).append(
            {
                "connection_id": row.connection_id,
                "selection_mode": row.selection_mode,
                "allowed_tool_names": list(row.allowed_tool_names or ()),
                "approval_mode": row.approval_mode,
            }
        )
    return result


async def replace_agent_mcp_connections(db: AsyncSession, agent_id: int, bindings: Sequence[dict]) -> None:
    await db.execute(delete(AgentMcpConnection).where(AgentMcpConnection.agent_id == agent_id))
    if bindings:
        db.add_all([AgentMcpConnection(agent_id=agent_id, **row, is_deleted=0, status=1) for row in bindings])


async def _load_connections_and_actor_shares(
    db: AsyncSession,
    connection_ids: Sequence[int],
    actor_ids: Sequence[int],
) -> tuple[dict[int, McpConnection], dict[tuple[int, int], McpConnectionShare]]:
    """批量加载 MCP 连接与多主体共享记录（零 N+1）。"""
    unique_ids = list(dict.fromkeys(connection_ids))
    if not unique_ids:
        return {}, {}
    connections = (await db.scalars(select(McpConnection).where(McpConnection.id.in_(unique_ids)))).all()
    connections_by_id = {conn.id: conn for conn in connections}
    unique_actor_ids = list(dict.fromkeys(int(aid) for aid in actor_ids))
    non_owned_ids = [conn.id for conn in connections if any(conn.owner_id != aid for aid in unique_actor_ids)]
    unique_non_owner_actor_ids = [aid for aid in unique_actor_ids if any(conn.owner_id != aid for conn in connections)]
    shares_by_pair: dict[tuple[int, int], McpConnectionShare] = {}
    if non_owned_ids and unique_non_owner_actor_ids:
        shares = (
            await db.scalars(
                select(McpConnectionShare).where(
                    McpConnectionShare.connection_id.in_(non_owned_ids),
                    McpConnectionShare.user_id.in_(unique_non_owner_actor_ids),
                    McpConnectionShare.is_shared.is_(True),
                    McpConnectionShare.is_deleted == 0,
                    McpConnectionShare.status == 1,
                )
            )
        ).all()
        shares_by_pair = {(share.connection_id, share.user_id): share for share in shares}
    return connections_by_id, shares_by_pair


async def _load_connections_and_shares(
    db: AsyncSession,
    connection_ids: list[int],
    actor_id: int,
) -> tuple[dict[int, McpConnection], dict[int, McpConnectionShare]]:
    connections_by_id, shares_by_pair = await _load_connections_and_actor_shares(db, connection_ids, (actor_id,))
    shares_by_conn = {conn_id: share for (conn_id, uid), share in shares_by_pair.items() if uid == actor_id}
    return connections_by_id, shares_by_conn


async def list_authorized_agent_mcp_summaries(
    db: AsyncSession,
    agent_ids: Sequence[int],
    actor_id: int,
    *,
    caller_actor_id: int | None = None,
    limit_per_agent: int = 16,
) -> dict[int, list[str]]:
    unique_agents = list(dict.fromkeys(agent_ids))
    if not unique_agents:
        return {}
    bindings = list(
        (
            await db.scalars(
                select(AgentMcpConnection)
                .where(AgentMcpConnection.agent_id.in_(unique_agents), AgentMcpConnection.is_deleted == 0)
                .order_by(AgentMcpConnection.agent_id, AgentMcpConnection.id)
            )
        ).all()
    )
    if not bindings:
        return {}
    eff_caller_id = caller_actor_id if caller_actor_id is not None else actor_id
    conn_ids = [binding.connection_id for binding in bindings]
    connections_by_id, shares_by_pair = await _load_connections_and_actor_shares(db, conn_ids, (actor_id, eff_caller_id))
    catalog_rows = (
        await db.scalars(
            select(McpConnectionTool)
            .where(
                McpConnectionTool.connection_id.in_(list(dict.fromkeys(conn_ids))),
                McpConnectionTool.is_deleted == 0,
                McpConnectionTool.enabled.is_(True),
            )
            .order_by(McpConnectionTool.connection_id, McpConnectionTool.id)
        )
    ).all()
    catalog_by_conn: dict[int, list[McpConnectionTool]] = {}
    for tool in catalog_rows:
        catalog_by_conn.setdefault(tool.connection_id, []).append(tool)
    summaries_by_agent: dict[int, list[str]] = {}
    for binding in bindings:
        connection = connections_by_id.get(binding.connection_id)
        if inspect_connection_validity(connection) is not None:
            continue
        assert connection is not None
        conn_actor = eff_caller_id if is_per_user_identity_connection(connection) else actor_id
        is_owner = connection.owner_id == conn_actor
        is_public = is_public_connection(connection)
        share = None if is_owner else shares_by_pair.get((connection.id, conn_actor))
        if not is_owner and not is_public and share is None:
            continue
        if not can_borrow_connection_credentials(connection, share, conn_actor):
            continue
        authorized_tools = filter_authorized_connection_tools(
            catalog_by_conn.get(connection.id, []),
            is_owner=is_owner,
            share=share,
            binding=binding,
            is_public=is_public,
        )
        bucket = summaries_by_agent.setdefault(binding.agent_id, [])
        for tool in authorized_tools:
            if len(bucket) >= limit_per_agent:
                break
            label = f"{connection.name}/{tool.remote_name}"
            summary = f"{label}: {(tool.description or '')[:80]}" if tool.description else label
            if summary not in bucket:
                bucket.append(summary)
    return summaries_by_agent


async def validate_agent_mcp_connections(
    db: AsyncSession,
    selections: list[dict],
    actor_id: int,
) -> list[dict]:
    seen_connections: set[int] = set()
    ordered_ids: list[int] = []
    selected_mode_ids: list[int] = []
    for item in selections:
        connection_id = item["connection_id"]
        if connection_id in seen_connections:
            raise CustomException(status_code=400, custom_code=10005, detail="MCP 连接不能重复绑定")
        seen_connections.add(connection_id)
        ordered_ids.append(connection_id)
        mode = item.get("selection_mode") or McpSelectionMode.ALL
        if mode == McpSelectionMode.SELECTED:
            selected_mode_ids.append(connection_id)

    connections_by_id, shares_by_conn = await _load_connections_and_shares(db, ordered_ids, actor_id)
    catalog_by_conn: dict[int, list[McpConnectionTool]] = {}
    if selected_mode_ids:
        catalog_rows = (
            await db.scalars(
                select(McpConnectionTool).where(
                    McpConnectionTool.connection_id.in_(selected_mode_ids),
                    McpConnectionTool.is_deleted == 0,
                    McpConnectionTool.enabled.is_(True),
                )
            )
        ).all()
        for tool in catalog_rows:
            catalog_by_conn.setdefault(tool.connection_id, []).append(tool)

    validated: list[dict] = []
    for item in selections:
        connection_id = item["connection_id"]
        connection = connections_by_id.get(connection_id)
        invalidity = inspect_connection_validity(connection)
        if invalidity is not None:
            raise CustomException(status_code=409, custom_code=10005, detail=f"MCP 连接 #{connection_id}：{invalidity.message}")
        assert connection is not None
        is_owner = connection.owner_id == actor_id
        is_public = is_public_connection(connection)
        share = None if is_owner else shares_by_conn.get(connection_id)
        if not is_owner and not is_public and share is None:
            raise CustomException(status_code=404, custom_code=10002, detail=f"MCP 连接 #{connection_id} 未授权")
        if not can_borrow_connection_credentials(connection, share, actor_id):
            raise CustomException(status_code=409, custom_code=10005, detail=f"MCP 连接 #{connection_id} 未授权借用凭据")
        mode = item.get("selection_mode") or McpSelectionMode.ALL
        allowed_names = sorted(set(item.get("allowed_tool_names") or ())) if mode == McpSelectionMode.SELECTED else []
        if mode == McpSelectionMode.SELECTED:
            if not allowed_names:
                raise CustomException(status_code=400, custom_code=10005, detail="指定白名单模式至少需要选择一个工具")
            authorized_names = {
                tool.remote_name
                for tool in filter_authorized_connection_tools(
                    catalog_by_conn.get(connection_id, []),
                    is_owner=is_owner,
                    share=share,
                    is_public=is_public,
                )
            }
            missing = [name for name in allowed_names if name not in authorized_names]
            if missing:
                raise CustomException(status_code=409, custom_code=10005, detail=f"连接 #{connection_id} 工具不可用或未授权：{', '.join(missing)}")
        validated.append(
            {
                "connection_id": connection_id,
                "selection_mode": mode,
                "allowed_tool_names": allowed_names,
                "approval_mode": item.get("approval_mode") or ToolApprovalMode.INHERIT,
            }
        )
    return validated


async def snapshot_run_mcp_tools(
    db: AsyncSession,
    run_id: str,
    agent_id: int,
    actor_id: int,
    settings: McpSettings | None = None,
    *,
    caller_actor_id: int | None = None,
    access_tier: str | None = None,
    graceful_degrade: bool = False,
    public_shared_only: bool = False,
) -> list[RunMcpTool]:
    bindings = await agent_mcp_connections(db, agent_id)
    if not bindings:
        return []
    run = await db.get(AgentRun, run_id)
    require_all = bool(run and run.require_mcp_approval)
    delegator_id = actor_id
    if caller_actor_id is not None:
        eff_caller_id = caller_actor_id
    elif run is not None and (run.triggered_by_user_id is not None or run.credential_actor_id is not None):
        eff_caller_id = int(run.triggered_by_user_id or run.owner_id)
    else:
        eff_caller_id = actor_id
    conn_ids = [binding.connection_id for binding in bindings]
    connections_by_id, shares_by_pair = await _load_connections_and_actor_shares(db, conn_ids, (delegator_id, eff_caller_id))
    all_catalog_rows = (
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
    for tool in all_catalog_rows:
        catalog_by_conn.setdefault(tool.connection_id, []).append(tool)
    created: list[RunMcpTool] = []
    for binding in bindings:
        connection = connections_by_id.get(binding.connection_id)
        invalidity = inspect_connection_validity(connection)
        if invalidity is not None:
            if graceful_degrade:
                continue
            raise CustomException(status_code=409, custom_code=10005, detail=f"MCP 连接 #{binding.connection_id}：{invalidity.message}")
        assert connection is not None
        per_user = is_per_user_identity_connection(connection)
        conn_actor = eff_caller_id if per_user else delegator_id
        is_owner = connection.owner_id == conn_actor
        is_public = is_public_connection(connection)
        share = None if is_owner else shares_by_pair.get((connection.id, conn_actor))
        if public_shared_only:
            if per_user:
                if not (is_public or is_owner or share is not None):
                    continue
                selected = filter_authorized_connection_tools(
                    catalog_by_conn.get(connection.id, []),
                    is_owner=is_owner,
                    share=share,
                    binding=binding,
                    is_public=is_public,
                )
            else:
                if not (is_public and not is_personal_mcp_connection(connection) and can_borrow_connection_credentials(connection, None, conn_actor)):
                    continue
                selected = filter_authorized_connection_tools(
                    catalog_by_conn.get(connection.id, []),
                    is_owner=False,
                    share=None,
                    binding=binding,
                    is_public=True,
                )
        else:
            delegated_caller_mismatch = per_user and (eff_caller_id != delegator_id)
            allow_skip = graceful_degrade or delegated_caller_mismatch
            if not is_owner and not is_public and share is None:
                if allow_skip:
                    continue
                raise CustomException(status_code=409, custom_code=10005, detail=f"MCP 连接 #{connection.id} 未授权，请所有者共享后重试")
            if not can_borrow_connection_credentials(connection, share, conn_actor):
                if allow_skip:
                    continue
                raise CustomException(status_code=409, custom_code=10005, detail=f"MCP 连接 #{connection.id} 未授权借用凭据")
            selected = filter_authorized_connection_tools(
                catalog_by_conn.get(connection.id, []),
                is_owner=is_owner,
                share=share,
                binding=binding,
                is_public=is_public,
            )
            if not allow_skip and binding.selection_mode == McpSelectionMode.SELECTED:
                selected_names = {item.remote_name for item in selected}
                missing = [name for name in (binding.allowed_tool_names or ()) if name not in selected_names]
                if missing:
                    raise CustomException(status_code=409, custom_code=10005, detail=f"连接 {connection.name} 的工具已失效或未同步：{', '.join(missing)}")
        for tool in selected:
            policy = mcp_approval_policy(
                connection,
                effect=tool.effect,
                actor_id=conn_actor,
                binding_approval_mode=binding.approval_mode,
                scope_access_tier=access_tier,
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
                input_schema_hash=_catalog_schema_hash(tool),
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


async def inspect_space_assistant_mcp_health(
    db: AsyncSession,
    agent_id: int,
    delegator_id: int | None,
    *,
    delegator_active: bool,
) -> str | None:
    """检查空间内置群助手已挂载 MCP 连接的可用性与凭据授权健康度，异常时返回中文提示。"""
    bindings = await agent_mcp_connections(db, agent_id)
    if not bindings:
        return None
    if delegator_active and delegator_id is not None:
        raw_selections = [
            {
                "connection_id": row.connection_id,
                "selection_mode": row.selection_mode,
                "allowed_tool_names": list(row.allowed_tool_names or ()),
                "approval_mode": row.approval_mode,
            }
            for row in bindings
        ]
        try:
            await validate_agent_mcp_connections(db, raw_selections, delegator_id)
        except CustomException as exc:
            return str(exc.detail)
        return None

    conn_ids = [row.connection_id for row in bindings]
    conns = {c.id: c for c in (await db.scalars(select(McpConnection).where(McpConnection.id.in_(conn_ids)))).all()}
    for row in bindings:
        conn = conns.get(row.connection_id)
        if inspect_connection_validity(conn) is not None:
            return "群助手绑定的部分 MCP 连接已停用或失效，请管理员在群助手设置中更新"
        assert conn is not None
        if not (
            is_public_connection(conn)
            and (
                is_per_user_identity_connection(conn)
                or (not is_personal_mcp_connection(conn) and (conn.share_credentials or not conn.encrypted_credentials))
            )
        ):
            return "原凭据授权管理员已离开空间或已停用，受限 MCP 连接器已自动暂停，请现任群主或管理员重新保存授权"
    return None


async def copy_run_mcp_tools(db: AsyncSession, source_run_id: str, target_run_id: str) -> int:
    """将源运行已固定的 RunMcpTool 快照完整复制到子运行。"""
    rows = list((await db.scalars(select(RunMcpTool).where(RunMcpTool.run_id == source_run_id, RunMcpTool.is_deleted == 0))).all())
    if not rows:
        return 0
    db.add_all(
        [
            RunMcpTool(
                run_id=target_run_id,
                connection_id=row.connection_id,
                connection_tool_id=row.connection_tool_id,
                remote_name=row.remote_name,
                display_name=row.display_name,
                description=row.description,
                input_schema_hash=row.input_schema_hash,
                output_schema=dict(row.output_schema) if isinstance(row.output_schema, dict) else row.output_schema,
                annotations=dict(row.annotations or {}),
                effect=row.effect,
                requires_approval=row.requires_approval,
                approval_policy=dict(row.approval_policy) if isinstance(row.approval_policy, dict) else row.approval_policy,
                is_deleted=0,
                status=1,
            )
            for row in rows
        ]
    )
    return len(rows)


def _resolve_run_conn_actor(active_run: AgentRun | None, connection: McpConnection, fallback_actor_id: int) -> int:
    if active_run is not None and (active_run.credential_actor_id is not None or active_run.triggered_by_user_id is not None):
        return effective_mcp_actor_for_connection(active_run, connection)
    return fallback_actor_id


async def _validate_run_mcp_tool(
    db: AsyncSession,
    row: RunMcpTool,
    actor_id: int,
    *,
    run: AgentRun | None = None,
    settings: McpSettings | None = None,
    connection: McpConnection | None | object = _UNSET,
    share: McpConnectionShare | None | object = _UNSET,
    catalog_tool: McpConnectionTool | None | object = _UNSET,
    live_scope_tier: str | None | object = _UNSET,
) -> ResolvedRunMcpTool:
    resolved_connection = await db.get(McpConnection, row.connection_id) if connection is _UNSET else connection
    invalidity = inspect_connection_validity(resolved_connection)
    if invalidity is not None:
        raise CustomException(status_code=409, custom_code=10005, detail=invalidity.message)
    assert isinstance(resolved_connection, McpConnection)
    active_run = run if run is not None else await db.get(AgentRun, row.run_id)
    conn_actor = _resolve_run_conn_actor(active_run, resolved_connection, actor_id)
    is_owner = resolved_connection.owner_id == conn_actor
    is_public = is_public_connection(resolved_connection)
    if is_owner:
        resolved_share = None
    elif share is _UNSET:
        resolved_share = await connection_share(db, resolved_connection.id, conn_actor)
    else:
        resolved_share = share
    if not is_owner and not is_public and (resolved_share is None or not share_allows_tool(resolved_share, row.remote_name)):
        raise CustomException(status_code=409, custom_code=10005, detail="MCP 工具授权已失效")
    if not can_borrow_connection_credentials(resolved_connection, resolved_share, conn_actor):
        raise CustomException(status_code=409, custom_code=10005, detail="MCP 凭据未授权共享")
    if catalog_tool is _UNSET:
        if row.connection_tool_id is not None:
            resolved_catalog = await db.get(McpConnectionTool, row.connection_tool_id)
        else:
            resolved_catalog = await db.scalar(
                select(McpConnectionTool).where(
                    McpConnectionTool.connection_id == row.connection_id,
                    McpConnectionTool.remote_name == row.remote_name,
                )
            )
    else:
        resolved_catalog = catalog_tool
    if (
        resolved_catalog is None
        or resolved_catalog.connection_id != row.connection_id
        or resolved_catalog.is_deleted != 0
        or not resolved_catalog.enabled
    ):
        raise CustomException(status_code=409, custom_code=10005, detail="MCP 工具已停用或下线，请重新同步连接")
    if row.input_schema_hash != _catalog_schema_hash(resolved_catalog):
        raise CustomException(status_code=409, custom_code=10005, detail="MCP 工具参数结构已变更，请重新提交运行")
    effective_effect = ToolEffect.WRITE if resolved_catalog.effect == ToolEffect.WRITE else row.effect
    stored = parse_stored_mcp_policy(row.approval_policy)
    resolved_live_tier = str(live_scope_tier) if (live_scope_tier is not _UNSET and live_scope_tier is not None) else None
    if stored.scope_access_tier is not None or resolved_live_tier is not None:
        effective_scope_tier: str | None = narrow_access_tier(stored.scope_access_tier, resolved_live_tier)
    else:
        effective_scope_tier = None
    policy = mcp_approval_policy(
        resolved_connection,
        effect=effective_effect,
        actor_id=conn_actor,
        binding_approval_mode=stored.binding_mode,
        scope_access_tier=effective_scope_tier,
        require_all=bool(active_run and active_run.require_mcp_approval),
        settings=settings,
    )
    if (not stored.write_blocked and policy["write_blocked"]) or (row.requires_approval is False and policy["requires_approval"]):
        raise CustomException(status_code=409, custom_code=10005, detail="MCP 审批策略已收紧，请重新提交运行")
    return ResolvedRunMcpTool(
        row=row,
        connection=resolved_connection,
        input_schema=dict(resolved_catalog.input_schema) if isinstance(resolved_catalog.input_schema, dict) else {},
    )


async def load_run_mcp_tools(
    db: AsyncSession,
    run_id: str,
    actor_id: int,
    *,
    run: AgentRun | None = None,
    settings: McpSettings | None = None,
    live_scope_tier: str | None = None,
) -> list[ResolvedRunMcpTool]:
    rows = list((await db.scalars(select(RunMcpTool).where(RunMcpTool.run_id == run_id).order_by(RunMcpTool.id))).all())
    if not rows:
        return []
    active_run = run if run is not None else await db.get(AgentRun, run_id)
    conn_ids = [row.connection_id for row in rows]
    if active_run is not None and (active_run.credential_actor_id is not None or active_run.triggered_by_user_id is not None):
        delegator_id, caller_id = resolve_mcp_actors(
            owner_id=active_run.owner_id,
            credential_actor_id=active_run.credential_actor_id,
            triggered_by_user_id=active_run.triggered_by_user_id,
        )
        preload_actor_ids: tuple[int, ...] = (delegator_id, caller_id, actor_id)
    else:
        preload_actor_ids = (actor_id,)
    connections_by_id, shares_by_pair = await _load_connections_and_actor_shares(db, conn_ids, preload_actor_ids)
    catalog_rows = (await db.scalars(select(McpConnectionTool).where(McpConnectionTool.connection_id.in_(list(dict.fromkeys(conn_ids)))))).all()
    catalog_by_id = {tool.id: tool for tool in catalog_rows}
    catalog_by_pair = {(tool.connection_id, tool.remote_name): tool for tool in catalog_rows}
    resolved_tools: list[ResolvedRunMcpTool] = []
    for row in rows:
        conn = connections_by_id.get(row.connection_id)
        conn_actor = _resolve_run_conn_actor(active_run, conn, actor_id) if conn is not None else actor_id
        catalog_tool = (
            catalog_by_id.get(row.connection_tool_id)
            if row.connection_tool_id is not None
            else catalog_by_pair.get((row.connection_id, row.remote_name))
        )
        resolved_tools.append(
            await _validate_run_mcp_tool(
                db,
                row,
                actor_id,
                run=active_run,
                settings=settings,
                connection=conn,
                share=shares_by_pair.get((row.connection_id, conn_actor)),
                catalog_tool=catalog_tool,
                live_scope_tier=live_scope_tier,
            )
        )
    return resolved_tools


async def load_run_mcp_tool(
    db: AsyncSession,
    run_id: str,
    actor_id: int,
    connection_id: int,
    remote_name: str,
    *,
    run: AgentRun | None = None,
    settings: McpSettings | None = None,
    live_scope_tier: str | None = None,
) -> ResolvedRunMcpTool:
    row = await db.scalar(
        select(RunMcpTool).where(
            RunMcpTool.run_id == run_id,
            RunMcpTool.connection_id == connection_id,
            RunMcpTool.remote_name == remote_name,
        )
    )
    if row is None:
        raise CustomException(status_code=409, custom_code=10005, detail="MCP 工具授权已失效")
    return await _validate_run_mcp_tool(db, row, actor_id, run=run, settings=settings, live_scope_tier=live_scope_tier)


async def has_non_public_shared_run_mcp_connection(db: AsyncSession, run_id: str) -> bool:
    conns = (
        await db.scalars(
            select(McpConnection)
            .join(RunMcpTool, RunMcpTool.connection_id == McpConnection.id)
            .where(RunMcpTool.run_id == run_id, RunMcpTool.is_deleted == 0)
        )
    ).all()
    return any(is_personal_mcp_connection(conn) for conn in conns)
