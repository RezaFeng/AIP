from collections.abc import Mapping, Sequence
from dataclasses import dataclass
import hashlib
import re
from typing import Any

from sqlalchemy import delete, select
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.custom_exception import CustomException
from app.core.enums.governance import GranteeType, ResourceType
from app.core.enums.mcp import McpSelectionMode, McpUserBindingMode
from app.core.enums.tool import ToolApprovalMode, ToolAuthOutcome, ToolEffect, narrow_access_tier
from app.core.settings import McpSettings
from app.core.tenant import require_current_tenant_id, system_cross_tenant_scope
from app.models.mcp import AgentMcpConnection, McpConnection, McpConnectionTool, McpUserCredential, RunMcpTool
from app.models.run import AgentRun
from app.services.auth.grants import GrantPrincipalContext, load_effective_grants, resolve_principal_context
from app.services.mcp.client import compute_mcp_schema_hash
from app.services.mcp.policy import (
    effective_mcp_actor_for_connection,
    evaluate_connection_tool_grants,
    filter_authorized_connection_tools_by_grants,
    filter_layered_mcp_grants,
    inspect_connection_validity,
    is_mcp_connection_published,
    is_per_user_identity_connection,
    is_personal_mcp_connection,
    mcp_approval_policy,
    parse_stored_mcp_policy,
    project_mcp_connection_for_consumer,
    resolve_mcp_actors,
)

_UNSET = object()
_AUTO_TENANT = object()


@dataclass(frozen=True, slots=True)
class ResolvedRunMcpTool:
    """校验通过后的运行态 MCP 工具解析结果（含从连接目录还原的入参 Schema 与授权事实）。"""

    row: RunMcpTool
    connection: McpConnection
    input_schema: dict[str, Any]
    grant_access_tier: str | None = None
    effective_effect: ToolEffect | None = None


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


async def agent_has_upstream_4a_mcp_connections(db: AsyncSession, agent_id: int) -> bool:
    """检查指定智能体是否绑定了任意已启用且使用 upstream_4a_token 透传模式的 MCP 连接。"""
    rows = (
        await db.scalars(
            select(McpConnection)
            .join(AgentMcpConnection, AgentMcpConnection.connection_id == McpConnection.id)
            .where(
                AgentMcpConnection.agent_id == agent_id,
                AgentMcpConnection.is_deleted == 0,
                McpConnection.is_deleted == 0,
                McpConnection.enabled.is_(True),
            )
        )
    ).all()
    return any(
        str((conn.config or {}).get("user_binding_mode") or "") == McpUserBindingMode.UPSTREAM_4A_TOKEN.value
        for conn in rows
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


async def inspect_mcp_connections_publish_state(
    db: AsyncSession,
    connection_ids: Sequence[int],
) -> dict[int, dict[str, Any]]:
    """供上层发布依赖检查读取 MCP 连接的启停、作用域、凭据共享与发布状态摘要（保持 app.models.mcp 封装边界）。"""
    unique_ids = list(dict.fromkeys(int(cid) for cid in connection_ids if isinstance(cid, int) and cid > 0))
    if not unique_ids:
        return {}
    rows = list((await db.scalars(select(McpConnection).where(McpConnection.id.in_(unique_ids)))).all())
    return {
        int(row.id): {
            "id": int(row.id),
            "name": row.name,
            "tenant_id": row.tenant_id,
            "enabled": bool(row.enabled),
            "is_deleted": int(row.is_deleted),
            "status": int(row.status),
            "version": int(row.version),
            "published_version": int(row.published_version) if row.published_version is not None else None,
            "has_published_snapshot": is_mcp_connection_published(row),
            "share_credentials": bool(row.share_credentials),
            "has_credentials": bool(row.encrypted_credentials),
            "is_per_user": is_per_user_identity_connection(row),
        }
        for row in rows
    }


async def replace_agent_mcp_connections(
    db: AsyncSession,
    agent_id: int,
    bindings: Sequence[dict],
    *,
    tenant_id: int | None | object = _AUTO_TENANT,
) -> None:
    async def _do_replace(explicit_tenant_id: int | None | object) -> None:
        await db.execute(delete(AgentMcpConnection).where(AgentMcpConnection.agent_id == agent_id))
        if bindings:
            rows = []
            for row in bindings:
                kwargs: dict[str, Any] = {"agent_id": agent_id, **row, "is_deleted": 0, "status": 1}
                if explicit_tenant_id is not _AUTO_TENANT:
                    kwargs["tenant_id"] = explicit_tenant_id
                rows.append(AgentMcpConnection(**kwargs))
            db.add_all(rows)

    if tenant_id is None:
        with system_cross_tenant_scope("replace_platform_agent_mcp_connections"):
            await _do_replace(None)
            await db.flush()
    else:
        await _do_replace(tenant_id)


_SHARED_GRANTEE_TYPES: frozenset[str] = frozenset(
    {
        GranteeType.TENANT.value,
        GranteeType.PLATFORM_ALL.value,
        GranteeType.COLLAB_SPACE.value,
    }
)


async def _load_connections_and_actor_grants(
    db: AsyncSession,
    connection_ids: Sequence[int],
    actor_ids: Sequence[int],
    *,
    principal_ctx_by_actor: dict[int, GrantPrincipalContext] | None = None,
    space_id: str | None = None,
    tenant_id: int | None = None,
) -> tuple[dict[int, McpConnection], dict[tuple[int, int], list[Any]], set[tuple[int, int]]]:
    """批量加载 MCP 连接、多主体统一授权记录与用户个人凭据集合（零 N+1）。"""
    unique_ids = list(dict.fromkeys(connection_ids))
    if not unique_ids:
        return {}, {}, set()
    connections = list((await db.scalars(select(McpConnection).where(McpConnection.id.in_(unique_ids)))).all())
    connections_by_id = {conn.id: conn for conn in connections}
    unique_actor_ids = list(dict.fromkeys(int(aid) for aid in actor_ids))
    grants_by_pair: dict[tuple[int, int], list[Any]] = {}
    resolved_tid = tenant_id if tenant_id is not None else require_current_tenant_id()
    for aid in unique_actor_ids:
        non_owned_ids = [conn.id for conn in connections if conn.owner_id != aid]
        if not non_owned_ids:
            continue
        ctx = (principal_ctx_by_actor or {}).get(aid)
        if ctx is None:
            ctx = await resolve_principal_context(
                db,
                tenant_id=resolved_tid,
                user_id=aid,
                space_id=space_id,
            )
        raw_grants_by_conn: dict[int, list[Any]] = {}
        effective_grants = await load_effective_grants(db, ctx, ResourceType.MCP_CONNECTION, non_owned_ids)
        for grant in effective_grants:
            raw_grants_by_conn.setdefault(int(grant.resource_id), []).append(grant)
        for cid, raw_grants in raw_grants_by_conn.items():
            conn_obj = connections_by_id.get(cid)
            if conn_obj is None:
                continue
            layered = await filter_layered_mcp_grants(db, ctx, conn_obj, raw_grants)
            if layered:
                grants_by_pair[(cid, aid)] = layered
    user_secret_rows = (
        await db.execute(
            select(McpUserCredential.connection_id, McpUserCredential.user_id).where(
                McpUserCredential.connection_id.in_(unique_ids),
                McpUserCredential.user_id.in_(unique_actor_ids),
                McpUserCredential.is_deleted == 0,
                McpUserCredential.status == 1,
                McpUserCredential.encrypted_user_credentials.is_not(None),
            )
        )
    ).all()
    user_secret_pairs = {(int(cid), int(uid)) for cid, uid in user_secret_rows}
    return connections_by_id, grants_by_pair, user_secret_pairs


async def _load_connections_and_grants(
    db: AsyncSession,
    connection_ids: list[int],
    actor_id: int,
    *,
    principal_ctx: GrantPrincipalContext | None = None,
    space_id: str | None = None,
    tenant_id: int | None = None,
) -> tuple[dict[int, McpConnection], dict[int, list[Any]], set[int]]:
    connections_by_id, grants_by_pair, user_secret_pairs = await _load_connections_and_actor_grants(
        db,
        connection_ids,
        (actor_id,),
        principal_ctx_by_actor=({actor_id: principal_ctx} if principal_ctx is not None else None),
        space_id=space_id,
        tenant_id=tenant_id,
    )
    grants_by_conn = {cid: grants for (cid, uid), grants in grants_by_pair.items() if uid == actor_id}
    user_secret_ids = {cid for cid, uid in user_secret_pairs if uid == actor_id}
    return connections_by_id, grants_by_conn, user_secret_ids


async def list_authorized_agent_mcp_summaries(
    db: AsyncSession,
    agent_ids: Sequence[int],
    actor_id: int,
    *,
    caller_actor_id: int | None = None,
    limit_per_agent: int = 16,
    principal_ctx: GrantPrincipalContext | None = None,
    space_id: str | None = None,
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
    connections_by_id, grants_by_pair, user_secret_pairs = await _load_connections_and_actor_grants(
        db,
        conn_ids,
        (actor_id, eff_caller_id),
        principal_ctx_by_actor=({actor_id: principal_ctx} if principal_ctx is not None else None),
        space_id=space_id,
    )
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
        raw_connection = connections_by_id.get(binding.connection_id)
        if inspect_connection_validity(raw_connection) is not None:
            continue
        assert raw_connection is not None
        conn_actor = eff_caller_id if is_per_user_identity_connection(raw_connection) else actor_id
        is_owner = raw_connection.owner_id == conn_actor
        if not is_owner:
            if not is_mcp_connection_published(raw_connection):
                continue
            connection = project_mcp_connection_for_consumer(raw_connection, is_owner=False)
            if inspect_connection_validity(connection) is not None:
                continue
            conn_actor = eff_caller_id if is_per_user_identity_connection(connection) else actor_id
            is_owner = connection.owner_id == conn_actor
            if is_owner:
                connection = raw_connection
        else:
            connection = raw_connection
        conn_grants = [] if is_owner else grants_by_pair.get((connection.id, conn_actor), [])
        if not is_owner and not conn_grants:
            continue
        authorized_pairs = filter_authorized_connection_tools_by_grants(
            catalog_by_conn.get(connection.id, []),
            connection=connection,
            actor_id=conn_actor,
            grants=conn_grants,
            has_user_secret=((connection.id, conn_actor) in user_secret_pairs),
            binding=binding,
        )
        bucket = summaries_by_agent.setdefault(binding.agent_id, [])
        for tool, decision in authorized_pairs:
            if not decision.get("allow_credentials"):
                continue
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
    *,
    principal_ctx: GrantPrincipalContext | None = None,
    space_id: str | None = None,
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

    connections_by_id, grants_by_conn, user_secret_ids = await _load_connections_and_grants(
        db,
        ordered_ids,
        actor_id,
        principal_ctx=principal_ctx,
        space_id=space_id,
    )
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
        raw_connection = connections_by_id.get(connection_id)
        invalidity = inspect_connection_validity(raw_connection)
        if invalidity is not None:
            raise CustomException(status_code=409, custom_code=10005, detail=f"MCP 连接 #{connection_id}：{invalidity.message}")
        assert raw_connection is not None
        is_owner = raw_connection.owner_id == actor_id
        if not is_owner:
            if not is_mcp_connection_published(raw_connection):
                raise CustomException(status_code=404, custom_code=10002, detail=f"MCP 连接 #{connection_id} 尚未发布或未授权")
            connection = project_mcp_connection_for_consumer(raw_connection, is_owner=False)
            proj_invalidity = inspect_connection_validity(connection)
            if proj_invalidity is not None:
                raise CustomException(status_code=409, custom_code=10005, detail=f"MCP 连接 #{connection_id}：{proj_invalidity.message}")
        else:
            connection = raw_connection
        conn_grants = [] if is_owner else grants_by_conn.get(connection_id, [])
        if not is_owner and not conn_grants:
            raise CustomException(status_code=404, custom_code=10002, detail=f"MCP 连接 #{connection_id} 未授权")
        has_user_secret = connection_id in user_secret_ids
        mode = item.get("selection_mode") or McpSelectionMode.ALL
        allowed_names = sorted(set(item.get("allowed_tool_names") or ())) if mode == McpSelectionMode.SELECTED else []
        if mode == McpSelectionMode.SELECTED:
            if not allowed_names:
                raise CustomException(status_code=400, custom_code=10005, detail="指定白名单模式至少需要选择一个工具")
            authorized_pairs = filter_authorized_connection_tools_by_grants(
                catalog_by_conn.get(connection_id, []),
                connection=connection,
                actor_id=actor_id,
                grants=conn_grants,
                has_user_secret=has_user_secret,
            )
            authorized_map = {tool.remote_name: decision for tool, decision in authorized_pairs}
            missing = [name for name in allowed_names if name not in authorized_map]
            if missing:
                raise CustomException(status_code=409, custom_code=10005, detail=f"连接 #{connection_id} 工具不可用或未授权：{', '.join(missing)}")
            if any(not authorized_map[name].get("allow_credentials") for name in allowed_names):
                raise CustomException(status_code=409, custom_code=10005, detail=f"MCP 连接 #{connection_id} 未授权借用凭据")
        else:
            probe = evaluate_connection_tool_grants(
                connection,
                tool_name="",
                actor_id=actor_id,
                grants=conn_grants,
                has_user_secret=has_user_secret,
            )
            if not is_owner and not probe.get("allow_credentials"):
                # 检查是否至少存在一条可借用凭据的授权策略
                any_cred = any(
                    bool((getattr(g, "policy_payload", None) or {}).get("allow_credentials", False))
                    for g in conn_grants
                )
                if connection.encrypted_credentials and not connection.share_credentials and not has_user_secret and not any_cred:
                    raise CustomException(status_code=409, custom_code=10005, detail=f"MCP 连接 #{connection_id} 未授权借用凭据")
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
    read_only_only: bool = False,
    principal_ctx: GrantPrincipalContext | None = None,
    caller_actor_id: int | None = None,
    access_tier: str | None = None,
    graceful_degrade: bool = False,
    public_shared_only: bool = False,
    override_bindings: Sequence[Mapping[str, Any]] | None = None,
) -> list[RunMcpTool]:
    if override_bindings is not None:
        bindings = [
            AgentMcpConnection(
                agent_id=agent_id,
                connection_id=int(row["connection_id"]),
                selection_mode=str(row.get("selection_mode") or McpSelectionMode.ALL),
                allowed_tool_names=list(row.get("allowed_tool_names") or ()),
                approval_mode=str(row.get("approval_mode") or ToolApprovalMode.INHERIT),
                is_deleted=0,
                status=1,
            )
            for row in override_bindings
            if isinstance(row.get("connection_id"), int) and int(row["connection_id"]) > 0
        ]
    else:
        bindings = await agent_mcp_connections(db, agent_id)
    if not bindings:
        return []
    run = await db.get(AgentRun, run_id)
    require_all = bool(run and run.require_mcp_approval)
    space_id = run.space_id if run is not None else None
    tenant_id = int(run.tenant_id) if run is not None else require_current_tenant_id()
    delegator_id = actor_id
    if caller_actor_id is not None:
        eff_caller_id = caller_actor_id
    elif run is not None and (run.triggered_by_user_id is not None or run.credential_actor_id is not None):
        eff_caller_id = int(run.triggered_by_user_id or run.owner_id)
    else:
        eff_caller_id = actor_id
    conn_ids = [binding.connection_id for binding in bindings]
    connections_by_id, grants_by_pair, user_secret_pairs = await _load_connections_and_actor_grants(
        db,
        conn_ids,
        (delegator_id, eff_caller_id),
        principal_ctx_by_actor=({delegator_id: principal_ctx} if principal_ctx is not None else None),
        space_id=space_id,
        tenant_id=tenant_id,
    )
    shared_grants_by_conn: dict[int, list[Any]] = {}
    if public_shared_only and conn_ids:
        anon_ctx = GrantPrincipalContext(tenant_id=tenant_id, user_id=0, space_id=space_id)
        raw_shared: dict[int, list[Any]] = {}
        for g in await load_effective_grants(db, anon_ctx, ResourceType.MCP_CONNECTION, conn_ids):
            if g.grantee_type in _SHARED_GRANTEE_TYPES:
                raw_shared.setdefault(int(g.resource_id), []).append(g)
        for cid, rlist in raw_shared.items():
            conn_obj = connections_by_id.get(cid)
            if conn_obj is not None:
                layered = await filter_layered_mcp_grants(db, anon_ctx, conn_obj, rlist)
                if layered:
                    shared_grants_by_conn[cid] = layered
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
        raw_connection = connections_by_id.get(binding.connection_id)
        invalidity = inspect_connection_validity(raw_connection)
        if invalidity is not None:
            if graceful_degrade:
                continue
            raise CustomException(status_code=409, custom_code=10005, detail=f"MCP 连接 #{binding.connection_id}：{invalidity.message}")
        assert raw_connection is not None
        initial_per_user = is_per_user_identity_connection(raw_connection)
        initial_actor = eff_caller_id if initial_per_user else delegator_id
        allow_skip_unpublished = graceful_degrade or public_shared_only or (initial_per_user and eff_caller_id != delegator_id)
        if raw_connection.owner_id != initial_actor:
            if not is_mcp_connection_published(raw_connection):
                if allow_skip_unpublished:
                    continue
                raise CustomException(status_code=409, custom_code=10005, detail=f"MCP 连接 #{raw_connection.id} 尚未发布")
            connection = project_mcp_connection_for_consumer(raw_connection, is_owner=False)
            proj_invalidity = inspect_connection_validity(connection)
            if proj_invalidity is not None:
                if allow_skip_unpublished:
                    continue
                raise CustomException(status_code=409, custom_code=10005, detail=f"MCP 连接 #{binding.connection_id}：{proj_invalidity.message}")
        else:
            connection = raw_connection
        per_user = is_per_user_identity_connection(connection)
        conn_actor = eff_caller_id if per_user else delegator_id
        is_owner = connection.owner_id == conn_actor
        if is_owner and connection is not raw_connection:
            connection = raw_connection
        conn_grants = [] if is_owner else grants_by_pair.get((connection.id, conn_actor), [])
        has_user_secret = (connection.id, conn_actor) in user_secret_pairs
        if public_shared_only:
            if per_user:
                if not is_owner and not conn_grants:
                    continue
                selected_pairs = filter_authorized_connection_tools_by_grants(
                    catalog_by_conn.get(connection.id, []),
                    connection=connection,
                    actor_id=conn_actor,
                    grants=conn_grants,
                    has_user_secret=has_user_secret,
                    binding=binding,
                )
            else:
                shared_grants = shared_grants_by_conn.get(connection.id, [])
                if not shared_grants or is_personal_mcp_connection(connection):
                    continue
                selected_pairs = filter_authorized_connection_tools_by_grants(
                    catalog_by_conn.get(connection.id, []),
                    connection=connection,
                    actor_id=0,
                    grants=shared_grants,
                    has_user_secret=False,
                    binding=binding,
                )
        else:
            delegated_caller_mismatch = per_user and (eff_caller_id != delegator_id)
            allow_skip = graceful_degrade or delegated_caller_mismatch
            if not is_owner and not conn_grants:
                if allow_skip:
                    continue
                raise CustomException(status_code=409, custom_code=10005, detail=f"MCP 连接 #{connection.id} 未授权，请所有者共享后重试")
            selected_pairs = filter_authorized_connection_tools_by_grants(
                catalog_by_conn.get(connection.id, []),
                connection=connection,
                actor_id=conn_actor,
                grants=conn_grants,
                has_user_secret=has_user_secret,
                binding=binding,
            )
            if not is_owner and selected_pairs and all(not decision.get("allow_credentials") for _, decision in selected_pairs):
                if allow_skip:
                    continue
                raise CustomException(status_code=409, custom_code=10005, detail=f"MCP 连接 #{connection.id} 未授权借用凭据")
            if not is_owner and not selected_pairs and catalog_by_conn.get(connection.id):
                if binding.selection_mode == McpSelectionMode.ALL:
                    probe = evaluate_connection_tool_grants(
                        connection,
                        tool_name=catalog_by_conn[connection.id][0].remote_name,
                        actor_id=conn_actor,
                        grants=conn_grants,
                        has_user_secret=has_user_secret,
                    )
                    if probe.get("allowed") and not probe.get("allow_credentials"):
                        if allow_skip:
                            continue
                        raise CustomException(status_code=409, custom_code=10005, detail=f"MCP 连接 #{connection.id} 未授权借用凭据")
            if not allow_skip and binding.selection_mode == McpSelectionMode.SELECTED:
                selected_names = {item.remote_name for item, decision in selected_pairs if decision.get("allow_credentials")}
                missing = [name for name in (binding.allowed_tool_names or ()) if name not in selected_names]
                if missing:
                    raise CustomException(status_code=409, custom_code=10005, detail=f"连接 {connection.name} 的工具已失效或未同步：{', '.join(missing)}")
        for tool, decision in selected_pairs:
            if not decision.get("allow_credentials"):
                continue
            if read_only_only and tool.effect != ToolEffect.READ:
                continue
            policy = mcp_approval_policy(
                connection,
                effect=tool.effect,
                actor_id=conn_actor,
                binding_approval_mode=binding.approval_mode,
                grant_access_tier=decision.get("grant_access_tier"),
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
    space_id: str | None = None,
    tenant_id: int | None = None,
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
            await validate_agent_mcp_connections(db, raw_selections, delegator_id, space_id=space_id)
        except CustomException as exc:
            return str(exc.detail)
        return None

    conn_ids = [row.connection_id for row in bindings]
    conns = {c.id: c for c in (await db.scalars(select(McpConnection).where(McpConnection.id.in_(conn_ids)))).all()}
    resolved_tid = tenant_id if tenant_id is not None else require_current_tenant_id()
    anon_ctx = GrantPrincipalContext(tenant_id=resolved_tid, user_id=0, space_id=space_id)
    shared_conn_ids = {
        int(g.resource_id)
        for g in await load_effective_grants(db, anon_ctx, ResourceType.MCP_CONNECTION, conn_ids)
        if g.grantee_type in _SHARED_GRANTEE_TYPES
    }
    for row in bindings:
        conn = conns.get(row.connection_id)
        if inspect_connection_validity(conn) is not None:
            return "群助手绑定的部分 MCP 连接已停用或失效，请管理员在群助手设置中更新"
        assert conn is not None
        if not is_mcp_connection_published(conn):
            return "原凭据授权管理员已离开空间或已停用，受限 MCP 连接器已自动暂停，请现任群主或管理员重新保存授权"
        projected_conn = project_mcp_connection_for_consumer(conn, is_owner=False)
        if not (
            conn.id in shared_conn_ids
            and (
                is_per_user_identity_connection(projected_conn)
                or (not is_personal_mcp_connection(projected_conn) and (projected_conn.share_credentials or not projected_conn.encrypted_credentials))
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
    grants: Sequence[Any] | object = _UNSET,
    has_user_secret: bool | object = _UNSET,
    catalog_tool: McpConnectionTool | None | object = _UNSET,
    live_scope_tier: str | None | object = _UNSET,
    allow_policy_tightening: bool = False,
) -> ResolvedRunMcpTool:
    raw_connection: McpConnection | None = (
        await db.get(McpConnection, row.connection_id) if connection is _UNSET else (connection if isinstance(connection, McpConnection) else None)
    )
    invalidity = inspect_connection_validity(raw_connection)
    if invalidity is not None:
        raise CustomException(status_code=409, custom_code=10005, detail=invalidity.message)
    assert isinstance(raw_connection, McpConnection)
    active_run = run if run is not None else await db.get(AgentRun, row.run_id)
    conn_actor = _resolve_run_conn_actor(active_run, raw_connection, actor_id)
    is_owner = raw_connection.owner_id == conn_actor
    if is_owner:
        resolved_connection = raw_connection
        resolved_grants: Sequence[Any] = ()
    else:
        if not is_mcp_connection_published(raw_connection):
            raise CustomException(status_code=409, custom_code=10005, detail="MCP 连接已取消发布")
        resolved_connection = project_mcp_connection_for_consumer(raw_connection, is_owner=False)
        proj_invalidity = inspect_connection_validity(resolved_connection)
        if proj_invalidity is not None:
            raise CustomException(status_code=409, custom_code=10005, detail=proj_invalidity.message)
        conn_actor = _resolve_run_conn_actor(active_run, resolved_connection, actor_id)
        if resolved_connection.owner_id == conn_actor:
            is_owner = True
            resolved_connection = raw_connection
            resolved_grants = ()
        elif grants is _UNSET:
            ctx = await resolve_principal_context(
                db,
                tenant_id=int(getattr(active_run, "tenant_id", None) or require_current_tenant_id()),
                user_id=conn_actor,
                space_id=active_run.space_id if active_run is not None else None,
            )
            raw_grants = await load_effective_grants(db, ctx, ResourceType.MCP_CONNECTION, [resolved_connection.id])
            resolved_grants = await filter_layered_mcp_grants(db, ctx, raw_connection, raw_grants)
        else:
            resolved_grants = grants if isinstance(grants, Sequence) else ()
    if has_user_secret is _UNSET:
        cred_id = await db.scalar(
            select(McpUserCredential.id).where(
                McpUserCredential.connection_id == resolved_connection.id,
                McpUserCredential.user_id == conn_actor,
                McpUserCredential.is_deleted == 0,
                McpUserCredential.status == 1,
                McpUserCredential.encrypted_user_credentials.is_not(None),
            )
        )
        resolved_has_user_secret = cred_id is not None
    else:
        resolved_has_user_secret = bool(has_user_secret)
    decision = evaluate_connection_tool_grants(
        resolved_connection,
        tool_name=row.remote_name,
        actor_id=conn_actor,
        grants=resolved_grants,
        has_user_secret=resolved_has_user_secret,
    )
    if not decision.get("allowed"):
        raise CustomException(status_code=409, custom_code=10005, detail="MCP 工具授权已失效")
    if not decision.get("allow_credentials"):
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
        not isinstance(resolved_catalog, McpConnectionTool)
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
        grant_access_tier=decision.get("grant_access_tier"),
        scope_access_tier=effective_scope_tier,
        require_all=bool(active_run and active_run.require_mcp_approval),
        settings=settings,
    )
    if not allow_policy_tightening and (
        policy.get("source") == "invalid_policy"
        or (not stored.is_denied and policy.get("outcome") == ToolAuthOutcome.DENY.value)
        or (row.requires_approval is False and policy["requires_approval"])
    ):
        raise CustomException(status_code=409, custom_code=10005, detail="MCP 审批策略已收紧，请重新提交运行")
    return ResolvedRunMcpTool(
        row=row,
        connection=resolved_connection,
        input_schema=dict(resolved_catalog.input_schema) if isinstance(resolved_catalog.input_schema, dict) else {},
        grant_access_tier=decision.get("grant_access_tier"),
        effective_effect=ToolEffect(effective_effect),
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
    connections_by_id, grants_by_pair, user_secret_pairs = await _load_connections_and_actor_grants(
        db,
        conn_ids,
        preload_actor_ids,
        space_id=active_run.space_id if active_run is not None else None,
        tenant_id=int(active_run.tenant_id) if active_run is not None else None,
    )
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
                grants=grants_by_pair.get((row.connection_id, conn_actor), ()),
                has_user_secret=((row.connection_id, conn_actor) in user_secret_pairs),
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
    allow_policy_tightening: bool = False,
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
    return await _validate_run_mcp_tool(
        db,
        row,
        actor_id,
        run=run,
        settings=settings,
        live_scope_tier=live_scope_tier,
        allow_policy_tightening=allow_policy_tightening,
    )


async def has_non_public_shared_run_mcp_connection(db: AsyncSession, run_id: str) -> bool:
    conns = (
        await db.scalars(
            select(McpConnection)
            .join(RunMcpTool, RunMcpTool.connection_id == McpConnection.id)
            .where(RunMcpTool.run_id == run_id, RunMcpTool.is_deleted == 0)
        )
    ).all()
    return any(is_personal_mcp_connection(conn) for conn in conns)
