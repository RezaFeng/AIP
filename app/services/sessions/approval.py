from sqlalchemy import select, update
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.custom_exception import CustomException
from app.core.enums.mcp import SessionApprovalMode, SessionApprovalScope
from app.core.enums.run import RunEventType
from app.core.enums.tool import ToolApprovalMode
from app.core.settings import McpSettings
from app.models.mcp import McpConnection, RunMcpTool
from app.models.run import AgentRun, AgentRunEvent
from app.models.session import AgentSession
from app.services.auth.identity import audit
from app.services.mcp.agent_binding import mcp_model_tool_name
from app.services.mcp.policy import mcp_approval_policy
from app.services.runtime.manager import RunConflictError, allocate_event_sequences


def _mcp_grant_token(
    run: AgentRun,
    row: RunMcpTool,
    connection: McpConnection,
    *,
    settings: McpSettings | None = None,
) -> dict | None:
    if connection.owner_id != run.owner_id or not connection.enabled or connection.is_deleted != 0:
        return None
    binding_mode = (row.approval_policy or {}).get("mode") if (row.approval_policy or {}).get("source") == "agent" else ToolApprovalMode.INHERIT
    policy = mcp_approval_policy(
        connection,
        effect=row.effect,
        actor_id=run.owner_id,
        binding_approval_mode=binding_mode or ToolApprovalMode.INHERIT,
        require_all=run.require_mcp_approval,
        settings=settings,
    )
    if policy["constraints"] or policy["source"] == "invalid_policy":
        return None
    return {
        "connection_id": connection.id,
        "remote_name": row.remote_name,
        "connection_tool_id": row.connection_tool_id,
        "connection_version": connection.version,
        "name": row.display_name,
    }


async def _candidates(db: AsyncSession, run: AgentRun, *, settings: McpSettings | None = None) -> dict[str, dict]:
    active = settings or McpSettings()
    if run.require_mcp_approval or active.force_approval:
        return {}
    rows = (
        await db.execute(
            select(RunMcpTool, McpConnection)
            .join(McpConnection, McpConnection.id == RunMcpTool.connection_id)
            .where(RunMcpTool.run_id == run.id, McpConnection.owner_id == run.owner_id)
        )
    ).all()
    result = {}
    for row, connection in rows:
        token = _mcp_grant_token(run, row, connection, settings=active)
        if token is not None:
            result[mcp_model_tool_name(row.connection_id, row.remote_name)] = token
    return result


async def _active_session_policy(db: AsyncSession, run: AgentRun, *, settings: McpSettings | None = None) -> dict | None:
    active = settings or McpSettings()
    if run.session_id is None:
        return None
    session = await db.get(AgentSession, run.session_id, populate_existing=True)
    if session is None or session.owner_id != run.owner_id or session.agent_id != run.agent_id or session.is_deleted != 0 or session.archived:
        return None
    policy = session.approval_policy or {}
    if policy.get("mode") not in (SessionApprovalMode.ALLOW_TOOLS, SessionApprovalMode.ALLOW_ALL):
        return None
    if policy["mode"] == SessionApprovalMode.ALLOW_ALL and not active.session_allow_all:
        return None
    return policy


async def allowed_session_tools(db: AsyncSession, run: AgentRun, *, settings: McpSettings | None = None) -> dict[str, dict]:
    policy = await _active_session_policy(db, run, settings=settings)
    if policy is None:
        return {}
    saved = policy.get("tools", [])
    return {name: token for name, token in (await _candidates(db, run, settings=settings)).items() if token in saved}


async def is_session_mcp_tool_allowed(
    db: AsyncSession,
    run: AgentRun,
    row: RunMcpTool,
    connection: McpConnection,
    *,
    settings: McpSettings | None = None,
) -> bool:
    active = settings or McpSettings()
    if run.require_mcp_approval or active.force_approval or connection.owner_id != run.owner_id:
        return False
    policy = await _active_session_policy(db, run, settings=active)
    if policy is None:
        return False
    token = _mcp_grant_token(run, row, connection, settings=active)
    return token is not None and token in policy.get("tools", [])


async def prepare_session_grant(
    db: AsyncSession,
    run: AgentRun,
    actions: list[dict],
    scope: SessionApprovalScope,
    *,
    settings: McpSettings | None = None,
) -> dict:
    if scope == SessionApprovalScope.ONCE:
        return {}
    active = settings or McpSettings()
    session = await db.get(AgentSession, run.session_id, populate_existing=True) if run.session_id else None
    if session is None or session.owner_id != run.owner_id or session.agent_id != run.agent_id or session.is_deleted != 0 or session.archived:
        raise ValueError("当前运行没有可授权的活动会话")
    if scope == SessionApprovalScope.ALL and not active.session_allow_all:
        raise ValueError("部署不允许本对话全部允许")
    candidates = await _candidates(db, run, settings=active)
    names = {action["name"] for action in actions}
    if not actions or any(
        action["name"] not in candidates
        or action.get("connection_id") != candidates[action["name"]]["connection_id"]
        or action.get("remote_name") != candidates[action["name"]]["remote_name"]
        for action in actions
    ):
        raise ValueError("本次审批含不可会话放行的工具或强制审批约束")
    if scope == SessionApprovalScope.TOOL and len(names) != 1:
        raise ValueError("本对话允许此工具仅接受同一工具的审批动作")
    selected = list(candidates.values()) if scope == SessionApprovalScope.ALL else [candidates[next(iter(names))]]
    existing = session.approval_policy or {}
    if existing.get("mode") == SessionApprovalMode.ALLOW_ALL and not active.session_allow_all:
        existing = {}
    merged = {(item.get("connection_id"), item.get("remote_name")): item for item in existing.get("tools", [])}
    merged.update({(item["connection_id"], item["remote_name"]): item for item in selected})
    mode = (
        SessionApprovalMode.ALLOW_ALL
        if scope == SessionApprovalScope.ALL or existing.get("mode") == SessionApprovalMode.ALLOW_ALL
        else SessionApprovalMode.ALLOW_TOOLS
    )
    return {
        "session_id": session.id,
        "version": session.approval_policy_version,
        "policy": {
            "mode": mode,
            "tools": list(merged.values()),
        },
    }


async def save_session_grant(db: AsyncSession, run: AgentRun, grant: dict) -> None:
    result = await db.execute(
        update(AgentSession)
        .where(AgentSession.id == grant["session_id"], AgentSession.owner_id == run.owner_id, AgentSession.approval_policy_version == grant["version"])
        .values(approval_policy=grant["policy"], approval_policy_version=AgentSession.approval_policy_version + 1)
        .execution_options(synchronize_session=False),
    )
    if result.rowcount != 1:
        raise RunConflictError("会话放行策略已变化，请刷新后重试")
    seq = await allocate_event_sequences(db, run.id, 1)
    db.add(
        AgentRunEvent(
            run_id=run.id,
            sequence=seq,
            protocol_version=1,
            event_type=RunEventType.APPROVAL_POLICY_CHANGED,
            state=run.state,
            details={
                "mode": grant["policy"]["mode"],
                "tools": [f"{item['connection_id']}:{item['remote_name']}" for item in grant["policy"]["tools"]],
                "policy_version": grant["version"] + 1,
            },
        )
    )
    audit(db, "session.approval_policy_changed", actor_id=run.owner_id, target_id=None, subject=grant["session_id"])


def session_policy_output(session: AgentSession, *, settings: McpSettings | None = None) -> dict:
    active = settings or McpSettings()
    policy = session.approval_policy or {}
    return {
        "mode": policy.get("mode", SessionApprovalMode.ASK),
        "version": session.approval_policy_version,
        "tools": [
            {
                "tool_id": item.get("connection_tool_id") or item.get("tool_id"),
                "connection_id": item.get("connection_id"),
                "remote_name": item.get("remote_name"),
                "name": item.get("name") or item.get("remote_name") or "",
            }
            for item in policy.get("tools", [])
        ],
        "allow_all_available": active.session_allow_all and not active.force_approval,
        "force_approval": active.force_approval,
    }


async def revoke_session_grants(db: AsyncSession, session: AgentSession, expected_version: int, tool_id: int | None = None) -> None:
    remaining = (
        [item for item in (session.approval_policy or {}).get("tools", []) if (item.get("connection_tool_id") or item.get("tool_id")) != tool_id]
        if tool_id
        else []
    )
    policy = {
        "mode": (session.approval_policy or {}).get("mode", SessionApprovalMode.ALLOW_TOOLS) if remaining else SessionApprovalMode.ASK,
        "tools": remaining,
    }
    result = await db.execute(
        update(AgentSession)
        .where(AgentSession.id == session.id, AgentSession.owner_id == session.owner_id, AgentSession.approval_policy_version == expected_version)
        .values(approval_policy=policy, approval_policy_version=AgentSession.approval_policy_version + 1)
        .execution_options(synchronize_session=False),
    )
    if result.rowcount != 1:
        raise CustomException(status_code=409, custom_code=10005, detail="会话放行策略已变化，请刷新后重试")
    audit(db, "session.approval_revoked", actor_id=session.owner_id, target_id=session.agent_id, subject=session.id)
    await db.refresh(session)
