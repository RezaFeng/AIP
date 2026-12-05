# -*- coding: utf-8 -*-
# @Time    : 2026-11-25 08:54:59
# @Author  : yangyuexiong
# @File    : session_approval.py

"""会话内 MCP 放行只绑定已授权工具版本，不能覆盖部署、Run 或共享约束。"""

from sqlalchemy import or_, select, update
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy.orm import aliased

from app.core.custom_exception import CustomException
from app.core.enums.run import ApprovalDecision, ApprovalState, RunEventType, RunState
from app.core.enums.tool import ToolCallability, ToolKind
from app.core.enums.mcp import SessionApprovalMode, SessionApprovalScope
from app.core.settings import McpSettings
from app.models.agent_run import AgentRun
from app.models.agent_run_event import AgentRunEvent
from app.models.agent_session import AgentSession
from app.models.base import shanghai_now
from app.models.run_approval import RunApproval
from app.models.tool import RunTool, UserTool, UserToolVersion
from app.services.identity import audit
from app.services.mcp_policy import tool_callability
from app.services.run_manager import (
    RunConflictError,
    allocate_event_sequences,
    get_owned_approval,
    get_owned_run,
    transition_run_state,
)
from app.services.tool_definitions import model_tool_name, tool_display_name


async def _tool_grant_token(
    db: AsyncSession,
    run: AgentRun,
    tool: UserTool,
    version: UserToolVersion,
    *,
    current_version: UserToolVersion | None = None,
    settings: McpSettings | None = None,
) -> dict | None:
    """计算单一工具在当前审批策略下是否满足会话放行并返回授权令牌。"""
    current = current_version
    if current is None:
        current = await db.scalar(select(UserToolVersion).where(UserToolVersion.tool_id == tool.id, UserToolVersion.version == tool.current_version))
    if current is None:
        return None
    decision = await tool_callability(db, tool, version, run.owner_id, policy_version=current, require_all=run.require_mcp_approval, settings=settings)
    if decision["status"] == ToolCallability.BLOCKED or decision["policy"]["constraints"] or decision["policy"]["source"] == "invalid_policy":
        return None
    return {
        "tool_id": tool.id,
        "tool_version": version.version,
        "content_hash": version.content_hash,
        "policy_version": current.version,
        "connection_id": version.mcp_connection_id,
        "connection_version": decision["policy"]["connection_policy_version"],
        "name": tool_display_name(tool),
    }


async def _candidates(db: AsyncSession, run: AgentRun, *, settings: McpSettings | None = None) -> dict[str, dict]:
    """从固定执行版本和当前审批配置单次关联生成可授予的所有者工具身份。"""
    active = settings or McpSettings()
    if run.require_mcp_approval or active.force_approval:
        return {}
    current_version = aliased(UserToolVersion)
    rows = (
        await db.execute(
            select(UserTool, UserToolVersion, current_version)
            .join(RunTool, RunTool.tool_id == UserTool.id)
            .join(UserToolVersion, (UserToolVersion.tool_id == UserTool.id) & (UserToolVersion.version == RunTool.tool_version))
            .join(current_version, (current_version.tool_id == UserTool.id) & (current_version.version == UserTool.current_version))
            .where(RunTool.run_id == run.id, UserTool.kind == ToolKind.MCP, UserTool.owner_id == run.owner_id),
        )
    ).all()
    result = {}
    for tool, version, latest in rows:
        token = await _tool_grant_token(db, run, tool, version, current_version=latest, settings=active)
        if token is not None:
            result[model_tool_name(tool)] = token
    return result


async def _active_session_policy(db: AsyncSession, run: AgentRun, *, settings: McpSettings | None = None) -> dict | None:
    """读取并校验当前运行关联会话的有效放行策略。"""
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
    """重新核对会话、工具及策略版本；旧放行不授予工具或凭据使用权。"""
    policy = await _active_session_policy(db, run, settings=settings)
    if policy is None:
        return {}
    saved = policy.get("tools", [])
    return {name: token for name, token in (await _candidates(db, run, settings=settings)).items() if token in saved}


async def is_session_tool_allowed(
    db: AsyncSession,
    run: AgentRun,
    tool: UserTool,
    version: UserToolVersion,
    *,
    settings: McpSettings | None = None,
) -> bool:
    """只针对单一已核对工具检查会话放行策略，避免重扫 Run 下所有绑定工具。"""
    active = settings or McpSettings()
    if run.require_mcp_approval or active.force_approval or tool.owner_id != run.owner_id:
        return False
    policy = await _active_session_policy(db, run, settings=active)
    if policy is None:
        return False
    token = await _tool_grant_token(db, run, tool, version, settings=active)
    return token is not None and token in policy.get("tools", [])


async def prepare_session_grant(
    db: AsyncSession,
    run: AgentRun,
    approval: RunApproval,
    scope: SessionApprovalScope,
    *,
    settings: McpSettings | None = None,
) -> dict:
    """审批之前验证可放行集合，混合内置动作、他人工具和硬约束均不扩大授权。"""
    if scope == SessionApprovalScope.ONCE:
        return {}
    active = settings or McpSettings()
    session = await db.get(AgentSession, run.session_id, populate_existing=True) if run.session_id else None
    if session is None or session.owner_id != run.owner_id or session.agent_id != run.agent_id or session.is_deleted != 0 or session.archived:
        raise ValueError("当前运行没有可授权的活动会话")
    if scope == SessionApprovalScope.ALL and not active.session_allow_all:
        raise ValueError("部署不允许本对话全部允许")
    candidates = await _candidates(db, run, settings=active)
    actions = approval.actions
    names = {action["name"] for action in actions}
    if not actions or any(
        action["name"] not in candidates
        or action.get("tool_id") != candidates[action["name"]]["tool_id"]
        or action.get("tool_version") != candidates[action["name"]]["tool_version"]
        or action.get("content_hash") != candidates[action["name"]]["content_hash"]
        for action in actions
    ):
        raise ValueError("本次审批含不可会话放行的工具或强制审批约束")
    if scope == SessionApprovalScope.TOOL and len(names) != 1:
        raise ValueError("本对话允许此工具仅接受同一工具的审批动作")
    selected = list(candidates.values()) if scope == SessionApprovalScope.ALL else [candidates[next(iter(names))]]
    existing = session.approval_policy or {}
    if existing.get("mode") == SessionApprovalMode.ALLOW_ALL and not active.session_allow_all:
        existing = {}
    merged = {item["tool_id"]: item for item in existing.get("tools", [])}
    merged.update({item["tool_id"]: item for item in selected})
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
    """同审批事务以独立版本写会话策略，并记录运行事件与身份审计。"""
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
                "tool_ids": [item["tool_id"] for item in grant["policy"]["tools"]],
                "policy_version": grant["version"] + 1,
            },
        )
    )
    audit(db, "session.approval_granted", actor_id=run.owner_id, target_id=run.agent_id, subject=run.session_id)


def session_policy_output(session: AgentSession, *, settings: McpSettings | None = None) -> dict:
    """输出不含连接参数、凭据或内部摘要的会话授权资料。"""
    active = settings or McpSettings()
    policy = session.approval_policy or {}
    return {
        "mode": policy.get("mode", SessionApprovalMode.ASK),
        "version": session.approval_policy_version,
        "tools": [
            {
                "tool_id": item["tool_id"],
                "tool_version": item["tool_version"],
                "name": item["name"],
            }
            for item in policy.get("tools", [])
        ],
        "allow_all_available": active.session_allow_all and not active.force_approval,
        "force_approval": active.force_approval,
    }


async def revoke_session_grants(db: AsyncSession, session: AgentSession, expected_version: int, tool_id: int | None = None) -> None:
    """按策略版本撤销全部或一个工具，撤销不修改已记录的单次审批结论。"""
    remaining = [item for item in (session.approval_policy or {}).get("tools", []) if item["tool_id"] != tool_id] if tool_id else []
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


async def decide_approval(
    db: AsyncSession,
    run_id: str,
    owner_id: int,
    decision: str,
    *,
    expected_approval_id: str | None = None,
    decisions: list[dict] | None = None,
    scope: SessionApprovalScope = SessionApprovalScope.ONCE,
    settings: McpSettings | None = None,
) -> RunApproval:
    """持久化逐项决定并协调同事务会话授权，旧版 reject 与显式 stop 都停止整轮。"""
    if decision not in set(ApprovalDecision):
        raise ValueError("无效的审批决定")
    scope = SessionApprovalScope(scope)
    if scope != SessionApprovalScope.ONCE and decision != ApprovalDecision.APPROVE:
        raise ValueError("会话放行只能附带在明确批准本次全部动作的决定中")
    run = await get_owned_run(db, run_id, owner_id)
    approval = await get_owned_approval(db, run_id, owner_id)
    if expected_approval_id is not None and approval.id != expected_approval_id:
        raise RunConflictError("审批请求已变化，请刷新后确认最新请求")
    if decision == ApprovalDecision.RESOLVE:
        if (
            not isinstance(decisions, list)
            or len(decisions) != len(approval.actions)
            or any(
                not isinstance(item, dict)
                or set(item) != {"action_id", "decision"}
                or item["action_id"] != action.get("action_id")
                or not item["action_id"]
                or item["decision"] not in {"approve", "reject", "stop"}
                for item, action in zip(decisions, approval.actions, strict=True)
            )
        ):
            raise ValueError("逐项决定必须完整且按动作 ID 与顺序绑定")
        resolved = [item["decision"] for item in decisions]
    else:
        if decisions is not None:
            raise ValueError("只有 resolve 可以携带逐项决定")
        resolved = ["approve" if decision == ApprovalDecision.APPROVE else "reject"] * len(approval.actions)
    stop = decision in {ApprovalDecision.REJECT, ApprovalDecision.STOP} or "stop" in resolved
    next_state = ApprovalState.REJECTED if stop else ApprovalState.APPROVED if all(item == "approve" for item in resolved) else ApprovalState.RESOLVED
    if approval.state != ApprovalState.PENDING:
        if approval.decision == decision and approval.decisions == resolved and approval.scope == scope:
            return approval
        if (
            scope == SessionApprovalScope.ONCE
            and approval.decision is None
            and approval.decisions is None
            and (
                decision == ApprovalDecision.APPROVE
                and approval.state == ApprovalState.APPROVED
                or decision == ApprovalDecision.REJECT
                and approval.state == ApprovalState.REJECTED
            )
        ):
            return approval
        raise RunConflictError("运行或审批状态已变化")
    now = shanghai_now(naive=True)
    if run.state != RunState.WAITING_FOR_APPROVAL or run.checkpoint_id != approval.checkpoint_id:
        raise RunConflictError("运行或审批状态已变化")
    if approval.expires_at is not None and approval.expires_at <= now:
        raise RunConflictError("审批请求已过期")
    grant = await prepare_session_grant(db, run, approval, scope, settings=settings)
    statement = (
        update(RunApproval)
        .where(
            RunApproval.id == approval.id,
            RunApproval.state == ApprovalState.PENDING,
            or_(RunApproval.expires_at.is_(None), RunApproval.expires_at > now),
        )
        .values(state=next_state, decision=decision, decisions=resolved, scope=scope, decided_by=owner_id, decided_at=now)
    )
    result = await db.execute(statement.execution_options(synchronize_session=False))
    if result.rowcount != 1:
        raise RunConflictError("审批请求已被处理")
    if grant:
        await save_session_grant(db, run, grant)
    if stop:
        await transition_run_state(db, run, RunState.CANCELLED, now=now, failure_code="approval_rejected")
    await db.refresh(approval)
    return approval
