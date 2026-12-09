import hashlib
import hmac
import json
import re
from collections.abc import Set as AbstractSet
from urllib.parse import urlsplit
from uuid import NAMESPACE_URL, uuid5

from sqlalchemy import select, update
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.custom_exception import CustomException
from app.core.enums.artifact import ArtifactState
from app.core.enums.mcp import SessionApprovalMode, SessionApprovalScope
from app.core.enums.run import InterruptDecision, InterruptKind, InterruptState, RunCallFailure, RunCallKind, RunEventType
from app.core.enums.tool import ToolApprovalMode
from app.core.settings import McpSettings
from app.models.artifact import Artifact
from app.models.base import shanghai_now
from app.models.mcp import McpConnection, RunMcpTool
from app.models.run import AgentRun, AgentRunEvent, RunInterrupt
from app.models.session import AgentSession
from app.models.skill import RunSkill, Skill, SkillScript
from app.models.tool import RunTool, UserTool, UserToolVersion
from app.services.auth.identity import audit
from app.services.mcp.agent_binding import mcp_model_tool_name
from app.services.mcp.policy import mcp_approval_policy
from app.services.runs.events import append_tool_event
from app.services.runs.interrupts import register_interrupt_handler
from app.services.runs.lifecycle import RunConflictError, allocate_event_sequences
from app.services.tools.definitions import model_tool_name, tool_display_name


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


def approval_preview(arguments: dict) -> dict:
    preview = {}
    for key, value in arguments.items():
        if key in {"count", "limit", "quantity", "offset", "page"} and type(value) is int and 0 <= value <= 1_000_000:
            preview[key] = value
        elif key in {"id", "order_id", "project_id", "record_id", "ticket_id", "artifact_id"} and isinstance(value, (str, int)):
            text = str(value)
            if re.fullmatch(r"[a-zA-Z0-9_-]{1,64}", text):
                preview[key] = text
        elif key in {"ids", "order_ids", "record_ids"} and isinstance(value, list):
            preview[f"{key}_count"] = len(value)
        elif key == "url" and isinstance(value, str):
            try:
                parts = urlsplit(value)
                if parts.scheme in {"http", "https"} and parts.hostname:
                    preview["target_host"] = parts.hostname[:128]
            except ValueError:
                pass
    return preview


async def bind_actions(
    db: AsyncSession,
    run_id: str,
    checkpoint_id: str,
    actions: list[dict],
    *,
    secret_key: str = "change-me",
) -> list[dict]:
    script_rows = (
        await db.execute(
            select(UserTool, UserToolVersion)
            .join(RunTool, RunTool.tool_id == UserTool.id)
            .join(UserToolVersion, (UserToolVersion.tool_id == UserTool.id) & (UserToolVersion.version == RunTool.tool_version))
            .where(RunTool.run_id == run_id)
        )
    ).all()
    script_tools = {model_tool_name(tool): (tool, version) for tool, version in script_rows}
    skill_scripts: dict[tuple[int, str], str] = {}
    if any(tool.skill_id is not None for tool, _ in script_rows):
        skill_bindings = (
            await db.execute(
                select(SkillScript, Skill, RunSkill)
                .join(Skill, Skill.id == SkillScript.skill_id)
                .join(RunSkill, RunSkill.skill_id == Skill.id)
                .where(RunSkill.run_id == run_id)
            )
        ).all()
        for script, skill, fixed in skill_bindings:
            skill_scripts[(script.tool_id, script.package_hash)] = f"{skill.name}@v{fixed.skill_version} / {script.path}"
    mcp_rows = list((await db.scalars(select(RunMcpTool).where(RunMcpTool.run_id == run_id))).all())
    mcp_tools = {mcp_model_tool_name(row.connection_id, row.remote_name): row for row in mcp_rows}
    bound = []
    for index, action in enumerate(actions):
        item = dict(action)
        script_match = script_tools.get(action["name"])
        mcp_match = mcp_tools.get(action["name"])
        if script_match:
            tool, version = script_match
            item["tool_id"] = tool.id
            item["tool_version"] = version.version
            item["content_hash"] = version.content_hash
            skill_label = skill_scripts.get((tool.id, version.content_hash))
            if skill_label is not None:
                item["call_kind"] = RunCallKind.SKILL.value
                item["display_name"] = skill_label
            else:
                item["call_kind"] = RunCallKind.TOOL.value
                item["display_name"] = tool_display_name(tool)
        elif mcp_match:
            item["connection_id"] = mcp_match.connection_id
            item["remote_name"] = mcp_match.remote_name
            item["call_kind"] = RunCallKind.MCP.value
            item["display_name"] = mcp_match.display_name
        identity = json.dumps(
            [
                run_id,
                checkpoint_id,
                index,
                {key: value for key, value in item.items() if key not in {"preview", "action_id", "call_kind", "display_name"}},
            ],
            sort_keys=True,
        )
        item["action_id"] = hmac.new(secret_key.encode(), identity.encode(), hashlib.sha256).hexdigest()
        bound.append(item)
    return bound


async def _denial_context(db: AsyncSession, run_id: str):
    interrupts = (
        await db.scalars(
            select(RunInterrupt).where(
                RunInterrupt.run_id == run_id,
                RunInterrupt.kind == InterruptKind.TOOL_APPROVAL,
                RunInterrupt.state == InterruptState.RESOLVED,
            ),
        )
    ).all()
    denied = [
        action
        for item in interrupts
        for action, decision in zip((item.payload or {}).get("actions") or [], (item.resolution or {}).get("decisions") or [], strict=True)
        if decision == "reject"
    ]
    mcp_map: dict[str, RunMcpTool] = {}
    if denied:
        mcp_rows = list((await db.scalars(select(RunMcpTool).where(RunMcpTool.run_id == run_id))).all())
        mcp_map = {mcp_model_tool_name(row.connection_id, row.remote_name): row for row in mcp_rows}
    return interrupts, denied, mcp_map


def _is_denied(name: str, denied: list[dict], mcp_map: dict[str, RunMcpTool]) -> bool:
    if any(action["name"] == name for action in denied):
        return True
    candidate = mcp_map.get(name)
    if not denied or candidate is None:
        return False
    if candidate.effect == "write":
        return True
    return any(
        action.get("remote_name") == candidate.remote_name and action.get("connection_id") == candidate.connection_id
        for action in denied
    )


async def denied_tool_names(db: AsyncSession, run_id: str, names) -> set[str]:
    _, denied, mcp_map = await _denial_context(db, run_id)
    return {name for name in names if _is_denied(name, denied, mcp_map)}


async def denied_in_run(
    db: AsyncSession,
    run_id: str,
    name: str,
    call_id: str,
    arguments: dict,
    *,
    secret_key: str = "change-me",
) -> bool:
    _, denied, mcp_map = await _denial_context(db, run_id)
    if _is_denied(name, denied, mcp_map):
        return True
    digest = hmac.new(
        secret_key.encode(),
        json.dumps(arguments, sort_keys=True, ensure_ascii=False, separators=(",", ":"), default=str).encode(),
        hashlib.sha256,
    ).hexdigest()
    return any(
        action.get("call_id") == call_id or (action.get("name") == name and action.get("arguments_hash") == digest)
        for action in denied
    )


def _approval_matches(actual: list[dict], saved: list[dict]) -> bool:
    return len(actual) == len(saved) and all(
        item.get("name") == item_saved.get("name")
        and item.get("arguments_hash") == item_saved.get("arguments_hash")
        and ("resource_id" not in item_saved or item.get("resource_id") == item_saved["resource_id"])
        and ("action_id" not in item_saved or item.get("action_id") == item_saved["action_id"])
        for item, item_saved in zip(actual, saved, strict=True)
    )


class ToolApprovalInterruptHandler:
    kind = InterruptKind.TOOL_APPROVAL

    async def prepare_payload(
        self,
        db: AsyncSession,
        run_id: str,
        checkpoint_id: str,
        raw_payload: dict,
        *,
        secret_key: str,
    ) -> dict:
        actions = await bind_actions(db, run_id, checkpoint_id, raw_payload.get("actions") or [], secret_key=secret_key)
        if not actions or len(actions) > 20:
            raise ValueError("无效的审批动作列表")
        return {"actions": actions}

    def event_details(self, interrupt_id: str, payload: dict, expires_at: str | None) -> dict:
        return {
            "version": 1,
            "kind": InterruptKind.TOOL_APPROVAL.value,
            "interrupt_id": interrupt_id,
            "expires_at": expires_at,
            "actions": payload.get("actions") or [],
        }

    async def enrich_output(
        self,
        db: AsyncSession,
        run: AgentRun,
        data: dict,
        owner_id: int,
        *,
        mcp_settings: McpSettings,
    ) -> dict:
        actions = list((data.get("payload") or {}).get("actions") or [])
        for scope in (SessionApprovalScope.TOOL, SessionApprovalScope.ALL):
            try:
                await prepare_session_grant(db, run, actions, scope, settings=mcp_settings)
            except ValueError:
                continue
            data["allowed_scopes"].append(scope)
        enriched_actions: list[dict] = []
        for action in actions:
            item = dict(action)
            resource_id = item.get("resource_id")
            if resource_id is not None:
                artifact = await db.get(Artifact, resource_id)
                if (
                    artifact is not None
                    and artifact.owner_id == owner_id
                    and artifact.state == ArtifactState.READY
                    and artifact.status == 1
                    and artifact.is_deleted == 0
                    and (artifact.expires_at is None or artifact.expires_at > shanghai_now(naive=True))
                ):
                    item["resource_name"] = artifact.filename
            enriched_actions.append(item)
        data["payload"] = {"actions": enriched_actions}
        return data

    async def validate_and_resolve(
        self,
        db: AsyncSession,
        run: AgentRun,
        interrupt: RunInterrupt,
        decision: str,
        *,
        decisions: list[dict] | None,
        answer: dict | None,
        scope: SessionApprovalScope,
        mcp_settings: McpSettings,
    ) -> tuple[InterruptState, dict, dict, bool]:
        if decision == InterruptDecision.ANSWER or answer is not None:
            raise ValueError("工具审批不支持提交提问回答")
        if scope != SessionApprovalScope.ONCE and decision != InterruptDecision.APPROVE:
            raise ValueError("会话放行只能附带在明确批准本次全部动作的决定中")
        actions = list((interrupt.payload or {}).get("actions") or [])
        if decision == InterruptDecision.RESOLVE:
            if (
                not isinstance(decisions, list)
                or len(decisions) != len(actions)
                or any(
                    not isinstance(item, dict)
                    or set(item) != {"action_id", "decision"}
                    or item["action_id"] != action.get("action_id")
                    or not item["action_id"]
                    or item["decision"] not in {"approve", "reject", "stop"}
                    for item, action in zip(decisions, actions, strict=True)
                )
            ):
                raise ValueError("逐项决定必须完整且按动作 ID 与顺序绑定")
            resolved = [item["decision"] for item in decisions]
        else:
            if decisions is not None:
                raise ValueError("只有 resolve 可以携带逐项决定")
            resolved = ["approve" if decision == InterruptDecision.APPROVE else "reject"] * len(actions)
        stop = decision in {InterruptDecision.REJECT, InterruptDecision.STOP} or "stop" in resolved
        next_state = InterruptState.CANCELLED if stop else InterruptState.RESOLVED
        grant = await prepare_session_grant(db, run, actions, scope, settings=mcp_settings)
        resolution = {
            "decision": decision,
            "decisions": resolved,
            "scope": str(scope),
        }
        return next_state, resolution, grant, stop

    async def apply_resolution(self, db: AsyncSession, run: AgentRun, grant: dict) -> None:
        await save_session_grant(db, run, grant)

    async def verify_checkpoint(
        self,
        db: AsyncSession,
        run: AgentRun,
        interrupt: RunInterrupt,
        checkpoint_id: str,
        kind: InterruptKind,
        raw_payload: dict,
        *,
        interrupt_allowed_names: AbstractSet[str],
        secret_key: str,
    ) -> bool:
        if kind != InterruptKind.TOOL_APPROVAL:
            return False
        actions = await bind_actions(db, run.id, checkpoint_id, raw_payload.get("actions") or [], secret_key=secret_key)
        saved_actions = list((interrupt.payload or {}).get("actions") or [])
        return (
            checkpoint_id == run.checkpoint_id
            and interrupt.state == InterruptState.RESOLVED
            and _approval_matches(actions, saved_actions)
            and all(action["name"] in interrupt_allowed_names for action in actions)
        )

    async def before_resume(
        self,
        db: AsyncSession,
        run: AgentRun,
        interrupt: RunInterrupt,
        *,
        lease_token: str,
    ) -> None:
        actions = list((interrupt.payload or {}).get("actions") or [])
        decisions = list((interrupt.resolution or {}).get("decisions") or [])
        for index, (action, decision) in enumerate(zip(actions, decisions, strict=True)):
            if decision == "reject":
                raw_kind = action.get("call_kind")
                parsed_kind = RunCallKind(raw_kind) if raw_kind in set(RunCallKind) else None
                raw_display = action.get("display_name")
                display_name = raw_display if isinstance(raw_display, str) and raw_display else None
                await append_tool_event(
                    db,
                    run.id,
                    lease_token,
                    RunEventType.TOOL_FAILED,
                    str(uuid5(NAMESPACE_URL, f"{run.id}:{action.get('call_id', action.get('action_id', index))}")),
                    action["name"],
                    failure_code=RunCallFailure.USER_REJECTED,
                    call_kind=parsed_kind,
                    display_name=display_name,
                )


def register_tool_approval_interrupt_handler() -> None:
    register_interrupt_handler(ToolApprovalInterruptHandler())


register_tool_approval_interrupt_handler()
