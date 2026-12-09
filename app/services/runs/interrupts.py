import hashlib
import hmac
import json
import re
from collections.abc import Set as AbstractSet
from typing import Protocol
from urllib.parse import urlsplit
from uuid import NAMESPACE_URL, uuid5

from sqlalchemy import or_, select, update
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.enums.artifact import ArtifactState
from app.core.enums.mcp import SessionApprovalScope
from app.core.enums.run import InterruptDecision, InterruptKind, InterruptState, RunCallFailure, RunEventType, RunState
from app.core.settings import McpSettings
from app.models.artifact import Artifact
from app.models.base import shanghai_now
from app.models.mcp import RunMcpTool
from app.models.run import AgentRun, RunInterrupt
from app.models.tool import RunTool, UserTool, UserToolVersion
from app.schemas.ask_user import AskUserQuestionIn, validate_ask_user_answer
from app.schemas.run import InterruptOut
from app.services.mcp.agent_binding import mcp_model_tool_name
from app.services.runs.events import append_tool_event
from app.services.runs.hooks import iter_interrupt_persisted_listeners
from app.services.runs.lifecycle import (
    RunConflictError,
    create_interrupt_request,
    get_owned_interrupt,
    get_owned_run,
    transition_run_state,
)
from app.services.tools.definitions import model_tool_name
from app.services.tools.session_grants import prepare_session_grant, save_session_grant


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
        elif mcp_match:
            item["connection_id"] = mcp_match.connection_id
            item["remote_name"] = mcp_match.remote_name
        identity = json.dumps(
            [run_id, checkpoint_id, index, {key: value for key, value in item.items() if key not in {"preview", "action_id"}}], sort_keys=True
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


class InterruptHandler(Protocol):
    kind: InterruptKind

    async def prepare_payload(
        self,
        db: AsyncSession,
        run_id: str,
        checkpoint_id: str,
        raw_payload: dict,
        *,
        secret_key: str,
    ) -> dict: ...

    def event_details(self, interrupt_id: str, payload: dict, expires_at: str | None) -> dict: ...

    async def enrich_output(
        self,
        db: AsyncSession,
        run: AgentRun,
        data: dict,
        owner_id: int,
        *,
        mcp_settings: McpSettings,
    ) -> dict: ...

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
    ) -> tuple[InterruptState, dict, dict, bool]: ...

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
    ) -> bool: ...

    async def before_resume(
        self,
        db: AsyncSession,
        run: AgentRun,
        interrupt: RunInterrupt,
        *,
        lease_token: str,
    ) -> None: ...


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
                await append_tool_event(
                    db,
                    run.id,
                    lease_token,
                    RunEventType.TOOL_FAILED,
                    str(uuid5(NAMESPACE_URL, f"{run.id}:{action.get('call_id', action.get('action_id', index))}")),
                    action["name"],
                    failure_code=RunCallFailure.USER_REJECTED,
                )


class UserQuestionInterruptHandler:
    kind = InterruptKind.USER_QUESTION

    async def prepare_payload(
        self,
        db: AsyncSession,
        run_id: str,
        checkpoint_id: str,
        raw_payload: dict,
        *,
        secret_key: str,
    ) -> dict:
        parsed = AskUserQuestionIn.model_validate(raw_payload)
        return {"question": parsed.model_dump(mode="json")}

    def event_details(self, interrupt_id: str, payload: dict, expires_at: str | None) -> dict:
        return {
            "version": 1,
            "kind": InterruptKind.USER_QUESTION.value,
            "interrupt_id": interrupt_id,
            "expires_at": expires_at,
            "question": payload.get("question"),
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
        data["allowed_scopes"] = [SessionApprovalScope.ONCE]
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
        if (
            scope != SessionApprovalScope.ONCE
            or decisions is not None
            or decision not in {InterruptDecision.ANSWER, InterruptDecision.STOP, InterruptDecision.REJECT}
        ):
            raise ValueError("提问中断仅支持提交回答或停止任务")
        stop = decision in {InterruptDecision.STOP, InterruptDecision.REJECT}
        if stop:
            if answer is not None:
                raise ValueError("停止提问不能附带回答")
            return InterruptState.CANCELLED, {"decision": decision, "scope": str(scope)}, {}, True
        question = (interrupt.payload or {}).get("question")
        normalized_answer = validate_ask_user_answer(question, answer)
        return InterruptState.RESOLVED, {"decision": decision, "answer": normalized_answer, "scope": str(scope)}, {}, False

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
        if kind != InterruptKind.USER_QUESTION:
            return False
        parsed = AskUserQuestionIn.model_validate(raw_payload)
        resolution = interrupt.resolution or {}
        return (
            checkpoint_id == run.checkpoint_id
            and interrupt.state == InterruptState.RESOLVED
            and isinstance(resolution.get("answer"), dict)
            and parsed.model_dump(mode="json") == (interrupt.payload or {}).get("question")
        )

    async def before_resume(
        self,
        db: AsyncSession,
        run: AgentRun,
        interrupt: RunInterrupt,
        *,
        lease_token: str,
    ) -> None:
        return None


class DelegationInterruptHandler:
    kind = InterruptKind.DELEGATION

    async def prepare_payload(
        self,
        db: AsyncSession,
        run_id: str,
        checkpoint_id: str,
        raw_payload: dict,
        *,
        secret_key: str,
    ) -> dict:
        thread_id = raw_payload.get("thread_id")
        turn = raw_payload.get("turn")
        child_run_ids = raw_payload.get("child_run_ids")
        if (
            not isinstance(thread_id, str)
            or not thread_id
            or type(turn) is not int
            or turn < 1
            or not isinstance(child_run_ids, list)
            or not child_run_ids
            or any(not isinstance(item, str) or not item for item in child_run_ids)
        ):
            raise ValueError("无效的委派中断载荷")
        return {
            "thread_id": thread_id,
            "turn": turn,
            "child_run_ids": list(dict.fromkeys(child_run_ids)),
        }

    def event_details(self, interrupt_id: str, payload: dict, expires_at: str | None) -> dict:
        return {
            "version": 1,
            "kind": InterruptKind.DELEGATION.value,
            "interrupt_id": interrupt_id,
            "expires_at": expires_at,
            "thread_id": payload.get("thread_id"),
            "turn": payload.get("turn"),
            "child_run_ids": payload.get("child_run_ids") or [],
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
        data["allowed_scopes"] = []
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
        raise ValueError("委派中断由成员运行完成后自动恢复，不支持人工提交")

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
        if kind != InterruptKind.DELEGATION:
            return False
        resolution = interrupt.resolution or {}
        saved = interrupt.payload or {}
        return (
            checkpoint_id == run.checkpoint_id
            and interrupt.state == InterruptState.RESOLVED
            and isinstance(resolution.get("results"), list)
            and raw_payload.get("thread_id") == saved.get("thread_id")
            and raw_payload.get("turn") == saved.get("turn")
            and raw_payload.get("child_run_ids") == saved.get("child_run_ids")
        )

    async def before_resume(
        self,
        db: AsyncSession,
        run: AgentRun,
        interrupt: RunInterrupt,
        *,
        lease_token: str,
    ) -> None:
        return None


_INTERRUPT_HANDLERS: dict[InterruptKind, InterruptHandler] = {}


def register_interrupt_handler(handler: InterruptHandler) -> None:
    _INTERRUPT_HANDLERS[handler.kind] = handler


def get_interrupt_handler(kind: str | InterruptKind) -> InterruptHandler:
    parsed = InterruptKind(kind)
    handler = _INTERRUPT_HANDLERS.get(parsed)
    if handler is None:
        raise ValueError(f"未注册的中断类型：{kind}")
    return handler


register_interrupt_handler(ToolApprovalInterruptHandler())
register_interrupt_handler(UserQuestionInterruptHandler())
register_interrupt_handler(DelegationInterruptHandler())


async def persist_interrupt(
    db: AsyncSession,
    run_id: str,
    lease_token: str,
    checkpoint_id: str,
    kind: InterruptKind,
    raw_payload: dict,
    *,
    graph_interrupt_id: str | None = None,
    secret_key: str = "change-me",
    ttl_seconds: int | None = None,
) -> RunInterrupt:
    handler = get_interrupt_handler(kind)
    payload = await handler.prepare_payload(db, run_id, checkpoint_id, raw_payload, secret_key=secret_key)
    created = await create_interrupt_request(
        db,
        run_id,
        lease_token,
        checkpoint_id,
        kind=kind,
        payload=payload,
        graph_interrupt_id=graph_interrupt_id,
        event_details_builder=handler.event_details,
        ttl_seconds=ttl_seconds,
    )
    for listener in iter_interrupt_persisted_listeners():
        await listener(db, created)
    return created


async def interrupt_output(
    db: AsyncSession,
    interrupt: RunInterrupt,
    owner_id: int,
    *,
    mcp_settings: McpSettings,
) -> dict:
    data = InterruptOut.model_validate(interrupt).model_dump(mode="json")
    run = await get_owned_run(db, interrupt.run_id, owner_id)
    handler = get_interrupt_handler(interrupt.kind)
    return await handler.enrich_output(db, run, data, owner_id, mcp_settings=mcp_settings)


async def resolve_interrupt(
    db: AsyncSession,
    run_id: str,
    owner_id: int,
    decision: str,
    *,
    expected_interrupt_id: str | None = None,
    decisions: list[dict] | None = None,
    answer: dict | None = None,
    scope: SessionApprovalScope = SessionApprovalScope.ONCE,
    settings: McpSettings | None = None,
) -> RunInterrupt:
    if decision not in set(InterruptDecision):
        raise ValueError("无效的中断决定")
    scope = SessionApprovalScope(scope)
    run = await get_owned_run(db, run_id, owner_id)
    interrupt = await get_owned_interrupt(db, run_id, owner_id)
    if expected_interrupt_id is not None and interrupt.id != expected_interrupt_id:
        raise RunConflictError("中断请求已变化，请刷新后确认最新请求")
    handler = get_interrupt_handler(interrupt.kind)
    active_mcp = settings or McpSettings()
    next_state, resolution, grant, cancel_run = await handler.validate_and_resolve(
        db,
        run,
        interrupt,
        decision,
        decisions=decisions,
        answer=answer,
        scope=scope,
        mcp_settings=active_mcp,
    )
    if interrupt.state != InterruptState.PENDING:
        if interrupt.resolution == resolution and interrupt.state == next_state:
            return interrupt
        raise RunConflictError("运行或中断状态已变化")
    now = shanghai_now(naive=True)
    if run.state != RunState.INTERRUPTED or run.checkpoint_id != interrupt.checkpoint_id:
        raise RunConflictError("运行或中断状态已变化")
    if interrupt.expires_at is not None and interrupt.expires_at <= now:
        raise RunConflictError("中断请求已过期")
    statement = (
        update(RunInterrupt)
        .where(
            RunInterrupt.id == interrupt.id,
            RunInterrupt.state == InterruptState.PENDING,
            or_(RunInterrupt.expires_at.is_(None), RunInterrupt.expires_at > now),
        )
        .values(state=next_state, resolution=resolution, resolved_by=owner_id, resolved_at=now)
    )
    result = await db.execute(statement.execution_options(synchronize_session=False))
    if result.rowcount != 1:
        raise RunConflictError("中断请求已被处理")
    if grant:
        await save_session_grant(db, run, grant)
    if cancel_run:
        await transition_run_state(db, run, RunState.CANCELLED, now=now, failure_code="interrupt_cancelled")
    await db.refresh(interrupt)
    return interrupt
