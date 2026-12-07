# -*- coding: utf-8 -*-
"""统一运行中断策略注册表、持久化校验、恢复装配与 AG-UI 投影分发。"""

from collections.abc import Sequence
import hashlib
import hmac
import json
from typing import Any, Protocol
from uuid import NAMESPACE_URL, uuid5

from langchain_core.messages import AIMessage
from langchain_core.tools import BaseTool
from langgraph.types import Command
from sqlalchemy import or_, update
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.enums.artifact import ArtifactState
from app.core.enums.mcp import SessionApprovalScope
from app.core.enums.run import InterruptDecision, InterruptKind, InterruptState, RunCallFailure, RunEventType, RunState
from app.core.settings import McpSettings
from app.models.run import AgentRun
from app.models.artifact import Artifact
from app.models.base import shanghai_now
from app.models.run import RunInterrupt
from app.schemas.ask_user import AskUserQuestionIn, validate_ask_user_answer
from app.schemas.run import InterruptOut
from app.services.runtime.approval_policy import approval_preview, bind_actions
from app.services.runtime.hooks import iter_interrupt_persisted_listeners
from app.services.runtime.manager import (
    RunConflictError,
    append_tool_event,
    create_interrupt_request,
    get_owned_interrupt,
    get_owned_run,
    transition_run_state,
)
from app.services.sessions.approval import prepare_session_grant, save_session_grant


class InterruptHandler(Protocol):
    """单类运行中断的校验、输出、恢复与协议投影策略。"""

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
        tools: Sequence[BaseTool],
        interrupt_on: dict[str, bool],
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

    def build_resume_command(self, interrupt: RunInterrupt) -> Command: ...

    def project_ag_ui(self, interrupt_id: str, details: dict) -> dict: ...


def _approval_actions(snapshot: Any, *, secret_key: str) -> tuple[str | None, list[dict]]:
    """提取审批中断中的工具名和参数摘要，丢弃可能包含凭据的原始参数。"""
    actions: list[dict] = []
    graph_interrupt_ids: list[str] = []
    calls = next(
        (
            message.tool_calls
            for message in reversed((getattr(snapshot, "values", {}) or {}).get("messages", []))
            if isinstance(message, AIMessage) and message.tool_calls
        ),
        [],
    )
    used_calls: set[str] = set()
    for task in snapshot.tasks:
        for item in task.interrupts:
            value = item.value
            if not isinstance(value, dict) or not isinstance(value.get("action_requests"), list):
                raise ValueError("不支持的中断格式")
            if getattr(item, "id", None):
                graph_interrupt_ids.append(str(item.id))
            for action in value["action_requests"]:
                if not isinstance(action, dict) or not isinstance(action.get("name"), str) or not isinstance(action.get("args"), dict):
                    raise ValueError("不支持的审批动作格式")
                arguments = json.dumps(action["args"], sort_keys=True, ensure_ascii=False, separators=(",", ":"))
                digest = hmac.new(secret_key.encode(), arguments.encode(), hashlib.sha256).hexdigest()
                approved_action: dict[str, Any] = {
                    "name": action["name"],
                    "arguments_hash": digest,
                }
                preview = approval_preview(action["args"])
                if preview:
                    approved_action["preview"] = preview
                for call in calls:
                    if call["id"] not in used_calls and call["name"] == action["name"] and call["args"] == action["args"]:
                        approved_action["call_id"] = call["id"]
                        used_calls.add(call["id"])
                        break
                actions.append(approved_action)
    if not actions:
        raise ValueError("审批中断没有待审核动作")
    graph_interrupt_id = graph_interrupt_ids[0] if len(graph_interrupt_ids) == 1 else None
    return graph_interrupt_id, actions


def _approval_matches(actual: list[dict], saved: list[dict]) -> bool:
    """兼容仅保存摘要的旧记录，同时核对资源 ID 与动作 ID。"""
    return len(actual) == len(saved) and all(
        item.get("name") == item_saved.get("name")
        and item.get("arguments_hash") == item_saved.get("arguments_hash")
        and ("resource_id" not in item_saved or item.get("resource_id") == item_saved["resource_id"])
        and ("action_id" not in item_saved or item.get("action_id") == item_saved["action_id"])
        for item, item_saved in zip(actual, saved, strict=True)
    )


class ToolApprovalInterruptHandler:
    """工具调用审批中断策略。"""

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
        tools: Sequence[BaseTool],
        interrupt_on: dict[str, bool],
        secret_key: str,
    ) -> bool:
        if kind != InterruptKind.TOOL_APPROVAL:
            return False
        actions = await bind_actions(db, run.id, checkpoint_id, raw_payload.get("actions") or [], secret_key=secret_key)
        allowed_names = {tool.name for tool in tools if interrupt_on.get(tool.name)}
        saved_actions = list((interrupt.payload or {}).get("actions") or [])
        return (
            checkpoint_id == run.checkpoint_id
            and interrupt.state == InterruptState.RESOLVED
            and _approval_matches(actions, saved_actions)
            and all(action["name"] in allowed_names for action in actions)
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

    def build_resume_command(self, interrupt: RunInterrupt) -> Command:
        actions = list((interrupt.payload or {}).get("actions") or [])
        decisions = list((interrupt.resolution or {}).get("decisions") or (["approve"] * len(actions)))
        return Command(
            resume={
                "decisions": [
                    {
                        "type": decision,
                        **(
                            {
                                "message": "用户拒绝了本次操作，工具未执行。继续整理已完成的结果；本轮禁止更换调用 ID、参数或等价工具绕过拒绝。",
                            }
                            if decision == "reject"
                            else {}
                        ),
                    }
                    for decision in decisions
                ],
            },
        )

    def project_ag_ui(self, interrupt_id: str, details: dict) -> dict:
        return {
            "id": interrupt_id,
            "reason": InterruptKind.TOOL_APPROVAL.value,
            "message": "工具调用需要你的确认",
            "metadata": {
                "kind": InterruptKind.TOOL_APPROVAL.value,
                "actions": details.get("actions", []),
                "expiresAt": details.get("expires_at"),
            },
        }


class UserQuestionInterruptHandler:
    """ask_user 结构化用户提问中断策略。"""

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
        tools: Sequence[BaseTool],
        interrupt_on: dict[str, bool],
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

    def build_resume_command(self, interrupt: RunInterrupt) -> Command:
        answer = (interrupt.resolution or {}).get("answer")
        if interrupt.graph_interrupt_id:
            return Command(resume={interrupt.graph_interrupt_id: answer})
        return Command(resume=answer)

    def project_ag_ui(self, interrupt_id: str, details: dict) -> dict:
        question = details.get("question")
        return {
            "id": interrupt_id,
            "reason": InterruptKind.USER_QUESTION.value,
            "message": (question or {}).get("question") or "请回答以下问题以继续",
            "metadata": {
                "kind": InterruptKind.USER_QUESTION.value,
                "question": question,
                "expiresAt": details.get("expires_at"),
            },
        }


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
        tools: Sequence[BaseTool],
        interrupt_on: dict[str, bool],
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

    def build_resume_command(self, interrupt: RunInterrupt) -> Command:
        results = (interrupt.resolution or {}).get("results") or []
        if interrupt.graph_interrupt_id:
            return Command(resume={interrupt.graph_interrupt_id: results})
        return Command(resume=results)

    def project_ag_ui(self, interrupt_id: str, details: dict) -> dict:
        return {
            "id": interrupt_id,
            "reason": InterruptKind.DELEGATION.value,
            "message": "正在等待协作成员完成交付",
            "metadata": {
                "kind": InterruptKind.DELEGATION.value,
                "childRunIds": details.get("child_run_ids", []),
            },
        }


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


def extract_graph_interrupt(snapshot: Any, *, secret_key: str = "change-me") -> tuple[InterruptKind, str | None, dict]:
    questions: list[tuple[str | None, dict]] = []
    delegations: list[tuple[str | None, dict]] = []
    has_actions = False
    for task in snapshot.tasks:
        for item in task.interrupts:
            value = item.value
            if isinstance(value, dict) and value.get("kind") == InterruptKind.USER_QUESTION:
                questions.append((getattr(item, "id", None), {k: v for k, v in value.items() if k != "kind"}))
            elif isinstance(value, dict) and value.get("kind") == InterruptKind.DELEGATION:
                delegations.append((getattr(item, "id", None), {k: v for k, v in value.items() if k != "kind"}))
            elif isinstance(value, dict) and isinstance(value.get("action_requests"), list):
                has_actions = True
            else:
                raise ValueError("不支持的中断格式")
    if delegations:
        if has_actions or questions or len(delegations) != 1:
            raise ValueError("不支持混合或多项委派中断")
        graph_interrupt_id, raw_delegation = delegations[0]
        return InterruptKind.DELEGATION, str(graph_interrupt_id) if graph_interrupt_id else None, raw_delegation
    if questions:
        if has_actions or len(questions) != 1:
            raise ValueError("不支持混合或多项提问中断")
        graph_interrupt_id, raw_question = questions[0]
        parsed = AskUserQuestionIn.model_validate(raw_question)
        return InterruptKind.USER_QUESTION, str(graph_interrupt_id) if graph_interrupt_id else None, parsed.model_dump(mode="json")
    graph_interrupt_id, actions = _approval_actions(snapshot, secret_key=secret_key)
    return InterruptKind.TOOL_APPROVAL, graph_interrupt_id, {"actions": actions}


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
    """按中断策略组装脱敏后的公开 InterruptOut 字典。"""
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
    """统一验证并原子落库用户对当前中断的处置决定。"""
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


def project_interrupt_event(interrupt_id: str, details: dict) -> dict:
    """将持久化中断状态事件详情投影为 AG-UI 标准 interrupt 条目。"""
    kind = details.get("kind", InterruptKind.TOOL_APPROVAL.value)
    return get_interrupt_handler(kind).project_ag_ui(interrupt_id, details)
