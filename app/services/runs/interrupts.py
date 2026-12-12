from collections.abc import Mapping, Set as AbstractSet
from typing import Any, Protocol

from pydantic import ValidationError
from pydantic_ai_harness.ask_user import (
    AskUserAnswer,
    AskUserRequest,
    AskUserResponse,
    Question,
    ask_user_result,
    check_response,
)
from sqlalchemy import or_, select, update
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.enums.run import InterruptDecision, InterruptKind, InterruptState, RunState
from app.core.enums.tool import SessionApprovalScope
from app.core.settings import RunRuntimeSettings
from app.models.base import shanghai_now
from app.models.run import AgentRun, RunInterrupt
from app.schemas.run import InterruptOut
from app.services.runs.hooks import iter_interrupt_persisted_listeners, iter_interrupt_resolved_listeners
from app.services.runs.lifecycle import (
    RunConflictError,
    RunNotFoundError,
    create_interrupt_request,
    get_accessible_run,
    queue_worker_wakeup,
    transition_run_state,
)


class InterruptHandler(Protocol):
    kind: InterruptKind

    async def prepare_payload(
        self,
        db: AsyncSession,
        run_id: str,
        checkpoint_id: str,
        raw_payload: dict,
    ) -> dict: ...

    def event_details(self, interrupt_id: str, payload: dict, expires_at: str | None) -> dict: ...

    async def enrich_output(
        self,
        db: AsyncSession,
        run: AgentRun,
        data: dict,
        owner_id: int,
        *,
        run_settings: RunRuntimeSettings,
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
        run_settings: RunRuntimeSettings,
    ) -> tuple[InterruptState, dict, dict, bool]: ...

    async def apply_resolution(self, db: AsyncSession, run: AgentRun, grant: dict) -> None: ...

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
    ) -> bool: ...

    async def before_resume(
        self,
        db: AsyncSession,
        run: AgentRun,
        interrupt: RunInterrupt,
        *,
        lease_token: str,
    ) -> None: ...


def _normalize_native_questions(raw_payload: Mapping[str, Any]) -> tuple[list[dict[str, Any]], dict[str, Any]]:
    """将原生 AskUser questions 列表（或兼容单题格式）统一规范化为原生 questions + 前端主展示 question。"""
    raw_questions = raw_payload.get("questions")
    if isinstance(raw_questions, list) and raw_questions:
        try:
            validated = [Question.model_validate(item) for item in raw_questions]
        except ValidationError as exc:
            raise ValueError("提问中断参数无效") from exc
    elif isinstance(raw_payload.get("question"), str):
        try:
            validated = [
                Question.model_validate(
                    {
                        "header": str(raw_payload.get("header") or "确认"),
                        "question": raw_payload["question"],
                        "options": raw_payload.get("options") or [],
                        "multi_select": bool(raw_payload.get("allow_multiple", raw_payload.get("multi_select", False))),
                    }
                )
            ]
        except ValidationError as exc:
            raise ValueError("提问中断参数无效") from exc
    else:
        raise ValueError("提问中断缺少有效的问题定义")
    dumped = [q.model_dump(mode="json") for q in validated]
    first = validated[0]
    compat_question = {
        "header": first.header,
        "question": first.question,
        "options": [{"label": opt.label, "description": opt.description} for opt in first.options],
        "allow_multiple": first.multi_select,
        "allow_custom": True,
        "custom_placeholder": None,
    }
    return dumped, compat_question


def build_native_ask_user_result(payload: Mapping[str, Any], resolution: Mapping[str, Any]) -> Any:
    """将已持久化的用户提问分辨率转换回原生 AskUserResult，注入 DeferredToolResults。"""
    dumped, _ = _normalize_native_questions(payload)
    questions = tuple(Question.model_validate(item) for item in dumped)
    request = AskUserRequest(questions=questions, id=str(payload.get("request_id") or "ask_user"))
    decision = str(resolution.get("decision") or "")
    if decision in {InterruptDecision.STOP, InterruptDecision.REJECT}:
        return ask_user_result(request, AskUserResponse(cancelled=True))
    raw_answer = resolution.get("answer")
    if not isinstance(raw_answer, Mapping):
        raise ValueError("缺少有效的提问回答")
    response = _parse_answer_to_response(questions, raw_answer)
    return ask_user_result(request, response)


def _parse_answer_to_response(questions: tuple[Question, ...], raw_answer: Mapping[str, Any]) -> AskUserResponse:
    raw_answers = raw_answer.get("answers")
    if isinstance(raw_answers, list) and raw_answers:
        parsed_items: list[AskUserAnswer] = []
        for entry in raw_answers:
            if not isinstance(entry, Mapping):
                raise ValueError("提问回答项格式无效")
            header = str(entry.get("header") or "").strip()
            selected = tuple(dict.fromkeys(str(v).strip() for v in (entry.get("selected") or ()) if str(v).strip()))
            custom = str(entry.get("custom_answer") or entry.get("custom_text") or "").strip() or None
            if selected:
                parsed_items.append(AskUserAnswer(header=header, selected=selected, note=(custom,) if custom else ()))
            else:
                parsed_items.append(AskUserAnswer(header=header, custom_answer=custom))
        response = AskUserResponse(answers=tuple(parsed_items))
        check_response(AskUserRequest(questions=questions), response)
        return response

    selected = tuple(dict.fromkeys(str(v).strip() for v in (raw_answer.get("selected") or ()) if str(v).strip()))
    custom_text = str(raw_answer.get("custom_text") or raw_answer.get("custom_answer") or "").strip() or None
    if not selected and custom_text is None:
        raise ValueError("请至少选择一个选项或填写补充说明")
    # 单题 UI（如 nashu-aip）回答首题；若存在多题，其余题沿用补充说明或首项避免阻塞。
    answers: list[AskUserAnswer] = []
    for idx, q in enumerate(questions):
        if idx == 0:
            if selected:
                answers.append(AskUserAnswer(header=q.header, selected=selected, note=(custom_text,) if custom_text else ()))
            else:
                answers.append(AskUserAnswer(header=q.header, custom_answer=custom_text))
        else:
            answers.append(AskUserAnswer(header=q.header, custom_answer=custom_text or "已同前项确认"))
    response = AskUserResponse(answers=tuple(answers))
    check_response(AskUserRequest(questions=questions), response)
    return response


class UserQuestionInterruptHandler:
    kind = InterruptKind.USER_QUESTION

    async def prepare_payload(
        self,
        db: AsyncSession,
        run_id: str,
        checkpoint_id: str,
        raw_payload: dict,
    ) -> dict:
        questions, compat_question = _normalize_native_questions(raw_payload)
        payload: dict[str, Any] = {"question": compat_question, "questions": questions}
        if isinstance(raw_payload.get("request_id"), str) and raw_payload["request_id"]:
            payload["request_id"] = raw_payload["request_id"]
        return payload

    def event_details(self, interrupt_id: str, payload: dict, expires_at: str | None) -> dict:
        return {
            "version": 1,
            "kind": InterruptKind.USER_QUESTION.value,
            "interrupt_id": interrupt_id,
            "expires_at": expires_at,
            "question": payload.get("question"),
            "questions": payload.get("questions"),
        }

    async def enrich_output(
        self,
        db: AsyncSession,
        run: AgentRun,
        data: dict,
        owner_id: int,
        *,
        run_settings: RunRuntimeSettings,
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
        run_settings: RunRuntimeSettings,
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
        if not isinstance(answer, dict):
            raise ValueError("提问回答格式无效")
        dumped, _ = _normalize_native_questions(interrupt.payload or {})
        questions = tuple(Question.model_validate(item) for item in dumped)
        _parse_answer_to_response(questions, answer)
        return InterruptState.RESOLVED, {"decision": decision, "answer": dict(answer), "scope": str(scope)}, {}, False

    async def apply_resolution(self, db: AsyncSession, run: AgentRun, grant: dict) -> None:
        return None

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
    ) -> bool:
        if kind != InterruptKind.USER_QUESTION:
            return False
        questions, _ = _normalize_native_questions(raw_payload)
        saved_questions, _ = _normalize_native_questions(interrupt.payload or {})
        resolution = interrupt.resolution or {}
        return (
            checkpoint_id == run.checkpoint_id
            and interrupt.state == InterruptState.RESOLVED
            and isinstance(resolution.get("answer"), dict)
            and questions == saved_questions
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
    ) -> dict:
        child_run_ids = raw_payload.get("child_run_ids")
        if (
            not isinstance(child_run_ids, list)
            or not child_run_ids
            or any(not isinstance(item, str) or not item for item in child_run_ids)
        ):
            raise ValueError("无效的委派中断载荷")
        wait_mode = raw_payload.get("wait_mode", "all")
        if wait_mode not in {"all", "any"}:
            raise ValueError("无效的委派等待模式")
        payload: dict = {"child_run_ids": list(dict.fromkeys(child_run_ids)), "wait_mode": wait_mode}
        tool_call_id = raw_payload.get("tool_call_id")
        if isinstance(tool_call_id, str) and tool_call_id:
            payload["tool_call_id"] = tool_call_id
        return payload

    def event_details(self, interrupt_id: str, payload: dict, expires_at: str | None) -> dict:
        return {
            "version": 1,
            "kind": InterruptKind.DELEGATION.value,
            "interrupt_id": interrupt_id,
            "expires_at": expires_at,
            "child_run_ids": payload.get("child_run_ids") or [],
            "wait_mode": payload.get("wait_mode", "all"),
        }

    async def enrich_output(
        self,
        db: AsyncSession,
        run: AgentRun,
        data: dict,
        owner_id: int,
        *,
        run_settings: RunRuntimeSettings,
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
        run_settings: RunRuntimeSettings,
    ) -> tuple[InterruptState, dict, dict, bool]:
        raise ValueError("委派中断由成员运行完成后自动恢复，不支持人工提交")

    async def apply_resolution(self, db: AsyncSession, run: AgentRun, grant: dict) -> None:
        return None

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
    ) -> bool:
        if kind != InterruptKind.DELEGATION:
            return False
        resolution = interrupt.resolution or {}
        saved = interrupt.payload or {}
        raw_ids = raw_payload.get("child_run_ids")
        normalized_ids = list(dict.fromkeys(raw_ids)) if isinstance(raw_ids, list) else []
        return (
            checkpoint_id == run.checkpoint_id
            and interrupt.state == InterruptState.RESOLVED
            and isinstance(resolution.get("results"), list)
            and normalized_ids == saved.get("child_run_ids")
            and raw_payload.get("wait_mode", "all") == saved.get("wait_mode", "all")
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
    ttl_seconds: int | None = None,
    run_settings: RunRuntimeSettings | None = None,
) -> RunInterrupt:
    handler = get_interrupt_handler(kind)
    payload = await handler.prepare_payload(db, run_id, checkpoint_id, raw_payload)
    had_prev = "_interrupt_run_settings" in db.info
    prev_settings = db.info.get("_interrupt_run_settings")
    if run_settings is not None:
        db.info["_interrupt_run_settings"] = run_settings
    try:
        created = await create_interrupt_request(
            db,
            run_id,
            lease_token,
            checkpoint_id,
            kind=kind,
            payload=payload,
            event_details_builder=handler.event_details,
            ttl_seconds=ttl_seconds,
        )
    finally:
        if had_prev:
            db.info["_interrupt_run_settings"] = prev_settings
        else:
            db.info.pop("_interrupt_run_settings", None)
    for listener in iter_interrupt_persisted_listeners():
        await listener(db, created)
    return created


async def interrupt_output(
    db: AsyncSession,
    interrupt: RunInterrupt,
    owner_id: int,
    *,
    run_settings: RunRuntimeSettings | None = None,
) -> dict:
    data = InterruptOut.model_validate(interrupt).model_dump(mode="json")
    run, decision = await get_accessible_run(db, interrupt.run_id, owner_id)
    handler = get_interrupt_handler(interrupt.kind)
    enriched = await handler.enrich_output(db, run, data, run.owner_id, run_settings=run_settings or RunRuntimeSettings())
    enriched["can_current_user_approve"] = bool(decision.can_approve and interrupt.state == InterruptState.PENDING)
    return enriched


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
    protocol_run_id: str | None = None,
    run_settings: RunRuntimeSettings | None = None,
) -> RunInterrupt:
    if decision not in set(InterruptDecision):
        raise ValueError("无效的中断决定")
    scope = SessionApprovalScope(scope)
    run, access = await get_accessible_run(db, run_id, owner_id)
    if not access.can_approve:
        raise PermissionError(access.denial_reason or "当前用户无权审批该运行中断")
    interrupt = await db.scalar(
        select(RunInterrupt)
        .where(RunInterrupt.run_id == run_id)
        .order_by(RunInterrupt.create_time.desc(), RunInterrupt.id.desc())
        .limit(1)
    )
    if interrupt is None:
        raise RunNotFoundError("中断请求不存在")
    if expected_interrupt_id is not None and interrupt.id != expected_interrupt_id:
        raise RunConflictError("中断请求已变化，请刷新后确认最新请求")
    handler = get_interrupt_handler(interrupt.kind)
    active_settings = run_settings or RunRuntimeSettings()
    next_state, resolution, grant, cancel_run = await handler.validate_and_resolve(
        db,
        run,
        interrupt,
        decision,
        decisions=decisions,
        answer=answer,
        scope=scope,
        run_settings=active_settings,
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
    values: dict = {"state": next_state, "resolution": resolution, "resolved_by": owner_id, "resolved_at": now}
    if protocol_run_id:
        values["ag_ui_run_id"] = protocol_run_id
    statement = (
        update(RunInterrupt)
        .where(
            RunInterrupt.id == interrupt.id,
            RunInterrupt.state == InterruptState.PENDING,
            or_(RunInterrupt.expires_at.is_(None), RunInterrupt.expires_at > now),
        )
        .values(**values)
    )
    result = await db.execute(statement.execution_options(synchronize_session=False))
    if result.rowcount != 1:
        raise RunConflictError("中断请求已被处理")
    if grant:
        await handler.apply_resolution(db, run, grant)
    if cancel_run:
        await transition_run_state(db, run, RunState.CANCELLED, now=now, failure_code="interrupt_cancelled")
    elif next_state == InterruptState.RESOLVED:
        queue_worker_wakeup(db, "interrupt_resolved")
    await db.refresh(interrupt)
    for listener in iter_interrupt_resolved_listeners():
        await listener(db, run, interrupt)
    return interrupt


async def resolve_interrupt_by_id(
    db: AsyncSession,
    *,
    run_id: str,
    interrupt_id: str,
    owner_id: int,
    kind: str,
    decision: str,
    decisions: list[dict] | None = None,
    answer: dict | None = None,
    scope: SessionApprovalScope = SessionApprovalScope.ONCE,
    run_settings: RunRuntimeSettings | None = None,
) -> RunInterrupt:
    """按路径 interrupt_id 与强类型 kind 解决中断请求（拒绝 delegation 手动提交）。"""
    interrupt = await db.get(RunInterrupt, interrupt_id)
    if interrupt is None or interrupt.run_id != run_id:
        raise RunNotFoundError("中断请求不存在")
    _run, access = await get_accessible_run(db, run_id, owner_id)
    if not access.can_approve:
        raise PermissionError(access.denial_reason or "当前用户无权审批该运行中断")
    if interrupt.kind == InterruptKind.DELEGATION:
        raise RunConflictError("子代理委派中断由系统自动唤醒，不支持手动恢复")
    if str(interrupt.kind) != kind:
        raise ValueError(f"中断类型不匹配：当前中断为 {interrupt.kind}")
    return await resolve_interrupt(
        db,
        run_id,
        owner_id,
        decision,
        expected_interrupt_id=interrupt_id,
        decisions=decisions,
        answer=answer,
        scope=scope,
        run_settings=run_settings,
    )
