from collections.abc import Set as AbstractSet
from typing import Protocol

from sqlalchemy import or_, update
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.enums.observability import SpanKind, SpanStatus
from app.core.enums.run import InterruptDecision, InterruptKind, InterruptState, RunState
from app.core.enums.tool import SessionApprovalScope
from app.core.settings import RunRuntimeSettings
from app.models.base import shanghai_now
from app.models.run import AgentRun, RunInterrupt
from app.schemas.ask_user import AskUserQuestionIn, validate_ask_user_answer
from app.schemas.run import InterruptOut
from app.services.runs.hooks import (
    TraceSpanStart,
    interrupt_span_id,
    iter_interrupt_persisted_listeners,
    iter_interrupt_resolved_listeners,
    new_trace_id,
    now_ms,
    run_root_span_id,
)
from app.services.runs.lifecycle import (
    RunConflictError,
    RunNotFoundError,
    build_interrupt_span_end,
    create_interrupt_request,
    get_owned_interrupt,
    get_owned_run,
    queue_trace_instant_span,
    queue_trace_span_end,
    queue_trace_span_start,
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
        question = (interrupt.payload or {}).get("question")
        normalized_answer = validate_ask_user_answer(question, answer)
        return InterruptState.RESOLVED, {"decision": decision, "answer": normalized_answer, "scope": str(scope)}, {}, False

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
        payload: dict = {
            "child_run_ids": list(dict.fromkeys(child_run_ids)),
            "wait_mode": wait_mode,
        }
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
        secret_key: str,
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
    run_row = await db.get(AgentRun, run_id)
    span_start = TraceSpanStart(
        id=created.id,
        trace_id=(run_row.trace_id if run_row is not None and run_row.trace_id else new_trace_id()),
        span_id=interrupt_span_id(created.id),
        parent_span_id=run_root_span_id(run_id),
        run_id=run_id,
        parent_run_id=run_row.parent_run_id if run_row is not None else None,
        session_id=run_row.session_id if run_row is not None else None,
        owner_id=created.owner_id,
        agent_id=run_row.agent_id if run_row is not None else None,
        automation_id=run_row.automation_id if run_row is not None else None,
        span_kind=SpanKind.INTERRUPT.value,
        name=f"interrupt.{created.kind}",
        checkpoint_id=checkpoint_id,
        started_at_ms=now_ms(),
        attributes={
            "interrupt_id": created.id,
            "kind": str(created.kind),
        },
    )
    if created.state == InterruptState.PENDING:
        queue_trace_span_start(db, span_start)
    else:
        queue_trace_instant_span(
            db,
            span_start,
            status=(
                SpanStatus.OK.value
                if created.state == InterruptState.RESOLVED
                else SpanStatus.CANCELLED.value
            ),
        )
    return created


async def interrupt_output(
    db: AsyncSession,
    interrupt: RunInterrupt,
    owner_id: int,
    *,
    run_settings: RunRuntimeSettings | None = None,
) -> dict:
    data = InterruptOut.model_validate(interrupt).model_dump(mode="json")
    run = await get_owned_run(db, interrupt.run_id, owner_id)
    handler = get_interrupt_handler(interrupt.kind)
    return await handler.enrich_output(db, run, data, owner_id, run_settings=run_settings or RunRuntimeSettings())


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
    run_settings: RunRuntimeSettings | None = None,
) -> RunInterrupt:
    if decision not in set(InterruptDecision):
        raise ValueError("无效的中断决定")
    scope = SessionApprovalScope(scope)
    run = await get_owned_run(db, run_id, owner_id)
    interrupt = await get_owned_interrupt(db, run_id, owner_id)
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
        await handler.apply_resolution(db, run, grant)
    if cancel_run:
        await transition_run_state(db, run, RunState.CANCELLED, now=now, failure_code="interrupt_cancelled")
    elif next_state == InterruptState.RESOLVED:
        queue_worker_wakeup(db, "interrupt_resolved")
    await db.refresh(interrupt)
    for listener in iter_interrupt_resolved_listeners():
        await listener(db, run, interrupt)
    queue_trace_span_end(
        db,
        build_interrupt_span_end(
            run,
            interrupt,
            status=SpanStatus.CANCELLED.value if cancel_run else SpanStatus.OK.value,
            failure_code="interrupt_cancelled" if cancel_run else None,
            attributes={
                "interrupt_id": interrupt.id,
                "kind": str(interrupt.kind),
                "decision": decision,
                "state": str(interrupt.state),
            },
            now=now,
        ),
    )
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
    if interrupt is None or interrupt.run_id != run_id or interrupt.owner_id != owner_id:
        raise RunNotFoundError("中断请求不存在")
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
