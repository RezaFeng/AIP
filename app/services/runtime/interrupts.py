from collections.abc import Mapping, Set as AbstractSet
from contextlib import suppress
from datetime import datetime, timedelta
import json
from typing import Any, Protocol
from zoneinfo import ZoneInfo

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

from app.core.enums.run import InterruptDecision, InterruptKind, InterruptState, RunEventType, RunState
from app.core.registry import PluginRegistry, assert_plugin_registries_mutable
from app.core.security import build_execution_principal_from_run
from app.core.enums.tool import SessionApprovalScope
from app.core.settings import RunRuntimeSettings
from app.models.base import shanghai_now
from app.models.run import AgentRun, AgentRunEvent, RunInterrupt
from app.schemas.run import InterruptOut
from app.services.artifacts.store import resolve_owned_artifact_names
from app.services.auth.approvals import (
    DEFAULT_ACTION_APPROVAL_TTL_SECONDS,
    ApprovalPolicyConflictError,
    ApprovedActionEvidence,
    prepare_session_grant,
    register_session_grant_event_recorder,
    save_session_grant,
    validate_approved_action_binding,
    verify_action_approval_evidence,
)
from app.services.auth.authorization import resolve_run_policy_facts
from app.services.runtime.attempts import allocate_event_sequences
from app.services.runtime.contracts import (
    RunAccessDecision,
    iter_interrupt_persisted_listeners,
    iter_interrupt_resolved_listeners,
    parse_shanghai_naive_datetime as parse_shanghai_naive_datetime,
)
from app.services.runtime.lifecycle import (
    AttemptRef,
    RunConflictError,
    RunNotFoundError,
    create_interrupt_request,
    get_accessible_run,
    queue_run_notification,
    queue_worker_wakeup,
    transition_run_state,
)
from app.services.tools.bindings import register_deferred_resume_formatter
from app.services.tools.invocation import RECONCILIATION_ALLOWED_OUTCOMES, reconcile_unknown_action

_SHANGHAI_TZ = ZoneInfo("Asia/Shanghai")


def resolve_approval_interrupt_ttl_seconds(run_settings: RunRuntimeSettings | None = None) -> int:
    """解析工具审批中断与动作绑定共享的统一 TTL（秒），确保 RunInterrupt.expires_at 与 binding.expires_at 严格同步。"""
    raw = getattr(run_settings, "interrupt_ttl_seconds", None) if run_settings is not None else None
    if isinstance(raw, int) and not isinstance(raw, bool) and raw > 0:
        return raw
    return DEFAULT_ACTION_APPROVAL_TTL_SECONDS


def compute_approval_interrupt_expiry(
    run_settings: RunRuntimeSettings | None = None,
    *,
    now: datetime | None = None,
) -> tuple[int, datetime]:
    """返回 `(ttl_seconds, expires_at)`（精确到秒的上海时区时间戳），供 steps/recovery 同步写入绑定载荷与中断记录。"""
    ttl = resolve_approval_interrupt_ttl_seconds(run_settings)
    base = (now if now is not None else shanghai_now()).replace(microsecond=0)
    return ttl, base + timedelta(seconds=ttl)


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


def format_ask_user_resolution_text(resolution: Any) -> str:
    """单一真相源：从 AskUser 中断的 resolution（或 answer 子载荷）提取人类可读回答纯文本。"""
    if not isinstance(resolution, Mapping):
        return ""
    payload: Mapping[str, Any] = resolution["answer"] if isinstance(resolution.get("answer"), Mapping) else resolution
    if isinstance(payload.get("text"), str) and payload["text"].strip():
        return payload["text"].strip()
    raw_answers = payload.get("answers")
    if isinstance(raw_answers, Mapping):
        parts = [f"{k}: {v}" for k, v in raw_answers.items() if str(v).strip()]
        if parts:
            return "\n".join(parts)
    if isinstance(raw_answers, list) and raw_answers:
        parts: list[str] = []
        for entry in raw_answers:
            if isinstance(entry, Mapping):
                header = str(entry.get("header") or entry.get("question") or "").strip()
                raw_selected = entry.get("selected")
                selected = (
                    [str(v).strip() for v in raw_selected if str(v).strip()]
                    if isinstance(raw_selected, list)
                    else ([str(raw_selected).strip()] if isinstance(raw_selected, str) and raw_selected.strip() else [])
                )
                raw_custom = entry.get("custom_answer") or entry.get("custom_text") or entry.get("answer") or entry.get("value")
                if isinstance(raw_custom, list):
                    custom = ", ".join(str(x).strip() for x in raw_custom if str(x).strip())
                else:
                    custom = str(raw_custom or "").strip()
                chunks = [*selected, *([custom] if custom else [])]
                if chunks:
                    parts.append(f"{header}: {', '.join(chunks)}" if header else ", ".join(chunks))
            elif str(entry).strip():
                parts.append(str(entry).strip())
        if parts:
            return "\n".join(parts)
    raw_selected = payload.get("selected")
    selected = [str(v).strip() for v in raw_selected if str(v).strip()] if isinstance(raw_selected, list) else []
    custom = str(payload.get("custom_text") or payload.get("custom_answer") or "").strip()
    if selected or custom:
        return ", ".join([*selected, *([custom] if custom else [])])
    if payload is resolution and set(payload.keys()) <= {"decision", "scope"}:
        return ""
    dumped = json.dumps(dict(payload), ensure_ascii=False, default=str)
    return dumped if dumped and dumped != "{}" else ""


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
        if not isinstance(child_run_ids, list) or not child_run_ids or any(not isinstance(item, str) or not item for item in child_run_ids):
            raise ValueError("无效的委派中断载荷")
        wait_mode = raw_payload.get("wait_mode", "all")
        if wait_mode not in {"all", "any"}:
            raise ValueError("无效的委派等待模式")
        payload: dict = {"child_run_ids": list(dict.fromkeys(child_run_ids)), "wait_mode": wait_mode}
        tool_call_id = raw_payload.get("tool_call_id")
        if isinstance(tool_call_id, str) and tool_call_id:
            payload["tool_call_id"] = tool_call_id
        tool_name = raw_payload.get("tool_name")
        if isinstance(tool_name, str) and tool_name:
            payload["tool_name"] = tool_name
        map_config = raw_payload.get("map_config")
        if isinstance(map_config, Mapping):
            payload["map_config"] = dict(map_config)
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


class TimerInterruptHandler:
    """定时休眠中断处理器（sleep_execution 定时触发，零资源挂起，由 Worker 巡检到期自动唤醒）。"""

    kind = InterruptKind.TIMER

    async def prepare_payload(
        self,
        db: AsyncSession,
        run_id: str,
        checkpoint_id: str,
        raw_payload: dict,
    ) -> dict:
        del db, run_id, checkpoint_id
        resume_dt = parse_shanghai_naive_datetime(raw_payload.get("resume_at"))
        if resume_dt is None:
            raise ValueError("定时休眠中断缺少有效的 resume_at 恢复时间")
        reason = str(raw_payload.get("reason") or "定时休眠等待恢复").strip()[:512]
        return {
            "resume_at": resume_dt.replace(tzinfo=_SHANGHAI_TZ).isoformat(),
            "reason": reason,
        }

    def event_details(self, interrupt_id: str, payload: dict, expires_at: str | None) -> dict:
        return {
            "version": 1,
            "kind": InterruptKind.TIMER.value,
            "interrupt_id": interrupt_id,
            "expires_at": expires_at,
            "resume_at": payload.get("resume_at"),
            "reason": payload.get("reason"),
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
        del db, run, owner_id, run_settings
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
        del db, run, interrupt, decision, decisions, answer, scope, run_settings
        raise ValueError("定时休眠中断由系统到期自动唤醒，不支持人工提交")

    async def apply_resolution(self, db: AsyncSession, run: AgentRun, grant: dict) -> None:
        del db, run, grant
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
        del db, raw_payload, interrupt_allowed_names
        return (
            kind == InterruptKind.TIMER
            and checkpoint_id == run.checkpoint_id
            and interrupt.state == InterruptState.RESOLVED
            and isinstance(interrupt.resolution, dict)
        )

    async def before_resume(
        self,
        db: AsyncSession,
        run: AgentRun,
        interrupt: RunInterrupt,
        *,
        lease_token: str,
    ) -> None:
        del db, run, interrupt, lease_token
        return None


class ExternalEventInterruptHandler:
    """外部事件回调中断处理器（等待 POST /runs/events/{correlation_key} 触发唤醒）。"""

    kind = InterruptKind.EXTERNAL_EVENT

    async def prepare_payload(
        self,
        db: AsyncSession,
        run_id: str,
        checkpoint_id: str,
        raw_payload: dict,
    ) -> dict:
        del db, run_id, checkpoint_id
        raw_key = raw_payload.get("correlation_key")
        correlation_key = raw_key.strip() if isinstance(raw_key, str) else ""
        if not correlation_key or len(correlation_key) > 128:
            raise ValueError("外部事件中断缺少有效的 correlation_key（1~128 字符）")
        reason = str(raw_payload.get("reason") or "等待外部事件回调触发").strip()[:512]
        payload: dict[str, Any] = {
            "correlation_key": correlation_key,
            "reason": reason,
        }
        resume_dt = parse_shanghai_naive_datetime(raw_payload.get("resume_at"))
        if resume_dt is not None:
            payload["resume_at"] = resume_dt.replace(tzinfo=_SHANGHAI_TZ).isoformat()
        return payload

    def event_details(self, interrupt_id: str, payload: dict, expires_at: str | None) -> dict:
        return {
            "version": 1,
            "kind": InterruptKind.EXTERNAL_EVENT.value,
            "interrupt_id": interrupt_id,
            "expires_at": expires_at,
            "correlation_key": payload.get("correlation_key"),
            "resume_at": payload.get("resume_at"),
            "reason": payload.get("reason"),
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
        del db, run, owner_id, run_settings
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
        del db, run, interrupt, decision, decisions, answer, scope, run_settings
        raise ValueError("外部事件中断请通过外部事件回调接口 POST /runs/events/{correlation_key} 触发恢复")

    async def apply_resolution(self, db: AsyncSession, run: AgentRun, grant: dict) -> None:
        del db, run, grant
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
        del db, interrupt_allowed_names
        saved_key = (interrupt.payload or {}).get("correlation_key")
        raw_key = raw_payload.get("correlation_key")
        key_matches = not raw_key or str(raw_key).strip() == str(saved_key or "").strip()
        return (
            kind == InterruptKind.EXTERNAL_EVENT
            and checkpoint_id == run.checkpoint_id
            and interrupt.state == InterruptState.RESOLVED
            and isinstance(interrupt.resolution, dict)
            and key_matches
        )

    async def before_resume(
        self,
        db: AsyncSession,
        run: AgentRun,
        interrupt: RunInterrupt,
        *,
        lease_token: str,
    ) -> None:
        del db, run, interrupt, lease_token
        return None


_STAGNATION_MACHINE_CODES = frozenset({"repeated_error_collision", "oscillating_edits", "zero_progress_window"})
_STAGNATION_ACTION_ENUMS = frozenset({"continue", "redirect", "stop"})
_DEFAULT_STAGNATION_SUGGESTED_PROMPTS: tuple[str, ...] = (
    "换一种实现路径，避免重复调用失败命令",
    "先总结当前卡点并向我确认下一步",
    "缩小修改范围，分步验证",
)


class StagnationAlertInterruptHandler:
    """语义停滞告警安全挂起中断处理器：允许用户或父控审查停滞诊断后决定继续推进、补充指导或终止运行。"""

    kind = InterruptKind.STAGNATION_ALERT

    async def prepare_payload(
        self,
        db: AsyncSession,
        run_id: str,
        checkpoint_id: str,
        raw_payload: dict,
    ) -> dict:
        del db, run_id, checkpoint_id
        raw_code = raw_payload.get("code")
        raw_reason = raw_payload.get("reason")
        raw_summary = raw_payload.get("summary")
        if isinstance(raw_code, str) and raw_code.strip():
            code = raw_code.strip()[:64]
        elif (
            isinstance(raw_reason, str)
            and raw_reason.strip()
            and ((isinstance(raw_summary, str) and raw_summary.strip()) or raw_reason.strip() in _STAGNATION_MACHINE_CODES)
        ):
            code = raw_reason.strip()[:64]
        else:
            code = "stagnation_detected"

        if isinstance(raw_summary, str) and raw_summary.strip():
            reason = raw_summary.strip()[:512]
        elif isinstance(raw_reason, str) and raw_reason.strip():
            reason = raw_reason.strip()[:512]
        else:
            reason = "检测到连续多步消耗预算但未产生有效进展，已安全暂停等待人工确认"

        diagnostics = raw_payload.get("diagnostics")
        raw_prompts = raw_payload.get("suggested_prompts")
        if not isinstance(raw_prompts, list):
            raw_prompts = raw_payload.get("suggested_actions")
        cleaned_prompts = (
            [str(item).strip() for item in raw_prompts if isinstance(item, str) and item.strip() and item.strip().lower() not in _STAGNATION_ACTION_ENUMS][:6]
            if isinstance(raw_prompts, list)
            else []
        )
        if not cleaned_prompts:
            cleaned_prompts = list(_DEFAULT_STAGNATION_SUGGESTED_PROMPTS)

        payload: dict[str, Any] = {
            "code": code,
            "reason": reason,
            "diagnostics": dict(diagnostics)
            if isinstance(diagnostics, Mapping)
            else {k: v for k, v in raw_payload.items() if k not in {"code", "reason", "summary", "suggested_prompts", "suggested_actions"}},
            "suggested_prompts": cleaned_prompts,
        }
        return payload

    def event_details(self, interrupt_id: str, payload: dict, expires_at: str | None) -> dict:
        return {
            "version": 1,
            "kind": InterruptKind.STAGNATION_ALERT.value,
            "interrupt_id": interrupt_id,
            "expires_at": expires_at,
            "code": payload.get("code"),
            "reason": payload.get("reason"),
            "diagnostics": payload.get("diagnostics") or {},
            "suggested_prompts": payload.get("suggested_prompts") or [],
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
        del db, run, owner_id, run_settings
        data["allowed_scopes"] = [SessionApprovalScope.ONCE]
        payload = data.get("payload")
        if isinstance(payload, dict) and not payload.get("display_summary"):
            reason = str(payload.get("reason") or "任务出现语义停滞")
            data["payload"] = {**payload, "display_summary": f"停滞告警：{reason}"}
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
        del db, run, interrupt, run_settings
        allowed = {
            InterruptDecision.APPROVE,
            InterruptDecision.RESOLVE,
            InterruptDecision.ANSWER,
            InterruptDecision.STOP,
            InterruptDecision.REJECT,
        }
        if scope != SessionApprovalScope.ONCE or decisions is not None or decision not in allowed:
            raise ValueError("停滞告警中断仅支持继续恢复（approve/resolve/answer）或停止任务（stop/reject）")
        if decision in {InterruptDecision.STOP, InterruptDecision.REJECT}:
            return InterruptState.CANCELLED, {"decision": decision, "scope": str(scope)}, {}, True
        guidance = ""
        if isinstance(answer, Mapping):
            raw_g = answer.get("guidance")
            if isinstance(raw_g, str):
                guidance = raw_g.strip()
        resolution: dict[str, Any] = {
            "decision": decision,
            "scope": str(scope),
            "guidance": guidance,
        }
        if isinstance(answer, Mapping):
            resolution["answer"] = dict(answer)
        return InterruptState.RESOLVED, resolution, {}, False

    async def apply_resolution(self, db: AsyncSession, run: AgentRun, grant: dict) -> None:
        del db, run, grant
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
        del db, raw_payload, interrupt_allowed_names
        return (
            kind == InterruptKind.STAGNATION_ALERT
            and checkpoint_id == run.checkpoint_id
            and interrupt.state == InterruptState.RESOLVED
            and isinstance(interrupt.resolution, dict)
        )

    async def before_resume(
        self,
        db: AsyncSession,
        run: AgentRun,
        interrupt: RunInterrupt,
        *,
        lease_token: str,
    ) -> None:
        del db, run, interrupt, lease_token
        return None


def format_timer_resume_result(payload: Mapping[str, Any], resolution: Mapping[str, Any]) -> str:
    """将定时休眠恢复结果格式化为返回给模型的结构化 JSON 文本。"""
    return json.dumps(
        {
            "resumed": True,
            "trigger": str(resolution.get("trigger") or "timer_due"),
            "scheduled_resume_at": payload.get("resume_at"),
            "resumed_at": resolution.get("resumed_at"),
            "reason": payload.get("reason"),
        },
        ensure_ascii=False,
    )


def format_external_event_resume_result(payload: Mapping[str, Any], resolution: Mapping[str, Any]) -> str:
    """将外部事件回调恢复结果格式化为返回给模型的结构化 JSON 文本。"""
    return json.dumps(
        {
            "resumed": True,
            "trigger": str(resolution.get("trigger") or "external_event"),
            "correlation_key": payload.get("correlation_key"),
            "timed_out": bool(resolution.get("timed_out", False)),
            "event_payload": resolution.get("event_payload") if isinstance(resolution.get("event_payload"), Mapping) else {},
            "received_at": resolution.get("received_at") or resolution.get("resumed_at"),
            "reason": payload.get("reason"),
        },
        ensure_ascii=False,
    )


def format_stagnation_alert_resume_result(payload: Mapping[str, Any], resolution: Mapping[str, Any]) -> str:
    """将停滞告警人工确认后的恢复指导格式化为返回给模型的结构化 JSON 文本。"""
    return json.dumps(
        {
            "resumed": True,
            "decision": str(resolution.get("decision") or InterruptDecision.APPROVE),
            "guidance": str(resolution.get("guidance") or ""),
            "reason": payload.get("reason"),
        },
        ensure_ascii=False,
    )


_INTERRUPT_HANDLERS: PluginRegistry[InterruptKind, InterruptHandler] = PluginRegistry(
    "runtime.interrupts.handlers"
)


def register_interrupt_handler(handler: InterruptHandler) -> None:
    assert_plugin_registries_mutable()
    _INTERRUPT_HANDLERS.register(handler.kind, handler)


def unregister_interrupt_handler(kind: InterruptKind | str) -> None:
    _INTERRUPT_HANDLERS.unregister(InterruptKind(kind))


def clear_interrupt_handlers() -> None:
    _INTERRUPT_HANDLERS.clear()


def snapshot_interrupt_handlers() -> tuple[str, ...]:
    """返回当前已注册中断处理器类型的确定性顺序快照。"""
    return tuple(kind.value for kind in _INTERRUPT_HANDLERS.keys())


def get_interrupt_handler(kind: str | InterruptKind) -> InterruptHandler:
    parsed = InterruptKind(kind)
    handler = _INTERRUPT_HANDLERS.get(parsed)
    if handler is None:
        raise ValueError(f"未注册的中断类型：{kind}")
    return handler


class ToolReconciliationInterruptHandler:
    """不确定工具副作用（UNKNOWN）人工核对退出路径处理器：禁止普通 approve 隐式确认已执行。"""

    kind = InterruptKind.TOOL_RECONCILIATION

    async def prepare_payload(self, db: AsyncSession, run_id: str, checkpoint_id: str, raw_payload: dict) -> dict:
        del db, run_id, checkpoint_id
        raw_actions = raw_payload.get("actions")
        if not isinstance(raw_actions, list) or not raw_actions or len(raw_actions) > 20:
            raise ValueError("人工核对中断缺少有效的待核对工具操作列表")
        normalized_actions: list[dict[str, Any]] = []
        for item in raw_actions:
            if not isinstance(item, Mapping):
                raise ValueError("待核对工具操作项格式无效")
            action_id = str(item.get("action_id") or "").strip()
            call_id = str(item.get("call_id") or "").strip()
            tool_name = str(item.get("tool_name") or item.get("name") or "").strip()
            if not action_id or not call_id or not tool_name:
                raise ValueError("待核对工具操作项缺少 action_id / call_id / tool_name")
            args_digest = item.get("args_digest")
            raw_summary = item.get("args_summary")
            args_summary = (
                raw_summary.strip()
                if isinstance(raw_summary, str) and raw_summary.strip()
                else (f"args_sha256:{str(args_digest)[:12]}" if isinstance(args_digest, str) and args_digest else "")
            )
            normalized_actions.append(
                {
                    "action_id": action_id,
                    "call_id": call_id,
                    "name": tool_name,
                    "tool_name": tool_name,
                    "step_seq": int(item.get("step_seq") or 0),
                    "tool_version": item.get("tool_version"),
                    "args_digest": args_digest,
                    "args_summary": args_summary,
                    "allowed_outcomes": list(RECONCILIATION_ALLOWED_OUTCOMES),
                    "recovery": item.get("recovery"),
                    "dispatch_epoch": item.get("dispatch_epoch"),
                    "dispatched_at": item.get("dispatched_at"),
                    "external_receipt": dict(item["external_receipt"]) if isinstance(item.get("external_receipt"), Mapping) else None,
                }
            )
        return {
            "committed_step_id": str(raw_payload.get("committed_step_id") or "").strip(),
            "actions": normalized_actions,
            "reconciliation_options": list(RECONCILIATION_ALLOWED_OUTCOMES),
        }

    def event_details(self, interrupt_id: str, payload: dict, expires_at: str | None) -> dict:
        return {
            "version": 1,
            "kind": self.kind.value,
            "interrupt_id": interrupt_id,
            "expires_at": expires_at,
            "committed_step_id": payload.get("committed_step_id"),
            "actions": payload.get("actions") or [],
            "reconciliation_options": payload.get("reconciliation_options") or ["confirm_succeeded", "confirm_not_executed", "close_unresolved"],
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
        del db, run, owner_id, run_settings
        data["allowed_scopes"] = [SessionApprovalScope.ONCE]
        payload = data.get("payload")
        if isinstance(payload, dict) and not payload.get("display_summary"):
            count = len(payload.get("actions") or ())
            data["payload"] = {**payload, "display_summary": f"存在 {count} 项外部写操作结果未确认，请提交核对结论"}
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
        del db, run, run_settings
        if scope != SessionApprovalScope.ONCE or decisions is not None:
            raise ValueError("不确定操作核对仅支持单次结构化核对（resolve）或停止任务（stop）")
        if decision == InterruptDecision.STOP:
            return InterruptState.CANCELLED, {"decision": decision, "scope": str(scope)}, {}, True
        if decision != InterruptDecision.RESOLVE:
            raise ValueError("不确定操作核对必须提交明确核对结论（decision=resolve），禁止使用普通批准隐式确认已执行")
        raw_items = answer.get("reconciliations") if isinstance(answer, Mapping) else None
        payload_actions = list((interrupt.payload or {}).get("actions") or ())
        expected_ids = [str(a.get("action_id") or "") for a in payload_actions if isinstance(a, Mapping) and a.get("action_id")]
        if not isinstance(raw_items, list) or len(raw_items) != len(expected_ids):
            raise ValueError("必须为每项待核对工具操作提交完整核对结论")
        by_action_id: dict[str, dict[str, Any]] = {}
        valid_outcomes = {"confirm_succeeded", "confirm_not_executed", "close_unresolved"}
        for item in raw_items:
            if not isinstance(item, Mapping):
                raise ValueError("核对结论项格式无效")
            act_id = str(item.get("action_id") or "").strip()
            outcome = str(item.get("outcome") or "").strip()
            if act_id not in expected_ids or act_id in by_action_id:
                raise ValueError("核对结论必须与待核对操作 ID 一一对应")
            if outcome not in valid_outcomes:
                raise ValueError(f"不支持的核对结论：{outcome}")
            raw_evidence = item.get("evidence")
            if isinstance(raw_evidence, Mapping):
                evidence: dict[str, Any] = dict(raw_evidence)
            elif isinstance(raw_evidence, str) and raw_evidence.strip():
                evidence = {"note": raw_evidence.strip()}
            else:
                evidence = {}
            if outcome == "confirm_succeeded" and not evidence:
                raise ValueError("确认操作已成功必须提交非空核对证据（evidence）")
            retry_requested = bool(item.get("retry_requested", False))
            acknowledge_risk = bool(item.get("acknowledge_risk", False))
            if retry_requested and outcome != "confirm_not_executed":
                raise ValueError("仅在确认操作未发生（confirm_not_executed）时才可申请人工重做")
            if retry_requested and not acknowledge_risk:
                raise ValueError("人工决定重做必须显式确认重复副作用风险（acknowledge_risk=true）")
            summary = str(item.get("result_summary") or "").strip()[:4000] or None
            by_action_id[act_id] = {
                "action_id": act_id,
                "outcome": outcome,
                "evidence": evidence,
                "result_summary": summary,
                "retry_requested": retry_requested,
                "acknowledge_risk": acknowledge_risk,
            }
        ordered_items = [by_action_id[aid] for aid in expected_ids]
        resolution = {
            "decision": decision,
            "scope": str(scope),
            "reconciliations": ordered_items,
        }
        grant = {
            "reconciliations": ordered_items,
            "interrupt_id": interrupt.id,
            "checkpoint_id": interrupt.checkpoint_id,
        }
        return InterruptState.RESOLVED, resolution, grant, False

    async def apply_resolution(self, db: AsyncSession, run: AgentRun, grant: dict) -> None:
        reconciled_by = int(grant.get("reconciled_by") or run.owner_id)
        interrupt_id = str(grant.get("interrupt_id") or "")
        checkpoint_id = str(grant.get("checkpoint_id") or "")
        for item in grant.get("reconciliations") or ():
            await reconcile_unknown_action(
                db,
                str(item["action_id"]),
                tenant_id=int(run.tenant_id),
                outcome=str(item["outcome"]),
                reconciled_by=reconciled_by,
                evidence=item.get("evidence"),
                result_content=item.get("result_summary"),
                retry_requested=bool(item.get("retry_requested", False)),
                acknowledge_risk=bool(item.get("acknowledge_risk", False)),
                new_step_id=checkpoint_id or None,
                interrupt_id=interrupt_id or None,
            )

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
        del db, raw_payload, interrupt_allowed_names
        return (
            kind == InterruptKind.TOOL_RECONCILIATION
            and checkpoint_id == run.checkpoint_id
            and interrupt.state == InterruptState.RESOLVED
            and isinstance(interrupt.resolution, dict)
            and isinstance(interrupt.resolution.get("reconciliations"), list)
        )

    async def before_resume(
        self,
        db: AsyncSession,
        run: AgentRun,
        interrupt: RunInterrupt,
        *,
        lease_token: str,
    ) -> None:
        del db, run, interrupt, lease_token
        return None


async def _record_session_grant_event(db: AsyncSession, run: AgentRun, details: dict[str, Any]) -> None:
    seq = await allocate_event_sequences(db, run.id, 1)
    db.add(
        AgentRunEvent(
            run_id=run.id,
            sequence=seq,
            protocol_version=1,
            event_type=RunEventType.APPROVAL_POLICY_CHANGED,
            state=run.state,
            details=details,
        )
    )


def _normalize_actions(raw_actions: Any) -> list[dict[str, Any]]:
    if not isinstance(raw_actions, list) or not raw_actions or len(raw_actions) > 20:
        raise ValueError("无效的审批动作列表")
    out: list[dict[str, Any]] = []
    for raw in raw_actions:
        if not isinstance(raw, dict) or not (isinstance(raw.get("name"), str) and raw["name"]) or not (isinstance(raw.get("call_id"), str) and raw["call_id"]):
            raise ValueError("审批动作缺少有效的工具名称或调用 ID")
        extra = {
            k: raw[k]
            for k in ("preview", "display_name", "call_kind", "resource_id", "connection_id", "remote_name", "binding", "action_id")
            if raw.get(k) is not None
        }
        out.append({"name": raw["name"], "call_id": raw["call_id"], **extra})
    return out


class ToolApprovalInterruptHandler:
    kind = InterruptKind.TOOL_APPROVAL

    async def prepare_payload(self, db: AsyncSession, run_id: str, checkpoint_id: str, raw_payload: dict) -> dict:
        del db, run_id, checkpoint_id
        return {"actions": _normalize_actions(raw_payload.get("actions"))}

    def event_details(self, interrupt_id: str, payload: dict, expires_at: str | None) -> dict:
        return {"version": 1, "kind": self.kind.value, "interrupt_id": interrupt_id, "expires_at": expires_at, "actions": payload.get("actions") or []}

    async def enrich_output(self, db: AsyncSession, run: AgentRun, data: dict, owner_id: int, *, run_settings: RunRuntimeSettings) -> dict:
        actions = list((data.get("payload") or {}).get("actions") or [])
        candidate_scopes = (SessionApprovalScope.TOOL,) if run.space_id is not None else (SessionApprovalScope.TOOL, SessionApprovalScope.ALL)
        for scope in candidate_scopes:
            with suppress(ValueError, ApprovalPolicyConflictError):
                await prepare_session_grant(db, run, actions, scope, run_settings=run_settings)
                data["allowed_scopes"].append(scope)
        rids = [a["resource_id"] for a in actions if a.get("resource_id") is not None]
        names = await resolve_owned_artifact_names(db, owner_id, rids) if rids else {}
        data["payload"] = {"actions": [{**a, "resource_name": names[a["resource_id"]]} if a.get("resource_id") in names else dict(a) for a in actions]}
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
        if decision == InterruptDecision.ANSWER or answer is not None:
            raise ValueError("工具审批不支持提交提问回答")
        if scope != SessionApprovalScope.ONCE and decision != InterruptDecision.APPROVE:
            raise ValueError("会话放行只能附带在明确批准本次全部动作的决定中")
        actions, valid_dec = list((interrupt.payload or {}).get("actions") or []), {"approve", "reject", "stop"}
        if decision == InterruptDecision.RESOLVE:
            if not (
                isinstance(decisions, list)
                and len(decisions) == len(actions)
                and all(
                    isinstance(i, dict) and set(i) == {"call_id", "decision"} and i["call_id"] == a.get("call_id") and i["decision"] in valid_dec
                    for i, a in zip(decisions, actions, strict=True)
                )
            ):
                raise ValueError("逐项决定必须完整且按调用 ID 与顺序绑定")
            resolved = [i["decision"] for i in decisions]
        elif decisions is not None:
            raise ValueError("只有 resolve 可以携带逐项决定")
        else:
            resolved = ["approve" if decision == InterruptDecision.APPROVE else "reject"] * len(actions)
        stop = decision in {InterruptDecision.REJECT, InterruptDecision.STOP} or "stop" in resolved
        if interrupt.state == InterruptState.PENDING and not stop:
            now_aware = shanghai_now()
            for action, item_decision in zip(actions, resolved, strict=True):
                if item_decision != "approve":
                    continue
                call_id = str(action.get("call_id") or "").strip() if isinstance(action, Mapping) else ""
                if (
                    not call_id
                    or validate_approved_action_binding(
                        interrupt.id,
                        action,
                        expected_tenant_id=int(run.tenant_id),
                        now=now_aware,
                    )
                    is None
                ):
                    raise RunConflictError("审批动作绑定缺失、结构无效或已过期，请重新发起确认")
        try:
            grant = await prepare_session_grant(db, run, actions, scope, run_settings=run_settings)
        except ApprovalPolicyConflictError as exc:
            raise RunConflictError(str(exc)) from exc
        return (InterruptState.CANCELLED if stop else InterruptState.RESOLVED), {"decision": decision, "decisions": resolved, "scope": str(scope)}, grant, stop

    async def apply_resolution(self, db: AsyncSession, run: AgentRun, grant: dict) -> None:
        try:
            await save_session_grant(db, run, grant)
        except ApprovalPolicyConflictError as exc:
            raise RunConflictError(str(exc)) from exc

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
        if (
            kind != self.kind
            or interrupt.state != InterruptState.RESOLVED
            or interrupt.owner_id != run.owner_id
            or interrupt.run_id != run.id
            or interrupt.checkpoint_id != checkpoint_id
            or checkpoint_id != run.checkpoint_id
        ):
            return False
        if db is not None:
            facts = await resolve_run_policy_facts(db, run)
            if not facts.principal_active:
                return False
            principal = facts.principal
        else:
            principal = build_execution_principal_from_run(run)
        with suppress(ValueError):
            actual, saved = _normalize_actions(raw_payload.get("actions")), list((interrupt.payload or {}).get("actions") or [])
            if len(actual) != len(saved):
                return False
            for a, s in zip(actual, saved, strict=True):
                if a["call_id"] != s.get("call_id") or a["name"] != s.get("name") or a["name"] not in interrupt_allowed_names:
                    return False
                saved_ev = ApprovedActionEvidence.from_binding_dict(interrupt.id, a["call_id"], s.get("binding"))
                actual_ev = ApprovedActionEvidence.from_binding_dict(interrupt.id, a["call_id"], a.get("binding"))
                if saved_ev is None or actual_ev is None:
                    return False
                if saved_ev != actual_ev:
                    return False
                if saved_ev.tool_name != a["name"]:
                    return False
                if not verify_action_approval_evidence(
                    saved_ev,
                    spec=None,
                    principal=principal,
                    args_digest=actual_ev.args_digest,
                ):
                    return False
            return True
        return False

    async def before_resume(self, db: AsyncSession, run: AgentRun, interrupt: RunInterrupt, *, lease_token: str) -> None:
        del db, run, interrupt, lease_token


def register_tool_approval_interrupt_handler() -> None:
    register_interrupt_handler(ToolApprovalInterruptHandler())


def register_builtin_interrupt_handlers() -> None:
    register_interrupt_handler(UserQuestionInterruptHandler())
    register_interrupt_handler(DelegationInterruptHandler())
    register_interrupt_handler(TimerInterruptHandler())
    register_interrupt_handler(ExternalEventInterruptHandler())
    register_interrupt_handler(StagnationAlertInterruptHandler())
    register_interrupt_handler(ToolReconciliationInterruptHandler())
    register_interrupt_handler(ToolApprovalInterruptHandler())
    register_session_grant_event_recorder(_record_session_grant_event)
    register_deferred_resume_formatter(InterruptKind.TIMER, format_timer_resume_result)
    register_deferred_resume_formatter(InterruptKind.EXTERNAL_EVENT, format_external_event_resume_result)
    register_deferred_resume_formatter(InterruptKind.STAGNATION_ALERT, format_stagnation_alert_resume_result)


async def persist_interrupt(
    db: AsyncSession,
    run_id: str,
    attempt: AttemptRef,
    checkpoint_id: str,
    kind: InterruptKind,
    raw_payload: dict,
    *,
    ttl_seconds: int | None = None,
    expires_at: datetime | str | None = None,
    run_settings: RunRuntimeSettings | None = None,
) -> RunInterrupt:
    handler = get_interrupt_handler(kind)
    payload = await handler.prepare_payload(db, run_id, checkpoint_id, raw_payload)
    parsed_explicit_expires_at = parse_shanghai_naive_datetime(expires_at) if expires_at is not None else None
    if parsed_explicit_expires_at is None and ttl_seconds is None and kind == InterruptKind.TOOL_APPROVAL:
        for act in payload.get("actions") or ():
            if isinstance(act, Mapping) and isinstance(act.get("binding"), Mapping):
                parsed_from_binding = parse_shanghai_naive_datetime(act["binding"].get("expires_at"))
                if parsed_from_binding is not None:
                    parsed_explicit_expires_at = parsed_from_binding
                    break
    effective_ttl = ttl_seconds
    if effective_ttl is None and parsed_explicit_expires_at is not None:
        delta_s = int((parsed_explicit_expires_at - shanghai_now(naive=True)).total_seconds())
        effective_ttl = max(1, delta_s)
    had_prev = "_interrupt_run_settings" in db.info
    prev_settings = db.info.get("_interrupt_run_settings")
    if run_settings is not None:
        db.info["_interrupt_run_settings"] = run_settings
    try:
        created = await create_interrupt_request(
            db,
            run_id,
            attempt,
            checkpoint_id,
            kind=kind,
            payload=payload,
            event_details_builder=handler.event_details,
            ttl_seconds=effective_ttl,
        )
    finally:
        if had_prev:
            db.info["_interrupt_run_settings"] = prev_settings
        else:
            db.info.pop("_interrupt_run_settings", None)
    column_updated = False
    if parsed_explicit_expires_at is not None and created.expires_at != parsed_explicit_expires_at:
        created.expires_at = parsed_explicit_expires_at
        column_updated = True
    if created.resume_at is None and payload.get("resume_at") is not None:
        parsed_resume = parse_shanghai_naive_datetime(payload.get("resume_at"))
        if parsed_resume is not None:
            created.resume_at = parsed_resume
            column_updated = True
    if created.correlation_key is None and isinstance(payload.get("correlation_key"), str):
        cleaned_key = payload["correlation_key"].strip()[:128]
        if cleaned_key:
            created.correlation_key = cleaned_key
            column_updated = True
    if column_updated:
        await db.flush()
    for listener in iter_interrupt_persisted_listeners():
        await listener(db, created)
    return created


def _is_hidden_space_pending_interrupt(run: AgentRun, decision: RunAccessDecision, interrupt: RunInterrupt) -> bool:
    """协作空间内非审批人不可拉取待决人工中断（工具审批/提问）详情。"""
    return run.space_id is not None and not decision.can_approve and interrupt.state == InterruptState.PENDING and interrupt.kind != InterruptKind.DELEGATION


async def interrupt_output(
    db: AsyncSession,
    interrupt: RunInterrupt,
    owner_id: int,
    *,
    run_settings: RunRuntimeSettings | None = None,
    preloaded_access: tuple[AgentRun, RunAccessDecision] | None = None,
) -> dict:
    data = InterruptOut.model_validate(interrupt).model_dump(mode="json")
    if preloaded_access is not None:
        run, decision = preloaded_access
    else:
        run, decision = await get_accessible_run(db, interrupt.run_id, owner_id)
    handler = get_interrupt_handler(interrupt.kind)
    enriched = await handler.enrich_output(db, run, data, run.owner_id, run_settings=run_settings or RunRuntimeSettings())
    enriched["can_current_user_approve"] = bool(decision.can_approve and interrupt.state == InterruptState.PENDING)
    return enriched


async def list_visible_run_interrupts_output(
    db: AsyncSession,
    run_id: str,
    actor_id: int,
    *,
    state: str | None = None,
    run_settings: RunRuntimeSettings | None = None,
) -> list[dict]:
    """按当前用户权限列出指定 Run 可见的中断输出（空间内非审批人自动过滤待决人工审批卡）。"""
    run, decision = await get_accessible_run(db, run_id, actor_id)
    statement = select(RunInterrupt).where(RunInterrupt.run_id == run_id)
    if state is not None:
        statement = statement.where(RunInterrupt.state == state)
    rows = list((await db.scalars(statement.order_by(RunInterrupt.create_time.asc(), RunInterrupt.id.asc()))).all())
    active_settings = run_settings or RunRuntimeSettings()
    outputs: list[dict] = []
    for row in rows:
        if _is_hidden_space_pending_interrupt(run, decision, row):
            continue
        outputs.append(
            await interrupt_output(
                db,
                row,
                actor_id,
                run_settings=active_settings,
                preloaded_access=(run, decision),
            )
        )
    return outputs


async def get_visible_run_interrupt_output(
    db: AsyncSession,
    run_id: str,
    interrupt_id: str,
    actor_id: int,
    *,
    run_settings: RunRuntimeSettings | None = None,
) -> dict | None:
    """按当前用户权限查询单条中断详情（空间内非审批人访问待决人工中断抛出 PermissionError）。"""
    run, decision = await get_accessible_run(db, run_id, actor_id)
    row = await db.scalar(
        select(RunInterrupt).where(
            RunInterrupt.id == interrupt_id,
            RunInterrupt.run_id == run_id,
        )
    )
    if row is None:
        return None
    if _is_hidden_space_pending_interrupt(run, decision, row):
        raise PermissionError(decision.denial_reason or "当前用户无权查看或审批该运行中断")
    return await interrupt_output(
        db,
        row,
        actor_id,
        run_settings=run_settings or RunRuntimeSettings(),
        preloaded_access=(run, decision),
    )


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
        select(RunInterrupt).where(RunInterrupt.run_id == run_id).order_by(RunInterrupt.create_time.desc(), RunInterrupt.id.desc()).limit(1)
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
        latest = await db.scalar(
            select(RunInterrupt).where(RunInterrupt.id == interrupt.id).execution_options(populate_existing=True)
        )
        if latest is not None and latest.state == next_state and latest.resolution == resolution:
            return latest
        raise RunConflictError("中断请求已被处理")
    if grant:
        apply_grant = {**grant, "reconciled_by": owner_id} if interrupt.kind == InterruptKind.TOOL_RECONCILIATION else grant
        await handler.apply_resolution(db, run, apply_grant)
    if cancel_run:
        await transition_run_state(db, run, RunState.CANCELLED, now=now, failure_code="interrupt_cancelled")
    elif next_state == InterruptState.RESOLVED:
        # 原子围栏：确保并发取消与批准不会同时消费同一中断，版本 CAS 失败将整事务回滚
        run_fence = await db.execute(
            update(AgentRun)
            .where(
                AgentRun.id == run.id,
                AgentRun.state == RunState.INTERRUPTED,
                AgentRun.checkpoint_id == interrupt.checkpoint_id,
                AgentRun.version == run.version,
            )
            .values(version=run.version + 1)
            .execution_options(synchronize_session=False)
        )
        if run_fence.rowcount != 1:
            raise RunConflictError("运行状态已变化，当前中断决议未生效")
        run.version += 1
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
    if interrupt.kind == InterruptKind.TIMER:
        raise RunConflictError("定时休眠中断由系统到期自动唤醒，不支持手动恢复")
    if interrupt.kind == InterruptKind.EXTERNAL_EVENT:
        raise RunConflictError("外部事件中断请通过外部事件回调接口触发恢复")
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


async def resolve_due_timer_interrupts(db: AsyncSession, *, limit: int = 100) -> int:
    """扫描已到期的 TIMER（及带超时兜底的 EXTERNAL_EVENT）中断，CAS 置 RESOLVED 并唤醒 Worker。"""
    if not 1 <= limit <= 1000:
        raise ValueError("无效的定时中断扫描数量")
    now = shanghai_now(naive=True)
    now_iso = shanghai_now().isoformat()
    due_rows = list(
        (
            await db.scalars(
                select(RunInterrupt)
                .where(
                    RunInterrupt.state == InterruptState.PENDING,
                    RunInterrupt.is_deleted == 0,
                    RunInterrupt.kind.in_((InterruptKind.TIMER, InterruptKind.EXTERNAL_EVENT)),
                    RunInterrupt.resume_at.is_not(None),
                    RunInterrupt.resume_at <= now,
                )
                .order_by(RunInterrupt.resume_at.asc(), RunInterrupt.id.asc())
                .limit(limit)
            )
        ).all()
    )
    resolved_count = 0
    for interrupt in due_rows:
        run = await db.get(AgentRun, interrupt.run_id)
        if run is None or run.state != RunState.INTERRUPTED or run.checkpoint_id != interrupt.checkpoint_id:
            continue
        is_fallback = interrupt.kind == InterruptKind.EXTERNAL_EVENT
        resolution = {
            "decision": InterruptDecision.RESOLVE.value,
            "trigger": "timer_fallback" if is_fallback else "timer_due",
            "timed_out": is_fallback,
            "resumed_at": now_iso,
        }
        res = await db.execute(
            update(RunInterrupt)
            .where(
                RunInterrupt.id == interrupt.id,
                RunInterrupt.state == InterruptState.PENDING,
                RunInterrupt.is_deleted == 0,
            )
            .values(
                state=InterruptState.RESOLVED,
                resolution=resolution,
                resolved_at=now,
            )
            .execution_options(synchronize_session=False)
        )
        if res.rowcount != 1:
            continue
        await db.refresh(interrupt)
        queue_run_notification(db, run.id)
        queue_worker_wakeup(db, "timer_interrupt_resolved")
        for listener in iter_interrupt_resolved_listeners():
            await listener(db, run, interrupt)
        resolved_count += 1
    return resolved_count


async def resolve_external_event_interrupt(
    db: AsyncSession,
    correlation_key: str,
    *,
    actor_id: int,
    event_payload: Mapping[str, Any] | None = None,
    idempotency_key: str | None = None,
) -> list[RunInterrupt]:
    """在严格租户隔离与运行审批权限校验下，将匹配 correlation_key 的 pending EXTERNAL_EVENT 置 RESOLVED 并唤醒 Worker。"""
    cleaned_key = (correlation_key or "").strip()
    if not cleaned_key or len(cleaned_key) > 128:
        raise ValueError("外部事件关联键无效（需为 1~128 字符）")
    cleaned_idem = (idempotency_key or "").strip()[:128] or None

    pending_rows = list(
        (
            await db.scalars(
                select(RunInterrupt)
                .where(
                    RunInterrupt.kind == InterruptKind.EXTERNAL_EVENT,
                    RunInterrupt.state == InterruptState.PENDING,
                    RunInterrupt.correlation_key == cleaned_key,
                    RunInterrupt.is_deleted == 0,
                )
                .order_by(RunInterrupt.create_time.asc(), RunInterrupt.id.asc())
            )
        ).all()
    )

    if not pending_rows:
        if cleaned_idem is not None:
            replayed_candidates = list(
                (
                    await db.scalars(
                        select(RunInterrupt)
                        .where(
                            RunInterrupt.kind == InterruptKind.EXTERNAL_EVENT,
                            RunInterrupt.state == InterruptState.RESOLVED,
                            RunInterrupt.correlation_key == cleaned_key,
                            RunInterrupt.is_deleted == 0,
                        )
                        .order_by(RunInterrupt.resolved_at.desc(), RunInterrupt.id.desc())
                        .limit(20)
                    )
                ).all()
            )
            replayed: list[RunInterrupt] = []
            for item in replayed_candidates:
                if isinstance(item.resolution, Mapping) and item.resolution.get("idempotency_key") == cleaned_idem:
                    try:
                        _run, access = await get_accessible_run(db, item.run_id, actor_id)
                    except RunNotFoundError:
                        continue
                    if access.can_approve:
                        replayed.append(item)
            if replayed:
                return replayed
        raise RunNotFoundError("未找到匹配该关联键的待触发外部事件中断")

    now = shanghai_now(naive=True)
    now_iso = shanghai_now().isoformat()
    resolved_items: list[RunInterrupt] = []
    denied_any = False

    for interrupt in pending_rows:
        try:
            run, access = await get_accessible_run(db, interrupt.run_id, actor_id)
        except RunNotFoundError:
            denied_any = True
            continue
        if not access.can_approve:
            denied_any = True
            continue
        if run.state != RunState.INTERRUPTED or run.checkpoint_id != interrupt.checkpoint_id:
            continue
        resolution: dict[str, Any] = {
            "decision": InterruptDecision.RESOLVE.value,
            "trigger": "external_event",
            "correlation_key": cleaned_key,
            "event_payload": dict(event_payload or {}),
            "received_at": now_iso,
            "timed_out": False,
        }
        if cleaned_idem is not None:
            resolution["idempotency_key"] = cleaned_idem
        res = await db.execute(
            update(RunInterrupt)
            .where(
                RunInterrupt.id == interrupt.id,
                RunInterrupt.state == InterruptState.PENDING,
                RunInterrupt.is_deleted == 0,
            )
            .values(
                state=InterruptState.RESOLVED,
                resolution=resolution,
                resolved_by=actor_id,
                resolved_at=now,
            )
            .execution_options(synchronize_session=False)
        )
        if res.rowcount != 1:
            continue
        await db.refresh(interrupt)
        queue_run_notification(db, run.id)
        queue_worker_wakeup(db, "external_event_resolved")
        for listener in iter_interrupt_resolved_listeners():
            await listener(db, run, interrupt)
        resolved_items.append(interrupt)

    if not resolved_items:
        if denied_any:
            raise PermissionError("当前用户无权触发该外部事件对应的运行恢复")
        raise RunConflictError("外部事件中断状态已变化，请刷新后确认")
    return resolved_items
