# -*- coding: utf-8 -*-
"""统一中断注册表与 5 类活跃中断处理器。"""

from collections.abc import Mapping, Set as AbstractSet
from contextlib import suppress
from datetime import datetime, timedelta
import json
from typing import Any, Protocol
from zoneinfo import ZoneInfo

from pydantic import ValidationError
from pydantic_ai_harness.ask_user import AskUserAnswer, AskUserRequest, AskUserResponse, Question, ask_user_result, check_response
from sqlalchemy import or_, select, update
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.enums.run import InterruptDecision, InterruptKind, InterruptState, RunEventType, RunState
from app.core.enums.tool import SessionApprovalScope
from app.core.execution import parse_shanghai_naive_datetime
from app.core.registry import PluginRegistry, assert_plugin_registries_mutable
from app.core.security import build_execution_principal_from_run
from app.core.settings import RunRuntimeSettings
from app.models.base import shanghai_now
from app.models.run import AgentRun, AgentRunEvent, RunInterrupt, RunStepSnapshot, RunToolAction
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
from app.services.runtime.attempts import AttemptRef, allocate_event_sequences, queue_run_notification, queue_worker_wakeup, transition_run_state
from app.services.runtime.contracts import (
    RunAccessDecision,
    RunConflictError,
    RunNotFoundError,
    iter_interrupt_persisted_listeners,
    iter_interrupt_resolved_listeners,
)
from app.services.runtime.lifecycle import create_interrupt_request, get_accessible_run
from app.services.tools.bindings import register_deferred_resume_formatter
from app.services.tools.invocation import reconcile_unknown_action

_SHANGHAI_TZ = ZoneInfo("Asia/Shanghai")


def compute_approval_interrupt_expiry(run_settings: RunRuntimeSettings | None = None, *, now: datetime | None = None) -> tuple[int, datetime]:
    raw = getattr(run_settings, "interrupt_ttl_seconds", None) if run_settings is not None else None
    ttl = raw if (isinstance(raw, int) and not isinstance(raw, bool) and raw > 0) else DEFAULT_ACTION_APPROVAL_TTL_SECONDS
    return ttl, (now if now is not None else shanghai_now()).replace(microsecond=0) + timedelta(seconds=ttl)


class InterruptHandler(Protocol):
    kind: InterruptKind

    async def prepare_payload(self, db: AsyncSession, run_id: str, checkpoint_id: str, raw_payload: dict) -> dict: ...
    def event_details(self, interrupt_id: str, payload: dict, expires_at: str | None) -> dict: ...
    async def enrich_output(self, db: AsyncSession, run: AgentRun, data: dict, owner_id: int, *, run_settings: RunRuntimeSettings) -> dict: ...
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
    async def before_resume(self, db: AsyncSession, run: AgentRun, interrupt: RunInterrupt, *, lease_token: str) -> None: ...


class _BaseInterruptHandler:
    kind: InterruptKind
    default_allowed_scopes: tuple[SessionApprovalScope, ...] = ()
    manual_resolve_error: str = "该中断由系统自动恢复，不支持人工提交"

    def event_details(self, interrupt_id: str, payload: dict, expires_at: str | None) -> dict:
        return {"version": 1, "kind": self.kind.value, "interrupt_id": interrupt_id, "expires_at": expires_at, **payload}

    async def enrich_output(self, db: AsyncSession, run: AgentRun, data: dict, owner_id: int, *, run_settings: RunRuntimeSettings) -> dict:
        del db, run, owner_id, run_settings
        data["allowed_scopes"] = list(self.default_allowed_scopes)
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
        raise ValueError(self.manual_resolve_error)

    async def apply_resolution(self, db: AsyncSession, run: AgentRun, grant: dict) -> None:
        del db, run, grant

    async def before_resume(self, db: AsyncSession, run: AgentRun, interrupt: RunInterrupt, *, lease_token: str) -> None:
        del db, run, interrupt, lease_token


def _normalize_native_questions(raw_payload: Mapping[str, Any]) -> tuple[list[dict[str, Any]], dict[str, Any]]:
    raw_questions = raw_payload.get("questions")
    try:
        if isinstance(raw_questions, list) and raw_questions:
            validated = [Question.model_validate(item) for item in raw_questions]
        elif isinstance(raw_payload.get("question"), str):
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
        else:
            raise ValueError("提问中断缺少有效的问题定义")
    except ValidationError as exc:
        raise ValueError("提问中断参数无效") from exc
    first = validated[0]
    return [q.model_dump(mode="json") for q in validated], {
        "header": first.header,
        "question": first.question,
        "options": [{"label": o.label, "description": o.description} for o in first.options],
        "allow_multiple": first.multi_select,
        "allow_custom": True,
        "custom_placeholder": None,
    }


def format_ask_user_resolution_text(resolution: Any) -> str:
    if not isinstance(resolution, Mapping):
        return ""
    payload: Mapping[str, Any] = resolution["answer"] if isinstance(resolution.get("answer"), Mapping) else resolution
    if isinstance(payload.get("text"), str) and payload["text"].strip():
        return payload["text"].strip()
    if isinstance(raw_answers := payload.get("answers"), Mapping):
        if parts := [f"{k}: {v}" for k, v in raw_answers.items() if str(v).strip()]:
            return "\n".join(parts)
    if isinstance(raw_answers, list) and raw_answers:
        parts = []
        for e in raw_answers:
            if isinstance(e, Mapping):
                hdr, rs = str(e.get("header") or e.get("question") or "").strip(), e.get("selected")
                sel = (
                    [str(v).strip() for v in rs if str(v).strip()]
                    if isinstance(rs, list)
                    else ([str(rs).strip()] if isinstance(rs, str) and rs.strip() else [])
                )
                rc = e.get("custom_answer") or e.get("custom_text") or e.get("answer") or e.get("value")
                cust = ", ".join(str(x).strip() for x in rc if str(x).strip()) if isinstance(rc, list) else str(rc or "").strip()
                if chunks := [*sel, *([cust] if cust else [])]:
                    parts.append(f"{hdr}: {', '.join(chunks)}" if hdr else ", ".join(chunks))
            elif str(e).strip():
                parts.append(str(e).strip())
        if parts:
            return "\n".join(parts)
    rs = payload.get("selected")
    sel = [str(v).strip() for v in rs if str(v).strip()] if isinstance(rs, list) else []
    cust = str(payload.get("custom_text") or payload.get("custom_answer") or "").strip()
    if sel or cust:
        return ", ".join([*sel, *([cust] if cust else [])])
    if payload is resolution and set(payload.keys()) <= {"decision", "scope"}:
        return ""
    return dumped if (dumped := json.dumps(dict(payload), ensure_ascii=False, default=str)) != "{}" else ""


def _parse_answer_to_response(questions: tuple[Question, ...], raw_answer: Mapping[str, Any]) -> AskUserResponse:
    if isinstance(raw_answers := raw_answer.get("answers"), list) and raw_answers:
        parsed_items: list[AskUserAnswer] = []
        for entry in raw_answers:
            if not isinstance(entry, Mapping):
                raise ValueError("提问回答项格式无效")
            hdr, sel = str(entry.get("header") or "").strip(), tuple(dict.fromkeys(str(v).strip() for v in (entry.get("selected") or ()) if str(v).strip()))
            cust = str(entry.get("custom_answer") or entry.get("custom_text") or "").strip() or None
            parsed_items.append(AskUserAnswer(header=hdr, selected=sel, note=(cust,) if cust else ()) if sel else AskUserAnswer(header=hdr, custom_answer=cust))
        resp = AskUserResponse(answers=tuple(parsed_items))
        check_response(AskUserRequest(questions=questions), resp)
        return resp
    sel = tuple(dict.fromkeys(str(v).strip() for v in (raw_answer.get("selected") or ()) if str(v).strip()))
    cust = str(raw_answer.get("custom_text") or raw_answer.get("custom_answer") or "").strip() or None
    if not sel and cust is None:
        raise ValueError("请至少选择一个选项或填写补充说明")
    answers = tuple(
        (AskUserAnswer(header=q.header, selected=sel, note=(cust,) if cust else ()) if sel else AskUserAnswer(header=q.header, custom_answer=cust))
        if idx == 0
        else AskUserAnswer(header=q.header, custom_answer=cust or "已同前项确认")
        for idx, q in enumerate(questions)
    )
    resp = AskUserResponse(answers=answers)
    check_response(AskUserRequest(questions=questions), resp)
    return resp


def build_native_ask_user_result(payload: Mapping[str, Any], resolution: Mapping[str, Any]) -> Any:
    dumped, _ = _normalize_native_questions(payload)
    req = AskUserRequest(questions=(questions := tuple(Question.model_validate(i) for i in dumped)), id=str(payload.get("request_id") or "ask_user"))
    if str(resolution.get("decision") or "") in {InterruptDecision.STOP, InterruptDecision.REJECT}:
        return ask_user_result(req, AskUserResponse(cancelled=True))
    if not isinstance(raw_ans := resolution.get("answer"), Mapping):
        raise ValueError("缺少有效的提问回答")
    return ask_user_result(req, _parse_answer_to_response(questions, raw_ans))


_RECONCILIATION_CHOICES = {"确认成功": "confirm_succeeded", "确认未发生": "confirm_not_executed", "结束为未解决": "close_unresolved"}


def reconciliation_question(action: RunToolAction) -> dict[str, Any]:
    return {
        "kind": InterruptKind.USER_QUESTION.value,
        "reconcile_action_id": action.id,
        "raw_payload": {
            "header": "核对写入结果",
            "question": f"无法确认 {action.tool_name}（调用 {action.tool_call_id}）是否生效。请核对目标系统后选择结果。本次不会自动重试。",
            "options": [
                {"label": label, "description": desc}
                for label, desc in zip(_RECONCILIATION_CHOICES, ("已核实操作成功", "已核实操作没有发生", "仍无法确认，保留未解决记录"), strict=True)
            ],
        },
    }


class UserQuestionInterruptHandler(_BaseInterruptHandler):
    kind, default_allowed_scopes = InterruptKind.USER_QUESTION, (SessionApprovalScope.ONCE,)

    async def prepare_payload(self, db: AsyncSession, run_id: str, checkpoint_id: str, raw_payload: dict) -> dict:
        del db, run_id, checkpoint_id
        questions, compat = _normalize_native_questions(raw_payload)
        return {
            "question": compat,
            "questions": questions,
            **({"request_id": raw_payload["request_id"]} if isinstance(raw_payload.get("request_id"), str) and raw_payload["request_id"] else {}),
        }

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
        if (
            scope != SessionApprovalScope.ONCE
            or decisions is not None
            or decision not in {InterruptDecision.ANSWER, InterruptDecision.STOP, InterruptDecision.REJECT}
        ):
            raise ValueError("提问中断仅支持提交回答或停止任务")
        if decision in {InterruptDecision.STOP, InterruptDecision.REJECT}:
            if answer is not None:
                raise ValueError("停止提问不能附带回答")
            return InterruptState.CANCELLED, {"decision": decision, "scope": str(scope)}, {}, True
        if not isinstance(answer, dict):
            raise ValueError("提问回答格式无效")
        dumped, _ = _normalize_native_questions(interrupt.payload or {})
        _parse_answer_to_response(tuple(Question.model_validate(i) for i in dumped), answer)
        return InterruptState.RESOLVED, {"decision": decision, "answer": dict(answer), "scope": str(scope)}, {}, False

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
        if kind != self.kind:
            return False
        q, _ = _normalize_native_questions(raw_payload)
        sq, _ = _normalize_native_questions(interrupt.payload or {})
        return (
            checkpoint_id == run.checkpoint_id
            and interrupt.state == InterruptState.RESOLVED
            and isinstance((interrupt.resolution or {}).get("answer"), dict)
            and q == sq
        )


class DelegationInterruptHandler(_BaseInterruptHandler):
    kind, manual_resolve_error = InterruptKind.DELEGATION, "委派中断由成员运行完成后自动恢复，不支持人工提交"

    async def prepare_payload(self, db: AsyncSession, run_id: str, checkpoint_id: str, raw_payload: dict) -> dict:
        del db, run_id, checkpoint_id
        cids, wait_mode = raw_payload.get("child_run_ids"), raw_payload.get("wait_mode", "all")
        if not isinstance(cids, list) or not cids or any(not isinstance(i, str) or not i for i in cids):
            raise ValueError("无效的委派中断载荷")
        if wait_mode not in {"all", "any"}:
            raise ValueError("无效的委派等待模式")
        payload: dict[str, Any] = {
            "child_run_ids": list(dict.fromkeys(cids)),
            "wait_mode": wait_mode,
            **{k: raw_payload[k] for k in ("tool_call_id", "tool_name") if isinstance(raw_payload.get(k), str) and raw_payload[k]},
        }
        if groups := raw_payload.get("delegation_groups"):
            payload["delegation_groups"] = groups
        if isinstance(raw_payload.get("map_config"), Mapping):
            payload["map_config"] = dict(raw_payload["map_config"])
        return payload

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
        saved, norm_ids = (
            interrupt.payload or {},
            list(dict.fromkeys(raw_payload["child_run_ids"])) if isinstance(raw_payload.get("child_run_ids"), list) else [],
        )
        return (
            kind == self.kind
            and checkpoint_id == run.checkpoint_id
            and interrupt.state == InterruptState.RESOLVED
            and isinstance((interrupt.resolution or {}).get("results"), list)
            and raw_payload.get("delegation_groups") == saved.get("delegation_groups")
            and norm_ids == saved.get("child_run_ids")
            and raw_payload.get("wait_mode", "all") == saved.get("wait_mode", "all")
        )


class TimerInterruptHandler(_BaseInterruptHandler):
    kind, manual_resolve_error = InterruptKind.TIMER, "定时休眠中断由系统到期自动唤醒，不支持人工提交"

    async def prepare_payload(self, db: AsyncSession, run_id: str, checkpoint_id: str, raw_payload: dict) -> dict:
        del db, run_id, checkpoint_id
        if (resume_dt := parse_shanghai_naive_datetime(raw_payload.get("resume_at"))) is None:
            raise ValueError("定时休眠中断缺少有效的 resume_at 恢复时间")
        return {"resume_at": resume_dt.replace(tzinfo=_SHANGHAI_TZ).isoformat(), "reason": str(raw_payload.get("reason") or "定时休眠等待恢复").strip()[:512]}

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
            kind == self.kind and checkpoint_id == run.checkpoint_id and interrupt.state == InterruptState.RESOLVED and isinstance(interrupt.resolution, dict)
        )


class ExternalEventInterruptHandler(_BaseInterruptHandler):
    kind, manual_resolve_error = InterruptKind.EXTERNAL_EVENT, "外部事件中断请通过外部事件回调接口 POST /runs/events/{correlation_key} 触发恢复"

    async def prepare_payload(self, db: AsyncSession, run_id: str, checkpoint_id: str, raw_payload: dict) -> dict:
        del db, run_id, checkpoint_id
        if not (key := str(raw_payload.get("correlation_key") or "").strip()) or len(key) > 128:
            raise ValueError("外部事件中断缺少有效的 correlation_key（1~128 字符）")
        payload: dict[str, Any] = {"correlation_key": key, "reason": str(raw_payload.get("reason") or "等待外部事件回调触发").strip()[:512]}
        if (rdt := parse_shanghai_naive_datetime(raw_payload.get("resume_at"))) is not None:
            payload["resume_at"] = rdt.replace(tzinfo=_SHANGHAI_TZ).isoformat()
        return payload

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
        saved_k, raw_k = (interrupt.payload or {}).get("correlation_key"), raw_payload.get("correlation_key")
        return (
            kind == self.kind
            and checkpoint_id == run.checkpoint_id
            and interrupt.state == InterruptState.RESOLVED
            and isinstance(interrupt.resolution, dict)
            and (not raw_k or str(raw_k).strip() == str(saved_k or "").strip())
        )


def _normalize_actions(raw_actions: Any) -> list[dict[str, Any]]:
    if not isinstance(raw_actions, list) or not raw_actions or len(raw_actions) > 20:
        raise ValueError("无效的审批动作列表")
    out: list[dict[str, Any]] = []
    for raw in raw_actions:
        if not isinstance(raw, dict) or not (isinstance(raw.get("name"), str) and raw["name"]) or not (isinstance(raw.get("call_id"), str) and raw["call_id"]):
            raise ValueError("审批动作缺少有效的工具名称或调用 ID")
        out.append(
            {
                "name": raw["name"],
                "call_id": raw["call_id"],
                **{
                    k: raw[k]
                    for k in ("preview", "display_name", "call_kind", "resource_id", "connection_id", "remote_name", "binding", "action_id")
                    if raw.get(k) is not None
                },
            }
        )
    return out


class ToolApprovalInterruptHandler(_BaseInterruptHandler):
    kind, default_allowed_scopes = InterruptKind.TOOL_APPROVAL, (SessionApprovalScope.ONCE,)

    async def prepare_payload(self, db: AsyncSession, run_id: str, checkpoint_id: str, raw_payload: dict) -> dict:
        del db, run_id, checkpoint_id
        return {"actions": _normalize_actions(raw_payload.get("actions"))}

    async def enrich_output(self, db: AsyncSession, run: AgentRun, data: dict, owner_id: int, *, run_settings: RunRuntimeSettings) -> dict:
        actions, allowed = list((data.get("payload") or {}).get("actions") or []), [SessionApprovalScope.ONCE]
        for scope in (SessionApprovalScope.TOOL,) if run.space_id is not None else (SessionApprovalScope.TOOL, SessionApprovalScope.ALL):
            with suppress(ValueError, ApprovalPolicyConflictError):
                await prepare_session_grant(db, run, actions, scope, run_settings=run_settings)
                allowed.append(scope)
        data["allowed_scopes"] = allowed
        names = (
            await resolve_owned_artifact_names(db, owner_id, rids) if (rids := [a["resource_id"] for a in actions if a.get("resource_id") is not None]) else {}
        )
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
            for action, dec in zip(actions, resolved, strict=True):
                if dec == "approve":
                    cid = str(action.get("call_id") or "").strip() if isinstance(action, Mapping) else ""
                    if not cid or validate_approved_action_binding(interrupt.id, action, expected_tenant_id=int(run.tenant_id), now=now_aware) is None:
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
        facts = await resolve_run_policy_facts(db, run) if db is not None else None
        if facts is not None and not facts.principal_active:
            return False
        principal = facts.principal if facts is not None else build_execution_principal_from_run(run)
        with suppress(ValueError):
            actual, saved = _normalize_actions(raw_payload.get("actions")), list((interrupt.payload or {}).get("actions") or [])
            if len(actual) != len(saved):
                return False
            for a, s in zip(actual, saved, strict=True):
                if a["call_id"] != s.get("call_id") or a["name"] != s.get("name") or a["name"] not in interrupt_allowed_names:
                    return False
                sev, aev = (
                    ApprovedActionEvidence.from_binding_dict(interrupt.id, a["call_id"], s.get("binding")),
                    ApprovedActionEvidence.from_binding_dict(interrupt.id, a["call_id"], a.get("binding")),
                )
                if (
                    sev is None
                    or aev is None
                    or sev != aev
                    or sev.tool_name != a["name"]
                    or not verify_action_approval_evidence(sev, spec=None, principal=principal, args_digest=aev.args_digest)
                ):
                    return False
            return True
        return False


def format_timer_resume_result(payload: Mapping[str, Any], resolution: Mapping[str, Any]) -> str:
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
    ep = resolution.get("event_payload")
    return json.dumps(
        {
            "resumed": True,
            "trigger": str(resolution.get("trigger") or "external_event"),
            "correlation_key": payload.get("correlation_key"),
            "timed_out": bool(resolution.get("timed_out", False)),
            "event_payload": ep if isinstance(ep, Mapping) else {},
            "received_at": resolution.get("received_at") or resolution.get("resumed_at"),
            "reason": payload.get("reason"),
        },
        ensure_ascii=False,
    )


_INTERRUPT_HANDLERS: PluginRegistry[InterruptKind, InterruptHandler] = PluginRegistry("runtime.interrupts.handlers")


def get_interrupt_handler(kind: str | InterruptKind) -> InterruptHandler:
    parsed = InterruptKind(kind)
    if (handler := _INTERRUPT_HANDLERS.get(parsed)) is None:
        raise ValueError(f"未注册的中断处理器类型: {parsed.value}")
    return handler


def register_builtin_interrupt_handlers() -> None:
    assert_plugin_registries_mutable()
    for cls in (UserQuestionInterruptHandler, DelegationInterruptHandler, TimerInterruptHandler, ExternalEventInterruptHandler, ToolApprovalInterruptHandler):
        h = cls()
        _INTERRUPT_HANDLERS.register(h.kind, h)

    async def _rec(db: AsyncSession, run: AgentRun, details: dict[str, Any]) -> None:
        db.add(
            AgentRunEvent(
                tenant_id=int(run.tenant_id),
                run_id=run.id,
                sequence=await allocate_event_sequences(db, run.id, 1),
                protocol_version=1,
                event_type=RunEventType.APPROVAL_POLICY_CHANGED,
                state=run.state,
                details=details,
            )
        )

    register_session_grant_event_recorder(_rec)
    register_deferred_resume_formatter(InterruptKind.TIMER, format_timer_resume_result)
    register_deferred_resume_formatter(InterruptKind.EXTERNAL_EVENT, format_external_event_resume_result)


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
    exp_dt = parse_shanghai_naive_datetime(expires_at) if expires_at is not None else None
    if exp_dt is None and ttl_seconds is None and kind == InterruptKind.TOOL_APPROVAL:
        for act in payload.get("actions") or ():
            if (
                isinstance(act, Mapping)
                and isinstance(act.get("binding"), Mapping)
                and (exp_dt := parse_shanghai_naive_datetime(act["binding"].get("expires_at"))) is not None
            ):
                break
    eff_ttl = ttl_seconds if ttl_seconds is not None else (max(1, int((exp_dt - shanghai_now(naive=True)).total_seconds())) if exp_dt is not None else None)
    had_prev, prev = "_interrupt_run_settings" in db.info, db.info.get("_interrupt_run_settings")
    if run_settings is not None:
        db.info["_interrupt_run_settings"] = run_settings
    try:
        created = await create_interrupt_request(
            db, run_id, attempt, checkpoint_id, kind=kind, payload=payload, event_details_builder=handler.event_details, ttl_seconds=eff_ttl
        )
    finally:
        db.info.__setitem__("_interrupt_run_settings", prev) if had_prev else db.info.pop("_interrupt_run_settings", None)
    if exp_dt is not None and created.expires_at != exp_dt:
        created.expires_at = exp_dt
    if created.resume_at is None and payload.get("resume_at") is not None:
        created.resume_at = parse_shanghai_naive_datetime(payload.get("resume_at"))
    if created.correlation_key is None and isinstance(payload.get("correlation_key"), str) and payload["correlation_key"].strip():
        created.correlation_key = payload["correlation_key"].strip()[:128]
    await db.flush()
    for listener in iter_interrupt_persisted_listeners():
        await listener(db, created)
    return created


async def interrupt_output(
    db: AsyncSession,
    interrupt: RunInterrupt,
    owner_id: int,
    *,
    run_settings: RunRuntimeSettings | None = None,
    preloaded_access: tuple[AgentRun, RunAccessDecision] | None = None,
) -> dict:
    data = InterruptOut.model_validate(interrupt).model_dump(mode="json")
    run, decision = preloaded_access if preloaded_access is not None else await get_accessible_run(db, interrupt.run_id, owner_id)
    enriched = await get_interrupt_handler(interrupt.kind).enrich_output(db, run, data, run.owner_id, run_settings=run_settings or RunRuntimeSettings())
    enriched["can_current_user_approve"] = bool(decision.can_approve and interrupt.state == InterruptState.PENDING)
    return enriched


async def list_visible_run_interrupts_output(
    db: AsyncSession, run_id: str, actor_id: int, *, state: str | None = None, run_settings: RunRuntimeSettings | None = None
) -> list[dict]:
    run, decision = await get_accessible_run(db, run_id, actor_id)
    stmt = select(RunInterrupt).where(RunInterrupt.run_id == run_id)
    if state is not None:
        stmt = stmt.where(RunInterrupt.state == state)
    rows, cfg = list((await db.scalars(stmt.order_by(RunInterrupt.create_time.asc(), RunInterrupt.id.asc()))).all()), run_settings or RunRuntimeSettings()
    return [
        await interrupt_output(db, r, actor_id, run_settings=cfg, preloaded_access=(run, decision))
        for r in rows
        if not (run.space_id is not None and not decision.can_approve and r.state == InterruptState.PENDING and r.kind != InterruptKind.DELEGATION)
    ]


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
    if (
        intr := await db.scalar(
            select(RunInterrupt).where(RunInterrupt.run_id == run_id).order_by(RunInterrupt.create_time.desc(), RunInterrupt.id.desc()).limit(1)
        )
    ) is None:
        raise RunNotFoundError("中断请求不存在")
    if expected_interrupt_id is not None and intr.id != expected_interrupt_id:
        raise RunConflictError("中断请求已变化，请刷新后确认最新请求")
    handler = get_interrupt_handler(intr.kind)
    next_state, resolution, grant, cancel_run = await handler.validate_and_resolve(
        db, run, intr, decision, decisions=decisions, answer=answer, scope=scope, run_settings=run_settings or RunRuntimeSettings()
    )
    if intr.state != InterruptState.PENDING:
        if intr.resolution == resolution and intr.state == next_state:
            return intr
        raise RunConflictError("运行或中断状态已变化")
    now = shanghai_now(naive=True)
    if run.state != RunState.INTERRUPTED or run.checkpoint_id != intr.checkpoint_id:
        raise RunConflictError("运行或中断状态已变化")
    if intr.expires_at is not None and intr.expires_at <= now:
        raise RunConflictError("中断请求已过期")
    vals: dict[str, Any] = {
        "state": next_state,
        "resolution": resolution,
        "resolved_by": owner_id,
        "resolved_at": now,
        **({"ag_ui_run_id": protocol_run_id} if protocol_run_id else {}),
    }
    if (
        await db.execute(
            update(RunInterrupt)
            .where(
                RunInterrupt.id == intr.id, RunInterrupt.state == InterruptState.PENDING, or_(RunInterrupt.expires_at.is_(None), RunInterrupt.expires_at > now)
            )
            .values(**vals)
            .execution_options(synchronize_session=False)
        )
    ).rowcount != 1:
        latest = await db.scalar(select(RunInterrupt).where(RunInterrupt.id == intr.id).execution_options(populate_existing=True))
        if latest is not None and latest.state == next_state and latest.resolution == resolution:
            return latest
        raise RunConflictError("中断请求已被处理")
    if intr.kind == InterruptKind.USER_QUESTION and next_state == InterruptState.RESOLVED:
        # 仅接受服务端检查点绑定的本轮动作，模型生成的问题不能修改账本。
        snap = await db.get(RunStepSnapshot, intr.checkpoint_id)
        action_id = (snap.pending_interrupt_json or {}).get("reconcile_action_id") if snap is not None and snap.run_id == run.id else None
        if action_id:
            action = await db.get(RunToolAction, action_id)
            if action is None or action.run_id != run.id or action.tenant_id != run.tenant_id:
                raise RunConflictError("核对动作与运行不匹配")
            questions, _ = _normalize_native_questions(intr.payload or {})
            response = _parse_answer_to_response(tuple(Question.model_validate(q) for q in questions), resolution["answer"])
            selected = response.answers[0].selected
            if len(selected) != 1 or selected[0] not in _RECONCILIATION_CHOICES:
                raise ValueError("请明确选择一个核对结果")
            await reconcile_unknown_action(
                db,
                action_id,
                tenant_id=run.tenant_id,
                outcome=_RECONCILIATION_CHOICES[selected[0]],
                reconciled_by=owner_id,
                evidence=resolution["answer"],
                interrupt_id=intr.id,
            )
    if grant:
        await handler.apply_resolution(db, run, grant)
    if cancel_run:
        await transition_run_state(db, run, RunState.CANCELLED, now=now, failure_code="interrupt_cancelled")
    elif next_state == InterruptState.RESOLVED:
        if (
            await db.execute(
                update(AgentRun)
                .where(
                    AgentRun.id == run.id, AgentRun.state == RunState.INTERRUPTED, AgentRun.checkpoint_id == intr.checkpoint_id, AgentRun.version == run.version
                )
                .values(version=run.version + 1)
                .execution_options(synchronize_session=False)
            )
        ).rowcount != 1:
            raise RunConflictError("运行状态已变化，当前中断决议未生效")
        run.version += 1
        queue_worker_wakeup(db, "interrupt_resolved")
    await db.refresh(intr)
    for listener in iter_interrupt_resolved_listeners():
        await listener(db, run, intr)
    return intr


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
    if (intr := await db.get(RunInterrupt, interrupt_id)) is None or intr.run_id != run_id:
        raise RunNotFoundError("中断请求不存在")
    _, access = await get_accessible_run(db, run_id, owner_id)
    if not access.can_approve:
        raise PermissionError(access.denial_reason or "当前用户无权审批该运行中断")
    if intr.kind in (InterruptKind.DELEGATION, InterruptKind.TIMER, InterruptKind.EXTERNAL_EVENT):
        raise RunConflictError("该类型中断由系统或外部事件触发，不支持手动恢复")
    if str(intr.kind) != kind:
        raise ValueError(f"中断类型不匹配：当前中断为 {intr.kind}")
    return await resolve_interrupt(
        db, run_id, owner_id, decision, expected_interrupt_id=interrupt_id, decisions=decisions, answer=answer, scope=scope, run_settings=run_settings
    )


async def resolve_due_timer_interrupts(db: AsyncSession, *, limit: int = 100) -> int:
    if not 1 <= limit <= 1000:
        raise ValueError("无效的定时中断扫描数量")
    now, now_iso, count = shanghai_now(naive=True), shanghai_now().isoformat(), 0
    for intr in (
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
    ).all():
        if (run := await db.get(AgentRun, intr.run_id)) is None or run.state != RunState.INTERRUPTED or run.checkpoint_id != intr.checkpoint_id:
            continue
        is_fb = intr.kind == InterruptKind.EXTERNAL_EVENT
        res = {"decision": InterruptDecision.RESOLVE.value, "trigger": "timer_fallback" if is_fb else "timer_due", "timed_out": is_fb, "resumed_at": now_iso}
        if (
            await db.execute(
                update(RunInterrupt)
                .where(RunInterrupt.id == intr.id, RunInterrupt.state == InterruptState.PENDING, RunInterrupt.is_deleted == 0)
                .values(state=InterruptState.RESOLVED, resolution=res, resolved_at=now)
                .execution_options(synchronize_session=False)
            )
        ).rowcount != 1:
            continue
        await db.refresh(intr)
        queue_run_notification(db, run.id)
        queue_worker_wakeup(db, "timer_interrupt_resolved")
        for listener in iter_interrupt_resolved_listeners():
            await listener(db, run, intr)
        count += 1
    return count


async def resolve_external_event_interrupt(
    db: AsyncSession, correlation_key: str, *, actor_id: int, event_payload: Mapping[str, Any] | None = None, idempotency_key: str | None = None
) -> list[RunInterrupt]:
    if not (cleaned_key := (correlation_key or "").strip()) or len(cleaned_key) > 128:
        raise ValueError("外部事件关联键无效（需为 1~128 字符）")
    cleaned_idem = (idempotency_key or "").strip()[:128] or None
    pending = list(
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
    if not pending:
        if cleaned_idem:
            replayed = []
            for item in (
                await db.scalars(
                    select(RunInterrupt)
                    .where(
                        RunInterrupt.kind == InterruptKind.EXTERNAL_EVENT,
                        RunInterrupt.state == InterruptState.RESOLVED,
                        RunInterrupt.correlation_key == cleaned_key,
                        RunInterrupt.is_deleted == 0,
                    )
                    .order_by(RunInterrupt.resolved_at.desc())
                    .limit(20)
                )
            ).all():
                if isinstance(item.resolution, Mapping) and item.resolution.get("idempotency_key") == cleaned_idem:
                    with suppress(RunNotFoundError):
                        if (await get_accessible_run(db, item.run_id, actor_id))[1].can_approve:
                            replayed.append(item)
            if replayed:
                return replayed
        raise RunNotFoundError("未找到匹配该关联键的待触发外部事件中断")
    now, now_iso, resolved, denied = shanghai_now(naive=True), shanghai_now().isoformat(), [], False
    for intr in pending:
        try:
            run, access = await get_accessible_run(db, intr.run_id, actor_id)
        except RunNotFoundError:
            denied = True
            continue
        if not access.can_approve:
            denied = True
            continue
        if run.state != RunState.INTERRUPTED or run.checkpoint_id != intr.checkpoint_id:
            continue
        res_payload: dict[str, Any] = {
            "decision": InterruptDecision.RESOLVE.value,
            "trigger": "external_event",
            "correlation_key": cleaned_key,
            "event_payload": dict(event_payload or {}),
            "received_at": now_iso,
            "timed_out": False,
            **({"idempotency_key": cleaned_idem} if cleaned_idem else {}),
        }
        if (
            await db.execute(
                update(RunInterrupt)
                .where(RunInterrupt.id == intr.id, RunInterrupt.state == InterruptState.PENDING, RunInterrupt.is_deleted == 0)
                .values(state=InterruptState.RESOLVED, resolution=res_payload, resolved_by=actor_id, resolved_at=now)
                .execution_options(synchronize_session=False)
            )
        ).rowcount != 1:
            continue
        await db.refresh(intr)
        queue_run_notification(db, run.id)
        queue_worker_wakeup(db, "external_event_resolved")
        for listener in iter_interrupt_resolved_listeners():
            await listener(db, run, intr)
        resolved.append(intr)
    if not resolved:
        raise (PermissionError("当前用户无权触发该外部事件对应的运行恢复") if denied else RunConflictError("外部事件中断状态已变化，请刷新后确认"))
    return resolved
