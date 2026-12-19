import asyncio
from collections.abc import Awaitable, Callable, Mapping
from contextlib import suppress
from dataclasses import replace
import json
import time
from typing import Any
from uuid import NAMESPACE_URL, uuid5

from loguru import logger
from pydantic_ai.exceptions import ApprovalRequired, CallDeferred, ModelRetry, ToolFailed
from pydantic_ai.messages import ToolCallPart, ToolReturn, ToolReturnPart
from pydantic_ai.tool_manager import ToolRetryError
from pydantic_ai.tools import ToolDenied
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from app.core.enums.run import RunCallFailure, RunCallKind, ToolActionState, ToolFailureDisposition, call_failure_message
from app.core.enums.tool import (
    CapabilityOperation,
    CapabilityResource,
    ToolAuthOutcome,
    ToolAuthReason,
    ToolEffect,
    ToolFeedbackFailure,
)
from app.core.security import ExecutionPrincipal
from app.core.settings import AppSettings
from app.models.run import AgentRun, RunToolAction
from app.services.runs.lifecycle import AttemptRef, RootBudgetExceededError, RunConflictError
from app.services.runs.tool_actions import (
    acquire_action_dispatch,
    apply_action_approval_decision,
    complete_action_dispatch,
    is_action_reconciled,
    list_run_blocking_unknown_actions,
    reset_not_sent_action_for_retry,
)
from app.services.tools.approval import (
    ApprovedActionEvidence,
    canonicalize_tool_arguments,
    is_session_tool_allowed,
    revoke_session_tool_grant,
    verify_action_approval_evidence,
)
from app.services.tools.authorization import (
    Capability,
    ResourceAuthorizationFact,
    ToolAuthorizationDecision,
    ToolBinding,
    build_auth_denial_json,
    compose_tool_authorization,
    get_resource_fact_resolver,
    infer_tool_capability,
    resolve_run_policy_facts,
    tighten_authorization_decisions,
)
from app.services.tools.execution import (
    AuthorizedInvocation,
    ExecutionBudget,
    RemoteCallTimeoutError,
    RemoteToolError,
    ScriptInputToolError,
    ToolArgumentsError,
    ToolCapacityError,
    ToolExecutionRuntime,
    ToolLeaseKind,
    effective_tool_timeout,
    is_confirmed_tool_error,
    record_tool_execution_metric,
    redact_sensitive_value,
    request_not_sent,
    tool_exception_failure,
    tool_execution_slot,
)
from app.services.tools.registry import (
    ToolContext,
    ToolSpec,
    bind_tool_context,
)

_RETRYABLE_TOOL_FAILURES = frozenset(
    {
        RunCallFailure.TIMEOUT,
        RunCallFailure.INVALID_ARGUMENTS,
        RunCallFailure.INPUT_REJECTED,
        RunCallFailure.RATE_LIMITED,
        RunCallFailure.CONNECTION_FAILED,
        RunCallFailure.REMOTE_ERROR,
        RunCallFailure.RESPONSE_LIMIT,
    }
)


class ToolExecutionTimeoutError(Exception):
    failure_code = RunCallFailure.TIMEOUT


def tool_error_content(
    exc: Exception,
    failure_code: RunCallFailure,
    *,
    timeout_seconds: int | None = None,
    has_background_commands: bool = True,
) -> str:
    if isinstance(exc, (ToolArgumentsError, ScriptInputToolError, RemoteToolError, RemoteCallTimeoutError)):
        return exc.message or str(exc)
    raw_detail = (exc.message if isinstance(exc, ModelRetry) else str(exc)).strip()
    if isinstance(exc, ModelRetry) and raw_detail:
        redacted_detail = redact_sensitive_value(raw_detail)
        detail_str = redacted_detail if isinstance(redacted_detail, str) else str(redacted_detail)
        parsed_feedback = None
        if detail_str.startswith("{") and len(detail_str) <= 16 * 1024:
            with suppress(ValueError, TypeError):
                candidate = json.loads(detail_str)
                if isinstance(candidate, dict) and isinstance(candidate.get("error"), str):
                    parsed_feedback = candidate
        if parsed_feedback is not None:
            return detail_str
        return json.dumps(
            {
                "error": failure_code.value,
                "message": detail_str[:2000],
                "retryable": failure_code in _RETRYABLE_TOOL_FAILURES,
            },
            ensure_ascii=False,
        )
    if raw_detail and failure_code in {RunCallFailure.INVALID_ARGUMENTS, RunCallFailure.INPUT_REJECTED}:
        detail = str(redact_sensitive_value(raw_detail))[:2000]
        return json.dumps(
            {
                "error": failure_code.value,
                "message": detail,
                "retryable": failure_code in _RETRYABLE_TOOL_FAILURES,
            },
            ensure_ascii=False,
        )
    if failure_code == RunCallFailure.TIMEOUT and timeout_seconds is not None and timeout_seconds > 0:
        timeout_tip = (
            "如为长耗时沙箱命令，请改用 start_command 后台启动并用 check_command 查询进度。"
            if has_background_commands
            else "请拆分任务、缩小处理规模或优化耗时后重试。"
        )
        return json.dumps(
            {
                "error": failure_code.value,
                "message": f"调用超过单次执行时限（当前上限 {timeout_seconds} 秒）。{timeout_tip}",
                "retryable": failure_code in _RETRYABLE_TOOL_FAILURES,
            },
            ensure_ascii=False,
        )
    return json.dumps(
        {
            "error": failure_code.value,
            "message": call_failure_message(failure_code),
            "retryable": failure_code in _RETRYABLE_TOOL_FAILURES,
        },
        ensure_ascii=False,
    )


async def run_governed_tool_call(
    *,
    sessions: async_sessionmaker[AsyncSession],
    run_id: str,
    owner_id: int | None,
    lease_token: str,
    settings: AppSettings,
    call: ToolCallPart,
    args: Mapping[str, Any],
    handler: Callable[[dict[str, Any]], Awaitable[Any]],
    spec: ToolSpec | None,
    active_skill_allowed: set[str] | None,
    managed_tool_names: frozenset[str],
    session_allowed_names: frozenset[str],
    approved_call_ids: set[str],
    tool_call_semaphore: asyncio.Semaphore,
    tool_timeout_seconds: int,
    batch_size: int,
    action_batch_size: int,
    control_plane: bool,
    approved_evidence: Mapping[str, ApprovedActionEvidence] | None = None,
    action_id: str | None = None,
    task_id: str | None = None,
    step_index: int | None = None,
) -> Any:
    del task_id, step_index

    async def run_inner() -> Any:
        return await _execute_governed_call(
            sessions=sessions,
            run_id=run_id,
            lease_token=lease_token,
            settings=settings,
            call=call,
            args=args,
            handler=handler,
            spec=spec,
            active_skill_allowed=active_skill_allowed,
            managed_tool_names=managed_tool_names,
            session_allowed_names=session_allowed_names,
            approved_call_ids=approved_call_ids,
            approved_evidence=approved_evidence,
            action_id=action_id,
            tool_timeout_seconds=tool_timeout_seconds,
            batch_size=batch_size,
            action_batch_size=action_batch_size,
            control_plane=control_plane,
        )

    if control_plane or (spec is not None and not spec.uses_execution_slot):
        return await run_inner()

    async with tool_call_semaphore:
        resolved_owner = owner_id
        if resolved_owner is None:
            async with sessions() as db:
                run = await db.get(AgentRun, run_id)
                if run is None:
                    raise PermissionError("运行不存在")
                resolved_owner = run.owner_id
        try:
            async with tool_execution_slot(
                resolved_owner,
                run_id,
                ToolLeaseKind.CALL,
                tool_timeout_seconds,
                settings=settings.run,
            ):
                return await run_inner()
        except ToolCapacityError as exc:
            raise ModelRetry(
                json.dumps(
                    {
                        "error": RunCallFailure.RATE_LIMITED.value,
                        "message": "工具并发资源繁忙（排队等待超时），本次调用未发送；请减少单轮并行工具调用数量改为串行执行，或稍后重试。",
                        "retryable": True,
                    },
                    ensure_ascii=False,
                )
            ) from exc


async def _execute_governed_call(
    *,
    sessions: async_sessionmaker[AsyncSession],
    run_id: str,
    lease_token: str,
    settings: AppSettings,
    call: ToolCallPart,
    args: Mapping[str, Any],
    handler: Callable[[dict[str, Any]], Awaitable[Any]],
    spec: ToolSpec | None,
    active_skill_allowed: set[str] | None,
    managed_tool_names: frozenset[str],
    session_allowed_names: frozenset[str],
    approved_call_ids: set[str],
    tool_timeout_seconds: int,
    batch_size: int,
    action_batch_size: int,
    control_plane: bool,
    approved_evidence: Mapping[str, ApprovedActionEvidence] | None = None,
    action_id: str | None = None,
) -> Any:
    tool_name = call.tool_name
    call_id = call.tool_call_id
    args_error: ToolArgumentsError | None = None
    if isinstance(args, Mapping):
        args_dict, args_digest, _ = canonicalize_tool_arguments(args)
    else:
        args_dict, args_digest, _ = canonicalize_tool_arguments({})
        args_error = ToolArgumentsError(
            json.dumps(
                {
                    "error": ToolFeedbackFailure.INVALID_ARGUMENTS,
                    "message": "工具参数不是合法的 JSON 对象，工具未执行。请检查参数格式并使用新的调用 ID 重试。",
                    "retryable": True,
                    "issues": [{"path": "/", "rule": "type"}],
                    "truncated": False,
                },
                ensure_ascii=False,
            )
        )

    if active_skill_allowed is not None and tool_name in managed_tool_names and tool_name not in active_skill_allowed:
        return ToolDenied(f"当前激活 Skill 的 allowed-tools 未授权调用工具 {tool_name}，本次未执行。")
    if spec is not None and spec.exclusive_scope == "turn" and batch_size > 1:
        raise ToolFailed(
            f"{tool_name} 禁止在同一轮与其他工具或重复调用并行执行。请先完成自动工具或在下一轮单独调用 {tool_name}。"
        )
    if spec is not None and spec.exclusive_scope == "action" and action_batch_size > 1:
        raise ToolFailed(
            f"{tool_name} 禁止在同一轮与其他执行类工具并行调用（允许与控制面工具同轮调用）。请单独调用 {tool_name}。"
        )

    tool_call_id = str(uuid5(NAMESPACE_URL, f"{run_id}:{call_id}"))
    auth_effect = spec.effect if spec is not None else ToolEffect.READ
    verified_snapshot = None
    active_run_verified = False
    call_timeout = effective_tool_timeout(
        tool_timeout_seconds,
        kind=spec.tool_kind if spec is not None else None,
        timeout_cap=spec.timeout_cap if spec is not None else None,
        settings=settings,
    )
    call_kind = spec.call_kind if spec is not None else RunCallKind.TOOL
    display_name = (spec.display_name or tool_name) if spec is not None else tool_name
    exec_started = time.perf_counter()
    owner_id = 0

    denied_decision: ToolAuthorizationDecision | None = None
    effective_decision: ToolAuthorizationDecision | None = None
    verified_binding: ToolBinding | None = None
    authorized_capability: Capability | None = None
    execution_principal: ExecutionPrincipal | None = None
    dispatched_attempt: AttemptRef | None = None
    short_circuit_found = False
    short_circuit_value: Any = None
    cached_unknown_block = False
    cached_failed_message: str | None = None
    async with sessions.begin() as db:
        run = await db.get(AgentRun, run_id)
        if run is None:
            raise PermissionError("运行授权已失效")
        facts = await resolve_run_policy_facts(db, run, settings=settings)
        execution_principal = facts.principal
        if not facts.principal_active:
            raise PermissionError(facts.principal_denial_message or "运行授权已失效")
        owner_id = run.owner_id
        candidate_attempt: AttemptRef | None = (
            AttemptRef(
                run_id=run.id,
                tenant_id=int(run.tenant_id),
                worker_id=run.worker_id,
                epoch=int(run.lease_epoch or 0),
                token=lease_token,
            )
            if action_id is not None and lease_token
            else None
        )
        existing_action: RunToolAction | None = None
        if action_id is not None:
            existing_action = await db.get(RunToolAction, action_id)
            if existing_action is not None and (existing_action.run_id != run_id or int(existing_action.tenant_id) != int(run.tenant_id)):
                existing_action = None
            if existing_action is not None:
                if existing_action.state == ToolActionState.SUCCEEDED.value:
                    short_circuit_found = True
                    short_circuit_value = (existing_action.result_ref or {}).get("content", "")
                elif existing_action.state == ToolActionState.REJECTED.value:
                    short_circuit_found = True
                    short_circuit_value = ToolDenied(str((existing_action.result_ref or {}).get("content") or "该操作已被拒绝，未执行。"))
                elif existing_action.state == ToolActionState.UNKNOWN.value:
                    cached_unknown_block = True
                elif (
                    existing_action.state == ToolActionState.FAILED.value
                    and existing_action.failure_disposition == ToolFailureDisposition.REMOTE_PERSISTENT_FAILURE.value
                ):
                    cached_failed_message = str(
                        (existing_action.result_ref or {}).get("content")
                        or json.dumps(
                            {
                                "error": RunCallFailure.REMOTE_ERROR.value,
                                "message": "远端已确认该操作失败，未重复派发。",
                                "retryable": False,
                            },
                            ensure_ascii=False,
                        )
                    )
                elif (
                    existing_action.state == ToolActionState.FAILED.value
                    and existing_action.failure_disposition == ToolFailureDisposition.NOT_SENT.value
                    and candidate_attempt is not None
                ):
                    await reset_not_sent_action_for_retry(db, action_id, attempt=candidate_attempt)
        cached_unknown_closed_by_id: str | None = None
        if not short_circuit_found and not cached_unknown_block and cached_failed_message is None and auth_effect == ToolEffect.WRITE:
            blocking_unknowns = await list_run_blocking_unknown_actions(db, tenant_id=int(run.tenant_id), run_id=run_id)
            for pending_act in blocking_unknowns:
                if (
                    pending_act.id != action_id
                    and pending_act.tool_name == tool_name
                    and pending_act.args_digest == args_digest
                ):
                    if is_action_reconciled(pending_act):
                        # 人工已选择 close_unresolved：保留禁止自动重发事实，将本次重复尝试收口为 DENIED，允许模型正常向用户说明结果而不新增第二个 UNKNOWN
                        cached_unknown_closed_by_id = pending_act.id
                        if existing_action is not None:
                            await apply_action_approval_decision(
                                db,
                                existing_action.id,
                                tenant_id=int(run.tenant_id),
                                approved=False,
                                auth_ref=f"policy:closed_unresolved:{pending_act.id}",
                                result_ref={
                                    "content": json.dumps(
                                        {
                                            "error": "closed_unresolved_retry_blocked",
                                            "delivery_uncertain": True,
                                            "prior_action_id": pending_act.id,
                                            "message": (
                                                f"写操作 {display_name} 先前调用已按未解决（close_unresolved）结束，"
                                                "未经人工显式确认风险重做前禁止自动重发，请直接向用户说明未决结果。"
                                            ),
                                            "retryable": False,
                                        },
                                        ensure_ascii=False,
                                    )
                                },
                            )
                    else:
                        cached_unknown_block = True
                    break
        if not short_circuit_found and not cached_unknown_block and cached_unknown_closed_by_id is None and cached_failed_message is None:
            resource_fact: ResourceAuthorizationFact | None = None
            if spec is not None and spec.binding.resource_type:
                fact_resolver = get_resource_fact_resolver(spec.binding.resource_type)
                if fact_resolver is not None:
                    resource_fact = await fact_resolver(
                        db,
                        run,
                        spec,
                        facts=facts,
                        settings=settings,
                        tool_call_id=tool_call_id,
                        request_call_id=call_id,
                        lease_token=lease_token,
                        session_allowed_names=session_allowed_names,
                        approved_call_ids=approved_call_ids,
                    )
                    if resource_fact.call_kind is not None:
                        call_kind = resource_fact.call_kind
                    if resource_fact.effective_effect is not None:
                        auth_effect = resource_fact.effective_effect
                    if resource_fact.display_name is not None:
                        display_name = resource_fact.display_name
                    if resource_fact.call_timeout is not None:
                        call_timeout = resource_fact.call_timeout
                    verified_snapshot = resource_fact.verified_snapshot

            if spec is not None:
                effective_defn = (
                    replace(spec.definition, effect=resource_fact.effective_effect)
                    if resource_fact is not None and resource_fact.effective_effect is not None
                    else spec.definition
                )
                if resource_fact is not None:
                    live_decision = compose_tool_authorization(
                        effective_defn,
                        principal=facts.principal,
                        facts=facts,
                        resource_valid=resource_fact.resource_valid,
                        resource_denial_reason=resource_fact.resource_denial_reason,
                        resource_denial_message=resource_fact.resource_denial_message,
                        resource_published=resource_fact.resource_published,
                        credentials_available=resource_fact.credentials_available,
                        resource_ceiling_tier=resource_fact.resource_ceiling_tier,
                        grant_access_tier=resource_fact.grant_access_tier,
                        binding_access_tier=resource_fact.binding_access_tier,
                        extra_constraints=resource_fact.extra_constraints,
                        require_all=resource_fact.require_all,
                        policy_version=resource_fact.policy_version,
                        credential_ref=resource_fact.credential_ref or spec.binding.credential_ref,
                        resource_capability=resource_fact.resource_capability,
                    )
                else:
                    live_decision = compose_tool_authorization(
                        effective_defn,
                        principal=facts.principal,
                        facts=facts,
                        credential_ref=spec.binding.credential_ref,
                    )
                effective_decision = tighten_authorization_decisions(spec.decision, live_decision)
                verified_binding = replace(
                    spec.binding,
                    decision=effective_decision,
                    binding_version=(
                        resource_fact.binding_version
                        if resource_fact is not None and resource_fact.binding_version is not None
                        else spec.binding.binding_version
                    ),
                    published_version=(
                        resource_fact.published_version
                        if resource_fact is not None and resource_fact.published_version is not None
                        else spec.binding.published_version
                    ),
                    credential_ref=(
                        resource_fact.credential_ref
                        if resource_fact is not None and resource_fact.credential_ref is not None
                        else (effective_decision.credential_ref or spec.binding.credential_ref)
                    ),
                    constraints=effective_decision.constraints,
                )
                authorized_capability = (
                    effective_decision.effective_capabilities[0]
                    if effective_decision.effective_capabilities
                    else infer_tool_capability(
                        effective_defn,
                        principal=facts.principal,
                        facts=facts,
                        resource_capability=resource_fact.resource_capability if resource_fact is not None else None,
                    )
                )
                if effective_decision.is_denied:
                    denied_decision = effective_decision
                elif spec.decision.is_allowed and effective_decision.requires_approval:
                    has_explicit_approval = (
                        (approved_evidence is not None and call_id in approved_evidence)
                        or call_id in approved_call_ids
                    )
                    session_ok = False
                    if not has_explicit_approval and tool_name in session_allowed_names:
                        if resource_fact is not None:
                            session_ok = bool(
                                resource_fact.session_grant_token is not None
                                and await is_session_tool_allowed(
                                    db,
                                    run,
                                    tool_name,
                                    token=dict(resource_fact.session_grant_token),
                                    run_settings=settings.run,
                                )
                            )
                        else:
                            session_ok = await is_session_tool_allowed(db, run, tool_name, run_settings=settings.run)
                    if not has_explicit_approval and not session_ok:
                        denied_decision = ToolAuthorizationDecision(
                            outcome=ToolAuthOutcome.DENY,
                            reason=ToolAuthReason.APPROVAL_REQUIRED,
                            constraints=effective_decision.constraints,
                            policy_version=effective_decision.policy_version,
                            effective_tier=effective_decision.effective_tier,
                            source=effective_decision.source,
                            message="工具审批策略已在运行期间收紧，需人工确认后方可执行",
                            effective_capabilities=effective_decision.effective_capabilities,
                            effective_constraints=effective_decision.effective_constraints,
                            credential_ref=effective_decision.credential_ref,
                            audit_context=effective_decision.audit_context,
                        )

            if denied_decision is None and approved_evidence is not None and call_id in approved_evidence:
                evidence = approved_evidence[call_id]
                verify_spec = replace(spec, binding=verified_binding) if (spec is not None and verified_binding is not None) else spec
                if not verify_action_approval_evidence(
                    evidence,
                    spec=verify_spec,
                    principal=facts.principal,
                    args_digest=args_digest,
                ):
                    raise PermissionError("审批绑定校验失败：工具版本、凭据、主体、有效期或规范化参数已变化，请重新确认")

            if (
                denied_decision is None
                and resource_fact is not None
                and tool_name in session_allowed_names
                and call_id not in approved_call_ids
            ):
                if resource_fact.session_grant_token is None or not await is_session_tool_allowed(
                    db,
                    run,
                    tool_name,
                    token=dict(resource_fact.session_grant_token),
                    run_settings=settings.run,
                ):
                    raise PermissionError("会话放行已撤销或策略已变化，请重新确认工具调用")
                if not lease_token or run.lease_token != lease_token:
                    raise RunConflictError("执行器租约已失效")
                if resource_fact.on_session_grant_allowed is not None:
                    await resource_fact.on_session_grant_allowed(db, run, tool_call_id)

            if denied_decision is None:
                active_run_verified = (
                    await ToolContext(
                        sessions,
                        run.id,
                        run.owner_id,
                        lease_token,
                        settings=settings,
                        principal=execution_principal,
                    ).check_active(
                        db,
                        enabled=lambda _current: True,
                        run=run,
                        skip_agent_access=True,
                    )
                    is not None
                )
                if existing_action is not None and candidate_attempt is not None and args_error is None:
                    if approved_evidence is not None and call_id in approved_evidence:
                        dispatch_auth_ref = f"interrupt:{approved_evidence[call_id].interrupt_id}"
                    elif effective_decision is not None:
                        dispatch_auth_ref = f"policy:{effective_decision.reason.value}"
                    elif spec is not None:
                        dispatch_auth_ref = f"policy:{spec.decision.reason.value}"
                    else:
                        dispatch_auth_ref = "policy:allow"
                    try:
                        await acquire_action_dispatch(
                            db,
                            existing_action.id,
                            attempt=candidate_attempt,
                            auth_ref=dispatch_auth_ref,
                        )
                    except RootBudgetExceededError as exc:
                        raise ToolFailed(
                            json.dumps(
                                {
                                    "error": "root_budget_exceeded",
                                    "message": str(exc),
                                    "retryable": False,
                                },
                                ensure_ascii=False,
                            )
                        ) from None
                    dispatched_attempt = candidate_attempt
            elif existing_action is not None:
                await apply_action_approval_decision(
                    db,
                    existing_action.id,
                    tenant_id=int(run.tenant_id),
                    approved=False,
                    auth_ref=f"policy:{denied_decision.reason.value}",
                    result_ref={"content": build_auth_denial_json(denied_decision, display_name)},
                )

    if short_circuit_found:
        return short_circuit_value
    if cached_unknown_closed_by_id is not None:
        raise ToolFailed(
            json.dumps(
                {
                    "error": "closed_unresolved_retry_blocked",
                    "delivery_uncertain": True,
                    "prior_action_id": cached_unknown_closed_by_id,
                    "message": (
                        f"写操作 {display_name} 先前调用已按未解决（close_unresolved）结束，"
                        "未经人工显式确认风险重做前禁止自动重发，请直接向用户说明未决结果。"
                    ),
                    "retryable": False,
                },
                ensure_ascii=False,
            )
        )
    if cached_unknown_block:
        raise ToolFailed(
            json.dumps(
                {
                    "error": RunCallFailure.EXECUTION_ERROR.value,
                    "delivery_uncertain": True,
                    "action_id": action_id,
                    "message": f"写操作 {display_name} 结果尚不确定（UNKNOWN），已阻断自动重试，请人工核对后再处理。",
                    "retryable": False,
                },
                ensure_ascii=False,
            )
        )
    if cached_failed_message is not None:
        raise ToolFailed(cached_failed_message)

    if denied_decision is not None:
        blocked_duration_ms = round((time.perf_counter() - exec_started) * 1000)
        if spec is not None:
            record_tool_execution_metric(
                tool_name=tool_name,
                tool_kind=spec.tool_kind,
                call_kind=call_kind,
                effect=spec.effect,
                succeeded=False,
                duration_ms=blocked_duration_ms,
                owner_id=owner_id,
            )
        return build_auth_denial_json(denied_decision, display_name)

    tool_runtime: ToolExecutionRuntime | None = None
    try:
        if args_error is not None:
            raise args_error
        authorized_invocation: AuthorizedInvocation | None = None
        if execution_principal is not None:
            final_decision = effective_decision or (
                spec.decision
                if spec is not None
                else ToolAuthorizationDecision(outcome=ToolAuthOutcome.ALLOW, reason=ToolAuthReason.ALLOWED)
            )
            final_binding = verified_binding or (
                spec.binding
                if spec is not None
                else ToolBinding(
                    tool_name=tool_name,
                    decision=final_decision,
                    credential_ref=f"principal:{execution_principal.effective_principal_id}",
                )
            )
            final_capability = authorized_capability or Capability.of(
                CapabilityResource.WORKSPACE,
                CapabilityOperation.WRITE if auth_effect == ToolEffect.WRITE else CapabilityOperation.READ,
            )
            authorized_invocation = AuthorizedInvocation(
                invocation_id=action_id or tool_call_id,
                principal=execution_principal,
                capability=final_capability,
                verified_binding=final_binding,
                execution_budget=ExecutionBudget(
                    timeout_seconds=call_timeout,
                    consumes_tool_budget=spec.consumes_tool_budget if spec is not None else True,
                    uses_execution_slot=spec.uses_execution_slot if spec is not None else True,
                    max_output_bytes=settings.mcp.result_max_bytes if spec is not None and spec.call_kind == RunCallKind.MCP else None,
                ),
                decision=final_decision,
                action_id=action_id,
                tool_call_id=tool_call_id,
                args_digest=args_digest,
            )
        tool_runtime = ToolExecutionRuntime(
            tool_call_id=tool_call_id,
            verified_snapshot=verified_snapshot,
            active_run_verified=active_run_verified,
            action_id=action_id,
            authorized_invocation=authorized_invocation,
        )
        invoke_ctx = ToolContext(
            sessions,
            run_id,
            owner_id,
            lease_token,
            settings=settings,
            active_call_id=tool_call_id,
            runtime=tool_runtime,
            principal=execution_principal,
        )
        outer_timeout = call_timeout + 10 if (spec is not None and spec.timeout_cap is not None) else call_timeout
        with bind_tool_context(invoke_ctx):
            raw_output = await asyncio.wait_for(
                handler(args_dict),
                timeout=outer_timeout,
            )
    except (CallDeferred, ApprovalRequired) as deferred_exc:
        # 延迟中断分类结算：
        # 1) 若工具已落库外部副作用并登记回执（如同步委派已创建子 AgentRun 后抛 CallDeferred），必须结算为 SUCCEEDED 并记录 external_receipt；
        # 2) 若确无外部写副作用（如 ask_user / sleep_execution / approval），结算为 FAILED + NOT_SENT 并释放根预算预留。
        if action_id is not None and dispatched_attempt is not None:
            deferred_receipt: dict[str, Any] | None = None
            if isinstance(deferred_exc, CallDeferred):
                if tool_runtime is not None:
                    deferred_receipt = tool_runtime.deferred_side_effect_receipt()
                if deferred_receipt is None and isinstance(deferred_exc.metadata, Mapping):
                    meta_receipt = deferred_exc.metadata.get("side_effect_receipt")
                    if isinstance(meta_receipt, Mapping) and meta_receipt:
                        deferred_receipt = dict(meta_receipt)
            with suppress(Exception):
                async with sessions.begin() as db:
                    if deferred_receipt is not None:
                        await complete_action_dispatch(
                            db,
                            action_id,
                            attempt=dispatched_attempt,
                            outcome=ToolActionState.SUCCEEDED,
                            external_receipt=deferred_receipt,
                            result_ref={
                                "deferred": type(deferred_exc).__name__,
                                "receipt": deferred_receipt,
                            },
                        )
                    else:
                        await complete_action_dispatch(
                            db,
                            action_id,
                            attempt=dispatched_attempt,
                            outcome=ToolActionState.FAILED,
                            failure_disposition=ToolFailureDisposition.NOT_SENT,
                            result_ref={"deferred": type(deferred_exc).__name__},
                        )
        raise
    except BaseException as exc:
        unwrapped: BaseException = (
            exc.__cause__
            if isinstance(exc, ToolRetryError) and isinstance(exc.__cause__, BaseException)
            else exc
        )
        failure_code = tool_exception_failure(unwrapped)
        is_write_effect = auth_effect == ToolEffect.WRITE or (spec is not None and spec.effect == ToolEffect.WRITE)
        is_confirmed_not_sent = request_not_sent(unwrapped) or isinstance(unwrapped, (ToolArgumentsError, ScriptInputToolError))
        is_confirmed_remote_failure = (
            isinstance(unwrapped, RemoteToolError)
            and (is_confirmed_tool_error(unwrapped.message) or unwrapped.failure_code == RunCallFailure.INVALID_OUTPUT)
        ) or (isinstance(unwrapped, ModelRetry) and not isinstance(unwrapped, RemoteCallTimeoutError))
        is_confirmed_no_side_effect = is_confirmed_not_sent or is_confirmed_remote_failure
        uncertain_write = is_write_effect and not is_confirmed_no_side_effect
        err_duration_ms = round((time.perf_counter() - exec_started) * 1000)
        logger.warning(
            "工具执行失败 run_id={} tool={} call_id={} failure_code={} uncertain_write={} exc_type={} duration_ms={:.1f}",
            run_id,
            tool_name,
            tool_call_id,
            failure_code,
            uncertain_write,
            type(unwrapped).__name__,
            err_duration_ms,
        )
        if action_id is not None and dispatched_attempt is not None:
            if is_confirmed_not_sent:
                ledger_outcome = ToolActionState.FAILED
                ledger_disposition = ToolFailureDisposition.NOT_SENT
            elif is_confirmed_remote_failure:
                ledger_outcome = ToolActionState.FAILED
                ledger_disposition = ToolFailureDisposition.REMOTE_PERSISTENT_FAILURE
            else:
                ledger_outcome = ToolActionState.UNKNOWN
                ledger_disposition = ToolFailureDisposition.UNCERTAIN
            err_preview = (
                tool_error_content(
                    unwrapped,
                    failure_code,
                    timeout_seconds=call_timeout,
                    has_background_commands="start_command" in managed_tool_names,
                )
                if isinstance(unwrapped, Exception)
                else call_failure_message(failure_code)
            )

            async def _record_ledger_failure() -> None:
                with suppress(RunConflictError):
                    async with sessions.begin() as db:
                        await complete_action_dispatch(
                            db,
                            action_id,
                            attempt=dispatched_attempt,
                            outcome=ledger_outcome,
                            failure_disposition=ledger_disposition,
                            result_ref={"error": failure_code.value, "content": err_preview},
                        )

            if isinstance(unwrapped, asyncio.CancelledError):
                with suppress(Exception):
                    await asyncio.shield(_record_ledger_failure())
            else:
                await _record_ledger_failure()
        approval_revoked = False
        if uncertain_write:
            with suppress(RunConflictError):
                async with sessions.begin() as db:
                    current_run = await db.get(AgentRun, run_id)
                    if current_run is not None:
                        approval_revoked = await revoke_session_tool_grant(
                            db,
                            current_run,
                            tool_name,
                            run_settings=settings.run,
                        )
        if spec is not None:
            record_tool_execution_metric(
                tool_name=tool_name,
                tool_kind=spec.tool_kind,
                call_kind=call_kind,
                effect=spec.effect,
                succeeded=False,
                duration_ms=err_duration_ms,
                owner_id=owner_id,
            )
        if not isinstance(unwrapped, Exception):
            raise
        if isinstance(unwrapped, RunConflictError):
            raise unwrapped
        if isinstance(unwrapped.__cause__, RunConflictError):
            raise unwrapped.__cause__
        if uncertain_write:
            needs_reapproval = approval_revoked or (spec is not None and spec.requires_approval)
            uncertain_tail = (
                "后续如重试须经人工重新审批；请先核实业务状态，切勿盲目重复写入。"
                if needs_reapproval
                else "请先核查工作区或外部状态，确认是否已产生部分副作用后再决定是否重试。"
            )
            raise ToolFailed(
                json.dumps(
                    {
                        "error": failure_code.value,
                        "delivery_uncertain": True,
                        "approval_revoked": approval_revoked,
                        "message": f"写操作 {display_name} 在执行期间发生超时或连接异常，结果不确定。{uncertain_tail}",
                        "retryable": False,
                    },
                    ensure_ascii=False,
                )
            ) from None
        raise ToolFailed(
            tool_error_content(
                unwrapped,
                failure_code,
                timeout_seconds=call_timeout,
                has_background_commands="start_command" in managed_tool_names,
            )
        ) from None

    if isinstance(raw_output, ToolDenied):
        result_content: Any = raw_output.message
        result_artifact: dict[str, Any] | None = None
        is_error_result = True
        result_outcome = "denied"
    elif isinstance(raw_output, ToolReturn):
        result_content = raw_output.return_value
        result_artifact = raw_output.metadata if isinstance(raw_output.metadata, dict) else None
        is_error_result = bool(result_artifact and result_artifact.get("is_error"))
        result_outcome = "failed" if is_error_result else "success"
    elif isinstance(raw_output, ToolReturnPart):
        result_content = raw_output.content
        result_artifact = raw_output.metadata if isinstance(raw_output.metadata, dict) else None
        is_error_result = raw_output.outcome != "success" or bool(result_artifact and result_artifact.get("is_error"))
        result_outcome = raw_output.outcome
    else:
        result_content = raw_output
        result_artifact = None
        is_error_result = False
        result_outcome = "success"

    done_duration_ms = round((time.perf_counter() - exec_started) * 1000)
    if action_id is not None and dispatched_attempt is not None:
        safe_content = (
            result_content
            if isinstance(result_content, (str, int, float, bool, list, dict)) or result_content is None
            else str(result_content)
        )
        ledger_result_ref = {
            "content": safe_content,
            "outcome": result_outcome,
            "metadata": result_artifact,
        }
        async with sessions.begin() as db:
            _, committed = await complete_action_dispatch(
                db,
                action_id,
                attempt=dispatched_attempt,
                outcome=ToolActionState.FAILED if isinstance(raw_output, ToolDenied) else ToolActionState.SUCCEEDED,
                failure_disposition=ToolFailureDisposition.NOT_SENT if isinstance(raw_output, ToolDenied) else None,
                result_ref=ledger_result_ref,
            )
        if not committed:
            raise RunConflictError("工具操作结果提交时执行租约已失效")
    if spec is not None:
        record_tool_execution_metric(
            tool_name=tool_name,
            tool_kind=spec.tool_kind,
            call_kind=call_kind,
            effect=spec.effect,
            succeeded=not is_error_result,
            duration_ms=done_duration_ms,
            owner_id=owner_id,
        )
    return raw_output
