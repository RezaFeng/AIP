from collections.abc import Mapping, Sequence
import re
from typing import Any

from ag_ui.core import EventType
from sqlalchemy import and_, func, or_, select
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.concurrency import RootUsageBudgetTracker
from app.core.custom_exception import CustomException
from app.core.enums.common import MessageRole
from app.core.enums.model import ModelThinkingMode
from app.core.enums.run import InterruptState, RunState, ToolActionState, ToolFailureDisposition
from app.core.enums.tool import RecoveryPolicy, ToolAuthReason, ToolEffect
from app.core.settings import AppSettings
from app.models.auth import AuditEvent
from app.models.run import (
    AgentMessageAttachment,
    AgentRun,
    AgentRunEvent,
    AgentRunMessage,
    RunInterrupt,
    RunStepSnapshot,
    RunToolAction,
)
from app.models.sandbox import SandboxLease, WorkspaceMergeIntent
from app.schemas.run import RunEvalSampleOut, RunOut, RunPageOut, RunStepListOut, RunStepOut
from app.services.artifacts.store import list_ready_deliverables_by_runs
from app.services.auth.authorization import (
    check_run_agent_execution_allowed,
    resolve_live_artifact_publish_policy,
    resolve_run_policy_facts,
)
from app.services.runtime.attempts import load_active_spilled_unknown_model_ops
from app.services.runtime.contracts import evaluate_run_access
from app.services.runtime.lifecycle import (
    TERMINAL_STATES,
    collect_descendant_runs,
    get_event_seq,
    get_event_seqs,
)
from app.services.runtime.supervision import list_child_runs
from app.services.runtime.streaming.ag_ui import max_ag_ui_seq
from app.services.runtime.streaming.sse import get_authorized_run


async def _load_handoff_source_names(db: AsyncSession, runs: Sequence[AgentRun]) -> dict[str, str | None]:
    source_ids = list(dict.fromkeys(item.handoff_from_run_id for item in runs if item.handoff_from_run_id))
    if not source_ids:
        return {}
    rows = (await db.execute(select(AgentRun.id, AgentRun.display_name).where(AgentRun.id.in_(source_ids)))).all()
    return {str(rid): name for rid, name in rows}


async def load_run_presentation(db: AsyncSession, actor_id: int, run_ids: list[str]) -> dict:
    if not run_ids:
        return {}
    candidates = (await db.scalars(select(AgentRun).where(AgentRun.id.in_(run_ids), AgentRun.is_deleted == 0))).all()
    runs: list[AgentRun] = []
    space_read_cache: dict[str, bool | None] = {}
    for run in candidates:
        if run.space_id is not None:
            if run.space_id not in space_read_cache:
                decision = await evaluate_run_access(db, run, actor_id)
                space_read_cache[run.space_id] = decision.can_read if decision is not None else None
            cached_read = space_read_cache[run.space_id]
            if cached_read is not None:
                if not cached_read:
                    continue
            elif run.owner_id != actor_id:
                continue
        elif run.owner_id != actor_id:
            continue
        runs.append(run)
    if not runs:
        return {}
    parts = {run.id: [] for run in runs}
    current_text: dict[str, list[str]] = {
        run.id: [] for run in runs if run.state in {RunState.FAILED, RunState.TIMED_OUT, RunState.CANCELLED}
    }
    last_nonempty_text: dict[str, str] = {}
    events = (
        await db.execute(
            select(AgentRunEvent.run_id, AgentRunEvent.event_type, AgentRunEvent.content)
            .where(
                AgentRunEvent.run_id.in_(parts),
                or_(
                    AgentRunEvent.event_type == EventType.REASONING_MESSAGE_CONTENT.value,
                    and_(
                        AgentRunEvent.run_id.in_(current_text),
                        AgentRunEvent.event_type.in_((EventType.TEXT_MESSAGE_START.value, EventType.TEXT_MESSAGE_CONTENT.value)),
                    ),
                ),
            )
            .order_by(AgentRunEvent.run_id, AgentRunEvent.sequence),
        )
    ).all()
    for event in events:
        if event.event_type == EventType.REASONING_MESSAGE_CONTENT.value:
            parts[event.run_id].append(event.content or "")
        elif event.event_type == EventType.TEXT_MESSAGE_START.value:
            if event.run_id in current_text:
                previous = "".join(current_text[event.run_id])
                if previous.strip():
                    last_nonempty_text[event.run_id] = previous
                current_text[event.run_id].clear()
        elif event.event_type == EventType.TEXT_MESSAGE_CONTENT.value:
            if event.run_id in current_text:
                current_text[event.run_id].append(event.content or "")
    result: dict[str, dict] = {}
    for run in runs:
        current = "".join(current_text.get(run.id, []))
        result[run.id] = {
            "reasoning_content": "".join(parts[run.id]) if run.agent_thinking_mode != ModelThinkingMode.DISABLED else "",
            "partial_content": current if current.strip() else last_nonempty_text.get(run.id, ""),
            "run_state": run.state,
            "failure_code": run.failure_code,
        }
    return result


async def list_user_runs(
    db: AsyncSession,
    owner_id: int,
    *,
    session_id: str | None = None,
    state: RunState | None = None,
    include_subagents: bool = False,
    page: int = 1,
    page_size: int = 20,
) -> RunPageOut:
    """分页列出当前用户的运行记录。"""
    conditions = [AgentRun.owner_id == owner_id, AgentRun.is_deleted == 0]
    if session_id:
        conditions.append(AgentRun.session_id == session_id)
    if state is not None:
        conditions.append(AgentRun.state == state)
    if not include_subagents:
        conditions.append(AgentRun.parent_run_id.is_(None))
    total = await db.scalar(select(func.count()).select_from(AgentRun).where(*conditions))
    runs = list(
        (
            await db.scalars(
                select(AgentRun).where(*conditions).order_by(AgentRun.create_time.desc(), AgentRun.id.desc()).offset((page - 1) * page_size).limit(page_size)
            )
        ).all()
    )
    run_ids = [item.id for item in runs]
    seqs = await get_event_seqs(db, run_ids)
    handoff_names = await _load_handoff_source_names(db, runs)
    pending: dict[str, tuple[str, str]] = {}
    if run_ids:
        rows = (
            await db.execute(
                select(RunInterrupt.run_id, RunInterrupt.id, RunInterrupt.kind)
                .where(RunInterrupt.run_id.in_(run_ids), RunInterrupt.state == "pending")
                .order_by(RunInterrupt.create_time.desc())
            )
        ).all()
        for rid, iid, kind in rows:
            pending.setdefault(rid, (iid, kind))
    return RunPageOut(
        items=[
            RunOut.from_run(
                item,
                seqs.get(item.id, 0),
                interrupt_kind=pending[item.id][1] if item.id in pending else None,
                pending_interrupt_id=pending[item.id][0] if item.id in pending else None,
                handoff_from_agent_name=handoff_names.get(item.handoff_from_run_id) if item.handoff_from_run_id else None,
            )
            for item in runs
        ],
        total=int(total or 0),
        page=page,
        page_size=page_size,
    )


async def read_run_detail(db: AsyncSession, run: AgentRun) -> RunOut:
    """组装运行详情与挂起中断概要（零路由层 SQL）。"""
    event_seq = await get_event_seq(db, run.id)
    interrupt_kind = None
    pending_interrupt_id = None
    if run.state == RunState.INTERRUPTED:
        row = (
            await db.execute(
                select(RunInterrupt.id, RunInterrupt.kind)
                .where(RunInterrupt.run_id == run.id, RunInterrupt.state == "pending")
                .order_by(RunInterrupt.create_time.desc())
                .limit(1)
            )
        ).first()
        if row is not None:
            pending_interrupt_id, interrupt_kind = row[0], row[1]
    handoff_from_agent_name: str | None = None
    if run.handoff_from_run_id:
        handoff_from_agent_name = await db.scalar(select(AgentRun.display_name).where(AgentRun.id == run.handoff_from_run_id))
    return RunOut.from_run(
        run,
        event_seq,
        interrupt_kind=interrupt_kind,
        pending_interrupt_id=pending_interrupt_id,
        handoff_from_agent_name=handoff_from_agent_name,
    )


async def list_run_children_with_interrupts(db: AsyncSession, run: AgentRun, owner_id: int) -> list[RunOut]:
    """查询主运行委派的子代理运行列表及各自挂起中断状态。"""
    raw_children = await list_child_runs(db, run.id)
    children: list[AgentRun] = []
    space_read_cache: dict[str, bool | None] = {}
    for child in raw_children:
        if child.space_id is not None:
            if child.space_id not in space_read_cache:
                decision = await evaluate_run_access(db, child, owner_id)
                space_read_cache[child.space_id] = decision.can_read if decision is not None else None
            cached_read = space_read_cache[child.space_id]
            if cached_read is not None:
                if not cached_read:
                    continue
            elif child.owner_id != owner_id:
                continue
        elif child.owner_id != owner_id:
            continue
        children.append(child)
    child_ids = [item.id for item in children]
    seqs = await get_event_seqs(db, child_ids)
    handoff_names = await _load_handoff_source_names(db, children)
    pending: dict[str, tuple[str, str]] = {}
    if child_ids:
        rows = (
            await db.execute(
                select(RunInterrupt.run_id, RunInterrupt.id, RunInterrupt.kind)
                .where(RunInterrupt.run_id.in_(child_ids), RunInterrupt.state == "pending")
                .order_by(RunInterrupt.create_time.desc())
            )
        ).all()
        for rid, iid, kind in rows:
            pending.setdefault(rid, (iid, kind))
    return [
        RunOut.from_run(
            item,
            seqs.get(item.id, 0),
            interrupt_kind=pending[item.id][1] if item.id in pending else None,
            pending_interrupt_id=pending[item.id][0] if item.id in pending else None,
            handoff_from_agent_name=handoff_names.get(item.handoff_from_run_id) if item.handoff_from_run_id else None,
        )
        for item in children
    ]


async def load_run_user_message_and_attachments(
    db: AsyncSession,
    run_id: str,
) -> tuple[AgentRunMessage | None, list[AgentMessageAttachment]]:
    """查询指定运行的用户输入消息及其按顺序排列的附件列表。"""
    msg = await db.scalar(
        select(AgentRunMessage).where(
            AgentRunMessage.run_id == run_id,
            AgentRunMessage.role == MessageRole.USER,
        )
    )
    if msg is None:
        return None, []
    rows = (
        await db.scalars(
            select(AgentMessageAttachment)
            .where(AgentMessageAttachment.message_id == msg.id)
            .order_by(AgentMessageAttachment.position)
        )
    ).all()
    return msg, list(rows)


async def list_run_interrupts(
    db: AsyncSession,
    run_id: str,
    *,
    state: str | None = None,
) -> list[RunInterrupt]:
    """按创建时间正序列出指定 Run 的全部或按状态筛选的中断记录（调用方已通过 get_authorized_run 鉴权）。"""
    statement = select(RunInterrupt).where(RunInterrupt.run_id == run_id)
    if state is not None:
        statement = statement.where(RunInterrupt.state == state)
    return list((await db.scalars(statement.order_by(RunInterrupt.create_time.asc(), RunInterrupt.id.asc()))).all())


async def get_run_interrupt_by_id(
    db: AsyncSession,
    run_id: str,
    interrupt_id: str,
) -> RunInterrupt | None:
    return await db.scalar(
        select(RunInterrupt).where(
            RunInterrupt.id == interrupt_id,
            RunInterrupt.run_id == run_id,
        )
    )


def _suggest_expected_contains(reference_answer: str | None) -> str | None:
    if not reference_answer:
        return None
    for line in reference_answer.splitlines():
        cleaned = line.strip().lstrip("#*-•> ").strip()
        if cleaned:
            return cleaned[:80]
    cleaned_all = reference_answer.strip()
    return cleaned_all[:80] if cleaned_all else None


async def list_run_steps(db: AsyncSession, run_id: str, actor_id: int) -> RunStepListOut:
    """列出单次运行已持久化的全部步骤快照及可分叉状态（严格仅限所有者）。"""
    run = await get_authorized_run(db, run_id, actor_id)
    if run.owner_id != actor_id:
        raise CustomException(status_code=404, custom_code=10002, detail="运行不存在")
    rows = (
        await db.scalars(
            select(RunStepSnapshot)
            .where(
                RunStepSnapshot.run_id == run.id,
                RunStepSnapshot.owner_id == actor_id,
                RunStepSnapshot.is_deleted == 0,
            )
            .order_by(RunStepSnapshot.step_index.asc(), RunStepSnapshot.create_time.asc(), RunStepSnapshot.id.asc())
        )
    ).all()
    can_fork_run = run.parent_run_id is None and bool(run.session_id) and run.state in TERMINAL_STATES
    steps = [
        RunStepOut(
            id=row.id,
            run_id=row.run_id,
            step_index=int(row.step_index),
            node_name=row.node_name,
            parent_checkpoint_id=row.parent_checkpoint_id,
            has_pending_interrupt=row.pending_interrupt_json is not None,
            forkable=can_fork_run and row.pending_interrupt_json is None,
            created_at=row.create_time,
        )
        for row in rows
    ]
    return RunStepListOut(run_id=run.id, steps=steps)


async def extract_evaluation_sample(db: AsyncSession, run_id: str, actor_id: int) -> RunEvalSampleOut:
    """从单次运行直接提取原始用户输入与助手回答，生成提示词评测样本（零脱敏，严格仅限所有者）。"""
    run = await get_authorized_run(db, run_id, actor_id)
    if run.owner_id != actor_id:
        raise CustomException(status_code=404, custom_code=10002, detail="运行不存在")
    messages = (
        await db.scalars(
            select(AgentRunMessage)
            .where(
                AgentRunMessage.run_id == run.id,
                AgentRunMessage.owner_id == actor_id,
                AgentRunMessage.is_deleted == 0,
            )
            .order_by(AgentRunMessage.id.asc())
        )
    ).all()

    user_content: str | None = None
    assistant_content: str | None = None
    for msg in messages:
        if msg.role == MessageRole.USER.value:
            user_content = msg.content
        elif msg.role == MessageRole.ASSISTANT.value:
            assistant_content = msg.content

    question = (user_content or "").strip()
    if not question:
        raise CustomException(status_code=409, custom_code=10005, detail="该运行缺少用户输入内容，无法提取评测样本")

    reference_answer = assistant_content.strip() if assistant_content and assistant_content.strip() else None
    return RunEvalSampleOut(
        agent_id=run.agent_id,
        source_run_id=run.id,
        question=question,
        reference_answer=reference_answer,
        expected_contains=_suggest_expected_contains(reference_answer),
    )


DEFAULT_OPS_POLICY_AUDIT_LIMIT = 64
_MAX_OPS_POLICY_AUDIT_LIMIT = 256
_OPS_AUDIT_REDACT_PLACEHOLDER = "***REDACTED***"
_OPS_AUDIT_KEY_NORM_RE = re.compile(r"[^a-z0-9]")
_OPS_AUDIT_SENSITIVE_MARKERS = (
    "secret",
    "password",
    "passwd",
    "authorization",
    "apikey",
    "cookie",
    "credential",
    "privatekey",
    "accesskey",
)
_OPS_AUDIT_SAFE_TOKEN_KEYS = frozenset(
    {
        "nextpagetoken",
        "pagetoken",
        "paginationtoken",
        "totaltokens",
        "inputtokens",
        "outputtokens",
        "prompttokens",
        "completiontokens",
        "cachedtokens",
        "reasoningtokens",
        "reservedtokens",
        "settledtokens",
        "settledtotaltokens",
        "unknowntokens",
        "unknownmodeltokens",
        "spilledunknownmodeltokens",
        "writtenofftokens",
        "writtenofftotaltokens",
        "remainingtokens",
        "maxtotaltokens",
        "maxoutputtokens",
        "estimatedinputtokens",
        "estimatedtokens",
        "tokencount",
        "prompttokencount",
        "completiontokencount",
        "totaltokencount",
        "inputtokencount",
        "outputtokencount",
        "cachedtokencount",
    }
)
_MODEL_OP_ID_EPOCH_TOKEN_RE = re.compile(r"^(model:[^:]+:[^:]+:\d+:)([^:]+)(:\d+)$")
_MODEL_OP_ID_SIMPLE_TOKEN_RE = re.compile(r"^(model:[^:]+:[^:]+:)([^:]+)(:\d+)$")
_USAGE_OP_ID_EPOCH_TOKEN_RE = re.compile(r"^(usage:[^:]+:\d+:)([^:]+)(:[^:]+)$")

_NON_REPEATABLE_RECOVERIES = frozenset({RecoveryPolicy.MANUAL.value, "irreversible"})
_NON_REPEATABLE_STATES = frozenset(
    {
        ToolActionState.DISPATCHING.value,
        ToolActionState.SUCCEEDED.value,
        ToolActionState.UNKNOWN.value,
    }
)
_POLICY_AUDIT_KEYWORDS = (
    "quota",
    "policy",
    "grant",
    "revok",
    "approval",
    "sandbox",
    "budget",
    "denied",
    "reject",
    "unknown",
    "overflow",
)


def _is_sensitive_ops_audit_key(key: str) -> bool:
    norm = _OPS_AUDIT_KEY_NORM_RE.sub("", key.lower())
    if not norm:
        return False
    if any(marker in norm for marker in _OPS_AUDIT_SENSITIVE_MARKERS):
        return True
    if norm in _OPS_AUDIT_SAFE_TOKEN_KEYS:
        return False
    return "token" in norm


def _redact_model_op_id(value: str) -> str:
    """脱敏操作身份（model:/usage:）中嵌入的执行租约令牌片段，保留角色/运行 ID/序号用于排查。"""
    for pattern in (_MODEL_OP_ID_EPOCH_TOKEN_RE, _MODEL_OP_ID_SIMPLE_TOKEN_RE, _USAGE_OP_ID_EPOCH_TOKEN_RE):
        if pattern.match(value):
            return pattern.sub(rf"\1{_OPS_AUDIT_REDACT_PLACEHOLDER}\3", value, count=1)
    return value


def _redact_ops_audit_details(value: Any, *, _depth: int = 0) -> Any:
    if _depth > 32:
        return _OPS_AUDIT_REDACT_PLACEHOLDER
    if isinstance(value, Mapping):
        redacted: dict[str, Any] = {}
        for k, v in value.items():
            key_str = str(k)
            if _is_sensitive_ops_audit_key(key_str):
                redacted[key_str] = _OPS_AUDIT_REDACT_PLACEHOLDER
            elif _OPS_AUDIT_KEY_NORM_RE.sub("", key_str.lower()) == "opid" and isinstance(v, str):
                redacted[key_str] = _redact_model_op_id(v)
            else:
                redacted[key_str] = _redact_ops_audit_details(v, _depth=_depth + 1)
        return redacted
    if isinstance(value, (list, tuple)):
        return [_redact_ops_audit_details(item, _depth=_depth + 1) for item in value]
    return value


async def _collect_subtree_runs(db: AsyncSession, root_run: AgentRun) -> list[AgentRun]:
    """按广度优先收集以 root_run 为根的全部未删除运行记录（复用统一后代遍历入口）。"""
    return [root_run, *(await collect_descendant_runs(db, [root_run.id], active_only=False))]


async def load_run_ops_diagnostics(
    db: AsyncSession,
    run_id: str,
    *,
    include_subtree: bool = True,
    policy_settings: AppSettings | None = None,
    max_policy_audit_events: int = DEFAULT_OPS_POLICY_AUDIT_LIMIT,
) -> dict[str, Any]:
    """仅基于持久化数据库状态聚合回答长周期 Agent 运维诊断 10 问（纯只读，零进程内存依赖）。

    10 项事实：
    1. current_objective: 当前执行目标
    2. completed_steps: 已完成步骤
    3. unknown_operations: 仍处 UNKNOWN 的操作（工具动作 + 模型调用）
    4. waiting_reason: 当前等待原因
    5. reusable_ready_artifacts: 可复用 READY 成果与已合并工作区交付
    6. non_repeatable_external_actions: 禁止重复的外部操作
    7. cost_and_unknown_accounting: 已确认实际成本与未知占用
    8. remaining_budget: 剩余预算
    9. recovery_cursors: 故障恢复游标位置
    10. blocking_policy_and_quota_limits: 阻断任务的权限/配额限制
    """
    target_run = await db.scalar(select(AgentRun).where(AgentRun.id == run_id, AgentRun.is_deleted == 0))
    if target_run is None:
        raise CustomException(status_code=404, custom_code=10002, detail="运行不存在")

    root_run = target_run
    walk_guard = 0
    while root_run.parent_run_id and walk_guard < 16:
        parent = await db.scalar(select(AgentRun).where(AgentRun.id == root_run.parent_run_id, AgentRun.is_deleted == 0))
        if parent is None:
            break
        root_run = parent
        walk_guard += 1

    scope_runs = await _collect_subtree_runs(db, root_run) if include_subtree else [target_run]
    scope_run_ids = [item.id for item in scope_runs]

    # 1. 当前执行目标
    user_msg, _ = await load_run_user_message_and_attachments(db, target_run.id)
    user_input_text = user_msg.content if user_msg is not None else None
    task_list = target_run.task_list if isinstance(target_run.task_list, dict) else {}
    raw_task_items = task_list.get("items")
    task_items: list[Any] = raw_task_items if isinstance(raw_task_items, list) else []
    current_objective = {
        "run_id": target_run.id,
        "root_run_id": root_run.id,
        "session_id": target_run.session_id,
        "state": str(target_run.state),
        "task_id": task_list.get("task_id"),
        "task_status": task_list.get("task_status"),
        "objective": task_list.get("objective") or user_input_text,
        "constraints": list(task_list.get("constraints") or ()),
        "acceptance_criteria": list(task_list.get("acceptance_criteria") or ()),
        "input_text": user_input_text,
    }

    # 2. 已完成步骤
    snapshots = list(
        (
            await db.scalars(
                select(RunStepSnapshot)
                .where(
                    RunStepSnapshot.run_id == target_run.id,
                    RunStepSnapshot.is_deleted == 0,
                )
                .order_by(RunStepSnapshot.step_index.asc(), RunStepSnapshot.create_time.asc(), RunStepSnapshot.id.asc())
            )
        ).all()
    )
    last_snap = snapshots[-1] if snapshots else None
    tracker = (
        RootUsageBudgetTracker.from_dict(root_run.root_budget_state)
        if isinstance(root_run.root_budget_state, dict)
        else None
    )
    completed_task_items = [
        {
            "id": item.get("id"),
            "title": item.get("title"),
            "status": item.get("status"),
            "deliverable_artifact_ids": list(item.get("deliverable_artifact_ids") or ()),
        }
        for item in task_items
        if isinstance(item, dict) and str(item.get("status") or "").lower() == "completed"
    ]
    completed_steps = {
        "committed_step_count": len(snapshots),
        "last_committed_step_index": int(last_snap.step_index) if last_snap is not None else 0,
        "checkpoint_id": target_run.checkpoint_id,
        "settled_steps": int(tracker.settled_steps) if tracker is not None else 0,
        "completed_task_items": completed_task_items,
        "step_indices": [int(snap.step_index) for snap in snapshots],
    }

    # 3 & 6. 工具操作台账（UNKNOWN 与禁止重复的外部操作）
    all_actions = list(
        (
            await db.scalars(
                select(RunToolAction)
                .where(
                    RunToolAction.run_id.in_(scope_run_ids),
                    RunToolAction.is_deleted == 0,
                )
                .order_by(RunToolAction.create_time.asc(), RunToolAction.step_seq.asc(), RunToolAction.id.asc())
            )
        ).all()
    )
    unknown_tool_actions = [
        {
            "action_id": act.id,
            "run_id": act.run_id,
            "tool_name": act.tool_name,
            "tool_call_id": act.tool_call_id,
            "args_digest": act.args_digest,
            "state": act.state,
            "effect": act.effect,
            "recovery": act.recovery,
            "failure_disposition": act.failure_disposition,
        }
        for act in all_actions
        if act.state == ToolActionState.UNKNOWN.value
    ]
    unknown_model_calls: list[dict[str, Any]] = []
    if tracker is not None:
        hot_unknown_view = list(tracker.unknown_model_ops_audit_view)
        if tracker.spilled_unknown_model_ops_count > 0:
            cold_unknown_map = await load_active_spilled_unknown_model_ops(
                db,
                tenant_id=int(root_run.tenant_id),
                root_id=root_run.id,
                tracker=tracker,
                exclude_hot_op_ids=set(tracker.unknown_model_ops),
            )
            for op_id, item in cold_unknown_map.items():
                unknown_model_calls.append(
                    {
                        "op_id": str(op_id),
                        "calls": max(0, int(item.get("calls") or 0)),
                        "reserved_tokens": max(0, int(item.get("reserved_tokens") or 0)),
                        "role": str(item.get("role") or "primary"),
                        "disposition": str(item.get("disposition") or "stream_interrupted_unknown"),
                        "run_id": item.get("run_id"),
                        "updated_at": item.get("updated_at"),
                        "storage_tier": "cold",
                    }
                )
        unknown_model_calls.extend(hot_unknown_view)
    unknown_operations = {
        "tool_actions": unknown_tool_actions,
        "model_calls": unknown_model_calls,
    }

    non_repeatable_external_actions = [
        {
            "action_id": act.id,
            "run_id": act.run_id,
            "tool_name": act.tool_name,
            "tool_call_id": act.tool_call_id,
            "args_digest": act.args_digest,
            "state": act.state,
            "effect": act.effect,
            "recovery": act.recovery,
            "failure_disposition": act.failure_disposition,
            "auth_ref": act.auth_ref,
        }
        for act in all_actions
        if (
            (act.effect == ToolEffect.WRITE.value and act.recovery in _NON_REPEATABLE_RECOVERIES)
            or act.state == ToolActionState.UNKNOWN.value
            or act.failure_disposition == ToolFailureDisposition.UNCERTAIN.value
        )
        and (
            act.state in _NON_REPEATABLE_STATES
            or act.failure_disposition == ToolFailureDisposition.UNCERTAIN.value
        )
    ]

    # 4. 当前等待原因
    all_interrupts = list(
        (
            await db.scalars(
                select(RunInterrupt)
                .where(RunInterrupt.run_id.in_(scope_run_ids), RunInterrupt.is_deleted == 0)
                .order_by(RunInterrupt.create_time.asc(), RunInterrupt.id.asc())
            )
        ).all()
    )
    pending_interrupts = [
        {
            "interrupt_id": intr.id,
            "run_id": intr.run_id,
            "kind": str(intr.kind),
            "state": str(intr.state),
            "checkpoint_id": intr.checkpoint_id,
            "expires_at": intr.expires_at.isoformat() if intr.expires_at is not None else None,
        }
        for intr in all_interrupts
        if intr.state == InterruptState.PENDING
    ]
    active_children = [
        {
            "run_id": child.id,
            "state": str(child.state),
            "execution_mode": child.execution_mode,
        }
        for child in scope_runs
        if child.id != target_run.id and child.state not in TERMINAL_STATES
    ]
    merge_intents = list(
        (
            await db.scalars(
                select(WorkspaceMergeIntent)
                .where(
                    or_(
                        WorkspaceMergeIntent.parent_run_id.in_(scope_run_ids),
                        WorkspaceMergeIntent.child_run_id.in_(scope_run_ids),
                    ),
                    WorkspaceMergeIntent.is_deleted == 0,
                )
                .order_by(WorkspaceMergeIntent.create_time.asc(), WorkspaceMergeIntent.id.asc())
            )
        ).all()
    )
    pending_merges = [
        {
            "intent_id": intent.id,
            "child_run_id": intent.child_run_id,
            "state": intent.state,
            "attempts": int(intent.attempts),
            "last_error": intent.last_error,
        }
        for intent in merge_intents
        if intent.state != "merged"
    ]
    reasons: list[str] = []
    if pending_interrupts:
        reasons.append(f"pending_interrupt:{pending_interrupts[0]['kind']}")
    if active_children:
        reasons.append(f"active_children:{len(active_children)}")
    if pending_merges:
        reasons.append(f"pending_workspace_merge:{len(pending_merges)}")
    if unknown_tool_actions:
        reasons.append(f"unknown_tool_actions:{len(unknown_tool_actions)}")
    if unknown_model_calls:
        reasons.append(f"unknown_model_calls:{len(unknown_model_calls)}")
    if target_run.state == RunState.QUEUED:
        reasons.append("queued_waiting_worker_slot")
    elif target_run.state == RunState.CANCEL_REQUESTED:
        reasons.append("cancel_requested")
    elif target_run.failure_code:
        reasons.append(f"failure:{target_run.failure_code}")
    waiting_reason = {
        "state": str(target_run.state),
        "summary": reasons[0] if reasons else str(target_run.state),
        "reasons": reasons,
        "pending_interrupts": pending_interrupts,
        "active_children": active_children,
        "pending_merges": pending_merges,
    }

    # 5. 可复用 READY 成果
    ready_by_run = await list_ready_deliverables_by_runs(db, scope_run_ids)
    ready_artifacts: list[dict[str, Any]] = []
    for rid in scope_run_ids:
        for item in ready_by_run.get(rid, ()):
            ready_artifacts.append({"run_id": rid, **item})
    merged_intents = [
        {
            "intent_id": intent.id,
            "child_run_id": intent.child_run_id,
            "target_scope_key": intent.target_scope_key,
            "merged_paths": list(intent.merged_paths or ()),
            "artifact_ids": list(intent.artifact_ids or ()),
            "result_parent_version": intent.result_parent_version,
            "result_parent_manifest_sha256": intent.result_parent_manifest_sha256,
        }
        for intent in merge_intents
        if intent.state == "merged"
    ]
    reusable_ready_artifacts = {
        "artifacts": ready_artifacts,
        "merged_intents": merged_intents,
    }

    # 7 & 8. 已确认实际成本、未知占用与剩余预算
    if tracker is not None:
        cost_and_unknown_accounting = {
            "settled_steps": int(tracker.settled_steps),
            "settled_actions": int(tracker.settled_actions),
            "settled_model_calls": int(tracker.settled_model_calls),
            "settled_model_calls_by_role": dict(tracker.settled_model_calls_by_role),
            "settled_total_tokens": int(tracker.settled_total_tokens),
            "settled_tokens_by_role": dict(tracker.settled_tokens_by_role),
            "unknown_model_calls": int(tracker.unknown_model_calls),
            "unknown_model_tokens": int(tracker.unknown_model_tokens),
            "in_flight_reserved_model_calls": int(tracker.in_flight_reserved_model_calls),
            "in_flight_reserved_tokens": int(tracker.in_flight_reserved_tokens),
            "written_off_model_calls": int(tracker.written_off_model_calls),
            "written_off_total_tokens": int(tracker.written_off_total_tokens),
            "budget_buckets": tracker.budget_buckets,
        }
        remaining_budget = {
            "max_total_actions": int(tracker.max_total_actions) if tracker.max_total_actions is not None else None,
            "remaining_actions": int(tracker.remaining) if tracker.remaining is not None else None,
            "max_total_actions_source": tracker.max_total_actions_source,
            "action_budget_status": tracker.action_budget_status,
            "max_model_calls": tracker.max_model_calls,
            "remaining_model_calls": tracker.remaining_model_calls,
            "max_total_tokens": tracker.max_total_tokens,
            "remaining_tokens": tracker.remaining_tokens,
        }
    else:
        cost_and_unknown_accounting = {
            "settled_steps": 0,
            "settled_actions": 0,
            "settled_model_calls": 0,
            "settled_model_calls_by_role": {},
            "settled_total_tokens": 0,
            "settled_tokens_by_role": {},
            "unknown_model_calls": 0,
            "unknown_model_tokens": 0,
            "in_flight_reserved_model_calls": 0,
            "in_flight_reserved_tokens": 0,
            "written_off_model_calls": 0,
            "written_off_total_tokens": 0,
            "budget_buckets": {},
        }
        remaining_budget = {
            "max_total_actions": None,
            "remaining_actions": None,
            "max_model_calls": None,
            "remaining_model_calls": None,
            "max_total_tokens": None,
            "remaining_tokens": None,
        }

    # 9. 故障恢复游标位置
    last_event_seq = await get_event_seq(db, target_run.id)
    last_ag_ui_seq = await max_ag_ui_seq(db, target_run.id)
    lease_conditions = [SandboxLease.owner_id == target_run.owner_id, SandboxLease.is_deleted == 0]
    if target_run.session_id:
        lease_conditions.append(SandboxLease.session_id == target_run.session_id)
    leases = list(
        (
            await db.scalars(
                select(SandboxLease)
                .where(*lease_conditions)
                .order_by(SandboxLease.update_time.desc(), SandboxLease.id.desc())
            )
        ).all()
    )
    recovery_cursors = {
        "checkpoint_id": target_run.checkpoint_id,
        "last_committed_step_index": int(last_snap.step_index) if last_snap is not None else 0,
        "last_event_seq": int(last_event_seq),
        "max_ag_ui_seq": int(last_ag_ui_seq or 0),
        "lease_epoch": int(target_run.lease_epoch or 0),
        "lease_token_present": bool(target_run.lease_token),
        "worker_id": target_run.worker_id,
        "workspace_leases": [
            {
                "scope_key": lease.scope_key,
                "sandbox_id": lease.sandbox_id,
                "state": lease.state,
                "workspace_version": int(lease.workspace_version or 0),
                "workspace_manifest_sha256": lease.workspace_manifest_sha256,
                "provisioned_contract_json": lease.provisioned_contract_json,
            }
            for lease in leases
        ],
    }

    # 10. 阻断任务的权限/配额限制
    rejected_tool_actions = [
        {
            "action_id": act.id,
            "run_id": act.run_id,
            "tool_name": act.tool_name,
            "tool_call_id": act.tool_call_id,
            "state": act.state,
            "failure_disposition": act.failure_disposition,
            "result_ref": act.result_ref,
        }
        for act in all_actions
        if act.state == ToolActionState.REJECTED.value
    ]
    rejected_or_expired_interrupts = [
        {
            "interrupt_id": intr.id,
            "run_id": intr.run_id,
            "kind": str(intr.kind),
            "state": str(intr.state),
            "resolution": intr.resolution,
        }
        for intr in all_interrupts
        if intr.state in {InterruptState.CANCELLED, InterruptState.EXPIRED}
        or (
            intr.state == InterruptState.RESOLVED
            and isinstance(intr.resolution, dict)
            and intr.resolution.get("approved") is False
        )
    ]
    effective_audit_limit = max(1, min(_MAX_OPS_POLICY_AUDIT_LIMIT, int(max_policy_audit_events)))
    scope_resource_ids: list[str] = list(dict.fromkeys(scope_run_ids))
    if target_run.session_id:
        scope_resource_ids.append(target_run.session_id)
    if task_list.get("task_id"):
        scope_resource_ids.append(str(task_list["task_id"]))
    scope_resource_id_set = set(scope_resource_ids)
    root_budget_prefix = f"{root_run.id}:"
    escaped_root_budget_prefix = (
        root_budget_prefix.replace("\\", "\\\\").replace("%", "\\%").replace("_", "\\_")
    )
    audit_fetch_limit = min(1024, max(effective_audit_limit, effective_audit_limit * 4))
    audit_rows = list(
        (
            await db.scalars(
                select(AuditEvent)
                .where(
                    AuditEvent.tenant_id == target_run.tenant_id,
                    AuditEvent.is_deleted == 0,
                    or_(
                        AuditEvent.resource_id.in_(scope_resource_ids),
                        and_(
                            AuditEvent.resource_type == "root_budget_op",
                            AuditEvent.resource_id.like(f"{escaped_root_budget_prefix}%", escape="\\"),
                        ),
                    ),
                )
                .order_by(AuditEvent.create_time.desc(), AuditEvent.id.desc())
                .limit(audit_fetch_limit)
            )
        ).all()
    )
    policy_audit_events: list[dict[str, Any]] = []
    for ev in audit_rows:
        res_id = ev.resource_id or ""
        in_lineage = (res_id in scope_resource_id_set) or (
            ev.resource_type == "root_budget_op" and res_id.startswith(root_budget_prefix)
        )
        if not in_lineage:
            continue
        if not any(kw in ev.action.lower() for kw in _POLICY_AUDIT_KEYWORDS):
            continue
        policy_audit_events.append(
            {
                "id": ev.id,
                "action": ev.action,
                "resource_type": ev.resource_type,
                "resource_id": ev.resource_id,
                "details": _redact_ops_audit_details(ev.details),
            }
        )
        if len(policy_audit_events) >= effective_audit_limit:
            break

    live_policy_limits: dict[str, Any] | None = None
    if policy_settings is not None:
        live_policy = await resolve_live_artifact_publish_policy(
            db,
            tenant_id=int(target_run.tenant_id),
            owner_id=target_run.owner_id,
            run=target_run,
            settings=policy_settings,
        )
        facts = live_policy.policy_facts
        if facts is None:
            facts = await resolve_run_policy_facts(
                db,
                target_run,
                settings=policy_settings,
                skip_agent_access=False,
            )
        principal_active = bool(facts.principal_active)
        principal_denial_reason = str(facts.principal_denial_reason) if facts.principal_denial_reason else None
        if principal_active and not await check_run_agent_execution_allowed(db, target_run):
            principal_active = False
            principal_denial_reason = ToolAuthReason.AGENT_REVOKED.value
        live_policy_limits = {
            "principal_active": principal_active,
            "principal_denial_reason": principal_denial_reason,
            "tenant_ceiling": facts.tenant_ceiling,
            "policy_version": facts.policy_version,
            "sandbox_network_enabled": facts.sandbox_network_enabled,
            "sandbox_max_cpu_cores": facts.sandbox_max_cpu_cores,
            "sandbox_max_memory_mb": facts.sandbox_max_memory_mb,
            "artifact_max_file_bytes": facts.artifact_max_file_bytes,
            "artifact_max_total_bytes": facts.artifact_max_total_bytes,
        }
    blocking_policy_and_quota_limits = {
        "run_failure_code": target_run.failure_code,
        "rejected_tool_actions": rejected_tool_actions,
        "rejected_or_expired_interrupts": rejected_or_expired_interrupts,
        "recent_policy_audit_events": policy_audit_events,
        "live_policy_limits": live_policy_limits,
    }

    return {
        "current_objective": current_objective,
        "completed_steps": completed_steps,
        "unknown_operations": unknown_operations,
        "waiting_reason": waiting_reason,
        "reusable_ready_artifacts": reusable_ready_artifacts,
        "non_repeatable_external_actions": non_repeatable_external_actions,
        "cost_and_unknown_accounting": cost_and_unknown_accounting,
        "remaining_budget": remaining_budget,
        "recovery_cursors": recovery_cursors,
        "blocking_policy_and_quota_limits": blocking_policy_and_quota_limits,
    }
