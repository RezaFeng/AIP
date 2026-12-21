# -*- coding: utf-8 -*-
"""开放结构化协作黑板对外强类型契约与状态投影纯函数（v2）。"""

from __future__ import annotations

from collections.abc import Sequence
from datetime import datetime
from hashlib import sha256
import json
from typing import Any, Literal

from pydantic import BaseModel, Field

from app.core.enums.run import InterruptKind, RunExecutionPhase, RunState
from app.core.http import SHANGHAI_TZ, UtcDatetime

BlackboardScopeKind = Literal["session", "project", "space"]
BlackboardTaskRelation = Literal["subagent", "peer_project", "space_task"]
BlackboardStatusKind = Literal["running", "queued", "waiting_human", "coordinating_subagents", "sleeping", "completed", "failed"]

HUMAN_WAIT_INTERRUPT_KINDS: frozenset[str] = frozenset(
    {InterruptKind.TOOL_APPROVAL.value, InterruptKind.TOOL_RECONCILIATION.value, InterruptKind.USER_QUESTION.value, InterruptKind.STAGNATION_ALERT.value}
)
SLEEP_INTERRUPT_KINDS: frozenset[str] = frozenset({InterruptKind.TIMER.value, InterruptKind.EXTERNAL_EVENT.value})


class BlackboardTopicDigestOut(BaseModel):
    """当前话题或会话的轻量结构化进展摘要。"""

    goal: str = Field(default="", description="当前话题核心目标", examples=["完成 Q4 营收差异归因与汇总报告"])
    latest_conclusion: str = Field(default="", description="最近一轮核心结论摘要", examples=["已完成华东与华南区核对并输出初稿。"])
    key_artifacts: list[str] = Field(default_factory=list, description="关键交付物文件名列表", examples=[["Q4营收分析报告.md"], []])
    updated_at: UtcDatetime | None = Field(default=None, description="摘要最近更新时间（UTC）", examples=["2026-12-16T08:00:00Z", None])


class BlackboardTaskItemOut(BaseModel):
    """黑板中的单个协同任务态势条目。"""

    run_id: str = Field(description="关联运行 ID", examples=["550e8400-e29b-41d4-a716-446655440001"])
    session_id: str | None = Field(default=None, description="所属会话 ID", examples=["550e8400-e29b-41d4-a716-446655440000", None])
    thread_id: str = Field(description="检查点线程 ID", examples=["550e8400-e29b-41d4-a716-446655440099"])
    relation: BlackboardTaskRelation = Field(description="任务归属关系：subagent/peer_project/space_task", examples=["subagent"])
    agent_id: int | None = Field(default=None, description="执行该任务的智能体 ID", examples=[2, None])
    actor_name: str = Field(description="执行者展示名称", examples=["法务审查专家"])
    title: str = Field(description="任务标题或委派目标摘要", examples=["核查违约金与不可抗力条款"])
    state: RunState = Field(description="运行生命周期状态", examples=["running"])
    execution_phase: str = Field(default=RunExecutionPhase.QUEUED.value, description="细粒度执行阶段投影", examples=["thinking", "tool_executing"])
    interrupt_kind: InterruptKind | None = Field(default=None, description="挂起中的中断类型", examples=["tool_approval", None])
    status_kind: BlackboardStatusKind = Field(description="统一展示态势分类", examples=["running"])
    status_label: str = Field(description="面向用户的中文态势标签", examples=["思考生成中", "等待人工确认", "排队中"])
    progress_summary: str = Field(default="", description="任务清单进度摘要", examples=["已完成 2/4", ""])
    pending_sync: bool = Field(default=False, description="是否已完成但尚未同步回主对话", examples=[False])
    updated_at: UtcDatetime = Field(description="最近状态更新时间（UTC）", examples=["2026-12-16T08:05:00Z"])


class BlackboardSignalItemOut(BaseModel):
    """会话反应式收件箱中的异步事件信号条目。"""

    id: str = Field(description="收件箱事件唯一 ID", examples=["550e8400-e29b-41d4-a716-446655440020"])
    source_kind: str = Field(description="事件来源类型", examples=["subagent_terminal"])
    source_run_id: str | None = Field(default=None, description="来源运行 ID", examples=["550e8400-e29b-41d4-a716-446655440001", None])
    state: str = Field(description="收件箱投递状态", examples=["pending"])
    summary: str = Field(description="结构化信号摘要", examples=["[后台子代理终态] 合同核查 (state=completed)"])
    created_at: UtcDatetime = Field(description="信号入队时间（UTC）", examples=["2026-12-16T08:05:10Z"])


class BlackboardRelatedTopicOut(BaseModel):
    """同项目或协作空间内的关联开放话题摘要。"""

    session_id: str = Field(description="关联话题会话 ID", examples=["550e8400-e29b-41d4-a716-446655440030"])
    title: str = Field(description="话题标题", examples=["华南区合规复核"])
    agent_id: int | None = Field(default=None, description="话题归属智能体 ID", examples=[3, None])
    actor_name: str = Field(description="话题归属执行者名称", examples=["合规顾问"])
    busy_state: str = Field(description="话题忙碌状态键", examples=["idle", "running"])
    status_label: str = Field(description="话题状态中文标签", examples=["空闲", "思考生成中"])
    goal: str = Field(default="", description="关联话题核心目标", examples=["核对华南区 Q4 营收差异", ""])
    latest_conclusion: str = Field(default="", description="最新进展结论摘要", examples=["已完成初步合规筛查。"])
    progress_summary: str = Field(default="", description="在途任务进度摘要", examples=["已完成 1/3", ""])
    updated_at: UtcDatetime = Field(description="话题最近活跃时间（UTC）", examples=["2026-12-16T08:02:00Z"])


class BlackboardSharedFileOut(BaseModel):
    """黑板展示的共享参考文件或正式交付物摘要。"""

    artifact_id: str = Field(description="文件产物唯一 ID", examples=["550e8400-e29b-41d4-a716-446655440040"])
    filename: str = Field(description="文件名", examples=["Q4营收分析报告.md"])
    sandbox_path: str | None = Field(default=None, description="沙箱只读挂载路径", examples=["/input/Q4营收分析报告.md", None])
    version_no: int = Field(default=1, ge=1, description="当前最新版本号", examples=[2])
    producer_name: str = Field(description="产出者或上传者名称", examples=["财务分析专家"])
    producer_thread_id: str | None = Field(default=None, description="子代理线程 ID", examples=[None])
    media_type: str = Field(description="媒体类型", examples=["text/markdown"])
    byte_size: int = Field(default=0, ge=0, description="文件字节大小", examples=[12480])
    change_summary: str | None = Field(default=None, description="版本变更摘要", examples=["补充同比拆解与风险提示。", None])
    note: str | None = Field(default=None, description="共享文件备注", examples=["财务部核定口径", None])
    updated_at: UtcDatetime = Field(description="最近更新时间（UTC）", examples=["2026-12-16T08:03:00Z"])


class BlackboardSnapshotOut(BaseModel):
    """统一结构化协作黑板快照（个人会话 / 项目工作区 / 协作空间）。"""

    scope_kind: BlackboardScopeKind = Field(description="黑板作用域：session/project/space", examples=["project"])
    session_id: str | None = Field(default=None, description="当前会话 ID", examples=["550e8400-e29b-41d4-a716-446655440000", None])
    project_id: str | None = Field(default=None, description="所属项目工作区 ID", examples=["550e8400-e29b-41d4-a716-446655440100", None])
    project_name: str | None = Field(default=None, description="所属项目工作区名称", examples=["Q4财务复盘工作区", None])
    space_id: str | None = Field(default=None, description="所属协作空间 ID", examples=["550e8400-e29b-41d4-a716-446655440200", None])
    space_title: str | None = Field(default=None, description="所属协作空间标题", examples=["研发产品协同群", None])
    fingerprint: str = Field(description="内容稳定 SHA-256 短指纹", examples=["a1b2c3d4e5f60718293a4b5c"])
    updated_at: UtcDatetime = Field(description="快照最近更新时间（UTC）", examples=["2026-12-16T08:05:10Z"])
    topic_digest: BlackboardTopicDigestOut | None = Field(default=None, description="当前话题结构化进展摘要", examples=[None])
    active_tasks: list[BlackboardTaskItemOut] = Field(default_factory=list, description="活跃及待同步协同任务列表", examples=[[]])
    pending_inbox_count: int = Field(default=0, ge=0, description="待消费异步事件数量", examples=[1])
    pending_signals: list[BlackboardSignalItemOut] = Field(default_factory=list, description="待消费与最近已投递信号列表", examples=[[]])
    related_topics: list[BlackboardRelatedTopicOut] = Field(default_factory=list, description="关联开放话题摘要列表", examples=[[]])
    topics_overflow_count: int = Field(default=0, ge=0, description="未展开关联话题数量", examples=[0])
    shared_files: list[BlackboardSharedFileOut] = Field(default_factory=list, description="共享文件与交付物列表", examples=[[]])
    files_overflow_count: int = Field(default=0, ge=0, description="未展开共享文件数量", examples=[0])
    rendered_prompt: str = Field(default="", description="注入智能体上下文的完整 Markdown 原文", examples=[""])


_TERMINAL_STATUS_MAP: dict[str, tuple[BlackboardStatusKind, str]] = {
    RunState.QUEUED.value: ("queued", "排队中"),
    RunState.COMPLETED.value: ("completed", "已完成"),
    RunState.TIMED_OUT.value: ("failed", "执行超时"),
    RunState.CANCELLED.value: ("failed", "已取消"),
    RunState.FAILED.value: ("failed", "执行失败"),
}
_PHASE_STATUS_MAP: dict[str, tuple[BlackboardStatusKind, str]] = {
    RunExecutionPhase.TOOL_EXECUTING.value: ("running", "执行工具中"),
    RunExecutionPhase.COMPACTING.value: ("running", "整理上下文中"),
    RunExecutionPhase.PREPARING.value: ("running", "准备上下文中"),
    RunExecutionPhase.FINISHING.value: ("running", "收尾交付中"),
    RunExecutionPhase.WAITING_SUBAGENTS.value: ("coordinating_subagents", "协同子任务中"),
    RunExecutionPhase.WAITING_HUMAN.value: ("waiting_human", "等待人工确认"),
    RunExecutionPhase.SLEEPING.value: ("sleeping", "休眠等待唤醒"),
    RunExecutionPhase.QUEUED.value: ("queued", "排队中"),
}


def safe_interrupt_kind(raw: InterruptKind | str | None) -> InterruptKind | None:
    if isinstance(raw, InterruptKind):
        return raw
    cleaned = str(raw).strip() if raw is not None else ""
    try:
        return InterruptKind(cleaned) if cleaned else None
    except ValueError:
        return None


def _intr_val(raw: InterruptKind | str | None) -> str | None:
    if raw is None:
        return None
    return raw.value if isinstance(raw, InterruptKind) else (str(raw).strip() or None)


def is_human_waiting_interrupt(active_interrupt_kind: InterruptKind | str | None) -> bool:
    """判断中断态运行是否正在等待人工确认（未知 None 保守按等待人工处理）。"""
    kind = _intr_val(active_interrupt_kind)
    return not kind or kind in HUMAN_WAIT_INTERRUPT_KINDS


def classify_blackboard_task_status(
    state: RunState | str,
    execution_phase: str | None = None,
    interrupt_kind: InterruptKind | str | None = None,
) -> tuple[BlackboardStatusKind, str]:
    """将运行状态、执行阶段与中断类型投影为黑板态势键与中文文案。"""
    sv = state.value if isinstance(state, RunState) else str(state)
    if (mapped := _TERMINAL_STATUS_MAP.get(sv)) is not None:
        return mapped
    if sv == RunState.INTERRUPTED.value:
        iv = _intr_val(interrupt_kind)
        if iv == InterruptKind.DELEGATION.value:
            return "coordinating_subagents", "协同子任务中"
        if iv in SLEEP_INTERRUPT_KINDS:
            return "sleeping", "休眠等待唤醒"
        return "waiting_human", "等待人工确认"
    return _PHASE_STATUS_MAP.get(str(execution_phase or "").strip(), ("running", "思考生成中"))


def format_interrupted_prompt_state(active_interrupt_kind: InterruptKind | str | None, *, extra_queued: int = 0) -> tuple[str, str]:
    """按中断类型映射 Prompt 态势键与语义文案。"""
    iv = _intr_val(active_interrupt_kind)
    suffix = f"，+{extra_queued}排队" if extra_queued > 0 else ""
    if iv in HUMAN_WAIT_INTERRUPT_KINDS:
        return RunState.INTERRUPTED.value, f"waiting_human(等待人工确认，不可直接续接{suffix})"
    if iv == InterruptKind.DELEGATION.value:
        return "coordinating_subagents", f"coordinating_subagents(正在协同汇总子代理，可排队续接{suffix})"
    if iv in SLEEP_INTERRUPT_KINDS:
        return "sleeping", f"sleeping(休眠等待触发{suffix})"
    return RunState.INTERRUPTED.value, f"waiting_approval(等待人工审批，不可直接续接{suffix})"


def format_blackboard_prompt_run_state(
    state: RunState | str,
    active_interrupt_kind: InterruptKind | str | None = None,
    *,
    extra_queued: int = 0,
) -> tuple[str, str]:
    """将运行状态格式化为路由/上下文 Prompt 语义标签。"""
    sv = state.value if isinstance(state, RunState) else str(state)
    if sv == RunState.INTERRUPTED.value:
        return format_interrupted_prompt_state(active_interrupt_kind, extra_queued=extra_queued)
    return sv, (f"{sv}(+{extra_queued}排队)" if extra_queued > 0 else sv)


def _compact_text(val: Any, limit: int) -> str:
    return " ".join(str(val or "").strip().split())[:limit]


def build_topic_digest_payload(*, goal: str, latest_conclusion: str, key_artifacts: Sequence[str], updated_at: datetime) -> dict[str, Any]:
    return {
        "goal": _compact_text(goal, 160),
        "latest_conclusion": _compact_text(latest_conclusion, 200),
        "key_artifacts": list(dict.fromkeys(str(n).strip() for n in key_artifacts if str(n).strip()))[:10],
        "updated_at": updated_at.isoformat(),
    }


def normalize_topic_digest(
    raw: dict[str, Any] | None,
    *,
    fallback_preview: str | None = None,
    fallback_updated_at: datetime | None = None,
) -> BlackboardTopicDigestOut | None:
    if isinstance(raw, dict):
        goal = _compact_text(raw.get("goal"), 160)
        conclusion = _compact_text(raw.get("latest_conclusion") or raw.get("conclusion"), 200)
        arts = [str(i).strip() for i in raw.get("key_artifacts", ()) if str(i).strip()][:10] if isinstance(raw.get("key_artifacts"), list) else []
        parsed_dt = fallback_updated_at
        raw_ts = raw.get("updated_at")
        if isinstance(raw_ts, datetime):
            parsed_dt = raw_ts
        elif isinstance(raw_ts, str) and raw_ts.strip():
            try:
                parsed_dt = datetime.fromisoformat(raw_ts.strip().replace("Z", "+00:00"))
            except ValueError:
                parsed_dt = fallback_updated_at
        if goal or conclusion or arts:
            return BlackboardTopicDigestOut(goal=goal, latest_conclusion=conclusion, key_artifacts=arts, updated_at=parsed_dt)
    if isinstance(fallback_preview, str) and fallback_preview.strip():
        return BlackboardTopicDigestOut(latest_conclusion=_compact_text(fallback_preview, 200), updated_at=fallback_updated_at)
    return None


def format_topic_digest_snippet(raw: BlackboardTopicDigestOut | dict[str, Any] | None, *, fallback_preview: str | None = None, max_chars: int = 160) -> str:
    digest = raw if isinstance(raw, BlackboardTopicDigestOut) else normalize_topic_digest(raw)
    if digest is not None:
        parts = [digest.latest_conclusion or (f"目标：{digest.goal}" if digest.goal else "")]
        if digest.key_artifacts:
            parts.append(f"[产物: {', '.join(digest.key_artifacts[:3])}]")
        if text := " ".join(p for p in parts if p):
            return text[:max_chars]
    return _compact_text(fallback_preview, max_chars) if isinstance(fallback_preview, str) else ""


def format_blackboard_task_line(task: BlackboardTaskItemOut) -> str:
    line = f"- [{task.relation}] {task.title} | 执行者={task.actor_name} | 状态={task.status_label} (run_id={task.run_id})"
    if task.session_id:
        line += f" | session_id={task.session_id}"
    if task.progress_summary:
        line += f" [{task.progress_summary}]"
    return line + (" [待同步]" if task.pending_sync else "")


def format_blackboard_topic_line(topic: BlackboardRelatedTopicOut) -> str:
    line = f"- {topic.title} (session_id={topic.session_id}) | 归属={topic.actor_name} | 状态={topic.status_label}"
    if topic.progress_summary:
        line += f" [{topic.progress_summary}]"
    if topic.goal:
        line += f' | 目标="{topic.goal}"'
    if topic.latest_conclusion:
        line += f' | 进展="{topic.latest_conclusion}"'
    return line


def format_blackboard_file_line(fitem: BlackboardSharedFileOut) -> str:
    line = (
        f"- {fitem.sandbox_path or fitem.filename} | 文件名={fitem.filename} | 版本=v{fitem.version_no}"
        f" | 来源={fitem.producer_name} | 类型={fitem.media_type} | 大小={fitem.byte_size} B | artifact_id={fitem.artifact_id}"
    )
    if fitem.change_summary:
        line += f" | 摘要={fitem.change_summary}"
    if fitem.note:
        line += f" | 备注={fitem.note}"
    return line


def _render_section(heading: str, lines: Sequence[str], *, overflow_count: int = 0, overflow_unit: str = "") -> str:
    if not lines and overflow_count <= 0:
        return ""
    body = [*lines, *([f"… 另有 {overflow_count} 个{overflow_unit}未展开"] if overflow_count > 0 else [])]
    return f"### {heading}\n" + "\n".join(body)


def render_blackboard_tasks_markdown(tasks: Sequence[BlackboardTaskItemOut], *, overflow_count: int = 0) -> str:
    return _render_section("在途与待同步任务", [format_blackboard_task_line(t) for t in tasks], overflow_count=overflow_count, overflow_unit="在途/排队任务")


def render_blackboard_signals_markdown(signals: Sequence[BlackboardSignalItemOut], *, pending_count: int) -> str:
    return _render_section(f"异步事件信号（待消费 {pending_count}）", [f"- [{s.state}] {s.summary}" for s in signals]) if signals else ""


def render_blackboard_topics_markdown(topics: Sequence[BlackboardRelatedTopicOut], *, overflow_count: int = 0) -> str:
    return _render_section("关联开放话题", [format_blackboard_topic_line(t) for t in topics], overflow_count=overflow_count, overflow_unit="关联话题")


def render_blackboard_files_markdown(files: Sequence[BlackboardSharedFileOut], *, overflow_count: int = 0) -> str:
    return _render_section("共享文件与交付物", [format_blackboard_file_line(f) for f in files], overflow_count=overflow_count, overflow_unit="共享文件")


def render_blackboard_prompt_markdown(snapshot: BlackboardSnapshotOut) -> str:
    sections = [
        s
        for s in (
            render_blackboard_tasks_markdown(snapshot.active_tasks),
            render_blackboard_signals_markdown(snapshot.pending_signals, pending_count=snapshot.pending_inbox_count),
            render_blackboard_topics_markdown(snapshot.related_topics, overflow_count=snapshot.topics_overflow_count),
            render_blackboard_files_markdown(snapshot.shared_files, overflow_count=snapshot.files_overflow_count),
        )
        if s
    ]
    if not sections:
        return ""
    titles = {
        "session": "个人会话协作黑板",
        "project": f"项目工作区协作黑板（{snapshot.project_name or snapshot.project_id or ''}）",
        "space": f"协作空间共享黑板（{snapshot.space_title or snapshot.space_id or ''}）",
    }
    return "\n\n".join([f"## {titles.get(snapshot.scope_kind, '协作黑板')}", *sections])


def compute_blackboard_fingerprint(snapshot: BlackboardSnapshotOut) -> str:
    payload = snapshot.model_dump(mode="json", exclude={"fingerprint", "updated_at", "rendered_prompt"})
    return sha256(json.dumps(payload, sort_keys=True, ensure_ascii=False, separators=(",", ":")).encode("utf-8")).hexdigest()[:24]


def blackboard_timestamp_seconds(dt: datetime) -> float:
    return (dt.replace(tzinfo=SHANGHAI_TZ) if dt.tzinfo is None else dt).timestamp()


def max_blackboard_timestamp(candidates: Sequence[datetime | None], *, fallback: datetime) -> datetime:
    valid = [dt for dt in candidates if isinstance(dt, datetime)]
    return max(valid, key=blackboard_timestamp_seconds) if valid else fallback


def build_blackboard_task_item(
    *,
    run_id: str,
    session_id: str | None,
    thread_id: str,
    relation: BlackboardTaskRelation,
    agent_id: int | None,
    actor_name: str,
    title: str,
    state: RunState | str,
    execution_phase: str | None,
    interrupt_kind: InterruptKind | str | None,
    progress_summary: str = "",
    pending_sync: bool = False,
    updated_at: datetime,
) -> BlackboardTaskItemOut:
    safe_intr = safe_interrupt_kind(interrupt_kind)
    status_kind, status_label = classify_blackboard_task_status(state, execution_phase, safe_intr)
    return BlackboardTaskItemOut(
        run_id=run_id,
        session_id=session_id,
        thread_id=thread_id,
        relation=relation,
        agent_id=agent_id,
        actor_name=actor_name,
        title=title[:128],
        state=RunState(state),
        execution_phase=execution_phase or RunExecutionPhase.QUEUED.value,
        interrupt_kind=safe_intr,
        status_kind=status_kind,
        status_label=status_label,
        progress_summary=progress_summary,
        pending_sync=pending_sync,
        updated_at=updated_at,
    )


def build_blackboard_topic_item(
    *,
    session_id: str,
    title: str,
    agent_id: int | None,
    actor_name: str,
    active_run_state: RunState | str | None = None,
    active_run_phase: str | None = None,
    active_run_interrupt_kind: InterruptKind | str | None = None,
    extra_queued: int = 0,
    progress_summary: str = "",
    topic_digest_raw: dict[str, Any] | None = None,
    fallback_preview: str | None = None,
    fallback_conclusion: str = "",
    updated_at: datetime,
) -> BlackboardRelatedTopicOut:
    if active_run_state is not None:
        busy_state, status_label = classify_blackboard_task_status(active_run_state, active_run_phase, safe_interrupt_kind(active_run_interrupt_kind))
        if extra_queued > 0:
            status_label = f"{status_label}（+{extra_queued}排队）"
    else:
        busy_state, status_label, progress_summary = "idle", "空闲", ""
    digest = normalize_topic_digest(topic_digest_raw, fallback_preview=fallback_preview, fallback_updated_at=updated_at)
    return BlackboardRelatedTopicOut(
        session_id=session_id,
        title=title,
        agent_id=agent_id,
        actor_name=actor_name,
        busy_state=busy_state,
        status_label=status_label,
        goal=digest.goal if digest else "",
        latest_conclusion=digest.latest_conclusion if digest else fallback_conclusion,
        progress_summary=progress_summary,
        updated_at=updated_at,
    )


def finalize_blackboard_snapshot(
    *,
    scope_kind: BlackboardScopeKind,
    session_id: str | None = None,
    project_id: str | None = None,
    project_name: str | None = None,
    space_id: str | None = None,
    space_title: str | None = None,
    timestamp_candidates: Sequence[datetime | None],
    fallback_updated_at: datetime,
    active_tasks: list[BlackboardTaskItemOut],
    pending_inbox_count: int = 0,
    pending_signals: list[BlackboardSignalItemOut] | None = None,
    related_topics: list[BlackboardRelatedTopicOut],
    topics_overflow_count: int = 0,
    shared_files: list[BlackboardSharedFileOut],
    files_overflow_count: int = 0,
) -> BlackboardSnapshotOut:
    sigs = list(pending_signals or ())
    draft = BlackboardSnapshotOut(
        scope_kind=scope_kind,
        session_id=session_id,
        project_id=project_id,
        project_name=project_name,
        space_id=space_id,
        space_title=space_title,
        fingerprint="",
        updated_at=max_blackboard_timestamp(
            [
                *timestamp_candidates,
                *(t.updated_at for t in active_tasks),
                *(s.created_at for s in sigs),
                *(rt.updated_at for rt in related_topics),
                *(sf.updated_at for sf in shared_files),
            ],
            fallback=fallback_updated_at,
        ),
        active_tasks=active_tasks,
        pending_inbox_count=pending_inbox_count,
        pending_signals=sigs,
        related_topics=related_topics,
        topics_overflow_count=topics_overflow_count,
        shared_files=shared_files,
        files_overflow_count=files_overflow_count,
    )
    return draft.model_copy(update={"fingerprint": compute_blackboard_fingerprint(draft), "rendered_prompt": render_blackboard_prompt_markdown(draft)})
