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
BlackboardStatusKind = Literal[
    "running",
    "queued",
    "waiting_human",
    "coordinating_subagents",
    "sleeping",
    "completed",
    "failed",
]

HUMAN_WAIT_INTERRUPT_KINDS: frozenset[str] = frozenset(
    {
        InterruptKind.TOOL_APPROVAL.value,
        InterruptKind.TOOL_RECONCILIATION.value,
        InterruptKind.USER_QUESTION.value,
        InterruptKind.STAGNATION_ALERT.value,
    }
)
SLEEP_INTERRUPT_KINDS: frozenset[str] = frozenset(
    {
        InterruptKind.TIMER.value,
        InterruptKind.EXTERNAL_EVENT.value,
    }
)


class BlackboardTopicDigestOut(BaseModel):
    """当前话题或会话的轻量结构化进展摘要。"""

    goal: str = Field(default="", description="当前话题或任务的核心目标", examples=["完成 Q4 营收差异归因与汇总报告"])
    latest_conclusion: str = Field(default="", description="最近一轮执行产出的核心结论摘要", examples=["已完成华东与华南区核对并输出初稿。"])
    key_artifacts: list[str] = Field(
        default_factory=list,
        description="本话题关键交付物文件名列表",
        examples=[["Q4营收分析报告.md"], []],
    )
    updated_at: UtcDatetime | None = Field(
        default=None,
        description="进展摘要最近更新时间（UTC）",
        examples=["2026-12-16T08:00:00Z", None],
    )


class BlackboardTaskItemOut(BaseModel):
    """黑板中的单个协同任务态势条目（子代理、同项目并发任务或协作空间在途任务）。"""

    run_id: str = Field(description="关联运行 ID", examples=["550e8400-e29b-41d4-a716-446655440001"])
    session_id: str | None = Field(default=None, description="所属会话 ID", examples=["550e8400-e29b-41d4-a716-446655440000", None])
    thread_id: str = Field(description="检查点线程 ID", examples=["550e8400-e29b-41d4-a716-446655440099"])
    relation: BlackboardTaskRelation = Field(
        description="任务归属关系：subagent 子代理、peer_project 同项目兄弟任务、space_task 协作空间任务",
        examples=["subagent"],
    )
    agent_id: int | None = Field(default=None, description="执行该任务的专职智能体 ID；临时子代理或群助手为空", examples=[2, None])
    actor_name: str = Field(description="执行者展示名称", examples=["法务审查专家"])
    title: str = Field(description="任务标题或委派目标摘要", examples=["核查违约金与不可抗力条款"])
    state: RunState = Field(description="运行生命周期状态", examples=["running"])
    execution_phase: str = Field(
        default=RunExecutionPhase.QUEUED.value,
        description="细粒度执行阶段投影",
        examples=["thinking", "tool_executing", "waiting_human"],
    )
    interrupt_kind: InterruptKind | None = Field(default=None, description="当前挂起中的中断类型；非中断态为空", examples=["tool_approval", None])
    status_kind: BlackboardStatusKind = Field(
        description="前端统一展示态势分类：running/queued/waiting_human/coordinating_subagents/sleeping/completed/failed",
        examples=["running"],
    )
    status_label: str = Field(
        description="面向用户的中文执行态势标签",
        examples=["思考生成中", "执行工具中", "整理上下文中", "等待人工确认", "协同子任务中", "休眠等待唤醒", "排队中"],
    )
    progress_summary: str = Field(default="", description="基于任务清单压缩的进度摘要", examples=["已完成 2/4（进行中：核查违约金）", ""])
    pending_sync: bool = Field(default=False, description="是否已完成但尚未同步回主对话上下文", examples=[False])
    updated_at: UtcDatetime = Field(description="任务最近状态更新时间（UTC）", examples=["2026-12-16T08:05:00Z"])


class BlackboardSignalItemOut(BaseModel):
    """会话反应式收件箱中的异步事件信号条目。"""

    id: str = Field(description="收件箱事件唯一 ID", examples=["550e8400-e29b-41d4-a716-446655440020"])
    source_kind: str = Field(
        description="事件来源类型：subagent_terminal/subagent_blocked/workspace_task_terminal/external_signal",
        examples=["subagent_terminal"],
    )
    source_run_id: str | None = Field(default=None, description="产生该事件的来源运行 ID", examples=["550e8400-e29b-41d4-a716-446655440001", None])
    state: str = Field(description="收件箱投递状态：pending/claimed/consumed/expired", examples=["pending"])
    summary: str = Field(description="人类与模型均易读的结构化信号摘要", examples=["[后台子代理终态] 合同核查 (state=completed)"])
    created_at: UtcDatetime = Field(description="信号入队时间（UTC）", examples=["2026-12-16T08:05:10Z"])


class BlackboardRelatedTopicOut(BaseModel):
    """同项目或协作空间内的关联开放话题摘要。"""

    session_id: str = Field(description="关联话题会话 ID", examples=["550e8400-e29b-41d4-a716-446655440030"])
    title: str = Field(description="话题标题", examples=["华南区合规复核"])
    agent_id: int | None = Field(default=None, description="话题归属专职智能体 ID；内置群助手或默认主控为空", examples=[3, None])
    actor_name: str = Field(description="话题归属执行者展示名称", examples=["合规顾问"])
    busy_state: str = Field(
        description="话题当前忙碌状态键（idle/running/queued/waiting_human/coordinating_subagents/sleeping）",
        examples=["idle", "running"],
    )
    status_label: str = Field(description="话题状态中文展示标签", examples=["空闲", "思考生成中"])
    goal: str = Field(default="", description="关联话题的核心目标摘要", examples=["核对华南区 Q4 营收差异", ""])
    latest_conclusion: str = Field(default="", description="该话题最新进展或答复结论摘要", examples=["已完成初步合规筛查。"])
    progress_summary: str = Field(default="", description="当前在途任务的任务清单进度摘要", examples=["已完成 1/3", ""])
    updated_at: UtcDatetime = Field(description="话题最近活跃时间（UTC）", examples=["2026-12-16T08:02:00Z"])


class BlackboardSharedFileOut(BaseModel):
    """黑板展示的共享参考文件或正式交付物摘要。"""

    artifact_id: str = Field(description="文件产物唯一 ID", examples=["550e8400-e29b-41d4-a716-446655440040"])
    filename: str = Field(description="文件名", examples=["Q4营收分析报告.md"])
    sandbox_path: str | None = Field(
        default=None,
        description="文件在智能体代码沙箱与 read_file 工具中的只读挂载路径",
        examples=["/input/Q4营收分析报告.md", None],
    )
    version_no: int = Field(default=1, ge=1, description="当前最新版本号", examples=[2])
    producer_name: str = Field(description="文件产出者或上传者名称", examples=["财务分析专家"])
    producer_thread_id: str | None = Field(default=None, description="产出该文件的子代理线程 ID；非子代理产出为空", examples=[None])
    media_type: str = Field(description="服务端核验后的媒体类型", examples=["text/markdown"])
    byte_size: int = Field(default=0, ge=0, description="文件字节大小", examples=[12480])
    change_summary: str | None = Field(default=None, description="本版本变更或内容语义摘要", examples=["补充了华南区 Q4 同比拆解与风险提示。", None])
    note: str | None = Field(default=None, description="共享参考文件附带备注；无备注时为空", examples=["财务部核定口径", None])
    updated_at: UtcDatetime = Field(description="文件最新版本更新时间（UTC）", examples=["2026-12-16T08:03:00Z"])


class BlackboardSnapshotOut(BaseModel):
    """统一结构化协作黑板快照（覆盖默认个人会话、项目工作区与协作空间三类作用域）。"""

    scope_kind: BlackboardScopeKind = Field(description="黑板作用域类型：session / project / space", examples=["project"])
    session_id: str | None = Field(default=None, description="当前会话 ID；空间级黑板为空", examples=["550e8400-e29b-41d4-a716-446655440000", None])
    project_id: str | None = Field(default=None, description="所属项目工作区 ID；非项目作用域为空", examples=["550e8400-e29b-41d4-a716-446655440100", None])
    project_name: str | None = Field(default=None, description="所属项目工作区名称", examples=["Q4财务复盘工作区", None])
    space_id: str | None = Field(default=None, description="所属协作空间 ID；非空间作用域为空", examples=["550e8400-e29b-41d4-a716-446655440200", None])
    space_title: str | None = Field(default=None, description="所属协作空间标题", examples=["研发产品协同群", None])
    fingerprint: str = Field(description="内容稳定 SHA-256 短指纹，用于 SSE 增量去重", examples=["a1b2c3d4e5f60718293a4b5c"])
    updated_at: UtcDatetime = Field(description="黑板快照内容最近更新时间（UTC）", examples=["2026-12-16T08:05:10Z"])
    topic_digest: BlackboardTopicDigestOut | None = Field(
        default=None,
        description="当前话题结构化进展摘要；尚无进展时为空",
        examples=[{"goal": "核对 Q4 营收", "latest_conclusion": "已完成初步核对", "key_artifacts": []}, None],
    )
    active_tasks: list[BlackboardTaskItemOut] = Field(
        default_factory=list,
        description="活跃在途、排队、挂起及待同步回流的协同任务列表",
        examples=[[]],
    )
    pending_inbox_count: int = Field(default=0, ge=0, description="当前尚未被主对话消费的待处理异步事件数量", examples=[1])
    pending_signals: list[BlackboardSignalItemOut] = Field(
        default_factory=list,
        description="当前待消费与最近已投递的异步事件信号列表",
        examples=[[]],
    )
    related_topics: list[BlackboardRelatedTopicOut] = Field(
        default_factory=list,
        description="同项目兄弟话题或协作空间开放话题摘要列表",
        examples=[[]],
    )
    topics_overflow_count: int = Field(default=0, ge=0, description="因展示上限未展开的其余关联话题数量", examples=[0])
    shared_files: list[BlackboardSharedFileOut] = Field(
        default_factory=list,
        description="项目/空间共享文件或会话正式交付物列表（含变更摘要）",
        examples=[[]],
    )
    files_overflow_count: int = Field(default=0, ge=0, description="因展示上限未展开的其余共享文件数量", examples=[0])
    rendered_prompt: str = Field(
        default="",
        description="后端按本黑板快照渲染并实际注入给智能体运行上下文的完整 Markdown 原文；无活跃协作黑板内容时为空字符串",
        examples=["## 项目工作区协作黑板（Q4财务复盘工作区）...", ""],
    )


def safe_interrupt_kind(raw: InterruptKind | str | None) -> InterruptKind | None:
    """安全解析中断类型枚举值；非法或空值返回 None。"""
    if raw is None:
        return None
    if isinstance(raw, InterruptKind):
        return raw
    cleaned = str(raw).strip()
    if not cleaned:
        return None
    try:
        return InterruptKind(cleaned)
    except ValueError:
        return None


def is_human_waiting_interrupt(active_interrupt_kind: InterruptKind | str | None) -> bool:
    """判断中断态运行是否正在等待人工确认（未知旧行 None 保守按人工待确认处理，阻止直接续接）。"""
    if active_interrupt_kind is None:
        return True
    kind_val = active_interrupt_kind.value if isinstance(active_interrupt_kind, InterruptKind) else str(active_interrupt_kind).strip()
    return not kind_val or kind_val in HUMAN_WAIT_INTERRUPT_KINDS


def classify_blackboard_task_status(
    state: RunState | str,
    execution_phase: str | None = None,
    interrupt_kind: InterruptKind | str | None = None,
) -> tuple[BlackboardStatusKind, str]:
    """将运行状态、细粒度执行阶段与中断类型统一投影为黑板态势键与中文文案（唯一真相源）。"""
    state_val = state.value if isinstance(state, RunState) else str(state)
    phase_val = str(execution_phase or "").strip()
    intr_val = interrupt_kind.value if isinstance(interrupt_kind, InterruptKind) else (str(interrupt_kind).strip() if interrupt_kind else None)

    if state_val == RunState.QUEUED.value:
        return "queued", "排队中"
    if state_val == RunState.COMPLETED.value:
        return "completed", "已完成"
    if state_val == RunState.TIMED_OUT.value:
        return "failed", "执行超时"
    if state_val == RunState.CANCELLED.value:
        return "failed", "已取消"
    if state_val == RunState.FAILED.value:
        return "failed", "执行失败"
    if state_val == RunState.INTERRUPTED.value:
        if intr_val == InterruptKind.DELEGATION.value:
            return "coordinating_subagents", "协同子任务中"
        if intr_val in SLEEP_INTERRUPT_KINDS:
            return "sleeping", "休眠等待唤醒"
        if intr_val in HUMAN_WAIT_INTERRUPT_KINDS or intr_val is None:
            return "waiting_human", "等待人工确认"
        return "waiting_human", "等待人工确认"

    if phase_val == RunExecutionPhase.TOOL_EXECUTING.value:
        return "running", "执行工具中"
    if phase_val == RunExecutionPhase.COMPACTING.value:
        return "running", "整理上下文中"
    if phase_val == RunExecutionPhase.PREPARING.value:
        return "running", "准备上下文中"
    if phase_val == RunExecutionPhase.FINISHING.value:
        return "running", "收尾交付中"
    if phase_val == RunExecutionPhase.WAITING_SUBAGENTS.value:
        return "coordinating_subagents", "协同子任务中"
    if phase_val == RunExecutionPhase.WAITING_HUMAN.value:
        return "waiting_human", "等待人工确认"
    if phase_val == RunExecutionPhase.SLEEPING.value:
        return "sleeping", "休眠等待唤醒"
    if phase_val == RunExecutionPhase.QUEUED.value:
        return "queued", "排队中"
    return "running", "思考生成中"


def classify_run_blackboard_status(
    state: RunState | str,
    execution_phase: str | None = None,
    interrupt_kind: InterruptKind | str | None = None,
) -> tuple[BlackboardStatusKind, str]:
    """兼容别名：转调 classify_blackboard_task_status。"""
    return classify_blackboard_task_status(state, execution_phase, interrupt_kind)


def format_interrupted_prompt_state(
    active_interrupt_kind: InterruptKind | str | None,
    *,
    extra_queued: int = 0,
) -> tuple[str, str]:
    """按 active_interrupt_kind 统一映射 INTERRUPTED 运行的黑板 Prompt 态势键与语义文案。"""
    kind_val = (
        active_interrupt_kind.value
        if isinstance(active_interrupt_kind, InterruptKind)
        else (str(active_interrupt_kind).strip() if active_interrupt_kind else None)
    )
    queue_suffix = f"，+{extra_queued}排队" if extra_queued > 0 else ""
    if kind_val in HUMAN_WAIT_INTERRUPT_KINDS:
        return (
            RunState.INTERRUPTED.value,
            f"waiting_human(等待人工确认，不可直接续接{queue_suffix})",
        )
    if kind_val == InterruptKind.DELEGATION.value:
        return (
            "coordinating_subagents",
            f"coordinating_subagents(正在协同汇总子代理，可排队续接{queue_suffix})",
        )
    if kind_val in SLEEP_INTERRUPT_KINDS:
        return (
            "sleeping",
            f"sleeping(休眠等待触发{queue_suffix})",
        )
    return (
        RunState.INTERRUPTED.value,
        f"waiting_approval(等待人工审批，不可直接续接{queue_suffix})",
    )


def format_blackboard_prompt_run_state(
    state: RunState | str,
    active_interrupt_kind: InterruptKind | str | None = None,
    *,
    extra_queued: int = 0,
) -> tuple[str, str]:
    """将运行状态统一格式化为路由/上下文 Prompt 所需的态势键与中文语义标签。"""
    state_val = state.value if isinstance(state, RunState) else str(state)
    if state_val == RunState.INTERRUPTED.value:
        return format_interrupted_prompt_state(active_interrupt_kind, extra_queued=extra_queued)
    return state_val, (f"{state_val}(+{extra_queued}排队)" if extra_queued > 0 else state_val)


def build_topic_digest_payload(
    *,
    goal: str,
    latest_conclusion: str,
    key_artifacts: Sequence[str],
    updated_at: datetime,
) -> dict[str, Any]:
    """统一构造轻量结构化话题滚动摘要（Episodic Topic Digest），供个人、项目与空间共用。"""
    return {
        "goal": " ".join((goal or "").strip().split())[:160],
        "latest_conclusion": " ".join((latest_conclusion or "").strip().split())[:200],
        "key_artifacts": list(dict.fromkeys(str(name).strip() for name in key_artifacts if str(name).strip()))[:10],
        "updated_at": updated_at.isoformat(),
    }


def normalize_topic_digest(
    raw: dict[str, Any] | None,
    *,
    fallback_preview: str | None = None,
    fallback_updated_at: datetime | None = None,
) -> BlackboardTopicDigestOut | None:
    """将 AgentSession.topic_digest_json 或回退预览规范化为 BlackboardTopicDigestOut。"""
    if isinstance(raw, dict):
        goal = " ".join(str(raw.get("goal") or "").strip().split())[:160]
        conclusion = " ".join(str(raw.get("latest_conclusion") or raw.get("conclusion") or "").strip().split())[:200]
        raw_arts = raw.get("key_artifacts")
        artifacts = [str(item).strip() for item in raw_arts if str(item).strip()][:10] if isinstance(raw_arts, list) else []
        parsed_updated: datetime | None = fallback_updated_at
        raw_ts = raw.get("updated_at")
        if isinstance(raw_ts, datetime):
            parsed_updated = raw_ts
        elif isinstance(raw_ts, str) and raw_ts.strip():
            try:
                parsed_updated = datetime.fromisoformat(raw_ts.strip().replace("Z", "+00:00"))
            except ValueError:
                parsed_updated = fallback_updated_at
        if goal or conclusion or artifacts:
            return BlackboardTopicDigestOut(
                goal=goal,
                latest_conclusion=conclusion,
                key_artifacts=artifacts,
                updated_at=parsed_updated,
            )
    if isinstance(fallback_preview, str) and fallback_preview.strip():
        return BlackboardTopicDigestOut(
            goal="",
            latest_conclusion=" ".join(fallback_preview.strip().split())[:200],
            key_artifacts=[],
            updated_at=fallback_updated_at,
        )
    return None


def parse_blackboard_topic_digest(
    raw: dict[str, Any] | None,
    *,
    fallback_preview: str | None = None,
    fallback_updated_at: datetime | None = None,
) -> BlackboardTopicDigestOut | None:
    """兼容别名：转调 normalize_topic_digest。"""
    return normalize_topic_digest(
        raw,
        fallback_preview=fallback_preview,
        fallback_updated_at=fallback_updated_at,
    )


def format_topic_digest_snippet(
    raw: BlackboardTopicDigestOut | dict[str, Any] | None,
    *,
    fallback_preview: str | None = None,
    max_chars: int = 160,
) -> str:
    """将结构化 topic_digest 或回退预览格式化为单行黑板摘要片段。"""
    digest = raw if isinstance(raw, BlackboardTopicDigestOut) else normalize_topic_digest(raw, fallback_preview=None)
    if digest is not None:
        parts: list[str] = []
        if digest.latest_conclusion:
            parts.append(digest.latest_conclusion)
        elif digest.goal:
            parts.append(f"目标：{digest.goal}")
        if digest.key_artifacts:
            parts.append(f"[产物: {', '.join(digest.key_artifacts[:3])}]")
        if parts:
            return " ".join(parts)[:max_chars]
    if isinstance(fallback_preview, str) and fallback_preview.strip():
        return " ".join(fallback_preview.strip().split())[:max_chars]
    return ""


def format_blackboard_task_line(task: BlackboardTaskItemOut) -> str:
    """将协同任务态势条目格式化为前后端与 Agent 运行上下文严格同源的单行摘要。"""
    line = f"- [{task.relation}] {task.title} | 执行者={task.actor_name} | 状态={task.status_label} (run_id={task.run_id})"
    if task.session_id:
        line += f" | session_id={task.session_id}"
    if task.progress_summary:
        line += f" [{task.progress_summary}]"
    if task.pending_sync:
        line += " [待同步]"
    return line


def format_blackboard_topic_line(topic: BlackboardRelatedTopicOut) -> str:
    """将关联开放话题条目格式化为前后端与 Agent 运行上下文严格同源的单行摘要。"""
    line = f"- {topic.title} (session_id={topic.session_id}) | 归属={topic.actor_name} | 状态={topic.status_label}"
    if topic.progress_summary:
        line += f" [{topic.progress_summary}]"
    if topic.goal:
        line += f' | 目标="{topic.goal}"'
    if topic.latest_conclusion:
        line += f' | 进展="{topic.latest_conclusion}"'
    return line


def format_blackboard_file_line(fitem: BlackboardSharedFileOut) -> str:
    """将共享文件条目格式化为前后端与 Agent 运行上下文严格同源的单行索引。"""
    line = (
        f"- {fitem.sandbox_path or fitem.filename} | 文件名={fitem.filename} | 版本=v{fitem.version_no}"
        f" | 来源={fitem.producer_name} | 类型={fitem.media_type}"
        f" | 大小={fitem.byte_size} B | artifact_id={fitem.artifact_id}"
    )
    if fitem.change_summary:
        line += f" | 摘要={fitem.change_summary}"
    if fitem.note:
        line += f" | 备注={fitem.note}"
    return line


def render_blackboard_tasks_markdown(
    tasks: Sequence[BlackboardTaskItemOut],
    *,
    overflow_count: int = 0,
) -> str:
    """将在途与待同步协同任务列表渲染为统一 Markdown 分节；无任务时返回空字符串。"""
    if not tasks and overflow_count <= 0:
        return ""
    lines = [format_blackboard_task_line(task) for task in tasks]
    if overflow_count > 0:
        lines.append(f"… 另有 {overflow_count} 个在途/排队任务未展开")
    return "### 在途与待同步任务\n" + "\n".join(lines)


def render_blackboard_signals_markdown(
    signals: Sequence[BlackboardSignalItemOut],
    *,
    pending_count: int,
) -> str:
    """将异步事件信号列表渲染为统一 Markdown 分节；无信号时返回空字符串。"""
    if not signals:
        return ""
    sig_lines = [f"- [{sig.state}] {sig.summary}" for sig in signals]
    return f"### 异步事件信号（待消费 {pending_count}）\n" + "\n".join(sig_lines)


def render_blackboard_topics_markdown(
    topics: Sequence[BlackboardRelatedTopicOut],
    *,
    overflow_count: int = 0,
) -> str:
    """将关联开放话题列表渲染为统一 Markdown 分节；无话题时返回空字符串。"""
    if not topics and overflow_count <= 0:
        return ""
    topic_lines = [format_blackboard_topic_line(topic) for topic in topics]
    if overflow_count > 0:
        topic_lines.append(f"… 另有 {overflow_count} 个关联话题未展开")
    return "### 关联开放话题\n" + "\n".join(topic_lines)


def render_blackboard_files_markdown(
    files: Sequence[BlackboardSharedFileOut],
    *,
    overflow_count: int = 0,
) -> str:
    """将共享文件与交付物列表渲染为统一 Markdown 分节；无文件时返回空字符串。"""
    if not files and overflow_count <= 0:
        return ""
    file_lines = [format_blackboard_file_line(fitem) for fitem in files]
    if overflow_count > 0:
        file_lines.append(f"… 另有 {overflow_count} 个共享文件未展开")
    return "### 共享文件与交付物\n" + "\n".join(file_lines)


def render_blackboard_prompt_markdown(snapshot: BlackboardSnapshotOut) -> str:
    """将统一结构化协作黑板快照渲染为面向 LLM 上下文注入的完整 Markdown 原文；无活跃协作内容时返回空字符串。"""
    body_sections = [
        section
        for section in (
            render_blackboard_tasks_markdown(snapshot.active_tasks),
            render_blackboard_signals_markdown(
                snapshot.pending_signals,
                pending_count=snapshot.pending_inbox_count,
            ),
            render_blackboard_topics_markdown(
                snapshot.related_topics,
                overflow_count=snapshot.topics_overflow_count,
            ),
            render_blackboard_files_markdown(
                snapshot.shared_files,
                overflow_count=snapshot.files_overflow_count,
            ),
        )
        if section
    ]
    if not body_sections:
        return ""
    scope_titles = {
        "session": "个人会话协作黑板",
        "project": f"项目工作区协作黑板（{snapshot.project_name or snapshot.project_id or ''}）",
        "space": f"协作空间共享黑板（{snapshot.space_title or snapshot.space_id or ''}）",
    }
    return "\n\n".join([f"## {scope_titles.get(snapshot.scope_kind, '协作黑板')}", *body_sections])


def compute_blackboard_fingerprint(snapshot: BlackboardSnapshotOut) -> str:
    """基于黑板实质内容计算稳定 SHA-256 短指纹（忽略 fingerprint、顶层 updated_at 与派生 rendered_prompt）。"""
    payload = snapshot.model_dump(mode="json", exclude={"fingerprint", "updated_at", "rendered_prompt"})
    raw = json.dumps(payload, sort_keys=True, ensure_ascii=False, separators=(",", ":"))
    return sha256(raw.encode("utf-8")).hexdigest()[:24]


def blackboard_timestamp_seconds(dt: datetime) -> float:
    """将数据库本地时间或带时区时间统一换算为 UTC Unix 秒数，避免 naive/aware 比较报错。"""
    aware = dt.replace(tzinfo=SHANGHAI_TZ) if dt.tzinfo is None else dt
    return aware.timestamp()


def max_blackboard_timestamp(candidates: Sequence[datetime | None], *, fallback: datetime) -> datetime:
    """安全取多源时间戳中的最新时刻（兼容 naive ShanghaiDateTime 与 aware UTC datetime）。"""
    valid = [dt for dt in candidates if isinstance(dt, datetime)]
    if not valid:
        return fallback
    return max(valid, key=blackboard_timestamp_seconds)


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
    """统一组装单个黑板协同任务态势条目（个人会话、项目工作区与协作空间共用）。"""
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
    """统一组装单个黑板关联开放话题条目（消除 sessions/blackboard 与 spaces/blackboard 重复投影）。"""
    if active_run_state is not None:
        safe_intr = safe_interrupt_kind(active_run_interrupt_kind)
        busy_state, status_label = classify_blackboard_task_status(active_run_state, active_run_phase, safe_intr)
        if extra_queued > 0:
            status_label = f"{status_label}（+{extra_queued}排队）"
    else:
        busy_state, status_label = "idle", "空闲"
        progress_summary = ""
    digest = normalize_topic_digest(
        topic_digest_raw,
        fallback_preview=fallback_preview,
        fallback_updated_at=updated_at,
    )
    goal = digest.goal if digest is not None else ""
    conclusion = digest.latest_conclusion if digest is not None else fallback_conclusion
    return BlackboardRelatedTopicOut(
        session_id=session_id,
        title=title,
        agent_id=agent_id,
        actor_name=actor_name,
        busy_state=busy_state,
        status_label=status_label,
        goal=goal,
        latest_conclusion=conclusion,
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
    """统一组装 BlackboardSnapshotOut 并派生内容指纹与注入用 Markdown 原文（唯一组装内核）。"""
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
                *(s.created_at for s in (pending_signals or ())),
                *(rt.updated_at for rt in related_topics),
                *(sf.updated_at for sf in shared_files),
            ],
            fallback=fallback_updated_at,
        ),
        topic_digest=None,
        active_tasks=active_tasks,
        pending_inbox_count=pending_inbox_count,
        pending_signals=list(pending_signals or ()),
        related_topics=related_topics,
        topics_overflow_count=topics_overflow_count,
        shared_files=shared_files,
        files_overflow_count=files_overflow_count,
        rendered_prompt="",
    )
    rendered_prompt = render_blackboard_prompt_markdown(draft)
    return draft.model_copy(
        update={
            "fingerprint": compute_blackboard_fingerprint(draft),
            "rendered_prompt": rendered_prompt,
        }
    )
