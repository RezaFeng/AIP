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

_HUMAN_WAIT_INTERRUPTS: frozenset[str] = frozenset(
    {
        InterruptKind.TOOL_APPROVAL.value,
        InterruptKind.USER_QUESTION.value,
        InterruptKind.STAGNATION_ALERT.value,
    }
)
_SLEEP_INTERRUPTS: frozenset[str] = frozenset(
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
    latest_conclusion: str = Field(default="", description="该话题最新进展或答复结论摘要", examples=["已完成初步合规筛查。"])
    progress_summary: str = Field(default="", description="当前在途任务的任务清单进度摘要", examples=["已完成 1/3", ""])
    updated_at: UtcDatetime = Field(description="话题最近活跃时间（UTC）", examples=["2026-12-16T08:02:00Z"])


class BlackboardSharedFileOut(BaseModel):
    """黑板展示的共享参考文件或正式交付物摘要。"""

    artifact_id: str = Field(description="文件产物唯一 ID", examples=["550e8400-e29b-41d4-a716-446655440040"])
    filename: str = Field(description="文件名", examples=["Q4营收分析报告.md"])
    version_no: int = Field(default=1, ge=1, description="当前最新版本号", examples=[2])
    producer_name: str = Field(description="文件产出者或上传者名称", examples=["财务分析专家"])
    producer_thread_id: str | None = Field(default=None, description="产出该文件的子代理线程 ID；非子代理产出为空", examples=[None])
    media_type: str = Field(description="服务端核验后的媒体类型", examples=["text/markdown"])
    byte_size: int = Field(default=0, ge=0, description="文件字节大小", examples=[12480])
    change_summary: str | None = Field(default=None, description="本版本变更或内容语义摘要", examples=["补充了华南区 Q4 同比拆解与风险提示。", None])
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


def classify_run_blackboard_status(
    state: RunState | str,
    execution_phase: str | None = None,
    interrupt_kind: InterruptKind | str | None = None,
) -> tuple[BlackboardStatusKind, str]:
    """将运行状态、细粒度执行阶段与中断类型统一投影为黑板态势键与中文文案。"""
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
        if intr_val in _SLEEP_INTERRUPTS:
            return "sleeping", "休眠等待唤醒"
        if intr_val in _HUMAN_WAIT_INTERRUPTS or intr_val is None:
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


def parse_blackboard_topic_digest(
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


def compute_blackboard_fingerprint(snapshot: BlackboardSnapshotOut) -> str:
    """基于黑板实质内容计算稳定 SHA-256 短指纹（忽略 fingerprint 与顶层 updated_at）。"""
    payload = snapshot.model_dump(mode="json", exclude={"fingerprint", "updated_at"})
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
