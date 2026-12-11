# -*- coding: utf-8 -*-
"""可观测性端到端轨迹回放、脱敏 JSONL 导出、步骤级检查点分叉与评测样本提取服务。"""

from collections.abc import Sequence
from datetime import datetime, timezone

from sqlalchemy import or_, select
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.custom_exception import CustomException
from app.core.enums.common import MessageRole
from app.core.enums.run import RunState
from app.core.settings import RunRuntimeSettings
from app.models.base import shanghai_datetime
from app.models.observability import AgentRunSpan
from app.models.provider import ModelCatalog
from app.models.run import AgentRun, AgentRunMessage, RunInterrupt
from app.schemas.agent_session import SessionOut
from app.schemas.observability import (
    RunTrajectoryOut,
    SpanOut,
    SubagentTrajectoryOut,
    TrajectoryArtifactOut,
    TrajectoryEvalSampleOut,
    TrajectoryFrameOut,
    TrajectoryInterruptOut,
)
from app.services.artifacts.store import list_run_generated_artifacts
from app.services.observability.metrics import build_trace_summaries
from app.services.observability.spec import format_sanitized_jsonl_line, redact_observability_value
from app.services.runs.streaming.ag_ui import load_projection
from app.services.runs.streaming.sse import can_read_run, get_authorized_run
from app.services.sessions.service import fork_run_step_to_session


def _datetime_to_ms(value: datetime | None) -> int:
    if value is None:
        return 0
    aware = shanghai_datetime(value)
    if aware is None:
        return 0
    return max(0, int(aware.timestamp() * 1000))


async def _load_run_frames(db: AsyncSession, run: AgentRun, *, fallback_ts_ms: int) -> list[TrajectoryFrameOut]:
    _, raw_frames = await load_projection(db, run)
    result: list[TrajectoryFrameOut] = []
    for item in raw_frames:
        event = item.get("event") if isinstance(item, dict) else {}
        if not isinstance(event, dict):
            event = {}
        raw_ts = event.get("timestamp")
        ts_ms = int(raw_ts) if isinstance(raw_ts, (int, float)) and raw_ts > 0 else fallback_ts_ms
        result.append(
            TrajectoryFrameOut(
                sequence=int(item.get("sequence", len(result) + 1)),
                ts_ms=ts_ms,
                event=event,
            )
        )
    return result


async def _load_run_artifacts(db: AsyncSession, run_id: str, actor_id: int) -> list[TrajectoryArtifactOut]:
    try:
        raw_items = await list_run_generated_artifacts(db, run_id, actor_id)
    except CustomException:
        return []
    artifacts: list[TrajectoryArtifactOut] = []
    for item in raw_items:
        artifacts.append(
            TrajectoryArtifactOut(
                artifact_id=str(item["id"]),
                filename=str(item.get("filename") or ""),
                media_type=item.get("media_type"),
                byte_size=int(item["byte_size"]) if item.get("byte_size") is not None else None,
                available=True,
                run_id=str(item.get("run_id") or run_id),
            )
        )
    return artifacts


def _span_to_out(span: AgentRunSpan) -> SpanOut:
    sanitized_attrs = (
        redact_observability_value(span.attributes)
        if isinstance(span.attributes, dict)
        else None
    )
    return SpanOut(
        id=span.id,
        trace_id=span.trace_id,
        span_id=span.span_id,
        parent_span_id=span.parent_span_id,
        run_id=span.run_id,
        parent_run_id=span.parent_run_id,
        span_kind=str(span.span_kind),
        name=span.name,
        step_index=span.step_index,
        status=str(span.status),
        failure_code=span.failure_code,
        started_at_ms=int(span.started_at_ms),
        ended_at_ms=int(span.ended_at_ms) if span.ended_at_ms is not None else None,
        duration_ms=int(span.duration_ms) if span.duration_ms is not None else None,
        ttft_ms=int(span.ttft_ms) if span.ttft_ms is not None else None,
        model_id=span.model_id,
        provider_id=span.provider_id,
        model_name=span.model_name,
        input_tokens=span.input_tokens,
        output_tokens=span.output_tokens,
        cached_input_tokens=span.cached_input_tokens,
        reasoning_tokens=span.reasoning_tokens,
        total_tokens=span.total_tokens,
        tool_call_id=span.tool_call_id,
        call_kind=span.call_kind,
        checkpoint_id=span.checkpoint_id,
        forkable=bool(span.forkable),
        start_event_seq=span.start_event_seq,
        end_event_seq=span.end_event_seq,
        attributes=sanitized_attrs if isinstance(sanitized_attrs, dict) else None,
    )


def _compute_timeline_bounds(
    run: AgentRun,
    spans: Sequence[SpanOut],
    frames: Sequence[TrajectoryFrameOut],
    subagents: Sequence[SubagentTrajectoryOut],
) -> tuple[int, int]:
    timestamps: list[int] = []
    for sp in spans:
        if sp.started_at_ms > 0:
            timestamps.append(sp.started_at_ms)
        if sp.ended_at_ms is not None and sp.ended_at_ms > 0:
            timestamps.append(sp.ended_at_ms)
        elif sp.duration_ms is not None and sp.started_at_ms > 0:
            timestamps.append(sp.started_at_ms + sp.duration_ms)
    for frame in frames:
        if frame.ts_ms > 0:
            timestamps.append(frame.ts_ms)
    for sub in subagents:
        for frame in sub.frames:
            if frame.ts_ms > 0:
                timestamps.append(frame.ts_ms)

    if not timestamps:
        start_ms = _datetime_to_ms(run.create_time)
        end_ms = _datetime_to_ms(run.finished_at) if run.finished_at is not None else start_ms
        return start_ms, max(start_ms, end_ms)

    start_ms = min(timestamps)
    end_ms = max(timestamps)
    return start_ms, max(start_ms, end_ms)


def _suggest_expected_contains(reference_answer: str | None) -> str | None:
    if not reference_answer:
        return None
    for line in reference_answer.splitlines():
        cleaned = line.strip().lstrip("#*-•> ").strip()
        if cleaned:
            return cleaned[:80]
    cleaned_all = reference_answer.strip()
    return cleaned_all[:80] if cleaned_all else None


async def load_run_trajectory(
    db: AsyncSession,
    run_id: str,
    actor_id: int,
    *,
    include_subagents: bool = True,
    run_settings: RunRuntimeSettings | None = None,
) -> RunTrajectoryOut:
    """加载单次运行的完整端到端轨迹（严格仅限所有者，严禁管理员越权）。"""
    del run_settings
    run = await get_authorized_run(db, run_id, actor_id)

    children: list[AgentRun] = []
    if include_subagents:
        raw_children = (
            await db.scalars(
                select(AgentRun)
                .where(
                    AgentRun.parent_run_id == run.id,
                    AgentRun.owner_id == actor_id,
                    AgentRun.is_deleted == 0,
                )
                .order_by(AgentRun.create_time.asc(), AgentRun.id.asc())
            )
        ).all()
        for child in raw_children:
            if await can_read_run(db, child, actor_id):
                children.append(child)

    all_runs = [run, *children]
    summaries = await build_trace_summaries(db, all_runs, actor_id=actor_id)
    summary_by_id = {item.run_id: item for item in summaries}
    all_run_ids = [r.id for r in all_runs]

    span_rows = (
        await db.scalars(
            select(AgentRunSpan)
            .where(
                AgentRunSpan.run_id.in_(all_run_ids),
                AgentRunSpan.owner_id == actor_id,
            )
            .order_by(
                AgentRunSpan.started_at_ms.asc(),
                AgentRunSpan.step_index.asc(),
                AgentRunSpan.id.asc(),
            )
        )
    ).all()
    spans = [_span_to_out(row) for row in span_rows]

    main_fallback_ms = _datetime_to_ms(run.create_time)
    main_frames = await _load_run_frames(db, run, fallback_ts_ms=main_fallback_ms)
    main_artifacts = await _load_run_artifacts(db, run.id, actor_id)

    subagent_trajectories: list[SubagentTrajectoryOut] = []
    for child in children:
        child_frames = await _load_run_frames(db, child, fallback_ts_ms=_datetime_to_ms(child.create_time))
        child_artifacts = await _load_run_artifacts(db, child.id, actor_id)
        subagent_trajectories.append(
            SubagentTrajectoryOut(
                run=summary_by_id[child.id],
                frames=child_frames,
                artifacts=child_artifacts,
            )
        )

    interrupt_rows = (
        await db.scalars(
            select(RunInterrupt)
            .where(
                RunInterrupt.run_id.in_(all_run_ids),
                RunInterrupt.owner_id == actor_id,
            )
            .order_by(RunInterrupt.create_time.asc(), RunInterrupt.id.asc())
        )
    ).all()
    interrupts = [
        TrajectoryInterruptOut(
            id=row.id,
            run_id=row.run_id,
            kind=str(row.kind),
            state=str(row.state),
            created_at=row.create_time,
            resolved_at=row.resolved_at,
            payload=redact_observability_value(row.payload or {}),
            resolution=redact_observability_value(row.resolution) if row.resolution is not None else None,
        )
        for row in interrupt_rows
    ]

    user_msg = await db.scalar(
        select(AgentRunMessage).where(
            AgentRunMessage.run_id == run.id,
            AgentRunMessage.owner_id == actor_id,
            AgentRunMessage.role == MessageRole.USER.value,
            AgentRunMessage.is_deleted == 0,
        )
    )
    input_text = user_msg.content if user_msg is not None else None

    system_prompt_preview: str | None = None
    if run.agent_system_prompt:
        redacted_prompt = redact_observability_value(run.agent_system_prompt, max_str_len=2000)
        system_prompt_preview = str(redacted_prompt) if redacted_prompt is not None else None

    context_window: int | None = None
    if run.model_id is not None:
        model = await db.get(ModelCatalog, run.model_id)
        if model is not None:
            context_window = model.context_window

    timeline_start_ms, timeline_end_ms = _compute_timeline_bounds(
        run,
        spans,
        main_frames,
        subagent_trajectories,
    )

    can_fork_run = bool(
        run.parent_run_id is None
        and run.state == RunState.COMPLETED
        and run.checkpoint_id
        and run.session_id
    )

    return RunTrajectoryOut(
        run=summary_by_id[run.id],
        input_text=input_text,
        system_prompt_preview=system_prompt_preview,
        agent_config_version=run.agent_config_version,
        prompt_version=run.prompt_version,
        context_window=context_window,
        max_output_tokens=run.agent_max_output_tokens,
        workspace_mode=str(run.workspace_mode),
        timeline_start_ms=timeline_start_ms,
        timeline_end_ms=timeline_end_ms,
        spans=spans,
        frames=main_frames,
        subagents=subagent_trajectories,
        interrupts=interrupts,
        artifacts=main_artifacts,
        can_export=True,
        can_fork_run=can_fork_run,
    )


async def export_sanitized_trajectory_jsonl(
    db: AsyncSession,
    run_id: str,
    actor_id: int,
    *,
    include_subagents: bool = True,
) -> tuple[str, str]:
    """将单次运行轨迹脱敏并导出为 DSH 风格 NDJSON 文本与下载文件名（严格仅限所有者）。"""
    trajectory = await load_run_trajectory(
        db,
        run_id,
        actor_id,
        include_subagents=include_subagents,
    )
    exported_at = datetime.now(timezone.utc).isoformat().replace("+00:00", "Z")
    lines: list[str] = [
        format_sanitized_jsonl_line(
            {
                "record_type": "trajectory_header",
                "schema_version": 1,
                "exported_at": exported_at,
                "run": trajectory.run.model_dump(mode="json"),
                "input_text": trajectory.input_text,
                "system_prompt_preview": trajectory.system_prompt_preview,
                "timeline_start_ms": trajectory.timeline_start_ms,
                "timeline_end_ms": trajectory.timeline_end_ms,
                "subagent_count": len(trajectory.subagents),
            }
        )
    ]

    for span in trajectory.spans:
        lines.append(
            format_sanitized_jsonl_line(
                {
                    "record_type": "span",
                    **span.model_dump(mode="json"),
                }
            )
        )

    for interrupt in trajectory.interrupts:
        lines.append(
            format_sanitized_jsonl_line(
                {
                    "record_type": "interrupt",
                    **interrupt.model_dump(mode="json"),
                }
            )
        )

    for frame in trajectory.frames:
        lines.append(
            format_sanitized_jsonl_line(
                {
                    "record_type": "frame",
                    "run_id": trajectory.run.run_id,
                    **frame.model_dump(mode="json"),
                }
            )
        )

    for sub in trajectory.subagents:
        for frame in sub.frames:
            lines.append(
                format_sanitized_jsonl_line(
                    {
                        "record_type": "subagent_frame",
                        "run_id": sub.run.run_id,
                        **frame.model_dump(mode="json"),
                    }
                )
            )

    content = "\n".join(lines) + "\n"
    filename = f"yp-trajectory-{run_id[:8]}.jsonl"
    return content, filename


async def fork_run_step(
    db: AsyncSession,
    run_id: str,
    span_id: str,
    idempotency_key: str,
    actor_id: int,
    *,
    run_settings: RunRuntimeSettings | None = None,
) -> tuple[SessionOut, bool]:
    """从指定步骤 Span 关联的检查点分叉出新会话（严格仅限所有者）。"""
    run = await get_authorized_run(db, run_id, actor_id)
    span = await db.scalar(
        select(AgentRunSpan).where(
            AgentRunSpan.run_id == run.id,
            AgentRunSpan.owner_id == actor_id,
            or_(AgentRunSpan.id == span_id, AgentRunSpan.span_id == span_id),
        )
    )
    if span is None:
        raise CustomException(status_code=404, custom_code=10002, detail="步骤追踪记录不存在")
    if not span.forkable or not span.checkpoint_id:
        raise CustomException(
            status_code=409,
            custom_code=10005,
            detail="该步骤未关联可分叉检查点，请选择可分叉的模型或终态步骤",
        )
    return await fork_run_step_to_session(
        db,
        run.id,
        span.checkpoint_id,
        idempotency_key,
        actor_id,
        step_label=span.name,
        run_settings=run_settings,
    )


async def extract_evaluation_sample(
    db: AsyncSession,
    run_id: str,
    actor_id: int,
) -> TrajectoryEvalSampleOut:
    """从单次运行提取用户输入与助手回答，生成 Agent Studio 提示词评测样本（严格仅限所有者）。"""
    run = await get_authorized_run(db, run_id, actor_id)
    messages = (
        await db.scalars(
            select(AgentRunMessage).where(
                AgentRunMessage.run_id == run.id,
                AgentRunMessage.owner_id == actor_id,
                AgentRunMessage.is_deleted == 0,
            )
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
    return TrajectoryEvalSampleOut(
        agent_id=run.agent_id,
        source_run_id=run.id,
        question=question,
        reference_answer=reference_answer,
        expected_contains=_suggest_expected_contains(reference_answer),
    )
