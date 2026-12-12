# -*- coding: utf-8 -*-
"""可观测性端到端轨迹回放、脱敏 JSONL 导出、步骤级检查点分叉与评测样本提取服务。"""

from collections.abc import Iterator, Sequence
from datetime import datetime, timezone

from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.custom_exception import CustomException
from app.core.enums.artifact import ArtifactVisibility
from app.core.enums.common import MessageRole
from app.core.enums.observability import SpanStatus
from app.core.enums.run import RunState
from app.core.redaction import redact_value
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
from app.services.artifacts.store import list_runs_trajectory_artifacts
from app.services.observability.metrics import build_trace_summaries
from app.services.observability.spec import REDACTED_PLACEHOLDER, format_sanitized_jsonl_line, redact_observability_value
from app.services.runs.lifecycle import TERMINAL_STATES, list_child_runs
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
    last_ts = max(0, fallback_ts_ms)
    for item in raw_frames:
        event = item.get("event") if isinstance(item, dict) else {}
        if not isinstance(event, dict):
            event = {}
        raw_ts = event.get("timestamp")
        ts_ms = int(raw_ts) if isinstance(raw_ts, (int, float)) and raw_ts > 0 else last_ts
        if ts_ms < last_ts:
            ts_ms = last_ts
        else:
            last_ts = ts_ms
        result.append(
            TrajectoryFrameOut(
                sequence=int(item.get("sequence", len(result) + 1)),
                ts_ms=ts_ms,
                event=event,
            )
        )
    return result


def _span_to_out(span: AgentRunSpan) -> SpanOut:
    # attributes 已在 recorder.py 写入落库前完成脱敏，此处直接信任库内数据不再二次深拷贝脱敏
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
        status=SpanStatus(span.status),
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
        attributes=span.attributes if isinstance(span.attributes, dict) else None,
    )


def _compute_timeline_bounds(
    run: AgentRun,
    spans: Sequence[SpanOut],
    frames: Sequence[TrajectoryFrameOut],
    subagents: Sequence[SubagentTrajectoryOut],
    interrupts: Sequence[TrajectoryInterruptOut],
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
    for intr in interrupts:
        created_ms = _datetime_to_ms(intr.created_at)
        if created_ms > 0:
            timestamps.append(created_ms)
        if intr.resolved_at is not None:
            resolved_ms = _datetime_to_ms(intr.resolved_at)
            if resolved_ms > 0:
                timestamps.append(resolved_ms)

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


async def _load_trajectory_core(
    db: AsyncSession,
    run_id: str,
    actor_id: int,
    *,
    include_subagents: bool = True,
    include_artifacts: bool = True,
    truncate_system_prompt: bool = True,
) -> tuple[
    AgentRun,
    list[AgentRun],
    dict[str, object],
    list[SpanOut],
    list[TrajectoryFrameOut],
    list[SubagentTrajectoryOut],
    list[TrajectoryInterruptOut],
    list[TrajectoryArtifactOut],
    str | None,
    str | None,
    int | None,
    tuple[int, int],
]:
    run = await get_authorized_run(db, run_id, actor_id)

    children: list[AgentRun] = []
    if include_subagents:
        raw_children = await list_child_runs(db, run.id, actor_id)
        for child in raw_children:
            if await can_read_run(db, child, actor_id):
                children.append(child)

    all_runs = [run, *children]
    all_run_ids = [r.id for r in all_runs]

    # 1. 一次加载全部 Span、Interrupt、ModelCatalog（零重复查询）
    span_rows = list(
        (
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
    )
    spans = [_span_to_out(row) for row in span_rows]

    interrupt_rows = list(
        (
            await db.scalars(
                select(RunInterrupt)
                .where(
                    RunInterrupt.run_id.in_(all_run_ids),
                    RunInterrupt.owner_id == actor_id,
                )
                .order_by(RunInterrupt.create_time.asc(), RunInterrupt.id.asc())
            )
        ).all()
    )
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
    interrupt_run_ids = {row.run_id for row in interrupt_rows}

    model_ids = sorted({r.model_id for r in all_runs if r.model_id is not None})
    model_names: dict[int, str] = {}
    context_window: int | None = None
    if model_ids:
        model_rows = (
            await db.execute(
                select(ModelCatalog.id, ModelCatalog.display_name, ModelCatalog.context_window).where(
                    ModelCatalog.id.in_(model_ids)
                )
            )
        ).all()
        for mrow in model_rows:
            model_names[int(mrow.id)] = str(mrow.display_name)
            if run.model_id is not None and int(mrow.id) == int(run.model_id):
                context_window = mrow.context_window

    subagent_counts = {run.id: len(children)} if include_subagents else None
    summaries = await build_trace_summaries(
        db,
        all_runs,
        actor_id=actor_id,
        preloaded_spans=span_rows,
        preloaded_interrupt_run_ids=interrupt_run_ids,
        preloaded_subagent_counts=subagent_counts,
        preloaded_model_names=model_names,
    )
    summary_by_id = {item.run_id: item for item in summaries}

    # 2. 一次批量加载全部运行产物（含 visibility / tool_result / producer_name）
    artifacts_by_run: dict[str, list[TrajectoryArtifactOut]] = {}
    if include_artifacts:
        producer_names: dict[str, str | None] = {}
        for child in children:
            child_summary = summary_by_id.get(child.id)
            producer_names[child.id] = (
                child.display_name
                or (child_summary.agent_name if child_summary is not None else None)
            )
        raw_artifacts = await list_runs_trajectory_artifacts(
            db,
            all_run_ids,
            actor_id,
            producer_names=producer_names,
        )
        for rid, items in raw_artifacts.items():
            artifacts_by_run[rid] = [
                TrajectoryArtifactOut(
                    artifact_id=item["artifact_id"],
                    filename=item["filename"],
                    media_type=item["media_type"],
                    byte_size=item["byte_size"],
                    run_id=item["run_id"],
                    visibility=ArtifactVisibility(item["visibility"]),
                    tool_result=item["tool_result"],
                    producer_name=item["producer_name"],
                )
                for item in items
            ]

    main_frames = await _load_run_frames(db, run, fallback_ts_ms=_datetime_to_ms(run.create_time))
    main_artifacts = artifacts_by_run.get(run.id, [])

    subagent_trajectories: list[SubagentTrajectoryOut] = []
    for child in children:
        child_frames = await _load_run_frames(db, child, fallback_ts_ms=_datetime_to_ms(child.create_time))
        subagent_trajectories.append(
            SubagentTrajectoryOut(
                run=summary_by_id[child.id],
                frames=child_frames,
                artifacts=artifacts_by_run.get(child.id, []),
            )
        )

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
        if truncate_system_prompt:
            redacted_prompt = redact_observability_value(run.agent_system_prompt, max_str_len=2000)
        else:
            redacted_prompt = redact_value(
                run.agent_system_prompt,
                placeholder=REDACTED_PLACEHOLDER,
                max_str_len=None,
                max_list_items=None,
            )
        system_prompt_preview = str(redacted_prompt) if redacted_prompt is not None else None

    bounds = _compute_timeline_bounds(run, spans, main_frames, subagent_trajectories, interrupts)
    return (
        run,
        children,
        summary_by_id,
        spans,
        main_frames,
        subagent_trajectories,
        interrupts,
        main_artifacts,
        input_text,
        system_prompt_preview,
        context_window,
        bounds,
    )


async def load_run_trajectory(
    db: AsyncSession,
    run_id: str,
    actor_id: int,
    *,
    include_subagents: bool = True,
) -> RunTrajectoryOut:
    """加载单次运行的完整端到端轨迹（严格仅限所有者，严禁管理员越权）。"""
    (
        run,
        _children,
        summary_by_id,
        spans,
        main_frames,
        subagent_trajectories,
        interrupts,
        main_artifacts,
        input_text,
        system_prompt_preview,
        context_window,
        (timeline_start_ms, timeline_end_ms),
    ) = await _load_trajectory_core(
        db,
        run_id,
        actor_id,
        include_subagents=include_subagents,
        include_artifacts=True,
        truncate_system_prompt=True,
    )

    has_forkable_step = any(sp.run_id == run.id and sp.forkable and bool(sp.checkpoint_id) for sp in spans)
    can_fork_run = bool(
        run.parent_run_id is None
        and run.session_id
        and run.state in TERMINAL_STATES
        and ((run.state == RunState.COMPLETED and bool(run.checkpoint_id)) or has_forkable_step)
    )

    return RunTrajectoryOut(
        run=summary_by_id[run.id],  # type: ignore[arg-type]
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
        can_fork_run=can_fork_run,
    )


async def export_sanitized_trajectory_jsonl(
    db: AsyncSession,
    run_id: str,
    actor_id: int,
    *,
    include_subagents: bool = True,
) -> tuple[Iterator[bytes], str]:
    """将单次运行轨迹无截断脱敏并流式导出为 DSH 风格 NDJSON 字节流与下载文件名（严格仅限所有者）。"""
    (
        run,
        _children,
        summary_by_id,
        spans,
        main_frames,
        subagent_trajectories,
        interrupts,
        _main_artifacts,
        input_text,
        system_prompt_full,
        _context_window,
        (timeline_start_ms, timeline_end_ms),
    ) = await _load_trajectory_core(
        db,
        run_id,
        actor_id,
        include_subagents=include_subagents,
        include_artifacts=False,
        truncate_system_prompt=False,
    )
    run_summary = summary_by_id[run.id]
    exported_at = datetime.now(timezone.utc).isoformat().replace("+00:00", "Z")

    def _iter_lines() -> Iterator[bytes]:
        header = format_sanitized_jsonl_line(
            {
                "record_type": "trajectory_header",
                "schema_version": 1,
                "exported_at": exported_at,
                "run": run_summary.model_dump(mode="json"),  # type: ignore[union-attr]
                "input_text": input_text,
                "system_prompt_preview": system_prompt_full,
                "timeline_start_ms": timeline_start_ms,
                "timeline_end_ms": timeline_end_ms,
                "subagent_count": len(subagent_trajectories),
            }
        )
        yield (header + "\n").encode("utf-8")

        for span in spans:
            line = format_sanitized_jsonl_line(
                {
                    "record_type": "span",
                    **span.model_dump(mode="json"),
                }
            )
            yield (line + "\n").encode("utf-8")

        for interrupt in interrupts:
            line = format_sanitized_jsonl_line(
                {
                    "record_type": "interrupt",
                    **interrupt.model_dump(mode="json"),
                }
            )
            yield (line + "\n").encode("utf-8")

        for frame in main_frames:
            line = format_sanitized_jsonl_line(
                {
                    "record_type": "frame",
                    "run_id": run.id,
                    **frame.model_dump(mode="json"),
                }
            )
            yield (line + "\n").encode("utf-8")

        for sub in subagent_trajectories:
            for frame in sub.frames:
                line = format_sanitized_jsonl_line(
                    {
                        "record_type": "subagent_frame",
                        "run_id": sub.run.run_id,
                        **frame.model_dump(mode="json"),
                    }
                )
                yield (line + "\n").encode("utf-8")

    filename = f"yp-trajectory-{run_id[:8]}.jsonl"
    return _iter_lines(), filename


async def fork_run_step(
    db: AsyncSession,
    run_id: str,
    span_id: str,
    idempotency_key: str,
    actor_id: int,
    *,
    run_settings: RunRuntimeSettings | None = None,
) -> tuple[SessionOut, bool]:
    """从指定步骤 Span 主键关联的检查点分叉出新会话（严格仅限所有者）。"""
    run = await get_authorized_run(db, run_id, actor_id)
    span = await db.scalar(
        select(AgentRunSpan).where(
            AgentRunSpan.id == span_id,
            AgentRunSpan.run_id == run.id,
            AgentRunSpan.owner_id == actor_id,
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
    """从单次运行提取脱敏后的用户输入与助手回答，生成 Agent Studio 提示词评测样本（严格仅限所有者）。"""
    run = await get_authorized_run(db, run_id, actor_id)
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

    raw_question = (user_content or "").strip()
    if not raw_question:
        raise CustomException(status_code=409, custom_code=10005, detail="该运行缺少用户输入内容，无法提取评测样本")

    question = str(
        redact_value(raw_question, placeholder=REDACTED_PLACEHOLDER, max_str_len=None, max_list_items=None)
    )
    raw_ref = assistant_content.strip() if assistant_content and assistant_content.strip() else None
    reference_answer = (
        str(redact_value(raw_ref, placeholder=REDACTED_PLACEHOLDER, max_str_len=None, max_list_items=None))
        if raw_ref is not None
        else None
    )
    return TrajectoryEvalSampleOut(
        agent_id=run.agent_id,
        source_run_id=run.id,
        question=question,
        reference_answer=reference_answer,
        expected_contains=_suggest_expected_contains(reference_answer),
    )
