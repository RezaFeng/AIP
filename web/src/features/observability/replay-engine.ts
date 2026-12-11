import type { Event } from "@ag-ui/core";
import { emptyProcess, processAnswer, reduceProcess, type ProcessState } from "@/lib/ag-ui";
import { serverTime } from "@/lib/chat-format";
import type {
  RunTrajectoryOut,
  SpanOut,
  SubagentTrajectoryOut,
  TraceSummaryOut,
  TrajectoryArtifactOut,
  TrajectoryFrameOut,
  TrajectoryInterruptOut,
} from "@/lib/observability-api";

export type ReplayMarkerKind = "model" | "tool" | "subagent" | "interrupt" | "error";

export type ReplayTimelineEntry = {
  index: number;
  runId: string;
  isSubagent: boolean;
  subagentName?: string;
  sequence: number;
  tsMs: number;
  relMs: number;
  event: Event;
};

export type ReplayScrubberMarker = {
  id: string;
  relMs: number;
  pct: number;
  kind: ReplayMarkerKind;
  label: string;
  spanId?: string;
};

export type ReplaySubagentProjection = {
  run: TraceSummaryOut;
  process: ProcessState;
  answer: string;
  started: boolean;
  active: boolean;
  artifacts: TrajectoryArtifactOut[];
};

export type ReplayProjection = {
  cursorMs: number;
  relMs: number;
  durationMs: number;
  appliedMainFrames: number;
  totalMainFrames: number;
  mainProcess: ProcessState;
  mainAnswer: string;
  subagents: ReplaySubagentProjection[];
  activeSpanIds: string[];
  activeInterrupts: TrajectoryInterruptOut[];
  visibleArtifacts: TrajectoryArtifactOut[];
};

type CachedStream = {
  runId: string;
  frames: TrajectoryFrameOut[];
  keyframes: Map<number, ProcessState>;
  keyframeInterval: number;
};

export type ReplayIndex = {
  trajectory: RunTrajectoryOut;
  timelineStartMs: number;
  timelineEndMs: number;
  durationMs: number;
  entries: ReplayTimelineEntry[];
  markers: ReplayScrubberMarker[];
  stepTimestampsMs: number[];
  spansById: Map<string, SpanOut>;
  mainStream: CachedStream;
  subagentStreams: Map<string, { meta: SubagentTrajectoryOut; stream: CachedStream }>;
};

const KEYFRAME_INTERVAL = 24;
const MAX_IDLE_GAP_VIRTUAL_MS = 650;
const COMPRESSED_IDLE_GAP_MS = 280;
const MIN_TICK_DELAY_MS = 16;

function clamp(value: number, min: number, max: number): number {
  return Math.min(max, Math.max(min, value));
}

function safeReduce(state: ProcessState, event: Event): ProcessState {
  try {
    return reduceProcess(state, { sequence: state.cursor + 1, event });
  } catch {
    return { ...state, cursor: state.cursor + 1 };
  }
}

function buildCachedStream(runId: string, rawFrames: TrajectoryFrameOut[]): CachedStream {
  const frames = [...rawFrames].sort((a, b) => a.sequence - b.sequence || a.ts_ms - b.ts_ms);
  const keyframes = new Map<number, ProcessState>();
  let state = emptyProcess();
  keyframes.set(0, state);

  for (let i = 0; i < frames.length; i += 1) {
    state = safeReduce(state, frames[i].event);
    const count = i + 1;
    if (count % KEYFRAME_INTERVAL === 0 || count === frames.length) {
      keyframes.set(count, state);
    }
  }

  return {
    runId,
    frames,
    keyframes,
    keyframeInterval: KEYFRAME_INTERVAL,
  };
}

function countFramesUpTo(frames: TrajectoryFrameOut[], absTsMs: number): number {
  let lo = 0;
  let hi = frames.length;
  while (lo < hi) {
    const mid = (lo + hi) >>> 1;
    if (frames[mid].ts_ms <= absTsMs) lo = mid + 1;
    else hi = mid;
  }
  return lo;
}

function projectStreamAt(stream: CachedStream, absTsMs: number): { process: ProcessState; count: number } {
  const count = countFramesUpTo(stream.frames, absTsMs);
  if (count === 0) return { process: emptyProcess(), count: 0 };

  const exact = stream.keyframes.get(count);
  if (exact) return { process: exact, count };

  const baseCount = Math.floor(count / stream.keyframeInterval) * stream.keyframeInterval;
  let state = stream.keyframes.get(baseCount) ?? emptyProcess();
  for (let i = baseCount; i < count; i += 1) {
    state = safeReduce(state, stream.frames[i].event);
  }
  return { process: state, count };
}

function markerKindFromSpan(span: SpanOut): ReplayMarkerKind | null {
  if (span.status === "failed" || span.status === "error" || span.failure_code) return "error";
  if (span.span_kind === "model") return "model";
  if (span.span_kind === "tool") return "tool";
  if (span.span_kind === "subagent") return "subagent";
  if (span.span_kind === "interrupt" || span.span_kind === "guard") return "interrupt";
  return null;
}

function isStepBoundaryEvent(event: Event): boolean {
  return (
    event.type === "RUN_STARTED"
    || event.type === "RUN_FINISHED"
    || event.type === "RUN_ERROR"
    || event.type === "TOOL_CALL_START"
    || event.type === "TOOL_CALL_END"
    || event.type === "TEXT_MESSAGE_START"
    || event.type === "TEXT_MESSAGE_END"
    || event.type === "REASONING_MESSAGE_START"
    || event.type === "REASONING_MESSAGE_END"
    || (event.type === "ACTIVITY_SNAPSHOT" && event.activityType === "y-point.call")
  );
}

export function buildReplayIndex(trajectory: RunTrajectoryOut): ReplayIndex {
  const mainStream = buildCachedStream(trajectory.run.run_id, trajectory.frames);
  const subagentStreams = new Map<string, { meta: SubagentTrajectoryOut; stream: CachedStream }>();
  for (const sub of trajectory.subagents) {
    subagentStreams.set(sub.run.run_id, {
      meta: sub,
      stream: buildCachedStream(sub.run.run_id, sub.frames),
    });
  }

  let startMs = trajectory.timeline_start_ms;
  let endMs = trajectory.timeline_end_ms;
  if (!Number.isFinite(startMs) || startMs <= 0) {
    const candidates: number[] = [];
    if (mainStream.frames.length > 0) candidates.push(mainStream.frames[0].ts_ms);
    for (const span of trajectory.spans) {
      if (Number.isFinite(span.started_at_ms)) candidates.push(span.started_at_ms);
    }
    startMs = candidates.length > 0 ? Math.min(...candidates) : 0;
  }
  if (!Number.isFinite(endMs) || endMs < startMs) {
    const candidates: number[] = [startMs];
    if (mainStream.frames.length > 0) {
      candidates.push(mainStream.frames[mainStream.frames.length - 1].ts_ms);
    }
    for (const span of trajectory.spans) {
      if (span.ended_at_ms !== null && Number.isFinite(span.ended_at_ms)) {
        candidates.push(span.ended_at_ms);
      } else if (Number.isFinite(span.started_at_ms)) {
        candidates.push(span.started_at_ms);
      }
    }
    endMs = Math.max(...candidates);
  }
  const durationMs = Math.max(0, endMs - startMs);

  const rawEntries: Omit<ReplayTimelineEntry, "index">[] = [];
  for (const frame of mainStream.frames) {
    rawEntries.push({
      runId: trajectory.run.run_id,
      isSubagent: false,
      sequence: frame.sequence,
      tsMs: frame.ts_ms,
      relMs: clamp(frame.ts_ms - startMs, 0, durationMs),
      event: frame.event,
    });
  }
  for (const sub of trajectory.subagents) {
    const subName = sub.run.display_name || sub.run.agent_name || "子代理";
    const subStream = subagentStreams.get(sub.run.run_id)?.stream;
    for (const frame of subStream?.frames ?? []) {
      rawEntries.push({
        runId: sub.run.run_id,
        isSubagent: true,
        subagentName: subName,
        sequence: frame.sequence,
        tsMs: frame.ts_ms,
        relMs: clamp(frame.ts_ms - startMs, 0, durationMs),
        event: frame.event,
      });
    }
  }
  rawEntries.sort((a, b) => a.tsMs - b.tsMs || Number(a.isSubagent) - Number(b.isSubagent) || a.sequence - b.sequence);
  const entries: ReplayTimelineEntry[] = rawEntries.map((item, index) => ({ ...item, index }));

  const spansById = new Map<string, SpanOut>();
  const markers: ReplayScrubberMarker[] = [];
  const stepSet = new Set<number>([0, durationMs]);

  for (const span of trajectory.spans) {
    spansById.set(span.span_id, span);
    const spanRelStart = clamp(span.started_at_ms - startMs, 0, durationMs);
    stepSet.add(spanRelStart);
    if (span.ended_at_ms !== null && Number.isFinite(span.ended_at_ms)) {
      stepSet.add(clamp(span.ended_at_ms - startMs, 0, durationMs));
    }
    const kind = markerKindFromSpan(span);
    if (kind && span.span_kind !== "run") {
      markers.push({
        id: `span:${span.span_id}`,
        relMs: spanRelStart,
        pct: durationMs > 0 ? (spanRelStart / durationMs) * 100 : 0,
        kind,
        label: span.name,
        spanId: span.span_id,
      });
    }
  }

  for (const interrupt of trajectory.interrupts) {
    const createdMs = serverTime(interrupt.created_at);
    if (Number.isFinite(createdMs)) {
      const relMs = clamp(createdMs - startMs, 0, durationMs);
      stepSet.add(relMs);
      markers.push({
        id: `interrupt:${interrupt.id}`,
        relMs,
        pct: durationMs > 0 ? (relMs / durationMs) * 100 : 0,
        kind: "interrupt",
        label: interrupt.kind === "tool_approval" ? "工具审批中断" : "用户确认中断",
      });
    }
  }

  for (const entry of entries) {
    if (isStepBoundaryEvent(entry.event)) {
      stepSet.add(entry.relMs);
    }
    if (entry.event.type === "RUN_ERROR") {
      markers.push({
        id: `err:${entry.runId}:${entry.sequence}`,
        relMs: entry.relMs,
        pct: durationMs > 0 ? (entry.relMs / durationMs) * 100 : 0,
        kind: "error",
        label: entry.event.message || "运行错误",
      });
    }
  }

  markers.sort((a, b) => a.relMs - b.relMs);
  const stepTimestampsMs = Array.from(stepSet).sort((a, b) => a - b);

  return {
    trajectory,
    timelineStartMs: startMs,
    timelineEndMs: endMs,
    durationMs,
    entries,
    markers,
    stepTimestampsMs,
    spansById,
    mainStream,
    subagentStreams,
  };
}

export function projectReplayAt(index: ReplayIndex, relMs: number): ReplayProjection {
  const clampedRel = clamp(relMs, 0, index.durationMs);
  const absMs = index.timelineStartMs + clampedRel;

  const mainRes = projectStreamAt(index.mainStream, absMs);
  const mainAnswer = processAnswer(mainRes.process);

  const subagents: ReplaySubagentProjection[] = index.trajectory.subagents.map((sub) => {
    const entry = index.subagentStreams.get(sub.run.run_id);
    if (!entry) {
      return {
        run: sub.run,
        process: emptyProcess(),
        answer: "",
        started: false,
        active: false,
        artifacts: sub.artifacts,
      };
    }
    const subRes = projectStreamAt(entry.stream, absMs);
    const started = subRes.count > 0;
    const finished =
      subRes.process.status === "succeeded"
      || subRes.process.status === "failed"
      || subRes.process.status === "cancelled";
    return {
      run: sub.run,
      process: subRes.process,
      answer: processAnswer(subRes.process),
      started,
      active: started && !finished && clampedRel < index.durationMs,
      artifacts: sub.artifacts,
    };
  });

  const activeSpanIds: string[] = [];
  for (const span of index.trajectory.spans) {
    const startOk = span.started_at_ms <= absMs;
    const endOk = span.ended_at_ms === null ? true : span.ended_at_ms >= absMs;
    if (startOk && endOk) {
      activeSpanIds.push(span.span_id);
    }
  }

  const activeInterrupts = index.trajectory.interrupts.filter((item) => {
    const createdMs = serverTime(item.created_at);
    if (!Number.isFinite(createdMs)) return true;
    return createdMs <= absMs;
  });

  const visibleArtifacts = clampedRel >= index.durationMs || mainRes.count === index.mainStream.frames.length
    ? index.trajectory.artifacts
    : [];

  return {
    cursorMs: absMs,
    relMs: clampedRel,
    durationMs: index.durationMs,
    appliedMainFrames: mainRes.count,
    totalMainFrames: index.mainStream.frames.length,
    mainProcess: mainRes.process,
    mainAnswer,
    subagents,
    activeSpanIds,
    activeInterrupts,
    visibleArtifacts,
  };
}

export function nextStepCursor(index: ReplayIndex, currentRelMs: number): number {
  const threshold = currentRelMs + 1;
  for (const ts of index.stepTimestampsMs) {
    if (ts >= threshold) return ts;
  }
  return index.durationMs;
}

export function prevStepCursor(index: ReplayIndex, currentRelMs: number): number {
  const threshold = currentRelMs - 1;
  for (let i = index.stepTimestampsMs.length - 1; i >= 0; i -= 1) {
    if (index.stepTimestampsMs[i] <= threshold) return index.stepTimestampsMs[i];
  }
  return 0;
}

export function seekToSpan(index: ReplayIndex, spanId: string): number {
  const span = index.spansById.get(spanId);
  if (!span) return 0;
  const targetAbs = span.ended_at_ms !== null && Number.isFinite(span.ended_at_ms)
    ? span.ended_at_ms
    : span.started_at_ms;
  return clamp(targetAbs - index.timelineStartMs, 0, index.durationMs);
}

export function computePlaybackDelay(
  index: ReplayIndex,
  currentRelMs: number,
  nextRelMs: number,
  speed: number,
  skipIdleGaps: boolean,
): number {
  const safeSpeed = speed > 0 ? speed : 1;
  const virtualDelta = Math.max(0, nextRelMs - currentRelMs);
  if (virtualDelta === 0) return MIN_TICK_DELAY_MS;

  if (skipIdleGaps && virtualDelta > MAX_IDLE_GAP_VIRTUAL_MS) {
    // Check if there are any frames inside the gap; if none, compress idle wait
    const absStart = index.timelineStartMs + currentRelMs;
    const absEnd = index.timelineStartMs + nextRelMs;
    const hasFramesInside = index.entries.some((item) => item.tsMs > absStart && item.tsMs < absEnd);
    if (!hasFramesInside) {
      return Math.max(MIN_TICK_DELAY_MS, Math.round(COMPRESSED_IDLE_GAP_MS / safeSpeed));
    }
  }
  return Math.max(MIN_TICK_DELAY_MS, Math.round(virtualDelta / safeSpeed));
}

export function formatReplayClock(ms: number): string {
  const safe = Math.max(0, Number.isFinite(ms) ? ms : 0);
  const totalSeconds = safe / 1000;
  const minutes = Math.floor(totalSeconds / 60);
  const seconds = totalSeconds % 60;
  const secInt = Math.floor(seconds);
  const tenths = Math.floor((seconds - secInt) * 10);
  return `${String(minutes).padStart(2, "0")}:${String(secInt).padStart(2, "0")}.${tenths}`;
}
