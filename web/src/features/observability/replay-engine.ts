import type { Event } from "@ag-ui/core";
import { emptyProcess, processAnswer, reduceProcess, syncProcessWithRun, type ProcessState } from "@/lib/ag-ui";
import { serverTime } from "@/lib/chat-format";
import type {
  RunTrajectory,
  SpanItem,
  SubagentTrajectory,
  TraceSummary,
  TrajectoryArtifact,
  TrajectoryFrame,
  TrajectoryInterrupt,
} from "@/lib/observability-api";
import { interruptKindLabel, isRootSpanKind } from "./observability-format";

export type ReplayMarkerKind = "model" | "tool" | "subagent" | "interrupt" | "error";

export type ReplayScrubberMarker = {
  id: string;
  relMs: number;
  pct: number;
  kind: ReplayMarkerKind;
  label: string;
  spanId?: string;
};

export type ReplaySubagentProjection = {
  run: TraceSummary;
  process: ProcessState;
  answer: string;
  started: boolean;
  active: boolean;
  artifacts: TrajectoryArtifact[];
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
  activeInterrupts: TrajectoryInterrupt[];
  visibleArtifacts: TrajectoryArtifact[];
};

type CachedStream = {
  frames: TrajectoryFrame[];
  effectiveTsMs: number[];
  keyframes: Map<number, ProcessState>;
  keyframeInterval: number;
};

type IndexedInterrupt = {
  interrupt: TrajectoryInterrupt;
  createdAtMs: number;
  resolvedAtMs: number | null;
};

export type ReplayIndex = {
  trajectory: RunTrajectory;
  timelineStartMs: number;
  timelineEndMs: number;
  durationMs: number;
  markers: ReplayScrubberMarker[];
  stepTimestampsMs: number[];
  activityRelMs: number[];
  spansById: Map<string, SpanItem>;
  indexedInterrupts: IndexedInterrupt[];
  mainStream: CachedStream;
  subagentStreams: Map<string, { meta: SubagentTrajectory; stream: CachedStream }>;
};

const KEYFRAME_INTERVAL = 24;
const MAX_IDLE_GAP_VIRTUAL_MS = 650;
const COMPRESSED_IDLE_GAP_MS = 280;

function clamp(value: number, min: number, max: number): number {
  return Math.min(max, Math.max(min, value));
}

/** First index i in sorted arr such that arr[i] >= target. */
export function lowerBound(arr: readonly number[], target: number): number {
  let lo = 0;
  let hi = arr.length;
  while (lo < hi) {
    const mid = (lo + hi) >>> 1;
    if (arr[mid] < target) lo = mid + 1;
    else hi = mid;
  }
  return lo;
}

/** First index i in sorted arr such that arr[i] > target. */
export function upperBound(arr: readonly number[], target: number): number {
  let lo = 0;
  let hi = arr.length;
  while (lo < hi) {
    const mid = (lo + hi) >>> 1;
    if (arr[mid] <= target) lo = mid + 1;
    else hi = mid;
  }
  return lo;
}

function safeReduce(state: ProcessState, event: Event): ProcessState {
  try {
    return reduceProcess(state, { sequence: state.cursor + 1, event });
  } catch {
    return { ...state, cursor: state.cursor + 1 };
  }
}

function buildCachedStream(rawFrames: TrajectoryFrame[]): CachedStream {
  const frames = [...rawFrames].sort((a, b) => a.sequence - b.sequence || a.ts_ms - b.ts_ms);
  const effectiveTsMs = new Array<number>(frames.length);
  const keyframes = new Map<number, ProcessState>();
  let state = emptyProcess();
  keyframes.set(0, state);

  let lastTs = -Infinity;
  for (let i = 0; i < frames.length; i += 1) {
    const rawTs = Number.isFinite(frames[i].ts_ms) ? frames[i].ts_ms : (lastTs === -Infinity ? 0 : lastTs);
    const monoTs = rawTs < lastTs ? lastTs : rawTs;
    effectiveTsMs[i] = monoTs;
    lastTs = monoTs;

    state = safeReduce(state, frames[i].event);
    const count = i + 1;
    if (count % KEYFRAME_INTERVAL === 0 || count === frames.length) {
      keyframes.set(count, state);
    }
  }

  return {
    frames,
    effectiveTsMs,
    keyframes,
    keyframeInterval: KEYFRAME_INTERVAL,
  };
}

function projectStreamAt(stream: CachedStream, absTsMs: number): { process: ProcessState; count: number } {
  const count = upperBound(stream.effectiveTsMs, absTsMs);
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

function markerKindFromSpan(span: SpanItem): ReplayMarkerKind | null {
  if (span.status === "error" || span.failure_code) return "error";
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

export function buildReplayIndex(trajectory: RunTrajectory): ReplayIndex {
  const mainStream = buildCachedStream(trajectory.frames);
  const subagentStreams = new Map<string, { meta: SubagentTrajectory; stream: CachedStream }>();
  for (const sub of trajectory.subagents) {
    subagentStreams.set(sub.run.run_id, {
      meta: sub,
      stream: buildCachedStream(sub.frames),
    });
  }

  let startMs = trajectory.timeline_start_ms;
  let endMs = trajectory.timeline_end_ms;
  if (!Number.isFinite(startMs) || startMs < 0) {
    startMs = mainStream.effectiveTsMs[0] ?? trajectory.spans[0]?.started_at_ms ?? 0;
  }
  if (!Number.isFinite(endMs) || endMs < startMs) {
    const lastMain = mainStream.effectiveTsMs[mainStream.effectiveTsMs.length - 1] ?? startMs;
    endMs = Math.max(startMs, lastMain);
  }
  const durationMs = Math.max(0, endMs - startMs);

  const spansById = new Map<string, SpanItem>();
  const markers: ReplayScrubberMarker[] = [];
  const stepSet = new Set<number>([0, durationMs]);
  const activitySet = new Set<number>([0, durationMs]);

  for (const span of trajectory.spans) {
    spansById.set(span.span_id, span);
    const spanRelStart = clamp(span.started_at_ms - startMs, 0, durationMs);
    stepSet.add(spanRelStart);
    activitySet.add(spanRelStart);
    if (span.ended_at_ms != null && Number.isFinite(span.ended_at_ms)) {
      const spanRelEnd = clamp(span.ended_at_ms - startMs, 0, durationMs);
      stepSet.add(spanRelEnd);
      activitySet.add(spanRelEnd);
    }
    const kind = markerKindFromSpan(span);
    if (kind && (!isRootSpanKind(span.span_kind) || span.span_kind === "subagent")) {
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

  const indexedInterrupts: IndexedInterrupt[] = [];
  for (const interrupt of trajectory.interrupts) {
    const createdAtMs = serverTime(interrupt.created_at);
    const parsedResolved = interrupt.resolved_at ? serverTime(interrupt.resolved_at) : Number.NaN;
    const resolvedAtMs = Number.isFinite(parsedResolved) ? parsedResolved : null;
    indexedInterrupts.push({
      interrupt,
      createdAtMs: Number.isFinite(createdAtMs) ? createdAtMs : startMs,
      resolvedAtMs,
    });
    if (Number.isFinite(createdAtMs)) {
      const relMs = clamp(createdAtMs - startMs, 0, durationMs);
      stepSet.add(relMs);
      activitySet.add(relMs);
      markers.push({
        id: `interrupt:${interrupt.id}`,
        relMs,
        pct: durationMs > 0 ? (relMs / durationMs) * 100 : 0,
        kind: "interrupt",
        label: interruptKindLabel(interrupt.kind),
      });
    }
    if (resolvedAtMs !== null) {
      const resolvedRel = clamp(resolvedAtMs - startMs, 0, durationMs);
      stepSet.add(resolvedRel);
      activitySet.add(resolvedRel);
    }
  }

  const collectStreamPoints = (runId: string, stream: CachedStream) => {
    for (let i = 0; i < stream.frames.length; i += 1) {
      const frame = stream.frames[i];
      const relMs = clamp(stream.effectiveTsMs[i] - startMs, 0, durationMs);
      activitySet.add(relMs);
      if (isStepBoundaryEvent(frame.event)) {
        stepSet.add(relMs);
      }
      if (frame.event.type === "RUN_ERROR") {
        markers.push({
          id: `err:${runId}:${frame.sequence}`,
          relMs,
          pct: durationMs > 0 ? (relMs / durationMs) * 100 : 0,
          kind: "error",
          label: frame.event.message || "运行错误",
        });
      }
    }
  };

  collectStreamPoints(trajectory.run.run_id, mainStream);
  for (const sub of trajectory.subagents) {
    const subEntry = subagentStreams.get(sub.run.run_id);
    if (subEntry) {
      collectStreamPoints(sub.run.run_id, subEntry.stream);
    }
  }

  markers.sort((a, b) => a.relMs - b.relMs);
  const stepTimestampsMs = Array.from(stepSet).sort((a, b) => a - b);
  const activityRelMs = Array.from(activitySet).sort((a, b) => a - b);

  return {
    trajectory,
    timelineStartMs: startMs,
    timelineEndMs: endMs,
    durationMs,
    markers,
    stepTimestampsMs,
    activityRelMs,
    spansById,
    indexedInterrupts,
    mainStream,
    subagentStreams,
  };
}

export function projectReplayAt(index: ReplayIndex, relMs: number): ReplayProjection {
  const clampedRel = clamp(relMs, 0, index.durationMs);
  const absMs = index.timelineStartMs + clampedRel;
  const atTimelineEnd = clampedRel >= index.durationMs;

  const mainRes = projectStreamAt(index.mainStream, absMs);
  const mainProcess = atTimelineEnd
    ? syncProcessWithRun(
        mainRes.process,
        { state: index.trajectory.run.state, failure_code: index.trajectory.run.failure_code ?? null },
        false,
      )
    : mainRes.process;
  const mainAnswer = processAnswer(mainProcess);

  const subagents: ReplaySubagentProjection[] = index.trajectory.subagents.map((sub) => {
    const entry = index.subagentStreams.get(sub.run.run_id);
    if (!entry) {
      return {
        run: sub.run,
        process: emptyProcess(),
        answer: "",
        started: false,
        active: false,
        artifacts: atTimelineEnd ? sub.artifacts : [],
      };
    }
    const subRes = projectStreamAt(entry.stream, absMs);
    const started = subRes.count > 0;
    const subReachedEnd = atTimelineEnd || (entry.stream.frames.length > 0 && subRes.count >= entry.stream.frames.length);
    const subProcess = subReachedEnd
      ? syncProcessWithRun(
          subRes.process,
          { state: sub.run.state, failure_code: sub.run.failure_code ?? null },
          false,
        )
      : subRes.process;
    const finished =
      subProcess.status === "succeeded"
      || subProcess.status === "failed"
      || subProcess.status === "cancelled";
    return {
      run: sub.run,
      process: subProcess,
      answer: processAnswer(subProcess),
      started,
      active: started && !finished && !atTimelineEnd,
      artifacts: subReachedEnd ? sub.artifacts : [],
    };
  });

  const activeSpanIds: string[] = [];
  for (const span of index.trajectory.spans) {
    const startOk = span.started_at_ms <= absMs;
    const endOk = span.ended_at_ms == null ? true : span.ended_at_ms >= absMs;
    if (startOk && endOk) {
      activeSpanIds.push(span.span_id);
    }
  }

  const activeInterrupts: TrajectoryInterrupt[] = [];
  for (const entry of index.indexedInterrupts) {
    if (entry.createdAtMs > absMs) continue;
    if (entry.resolvedAtMs !== null && absMs < entry.resolvedAtMs) {
      activeInterrupts.push({
        ...entry.interrupt,
        state: "pending",
        resolved_at: null,
        resolution: null,
      });
    } else {
      activeInterrupts.push(entry.interrupt);
    }
  }

  const visibleArtifacts = atTimelineEnd || mainRes.count === index.mainStream.frames.length
    ? index.trajectory.artifacts
    : [];

  return {
    cursorMs: absMs,
    relMs: clampedRel,
    durationMs: index.durationMs,
    appliedMainFrames: mainRes.count,
    totalMainFrames: index.mainStream.frames.length,
    mainProcess,
    mainAnswer,
    subagents,
    activeSpanIds,
    activeInterrupts,
    visibleArtifacts,
  };
}

export function nextStep(index: ReplayIndex, currentRelMs: number): number {
  const idx = lowerBound(index.stepTimestampsMs, currentRelMs + 1);
  return idx < index.stepTimestampsMs.length ? index.stepTimestampsMs[idx] : index.durationMs;
}

export function prevStep(index: ReplayIndex, currentRelMs: number): number {
  const idx = upperBound(index.stepTimestampsMs, currentRelMs - 1) - 1;
  return idx >= 0 ? index.stepTimestampsMs[idx] : 0;
}

export function seekToSpan(index: ReplayIndex, spanId: string): number {
  const span = index.spansById.get(spanId);
  if (!span) return 0;
  const targetAbs = span.ended_at_ms != null && Number.isFinite(span.ended_at_ms)
    ? span.ended_at_ms
    : span.started_at_ms;
  return clamp(targetAbs - index.timelineStartMs, 0, index.durationMs);
}

export function skipIdleGap(
  index: ReplayIndex,
  currentRelMs: number,
  virtualDeltaMs: number,
): number {
  const targetRelMs = Math.min(index.durationMs, currentRelMs + virtualDeltaMs);
  const nextIdx = upperBound(index.activityRelMs, currentRelMs);
  if (nextIdx >= index.activityRelMs.length) return targetRelMs;
  const nextActRel = index.activityRelMs[nextIdx];
  const prevActRel = nextIdx > 0 ? index.activityRelMs[nextIdx - 1] : 0;
  const gapDuration = nextActRel - prevActRel;
  if (gapDuration > MAX_IDLE_GAP_VIRTUAL_MS && targetRelMs < nextActRel) {
    const boostedDelta = (virtualDeltaMs / COMPRESSED_IDLE_GAP_MS) * gapDuration;
    return Math.min(nextActRel, currentRelMs + Math.max(virtualDeltaMs, boostedDelta));
  }
  return targetRelMs;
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
