import type { AgUiFrame, CallActivity } from "@/lib/ag-ui";
import type { RunCall } from "@/lib/api";
import { serverTime } from "@/lib/chat-format";
import { RUN_STATE_LABELS } from "@/lib/run-labels";

export const runLabels: Record<string, string> = RUN_STATE_LABELS;

export const callLabels: Record<string, string> = {
  mcp: "MCP",
  tool: "Tool",
  skill: "Skill",
  plan: "任务规划",
};

export const callStates: Record<string, string> = {
  running: "执行中",
  succeeded: "成功",
  failed: "失败",
  interrupted: "结果未确认",
};

export const runHref = (id: string) => "/runs/" + encodeURIComponent(id);
export const sessionHref = (id: string) => "/chat/" + encodeURIComponent(id);

export function sessionHistoryHref(id: string, archived: boolean) {
  const params = new URLSearchParams({ session: id });
  if (archived) params.set("archive", "1");
  return "/history?" + params;
}

export function historyReturnHref(state: unknown) {
  if (
    typeof state === "object"
    && state !== null
    && "historySearch" in state
    && typeof state.historySearch === "string"
    && state.historySearch.startsWith("?")
  ) {
    return "/history" + state.historySearch;
  }
  return "/history";
}

export function positiveInteger(value: string | null) {
  const n = Number(value);
  return Number.isSafeInteger(n) && n > 0 ? n : undefined;
}

const date = new Intl.DateTimeFormat("zh-CN", { dateStyle: "medium", timeStyle: "medium" });
export function traceTime(value?: number | string | null) {
  const timestamp = typeof value === "string" ? serverTime(value) : value;
  return typeof timestamp === "number" && Number.isFinite(timestamp) ? date.format(timestamp) : "未记录";
}

export type TraceNode = {
  id: string;
  type: "run" | "model" | "io" | "state" | "attempt" | "call" | "approval";
  label: string;
  time?: number;
  sequence?: number;
  detail?: string;
  call?: RunCall;
  redacted?: boolean;
};

export type TraceEvents = {
  nodes: Map<string, TraceNode>;
  redacted: Set<string>;
  startedAt?: number;
  attempt?: string;
};

export function recordTraceFrame(trace: TraceEvents, { event, sequence }: AgUiFrame) {
  const time = event.timestamp ?? undefined;
  if (event.type === "RUN_STARTED") {
    trace.attempt = "attempt-" + sequence;
    trace.nodes.set(trace.attempt, { id: trace.attempt, type: "attempt", label: "协议执行尝试", time, sequence, detail: event.runId });
  } else if (event.type === "RUN_FINISHED" || event.type === "RUN_ERROR") {
    const interrupt = event.type === "RUN_FINISHED" && event.outcome?.type === "interrupt";
    const id = "event-" + sequence;
    const label = interrupt
      ? "等待确认"
      : event.type === "RUN_ERROR"
        ? "执行未完成"
        : event.outcome?.type === "cancelled"
          ? "协议尝试取消"
          : "协议尝试结束";
    trace.nodes.set(id, {
      id,
      type: interrupt ? "approval" : "attempt",
      label,
      time,
      sequence,
      detail: event.type === "RUN_ERROR" ? event.code : trace.attempt ? trace.nodes.get(trace.attempt)?.detail : undefined,
    });
  } else if (event.type === "ACTIVITY_SNAPSHOT" && event.activityType === "y-point.run") {
    const state = event.content.state;
    if (typeof state !== "string" || !runLabels[state]) return false;
    if (state === "running" && trace.startedAt === undefined) trace.startedAt = time;
    if (state === "interrupted") return false;
    const id = "event-" + sequence;
    trace.nodes.set(id, { id, type: "state", label: runLabels[state], time, sequence });
  } else if (event.type === "ACTIVITY_SNAPSHOT" && event.activityType === "y-point.call") {
    const call = event.content as unknown as CallActivity;
    if (
      call.version !== 1
      || typeof call.toolCallId !== "string"
      || typeof call.name !== "string"
      || !callLabels[call.kind]
      || !callStates[call.status]
    ) {
      return false;
    }
    const id = "call-" + call.toolCallId;
    const started = parseTimestamp(call.startedAt);
    const finished = parseTimestamp(call.finishedAt);
    const previous = trace.nodes.get(id);
    trace.nodes.set(id, {
      id,
      type: "call",
      label: call.name,
      time: started?.getTime(),
      sequence: previous?.sequence ?? sequence,
      call: {
        call_id: call.toolCallId,
        kind: call.kind,
        name: call.name,
        status: call.status,
        sequence,
        started_at: started?.toISOString(),
        finished_at: finished?.toISOString(),
        elapsed_ms: finished && started ? Math.max(0, finished.getTime() - started.getTime()) : null,
        failure_code: call.failureCode,
        failure_reason: call.failureReason,
      },
    });
  } else if (event.type === "TOOL_CALL_ARGS" && event.delta === '{"displayOnly":true,"arguments":"redacted"}') {
    trace.redacted.add(event.toolCallId);
  } else {
    return false;
  }
  return true;
}

function parseTimestamp(value: unknown) {
  if (typeof value !== "number") return null;
  const result = new Date(value);
  return Number.isFinite(result.getTime()) ? result : null;
}

export function mergeTraceNodes(events: TraceEvents, calls: RunCall[]) {
  const nodes = new Map(events.nodes);
  for (const call of calls) {
    const id = "call-" + call.call_id;
    const previous = nodes.get(id);
    const projected = previous?.call;
    const authoritative = projected && call.status === "running" && projected.status !== "running"
      ? { ...projected, name: call.name, kind: call.kind }
      : call;
    const time = authoritative.started_at ? serverTime(authoritative.started_at) : previous?.time;
    nodes.set(id, { id, type: "call", label: authoritative.name, time, sequence: previous?.sequence ?? call.sequence, call: authoritative });
  }
  return Array.from(nodes.values(), (node) => (node.call ? { ...node, redacted: events.redacted.has(node.call.call_id) } : node))
    .sort((a, b) => (a.time ?? Infinity) - (b.time ?? Infinity) || (a.sequence ?? 0) - (b.sequence ?? 0));
}
