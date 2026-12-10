import type { Event } from "@ag-ui/core";
import { EventSchema } from "@ag-ui/core/schemas";
import { createParser } from "eventsource-parser";
import {
  ApiError,
  getRun,
  openRunEventStream,
  type AgUiStream,
  type SessionRun,
  type TaskItemStatus,
  type TaskListItem,
  type TaskListSnapshot,
} from "./api";

export type { TaskItemStatus, TaskListItem, TaskListSnapshot };

const TASK_STATUSES = new Set<string>(["pending", "in_progress", "completed", "failed", "skipped"]);

export type CallActivity = {
  version: number;
  toolCallId: string;
  name: string;
  kind: "skill" | "mcp" | "tool";
  status: "running" | "succeeded" | "failed" | "interrupted";
  startedAt: number;
  finishedAt?: number;
  failureCode?: string;
  failureReason?: string;
  summary?: string;
};

type RawCallPayload = CallActivity & { taskId?: string };

export type ProcessEntry =
  | { id: string; kind: "reasoning"; active: boolean; taskId?: string }
  | { id: string; kind: "text"; text: string; active: boolean; taskId?: string }
  | { id: string; kind: "call"; call: CallActivity; taskId?: string };

export type ProcessState = {
  cursor: number;
  entries: ProcessEntry[];
  pendingTurnEntryIds: string[];
  protocolRunId: string | null;
  status: "queued" | "running" | "interrupted" | "succeeded" | "cancelled" | "failed";
  answerId: string | null;
  previewId: string | null;
  errorCode?: string;
  taskList?: TaskListSnapshot;
  interruptReason?: string;
};

export type AgUiFrame = { sequence: number; event: Event };

export const emptyProcess = (): ProcessState => ({
  cursor: 0,
  entries: [],
  pendingTurnEntryIds: [],
  protocolRunId: null,
  status: "queued",
  answerId: null,
  previewId: null,
});

export function normalizeTaskListSnapshot(value: unknown): TaskListSnapshot | undefined {
  if (!value || typeof value !== "object") return undefined;
  const candidate = value as Partial<TaskListSnapshot>;
  if (
    candidate.version === 1
    && typeof candidate.revision === "number"
    && Number.isInteger(candidate.revision)
    && Array.isArray(candidate.items)
    && candidate.items.length > 0
    && candidate.items.every(
      (item): item is TaskListItem =>
        Boolean(item)
        && typeof item.id === "string"
        && typeof item.title === "string"
        && typeof item.status === "string"
        && TASK_STATUSES.has(item.status),
    )
  ) {
    return { version: 1, revision: candidate.revision, items: candidate.items };
  }
  return undefined;
}

export function pickLatestTaskList(
  current?: TaskListSnapshot,
  incoming?: TaskListSnapshot,
): TaskListSnapshot | undefined {
  if (!current) return incoming;
  if (!incoming) return current;
  return incoming.revision >= current.revision ? incoming : current;
}

export function processStatusFromRunState(
  runState?: string | null,
  active = false,
): ProcessState["status"] {
  if (active) {
    if (runState === "queued") return "queued";
    if (runState === "interrupted") return "interrupted";
    return "running";
  }
  if (runState === "completed") return "succeeded";
  if (runState === "cancelled") return "cancelled";
  if (runState === "interrupted") return "interrupted";
  if (runState === "failed" || runState === "timed_out") return "failed";
  return "succeeded";
}

export function syncProcessWithRun(
  state: ProcessState,
  run?: Pick<SessionRun, "state" | "failure_code" | "task_list"> | null,
  active = false,
): ProcessState {
  if (!run) return state;
  const incomingTasks = normalizeTaskListSnapshot(run.task_list);
  const nextTaskList = pickLatestTaskList(state.taskList, incomingTasks);
  const nextErrorCode = run.failure_code || state.errorCode;
  const nextStatus = !active && run.state ? processStatusFromRunState(run.state, false) : state.status;
  if (nextTaskList === state.taskList && nextErrorCode === state.errorCode && nextStatus === state.status) {
    return state;
  }
  return {
    ...state,
    taskList: nextTaskList,
    errorCode: nextErrorCode,
    status: nextStatus,
  };
}

function activeTaskId(taskList?: TaskListSnapshot): string | undefined {
  return taskList?.items.find((item) => item.status === "in_progress")?.id;
}

function deactivateEntries(entries: ProcessEntry[]): ProcessEntry[] {
  let changed = false;
  for (const entry of entries) {
    if (entry.kind !== "call" && entry.active) {
      changed = true;
      break;
    }
  }
  if (!changed) return entries;
  return entries.map((entry) => (entry.kind !== "call" && entry.active ? { ...entry, active: false } : entry));
}

export function isDelegationInterruptEvent(event: Event): boolean {
  if (event.type !== "RUN_FINISHED") return false;
  const outcome = event.outcome as { type?: string; interrupts?: Array<{ reason?: string }> } | undefined;
  if (!outcome || outcome.type !== "interrupt" || !Array.isArray(outcome.interrupts) || outcome.interrupts.length === 0) {
    return false;
  }
  return outcome.interrupts.every((item) => item?.reason === "delegation");
}

export function reduceProcess(state: ProcessState, frame: AgUiFrame): ProcessState {
  if (frame.sequence <= state.cursor) return state;
  if (frame.sequence !== state.cursor + 1) throw new Error("过程事件不连续，正在从快照恢复");
  const event = frame.event;
  if (
    (state.status === "succeeded" || state.status === "cancelled" || state.status === "failed" || state.status === "interrupted")
    && event.type !== "RUN_STARTED"
    && event.type !== "RUN_ERROR"
  ) {
    return { ...state, cursor: frame.sequence };
  }
  let entries = state.entries;
  const next: ProcessState = { ...state, cursor: frame.sequence };
  if (event.type === "RUN_STARTED") {
    next.protocolRunId = event.runId;
    next.status = "running";
    next.interruptReason = undefined;
    next.pendingTurnEntryIds = [];
  } else if (event.type === "RUN_ERROR") {
    next.status = "failed";
    next.errorCode = event.code;
    next.pendingTurnEntryIds = [];
  } else if (event.type === "RUN_FINISHED") {
    next.status = state.status === "failed"
      ? "failed"
      : event.outcome?.type === "interrupt"
        ? "interrupted"
        : event.outcome?.type === "cancelled"
          ? "cancelled"
          : "succeeded";
    next.pendingTurnEntryIds = [];
    if (event.outcome?.type === "interrupt") {
      const outcome = event.outcome as { interrupts?: Array<{ reason?: string }> };
      next.interruptReason = outcome.interrupts?.[0]?.reason;
    } else {
      next.interruptReason = undefined;
    }
  } else if (event.type === "TEXT_MESSAGE_START" || event.type === "REASONING_MESSAGE_START") {
    const taskId = activeTaskId(next.taskList);
    if (!entries.some((entry) => entry.id === event.messageId)) {
      entries = [
        ...entries,
        event.type === "TEXT_MESSAGE_START"
          ? { id: event.messageId, kind: "text", text: "", active: true, ...(taskId ? { taskId } : {}) }
          : { id: event.messageId, kind: "reasoning", active: true, ...(taskId ? { taskId } : {}) },
      ];
      next.pendingTurnEntryIds = [...next.pendingTurnEntryIds, event.messageId];
    }
    if (event.type === "TEXT_MESSAGE_START") next.previewId = event.messageId;
  } else if (event.type === "TEXT_MESSAGE_CONTENT") {
    const idx = entries.findIndex((entry) => entry.id === event.messageId && entry.kind === "text");
    if (idx >= 0) {
      const target = entries[idx];
      if (target.kind === "text") {
        entries = entries.slice();
        entries[idx] = { ...target, text: target.text + event.delta };
      }
    }
  } else if (event.type === "TEXT_MESSAGE_END" || event.type === "REASONING_MESSAGE_END") {
    const idx = entries.findIndex((entry) => entry.id === event.messageId && entry.kind !== "call" && entry.active);
    if (idx >= 0) {
      const target = entries[idx];
      if (target.kind !== "call") {
        entries = entries.slice();
        entries[idx] = { ...target, active: false };
      }
    }
  } else if (event.type === "TOOL_CALL_START") {
    next.previewId = null;
  } else if (event.type === "ACTIVITY_SNAPSHOT" && event.activityType === "y-point.call") {
    const payload = event.content as unknown as RawCallPayload;
    if (
      payload.version !== 1
      || typeof payload.toolCallId !== "string"
      || typeof payload.name !== "string"
      || !["running", "succeeded", "failed", "interrupted"].includes(payload.status)
      || typeof payload.startedAt !== "number"
      || !Number.isFinite(payload.startedAt)
      || !["skill", "mcp", "tool"].includes(payload.kind)
    ) {
      return next;
    }
    const { taskId: rawTaskId, ...call } = payload;
    const existing = entries.findIndex((entry) => entry.id === event.messageId);
    const existingEntry = existing >= 0 ? entries[existing] : undefined;
    const resolvedTaskId = typeof rawTaskId === "string" && rawTaskId.trim()
      ? rawTaskId
      : existingEntry?.taskId;
    const entry: ProcessEntry = {
      id: event.messageId,
      kind: "call",
      call,
      ...(resolvedTaskId ? { taskId: resolvedTaskId } : {}),
    };
    entries = entries.slice();
    if (existing < 0) entries.push(entry);
    else entries[existing] = entry;
    next.pendingTurnEntryIds = [];
  } else if (event.type === "ACTIVITY_SNAPSHOT" && event.activityType === "y-point.tasks") {
    const incoming = normalizeTaskListSnapshot(event.content);
    if (incoming) {
      next.taskList = pickLatestTaskList(next.taskList, incoming);
      const nextActive = activeTaskId(next.taskList);
      if (nextActive && next.pendingTurnEntryIds.length > 0) {
        const pendingSet = new Set(next.pendingTurnEntryIds);
        entries = entries.map((entry) => (pendingSet.has(entry.id) ? { ...entry, taskId: nextActive } : entry));
      }
      next.pendingTurnEntryIds = [];
    }
  } else if (event.type === "CUSTOM" && event.name === "y-point.answer") {
    const value = event.value as { messageId?: string };
    next.answerId = value.messageId || null;
    next.previewId = next.answerId;
  }
  if (next.status === "succeeded" || next.status === "cancelled" || next.status === "failed" || next.status === "interrupted") {
    entries = deactivateEntries(entries);
  }
  next.entries = entries;
  return next;
}

export function processAnswer(state: ProcessState): string {
  const entry = state.entries.find((item) => item.id === (state.answerId || state.previewId));
  return entry && entry.kind === "text" ? entry.text : "";
}

type SubagentFramePayload = {
  runId: string;
  sequence: number;
  event: unknown;
};

type SubagentResourcePayload = {
  runId: string;
  artifactId?: string;
};

export function observeProcess(
  runId: string,
  callbacks: {
    onFrame: (frame: AgUiFrame, replay: boolean) => void;
    onRun: (run: SessionRun) => void;
    onConnection?: (fallback: boolean) => void;
    onResource?: () => void;
    onDenied?: () => void;
    onSubagentState?: (run: SessionRun) => void;
    onSubagentFrame?: (childRunId: string, frame: AgUiFrame) => void;
    onSubagentResource?: (childRunId: string, artifactId?: string) => void;
    shouldSubscribe?: (snapshot: { run: SessionRun; resources_complete?: boolean }) => boolean;
  },
  live = true,
  resourcesOnly = false,
  initial?: AgUiStream,
): () => void {
  let active = true;
  let cursor = 0;
  let reader: ReadableStreamDefaultReader<Uint8Array> | undefined;
  let timer: number | undefined;
  const controller = new AbortController();

  const apply = (frame: AgUiFrame, replay = false) => {
    if (!active || frame.sequence <= cursor) return;
    if (frame.sequence !== cursor + 1) throw new Error("AG-UI cursor gap");
    callbacks.onFrame(frame, replay);
    cursor = frame.sequence;
  };

  const readFrame = (id: string, data: string): AgUiFrame => {
    const prefix = `${runId}:`;
    if (!id.startsWith(prefix)) throw new Error("AG-UI event identity mismatch");
    const value = id.slice(prefix.length);
    if (!/^[1-9]\d*$/.test(value)) throw new Error("AG-UI invalid cursor");
    const sequence = Number(value);
    if (!Number.isSafeInteger(sequence)) throw new Error("AG-UI invalid cursor");
    return { sequence, event: EventSchema.parse(JSON.parse(data)) };
  };

  const handleSubagentEvent = (eventName: string, rawData: string) => {
    if (eventName === "y-point.subagent-state") {
      callbacks.onSubagentState?.(JSON.parse(rawData) as SessionRun);
      return true;
    }
    if (eventName === "y-point.subagent-frame") {
      const payload = JSON.parse(rawData) as SubagentFramePayload;
      if (typeof payload.runId === "string" && Number.isSafeInteger(payload.sequence)) {
        callbacks.onSubagentFrame?.(payload.runId, {
          sequence: payload.sequence,
          event: EventSchema.parse(payload.event),
        });
      }
      return true;
    }
    if (eventName === "y-point.subagent-resource") {
      const payload = JSON.parse(rawData) as SubagentResourcePayload;
      if (typeof payload.runId === "string") {
        callbacks.onSubagentResource?.(payload.runId, payload.artifactId);
      }
      return true;
    }
    return false;
  };

  const retry = () => {
    if (active) {
      callbacks.onConnection?.(true);
      window.clearTimeout(timer);
      timer = window.setTimeout(() => void connect(), 1500);
    }
  };

  async function consumeResponse(response: Response, replayMode = false) {
    let finished = false;
    try {
      if (!active || !response.body) return;
      callbacks.onConnection?.(false);
      const parser = createParser({
        onEvent: (message) => {
          if (!active || finished) return;
          if (message.event && message.event !== "message") {
            if (handleSubagentEvent(message.event, message.data)) return;
            if (message.event === "y-point.run-state") {
              callbacks.onRun(JSON.parse(message.data) as SessionRun);
              return;
            }
            if (message.event === "y-point.resource") {
              callbacks.onResource?.();
              if (resourcesOnly) {
                finished = true;
                active = false;
              }
              return;
            }
            throw new Error("标准流包含非协议通知");
          }
          const frame = readFrame(message.id || "", message.data);
          apply(frame, replayMode);
          if (frame.event.type === "RUN_ERROR") {
            finished = true;
          } else if (frame.event.type === "RUN_FINISHED" && !isDelegationInterruptEvent(frame.event)) {
            finished = true;
          }
        },
      });
      reader = response.body.getReader();
      const decoder = new TextDecoder();
      while (active && !finished) {
        const chunk = await reader.read();
        if (chunk.done) {
          parser.feed(decoder.decode());
          break;
        }
        parser.feed(decoder.decode(chunk.value, { stream: true }));
      }
      if (active && !finished && live) retry();
    } catch (error) {
      if (!active) return;
      if (error instanceof ApiError && [401, 403, 404].includes(error.status)) {
        callbacks.onDenied?.();
        active = false;
        return;
      }
      if (live) retry();
    } finally {
      await reader?.cancel().catch(() => undefined);
      if (!response.body?.locked) await response.body?.cancel().catch(() => undefined);
    }
  }

  async function connect() {
    try {
      const run = await getRun(runId, controller.signal);
      if (!active) return;
      callbacks.onRun(run);
      const terminal = ["completed", "failed", "cancelled", "timed_out"].includes(run.state);
      if (callbacks.shouldSubscribe?.({ run, resources_complete: terminal }) === false && !live) {
        return;
      }
      const response = await openRunEventStream(runId, cursor, controller.signal, true);
      if (!active) {
        await response.body?.cancel().catch(() => undefined);
        return;
      }
      await consumeResponse(response, terminal);
    } catch (error) {
      if (!active) return;
      if (error instanceof ApiError && [401, 403, 404].includes(error.status)) {
        callbacks.onDenied?.();
        active = false;
        return;
      }
      retry();
    }
  }

  if (initial) void consumeResponse(initial.response, false);
  else void connect();
  return () => {
    active = false;
    controller.abort();
    window.clearTimeout(timer);
    void reader?.cancel().catch(() => undefined);
    if (initial && !initial.response.body?.locked) void initial.response.body?.cancel().catch(() => undefined);
  };
}
