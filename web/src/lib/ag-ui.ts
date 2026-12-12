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
import { isTerminalRunState } from "./run-labels";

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
  actionSummary?: string;
  inputPreview?: string;
  inputTruncated?: boolean;
  outputPreview?: string;
  outputTruncated?: boolean;
  resultArtifactId?: string;
};

type RawCallPayload = CallActivity & { taskId?: string };

type RawSteeringPayload = {
  version?: number;
  steeringId?: string;
  content?: string;
  createdAt?: string | null;
};

export type ProcessEntry =
  | { id: string; kind: "reasoning"; text: string; active: boolean; startedAt?: number; finishedAt?: number; taskId?: string }
  | { id: string; kind: "text"; text: string; active: boolean; taskId?: string }
  | { id: string; kind: "call"; call: CallActivity; taskId?: string }
  | { id: string; kind: "steering"; steeringId: string; content: string; createdAt?: string; taskId?: string };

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
    if ((entry.kind === "text" || entry.kind === "reasoning") && entry.active) {
      changed = true;
      break;
    }
  }
  if (!changed) return entries;
  return entries.map((entry) =>
    (entry.kind === "text" || entry.kind === "reasoning") && entry.active ? { ...entry, active: false } : entry,
  );
}

export function isInterruptFinishedEvent(event: Event): boolean {
  if (event.type !== "RUN_FINISHED") return false;
  const outcome = event.outcome as { type?: string } | undefined;
  return outcome?.type === "interrupt";
}

export function isTerminalProtocolEvent(event: Event): boolean {
  return event.type === "RUN_ERROR" || (event.type === "RUN_FINISHED" && !isInterruptFinishedEvent(event));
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
      const eventTs = typeof event.timestamp === "number" && Number.isFinite(event.timestamp) ? event.timestamp : undefined;
      entries = [
        ...entries,
        event.type === "TEXT_MESSAGE_START"
          ? { id: event.messageId, kind: "text", text: "", active: true, ...(taskId ? { taskId } : {}) }
          : {
              id: event.messageId,
              kind: "reasoning",
              text: "",
              active: true,
              ...(eventTs !== undefined ? { startedAt: eventTs } : {}),
              ...(taskId ? { taskId } : {}),
            },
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
  } else if (event.type === "REASONING_MESSAGE_CONTENT") {
    const idx = entries.findIndex((entry) => entry.id === event.messageId && entry.kind === "reasoning");
    if (idx >= 0) {
      const target = entries[idx];
      if (target.kind === "reasoning") {
        entries = entries.slice();
        entries[idx] = { ...target, text: target.text + event.delta };
      }
    }
  } else if (event.type === "TEXT_MESSAGE_END" || event.type === "REASONING_MESSAGE_END") {
    const idx = entries.findIndex(
      (entry) => entry.id === event.messageId && (entry.kind === "text" || entry.kind === "reasoning") && entry.active,
    );
    if (idx >= 0) {
      const target = entries[idx];
      if (target.kind === "text") {
        entries = entries.slice();
        entries[idx] = { ...target, active: false };
      } else if (target.kind === "reasoning") {
        const eventTs = typeof event.timestamp === "number" && Number.isFinite(event.timestamp) ? event.timestamp : undefined;
        entries = entries.slice();
        entries[idx] = { ...target, active: false, ...(eventTs !== undefined ? { finishedAt: eventTs } : {}) };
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
  } else if (event.type === "ACTIVITY_SNAPSHOT" && event.activityType === "y-point.steering") {
    const payload = event.content as unknown as RawSteeringPayload;
    const content = typeof payload?.content === "string" ? payload.content.trim() : "";
    if (content) {
      const taskId = activeTaskId(next.taskList);
      const steeringEntry: ProcessEntry = {
        id: event.messageId,
        kind: "steering",
        steeringId: typeof payload.steeringId === "string" ? payload.steeringId : event.messageId,
        content,
        ...(typeof payload.createdAt === "string" ? { createdAt: payload.createdAt } : {}),
        ...(taskId ? { taskId } : {}),
      };
      const existingIdx = entries.findIndex((entry) => entry.id === event.messageId);
      entries = entries.slice();
      if (existingIdx < 0) entries.push(steeringEntry);
      else entries[existingIdx] = steeringEntry;
    }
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

export function processFromFrames(
  frames: Array<{ sequence: number; event: unknown }>,
  run?: Pick<SessionRun, "state" | "failure_code" | "task_list"> | null,
  active = false,
): ProcessState {
  let state = emptyProcess();
  for (const raw of frames) {
    if (!raw || typeof raw.sequence !== "number") continue;
    try {
      const parsed = EventSchema.parse(raw.event);
      state = reduceProcess(state, { sequence: raw.sequence, event: parsed });
    } catch {
      continue;
    }
  }
  return syncProcessWithRun(state, run, active);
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
    onFrame: (frame: AgUiFrame) => void;
    onRun: (run: SessionRun) => void;
    onConnection?: (fallback: boolean) => void;
    onResource?: () => void;
    onDenied?: () => void;
    onSubagentState?: (run: SessionRun) => void;
    onSubagentFrame?: (childRunId: string, frame: AgUiFrame) => void;
    onSubagentResource?: (childRunId: string, artifactId?: string) => void;
  },
  initial?: AgUiStream,
): () => void {
  let active = true;
  let cursor = 0;
  let reader: ReadableStreamDefaultReader<Uint8Array> | undefined;
  let reconnectTimer: number | undefined;
  let syncRetryTimer: number | undefined;
  let syncScheduled = false;
  let syncSeq = 0;
  let lastAppliedSyncSeq = 0;
  let skipInitialStartReplay = false;
  let terminalFrameSeen = false;
  let terminalRunDelivered = false;
  let terminalSyncAttempts = 0;
  const MAX_TERMINAL_SYNC_ATTEMPTS = 10;
  const controller = new AbortController();

  const stopOnDenied = () => {
    callbacks.onDenied?.();
    active = false;
    window.clearTimeout(reconnectTimer);
    window.clearTimeout(syncRetryTimer);
  };

  const applyRunSnapshot = (run: SessionRun, token?: number) => {
    if (!active) return;
    if (token !== undefined) {
      if (token < lastAppliedSyncSeq) return;
      lastAppliedSyncSeq = token;
    }
    if (isTerminalRunState(run.state)) {
      terminalRunDelivered = true;
      terminalSyncAttempts = 0;
      window.clearTimeout(syncRetryTimer);
      callbacks.onConnection?.(false);
    }
    callbacks.onRun(run);
  };

  const syncRun = async () => {
    if (!active) return;
    window.clearTimeout(syncRetryTimer);
    const token = ++syncSeq;
    try {
      const run = await getRun(runId, controller.signal);
      applyRunSnapshot(run, token);
      if (active && terminalFrameSeen && !terminalRunDelivered) {
        if (terminalSyncAttempts < MAX_TERMINAL_SYNC_ATTEMPTS) {
          terminalSyncAttempts += 1;
          const delayMs = Math.min(15_000, 500 * 2 ** Math.min(terminalSyncAttempts - 1, 5));
          syncRetryTimer = window.setTimeout(() => void syncRun(), delayMs);
        } else {
          callbacks.onConnection?.(true);
        }
      }
    } catch (error) {
      if (!active) return;
      if (error instanceof ApiError && [401, 403, 404].includes(error.status)) {
        stopOnDenied();
        return;
      }
      if (terminalFrameSeen && !terminalRunDelivered) {
        callbacks.onConnection?.(true);
        if (terminalSyncAttempts < MAX_TERMINAL_SYNC_ATTEMPTS) {
          terminalSyncAttempts += 1;
          const delayMs = Math.min(15_000, 1000 * 2 ** Math.min(terminalSyncAttempts - 1, 4));
          syncRetryTimer = window.setTimeout(() => void syncRun(), delayMs);
        }
      }
    }
  };

  const scheduleRunSync = () => {
    if (!active || syncScheduled) return;
    syncScheduled = true;
    queueMicrotask(() => {
      syncScheduled = false;
      if (active) void syncRun();
    });
  };

  const apply = (frame: AgUiFrame) => {
    if (!active || frame.sequence <= cursor) return;
    if (frame.sequence !== cursor + 1) throw new Error("AG-UI cursor gap");
    callbacks.onFrame(frame);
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

  const scheduleReconnect = (showFallback: boolean, delayMs: number) => {
    if (!active) return;
    if (showFallback) callbacks.onConnection?.(true);
    window.clearTimeout(reconnectTimer);
    reconnectTimer = window.setTimeout(() => void connect(), delayMs);
  };

  async function consumeResponse(response: Response) {
    let finished = false;
    const openedAt = Date.now();
    try {
      if (!active || !response.body) return;
      callbacks.onConnection?.(false);
      const parser = createParser({
        onEvent: (message) => {
          if (!active || finished) return;
          if (message.event && message.event !== "message") {
            if (handleSubagentEvent(message.event, message.data)) return;
            if (message.event === "y-point.run-state") {
              const run = JSON.parse(message.data) as SessionRun;
              applyRunSnapshot(run);
              if (isTerminalRunState(run.state)) {
                finished = true;
                terminalFrameSeen = true;
              }
              return;
            }
            if (message.event === "y-point.resource") {
              callbacks.onResource?.();
              return;
            }
            throw new Error("标准流包含非协议通知");
          }
          const frame = readFrame(message.id || "", message.data);
          apply(frame);
          const isTerminal = isTerminalProtocolEvent(frame.event);
          if (isTerminal) {
            finished = true;
            terminalFrameSeen = true;
          }
          const isInitialStartReplay =
            skipInitialStartReplay && frame.event.type === "RUN_STARTED" && frame.sequence === 1;
          if (frame.sequence >= 1) {
            skipInitialStartReplay = false;
          }
          if (
            (frame.event.type === "RUN_STARTED"
              || frame.event.type === "RUN_FINISHED"
              || frame.event.type === "RUN_ERROR")
            && !isInitialStartReplay
          ) {
            scheduleRunSync();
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
      if (active && !finished) {
        const normalIdleClose = Date.now() - openedAt >= 5000;
        scheduleReconnect(!normalIdleClose, normalIdleClose ? 250 : 1500);
      }
    } catch (error) {
      if (!active) return;
      if (error instanceof ApiError && [401, 403, 404].includes(error.status)) {
        stopOnDenied();
        return;
      }
      scheduleReconnect(true, 1500);
    } finally {
      await reader?.cancel().catch(() => undefined);
      if (!response.body?.locked) await response.body?.cancel().catch(() => undefined);
    }
  }

  async function connect() {
    try {
      const token = ++syncSeq;
      const run = await getRun(runId, controller.signal);
      applyRunSnapshot(run, token);
      if (!active || isTerminalRunState(run.state)) {
        return;
      }
      skipInitialStartReplay = cursor === 0;
      const response = await openRunEventStream(runId, cursor, controller.signal, true);
      if (!active) {
        await response.body?.cancel().catch(() => undefined);
        return;
      }
      await consumeResponse(response);
    } catch (error) {
      if (!active) return;
      if (error instanceof ApiError && [401, 403, 404].includes(error.status)) {
        stopOnDenied();
        return;
      }
      scheduleReconnect(true, 1500);
    }
  }

  if (initial) void consumeResponse(initial.response);
  else void connect();
  return () => {
    active = false;
    controller.abort();
    window.clearTimeout(reconnectTimer);
    window.clearTimeout(syncRetryTimer);
    void reader?.cancel().catch(() => undefined);
    if (initial && !initial.response.body?.locked) void initial.response.body?.cancel().catch(() => undefined);
  };
}
