import { EventSchema } from "@ag-ui/core/schemas";
import { type AgUiFrame } from "@/lib/ag-ui";
import { ApiError, issueWorkspaceStreamTicket, type SessionRun, workspaceStreamUrl } from "@/lib/api";

export type WorkspaceThreadEvent = {
  id: number;
  thread_id: string;
  sequence: number;
  turn: number | null;
  event_type: string;
  payload: Record<string, unknown> | null;
  create_time: string | null;
};

const RECONNECT_DELAYS_MS = [1000, 2000, 5000, 10000];

export function observeWorkspaceThread(
  threadId: string,
  callbacks: {
    getInitialAfter: () => number;
    onThreadEvent: (event: WorkspaceThreadEvent) => void;
    onRunFrame: (runId: string, frame: AgUiFrame) => void;
    onRunState: (runId: string, run: SessionRun) => void;
    onRunResource: (runId: string, artifactId?: string) => void;
    onRunDenied: (runId: string) => void;
    onIdle: (eventSeq: number) => void;
    onReconnect?: () => void;
    onDenied?: () => void;
  },
  active: boolean,
): () => void {
  if (!active) return () => undefined;

  let stopped = false;
  let idleClosed = false;
  let stream: EventSource | null = null;
  let timer: number | undefined;
  let attempts = 0;
  let wsCursor = Math.max(0, callbacks.getInitialAfter());
  const runCursors: Record<string, number> = {};

  function scheduleRetry() {
    stream?.close();
    stream = null;
    if (stopped || idleClosed) return;
    const delay = RECONNECT_DELAYS_MS[Math.min(attempts, RECONNECT_DELAYS_MS.length - 1)];
    attempts += 1;
    window.clearTimeout(timer);
    timer = window.setTimeout(() => {
      if (stopped || idleClosed) return;
      callbacks.onReconnect?.();
      void connect();
    }, delay);
  }

  async function connect() {
    if (stopped || idleClosed) return;
    try {
      await issueWorkspaceStreamTicket(threadId);
      if (stopped || idleClosed) return;
      const source = new EventSource(workspaceStreamUrl(threadId, wsCursor, runCursors));
      stream = source;
      source.onopen = () => {
        attempts = 0;
      };
      source.addEventListener("workspace.event", message => {
        if (stopped) return;
        try {
          const event = JSON.parse((message as MessageEvent).data) as WorkspaceThreadEvent;
          if (event.sequence > wsCursor) wsCursor = event.sequence;
          callbacks.onThreadEvent(event);
        } catch {
          scheduleRetry();
        }
      });
      source.addEventListener("workspace.run_frame", message => {
        if (stopped) return;
        try {
          const payload = JSON.parse((message as MessageEvent).data) as { run_id: string; sequence: number; event: unknown };
          const frame: AgUiFrame = { sequence: payload.sequence, event: EventSchema.parse(payload.event) };
          runCursors[payload.run_id] = Math.max(runCursors[payload.run_id] ?? 0, payload.sequence);
          callbacks.onRunFrame(payload.run_id, frame);
        } catch {
          scheduleRetry();
        }
      });
      source.addEventListener("workspace.run_state", message => {
        if (stopped) return;
        try {
          const payload = JSON.parse((message as MessageEvent).data) as { run_id: string; run: SessionRun };
          callbacks.onRunState(payload.run_id, payload.run);
        } catch {
          scheduleRetry();
        }
      });
      source.addEventListener("workspace.run_resource", message => {
        if (stopped) return;
        try {
          const payload = JSON.parse((message as MessageEvent).data) as { run_id: string; artifactId?: string };
          callbacks.onRunResource(payload.run_id, payload.artifactId);
        } catch {
          scheduleRetry();
        }
      });
      source.addEventListener("workspace.run_denied", message => {
        if (stopped) return;
        try {
          const payload = JSON.parse((message as MessageEvent).data) as { run_id: string };
          callbacks.onRunDenied(payload.run_id);
        } catch {
          scheduleRetry();
        }
      });
      source.addEventListener("workspace.idle", message => {
        if (stopped) return;
        idleClosed = true;
        try {
          const payload = JSON.parse((message as MessageEvent).data) as { event_seq?: number };
          if (typeof payload.event_seq === "number") wsCursor = Math.max(wsCursor, payload.event_seq);
        } catch {
          // Ignore malformed idle payload during close.
        }
        source.close();
        stream = null;
        callbacks.onIdle(wsCursor);
      });
      source.onerror = scheduleRetry;
    } catch (error) {
      if (stopped || idleClosed) return;
      if (error instanceof ApiError && [401, 403, 404].includes(error.status)) {
        stopped = true;
        callbacks.onDenied?.();
        return;
      }
      scheduleRetry();
    }
  }

  void connect();

  return () => {
    stopped = true;
    window.clearTimeout(timer);
    stream?.close();
    stream = null;
  };
}
