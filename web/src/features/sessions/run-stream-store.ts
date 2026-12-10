import { useSyncExternalStore } from "react";
import {
  emptyProcess,
  reduceProcess,
  syncProcessWithRun,
  type AgUiFrame,
  type ProcessState,
} from "@/lib/ag-ui";
import type { SessionRun } from "@/lib/api";

export type SubagentLiveState = {
  run: SessionRun;
  process: ProcessState;
  resourceTick: number;
};

export type RunStreamSnapshot = {
  runId: string | null;
  process: ProcessState;
  subagents: Record<string, SubagentLiveState>;
  subagentOrder: string[];
  resourceTick: number;
  connectionFallback: boolean;
};

function createEmptySnapshot(runId: string | null = null): RunStreamSnapshot {
  return {
    runId,
    process: emptyProcess(),
    subagents: {},
    subagentOrder: [],
    resourceTick: 0,
    connectionFallback: false,
  };
}

/**
 * External store with requestAnimationFrame batching for high-frequency SSE token deltas
 * (both main run and multiplexed subagent runs), isolating streaming re-renders from the
 * conversation sidebar and composer.
 */
export class RunStreamStore {
  private snapshot: RunStreamSnapshot = createEmptySnapshot();
  private listeners = new Set<() => void>();
  private rafId: number | null = null;
  private dirty = false;

  subscribe = (listener: () => void): (() => void) => {
    this.listeners.add(listener);
    return () => {
      this.listeners.delete(listener);
    };
  };

  getSnapshot = (): RunStreamSnapshot => this.snapshot;

  private scheduleNotify(immediate = false) {
    this.dirty = true;
    if (immediate) {
      this.flush();
      return;
    }
    if (this.rafId !== null) return;
    if (typeof window !== "undefined" && typeof window.requestAnimationFrame === "function") {
      this.rafId = window.requestAnimationFrame(() => {
        this.rafId = null;
        this.flush();
      });
    } else {
      this.flush();
    }
  }

  private flush() {
    if (!this.dirty) return;
    this.dirty = false;
    if (this.rafId !== null && typeof window !== "undefined") {
      window.cancelAnimationFrame(this.rafId);
      this.rafId = null;
    }
    for (const listener of this.listeners) {
      listener();
    }
  }

  reset(runId: string | null = null) {
    this.snapshot = createEmptySnapshot(runId);
    this.scheduleNotify(true);
  }

  applyMainFrame(frame: AgUiFrame, immediate = false) {
    const nextProcess = reduceProcess(this.snapshot.process, frame);
    if (nextProcess === this.snapshot.process) return;
    this.snapshot = { ...this.snapshot, process: nextProcess };
    const isDelta = frame.event.type === "TEXT_MESSAGE_CONTENT" || frame.event.type === "REASONING_MESSAGE_CONTENT";
    this.scheduleNotify(immediate || !isDelta);
  }

  syncMainRun(run: SessionRun, active: boolean) {
    const nextProcess = syncProcessWithRun(this.snapshot.process, run, active);
    if (nextProcess === this.snapshot.process) return;
    this.snapshot = { ...this.snapshot, process: nextProcess };
    this.scheduleNotify(true);
  }

  setConnectionFallback(fallback: boolean) {
    if (this.snapshot.connectionFallback === fallback) return;
    this.snapshot = { ...this.snapshot, connectionFallback: fallback };
    this.scheduleNotify(true);
  }

  bumpResource() {
    this.snapshot = { ...this.snapshot, resourceTick: this.snapshot.resourceTick + 1 };
    this.scheduleNotify(true);
  }

  applySubagentState(run: SessionRun) {
    const existing = this.snapshot.subagents[run.id];
    const active = !["completed", "failed", "cancelled", "timed_out"].includes(run.state);
    const nextProcess = syncProcessWithRun(existing?.process ?? emptyProcess(), run, active);
    const nextOrder = existing ? this.snapshot.subagentOrder : [...this.snapshot.subagentOrder, run.id];
    this.snapshot = {
      ...this.snapshot,
      subagentOrder: nextOrder,
      subagents: {
        ...this.snapshot.subagents,
        [run.id]: {
          run,
          process: nextProcess,
          resourceTick: existing?.resourceTick ?? 0,
        },
      },
    };
    this.scheduleNotify(true);
  }

  applySubagentFrame(childRunId: string, frame: AgUiFrame) {
    const existing = this.snapshot.subagents[childRunId];
    const baseProcess = existing?.process ?? emptyProcess();
    let nextProcess: ProcessState;
    try {
      nextProcess = reduceProcess(baseProcess, frame);
    } catch {
      return;
    }
    if (nextProcess === baseProcess) return;
    const nextRun: SessionRun = existing?.run ?? {
      id: childRunId,
      session_id: null,
      agent_id: null,
      parent_run_id: this.snapshot.runId,
      run_kind: "subagent",
      state: "running",
      failure_code: null,
      create_time: new Date().toISOString(),
      update_time: new Date().toISOString(),
    };
    const nextOrder = existing ? this.snapshot.subagentOrder : [...this.snapshot.subagentOrder, childRunId];
    this.snapshot = {
      ...this.snapshot,
      subagentOrder: nextOrder,
      subagents: {
        ...this.snapshot.subagents,
        [childRunId]: {
          run: nextRun,
          process: nextProcess,
          resourceTick: existing?.resourceTick ?? 0,
        },
      },
    };
    const isDelta = frame.event.type === "TEXT_MESSAGE_CONTENT" || frame.event.type === "REASONING_MESSAGE_CONTENT";
    this.scheduleNotify(!isDelta);
  }

  bumpSubagentResource(childRunId: string) {
    const existing = this.snapshot.subagents[childRunId];
    if (!existing) return;
    this.snapshot = {
      ...this.snapshot,
      subagents: {
        ...this.snapshot.subagents,
        [childRunId]: {
          ...existing,
          resourceTick: existing.resourceTick + 1,
        },
      },
    };
    this.scheduleNotify(true);
  }

  dispose() {
    if (this.rafId !== null && typeof window !== "undefined") {
      window.cancelAnimationFrame(this.rafId);
      this.rafId = null;
    }
    this.listeners.clear();
  }
}

export function useRunStreamSnapshot(store: RunStreamStore): RunStreamSnapshot {
  return useSyncExternalStore(store.subscribe, store.getSnapshot, store.getSnapshot);
}
