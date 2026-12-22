import { create } from 'zustand';
import type { RunStream } from '@/api/chat';
import { emptyReply, type Reply } from '@/features/agent-runtime/reply';
import {
  getObservation,
  isObserving,
  observeRun,
  replyOfBinding,
  stopRun,
  unbind,
  useBoundReply,
  useRunObservations,
  type RunCallbacks,
} from '@/features/agent-runtime/runObserver';
import { registerLiveRunReset } from '@/features/agent-runtime/runStreamEngine';

/** 仅存放提交中 UI 标志；运行快照、批处理与 SSE 循环统一由 runObserver 托管。 */
export const useSessionRunFlags = create<{ submitting: Record<string, true> }>(() => ({
  submitting: {},
}));

registerLiveRunReset(() => {
  useSessionRunFlags.setState({ submitting: {} });
});

export const sessionBindingKey = (sessionId: string) => `session:${sessionId}`;

const setSubmitting = (sessionId: string, on: boolean) =>
  useSessionRunFlags.setState((state) => {
    if (Boolean(state.submitting[sessionId]) === on) return state;
    const submitting = { ...state.submitting };
    if (on) submitting[sessionId] = true;
    else delete submitting[sessionId];
    return { submitting };
  });

export const liveRunOf = (sessionId: string): Reply | undefined => {
  const b = useRunObservations.getState().bindings[sessionBindingKey(sessionId)];
  return b ? getObservation(b.runId)?.reply : undefined;
};

export const isTrackingRun = (sessionId: string, runId: string) =>
  useRunObservations.getState().bindings[sessionBindingKey(sessionId)]?.runId === runId &&
  isObserving(runId);

export const useRunning = (sessionId?: string) => {
  const bound = useRunObservations((s) =>
    Boolean(sessionId && sessionBindingKey(sessionId) in s.bindings),
  );
  const sub = useSessionRunFlags((s) => Boolean(sessionId && sessionId in s.submitting));
  return bound || sub;
};

export const useSessionSubmitting = (sessionId?: string) =>
  useSessionRunFlags((s) => Boolean(sessionId && sessionId in s.submitting));

export function useSessionReply<T = Reply | undefined>(
  sessionId: string | undefined,
  selector?: (reply: Reply | undefined) => T,
): T {
  return useBoundReply(sessionId ? sessionBindingKey(sessionId) : undefined, selector);
}

export const readSessionReply = (state: Parameters<typeof replyOfBinding>[0], sessionId: string) =>
  replyOfBinding(state, sessionBindingKey(sessionId));

export const isBusy = (sessionId: string) =>
  Boolean(
    sessionBindingKey(sessionId) in useRunObservations.getState().bindings ||
    sessionId in useSessionRunFlags.getState().submitting,
  );

export async function submitting(sessionId: string, task: () => Promise<void>) {
  setSubmitting(sessionId, true);
  try {
    await task();
  } finally {
    setSubmitting(sessionId, false);
  }
}

export function observeSessionRun(sessionId: string, runId: string, callbacks: RunCallbacks) {
  observeRun(runId, {
    group: 'session',
    priority: true,
    includeChildren: true,
    initialReply: emptyReply(runId),
    bind: { key: sessionBindingKey(sessionId), scope: sessionId, unbindOnSettle: true },
    callbacks,
  });
}

export function trackRun(
  sessionId: string,
  initial: Reply,
  stream: RunStream,
  callbacks: RunCallbacks,
) {
  observeRun(stream.runId, {
    group: 'session',
    priority: true,
    includeChildren: true,
    initialReply: initial,
    initialStream: stream,
    bind: { key: sessionBindingKey(sessionId), scope: sessionId, unbindOnSettle: true },
    callbacks,
  });
}

export function dropRun(sessionId: string) {
  const key = sessionBindingKey(sessionId);
  const b = useRunObservations.getState().bindings[key];
  if (b) stopRun(b.runId);
  unbind(key);
}
