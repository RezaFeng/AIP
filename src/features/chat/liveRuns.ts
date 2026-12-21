import { create } from 'zustand';
import {
  runApi,
  terminalStates,
  type BlackboardSnapshot,
  type RunStream,
  type RunStreamEvent,
} from '@/api/chat';
import { ApiError } from '@/api/client';
import {
  applyFrame,
  applyRunState,
  applySubagentFrame,
  applySubagentState,
  emptyReply,
  isTerminalFrame,
  type Reply,
} from '@/features/agent-runtime/reply';
import {
  createRafBatcher,
  DENIED_STATUSES,
  hydrateRunSnapshot,
  MAX_STREAM_ERRORS,
  RECONNECT_DELAY_MS,
  registerLiveRunReset,
  shouldBatchFrame,
  sleepWithAbort,
} from '@/features/agent-runtime/runStreamEngine';

interface StreamCallbacks {
  onFinish: () => Promise<unknown>;
  onResource?: () => void;
  onSubagentChange?: () => void;
  onBlackboard?: (blackboard: BlackboardSnapshot) => void;
}

/**
 * 各对话正在进行的运行（按对话 ID）。跟随不依赖页面：切换到其他对话后仍在后台读到结束，
 * 对话列表据此显示进行中状态，切回时直接接着显示。
 */
export const useLiveRuns = create<{
  runs: Record<string, Reply>;
  submitting: Record<string, true>;
  hydrating: Record<string, true>;
}>(() => ({ runs: {}, submitting: {}, hydrating: {} }));

const controllers = new Map<string, AbortController>();
const activeRunIds = new Map<string, string>();

const batcher = createRafBatcher<Reply>((batch) => {
  useLiveRuns.setState(({ runs }) => {
    const next = { ...runs };
    for (const [sessionId, reply] of batch) {
      if (reply) next[sessionId] = reply;
      else delete next[sessionId];
    }
    return { runs: next };
  });
});

registerLiveRunReset(() => {
  for (const abort of controllers.values()) abort.abort();
  controllers.clear();
  activeRunIds.clear();
  batcher.clearPending();
  useLiveRuns.setState({ runs: {}, submitting: {}, hydrating: {} });
});

const put = (sessionId: string, reply?: Reply) => batcher.put(sessionId, reply);

const setFlag = (key: 'submitting' | 'hydrating', sessionId: string, on: boolean) =>
  useLiveRuns.setState((state) => {
    if (Boolean(state[key][sessionId]) === on) return state;
    const next = { ...state[key] };
    if (on) next[sessionId] = true;
    else delete next[sessionId];
    return { [key]: next };
  });

export const liveRunOf = (sessionId: string) =>
  batcher.has(sessionId) ? batcher.get(sessionId) : useLiveRuns.getState().runs[sessionId];

export const isTrackingRun = (sessionId: string, runId: string) =>
  activeRunIds.get(sessionId) === runId && controllers.has(sessionId);

export const useRunning = (sessionId?: string) =>
  useLiveRuns((s) =>
    Boolean(
      sessionId && (sessionId in s.runs || sessionId in s.submitting || sessionId in s.hydrating),
    ),
  );

export const isBusy = (sessionId: string) => {
  const s = useLiveRuns.getState();
  return Boolean(liveRunOf(sessionId)) || sessionId in s.submitting || sessionId in s.hydrating;
};

export async function submitting(sessionId: string, task: () => Promise<void>) {
  setFlag('submitting', sessionId, true);
  try {
    await task();
  } finally {
    setFlag('submitting', sessionId, false);
  }
}

function beginTracking(sessionId: string, runId: string): AbortController {
  controllers.get(sessionId)?.abort();
  const abort = new AbortController();
  controllers.set(sessionId, abort);
  activeRunIds.set(sessionId, runId);
  return abort;
}

function finishTracking(sessionId: string, abort: AbortController) {
  if (controllers.get(sessionId) !== abort) return;
  abort.abort();
  controllers.delete(sessionId);
  activeRunIds.delete(sessionId);
  setFlag('hydrating', sessionId, false);
  put(sessionId);
}

type StreamAction = 'continue' | 'terminal' | 'gap';

function handleStreamEvent(
  sessionId: string,
  reply: Reply,
  event: RunStreamEvent,
  callbacks: StreamCallbacks,
): { reply: Reply; action: StreamAction } {
  if (event.kind === 'frame') {
    if (event.frame.sequence <= reply.cursor) return { reply, action: 'continue' };
    if (event.frame.sequence > reply.cursor + 1) return { reply, action: 'gap' };
    const next = applyFrame(reply, event.frame);
    if (!shouldBatchFrame(event.frame) || next.steps !== reply.steps) {
      put(sessionId, next);
    }
    return { reply: next, action: isTerminalFrame(event.frame) ? 'terminal' : 'continue' };
  }
  if (event.kind === 'run-state') {
    const next = applyRunState(reply, event.run);
    put(sessionId, next);
    return { reply: next, action: terminalStates.has(event.run.state) ? 'terminal' : 'continue' };
  }
  if (event.kind === 'blackboard') {
    callbacks.onBlackboard?.(event.blackboard);
    return { reply, action: 'continue' };
  }
  if (event.kind === 'subagent-state') {
    const next = applySubagentState(reply, event.run);
    put(sessionId, next);
    callbacks.onSubagentChange?.();
    if (terminalStates.has(event.run.state)) callbacks.onResource?.();
    return { reply: next, action: 'continue' };
  }
  if (event.kind === 'subagent-frame') {
    const next = applySubagentFrame(reply, event.runId, event.frame);
    if (next !== reply) put(sessionId, next);
    return { reply: next, action: 'continue' };
  }
  if (event.kind === 'resource') {
    callbacks.onResource?.();
  } else if (event.kind === 'subagent-resource') {
    callbacks.onResource?.();
    callbacks.onSubagentChange?.();
  }
  return { reply, action: 'continue' };
}

async function consumeEvents(
  sessionId: string,
  abort: AbortController,
  initial: Reply,
  events: AsyncGenerator<RunStreamEvent>,
  callbacks: StreamCallbacks,
): Promise<{ reply: Reply; outcome: StreamAction | 'ended' }> {
  let reply = initial;
  for await (const event of events) {
    if (abort.signal.aborted || controllers.get(sessionId) !== abort) {
      return { reply, outcome: 'terminal' };
    }
    const result = handleStreamEvent(sessionId, reply, event, callbacks);
    reply = result.reply;
    if (result.action !== 'continue') {
      return { reply, outcome: result.action };
    }
  }
  return { reply, outcome: 'ended' };
}

async function followLive(
  sessionId: string,
  abort: AbortController,
  initialReply: Reply,
  callbacks: StreamCallbacks,
  needsInitialHydrate: boolean,
) {
  let reply = initialReply;
  let shouldHydrate = needsInitialHydrate;
  let consecutiveErrors = 0;
  const runId = reply.runId;

  while (!abort.signal.aborted && controllers.get(sessionId) === abort) {
    let hadError = false;
    const startedAt = Date.now();
    try {
      if (shouldHydrate) {
        const hydrated = await hydrateRunSnapshot(runId, reply, abort.signal, {
          includeChildren: true,
        });
        if (abort.signal.aborted || controllers.get(sessionId) !== abort) return;
        reply = hydrated.reply;
        setFlag('hydrating', sessionId, false);
        if (terminalStates.has(hydrated.run.state)) {
          await callbacks.onFinish();
          finishTracking(sessionId, abort);
          return;
        }
        put(sessionId, reply);
        shouldHydrate = false;
      }

      const result = await consumeEvents(
        sessionId,
        abort,
        reply,
        runApi.observe(runId, reply.cursor, abort.signal),
        callbacks,
      );
      reply = result.reply;
      if (result.outcome === 'terminal') {
        await callbacks.onFinish();
        finishTracking(sessionId, abort);
        return;
      }
      if (result.outcome === 'gap') {
        reply = emptyReply(runId);
        shouldHydrate = true;
        continue;
      }
    } catch (error) {
      if (abort.signal.aborted || controllers.get(sessionId) !== abort) return;
      if (error instanceof ApiError && DENIED_STATUSES.has(error.status)) {
        await callbacks.onFinish();
        finishTracking(sessionId, abort);
        return;
      }
      if (error instanceof ApiError && error.status === 400) {
        reply = emptyReply(runId);
      } else {
        hadError = true;
        console.error('运行事件流中断，稍后重连', error);
      }
    }

    if (abort.signal.aborted || controllers.get(sessionId) !== abort) return;
    if (!hadError && Date.now() - startedAt >= 5_000) {
      consecutiveErrors = 0;
    } else {
      consecutiveErrors += 1;
      if (consecutiveErrors > MAX_STREAM_ERRORS) {
        await callbacks.onFinish();
        finishTracking(sessionId, abort);
        return;
      }
    }
    shouldHydrate = true;
    await sleepWithAbort(RECONNECT_DELAY_MS, abort.signal);
  }
}

export async function observeRun(sessionId: string, runId: string, callbacks: StreamCallbacks) {
  const abort = beginTracking(sessionId, runId);
  setFlag('hydrating', sessionId, true);
  await followLive(sessionId, abort, emptyReply(runId), callbacks, true);
}

export async function trackRun(
  sessionId: string,
  initial: Reply,
  stream: RunStream,
  callbacks: StreamCallbacks,
) {
  const abort = beginTracking(sessionId, stream.runId);
  setFlag('hydrating', sessionId, false);
  let reply = initial;
  put(sessionId, reply);

  if (stream.after > reply.cursor) {
    await followLive(sessionId, abort, emptyReply(stream.runId), callbacks, true);
    return;
  }

  let streamError = false;
  try {
    const result = await consumeEvents(sessionId, abort, reply, stream.events, callbacks);
    reply = result.reply;
    if (result.outcome === 'terminal') {
      await callbacks.onFinish();
      finishTracking(sessionId, abort);
      return;
    }
    if (result.outcome === 'gap') {
      reply = emptyReply(stream.runId);
      streamError = true;
    }
  } catch (error) {
    if (abort.signal.aborted || controllers.get(sessionId) !== abort) return;
    streamError = true;
    console.error('运行事件流中断，稍后通过观察流重连', error);
  }

  if (abort.signal.aborted || controllers.get(sessionId) !== abort) return;
  if (streamError) {
    await sleepWithAbort(RECONNECT_DELAY_MS, abort.signal);
    if (abort.signal.aborted || controllers.get(sessionId) !== abort) return;
  }
  await followLive(sessionId, abort, reply, callbacks, streamError);
}

export function dropRun(sessionId: string) {
  controllers.get(sessionId)?.abort();
  controllers.delete(sessionId);
  activeRunIds.delete(sessionId);
  setFlag('hydrating', sessionId, false);
  put(sessionId);
}
