import { EventType } from '@ag-ui/core';
import { create } from 'zustand';
import {
  runApi,
  terminalStates,
  type FileRef,
  type RunStream,
  type RunStreamEvent,
} from '@/api/chat';
import { ApiError } from '@/api/client';
import {
  applyFrame,
  applyRunState,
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

const MAX_CONCURRENT_SUBAGENT_STREAMS = 2;

interface SubagentOptimisticTurn {
  runId: string;
  text: string;
  attachments: FileRef[];
  createdAt: string;
}

interface SubagentLiveEntry {
  sessionId: string;
  threadId: string;
  runId: string;
  reply: Reply;
  optimisticTurn?: SubagentOptimisticTurn;
}

export interface SubagentLiveCallbacks {
  onFinish: () => Promise<unknown>;
  onStateChange: () => void;
  onResource: () => void;
}

/**
 * 各协作成员正在进行的直聊/后台运行（按 threadId）。
 * 独立于 SubagentTab 组件生命周期，切换标签页或收起工作区后持续接收流式帧。
 */
export const useSubagentLiveRuns = create<{
  entries: Record<string, SubagentLiveEntry>;
}>(() => ({ entries: {} }));

const controllers = new Map<string, AbortController>();
const activeRunIds = new Map<string, string>();

const batcher = createRafBatcher<SubagentLiveEntry>((batch) => {
  useSubagentLiveRuns.setState(({ entries }) => {
    const next = { ...entries };
    for (const [threadId, entry] of batch) {
      if (entry) next[threadId] = entry;
      else delete next[threadId];
    }
    return { entries: next };
  });
});

registerLiveRunReset(() => {
  for (const abort of controllers.values()) abort.abort();
  controllers.clear();
  activeRunIds.clear();
  batcher.clearPending();
  useSubagentLiveRuns.setState({ entries: {} });
});

const put = (threadId: string, entry?: SubagentLiveEntry) => batcher.put(threadId, entry);

function beginTracking(threadId: string, runId: string): AbortController {
  const existing = controllers.get(threadId);
  if (existing) {
    existing.abort();
    controllers.delete(threadId);
    activeRunIds.delete(threadId);
  }
  while (controllers.size >= MAX_CONCURRENT_SUBAGENT_STREAMS) {
    const oldestThreadId = controllers.keys().next().value;
    if (!oldestThreadId) break;
    controllers.get(oldestThreadId)?.abort();
    controllers.delete(oldestThreadId);
    activeRunIds.delete(oldestThreadId);
    put(oldestThreadId);
  }
  const abort = new AbortController();
  controllers.set(threadId, abort);
  activeRunIds.set(threadId, runId);
  return abort;
}

function finishTracking(threadId: string, abort: AbortController) {
  if (controllers.get(threadId) !== abort) return;
  abort.abort();
  controllers.delete(threadId);
  activeRunIds.delete(threadId);
  put(threadId);
}

export const isTrackingSubagentRun = (threadId: string, runId: string) =>
  activeRunIds.get(threadId) === runId && controllers.has(threadId);

type StreamOutcome = 'terminal' | 'gap' | 'ended';

async function consumeSubagentEvents(
  entry: SubagentLiveEntry,
  events: AsyncGenerator<RunStreamEvent>,
  abort: AbortController,
  callbacks: SubagentLiveCallbacks,
  publishImmediately: boolean,
): Promise<{ entry: SubagentLiveEntry; outcome: StreamOutcome }> {
  let current = entry;
  let published = publishImmediately;

  for await (const event of events) {
    if (abort.signal.aborted || controllers.get(current.threadId) !== abort) {
      return { entry: current, outcome: 'terminal' };
    }
    if (event.kind === 'frame') {
      if (event.frame.sequence <= current.reply.cursor) continue;
      if (event.frame.sequence > current.reply.cursor + 1) {
        return { entry: current, outcome: 'gap' };
      }
      const nextReply = applyFrame(current.reply, event.frame);
      const changed = nextReply.steps !== current.reply.steps;
      current = { ...current, reply: nextReply };
      if (!shouldBatchFrame(event.frame) || changed) {
        published = true;
        put(current.threadId, current);
      }
      if (
        event.frame.event.type === EventType.CUSTOM &&
        event.frame.event.name === 'y-point.artifact.available'
      ) {
        callbacks.onResource();
      }
      if (isTerminalFrame(event.frame)) {
        return { entry: current, outcome: 'terminal' };
      }
    } else if (event.kind === 'run-state') {
      const nextReply = applyRunState(current.reply, event.run);
      current = { ...current, reply: nextReply };
      if (published || event.run.state === 'interrupted') {
        published = true;
        put(current.threadId, current);
      }
      if (terminalStates.has(event.run.state)) {
        return { entry: current, outcome: 'terminal' };
      }
      if (event.run.state === 'interrupted' || event.run.state === 'cancel_requested') {
        callbacks.onStateChange();
      }
    } else if (event.kind === 'resource') {
      callbacks.onResource();
    }
  }
  return { entry: current, outcome: 'ended' };
}

async function followSubagentLive(
  initial: SubagentLiveEntry,
  abort: AbortController,
  callbacks: SubagentLiveCallbacks,
  publishImmediately: boolean,
) {
  let entry = initial;
  let published = publishImmediately;
  let consecutiveErrors = 0;

  const complete = async () => {
    if (controllers.get(entry.threadId) !== abort) return;
    await callbacks.onFinish();
    finishTracking(entry.threadId, abort);
  };

  while (!abort.signal.aborted && controllers.get(entry.threadId) === abort) {
    let hadError = false;
    const startedAt = Date.now();
    try {
      const hydrated = await hydrateRunSnapshot(entry.runId, entry.reply, abort.signal);
      if (abort.signal.aborted || controllers.get(entry.threadId) !== abort) return;
      entry = { ...entry, reply: hydrated.reply };
      if (terminalStates.has(hydrated.run.state)) {
        await complete();
        return;
      }
      if (published || hydrated.run.state === 'interrupted') {
        published = true;
        put(entry.threadId, entry);
      }

      const result = await consumeSubagentEvents(
        entry,
        runApi.observe(entry.runId, entry.reply.cursor, abort.signal, false),
        abort,
        callbacks,
        published,
      );
      entry = result.entry;
      if (entry.reply.cursor > 0) published = true;
      if (result.outcome === 'terminal') {
        await complete();
        return;
      }
      if (result.outcome === 'gap') {
        entry = { ...entry, reply: emptyReply(entry.runId) };
        continue;
      }
    } catch (error) {
      if (abort.signal.aborted || controllers.get(entry.threadId) !== abort) return;
      if (error instanceof ApiError && DENIED_STATUSES.has(error.status)) {
        await complete();
        return;
      }
      if (error instanceof ApiError && error.status === 400) {
        entry = { ...entry, reply: emptyReply(entry.runId) };
      } else {
        hadError = true;
        console.error('协作成员事件流中断，稍后重连', error);
      }
    }

    if (abort.signal.aborted || controllers.get(entry.threadId) !== abort) return;
    if (!hadError && Date.now() - startedAt >= 5_000) {
      consecutiveErrors = 0;
    } else {
      consecutiveErrors += 1;
      if (consecutiveErrors > MAX_STREAM_ERRORS) {
        await complete();
        return;
      }
    }
    await sleepWithAbort(RECONNECT_DELAY_MS, abort.signal);
  }
}

/** 跟踪由用户在子智能体标签页发起的新一轮直聊流（跨标签页切换保持不断流、不丢字）。 */
export async function trackSubagentRun(
  sessionId: string,
  threadId: string,
  stream: RunStream,
  optimisticTurn: SubagentOptimisticTurn,
  callbacks: SubagentLiveCallbacks,
) {
  const abort = beginTracking(threadId, stream.runId);
  let entry: SubagentLiveEntry = {
    sessionId,
    threadId,
    runId: stream.runId,
    reply: emptyReply(stream.runId),
    optimisticTurn,
  };
  put(threadId, entry);

  if (stream.after > 0) {
    await followSubagentLive(entry, abort, callbacks, true);
    return;
  }

  let streamError = false;
  try {
    const result = await consumeSubagentEvents(entry, stream.events, abort, callbacks, true);
    entry = result.entry;
    if (result.outcome === 'terminal') {
      if (controllers.get(threadId) === abort) {
        await callbacks.onFinish();
        finishTracking(threadId, abort);
      }
      return;
    }
    if (result.outcome === 'gap') {
      entry = { ...entry, reply: emptyReply(stream.runId) };
    }
  } catch (error) {
    if (abort.signal.aborted || controllers.get(threadId) !== abort) return;
    if (error instanceof ApiError && DENIED_STATUSES.has(error.status)) {
      await callbacks.onFinish();
      finishTracking(threadId, abort);
      return;
    }
    streamError = true;
    console.error('协作成员初始事件流中断，稍后通过观察流续传', error);
  }

  if (abort.signal.aborted || controllers.get(threadId) !== abort) return;
  if (streamError) {
    await sleepWithAbort(RECONNECT_DELAY_MS, abort.signal);
    if (abort.signal.aborted || controllers.get(threadId) !== abort) return;
  }
  await followSubagentLive(entry, abort, callbacks, true);
}

/** 观察并恢复已存在的运行中子智能体（用于页面刷新或打开后台脱钩运行中的子标签页）。 */
export async function observeSubagentRun(
  sessionId: string,
  threadId: string,
  runId: string,
  callbacks: SubagentLiveCallbacks,
) {
  const abort = beginTracking(threadId, runId);
  await followSubagentLive(
    { sessionId, threadId, runId, reply: emptyReply(runId) },
    abort,
    callbacks,
    false,
  );
}
