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
  approvalFromInterrupt,
  emptyReply,
  isDelta,
  isTerminalFrame,
  type Reply,
} from './reply';
import { isSystemWaitInterrupt } from './subagentStatus';

const DENIED_STATUSES = new Set([401, 403, 404]);
const RECONNECT_DELAY_MS = 1_500;
const MAX_STREAM_ERRORS = 6;
const DELTA_INTERVAL = 50;
const MAX_CONCURRENT_SUBAGENT_STREAMS = 2;

export interface SubagentOptimisticTurn {
  runId: string;
  text: string;
  attachments: FileRef[];
  createdAt: string;
}

export interface SubagentLiveEntry {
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
 * 独立于 SubagentTab 组件生命周期：切去其他标签页或收起工作区后仍在后台持续接收流式帧，
 * 切回标签页时首帧即刻恢复全部已输出内容，彻底避免流式内容丢失。
 */
export const useSubagentLiveRuns = create<{
  entries: Record<string, SubagentLiveEntry>;
}>(() => ({ entries: {} }));

const controllers = new Map<string, AbortController>();
const activeRunIds = new Map<string, string>();
const pending = new Map<string, SubagentLiveEntry | undefined>();
let nextFrame = 0;
let timer: ReturnType<typeof setTimeout> | undefined;

function flush() {
  cancelAnimationFrame(nextFrame);
  clearTimeout(timer);
  nextFrame = 0;
  timer = undefined;
  useSubagentLiveRuns.setState(({ entries }) => {
    const next = { ...entries };
    for (const [threadId, entry] of pending) {
      if (entry) next[threadId] = entry;
      else delete next[threadId];
    }
    return { entries: next };
  });
  pending.clear();
}

function put(threadId: string, entry?: SubagentLiveEntry, delta = false) {
  pending.set(threadId, entry);
  if (!delta) nextFrame ||= requestAnimationFrame(flush);
  else timer ??= setTimeout(flush, DELTA_INTERVAL);
}

function sleepWithAbort(ms: number, signal: AbortSignal): Promise<void> {
  return new Promise((resolve) => {
    if (signal.aborted) {
      resolve();
      return;
    }
    const id = setTimeout(() => {
      signal.removeEventListener('abort', onAbort);
      resolve();
    }, ms);
    function onAbort() {
      clearTimeout(id);
      resolve();
    }
    signal.addEventListener('abort', onAbort, { once: true });
  });
}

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

export function dropSubagentRun(threadId: string) {
  const current = controllers.get(threadId);
  current?.abort();
  controllers.delete(threadId);
  activeRunIds.delete(threadId);
  put(threadId);
}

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
      current = { ...current, reply: nextReply };
      published = true;
      put(current.threadId, current, isDelta(event.frame));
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
      const run = await runApi.get(entry.runId, abort.signal);
      if (abort.signal.aborted || controllers.get(entry.threadId) !== abort) return;
      let nextReply = applyRunState(entry.reply, run);
      if (
        run.state === 'interrupted' &&
        !isSystemWaitInterrupt(run.state, nextReply.interruptKind) &&
        !nextReply.approval
      ) {
        const interrupts = await runApi
          .interrupts(entry.runId, 'pending', abort.signal)
          .catch(() => []);
        if (!abort.signal.aborted && interrupts[0]) {
          const approval = approvalFromInterrupt(interrupts[0]);
          if (approval) nextReply = { ...nextReply, approval };
        }
      }
      entry = { ...entry, reply: nextReply };
      if (terminalStates.has(run.state)) {
        await complete();
        return;
      }
      if (published || run.state === 'interrupted') {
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
      hadError = true;
      console.error('协作成员事件流中断，稍后重连', error);
    }

    if (abort.signal.aborted || controllers.get(entry.threadId) !== abort) return;
    const lastedMs = Date.now() - startedAt;
    if (!hadError && lastedMs >= 5_000) {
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
  const entry: SubagentLiveEntry = {
    sessionId,
    threadId,
    runId,
    reply: emptyReply(runId),
  };
  await followSubagentLive(entry, abort, callbacks, false);
}
