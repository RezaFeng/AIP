import { EventType } from '@ag-ui/core';
import {
  runApi,
  terminalStates,
  type RunFrame,
  type RunStreamEvent,
  type RunSummary,
} from '@/api/chat';
import { useAuthStore } from '@/features/auth/authStore';
import {
  applyFrame,
  applyRunState,
  applySubagentFrame,
  applySubagentState,
  approvalFromInterrupt,
  isDelta,
  isSystemWaitInterruptEvent,
  isTerminalFrame,
  parseIsoMs,
  readElapsedMs,
  type Reply,
} from './reply';
import { isHumanInterrupt, isSystemWaitInterrupt } from './subagentStatus';

export const DENIED_STATUSES = new Set([401, 403, 404]);
export const RECONNECT_DELAY_MS = 1_500;
export const MAX_STREAM_ERRORS = 6;

export function sleepWithAbort(ms: number, signal: AbortSignal): Promise<void> {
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

const DEFAULT_STREAM_FLUSH_MS = 50;

/**
 * 节流批处理器：将高频流式文本/思考增量合并为约 20fps（50ms）批量提交，
 * 大幅降低低配设备与云桌面的 React/Markdown 重算与帧编码开销；
 * 状态切换、审批、终态等关键事件仍通过 flush() 立即生效。
 */
export function createRafBatcher<T>(
  applyBatch: (batch: Map<string, T | undefined>) => void,
  minIntervalMs = DEFAULT_STREAM_FLUSH_MS,
) {
  const pending = new Map<string, T | undefined>();
  let timerId: ReturnType<typeof setTimeout> | null = null;
  let rafId = 0;
  let lastFlushAt = 0;

  const cancelScheduled = () => {
    if (timerId !== null) {
      clearTimeout(timerId);
      timerId = null;
    }
    if (rafId) {
      cancelAnimationFrame(rafId);
      rafId = 0;
    }
  };

  const flush = () => {
    cancelScheduled();
    if (pending.size === 0) return;
    lastFlushAt = performance.now();
    const snapshot = new Map(pending);
    pending.clear();
    applyBatch(snapshot);
  };

  const put = (key: string, value?: T) => {
    pending.set(key, value);
    if (timerId !== null || rafId) return;
    const elapsed = performance.now() - lastFlushAt;
    if (elapsed >= minIntervalMs) {
      rafId = requestAnimationFrame(flush);
    } else {
      timerId = setTimeout(() => {
        timerId = null;
        rafId = requestAnimationFrame(flush);
      }, minIntervalMs - elapsed);
    }
  };

  const clearPending = () => {
    cancelScheduled();
    pending.clear();
  };

  return {
    put,
    flush,
    clearPending,
    has: (key: string) => pending.has(key),
    get: (key: string) => pending.get(key),
  };
}

/** 将服务端 RunSummary 的时间戳与耗时安全合入 Reply。 */
export function mergeRunMeta(reply: Reply, run: RunSummary, fallbackStartedAt?: number): Reply {
  const next = applyRunState(reply, run);
  const createdMs = parseIsoMs(run.created_at);
  const startedAt = parseIsoMs(run.started_at) ?? next.startedAt ?? createdMs ?? fallbackStartedAt;
  const finishedMs = terminalStates.has(run.state)
    ? (parseIsoMs(run.finished_at) ?? parseIsoMs(run.updated_at))
    : undefined;
  const originMs = startedAt ?? createdMs;
  const elapsedMs =
    run.elapsed_ms ??
    (originMs !== undefined && finishedMs !== undefined && finishedMs >= originMs
      ? finishedMs - originMs
      : undefined) ??
    next.elapsedMs;
  return { ...next, startedAt, elapsedAnchor: next.elapsedAnchor, elapsedMs };
}

/** 拉取服务端权威运行状态，按需补齐挂起的人工中断与子代理状态。 */
export async function hydrateRunSnapshot(
  runId: string,
  initialReply: Reply,
  signal: AbortSignal,
  options?: { includeChildren?: boolean; fallbackStartedAt?: number },
): Promise<{ reply: Reply; run: RunSummary }> {
  const run = await runApi.get(runId, signal);
  let reply = mergeRunMeta(initialReply, run, options?.fallbackStartedAt);
  if (signal.aborted) return { reply, run };

  if (isHumanInterrupt(run.state, reply.interruptKind) && !reply.approval) {
    const interrupts = await runApi.interrupts(runId, 'pending', signal).catch(() => []);
    if (!signal.aborted && interrupts[0]) {
      const approval = approvalFromInterrupt(interrupts[0]);
      if (approval) reply = { ...reply, approval };
    }
  }
  if (options?.includeChildren && !signal.aborted) {
    const children = await runApi.children(runId, signal).catch(() => []);
    if (!signal.aborted) {
      for (const child of children) {
        reply = applySubagentState(reply, child);
      }
    }
  }
  return { reply, run };
}

export interface FoldEventResult {
  reply: Reply;
  changed: boolean;
  terminal: boolean;
  nonSystemInterrupt: boolean;
  terminalRun?: RunSummary;
}

/** 将单条 SSE 事件折入 Reply（纯函数，供统一观测底座复用）。 */
export function foldRunEvent(
  reply: Reply,
  event: RunStreamEvent,
  fallbackStartedAt?: number,
): FoldEventResult {
  if (event.kind === 'frame') {
    if (event.frame.sequence <= reply.cursor) {
      return { reply, changed: false, terminal: false, nonSystemInterrupt: false };
    }
    let next = applyFrame(reply, event.frame);
    if (next.startedAt === undefined && fallbackStartedAt !== undefined) {
      next = { ...next, startedAt: fallbackStartedAt };
    }
    const terminal = isTerminalFrame(event.frame);
    if (terminal && next.elapsedMs === undefined) {
      const fallbackElapsed =
        readElapsedMs(next.elapsedAnchor) ??
        (event.frame.event.timestamp !== undefined && next.startedAt !== undefined
          ? Math.max(0, event.frame.event.timestamp - next.startedAt)
          : undefined);
      if (fallbackElapsed !== undefined) next = { ...next, elapsedMs: fallbackElapsed };
    }
    const nonSystemInterrupt =
      event.frame.event.type === EventType.RUN_FINISHED &&
      event.frame.event.outcome?.type === 'interrupt' &&
      !isSystemWaitInterruptEvent(event.frame.event);
    return {
      reply: next,
      changed: next.steps !== reply.steps,
      terminal,
      nonSystemInterrupt,
    };
  }
  if (event.kind === 'run-state') {
    let next = mergeRunMeta(reply, event.run, fallbackStartedAt);
    const terminal = terminalStates.has(event.run.state);
    if (terminal && next.elapsedMs === undefined) {
      const fallbackElapsed = readElapsedMs(next.elapsedAnchor);
      if (fallbackElapsed !== undefined) next = { ...next, elapsedMs: fallbackElapsed };
    }
    const nonSystemInterrupt =
      event.run.state === 'interrupted' &&
      !isSystemWaitInterrupt(event.run.state, next.interruptKind);
    return {
      reply: next,
      changed: true,
      terminal,
      nonSystemInterrupt,
      terminalRun: terminal ? event.run : undefined,
    };
  }
  if (event.kind === 'subagent-state') {
    const next = applySubagentState(reply, event.run);
    return { reply: next, changed: true, terminal: false, nonSystemInterrupt: false };
  }
  if (event.kind === 'subagent-frame') {
    const next = applySubagentFrame(reply, event.runId, event.frame);
    return { reply: next, changed: next !== reply, terminal: false, nonSystemInterrupt: false };
  }
  return { reply, changed: false, terminal: false, nonSystemInterrupt: false };
}

/** 判断协议帧是否仅更新游标而无 UI 可见变化（如流式工具 JSON 参数）。 */
export const isSilentToolFrame = ({ event }: RunFrame) =>
  event.type === 'TOOL_CALL_ARGS' || event.type === 'TOOL_CALL_END';

export const shouldBatchFrame = (frame: RunFrame) => isDelta(frame) || isSilentToolFrame(frame);

const resetHandlers = new Set<() => void>();
let subscribedToAuth = false;

/** 注册登出时的实时流内存清理器，避免跨账号残留快照。 */
export function registerLiveRunReset(reset: () => void) {
  resetHandlers.add(reset);
  if (subscribedToAuth) return;
  subscribedToAuth = true;
  useAuthStore.subscribe((state, prev) => {
    if (prev.status === 'authenticated' && state.status === 'anonymous') {
      for (const fn of resetHandlers) fn();
    }
  });
}
