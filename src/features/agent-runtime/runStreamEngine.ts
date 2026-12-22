import { runApi, terminalStates, type RunFrame, type RunSummary } from '@/api/chat';
import { useAuthStore } from '@/features/auth/authStore';
import {
  applyFrame,
  applyRunState,
  applySubagentFrame,
  applySubagentState,
  approvalFromInterrupt,
  emptyReply,
  isDelta,
  parseIsoMs,
  type Reply,
} from './reply';
import { isHumanInterrupt } from './subagentStatus';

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

/** VSync 对齐的批处理器：每帧最多触发一次 store 写与订阅通知。 */
export function createRafBatcher<T>(applyBatch: (batch: Map<string, T | undefined>) => void) {
  const pending = new Map<string, T | undefined>();
  let rafId = 0;

  const flush = () => {
    if (rafId) {
      cancelAnimationFrame(rafId);
      rafId = 0;
    }
    if (pending.size === 0) return;
    const snapshot = new Map(pending);
    pending.clear();
    applyBatch(snapshot);
  };

  const put = (key: string, value?: T) => {
    pending.set(key, value);
    if (!rafId) rafId = requestAnimationFrame(flush);
  };

  const clearPending = () => {
    if (rafId) {
      cancelAnimationFrame(rafId);
      rafId = 0;
    }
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
  const startedAt = next.startedAt ?? parseIsoMs(run.started_at) ?? createdMs ?? fallbackStartedAt;
  const finishedMs = terminalStates.has(run.state)
    ? (parseIsoMs(run.finished_at) ?? parseIsoMs(run.updated_at))
    : undefined;
  const originMs = startedAt ?? createdMs;
  const elapsedMs =
    next.elapsedMs ??
    run.elapsed_ms ??
    (originMs !== undefined && finishedMs !== undefined && finishedMs >= originMs
      ? finishedMs - originMs
      : undefined);
  return { ...next, startedAt, elapsedMs };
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

/** 回放已结束运行的历史 AG-UI 事件帧及子代理帧（个人对话与协作群聊共用的单一底座）。 */
export async function replayFinishedRun(runId: string, signal: AbortSignal): Promise<Reply> {
  const { reply: hydrated, run } = await hydrateRunSnapshot(runId, emptyReply(runId), signal, {
    includeChildren: true,
  });
  let reply = hydrated;
  // 排空直至服务端关闭流：终态帧之后可能仍附带子代理尾帧
  for await (const ev of runApi.observe(runId, 0, signal, true)) {
    if (ev.kind === 'frame') {
      if (ev.frame.sequence > reply.cursor) reply = applyFrame(reply, ev.frame);
    } else if (ev.kind === 'run-state') {
      reply = mergeRunMeta(reply, ev.run);
    } else if (ev.kind === 'subagent-state') {
      reply = applySubagentState(reply, ev.run);
    } else if (ev.kind === 'subagent-frame') {
      reply = applySubagentFrame(reply, ev.runId, ev.frame);
    }
  }
  return mergeRunMeta(reply, run);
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
