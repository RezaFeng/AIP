import { EventType } from '@ag-ui/core';
import { create } from 'zustand';
import { runApi, terminalStates, type RunStreamEvent, type RunSummary } from '@/api/chat';
import { ApiError } from '@/api/client';
import {
  applyFrame,
  applyRunState,
  applySubagentFrame,
  applySubagentState,
  approvalFromInterrupt,
  emptyReply,
  isDelta,
  isSystemWaitInterruptEvent,
  isTerminalFrame,
  type Reply,
} from '../reply';
import { isSystemWaitInterrupt } from '../subagentStatus';

const DENIED_STATUSES = new Set([401, 403, 404]);
const RECONNECT_DELAY_MS = 1_500;
const MAX_STREAM_ERRORS = 6;
const DELTA_INTERVAL = 50;
const MAX_AUTO_OBSERVED_RUNS = 4;
const MAX_SETTLED_CACHE = 40;

export interface SpaceLiveRunEntry {
  spaceId: string;
  runId: string;
  reply: Reply;
  /** 刚到达终态帧，正等待 onFinish 刷新 spaceMessages 落库（防止主时间线闪烁消失）。 */
  settling: boolean;
  /** 已完成观测（终态快照保留在内存供主群聊折叠展示与任务页复用，不重复拉流）。 */
  settled: boolean;
  /** 终态流是否已把全部历史/尾帧与子代理帧排空完毕。 */
  fullyDrained: boolean;
}

export interface SpaceLiveRunCallbacks {
  onFinish: () => Promise<unknown>;
  onStateChange: () => void;
  onResource: () => void;
}

export interface EnsureSpaceRunOptions {
  /** 打开历史已结束任务页时允许单次回放历史 AG-UI 帧。 */
  allowTerminalReplay?: boolean;
  /** 显式打开任务标签页时设为 true，不受自动观测数量上限约束。 */
  priority?: boolean;
  /** 服务端 Run 创建时间戳（ms），避免刷新后计时器从 0 秒重算。 */
  initialStartedAt?: number;
}

/**
 * 协作群任务实时运行与终态快照仓库（按 runId）。
 * 主群聊时间线与右侧 SpaceTaskTab 共享同一条 AG-UI 多路复用流，零重复建连且切页不丢流式内容。
 */
export const useSpaceLiveRuns = create<{
  entries: Record<string, SpaceLiveRunEntry>;
}>(() => ({ entries: {} }));

const controllers = new Map<string, AbortController>();
const runSpaceMap = new Map<string, string>();
const listeners = new Map<string, Set<SpaceLiveRunCallbacks>>();
const pending = new Map<string, SpaceLiveRunEntry | undefined>();
const settledOrder: string[] = [];
let nextFrame = 0;
let timer: ReturnType<typeof setTimeout> | undefined;

function evictOverflowSettled(next: Record<string, SpaceLiveRunEntry>) {
  while (settledOrder.length > MAX_SETTLED_CACHE) {
    const oldest = settledOrder.shift();
    if (!oldest) break;
    if (controllers.has(oldest)) continue;
    const item = next[oldest];
    if (item?.settled && !item.settling) {
      delete next[oldest];
    }
  }
}

function flushNow() {
  cancelAnimationFrame(nextFrame);
  clearTimeout(timer);
  nextFrame = 0;
  timer = undefined;
  if (pending.size === 0) return;
  useSpaceLiveRuns.setState(({ entries }) => {
    const next = { ...entries };
    for (const [runId, entry] of pending) {
      if (entry) {
        next[runId] = entry;
        if (entry.settled && !entry.settling) {
          const idx = settledOrder.indexOf(runId);
          if (idx !== -1) settledOrder.splice(idx, 1);
          settledOrder.push(runId);
        }
      } else {
        delete next[runId];
      }
    }
    evictOverflowSettled(next);
    return { entries: next };
  });
  pending.clear();
}

function put(runId: string, entry?: SpaceLiveRunEntry, delta = false) {
  pending.set(runId, entry);
  if (!delta) nextFrame ||= requestAnimationFrame(flushNow);
  else timer ??= setTimeout(flushNow, DELTA_INTERVAL);
}

function currentEntryOf(runId: string): SpaceLiveRunEntry | undefined {
  return pending.has(runId) ? pending.get(runId) : useSpaceLiveRuns.getState().entries[runId];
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

function activeCountForSpace(spaceId: string): number {
  let count = 0;
  for (const [runId] of controllers) {
    if (runSpaceMap.get(runId) === spaceId) count += 1;
  }
  return count;
}

function parseIsoMs(iso?: string | null): number | undefined {
  if (!iso) return undefined;
  const ms = Date.parse(iso);
  return Number.isFinite(ms) ? ms : undefined;
}

function mergeRunMeta(reply: Reply, run: RunSummary, fallbackStartedAt?: number): Reply {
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
  return {
    ...next,
    startedAt,
    elapsedMs,
  };
}

function invokeStateChange(runId: string) {
  const set = listeners.get(runId);
  if (!set) return;
  for (const cb of [...set]) cb.onStateChange();
}

function invokeResource(runId: string) {
  const set = listeners.get(runId);
  if (!set) return;
  for (const cb of [...set]) cb.onResource();
}

async function invokeFinish(runId: string) {
  const set = listeners.get(runId);
  if (!set || set.size === 0) return;
  await Promise.allSettled([...set].map((cb) => cb.onFinish()));
}

/** 注册单个协作任务的事件回调；SpaceView 与 SpaceTaskTab 可各自挂载互不覆盖。 */
export function subscribeSpaceRunCallbacks(
  runId: string,
  callbacks: SpaceLiveRunCallbacks,
): () => void {
  let set = listeners.get(runId);
  if (!set) {
    set = new Set();
    listeners.set(runId, set);
  }
  set.add(callbacks);
  return () => {
    const current = listeners.get(runId);
    if (!current) return;
    current.delete(callbacks);
    if (current.size === 0) listeners.delete(runId);
  };
}

async function hydrateSpaceRun(
  runId: string,
  initialReply: Reply,
  signal: AbortSignal,
  fallbackStartedAt?: number,
): Promise<{ reply: Reply; run: RunSummary }> {
  const run = await runApi.get(runId, signal);
  let reply = mergeRunMeta(initialReply, run, fallbackStartedAt);
  if (signal.aborted) return { reply, run };

  if (
    run.state === 'interrupted' &&
    !isSystemWaitInterrupt(run.state, reply.interruptKind) &&
    !reply.approval
  ) {
    const interrupts = await runApi.interrupts(runId, 'pending', signal).catch(() => []);
    if (!signal.aborted && interrupts[0]) {
      const approval = approvalFromInterrupt(interrupts[0]);
      if (approval) reply = { ...reply, approval };
    }
  }

  const children = await runApi.children(runId, signal).catch(() => []);
  if (!signal.aborted) {
    for (const child of children) {
      reply = applySubagentState(reply, child);
    }
  }

  return { reply, run };
}

type StreamOutcome = 'terminal' | 'gap' | 'ended';

async function consumeRunEvents(
  spaceId: string,
  runId: string,
  initialReply: Reply,
  events: AsyncGenerator<RunStreamEvent>,
  abort: AbortController,
  fallbackStartedAt?: number,
  publishOnReceive = true,
  drainToEof = false,
): Promise<{ reply: Reply; outcome: StreamOutcome }> {
  let reply = initialReply;
  let sawTerminalFrame = false;
  let terminalRunState: RunSummary | undefined;

  for await (const event of events) {
    if (abort.signal.aborted || controllers.get(runId) !== abort) {
      return { reply, outcome: 'terminal' };
    }

    if (event.kind === 'frame') {
      if (event.frame.sequence <= reply.cursor) continue;
      if (event.frame.sequence > reply.cursor + 1) {
        return { reply, outcome: 'gap' };
      }
      let next = applyFrame(reply, event.frame);
      if (next.startedAt === undefined && fallbackStartedAt !== undefined) {
        next = { ...next, startedAt: fallbackStartedAt };
      }
      const terminal = isTerminalFrame(event.frame);
      if (terminal && next.elapsedMs === undefined && next.startedAt !== undefined) {
        const endTs = event.frame.event.timestamp ?? Date.now();
        next = { ...next, elapsedMs: Math.max(0, endTs - next.startedAt) };
      }
      reply = next;
      if (publishOnReceive) {
        put(
          runId,
          { spaceId, runId, reply, settling: false, settled: false, fullyDrained: false },
          isDelta(event.frame),
        );
      }
      if (
        event.frame.event.type === EventType.CUSTOM &&
        event.frame.event.name === 'y-point.artifact.available'
      ) {
        invokeResource(runId);
      }
      if (terminal) {
        sawTerminalFrame = true;
        if (!drainToEof) {
          return { reply, outcome: 'terminal' };
        }
        continue;
      }
      if (
        event.frame.event.type === EventType.RUN_FINISHED &&
        event.frame.event.outcome?.type === 'interrupt' &&
        !isSystemWaitInterruptEvent(event.frame.event)
      ) {
        invokeStateChange(runId);
      }
    } else if (event.kind === 'run-state') {
      let next = mergeRunMeta(reply, event.run, fallbackStartedAt);
      const terminal = terminalStates.has(event.run.state);
      if (terminal && next.elapsedMs === undefined && next.startedAt !== undefined) {
        next = { ...next, elapsedMs: Math.max(0, Date.now() - next.startedAt) };
      }
      reply = next;
      if (publishOnReceive) {
        put(runId, {
          spaceId,
          runId,
          reply,
          settling: false,
          settled: false,
          fullyDrained: false,
        });
      }
      // 服务端回放流总是先发 y-point.run-state（completed/failed），紧接着再发全部 AG-UI 帧与子代理帧，
      // 因此此处绝不提前中断流，记录终态后继续排空直到收到终态帧或服务端关闭流。
      if (terminal) {
        terminalRunState = event.run;
        continue;
      }
      const isNonSystemInterrupt =
        event.run.state === 'interrupted' &&
        !isSystemWaitInterrupt(event.run.state, reply.interruptKind);
      if (isNonSystemInterrupt || event.run.state === 'cancel_requested') {
        invokeStateChange(runId);
        if (isNonSystemInterrupt && !reply.approval) {
          void runApi
            .interrupts(runId, 'pending', abort.signal)
            .then((items) => {
              if (abort.signal.aborted || controllers.get(runId) !== abort || !items[0]) return;
              const approval = approvalFromInterrupt(items[0]);
              if (!approval) return;
              const latest = currentEntryOf(runId);
              if (!latest || latest.reply.approval?.id === approval.id) return;
              put(runId, {
                ...latest,
                reply: { ...latest.reply, approval },
              });
            })
            .catch(() => undefined);
        }
      }
    } else if (event.kind === 'subagent-state') {
      reply = applySubagentState(reply, event.run);
      if (publishOnReceive) {
        put(runId, {
          spaceId,
          runId,
          reply,
          settling: false,
          settled: false,
          fullyDrained: false,
        });
      }
      if (terminalStates.has(event.run.state)) {
        invokeResource(runId);
      }
    } else if (event.kind === 'subagent-frame') {
      reply = applySubagentFrame(reply, event.runId, event.frame);
      if (publishOnReceive) {
        put(
          runId,
          { spaceId, runId, reply, settling: false, settled: false, fullyDrained: false },
          isDelta(event.frame),
        );
      }
    } else if (event.kind === 'resource' || event.kind === 'subagent-resource') {
      invokeResource(runId);
    }
  }

  if (terminalRunState) {
    reply = mergeRunMeta(reply, terminalRunState, fallbackStartedAt);
  }
  return { reply, outcome: sawTerminalFrame || terminalRunState ? 'terminal' : 'ended' };
}

function releaseController(runId: string, abort: AbortController) {
  if (controllers.get(runId) !== abort) return;
  controllers.delete(runId);
  runSpaceMap.delete(runId);
  abort.abort();
}

async function runObserverLoop(
  spaceId: string,
  runId: string,
  abort: AbortController,
  initialReply: Reply,
  options: EnsureSpaceRunOptions,
) {
  let reply = initialReply;
  let consecutiveErrors = 0;

  const finalizeActive = async (finalReply: Reply, fullyDrained = false) => {
    if (controllers.get(runId) !== abort) return;
    put(runId, {
      spaceId,
      runId,
      reply: finalReply,
      settling: true,
      settled: false,
      fullyDrained,
    });
    flushNow();
    releaseController(runId, abort);
    await invokeFinish(runId);
    // 若在刷新期间没有新控制器重新接管该 runId，落为已结算态
    if (!controllers.has(runId)) {
      put(runId, {
        spaceId,
        runId,
        reply: finalReply,
        settling: false,
        settled: true,
        fullyDrained,
      });
      flushNow();
    }
  };

  while (!abort.signal.aborted && controllers.get(runId) === abort) {
    let hadError = false;
    const startedAt = Date.now();
    try {
      const hydrated = await hydrateSpaceRun(runId, reply, abort.signal, options.initialStartedAt);
      if (abort.signal.aborted || controllers.get(runId) !== abort) return;
      reply = hydrated.reply;

      if (terminalStates.has(hydrated.run.state)) {
        const alreadyDrained = Boolean(currentEntryOf(runId)?.fullyDrained);
        if ((options.allowTerminalReplay || reply.cursor > 0) && !alreadyDrained) {
          // 历史已完成或断线期间完成的任务：排空剩余 AG-UI 帧与子代理帧直至 EOF
          put(runId, {
            spaceId,
            runId,
            reply,
            settling: false,
            settled: false,
            fullyDrained: false,
          });
          const replayed = await consumeRunEvents(
            spaceId,
            runId,
            reply,
            runApi.observe(runId, reply.cursor, abort.signal, true),
            abort,
            options.initialStartedAt,
            true,
            true,
          );
          reply = mergeRunMeta(replayed.reply, hydrated.run, options.initialStartedAt);
          if (options.allowTerminalReplay && initialReply.cursor === 0) {
            if (controllers.get(runId) === abort) {
              releaseController(runId, abort);
              put(runId, {
                spaceId,
                runId,
                reply,
                settling: false,
                settled: true,
                fullyDrained: true,
              });
              flushNow();
            }
            return;
          }
          await finalizeActive(reply, true);
          return;
        }
        await finalizeActive(reply, alreadyDrained);
        return;
      }

      put(runId, { spaceId, runId, reply, settling: false, settled: false, fullyDrained: false });
      const result = await consumeRunEvents(
        spaceId,
        runId,
        reply,
        runApi.observe(runId, reply.cursor, abort.signal, true),
        abort,
        options.initialStartedAt,
        true,
        false,
      );
      reply = result.reply;

      if (result.outcome === 'terminal') {
        await finalizeActive(reply, true);
        return;
      }
      if (result.outcome === 'gap') {
        reply = {
          ...emptyReply(runId),
          startedAt: options.initialStartedAt,
        };
        continue;
      }
    } catch (error) {
      if (abort.signal.aborted || controllers.get(runId) !== abort) return;
      if (error instanceof ApiError && DENIED_STATUSES.has(error.status)) {
        await finalizeActive(reply);
        return;
      }
      if (error instanceof ApiError && error.status === 400) {
        reply = {
          ...emptyReply(runId),
          startedAt: options.initialStartedAt,
        };
      } else {
        hadError = true;
        console.error('协作任务事件流中断，稍后重连', error);
      }
    }

    if (abort.signal.aborted || controllers.get(runId) !== abort) return;
    const lastedMs = Date.now() - startedAt;
    if (!hadError && lastedMs >= 5_000) {
      consecutiveErrors = 0;
    } else {
      consecutiveErrors += 1;
      if (consecutiveErrors > MAX_STREAM_ERRORS) {
        await finalizeActive(reply);
        return;
      }
    }
    await sleepWithAbort(RECONNECT_DELAY_MS, abort.signal);
  }
}

/**
 * 确保指定协作任务正在被单一共享 AG-UI 流观测。
 * 若该 runId 已在活跃观测，或已完成观测且无需历史回放，直接复用现有连接/快照。
 */
export function ensureSpaceRunObserved(
  spaceId: string,
  runId: string,
  options: EnsureSpaceRunOptions = {},
) {
  if (!spaceId || !runId) return;
  if (controllers.has(runId)) return;

  const existing = currentEntryOf(runId);
  if (existing?.settled) {
    if (!options.allowTerminalReplay || existing.fullyDrained) return;
  }

  if (!options.priority && activeCountForSpace(spaceId) >= MAX_AUTO_OBSERVED_RUNS) {
    return;
  }

  const abort = new AbortController();
  controllers.set(runId, abort);
  runSpaceMap.set(runId, spaceId);

  const initialReply: Reply = existing
    ? {
        ...existing.reply,
        startedAt: existing.reply.startedAt ?? options.initialStartedAt,
      }
    : {
        ...emptyReply(runId),
        startedAt: options.initialStartedAt,
      };

  void runObserverLoop(spaceId, runId, abort, initialReply, options);
}

/** 离开或切换协作群时中止该群全部活跃 SSE 连接（保留已收到的帧快照，切回时可从 cursor 续传）。 */
export function stopSpaceLiveRuns(spaceId: string) {
  for (const [runId, abort] of [...controllers]) {
    if (runSpaceMap.get(runId) !== spaceId) continue;
    controllers.delete(runId);
    runSpaceMap.delete(runId);
    abort.abort();
  }
}

/** 显式丢弃单个任务的内存观测状态与连接。 */
export function dropSpaceLiveRun(runId: string) {
  const abort = controllers.get(runId);
  if (abort) {
    controllers.delete(runId);
    runSpaceMap.delete(runId);
    abort.abort();
  }
  put(runId);
  flushNow();
}
