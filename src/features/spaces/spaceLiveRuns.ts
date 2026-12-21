import { EventType } from '@ag-ui/core';
import { create } from 'zustand';
import { runApi, terminalStates, type RunStreamEvent, type RunSummary } from '@/api/chat';
import { ApiError } from '@/api/client';
import {
  applyFrame,
  applySubagentFrame,
  applySubagentState,
  approvalFromInterrupt,
  emptyReply,
  isSystemWaitInterruptEvent,
  isTerminalFrame,
  type Reply,
} from '@/features/agent-runtime/reply';
import {
  createRafBatcher,
  DENIED_STATUSES,
  hydrateRunSnapshot,
  MAX_STREAM_ERRORS,
  mergeRunMeta,
  RECONNECT_DELAY_MS,
  registerLiveRunReset,
  shouldBatchFrame,
  sleepWithAbort,
} from '@/features/agent-runtime/runStreamEngine';
import { isSystemWaitInterrupt } from '@/features/agent-runtime/subagentStatus';

const MAX_AUTO_OBSERVED_RUNS = 2;
const MAX_TOTAL_OBSERVED_RUNS = 4;
const MAX_SETTLED_CACHE = 40;

interface SpaceLiveRunEntry {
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

interface SpaceLiveRunCallbacks {
  onFinish: () => Promise<unknown>;
  onStateChange: () => void;
  onResource: () => void;
}

interface EnsureSpaceRunOptions {
  /** 打开历史已结束任务页时允许单次回放历史 AG-UI 帧。 */
  allowTerminalReplay?: boolean;
  /** 显式打开任务标签页时设为 true，不受自动观测数量上限约束（超出总上限时淘汰最老非优先流）。 */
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

const controllers = new Map<string, { abort: AbortController; priority: boolean }>();
const runSpaceMap = new Map<string, string>();
const listeners = new Map<string, Set<SpaceLiveRunCallbacks>>();
const settledOrder: string[] = [];

function evictOverflowSettled(next: Record<string, SpaceLiveRunEntry>) {
  while (settledOrder.length > MAX_SETTLED_CACHE) {
    const oldest = settledOrder.shift();
    if (!oldest || controllers.has(oldest)) continue;
    const item = next[oldest];
    if (item?.settled && !item.settling) delete next[oldest];
  }
}

const batcher = createRafBatcher<SpaceLiveRunEntry>((batch) => {
  useSpaceLiveRuns.setState(({ entries }) => {
    const next = { ...entries };
    for (const [runId, entry] of batch) {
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
});

registerLiveRunReset(() => {
  for (const { abort } of controllers.values()) abort.abort();
  controllers.clear();
  runSpaceMap.clear();
  listeners.clear();
  settledOrder.length = 0;
  batcher.clearPending();
  useSpaceLiveRuns.setState({ entries: {} });
});

const put = (runId: string, entry?: SpaceLiveRunEntry) => batcher.put(runId, entry);

const currentEntryOf = (runId: string): SpaceLiveRunEntry | undefined =>
  batcher.has(runId) ? batcher.get(runId) : useSpaceLiveRuns.getState().entries[runId];

function activeCountForSpace(spaceId: string): number {
  let count = 0;
  for (const runId of controllers.keys()) {
    if (runSpaceMap.get(runId) === spaceId) count += 1;
  }
  return count;
}

function invokeListeners(runId: string, method: 'onStateChange' | 'onResource') {
  const set = listeners.get(runId);
  if (!set) return;
  for (const cb of [...set]) cb[method]();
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

type StreamOutcome = 'terminal' | 'gap' | 'ended';

async function consumeRunEvents(
  spaceId: string,
  runId: string,
  initialReply: Reply,
  events: AsyncGenerator<RunStreamEvent>,
  abort: AbortController,
  fallbackStartedAt?: number,
  drainToEof = false,
): Promise<{ reply: Reply; outcome: StreamOutcome }> {
  let reply = initialReply;
  let sawTerminalFrame = false;
  let terminalRunState: RunSummary | undefined;

  for await (const event of events) {
    if (abort.signal.aborted || controllers.get(runId)?.abort !== abort) {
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
      const changed = next.steps !== reply.steps;
      reply = next;
      if (!shouldBatchFrame(event.frame) || changed) {
        put(runId, { spaceId, runId, reply, settling: false, settled: false, fullyDrained: false });
      }
      if (
        event.frame.event.type === EventType.CUSTOM &&
        event.frame.event.name === 'y-point.artifact.available'
      ) {
        invokeListeners(runId, 'onResource');
      }
      if (terminal) {
        sawTerminalFrame = true;
        if (!drainToEof) return { reply, outcome: 'terminal' };
        continue;
      }
      if (
        event.frame.event.type === EventType.RUN_FINISHED &&
        event.frame.event.outcome?.type === 'interrupt' &&
        !isSystemWaitInterruptEvent(event.frame.event)
      ) {
        invokeListeners(runId, 'onStateChange');
      }
    } else if (event.kind === 'run-state') {
      let next = mergeRunMeta(reply, event.run, fallbackStartedAt);
      const terminal = terminalStates.has(event.run.state);
      if (terminal && next.elapsedMs === undefined && next.startedAt !== undefined) {
        next = { ...next, elapsedMs: Math.max(0, Date.now() - next.startedAt) };
      }
      reply = next;
      put(runId, { spaceId, runId, reply, settling: false, settled: false, fullyDrained: false });
      // 回放流先发 y-point.run-state 再发 AG-UI 帧与子代理帧，此处仅记录终态并继续排空直至 EOF
      if (terminal) {
        terminalRunState = event.run;
        continue;
      }
      const isNonSystemInterrupt =
        event.run.state === 'interrupted' &&
        !isSystemWaitInterrupt(event.run.state, reply.interruptKind);
      if (isNonSystemInterrupt || event.run.state === 'cancel_requested') {
        invokeListeners(runId, 'onStateChange');
        if (isNonSystemInterrupt && !reply.approval) {
          void runApi
            .interrupts(runId, 'pending', abort.signal)
            .then((items) => {
              if (abort.signal.aborted || controllers.get(runId)?.abort !== abort || !items[0]) {
                return;
              }
              const approval = approvalFromInterrupt(items[0]);
              if (!approval) return;
              const latest = currentEntryOf(runId);
              if (!latest || latest.reply.approval?.id === approval.id) return;
              put(runId, { ...latest, reply: { ...latest.reply, approval } });
            })
            .catch(() => undefined);
        }
      }
    } else if (event.kind === 'subagent-state') {
      reply = applySubagentState(reply, event.run);
      put(runId, { spaceId, runId, reply, settling: false, settled: false, fullyDrained: false });
      if (terminalStates.has(event.run.state)) invokeListeners(runId, 'onResource');
    } else if (event.kind === 'subagent-frame') {
      const next = applySubagentFrame(reply, event.runId, event.frame);
      if (next !== reply) {
        reply = next;
        put(runId, { spaceId, runId, reply, settling: false, settled: false, fullyDrained: false });
      }
    } else if (event.kind === 'resource' || event.kind === 'subagent-resource') {
      invokeListeners(runId, 'onResource');
    }
  }

  if (terminalRunState) {
    reply = mergeRunMeta(reply, terminalRunState, fallbackStartedAt);
  }
  return { reply, outcome: sawTerminalFrame || terminalRunState ? 'terminal' : 'ended' };
}

function releaseController(runId: string, abort: AbortController) {
  if (controllers.get(runId)?.abort !== abort) return;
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
    if (controllers.get(runId)?.abort !== abort) return;
    put(runId, {
      spaceId,
      runId,
      reply: finalReply,
      settling: true,
      settled: false,
      fullyDrained,
    });
    batcher.flush();
    releaseController(runId, abort);
    await invokeFinish(runId);
    if (!controllers.has(runId)) {
      put(runId, {
        spaceId,
        runId,
        reply: finalReply,
        settling: false,
        settled: true,
        fullyDrained,
      });
      batcher.flush();
    }
  };

  while (!abort.signal.aborted && controllers.get(runId)?.abort === abort) {
    let hadError = false;
    const startedAt = Date.now();
    try {
      const hydrated = await hydrateRunSnapshot(runId, reply, abort.signal, {
        includeChildren: true,
        fallbackStartedAt: options.initialStartedAt,
      });
      if (abort.signal.aborted || controllers.get(runId)?.abort !== abort) return;
      reply = hydrated.reply;

      if (terminalStates.has(hydrated.run.state)) {
        const alreadyDrained = Boolean(currentEntryOf(runId)?.fullyDrained);
        if ((options.allowTerminalReplay || reply.cursor > 0) && !alreadyDrained) {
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
          );
          reply = mergeRunMeta(replayed.reply, hydrated.run, options.initialStartedAt);
          if (options.allowTerminalReplay && initialReply.cursor === 0) {
            if (controllers.get(runId)?.abort === abort) {
              releaseController(runId, abort);
              put(runId, {
                spaceId,
                runId,
                reply,
                settling: false,
                settled: true,
                fullyDrained: true,
              });
              batcher.flush();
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
        false,
      );
      reply = result.reply;

      if (result.outcome === 'terminal') {
        await finalizeActive(reply, true);
        return;
      }
      if (result.outcome === 'gap') {
        reply = { ...emptyReply(runId), startedAt: options.initialStartedAt };
        continue;
      }
    } catch (error) {
      if (abort.signal.aborted || controllers.get(runId)?.abort !== abort) return;
      if (error instanceof ApiError && DENIED_STATUSES.has(error.status)) {
        await finalizeActive(reply);
        return;
      }
      if (error instanceof ApiError && error.status === 400) {
        reply = { ...emptyReply(runId), startedAt: options.initialStartedAt };
      } else {
        hadError = true;
        console.error('协作任务事件流中断，稍后重连', error);
      }
    }

    if (abort.signal.aborted || controllers.get(runId)?.abort !== abort) return;
    if (!hadError && Date.now() - startedAt >= 5_000) {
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
  if (existing?.settled && (!options.allowTerminalReplay || existing.fullyDrained)) {
    return;
  }

  if (!options.priority && activeCountForSpace(spaceId) >= MAX_AUTO_OBSERVED_RUNS) {
    return;
  }

  // 优先任务标签页打开时若总连接接近 HTTP/1.1 上限，淘汰最老的非优先自动观测流
  if (options.priority && controllers.size >= MAX_TOTAL_OBSERVED_RUNS) {
    for (const [id, entry] of controllers) {
      if (!entry.priority) {
        releaseController(id, entry.abort);
        break;
      }
    }
  }

  const abort = new AbortController();
  controllers.set(runId, { abort, priority: Boolean(options.priority) });
  runSpaceMap.set(runId, spaceId);

  const initialReply: Reply = existing
    ? { ...existing.reply, startedAt: existing.reply.startedAt ?? options.initialStartedAt }
    : { ...emptyReply(runId), startedAt: options.initialStartedAt };

  void runObserverLoop(spaceId, runId, abort, initialReply, options);
}

/** 离开或切换协作群时中止该群全部活跃 SSE 连接（保留已收到的帧快照，切回时可从 cursor 续传）。 */
export function stopSpaceLiveRuns(spaceId: string) {
  for (const [runId, entry] of [...controllers]) {
    if (runSpaceMap.get(runId) !== spaceId) continue;
    controllers.delete(runId);
    runSpaceMap.delete(runId);
    entry.abort.abort();
  }
}
