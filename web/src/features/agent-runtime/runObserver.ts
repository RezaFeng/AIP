import { useCallback, useEffect } from 'react';
import { create } from 'zustand';
import {
  runApi,
  terminalStates,
  type BlackboardSnapshot,
  type RunStream,
  type RunStreamEvent,
  type RunSummary,
} from '@/api/chat';
import { ApiError } from '@/api/client';
import { approvalFromInterrupt, emptyReply, type Reply } from './reply';
import {
  createRafBatcher,
  DENIED_STATUSES,
  foldRunEvent,
  hydrateRunSnapshot,
  MAX_STREAM_ERRORS,
  mergeRunMeta,
  RECONNECT_DELAY_MS,
  registerLiveRunReset,
  shouldBatchFrame,
  sleepWithAbort,
} from './runStreamEngine';

const MAX_BACKGROUND_STREAMS = 4;
const MAX_SETTLED_CACHE = 60;
const TERMINAL_DRAIN_TIMEOUT_MS = 3_000;
const REPLAY_IDLE_TIMEOUT_MS = 15_000;
const MAX_REPLAY_ERRORS = 2;

export interface RunObservation {
  runId: string;
  reply: Reply;
  phase: 'live' | 'settling' | 'settled';
  /** 是否已从游标 0 完整消费至终态（可直接作为历史回放缓存复用）。 */
  drained: boolean;
  /** 是否因无权限或重试耗尽而放弃观测（供界面展示失败与重试）。 */
  failed: boolean;
  group?: string;
}

export interface RunFinishInfo {
  drained: boolean;
  failed: boolean;
  state: Reply['state'];
  hadResource: boolean;
  hadSubagent: boolean;
  hadBlackboard: boolean;
}

export interface RunCallbacks {
  onFinish?: (info: RunFinishInfo) => Promise<unknown>;
  onStateChange?: () => void;
  onResource?: () => void;
  onSubagentChange?: () => void;
  onBlackboard?: (blackboard: BlackboardSnapshot) => void;
}

export interface ObserveBinding {
  key: string;
  scope?: string;
  unbindOnSettle: boolean;
}

export interface ObserveOptions {
  includeChildren?: boolean;
  /** 对已结束运行也允许从游标 0 拉取完整历史帧并标记 drained。 */
  replay?: boolean;
  /** 优先流不受背景并发配额限制且不被淘汰。 */
  priority?: boolean;
  group?: string;
  maxInGroup?: number;
  evictOldestInGroup?: boolean;
  fallbackStartedAt?: number;
  initialReply?: Reply;
  initialStream?: RunStream;
  bind?: ObserveBinding;
  callbacks?: RunCallbacks;
}

interface BindingRecord {
  runId: string;
  scope?: string;
}

interface ControllerRecord {
  abort: AbortController;
  group?: string;
  priority: boolean;
  startedAt: number;
  bindKey?: string;
}

interface StoreState {
  entries: Record<string, RunObservation>;
  bindings: Record<string, BindingRecord>;
}

/**
 * 统一运行观测底座（按 runId 索引）。
 * 个人对话、协作成员线程、协作群聊及历史回放共享同一套状态仓库、rAF 批处理与 SSE 循环。
 */
export const useRunObservations = create<StoreState>(() => ({
  entries: {},
  bindings: {},
}));

interface RunActivity {
  hadResource: boolean;
  hadSubagent: boolean;
  hadBlackboard: boolean;
}

const controllers = new Map<string, ControllerRecord>();
const listeners = new Map<string, Map<string | symbol, RunCallbacks>>();
const settledOrder: string[] = [];

function boundRunIds(bindings: Record<string, BindingRecord>): Set<string> {
  const ids = new Set<string>();
  for (const b of Object.values(bindings)) ids.add(b.runId);
  return ids;
}

function evictOverflowSettled(
  next: Record<string, RunObservation>,
  bindings: Record<string, BindingRecord>,
) {
  if (settledOrder.length <= MAX_SETTLED_CACHE) return;
  const pinned = boundRunIds(bindings);
  while (settledOrder.length > MAX_SETTLED_CACHE) {
    const oldest = settledOrder.shift();
    if (!oldest || controllers.has(oldest) || pinned.has(oldest)) continue;
    const item = next[oldest];
    if (item?.phase === 'settled') delete next[oldest];
  }
}

const batcher = createRafBatcher<RunObservation>((batch) => {
  useRunObservations.setState(({ entries, bindings }) => {
    const next = { ...entries };
    for (const [runId, entry] of batch) {
      if (entry) {
        next[runId] = entry;
        if (entry.phase === 'settled') {
          const idx = settledOrder.indexOf(runId);
          if (idx !== -1) settledOrder.splice(idx, 1);
          settledOrder.push(runId);
        }
      } else {
        delete next[runId];
      }
    }
    evictOverflowSettled(next, bindings);
    return { entries: next };
  });
});

registerLiveRunReset(() => {
  for (const rec of controllers.values()) rec.abort.abort();
  controllers.clear();
  listeners.clear();
  settledOrder.length = 0;
  batcher.clearPending();
  useRunObservations.setState({ entries: {}, bindings: {} });
});

const putEntry = (runId: string, entry?: RunObservation) => batcher.put(runId, entry);

export function getObservation(runId: string): RunObservation | undefined {
  return batcher.has(runId) ? batcher.get(runId) : useRunObservations.getState().entries[runId];
}

export function isObserving(runId: string): boolean {
  return controllers.has(runId);
}

export function replyOfBinding(state: StoreState, key: string): Reply | undefined {
  const b = state.bindings[key];
  return b ? state.entries[b.runId]?.reply : undefined;
}

export function subscribeRun(runId: string, callbacks: RunCallbacks, key?: string): () => void {
  let map = listeners.get(runId);
  if (!map) {
    map = new Map();
    listeners.set(runId, map);
  }
  const slot: string | symbol = key ?? Symbol();
  map.set(slot, callbacks);
  return () => {
    const cur = listeners.get(runId);
    if (!cur || cur.get(slot) !== callbacks) return;
    cur.delete(slot);
    if (cur.size === 0) listeners.delete(runId);
  };
}

function invokeListeners(
  runId: string,
  method: 'onStateChange' | 'onResource' | 'onSubagentChange',
) {
  const map = listeners.get(runId);
  if (!map) return;
  for (const cb of [...map.values()]) cb[method]?.();
}

function invokeBlackboard(runId: string, snapshot: BlackboardSnapshot) {
  const map = listeners.get(runId);
  if (!map) return;
  for (const cb of [...map.values()]) cb.onBlackboard?.(snapshot);
}

async function invokeFinish(runId: string, info: RunFinishInfo) {
  const map = listeners.get(runId);
  if (!map || map.size === 0) return;
  await Promise.allSettled([...map.values()].map((cb) => cb.onFinish?.(info)));
}

function setBinding(key: string, runId: string, scope?: string) {
  useRunObservations.setState((state) => {
    const cur = state.bindings[key];
    if (cur?.runId === runId && cur.scope === scope) return state;
    return { bindings: { ...state.bindings, [key]: { runId, scope } } };
  });
}

export function unbind(key: string) {
  useRunObservations.setState((state) => {
    if (!(key in state.bindings)) return state;
    const bindings = { ...state.bindings };
    delete bindings[key];
    return { bindings };
  });
}

function releaseController(runId: string, abort: AbortController) {
  const rec = controllers.get(runId);
  if (rec?.abort !== abort) return;
  controllers.delete(runId);
  abort.abort();
}

export function stopRun(runId: string, options?: { keepEntry?: boolean }) {
  const rec = controllers.get(runId);
  if (rec) {
    controllers.delete(runId);
    rec.abort.abort();
  }
  listeners.delete(runId);
  if (options?.keepEntry === false) {
    putEntry(runId);
    batcher.flush();
  }
}

export function stopGroup(group: string) {
  for (const [runId, rec] of [...controllers]) {
    if (rec.group !== group) continue;
    controllers.delete(runId);
    listeners.delete(runId);
    rec.abort.abort();
  }
}

function enforceCaps(opts: ObserveOptions): boolean {
  if (opts.priority) {
    let backgroundCount = 0;
    let oldestBgId: string | undefined;
    for (const [id, rec] of controllers) {
      if (rec.priority) continue;
      backgroundCount += 1;
      if (!oldestBgId) oldestBgId = id;
    }
    if (backgroundCount >= MAX_BACKGROUND_STREAMS && oldestBgId) {
      const rec = controllers.get(oldestBgId);
      if (rec) {
        controllers.delete(oldestBgId);
        listeners.delete(oldestBgId);
        rec.abort.abort();
      }
    }
    return true;
  }

  if (opts.group && opts.maxInGroup !== undefined) {
    const inGroup: string[] = [];
    for (const [id, rec] of controllers) {
      if (rec.group === opts.group && !rec.priority) inGroup.push(id);
    }
    if (inGroup.length >= opts.maxInGroup) {
      if (!opts.evictOldestInGroup) return false;
      const oldestId = inGroup[0];
      const rec = oldestId ? controllers.get(oldestId) : undefined;
      if (oldestId && rec) {
        controllers.delete(oldestId);
        listeners.delete(oldestId);
        rec.abort.abort();
        if (rec.bindKey) unbind(rec.bindKey);
      }
    }
  }

  let backgroundCount = 0;
  for (const rec of controllers.values()) {
    if (!rec.priority) backgroundCount += 1;
  }
  return backgroundCount < MAX_BACKGROUND_STREAMS;
}

async function consumeStream(
  runId: string,
  initialReply: Reply,
  events: AsyncGenerator<RunStreamEvent>,
  outerAbort: AbortController,
  drainAbort: AbortController,
  opts: ObserveOptions,
  activity: RunActivity,
  group?: string,
  idleTimeoutMs?: number,
): Promise<{ reply: Reply; terminal: boolean; terminalRun?: RunSummary }> {
  let reply = initialReply;
  let sawTerminal = false;
  let timedOut = false;
  let terminalRun: RunSummary | undefined;
  let drainTimer: ReturnType<typeof setTimeout> | undefined;
  let idleTimer: ReturnType<typeof setTimeout> | undefined;

  const clearIdleTimer = () => {
    if (idleTimer !== undefined) {
      clearTimeout(idleTimer);
      idleTimer = undefined;
    }
  };

  const resetIdleTimer = () => {
    if (idleTimeoutMs === undefined || sawTerminal) return;
    clearIdleTimer();
    idleTimer = setTimeout(() => {
      timedOut = true;
      drainAbort.abort();
    }, idleTimeoutMs);
  };

  // 收到终态后按静默时长（而非总耗时）收尾，避免长历史回放仍在持续吐帧时被 3s 提前截断
  const resetDrainStop = () => {
    if (drainTimer !== undefined) clearTimeout(drainTimer);
    drainTimer = setTimeout(() => {
      drainAbort.abort();
    }, TERMINAL_DRAIN_TIMEOUT_MS);
  };

  resetIdleTimer();

  try {
    for await (const event of events) {
      if (outerAbort.signal.aborted || controllers.get(runId)?.abort !== outerAbort) {
        return { reply, terminal: sawTerminal, terminalRun };
      }

      if (sawTerminal) {
        resetDrainStop();
      } else {
        resetIdleTimer();
      }

      if (event.kind === 'blackboard') {
        activity.hadBlackboard = true;
        invokeBlackboard(runId, event.blackboard);
        continue;
      }
      if (event.kind === 'resource') {
        activity.hadResource = true;
        invokeListeners(runId, 'onResource');
        continue;
      }
      if (event.kind === 'subagent-resource') {
        activity.hadResource = true;
        activity.hadSubagent = true;
        invokeListeners(runId, 'onResource');
        invokeListeners(runId, 'onSubagentChange');
        continue;
      }

      const folded = foldRunEvent(reply, event, opts.fallbackStartedAt);
      reply = folded.reply;

      if (event.kind === 'frame') {
        if (!shouldBatchFrame(event.frame) || folded.changed) {
          putEntry(runId, {
            runId,
            reply,
            phase: 'live',
            drained: false,
            failed: false,
            group,
          });
        }
        if (folded.nonSystemInterrupt) invokeListeners(runId, 'onStateChange');
      } else if (event.kind === 'run-state') {
        putEntry(runId, {
          runId,
          reply,
          phase: 'live',
          drained: false,
          failed: false,
          group,
        });
        if (folded.nonSystemInterrupt || event.run.state === 'cancel_requested') {
          invokeListeners(runId, 'onStateChange');
          if (folded.nonSystemInterrupt && !reply.approval) {
            void runApi
              .interrupts(runId, 'pending', outerAbort.signal)
              .then((items) => {
                if (
                  outerAbort.signal.aborted ||
                  controllers.get(runId)?.abort !== outerAbort ||
                  !items[0]
                ) {
                  return;
                }
                const approval = approvalFromInterrupt(items[0]);
                if (!approval) return;
                const latest = getObservation(runId);
                if (!latest || latest.reply.approval?.id === approval.id) return;
                putEntry(runId, { ...latest, reply: { ...latest.reply, approval } });
              })
              .catch(() => undefined);
          }
        }
        if (folded.terminalRun) terminalRun = folded.terminalRun;
      } else if (event.kind === 'subagent-state') {
        activity.hadSubagent = true;
        putEntry(runId, {
          runId,
          reply,
          phase: 'live',
          drained: false,
          failed: false,
          group,
        });
        invokeListeners(runId, 'onSubagentChange');
        if (terminalStates.has(event.run.state)) {
          activity.hadResource = true;
          invokeListeners(runId, 'onResource');
        }
      } else if (event.kind === 'subagent-frame') {
        activity.hadSubagent = true;
        if (folded.changed) {
          putEntry(runId, {
            runId,
            reply,
            phase: 'live',
            drained: false,
            failed: false,
            group,
          });
        }
      }

      if (folded.terminal) {
        sawTerminal = true;
        clearIdleTimer();
        resetDrainStop();
      }
    }
  } catch (err) {
    if (drainAbort.signal.aborted && !outerAbort.signal.aborted && sawTerminal && !timedOut) {
      // 终态排空静默超时，视为已完成（保留已收到的尾帧）
    } else if (timedOut && !outerAbort.signal.aborted) {
      throw new Error('运行过程回放超时', { cause: err });
    } else {
      throw err;
    }
  } finally {
    clearIdleTimer();
    if (drainTimer !== undefined) clearTimeout(drainTimer);
  }

  if (terminalRun) {
    reply = mergeRunMeta(reply, terminalRun, opts.fallbackStartedAt);
  }
  return { reply, terminal: sawTerminal, terminalRun };
}

async function runLoop(
  runId: string,
  abort: AbortController,
  initialReply: Reply,
  opts: ObserveOptions,
  startedFromZeroInit: boolean,
) {
  const includeChildren = opts.includeChildren ?? true;
  const group = opts.group;
  let reply = initialReply;
  let startedFromZero = startedFromZeroInit;
  let consecutiveErrors = 0;
  const activity: RunActivity = {
    hadResource: false,
    hadSubagent: false,
    hadBlackboard: false,
  };

  const markFullActivity = () => {
    activity.hadResource = true;
    activity.hadSubagent = true;
    activity.hadBlackboard = true;
  };

  const settle = async (finalReply: Reply, drained: boolean, failed: boolean) => {
    if (controllers.get(runId)?.abort !== abort) return;
    putEntry(runId, {
      runId,
      reply: finalReply,
      phase: 'settling',
      drained,
      failed,
      group,
    });
    batcher.flush();
    releaseController(runId, abort);
    await invokeFinish(runId, {
      drained,
      failed,
      state: finalReply.state,
      ...activity,
    });
    if (
      opts.bind?.unbindOnSettle &&
      useRunObservations.getState().bindings[opts.bind.key]?.runId === runId
    ) {
      unbind(opts.bind.key);
    }
    if (!controllers.has(runId)) {
      listeners.delete(runId);
      putEntry(runId, {
        runId,
        reply: finalReply,
        phase: 'settled',
        drained,
        failed,
        group,
      });
      batcher.flush();
    }
  };

  const makeDrainController = () => {
    const drainAbort = new AbortController();
    const onOuterAbort = () => drainAbort.abort();
    abort.signal.addEventListener('abort', onOuterAbort, { once: true });
    return {
      drainAbort,
      cleanup: () => abort.signal.removeEventListener('abort', onOuterAbort),
    };
  };

  if (opts.initialStream) {
    putEntry(runId, { runId, reply, phase: 'live', drained: false, failed: false, group });
    if (opts.initialStream.after <= reply.cursor) {
      const { drainAbort, cleanup } = makeDrainController();
      let streamError = false;
      try {
        const res = await consumeStream(
          runId,
          reply,
          opts.initialStream.events,
          abort,
          drainAbort,
          opts,
          activity,
          group,
        );
        reply = res.reply;
        if (res.terminal) {
          await settle(reply, startedFromZero, false);
          return;
        }
      } catch (error) {
        if (abort.signal.aborted || controllers.get(runId)?.abort !== abort) return;
        if (error instanceof ApiError && DENIED_STATUSES.has(error.status)) {
          await settle(reply, false, true);
          return;
        }
        streamError = true;
        console.error('运行初始事件流中断，稍后通过观察流续传', error);
      } finally {
        cleanup();
      }
      if (abort.signal.aborted || controllers.get(runId)?.abort !== abort) return;
      // 初始流中断后进入重连路径，期间可能遗漏非持久化的 resource/blackboard 通知
      markFullActivity();
      if (streamError) {
        await sleepWithAbort(RECONNECT_DELAY_MS, abort.signal);
        if (abort.signal.aborted || controllers.get(runId)?.abort !== abort) return;
      }
    }
  } else {
    // 非 initialStream（页面刷新/断线重连/审批续观）：可能在接入前已产出文件、子成员或黑板更新
    markFullActivity();
  }

  while (!abort.signal.aborted && controllers.get(runId)?.abort === abort) {
    let hadError = false;
    let isTerminalReplay = false;
    const attemptStart = Date.now();
    try {
      const hydrated = await hydrateRunSnapshot(runId, reply, abort.signal, {
        includeChildren,
        fallbackStartedAt: opts.fallbackStartedAt,
      });
      if (abort.signal.aborted || controllers.get(runId)?.abort !== abort) return;
      reply = hydrated.reply;

      if (terminalStates.has(hydrated.run.state)) {
        const existingDrained = Boolean(getObservation(runId)?.drained);
        if ((opts.replay || reply.cursor > 0) && !existingDrained) {
          isTerminalReplay = true;
          const after = opts.replay && !startedFromZero ? 0 : reply.cursor;
          if (after === 0) startedFromZero = true;
          putEntry(runId, { runId, reply, phase: 'live', drained: false, failed: false, group });
          const { drainAbort, cleanup } = makeDrainController();
          let res: { reply: Reply; terminal: boolean };
          try {
            // 已终态回放只拉取主运行自身事件流：子运行列表已由 hydrateRunSnapshot 拉齐，
            // 避免多路复用把几十个已结束 AI员工的全量历史帧一并灌入导致后端 Redis 超时与前端卡顿。
            res = await consumeStream(
              runId,
              reply,
              runApi.observe(runId, after, drainAbort.signal, false),
              abort,
              drainAbort,
              opts,
              activity,
              group,
              REPLAY_IDLE_TIMEOUT_MS,
            );
            reply = mergeRunMeta(res.reply, hydrated.run, opts.fallbackStartedAt);
          } finally {
            cleanup();
          }
          if (!res.terminal) {
            throw new Error('运行过程事件流提前中断');
          }
          await settle(reply, startedFromZero, false);
          return;
        }
        await settle(reply, existingDrained, false);
        return;
      }

      putEntry(runId, { runId, reply, phase: 'live', drained: false, failed: false, group });
      const { drainAbort, cleanup } = makeDrainController();
      let res: { reply: Reply; terminal: boolean };
      try {
        res = await consumeStream(
          runId,
          reply,
          runApi.observe(runId, reply.cursor, drainAbort.signal, includeChildren),
          abort,
          drainAbort,
          opts,
          activity,
          group,
        );
      } finally {
        cleanup();
      }
      reply = res.reply;
      if (res.terminal) {
        await settle(reply, startedFromZero, false);
        return;
      }
    } catch (error) {
      if (abort.signal.aborted || controllers.get(runId)?.abort !== abort) return;
      if (error instanceof ApiError && DENIED_STATUSES.has(error.status)) {
        await settle(reply, false, true);
        return;
      }
      if (error instanceof ApiError && error.status === 400) {
        reply = emptyReply(runId);
        startedFromZero = true;
      } else {
        hadError = true;
        console.error('运行事件流中断，稍后重连', error);
      }
    }

    if (abort.signal.aborted || controllers.get(runId)?.abort !== abort) return;
    if (!hadError && Date.now() - attemptStart >= 5_000) {
      consecutiveErrors = 0;
    } else {
      consecutiveErrors += 1;
      const maxErrors = isTerminalReplay ? MAX_REPLAY_ERRORS : MAX_STREAM_ERRORS;
      if (consecutiveErrors > maxErrors) {
        await settle(reply, false, true);
        return;
      }
    }
    await sleepWithAbort(RECONNECT_DELAY_MS, abort.signal);
  }
}

export function observeRun(runId: string, options: ObserveOptions = {}): () => void {
  if (!runId) return () => undefined;

  const active = controllers.get(runId);
  if (active && !options.initialStream) {
    if (options.bind) setBinding(options.bind.key, runId, options.bind.scope);
    if (options.priority) active.priority = true;
    return options.callbacks
      ? subscribeRun(runId, options.callbacks, options.bind?.key)
      : () => undefined;
  }
  if (active && options.initialStream) {
    controllers.delete(runId);
    active.abort.abort();
  }

  const existing = getObservation(runId);
  if (existing?.phase === 'settled' && (!options.replay || existing.drained || existing.failed)) {
    return () => undefined;
  }

  if (!enforceCaps(options)) {
    return () => undefined;
  }

  const unsub = options.callbacks
    ? subscribeRun(runId, options.callbacks, options.bind?.key)
    : () => undefined;
  if (options.bind) {
    setBinding(options.bind.key, runId, options.bind.scope);
  }

  const abort = new AbortController();
  controllers.set(runId, {
    abort,
    group: options.group,
    priority: Boolean(options.priority),
    startedAt: Date.now(),
    bindKey: options.bind?.key,
  });

  const baseReply: Reply =
    options.initialReply ??
    (existing
      ? { ...existing.reply, startedAt: existing.reply.startedAt ?? options.fallbackStartedAt }
      : { ...emptyReply(runId), startedAt: options.fallbackStartedAt });
  const startedFromZero =
    baseReply.cursor === 0 && (!options.initialStream || options.initialStream.after === 0);

  void runLoop(runId, abort, baseReply, options, startedFromZero);
  return unsub;
}

export function useRunObservation(runId: string | undefined | null): RunObservation | undefined {
  return useRunObservations((s) => (runId ? s.entries[runId] : undefined));
}

export function useBoundReply<T = Reply | undefined>(
  key: string | undefined,
  selector?: (reply: Reply | undefined) => T,
): T {
  return useRunObservations((s) => {
    const reply = key ? replyOfBinding(s, key) : undefined;
    return selector ? selector(reply) : (reply as T);
  });
}

/** 按需回放已结束运行的完整 Reply（直接复用同一 runId 的观测条目，活跃跟随结束后零请求命中）。 */
export function useRunReplay(runId: string, enabled: boolean) {
  const entry = useRunObservation(runId);
  useEffect(() => {
    if (!enabled || !runId) return;
    observeRun(runId, { replay: true, priority: true, group: 'replay' });
  }, [enabled, runId]);

  const refetch = useCallback(() => {
    if (!runId) return;
    stopRun(runId, { keepEntry: false });
    observeRun(runId, { replay: true, priority: true, group: 'replay' });
  }, [runId]);

  const data = entry && entry.phase === 'settled' && entry.drained ? entry.reply : undefined;
  const isError = Boolean(entry?.failed);
  const isPending = Boolean(enabled && !data && !isError);
  return { data, isPending, isError, refetch };
}
