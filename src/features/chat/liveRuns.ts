import { create } from 'zustand';
import {
  runApi,
  terminalStates,
  type BlackboardSnapshot,
  type InterruptKind,
  type RunStream,
  type RunStreamEvent,
  type RunSummary,
} from '@/api/chat';
import { ApiError } from '@/api/client';
import {
  applyFrame,
  applyRunState,
  applySubagentFrame,
  applySubagentState,
  approvalFromInterrupt,
  emptyReply,
  isDelta,
  isTerminalFrame,
  type Reply,
} from './reply';
import { isHumanInterrupt } from './subagentStatus';

const RECONNECT_DELAY = 1500;
const DENIED_STATUSES = new Set([401, 403, 404]);

const sleep = (ms: number, signal: AbortSignal) =>
  new Promise<void>((resolve) => {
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

/**
 * 各对话正在进行的运行（按对话 ID）。跟随不依赖页面：切换到其他对话后仍在后台读到结束，
 * 对话列表据此显示进行中状态，切回时直接接着显示。
 */
export const useLiveRuns = create<{
  runs: Record<string, Reply>;
  blackboards: Record<string, BlackboardSnapshot>;
  submitting: Record<string, true>;
  hydrating: Record<string, true>;
}>(() => ({ runs: {}, blackboards: {}, submitting: {}, hydrating: {} }));

export const useLiveBlackboard = (sessionId?: string) =>
  useLiveRuns((s) => (sessionId ? s.blackboards[sessionId] : undefined));

export function putLiveBlackboard(sessionId: string, blackboard: BlackboardSnapshot) {
  useLiveRuns.setState(({ blackboards }) => {
    const prev = blackboards[sessionId];
    if (prev && prev.fingerprint === blackboard.fingerprint) return {};
    return { blackboards: { ...blackboards, [sessionId]: blackboard } };
  });
}

const controllers = new Map<string, AbortController>();
const activeRunIds = new Map<string, string>();

const DELTA_INTERVAL = 50;
const pending = new Map<string, Reply | undefined>();
let nextFrame = 0;
let timer: ReturnType<typeof setTimeout> | undefined;

function flush() {
  cancelAnimationFrame(nextFrame);
  clearTimeout(timer);
  nextFrame = 0;
  timer = undefined;
  useLiveRuns.setState(({ runs }) => {
    const next = { ...runs };
    for (const [sessionId, reply] of pending) {
      if (reply) next[sessionId] = reply;
      else delete next[sessionId];
    }
    return { runs: next };
  });
  pending.clear();
}

function put(sessionId: string, reply?: Reply, delta = false) {
  pending.set(sessionId, reply);
  if (!delta) nextFrame ||= requestAnimationFrame(flush);
  else timer ??= setTimeout(flush, DELTA_INTERVAL);
}

const setFlag = (key: 'submitting' | 'hydrating', sessionId: string, on: boolean) =>
  useLiveRuns.setState((state) => {
    const next = { ...state[key] };
    if (on) next[sessionId] = true;
    else delete next[sessionId];
    return { [key]: next };
  });

export const liveRunOf = (sessionId: string) =>
  pending.has(sessionId) ? pending.get(sessionId) : useLiveRuns.getState().runs[sessionId];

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

function finishTracking(sessionId: string, abort: AbortController, keepRun = false) {
  if (controllers.get(sessionId) !== abort) return;
  abort.abort();
  controllers.delete(sessionId);
  activeRunIds.delete(sessionId);
  setFlag('hydrating', sessionId, false);
  if (!keepRun) put(sessionId);
}

/** 拉取服务端权威运行状态并同步中断与子代理状态（用于刷新页面或断线恢复）。 */
async function hydrateRun(
  runId: string,
  initialReply: Reply,
  signal: AbortSignal,
): Promise<{ reply: Reply; run: RunSummary }> {
  let reply = initialReply;
  const run = await runApi.get(runId, signal);
  if (signal.aborted) return { reply, run };

  reply = applyRunState(reply, run);
  // 挂起于人工中断（审批/提问/停滞告警）且尚未加载详情时，主动拉取 pending interrupt 补齐
  const effectiveInterruptKind =
    run.interrupt_kind ?? (run.active_interrupt_kind as InterruptKind | null) ?? null;
  if (isHumanInterrupt(run.state, effectiveInterruptKind) && !reply.approval) {
    const interrupts = await runApi.interrupts(runId, 'pending', signal).catch(() => []);
    if (!signal.aborted && interrupts[0]) {
      const approval = approvalFromInterrupt(interrupts[0]);
      if (approval) reply = { ...reply, approval };
    }
  }
  // 同步已派生的子代理运行状态
  const children = await runApi.children(runId, signal).catch(() => []);
  if (!signal.aborted) {
    for (const child of children) {
      reply = applySubagentState(reply, child);
    }
  }
  return { reply, run };
}

type StreamAction = 'continue' | 'terminal' | 'gap';

function handleStreamEvent(
  sessionId: string,
  reply: Reply,
  event: RunStreamEvent,
  onResource: () => void,
  onSubagentChange?: () => void,
  onBlackboard?: (blackboard: BlackboardSnapshot) => void,
): { reply: Reply; action: StreamAction } {
  if (event.kind === 'frame') {
    if (event.frame.sequence <= reply.cursor) return { reply, action: 'continue' };
    if (event.frame.sequence > reply.cursor + 1) return { reply, action: 'gap' };
    const next = applyFrame(reply, event.frame);
    put(sessionId, next, isDelta(event.frame));
    return { reply: next, action: isTerminalFrame(event.frame) ? 'terminal' : 'continue' };
  }
  if (event.kind === 'run-state') {
    const next = applyRunState(reply, event.run);
    put(sessionId, next);
    return { reply: next, action: terminalStates.has(event.run.state) ? 'terminal' : 'continue' };
  }
  if (event.kind === 'blackboard') {
    putLiveBlackboard(sessionId, event.blackboard);
    onBlackboard?.(event.blackboard);
    const next = { ...reply, blackboard: event.blackboard };
    put(sessionId, next);
    return { reply: next, action: 'continue' };
  }
  if (event.kind === 'subagent-state') {
    const next = applySubagentState(reply, event.run);
    put(sessionId, next);
    onSubagentChange?.();
    if (terminalStates.has(event.run.state)) {
      onResource();
    }
    return { reply: next, action: 'continue' };
  }
  if (event.kind === 'subagent-frame') {
    const next = applySubagentFrame(reply, event.runId, event.frame);
    put(sessionId, next, isDelta(event.frame));
    return { reply: next, action: 'continue' };
  }
  if (event.kind === 'resource') {
    onResource();
  } else if (event.kind === 'subagent-resource') {
    onResource();
    onSubagentChange?.();
  }
  return { reply, action: 'continue' };
}

async function followLive(
  sessionId: string,
  abort: AbortController,
  initialReply: Reply,
  onFinish: () => Promise<unknown>,
  needsInitialHydrate: boolean,
  onSubagentChange?: () => void,
  onBlackboard?: (blackboard: BlackboardSnapshot) => void,
) {
  let reply = initialReply;
  let shouldHydrate = needsInitialHydrate;
  const runId = reply.runId;

  while (!abort.signal.aborted && controllers.get(sessionId) === abort) {
    try {
      if (shouldHydrate) {
        const hydrated = await hydrateRun(runId, reply, abort.signal);
        if (abort.signal.aborted || controllers.get(sessionId) !== abort) return;
        reply = hydrated.reply;
        setFlag('hydrating', sessionId, false);

        if (terminalStates.has(hydrated.run.state)) {
          await onFinish();
          finishTracking(sessionId, abort);
          return;
        }
        put(sessionId, reply);
        shouldHydrate = false;
      }

      for await (const event of runApi.observe(runId, reply.cursor, abort.signal)) {
        if (abort.signal.aborted || controllers.get(sessionId) !== abort) return;
        const result = handleStreamEvent(
          sessionId,
          reply,
          event,
          () => void onFinish(),
          onSubagentChange,
          onBlackboard,
        );
        reply = result.reply;
        if (result.action === 'terminal') {
          await onFinish();
          finishTracking(sessionId, abort);
          return;
        }
        if (result.action === 'gap') {
          reply = emptyReply(runId);
          shouldHydrate = true;
          break;
        }
      }
    } catch (error) {
      if (abort.signal.aborted || controllers.get(sessionId) !== abort) return;
      if (error instanceof ApiError && DENIED_STATUSES.has(error.status)) {
        await onFinish();
        finishTracking(sessionId, abort);
        return;
      }
      if (error instanceof ApiError && error.status === 400) {
        reply = emptyReply(runId);
      } else {
        console.error('运行事件流中断，稍后重连', error);
      }
    }

    if (abort.signal.aborted || controllers.get(sessionId) !== abort) return;
    shouldHydrate = true;
    await sleep(RECONNECT_DELAY, abort.signal);
  }
}

export async function observeRun(
  sessionId: string,
  runId: string,
  onFinish: () => Promise<unknown>,
  onSubagentChange?: () => void,
  onBlackboard?: (blackboard: BlackboardSnapshot) => void,
) {
  const abort = beginTracking(sessionId, runId);
  setFlag('hydrating', sessionId, true);
  await followLive(
    sessionId,
    abort,
    emptyReply(runId),
    onFinish,
    true,
    onSubagentChange,
    onBlackboard,
  );
}

export async function trackRun(
  sessionId: string,
  initial: Reply,
  stream: RunStream,
  onFinish: () => Promise<unknown>,
  onSubagentChange?: () => void,
  onBlackboard?: (blackboard: BlackboardSnapshot) => void,
) {
  const abort = beginTracking(sessionId, stream.runId);
  setFlag('hydrating', sessionId, false);
  let reply = initial;
  put(sessionId, reply);

  let streamError = false;
  if (stream.after > reply.cursor) {
    // 幂等重放已有游标时直接从 after=0 完整观察，避免丢失前置事件
    await followLive(
      sessionId,
      abort,
      emptyReply(stream.runId),
      onFinish,
      true,
      onSubagentChange,
      onBlackboard,
    );
    return;
  }

  try {
    for await (const event of stream.events) {
      if (abort.signal.aborted || controllers.get(sessionId) !== abort) return;
      const result = handleStreamEvent(
        sessionId,
        reply,
        event,
        () => void onFinish(),
        onSubagentChange,
        onBlackboard,
      );
      reply = result.reply;
      if (result.action === 'terminal') {
        await onFinish();
        finishTracking(sessionId, abort);
        return;
      }
      if (result.action === 'gap') {
        reply = emptyReply(stream.runId);
        streamError = true;
        break;
      }
    }
  } catch (error) {
    if (abort.signal.aborted || controllers.get(sessionId) !== abort) return;
    streamError = true;
    console.error('运行事件流中断，稍后通过观察流重连', error);
  }

  if (abort.signal.aborted || controllers.get(sessionId) !== abort) return;
  if (streamError) {
    await sleep(RECONNECT_DELAY, abort.signal);
    if (abort.signal.aborted || controllers.get(sessionId) !== abort) return;
  }
  await followLive(sessionId, abort, reply, onFinish, streamError, onSubagentChange, onBlackboard);
}

export function dropRun(sessionId: string) {
  const current = controllers.get(sessionId);
  current?.abort();
  controllers.delete(sessionId);
  activeRunIds.delete(sessionId);
  setFlag('hydrating', sessionId, false);
  put(sessionId);
}
