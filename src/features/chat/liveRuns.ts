import { create } from 'zustand';
import {
  runApi,
  terminalStates,
  type RunSnapshot,
  type RunStream,
  type RunSummary,
} from '@/api/chat';
import { ApiError } from '@/api/client';
import {
  applyFrame,
  applyRunState,
  emptyReply,
  isDelta,
  isTerminalFrame,
  type Reply,
} from './reply';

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
 * 各会话正在进行的运行（按会话 ID）。跟随不依赖页面：切换到其他对话后仍在后台读到结束，
 * 会话列表据此显示进行中状态，切回时直接接着显示。等待审批时保留审批卡片并持续观察状态变更。
 * submitting 为正在提交的会话；hydrating 为大刷新后快照水合中的会话（期间不闪回空白状态）。
 */
export const useLiveRuns = create<{
  runs: Record<string, Reply>;
  submitting: Record<string, true>;
  hydrating: Record<string, true>;
}>(() => ({ runs: {}, submitting: {}, hydrating: {} }));

const controllers = new Map<string, AbortController>();
const activeRunIds = new Map<string, string>();

/**
 * 事件先合并在内存里再发布：逐字增量每 DELTA_INTERVAL 毫秒最多发布一次；
 * 状态变化（开始、调用能力、结束、审批等）在下一帧发布，保证及时。
 */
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

/** 最新的实时状态（含尚未发布到界面的部分）。 */
export const liveRunOf = (sessionId: string) =>
  pending.has(sessionId) ? pending.get(sessionId) : useLiveRuns.getState().runs[sessionId];

/** 该会话的指定运行是否已在跟踪（水合中或跟随中）。 */
export const isTrackingRun = (sessionId: string, runId: string) =>
  activeRunIds.get(sessionId) === runId && controllers.has(sessionId);

/** 会话是否忙碌：正在提交、正在快照水合，或有正在进行的运行（含等待审批）。 */
export const useRunning = (sessionId?: string) =>
  useLiveRuns((s) =>
    Boolean(
      sessionId && (sessionId in s.runs || sessionId in s.submitting || sessionId in s.hydrating),
    ),
  );

/** 同 useRunning，供事件回调中读取最新状态。 */
export const isBusy = (sessionId: string) => {
  const s = useLiveRuns.getState();
  return Boolean(liveRunOf(sessionId)) || sessionId in s.submitting || sessionId in s.hydrating;
};

/**
 * 提交新消息：要先读取历史再开始运行，期间会话同样视为忙碌，
 * 从输入框、重新发送或编辑问题再次提交都会被拒绝。
 */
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

/** 分页拉取权威快照并连续回放至目标游标或全部历史帧。 */
async function hydrateSnapshot(
  runId: string,
  initialReply: Reply,
  signal: AbortSignal,
  stopAtAfter?: number,
): Promise<{ reply: Reply; run: RunSummary }> {
  let reply = initialReply;
  let through: number | undefined;
  let snapshot: RunSnapshot;

  do {
    snapshot = await runApi.snapshot(runId, reply.cursor, through, signal);
    if (signal.aborted) return { reply, run: snapshot.run };
    through = snapshot.through;
    for (const frame of snapshot.events) {
      if (stopAtAfter !== undefined && frame.sequence > stopAtAfter) break;
      if (frame.sequence <= reply.cursor) continue;
      if (frame.sequence > reply.cursor + 1) break;
      reply = applyFrame(reply, frame);
    }
    if (stopAtAfter !== undefined && reply.cursor >= stopAtAfter) break;
    if (stopAtAfter !== undefined && !snapshot.has_more && reply.cursor < stopAtAfter) {
      throw new Error('审批恢复游标缺少历史事件');
    }
  } while (snapshot.has_more);

  // 前缀补齐（如审批恢复前的切片）不应用终态状态覆盖，完整水合时同步权威运行状态
  if (stopAtAfter === undefined) {
    reply = applyRunState(reply, snapshot.run);
  }
  return { reply, run: snapshot.run };
}

/** 持久观察循环：连接实时 SSE；断线或出现游标缺口时先通过快照自愈，终态则收尾退出。 */
async function followLive(
  sessionId: string,
  abort: AbortController,
  initialReply: Reply,
  onFinish: () => Promise<unknown>,
  needsInitialHydrate: boolean,
) {
  let reply = initialReply;
  let shouldHydrate = needsInitialHydrate;
  const runId = reply.runId;

  while (!abort.signal.aborted && controllers.get(sessionId) === abort) {
    try {
      if (shouldHydrate) {
        const hydrated = await hydrateSnapshot(runId, reply, abort.signal);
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

        if (event.kind === 'frame') {
          if (event.frame.sequence <= reply.cursor) continue;
          if (event.frame.sequence > reply.cursor + 1) {
            shouldHydrate = true;
            break;
          }
          reply = applyFrame(reply, event.frame);
          put(sessionId, reply, isDelta(event.frame));
          if (isTerminalFrame(event.frame)) {
            await onFinish();
            finishTracking(sessionId, abort);
            return;
          }
        } else if (event.kind === 'run-state') {
          reply = applyRunState(reply, event.run);
          put(sessionId, reply);
          if (terminalStates.has(event.run.state)) {
            await onFinish();
            finishTracking(sessionId, abort);
            return;
          }
        } else if (event.kind === 'resource') {
          void onFinish();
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
        // 游标与服务端不匹配时从零重拉快照修复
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

/**
 * 大刷新或状态异常后接入已有运行：先从快照完整恢复至最新状态与游标，
 * 若仍在运行或等待审批则继续持久观察（审批卡片期间亦持续监听超时或外部取消）。
 */
export async function observeRun(
  sessionId: string,
  runId: string,
  onFinish: () => Promise<unknown>,
) {
  const abort = beginTracking(sessionId, runId);
  setFlag('hydrating', sessionId, true);
  await followLive(sessionId, abort, emptyReply(runId), onFinish, true);
}

/**
 * 跟随一次新发起或审批恢复的 POST 事件流：
 * - 若为审批恢复且本地游标落后于 `stream.after`，先补齐前缀；
 * - 遇到终态帧则收尾刷新历史并清理；
 * - 若因审批中断或网络中断而结束，无缝切入持久观察，等待继续或超时/取消。
 */
export async function trackRun(
  sessionId: string,
  initial: Reply,
  stream: RunStream,
  onFinish: () => Promise<unknown>,
) {
  const abort = beginTracking(sessionId, stream.runId);
  setFlag('hydrating', sessionId, false);
  let reply = initial;
  put(sessionId, reply);

  let streamError = false;
  try {
    if (stream.after > reply.cursor) {
      const prefix = await hydrateSnapshot(stream.runId, reply, abort.signal, stream.after);
      if (abort.signal.aborted || controllers.get(sessionId) !== abort) return;
      reply = prefix.reply;
      put(sessionId, reply);
    }

    for await (const frame of stream.frames) {
      if (abort.signal.aborted || controllers.get(sessionId) !== abort) return;
      if (frame.sequence <= reply.cursor) continue;
      if (frame.sequence > reply.cursor + 1) {
        streamError = true;
        break;
      }
      reply = applyFrame(reply, frame);
      put(sessionId, reply, isDelta(frame));
      if (isTerminalFrame(frame)) {
        await onFinish();
        finishTracking(sessionId, abort);
        return;
      }
    }
  } catch (error) {
    if (abort.signal.aborted || controllers.get(sessionId) !== abort) return;
    streamError = true;
    console.error('运行事件流中断，稍后通过快照重连', error);
  }

  if (abort.signal.aborted || controllers.get(sessionId) !== abort) return;
  if (streamError) {
    await sleep(RECONNECT_DELAY, abort.signal);
    if (abort.signal.aborted || controllers.get(sessionId) !== abort) return;
  }
  await followLive(sessionId, abort, reply, onFinish, streamError);
}

/** 不再跟随（如已终态停止或错误清理），结果从历史读取。 */
export function dropRun(sessionId: string) {
  const current = controllers.get(sessionId);
  current?.abort();
  controllers.delete(sessionId);
  activeRunIds.delete(sessionId);
  setFlag('hydrating', sessionId, false);
  put(sessionId);
}
