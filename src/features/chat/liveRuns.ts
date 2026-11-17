import { create } from 'zustand';
import { runApi, type RunFrame } from '@/api/chat';
import { applyFrame, endsStream, type Reply } from './reply';

const RECONNECT_DELAY = 1500;

const sleep = (ms: number) => new Promise((resolve) => setTimeout(resolve, ms));

/** 从游标之后读取事件；首次提交直接读 POST 返回的流，断线后改为观察流续传。 */
export type FrameSource = (cursor: number, signal: AbortSignal) => AsyncIterable<RunFrame>;

/**
 * 各会话正在进行的运行（按会话 ID）。跟随不依赖页面：切换到其他对话后仍在后台读到结束，
 * 会话列表据此显示进行中状态，切回时直接接着显示。等待审批时保留，以展示审批卡片。
 */
export const useLiveRuns = create<{ runs: Record<string, Reply> }>(() => ({ runs: {} }));

const controllers = new Map<string, AbortController>();

/**
 * 事件先合并在内存里，每个动画帧最多发布一次：模型每秒上百个 token、
 * 刷新页面时回放上千个事件，界面都只按帧率更新。
 */
const pending = new Map<string, Reply | undefined>();
let scheduled = 0;

function flush() {
  scheduled = 0;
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

function put(sessionId: string, reply?: Reply) {
  pending.set(sessionId, reply);
  scheduled ||= requestAnimationFrame(flush);
}

/** 最新的实时状态（含尚未发布到界面的部分）。 */
export const liveRunOf = (sessionId: string) =>
  pending.has(sessionId) ? pending.get(sessionId) : useLiveRuns.getState().runs[sessionId];

/**
 * 订阅某一轮的实时回复。不是正在进行的那一轮时始终返回 undefined，
 * 因此流式输出时只有正在输出的那条回答重渲染，列表与其他气泡不受影响。
 */
export const useLiveReply = (sessionId: string, runId: string) =>
  useLiveRuns((s) => (s.runs[sessionId]?.runId === runId ? s.runs[sessionId] : undefined));

/** 会话是否有正在进行的运行（含等待审批）。 */
export const useRunning = (sessionId: string) => useLiveRuns((s) => sessionId in s.runs);

/**
 * 跟随一次运行直到本次协议流结束：成功、取消、失败后调用 onFinish（刷新历史）并清除；
 * 因审批中断时保留实时状态。同一会话再次跟随会替换之前的读取。
 */
export async function trackRun(
  sessionId: string,
  initial: Reply,
  source: FrameSource,
  onFinish: () => Promise<unknown>,
) {
  controllers.get(sessionId)?.abort();
  const abort = new AbortController();
  controllers.set(sessionId, abort);
  let reply = initial;
  let read = source;
  put(sessionId, reply);

  for (;;) {
    try {
      for await (const frame of read(reply.cursor, abort.signal)) {
        reply = applyFrame(reply, frame);
        put(sessionId, reply);
        if (endsStream(frame)) {
          abort.abort();
          controllers.delete(sessionId);
          if (reply.state === 'waiting_for_approval') return;
          await onFinish();
          return put(sessionId);
        }
      }
    } catch (error) {
      if (abort.signal.aborted) return;
      console.error('运行事件流中断，稍后重连', error);
    }
    if (abort.signal.aborted) return;
    await sleep(RECONNECT_DELAY);
    read = (cursor, signal) => runApi.observe(initial.runId, cursor, signal);
  }
}

/** 不再跟随（如等待审批时被取消），结果从历史读取。 */
export function dropRun(sessionId: string) {
  controllers.get(sessionId)?.abort();
  controllers.delete(sessionId);
  put(sessionId);
}
