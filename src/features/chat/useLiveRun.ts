import { useCallback, useEffect, useRef, useState } from 'react';
import { runApi, type RunFrame, type SessionRef } from '@/api/chat';
import { applyFrame, emptyReply, endsStream, type Reply } from './reply';
import { useChatCache } from './queries';
import { resumeRun, submitMessage, type ChatInput } from './submit';

const RECONNECT_DELAY = 1500;

const sleep = (ms: number) => new Promise((resolve) => setTimeout(resolve, ms));

/** 从游标之后读取事件；首次提交直接读 POST 返回的流，断线后改为观察流续传。 */
type FrameSource = (cursor: number, signal: AbortSignal) => AsyncIterable<RunFrame>;

/**
 * 正在进行的运行：实时回复，以及提交、审批与停止。
 * 页面打开时若最后一轮尚未结束（含等待审批），从头回放并跟随；
 * 本次协议流结束后刷新公开历史并清空实时状态，等待审批时保留以展示审批卡片。
 */
export function useLiveRun(session: SessionRef, activeRunId?: string) {
  const cache = useChatCache();
  const [live, setLive] = useState<Reply>();
  const tracking = useRef<{ runId: string; abort: AbortController }>(null);

  const finish = useCallback(async () => {
    tracking.current = null;
    await Promise.all([cache.refreshSession(session.id), cache.refreshConversations()]);
    setLive(undefined);
  }, [cache, session.id]);

  const track = useCallback(
    async (initial: Reply, source: FrameSource) => {
      tracking.current?.abort.abort();
      const abort = new AbortController();
      tracking.current = { runId: initial.runId, abort };
      let reply = initial;
      let read = source;
      setLive(reply);

      for (;;) {
        try {
          for await (const frame of read(reply.cursor, abort.signal)) {
            reply = applyFrame(reply, frame);
            setLive(reply);
            if (endsStream(frame)) {
              abort.abort();
              if (reply.state !== 'waiting_for_approval') await finish();
              return;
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
    },
    [finish],
  );

  useEffect(() => {
    if (!activeRunId || tracking.current?.runId === activeRunId) return;
    track(emptyReply(activeRunId), (cursor, signal) => runApi.observe(activeRunId, cursor, signal));
  }, [activeRunId, track]);

  useEffect(
    () => () => {
      tracking.current?.abort.abort();
      tracking.current = null;
    },
    [],
  );

  const send = async (input: ChatInput) => {
    const stream = await submitMessage(session, input);
    track(emptyReply(stream.runId), () => stream.frames);
    // 新提问已保存，刷新历史以显示这一轮
    await cache.refreshSession(session.id);
  };

  const decide = async (decision: 'approve' | 'reject') => {
    if (!live?.approval) return;
    const stream = await resumeRun(session, live.approval.id, decision);
    track(live, () => stream.frames);
  };

  const cancel = async () => {
    if (!live) return;
    await runApi.cancel(live.runId);
    // 等待审批时没有在读的事件流，取消结果从历史读取
    if (live.state === 'waiting_for_approval') await finish();
  };

  return { live, send, decide, cancel };
}
