import { EventType, type AGUIEvent } from '@ag-ui/core';
import { useCallback, useEffect, useRef, useState } from 'react';
import { YPointAguiAdapter } from '@/api/agui';
import {
  runApi,
  sessionApi,
  terminalStates,
  type RunInput,
  type RunState,
  type SessionRef,
} from '@/api/chat';
import { applyEvent, emptyReply, type Reply } from './reply';
import { useChatCache } from './queries';

const RECONNECT_DELAY = 1500;

const sleep = (ms: number) => new Promise((resolve) => setTimeout(resolve, ms));

/** 调试开关：localStorage['nashu.debugStream'] = '1' 时逐条打印事件流。 */
const debugStream = () => {
  try {
    return localStorage.getItem('nashu.debugStream') === '1';
  } catch {
    return false;
  }
};

/**
 * 跟随会话中正在进行的运行：订阅 y-point 事件流，经适配层转为 AG-UI 事件后更新回复，断线按游标续传；
 * 终态后刷新历史消息并清空实时状态（事件仅作预览，历史消息才是准确结果）。
 */
export function useLiveRun(session?: SessionRef) {
  const cache = useChatCache();
  const [live, setLive] = useState<Reply>();
  const controller = useRef<AbortController>(null);
  const agentId = session?.agent_id;
  const sessionId = session?.id;

  const follow = useCallback(
    async (runId: string, state: RunState) => {
      controller.current?.abort();
      const abort = new AbortController();
      controller.current = abort;
      const adapter = new YPointAguiAdapter(sessionId ?? '', runId);
      let reply = emptyReply(runId, state);
      let cursor = 0;
      setLive(reply);

      while (!abort.signal.aborted && !terminalStates.has(reply.state)) {
        try {
          for await (const event of runApi.events(runId, cursor, abort.signal)) {
            if (event.sequence <= cursor) continue;
            cursor = event.sequence;
            const previous = reply.state;
            const events = adapter.translate(event);
            reply = events.reduce(applyEvent, reply);
            if (debugStream())
              console.debug('[stream]', event, events, {
                state: reply.state,
                reasoning: reply.reasoning.length,
                content: reply.content.length,
              });
            setLive(reply);
            if (reply.state !== previous) reply = await withApproval(reply);
            if (events.some(isToolEvent)) reply = await withCalls(reply);
            setLive(reply);
          }
        } catch (error) {
          if (abort.signal.aborted) return;
          console.error('运行事件流中断，稍后重连', error);
        }
        if (!terminalStates.has(reply.state)) await sleep(RECONNECT_DELAY);
      }
      if (abort.signal.aborted || !sessionId) return;
      await Promise.all([cache.refreshSession(sessionId), cache.refreshConversations()]);
      setLive(undefined);
    },
    [cache, sessionId],
  );

  useEffect(() => {
    if (agentId === undefined || !sessionId) return;
    let cancelled = false;
    sessionApi.latestRun({ agent_id: agentId, id: sessionId }).then((run) => {
      if (!cancelled && run && !terminalStates.has(run.state)) follow(run.id, run.state);
    });
    return () => {
      cancelled = true;
      controller.current?.abort();
      setLive(undefined);
    };
  }, [agentId, sessionId, follow]);

  const start = async (input: RunInput) => {
    const run = await sessionApi.startRun(session!, input);
    await cache.refreshSession(session!.id);
    follow(run.id, run.state);
  };

  const decide = async (decision: 'approve' | 'reject') => {
    if (!live?.approval) return;
    await runApi.decide(live.runId, live.approval.id, decision);
    setLive({ ...live, approval: undefined });
  };

  const cancel = () => live && runApi.cancel(live.runId);

  return { live, start, decide, cancel };
}

const isToolEvent = (event: AGUIEvent) =>
  event.type === EventType.TOOL_CALL_START || event.type === EventType.TOOL_CALL_END;

/** 用服务端调用记录替换事件推断的调用列表（失败时保留推断结果）。 */
async function withCalls(reply: Reply): Promise<Reply> {
  const calls = await runApi.calls(reply.runId).catch(() => undefined);
  return calls ? { ...reply, calls } : reply;
}

async function withApproval(reply: Reply): Promise<Reply> {
  if (reply.state !== 'waiting_for_approval') return { ...reply, approval: undefined };
  const approval = await runApi.approval(reply.runId).catch(() => undefined);
  return { ...reply, approval: approval?.state === 'pending' ? approval : undefined };
}
