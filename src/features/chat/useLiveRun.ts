import { useCallback, useEffect } from 'react';
import { runApi, type SessionRef } from '@/api/chat';
import { dropRun, liveRunOf, submitting, trackRun } from './liveRuns';
import { emptyReply } from './reply';
import { useChatCache } from './queries';
import { resumeRun, submitMessage, type ApprovalDecision, type ChatInput } from './submit';

/**
 * 当前会话的运行操作：提交、审批与停止。实时回复不经过这里，由正在输出的气泡自行订阅（useLiveReply）。
 * 页面打开时若最后一轮尚未结束（含等待审批）且未在跟随，从头回放并跟随；
 * 运行结束后刷新公开历史并清空实时状态（跟随在后台进行，见 liveRuns）。
 * 返回的操作引用稳定（读取最新状态而不是闭包），便于下发给消息气泡。
 */
export function useLiveRun(session: SessionRef | undefined, activeRunId?: string) {
  const cache = useChatCache();
  const agentId = session?.agent_id;
  const sessionId = session?.id;

  const finish = useCallback(
    () =>
      sessionId
        ? Promise.all([cache.refreshSession(sessionId), cache.refreshConversations()])
        : Promise.resolve(),
    [cache, sessionId],
  );

  useEffect(() => {
    if (!sessionId || !activeRunId || liveRunOf(sessionId)?.runId === activeRunId) return;
    trackRun(
      sessionId,
      emptyReply(activeRunId),
      (cursor, signal) => runApi.observe(activeRunId, cursor, signal),
      finish,
    );
  }, [activeRunId, sessionId, finish]);

  const send = useCallback(
    (input: ChatInput) => {
      if (!agentId || !sessionId) return Promise.resolve();
      return submitting(sessionId, async () => {
        const stream = await submitMessage({ agent_id: agentId, id: sessionId }, input, {
          known: cache.thread(sessionId),
        });
        // 在解除“提交中”之前开始跟随，会话始终处于忙碌状态
        void trackRun(sessionId, emptyReply(stream.runId), () => stream.frames, finish);
        // 新提问已保存：刷新历史以显示这一轮，刷新会话列表以更新版本与排序。
        // 提交已被接受，不必等刷新完成（输入框据此立即清空）
        void Promise.all([cache.refreshSession(sessionId), cache.refreshConversations()]);
      });
    },
    [agentId, sessionId, cache, finish],
  );

  const decide = useCallback(
    async (decision: ApprovalDecision) => {
      if (!agentId || !sessionId) return;
      const current = liveRunOf(sessionId);
      if (!current?.approval) return;
      const ref = { agent_id: agentId, id: sessionId };
      const stream = await resumeRun(ref, current.approval.id, decision);
      trackRun(sessionId, current, () => stream.frames, finish);
    },
    [agentId, sessionId, finish],
  );

  const cancel = useCallback(async () => {
    if (!sessionId) return;
    const current = liveRunOf(sessionId);
    if (!current) return;
    await runApi.cancel(current.runId);
    // 等待审批时没有在读的事件流，取消结果从历史读取
    if (current.state === 'waiting_for_approval') {
      await finish();
      dropRun(sessionId);
    }
  }, [sessionId, finish]);

  return { send, decide, cancel };
}
