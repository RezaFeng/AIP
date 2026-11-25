import { useCallback, useEffect } from 'react';
import { toast } from 'sonner';
import { runApi, terminalStates, type RunState, type SessionRef } from '@/api/chat';
import { dropRun, isTrackingRun, liveRunOf, observeRun, submitting, trackRun } from './liveRuns';
import { useChatCache } from './queries';
import { emptyReply } from './reply';
import { resumeRun, submitMessage, type ApprovalDecision, type ChatInput } from './submit';

const TERMINAL_TOASTS: Partial<Record<RunState, string>> = {
  timed_out: '审批已超时，本轮已结束',
  cancelled: '本轮已停止',
  completed: '本轮已完成',
  failed: '本轮运行已失败',
};

/**
 * 当前会话的运行操作：提交、审批与停止。实时回复由正在输出的气泡与实时运行状态订阅。
 * 页面打开时若最后一轮尚未结束（含等待审批）且未在跟踪，先从快照完整恢复至最新状态再跟随；
 * 运行结束后刷新公开历史并清空实时状态。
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
    if (!sessionId || !activeRunId || isTrackingRun(sessionId, activeRunId)) return;
    void observeRun(sessionId, activeRunId, finish);
  }, [activeRunId, sessionId, finish]);

  const send = useCallback(
    (input: ChatInput) => {
      if (!agentId || !sessionId) return Promise.resolve();
      return submitting(sessionId, async () => {
        const stream = await submitMessage({ agent_id: agentId, id: sessionId }, input, {
          known: cache.thread(sessionId),
        });
        // 在解除“提交中”之前开始跟随，会话始终处于忙碌状态
        void trackRun(sessionId, emptyReply(stream.runId), stream, finish);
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
      try {
        const stream = await resumeRun(ref, current.approval.id, decision);
        void trackRun(sessionId, current, stream, finish);
      } catch (error) {
        const latest = await runApi.get(current.runId).catch(() => null);
        if (latest && terminalStates.has(latest.state)) {
          await finish();
          dropRun(sessionId);
          toast.info(TERMINAL_TOASTS[latest.state] ?? '本轮已结束');
          return;
        }
        if (latest) {
          void observeRun(sessionId, current.runId, finish);
          toast.info('审批状态已更新，已同步最新进度');
          return;
        }
        toast.error(error instanceof Error ? error.message : '审批提交失败，请重试');
      }
    },
    [agentId, sessionId, finish],
  );

  const cancel = useCallback(async () => {
    if (!sessionId) return;
    const current = liveRunOf(sessionId);
    if (!current) return;
    try {
      const updated = await runApi.cancel(current.runId);
      if (terminalStates.has(updated.state)) {
        await finish();
        dropRun(sessionId);
      }
    } catch (error) {
      const latest = await runApi.get(current.runId).catch(() => null);
      if (latest && terminalStates.has(latest.state)) {
        await finish();
        dropRun(sessionId);
        return;
      }
      toast.error(error instanceof Error ? error.message : '停止运行失败');
    }
  }, [sessionId, finish]);

  return { send, decide, cancel };
}
