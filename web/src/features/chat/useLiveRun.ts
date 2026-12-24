import { useCallback, useEffect, useRef } from 'react';
import { toast } from 'sonner';
import {
  runApi,
  sessionApi,
  terminalStates,
  type ArtifactAnnotationOut,
  type BlackboardSnapshot,
  type FileRef,
  type MentionedAgent,
  type RunState,
} from '@/api/chat';
import { ApiError } from '@/api/client';
import { createElapsedAnchor, emptyReply } from '@/features/agent-runtime/reply';
import { isSystemWaitInterrupt } from '@/features/agent-runtime/subagentStatus';
import {
  resolveInterrupt,
  submitMessage,
  submitMessageQueued,
  type ApprovalDecision,
  type ChatInput,
} from '@/features/agent-runtime/submit';
import {
  dropRun,
  isTrackingRun,
  liveRunOf,
  observeSessionRun,
  submitting,
  trackRun,
} from './liveRuns';
import { useChatCache } from './queries';

const TERMINAL_TOASTS: Partial<Record<RunState, string>> = {
  timed_out: '审批已超时，本轮已结束',
  cancelled: '本轮已停止',
  completed: '本轮已完成',
  failed: '本轮运行已失败',
};

/**
 * 当前对话的运行操作：V2 原生提交、排队追加、中断审批与停止。
 */
export function useLiveRun(
  sessionId: string | undefined,
  activeRunId?: string,
  onAfterFinish?: () => Promise<unknown>,
) {
  const cache = useChatCache();
  const onAfterFinishRef = useRef(onAfterFinish);
  useEffect(() => {
    onAfterFinishRef.current = onAfterFinish;
  }, [onAfterFinish]);

  const finish = useCallback(
    () =>
      sessionId
        ? Promise.all([
            cache.refreshSession(sessionId),
            cache.refreshConversations(),
            onAfterFinishRef.current?.(),
          ])
        : Promise.resolve(),
    [cache, sessionId],
  );

  const onResource = useCallback(() => {
    if (!sessionId) return;
    void cache.refreshFiles(sessionId);
    onAfterFinishRef.current?.();
  }, [cache, sessionId]);

  const onSubagentChange = useCallback(() => {
    if (sessionId) void cache.refreshSubagents(sessionId);
  }, [cache, sessionId]);

  const onBlackboard = useCallback(
    (snapshot: BlackboardSnapshot) => {
      if (sessionId) cache.putBlackboard(sessionId, snapshot);
    },
    [cache, sessionId],
  );

  useEffect(() => {
    if (!sessionId || !activeRunId || isTrackingRun(sessionId, activeRunId)) return;
    observeSessionRun(sessionId, activeRunId, {
      onFinish: finish,
      onResource,
      onSubagentChange,
      onBlackboard,
    });
  }, [activeRunId, sessionId, finish, onResource, onSubagentChange, onBlackboard]);

  const send = useCallback(
    (
      input: ChatInput,
      attachments?: FileRef[],
      mentionedAgents?: MentionedAgent[],
      annotationOuts?: ArtifactAnnotationOut[],
    ) => {
      if (!sessionId) return Promise.resolve();
      return submitting(sessionId, async () => {
        const active = liveRunOf(sessionId);
        const shouldQueue = Boolean(
          active &&
          !terminalStates.has(active.state) &&
          !isSystemWaitInterrupt(active.state, active.interruptKind),
        );

        if (shouldQueue) {
          try {
            await submitMessageQueued(sessionId, input, {
              expectedVersion: cache.sessionVersion(sessionId),
            });
          } catch (error) {
            if (error instanceof ApiError && (error.status === 409 || error.status === 412)) {
              void cache.refreshSession(sessionId);
            }
            throw error;
          }
          await Promise.all([cache.refreshSession(sessionId), cache.refreshConversations()]);
          toast.success('已加入排队，当前回答完成后自动开始');
          return;
        }

        const elapsedAnchor = createElapsedAnchor(0);
        let stream;
        try {
          stream = await submitMessage(sessionId, input, {
            expectedVersion: cache.sessionVersion(sessionId),
          });
        } catch (error) {
          if (error instanceof ApiError && (error.status === 409 || error.status === 412)) {
            void cache.refreshSession(sessionId);
          }
          throw error;
        }
        const directAgent =
          mentionedAgents?.length === 1
            ? { agentId: mentionedAgents[0].id, agentName: mentionedAgents[0].name }
            : {};
        cache.appendSubmittedTurn(sessionId, stream.runId, {
          content: input.text,
          attachments,
          annotations: annotationOuts,
          mentionedAgents,
          ...directAgent,
        });
        void trackRun(
          sessionId,
          { ...emptyReply(stream.runId), ...directAgent, elapsedAnchor },
          stream,
          {
            onFinish: finish,
            onResource,
            onSubagentChange,
            onBlackboard,
          },
        );
        void cache.refreshConversations();
      });
    },
    [sessionId, cache, finish, onResource, onSubagentChange, onBlackboard],
  );

  const decide = useCallback(
    async (decision: ApprovalDecision) => {
      if (!sessionId) return;
      const current = liveRunOf(sessionId);
      if (!current?.approval) return;
      try {
        await resolveInterrupt(current.runId, current.approval.id, decision);
        observeSessionRun(sessionId, current.runId, {
          onFinish: finish,
          onResource,
          onSubagentChange,
          onBlackboard,
        });
      } catch (error) {
        const latest = await runApi.get(current.runId).catch(() => null);
        if (latest && terminalStates.has(latest.state)) {
          await finish();
          dropRun(sessionId);
          toast.info(TERMINAL_TOASTS[latest.state] ?? '本轮已结束');
          return;
        }
        if (latest) {
          observeSessionRun(sessionId, current.runId, {
            onFinish: finish,
            onResource,
            onSubagentChange,
            onBlackboard,
          });
          toast.info('审批状态已更新，已同步最新进度');
          return;
        }
        toast.error(error instanceof Error ? error.message : '审批提交失败，请重试');
      }
    },
    [sessionId, finish, onResource, onSubagentChange, onBlackboard],
  );

  const cancel = useCallback(async () => {
    if (!sessionId) return;
    const current = liveRunOf(sessionId);
    if (!current) return;
    try {
      const result = await sessionApi.cancel(sessionId);
      if (result.active_cancelling_count === 0) {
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
