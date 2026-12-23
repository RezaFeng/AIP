import { create } from 'zustand';
import type { FileRef, RunStream } from '@/api/chat';
import { localTimeToServerMs } from '@/api/client';
import { emptyReply, type Reply } from '@/features/agent-runtime/reply';
import {
  isObserving,
  observeRun,
  useBoundReply,
  useRunObservations,
  type RunCallbacks,
} from '@/features/agent-runtime/runObserver';
import { registerLiveRunReset } from '@/features/agent-runtime/runStreamEngine';

const MAX_CONCURRENT_SUBAGENT_STREAMS = 2;

export interface SubagentOptimisticTurn {
  runId: string;
  text: string;
  attachments: FileRef[];
  createdAt: string;
}

export type SubagentLiveCallbacks = RunCallbacks;

/** 仅存放协作成员直聊的乐观消息占位；运行快照、批处理与 SSE 循环统一由 runObserver 托管。 */
export const useOptimisticSubagentTurns = create<{
  turns: Record<string, SubagentOptimisticTurn>;
}>(() => ({ turns: {} }));

registerLiveRunReset(() => {
  useOptimisticSubagentTurns.setState({ turns: {} });
});

export const threadBindingKey = (threadId: string) => `thread:${threadId}`;

const setOptimistic = (threadId: string, turn: SubagentOptimisticTurn) =>
  useOptimisticSubagentTurns.setState((s) => ({ turns: { ...s.turns, [threadId]: turn } }));

const clearOptimistic = (threadId: string, runId: string) =>
  useOptimisticSubagentTurns.setState((s) => {
    if (s.turns[threadId]?.runId !== runId) return s;
    const turns = { ...s.turns };
    delete turns[threadId];
    return { turns };
  });

export const isTrackingSubagentRun = (threadId: string, runId: string) =>
  useRunObservations.getState().bindings[threadBindingKey(threadId)]?.runId === runId &&
  isObserving(runId);

export function useThreadReply(threadId: string | undefined): Reply | undefined {
  return useBoundReply(threadId ? threadBindingKey(threadId) : undefined);
}

export const useSubagentOptimisticTurn = (threadId: string | undefined) =>
  useOptimisticSubagentTurns((s) => (threadId ? s.turns[threadId] : undefined));

/** 跟踪由用户在子智能体标签页发起的新一轮直聊流（跨标签页切换保持不断流、不丢字）。 */
export function trackSubagentRun(
  sessionId: string,
  threadId: string,
  stream: RunStream,
  optimisticTurn: SubagentOptimisticTurn,
  callbacks: SubagentLiveCallbacks,
) {
  setOptimistic(threadId, optimisticTurn);
  const startedAt = localTimeToServerMs(Date.parse(optimisticTurn.createdAt) || Date.now());
  observeRun(stream.runId, {
    group: 'subagent',
    maxInGroup: MAX_CONCURRENT_SUBAGENT_STREAMS,
    evictOldestInGroup: true,
    includeChildren: false,
    initialReply: { ...emptyReply(stream.runId), startedAt },
    initialStream: stream,
    bind: { key: threadBindingKey(threadId), scope: sessionId, unbindOnSettle: true },
    callbacks: {
      ...callbacks,
      onFinish: async () => {
        try {
          await callbacks.onFinish?.();
        } finally {
          clearOptimistic(threadId, stream.runId);
        }
      },
    },
  });
}

/** 观察并恢复已存在的运行中子智能体（用于页面刷新或打开后台脱钩运行中的子标签页）。 */
export function observeSubagentRun(
  sessionId: string,
  threadId: string,
  runId: string,
  callbacks: SubagentLiveCallbacks,
) {
  observeRun(runId, {
    group: 'subagent',
    maxInGroup: MAX_CONCURRENT_SUBAGENT_STREAMS,
    evictOldestInGroup: true,
    includeChildren: false,
    initialReply: emptyReply(runId),
    bind: { key: threadBindingKey(threadId), scope: sessionId, unbindOnSettle: true },
    callbacks,
  });
}
