import { useQuery, useQueryClient } from '@tanstack/react-query';
import { useMemo } from 'react';
import {
  sessionApi,
  type ArtifactAnnotationOut,
  type BlackboardSnapshot,
  type FileRef,
  type MentionedAgent,
  type Session,
  type SessionMessage,
  type SessionMessagesPage,
  type SessionRewindResult,
} from '@/api/chat';
import { buildTurnsFromMessages } from '@/features/agent-runtime/reply';
import {
  catalogKeys,
  createCallLabelResolver,
  useAvailableModels,
  useCallLabel,
  useChatAgents,
  useChatSkills,
  useConnectionCatalog,
  useDefaultAgent,
  useSessionModels,
} from '@/hooks/useCatalogQueries';

export {
  createCallLabelResolver,
  useAvailableModels,
  useCallLabel,
  useChatAgents,
  useChatSkills,
  useConnectionCatalog,
  useDefaultAgent,
  useSessionModels,
};

export const chatKeys = {
  ...catalogKeys,
  conversations: (archived: boolean, scope: 'unassigned' | 'all' = 'all') => [
    'conversations',
    archived,
    scope,
  ],
  session: (id: string) => ['session', id],
  messages: (id: string) => ['session-messages', id],
  blackboard: (id: string) => ['session-blackboard', id],
  files: (id: string) => ['session-files', id],
  subagents: (id: string) => ['session-subagents', id],
  subagentDetail: (sessionId: string, threadId: string) => [
    'session-subagent-detail',
    sessionId,
    threadId,
  ],
  models: catalogKeys.sessionModels,
};

/** 顶层统一对话列表，按更新时间倒序；scope='unassigned' 仅加载未归属项目的默认工作区对话。 */
export function useConversations(archived: boolean, scope: 'unassigned' | 'all' = 'all') {
  return useQuery({
    queryKey: chatKeys.conversations(archived, scope),
    queryFn: () =>
      sessionApi.list({ archived, unassigned: scope === 'unassigned' }).then((items) =>
        [...items].sort((a, b) => {
          if (a.updated_at === b.updated_at) return 0;
          return b.updated_at > a.updated_at ? 1 : -1;
        }),
      ),
  });
}

export function useSession(sessionId: string | undefined) {
  const client = useQueryClient();
  return useQuery({
    queryKey: chatKeys.session(sessionId ?? ''),
    enabled: Boolean(sessionId),
    queryFn: () => sessionApi.get(sessionId!),
    placeholderData: () => {
      if (!sessionId) return undefined;
      for (const [, list] of client.getQueriesData<Session[]>({
        queryKey: chatKeys.allConversations,
      })) {
        const hit = list?.find((item) => item.id === sessionId);
        if (hit) return hit;
      }
      return undefined;
    },
  });
}

/**
 * 对话历史轮次（来自 V2 原生 /sessions/{id}/messages）。
 * select 的结果经 React Query 结构共享：内容未变的轮次保持原引用，避免 Markdown 重复解析。
 */
export const useTurns = (sessionId: string | undefined) =>
  useQuery({
    queryKey: chatKeys.messages(sessionId ?? ''),
    enabled: Boolean(sessionId),
    queryFn: () => sessionApi.messages(sessionId!),
    select: (page) => buildTurnsFromMessages(page.items),
  });

export interface SessionBlackboardPollOptions {
  /** 主运行正在通过 SSE 实时推送黑板时关闭定时轮询，避免双通道重复查询。 */
  liveRunning?: boolean;
  /** 存在活跃子成员或右侧工作区正停留在协作成员/黑板抽屉时启用按需轮询。 */
  pollWhenIdle?: boolean;
}

/** 当前对话的统一结构化协作黑板快照；仅在无 SSE 实时流且有活跃外部协作或抽屉可见时每 5 秒按需刷新。 */
export const useSessionBlackboard = (
  sessionId: string | undefined,
  options?: SessionBlackboardPollOptions,
) =>
  useQuery({
    queryKey: chatKeys.blackboard(sessionId ?? ''),
    enabled: Boolean(sessionId),
    queryFn: ({ signal }) => sessionApi.blackboard(sessionId!, signal),
    refetchInterval: (query) => {
      if (options?.liveRunning) return false;
      const data = query.state.data;
      const hasPendingSnapshotWork =
        (data?.pending_inbox_count ?? 0) > 0 ||
        Boolean(
          data?.active_tasks?.some(
            (task) => task.status_kind !== 'completed' && task.status_kind !== 'failed',
          ),
        );
      return options?.pollWhenIdle || hasPendingSnapshotWork ? 5_000 : false;
    },
  });

/** 当前对话的统一文件总览（含所有子智能体交付物最新版与用户上传附件）。 */
export const useSessionFiles = (sessionId: string | undefined) =>
  useQuery({
    queryKey: chatKeys.files(sessionId ?? ''),
    enabled: Boolean(sessionId),
    queryFn: ({ signal }) => sessionApi.files(sessionId!, signal),
  });

/** 当前对话内的协作成员线程摘要列表。 */
export const useSessionSubagents = (sessionId: string | undefined) =>
  useQuery({
    queryKey: chatKeys.subagents(sessionId ?? ''),
    enabled: Boolean(sessionId),
    queryFn: ({ signal }) => sessionApi.subagents(sessionId!, signal),
  });

/** 单个协作成员线程的完整多轮过程与对话历史。 */
export const useSubagentDetail = (
  sessionId: string | undefined,
  threadId: string | undefined,
  enabled = true,
) =>
  useQuery({
    queryKey: chatKeys.subagentDetail(sessionId ?? '', threadId ?? ''),
    enabled: Boolean(sessionId && threadId && enabled),
    queryFn: ({ signal }) => sessionApi.subagentDetail(sessionId!, threadId!, signal),
  });

export function useChatCache() {
  const client = useQueryClient();
  return useMemo(
    () => ({
      refreshConversations: () => client.invalidateQueries({ queryKey: chatKeys.allConversations }),
      refreshSession: (id: string) =>
        Promise.all([
          client.invalidateQueries({ queryKey: chatKeys.session(id) }),
          client.invalidateQueries({ queryKey: chatKeys.messages(id) }),
          client.invalidateQueries({ queryKey: chatKeys.blackboard(id) }),
          client.invalidateQueries({ queryKey: chatKeys.files(id) }),
          client.invalidateQueries({ queryKey: chatKeys.subagents(id) }),
        ]),
      refreshTurnEnd: (
        id: string,
        opts?: { files?: boolean; subagents?: boolean; blackboard?: boolean },
      ) => {
        const tasks = [
          client.invalidateQueries({ queryKey: chatKeys.session(id) }),
          client.invalidateQueries({ queryKey: chatKeys.messages(id) }),
        ];
        if (opts?.blackboard) {
          tasks.push(client.invalidateQueries({ queryKey: chatKeys.blackboard(id) }));
        }
        if (opts?.files) {
          tasks.push(client.invalidateQueries({ queryKey: chatKeys.files(id) }));
        }
        if (opts?.subagents) {
          tasks.push(client.invalidateQueries({ queryKey: chatKeys.subagents(id) }));
        }
        return Promise.all(tasks);
      },
      refreshBlackboard: (id: string) =>
        client.invalidateQueries({ queryKey: chatKeys.blackboard(id) }),
      putBlackboard: (id: string, snapshot: BlackboardSnapshot) => {
        client.setQueryData<BlackboardSnapshot>(chatKeys.blackboard(id), (prev) =>
          prev && prev.fingerprint === snapshot.fingerprint ? prev : snapshot,
        );
      },
      refreshFiles: (id: string) => client.invalidateQueries({ queryKey: chatKeys.files(id) }),
      refreshSubagents: (id: string) =>
        client.invalidateQueries({ queryKey: chatKeys.subagents(id) }),
      refreshSubagentDetail: (sessionId: string, threadId: string) =>
        client.invalidateQueries({ queryKey: chatKeys.subagentDetail(sessionId, threadId) }),
      putSession: (session: Session) => {
        client.setQueryData(chatKeys.session(session.id), session);
        client.setQueryData<SessionMessagesPage>(chatKeys.messages(session.id), (prev) =>
          prev && session.version > prev.session_version
            ? { ...prev, session_version: session.version }
            : prev,
        );
      },
      /** 已有对话提交新轮次后立即写入乐观用户消息，确保实时流与气泡零延迟挂载。 */
      appendSubmittedTurn: (
        sessionId: string,
        runId: string,
        input: {
          content: string;
          attachments?: FileRef[];
          annotations?: ArtifactAnnotationOut[];
          mentionedAgents?: MentionedAgent[];
          agentId?: number | null;
          agentName?: string | null;
          startedAt?: number;
        },
      ) => {
        const nowIso = new Date().toISOString();
        const startedIso =
          input.startedAt !== undefined ? new Date(input.startedAt).toISOString() : nowIso;
        client.setQueryData<SessionMessagesPage>(chatKeys.messages(sessionId), (prev) => {
          if (!prev) return prev;
          if (prev.items.some((item) => item.run_id === runId && item.role === 'user')) {
            return prev;
          }
          const optimistic: SessionMessage = {
            id: `optimistic-${runId}`,
            run_id: runId,
            inherited: false,
            role: 'user',
            content: input.content,
            reasoning_content: '',
            partial_content: '',
            created_at: nowIso,
            run_started_at: startedIso,
            run_state: 'running',
            agent_id: input.agentId ?? null,
            agent_name: input.agentName ?? null,
            attachments: (input.attachments ?? []).map((file) => ({
              artifact_id: file.artifact_id,
              filename: file.filename,
              media_type: file.media_type,
              byte_size: file.byte_size,
              available: file.available,
              included_in_context: file.included_in_context ?? true,
            })),
            mentioned_agents: input.mentionedAgents ?? [],
            annotations: input.annotations ?? [],
            artifacts: [],
            subagents: [],
          };
          return {
            ...prev,
            items: [...prev.items, optimistic],
            session_version: prev.session_version + 1,
          };
        });
        client.setQueryData<Session>(chatKeys.session(sessionId), (prev) =>
          prev ? { ...prev, version: prev.version + 1, updated_at: nowIso } : prev,
        );
      },
      applyRewind: (result: SessionRewindResult) => {
        const { session } = result;
        const rewoundIds = new Set(result.rewound_run_ids ?? []);
        client.setQueryData(chatKeys.session(session.id), session);
        client.setQueryData<SessionMessagesPage>(chatKeys.messages(session.id), (prev) => {
          if (!prev) return prev;
          const items =
            rewoundIds.size > 0
              ? prev.items.filter((item) => !item.run_id || !rewoundIds.has(item.run_id))
              : prev.items;
          return {
            ...prev,
            items,
            session_version: Math.max(prev.session_version, session.version),
          };
        });
        void Promise.all([
          client.invalidateQueries({ queryKey: chatKeys.messages(session.id) }),
          client.invalidateQueries({ queryKey: chatKeys.files(session.id) }),
          client.invalidateQueries({ queryKey: chatKeys.subagents(session.id) }),
          client.invalidateQueries({ queryKey: chatKeys.blackboard(session.id) }),
          client.invalidateQueries({ queryKey: chatKeys.allConversations }),
        ]);
      },
      sessionVersion: (id: string) => {
        const msgVer = client.getQueryData<SessionMessagesPage>(
          chatKeys.messages(id),
        )?.session_version;
        const sessVer = client.getQueryData<Session>(chatKeys.session(id))?.version;
        if (msgVer === undefined) return sessVer;
        if (sessVer === undefined) return msgVer;
        return Math.max(msgVer, sessVer);
      },
    }),
    [client],
  );
}
