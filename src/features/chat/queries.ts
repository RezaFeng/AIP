import { useQuery, useQueryClient } from '@tanstack/react-query';
import { useMemo } from 'react';
import { agentApi } from '@/api/agents';
import {
  sessionApi,
  type BlackboardSnapshot,
  type Session,
  type SessionMessagesPage,
  type SessionRewindResult,
} from '@/api/chat';
import { connectionApi, skillApi, type McpConnection } from '@/api/extensions';
import { builtinCallLabel } from './labels';
import { buildTurnsFromMessages } from './reply';

export const chatKeys = {
  defaultAgent: ['default-agent'],
  runtimeLimits: ['platform-runtime-limits'] as const,
  agents: ['chat-agents'],
  /** 全部对话列表（含已归档），刷新时使用。 */
  allConversations: ['conversations'],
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
  models: ['session-models'],
  skills: ['skills'],
  /** 有权使用的 MCP 连接及其工具（连接器页、AI员工页、对话页共用）。 */
  catalog: ['mcp-catalog'],
};

/** 系统默认主控助手配置（取代 ADR 0001 前端自建“南枢助手”）。 */
export const useDefaultAgent = () =>
  useQuery({
    queryKey: chatKeys.defaultAgent,
    queryFn: agentApi.defaultAgent,
    staleTime: 5 * 60_000,
  });

/** 当前用户可用于 @ 指定的专职 AI员工列表（含我创建的与获共享的，仅已启用的）。 */
export const useChatAgents = () =>
  useQuery({
    queryKey: chatKeys.agents,
    queryFn: () =>
      agentApi.listUsable().then((items) => items.filter((a) => a.enabled && !a.is_system_default)),
    staleTime: 60_000,
  });

/** 当前用户可在对话中临时挂载的已启用技能。 */
export const useChatSkills = () =>
  useQuery({
    queryKey: chatKeys.skills,
    queryFn: () =>
      skillApi.list().then((items) => items.filter((s) => s.enabled && s.current_version >= 1)),
    staleTime: 60_000,
  });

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

export const useSessionModels = () =>
  useQuery({
    queryKey: chatKeys.models,
    queryFn: sessionApi.models,
    staleTime: 60_000,
  });

export const useAvailableModels = () =>
  useQuery({
    queryKey: ['available-models'],
    queryFn: agentApi.availableModels,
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

/** 有权使用的 MCP 连接及其已同步工具。 */
export const useConnectionCatalog = (enabled = true) =>
  useQuery({
    queryKey: chatKeys.catalog,
    queryFn: () => connectionApi.list('all'),
    enabled,
  });

const EMPTY_CALL_LABEL_RESOLVER = (name: string) => builtinCallLabel(name) ?? name;

const MCP_TOOL_NAME_RE = /^mcp_(\d+)_(.+)$/i;
const HASHED_SUFFIX_RE = /^(.+)_([0-9a-f]{8})$/;

function sanitizeRemoteToolName(remoteName: string): string {
  return (
    remoteName
      .toLowerCase()
      .replace(/[^a-z0-9_]+/g, '_')
      .replace(/^_+|_+$/g, '') || 'tool'
  );
}

/**
 * 构建能力调用名称解析器（纯函数，不依赖 WebCrypto，兼容局域网 HTTP）：
 * - 内置工具展示中文名称；
 * - 连接器工具对齐后端 v2 `mcp_{connection_id}_` 命名规则，展示「连接名 · 原始工具名」；
 * - 超长或含大小写/特殊字符导致追加 8 位哈希后缀时，在对应连接下按截断前缀匹配原始工具名；
 * - 连接可见但工具已下线时回退「连接名 · 去前缀工具名」；连接不可见时剥离 `mcp_{id}_` 前缀。
 */
export function createCallLabelResolver(
  connections: readonly Pick<McpConnection, 'id' | 'name' | 'tools'>[],
): (name: string) => string {
  const bareNames = new Map<string, string>();
  const exactMcpNames = new Map<string, string>();
  const connIndex = new Map<
    number,
    {
      name: string;
      prefix: string;
      tools: { remoteName: string; sanitized: string; isHashed: boolean }[];
    }
  >();

  for (const conn of connections) {
    const prefix = `mcp_${conn.id}_`;
    const indexedTools: { remoteName: string; sanitized: string; isHashed: boolean }[] = [];
    for (const tool of conn.tools ?? []) {
      const label = `${conn.name} · ${tool.remote_name}`;
      const sanitized = sanitizeRemoteToolName(tool.remote_name);
      const candidate = `${prefix}${sanitized}`;
      const isHashed = sanitized !== tool.remote_name || candidate.length > 64;

      if (!bareNames.has(tool.remote_name)) {
        bareNames.set(tool.remote_name, label);
      }
      exactMcpNames.set(`${prefix}${tool.remote_name}`, label);
      if (!isHashed || !exactMcpNames.has(candidate)) {
        exactMcpNames.set(candidate, label);
      }
      indexedTools.push({ remoteName: tool.remote_name, sanitized, isHashed });
    }
    connIndex.set(conn.id, { name: conn.name, prefix, tools: indexedTools });
  }

  return (name: string) => {
    const builtin = builtinCallLabel(name);
    if (builtin) return builtin;

    const exactMcp = exactMcpNames.get(name);
    if (exactMcp) return exactMcp;

    const mcpMatch = MCP_TOOL_NAME_RE.exec(name);
    if (mcpMatch) {
      const connId = Number(mcpMatch[1]);
      const rawSuffix = mcpMatch[2];
      const conn = connIndex.get(connId);
      if (!conn) return rawSuffix;

      const hashedMatch = HASHED_SUFFIX_RE.exec(rawSuffix);
      if (hashedMatch) {
        const body = hashedMatch[1];
        const maxBody = Math.max(1, 64 - conn.prefix.length - 9);
        const hashedCandidate = conn.tools.find(
          (tool) => tool.isHashed && tool.sanitized.slice(0, maxBody) === body,
        );
        if (hashedCandidate) {
          return `${conn.name} · ${hashedCandidate.remoteName}`;
        }
        const fallbackCandidate = conn.tools.find(
          (tool) => tool.sanitized.slice(0, maxBody) === body,
        );
        if (fallbackCandidate) {
          return `${conn.name} · ${fallbackCandidate.remoteName}`;
        }
      }

      return `${conn.name} · ${rawSuffix}`;
    }

    return bareNames.get(name) ?? name;
  };
}

/** 能力调用的显示名称：在查询层全局构建一次解析器，避免每轮 RunProcess 重复建立索引。 */
export function useCallLabel(): (name: string) => string {
  const { data } = useQuery({
    queryKey: chatKeys.catalog,
    queryFn: () => connectionApi.list('all'),
    select: createCallLabelResolver,
  });
  return data ?? EMPTY_CALL_LABEL_RESOLVER;
}
