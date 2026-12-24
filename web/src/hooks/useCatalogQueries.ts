import { useQuery } from '@tanstack/react-query';
import { agentApi } from '@/api/agents';
import { sessionApi } from '@/api/chat';
import { connectionApi, mcpToolDisplayName, skillApi, type McpConnection } from '@/api/extensions';
import { builtinCallLabel } from '@/utils/toolLabels';

/** 跨对话、协作群、项目与拓展模块共用的目录查询键。 */
export const catalogKeys = {
  defaultAgent: ['default-agent'],
  availableModels: ['available-models'],
  agents: ['chat-agents'],
  skills: ['skills'],
  /** 有权使用的 MCP 连接及其工具（连接器页、AI员工页、对话页共用）。 */
  catalog: ['mcp-catalog'],
  /** 全部对话列表（含已归档），刷新时使用。 */
  allConversations: ['conversations'],
  runtimeLimits: ['platform-runtime-limits'] as const,
  sessionModels: ['session-models'],
};

/** 系统默认主控助手配置。 */
export const useDefaultAgent = () =>
  useQuery({
    queryKey: catalogKeys.defaultAgent,
    queryFn: agentApi.defaultAgent,
    staleTime: 5 * 60_000,
  });

/** 当前用户可用模型目录。 */
export const useAvailableModels = () =>
  useQuery({
    queryKey: catalogKeys.availableModels,
    queryFn: agentApi.availableModels,
  });

/** 有权使用的 MCP 连接及其已同步工具。 */
export const useConnectionCatalog = (enabled = true) =>
  useQuery({
    queryKey: catalogKeys.catalog,
    queryFn: () => connectionApi.list('all'),
    enabled,
  });

/** 当前用户可用于 @ 指定的专职 AI员工列表（含我创建的与获共享的，仅已启用的）。 */
export const useChatAgents = () =>
  useQuery({
    queryKey: catalogKeys.agents,
    queryFn: () =>
      agentApi.listUsable().then((items) => items.filter((a) => a.enabled && !a.is_system_default)),
    staleTime: 60_000,
  });

/** 当前用户可在对话中临时挂载的已启用技能。 */
export const useChatSkills = () =>
  useQuery({
    queryKey: catalogKeys.skills,
    queryFn: () =>
      skillApi.list().then((items) => items.filter((s) => s.enabled && s.current_version >= 1)),
    staleTime: 60_000,
  });

/** 当前用户可在对话/协作群/项目中选用的模型列表。 */
export const useSessionModels = () =>
  useQuery({
    queryKey: catalogKeys.sessionModels,
    queryFn: sessionApi.models,
    staleTime: 60_000,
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
      tools: { remoteName: string; displayLabel: string; sanitized: string; isHashed: boolean }[];
    }
  >();

  for (const conn of connections) {
    const prefix = `mcp_${conn.id}_`;
    const indexedTools: {
      remoteName: string;
      displayLabel: string;
      sanitized: string;
      isHashed: boolean;
    }[] = [];
    for (const tool of conn.tools ?? []) {
      const displayLabel = mcpToolDisplayName(tool);
      const label = `${conn.name} · ${displayLabel}`;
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
      indexedTools.push({ remoteName: tool.remote_name, displayLabel, sanitized, isHashed });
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
          return `${conn.name} · ${hashedCandidate.displayLabel}`;
        }
        const fallbackCandidate = conn.tools.find(
          (tool) => tool.sanitized.slice(0, maxBody) === body,
        );
        if (fallbackCandidate) {
          return `${conn.name} · ${fallbackCandidate.displayLabel}`;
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
    queryKey: catalogKeys.catalog,
    queryFn: () => connectionApi.list('all'),
    select: createCallLabelResolver,
  });
  return data ?? EMPTY_CALL_LABEL_RESOLVER;
}
