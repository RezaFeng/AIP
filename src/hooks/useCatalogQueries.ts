import { useQuery } from '@tanstack/react-query';
import { agentApi } from '@/api/agents';
import { connectionApi } from '@/api/extensions';

/** 跨对话与拓展模块共用的目录查询键。 */
export const catalogKeys = {
  defaultAgent: ['default-agent'],
  availableModels: ['available-models'],
  agents: ['chat-agents'],
  skills: ['skills'],
  /** 有权使用的 MCP 连接及其工具（连接器页、AI员工页、对话页共用）。 */
  catalog: ['mcp-catalog'],
};

/** 系统默认主控助手配置（取代 ADR 0001 前端自建“南枢助手”）。 */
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
