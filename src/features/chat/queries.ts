import { useQuery, useQueryClient } from '@tanstack/react-query';
import { useMemo } from 'react';
import { agentApi, linkedToolIds, type Agent } from '@/api/agents';
import { agUiApi, sessionApi, type Session, type Thread } from '@/api/chat';
import { connectionApi, skillApi } from '@/api/extensions';
import { ensureAssistant, isAssistant } from './assistant';
import { builtinCallLabel } from './labels';
import { buildTurns } from './reply';

export type AgentSummary = Pick<Agent, 'id' | 'name' | 'description' | 'welcome_message'> &
  Partial<Pick<Agent, 'default_model_id'>> & {
    /** 他人共享给我的智能体：可对话，但看不到配置。 */
    shared: boolean;
  };

export interface Conversation {
  session: Session;
  agent: AgentSummary;
}

export const chatKeys = {
  agents: ['chat-agents'],
  /** 全部会话列表（含已归档），刷新时使用。 */
  allConversations: ['conversations'],
  conversations: (archived: boolean) => ['conversations', archived],
  session: (id: string) => ['session', id],
  thread: (id: string) => ['thread', id],
  models: (id: string) => ['session-models', id],
  /** 全部智能体配置缓存，刷新时使用。 */
  allAgentDetails: ['agent'],
  agent: (id: number) => ['agent', id],
  skills: ['skills'],
  tools: ['user-tools'],
  /** 有权使用的 MCP 连接及其工具（连接器页、AI员工页共用）。 */
  catalog: ['mcp-catalog'],
};

/** 当前用户可对话的全部智能体：南枢助手 + 我创建的 + 共享给我的。 */
export function useChatAgents() {
  return useQuery({
    queryKey: chatKeys.agents,
    queryFn: async () => {
      const [mine, shared] = await Promise.all([agentApi.listMine(), agentApi.listShared()]);
      const assistant: AgentSummary = { ...(await ensureAssistant(mine)), shared: false };
      const employees: AgentSummary[] = [
        ...mine.filter((a) => !isAssistant(a)).map((a) => ({ ...a, shared: false })),
        ...shared.filter((a) => a.enabled).map((a) => ({ ...a, shared: true })),
      ];
      return { assistant, employees, all: [assistant, ...employees] };
    },
    staleTime: 5 * 60_000,
  });
}

/** 会话按智能体分别存储，这里汇总后按更新时间倒序。 */
export function useConversations(archived: boolean) {
  const agents = useChatAgents().data?.all;
  return useQuery({
    queryKey: chatKeys.conversations(archived),
    enabled: Boolean(agents),
    queryFn: async () => {
      const lists = await Promise.all(
        agents!.map((agent) =>
          sessionApi
            .list(agent.id, archived)
            .then((sessions) => sessions.map((session) => ({ session, agent }))),
        ),
      );
      return lists
        .flat()
        .sort((a, b) => b.session.update_time.localeCompare(a.session.update_time));
    },
  });
}

export const useSession = (agentId: number | undefined, sessionId: string | undefined) =>
  useQuery({
    queryKey: chatKeys.session(sessionId ?? ''),
    enabled: Boolean(agentId && sessionId),
    queryFn: () => sessionApi.get(agentId!, sessionId!),
  });

/**
 * 会话的历史轮次（来自 AG-UI 公开历史）；提交时另行读取最新历史以免版本冲突。
 * select 的结果经 React Query 结构共享：刷新历史后内容未变的轮次保持原引用，
 * 已完成的回答因此不会随每次刷新重新解析 Markdown。
 */
export const useTurns = (session: Session | undefined) =>
  useQuery({
    queryKey: chatKeys.thread(session?.id ?? ''),
    enabled: Boolean(session),
    queryFn: () => agUiApi.thread(session!.agent_id, session!.id),
    select: buildTurns,
  });

export const useSessionModels = (session: Session | undefined) =>
  useQuery({
    queryKey: chatKeys.models(session?.id ?? ''),
    enabled: Boolean(session),
    queryFn: () => sessionApi.models(session!),
  });

export function useChatCache() {
  const client = useQueryClient();
  return useMemo(
    () => ({
      refreshConversations: () => client.invalidateQueries({ queryKey: chatKeys.allConversations }),
      refreshSession: (id: string) =>
        Promise.all([
          client.invalidateQueries({ queryKey: chatKeys.session(id) }),
          client.invalidateQueries({ queryKey: chatKeys.thread(id) }),
        ]),
      putSession: (session: Session) => client.setQueryData(chatKeys.session(session.id), session),
      /** 页面已加载的公开历史（未经 select 转换），提交时优先使用。 */
      thread: (id: string) => client.getQueryData<Thread>(chatKeys.thread(id)),
    }),
    [client],
  );
}

/**
 * 智能体完整配置的查询：在本应用中修改配置时会写回缓存，因此可以较长时间复用，
 * 模型选择器、能力列表在不同页面挂载时不重复请求。
 */
const agentQuery = (id: number) => ({
  queryKey: chatKeys.agent(id),
  queryFn: () => agentApi.get(id),
  staleTime: 5 * 60_000,
});

/** 自己的智能体（含南枢助手）的完整配置；共享来的智能体不可读取。 */
export const useAgentDetail = (agent: AgentSummary) =>
  useQuery({ ...agentQuery(agent.id), enabled: !agent.shared });

/**
 * 当前 AI员工绑定的技能与连接器名称（只读展示）。工具按连接器归组，旧的直接关联也计入所属连接器。
 * 智能体配置与 useAgentDetail 共用缓存；技能、连接目录各自缓存，换智能体时不重复请求。
 */
export function useAgentCapabilities(agentId: number, owned: boolean) {
  const agent = useQuery({ ...agentQuery(agentId), enabled: owned });
  const skills = useQuery({ queryKey: chatKeys.skills, queryFn: skillApi.list, enabled: owned });
  const catalog = useConnectionCatalog(owned);

  return useMemo(() => {
    if (!agent.data || !skills.data || !catalog.data) return undefined;
    const linked = linkedToolIds(agent.data);
    return {
      skills: skills.data.filter((s) => agent.data.skill_ids.includes(s.id)).map((s) => s.name),
      connectors: catalog.data
        .filter((c) => c.tools.some((t) => linked.has(t.tool_id)))
        .map((c) => c.name),
    };
  }, [agent.data, skills.data, catalog.data]);
}

/** 有权使用的 MCP 连接及其已发布工具（含可调用状态）；连接器页、AI员工页、对话页共用。 */
export const useConnectionCatalog = (enabled = true) =>
  useQuery({ queryKey: chatKeys.catalog, queryFn: connectionApi.catalog, enabled });

/**
 * 能力调用的显示名称：内置工具用中文名；连接器工具的调用名是平台生成的标识，
 * 按连接目录换成工具的显示名称（无权查看的共享工具保持原名）。
 */
export function useCallLabel() {
  const catalog = useConnectionCatalog();
  return useMemo(() => {
    const names = new Map(
      catalog.data?.flatMap((c) => c.tools.map((t) => [t.model_name, t.display_name])),
    );
    return (name: string) => builtinCallLabel(name) ?? names.get(name) ?? name;
  }, [catalog.data]);
}

export const useAvailableModels = () =>
  useQuery({ queryKey: ['available-models'], queryFn: agentApi.availableModels });
