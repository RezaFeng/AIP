import { useQuery, useQueryClient } from '@tanstack/react-query';
import { useMemo } from 'react';
import { agentApi, agUiApi, sessionApi, type Agent, type Session } from '@/api/chat';
import { skillApi, toolApi } from '@/api/extensions';
import { ensureAssistant, isAssistant } from './assistant';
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
  conversations: (archived: boolean) => ['conversations', archived],
  session: (id: string) => ['session', id],
  thread: (id: string) => ['thread', id],
  models: (id: string) => ['session-models', id],
  agent: (id: number) => ['agent', id],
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

export const useSession = (agentId: number, sessionId: string) =>
  useQuery({
    queryKey: chatKeys.session(sessionId),
    queryFn: () => sessionApi.get(agentId, sessionId),
  });

/**
 * 会话的历史轮次（来自 AG-UI 公开历史）；提交时另行读取最新历史以免版本冲突。
 * select 的结果经 React Query 结构共享：刷新历史后内容未变的轮次保持原引用，
 * 已完成的回答因此不会随每次刷新重新解析 Markdown。
 */
export const useTurns = (session: Session) =>
  useQuery({
    queryKey: chatKeys.thread(session.id),
    queryFn: () => agUiApi.thread(session.agent_id, session.id),
    select: buildTurns,
  });

export const useSessionModels = (session: Session) =>
  useQuery({
    queryKey: chatKeys.models(session.id),
    queryFn: () => sessionApi.models(session),
  });

export function useChatCache() {
  const client = useQueryClient();
  return useMemo(
    () => ({
      refreshConversations: () => client.invalidateQueries({ queryKey: ['conversations'] }),
      refreshSession: (id: string) =>
        Promise.all([
          client.invalidateQueries({ queryKey: chatKeys.session(id) }),
          client.invalidateQueries({ queryKey: chatKeys.thread(id) }),
        ]),
      putSession: (session: Session) => client.setQueryData(chatKeys.session(session.id), session),
    }),
    [client],
  );
}

/** 自己的智能体（含南枢助手）的完整配置；共享来的智能体不可读取。 */
export const useAgentDetail = (agent: AgentSummary) =>
  useQuery({
    queryKey: chatKeys.agent(agent.id),
    queryFn: () => agentApi.get(agent.id),
    enabled: !agent.shared,
  });

/** 当前 AI员工绑定的技能与连接器名称（只读展示）。 */
export function useAgentCapabilities(agentId: number, owned: boolean) {
  return useQuery({
    queryKey: ['agent-capabilities', agentId],
    enabled: owned,
    queryFn: async () => {
      const [agent, skills, tools] = await Promise.all([
        agentApi.get(agentId),
        skillApi.list(),
        toolApi.userTools(),
      ]);
      return {
        skills: skills.filter((s) => agent.skill_ids.includes(s.id)).map((s) => s.name),
        connectors: tools
          .filter((t) => t.kind === 'mcp' && agent.tool_ids.includes(t.id))
          .map((t) => t.name),
      };
    },
  });
}

export const useAvailableModels = () =>
  useQuery({ queryKey: ['available-models'], queryFn: agentApi.availableModels });
