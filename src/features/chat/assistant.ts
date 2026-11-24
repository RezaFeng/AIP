import { agentApi, type Agent } from '@/api/agents';

/** 承载普通对话的私有智能体，按名称识别，见 docs/adr/0001。 */
const ASSISTANT_NAME = '南枢助手';

export const isAssistant = (agent: { name: string }) => agent.name === ASSISTANT_NAME;

const SYSTEM_PROMPT =
  '你是南方电网内部的智能助手“南枢”。请使用简体中文，回答准确、简洁、条理清晰；' +
  '涉及生产安全与规程时如实说明依据与不确定性。';

export async function ensureAssistant(mine: Agent[]): Promise<Agent> {
  const existing = mine.find(isAssistant);
  if (existing) return existing;
  const model = (await agentApi.availableModels()).find((m) => m.selectable);
  if (!model) throw new Error('管理员尚未接入可用模型，暂时无法对话');
  return agentApi.create({
    name: ASSISTANT_NAME,
    description: '通用对话助手',
    system_prompt: SYSTEM_PROMPT,
    default_model_id: model.id,
  });
}
