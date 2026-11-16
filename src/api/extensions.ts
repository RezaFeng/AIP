import { request } from './client';

export interface SkillSummary {
  id: number;
  name: string;
}

export interface ToolSummary {
  id: number;
  name: string;
  kind: 'script' | 'mcp';
}

export const skillApi = {
  list: () => request<SkillSummary[]>('/skills'),
};

export const toolApi = {
  userTools: () =>
    request<{ user_tools: ToolSummary[] }>('/tools/catalog').then((catalog) => catalog.user_tools),
};
