import { ifMatch, request, type Page } from './client';
import type { components } from './schema.generated';

export type Visibility = components['schemas']['Visibility'];

/** 技能列表条目（v2 不可变包仓库）。 */
export type SkillSummary = components['schemas']['SkillOut'];

/** 技能轻量更新设置（不生成新包版本）。 */
export interface SkillSettings {
  visibility: Visibility;
  enabled: boolean;
  category?: string | null;
  current_version?: number;
}

export type ToolEffect = 'read' | 'write';
export type ApprovalMode = components['schemas']['ToolApprovalMode'];
export type ConnectionApprovalMode = Exclude<ApprovalMode, 'inherit'>;
export type McpAuthType = components['schemas']['McpAuthType'];

/** 工具对当前用户的可调用状态：可直接调用 / 调用前需审批 / 不可调用。 */
export interface Callability {
  status: 'direct' | 'approval_required' | 'blocked';
  message: string;
  action: string | null;
  policy?: { constraints: string[] };
}

export type McpConnection = components['schemas']['McpConnectionOut'];
export type McpConnectionTool = components['schemas']['McpConnectionToolOut'];
export type McpConnectionCreateInput = components['schemas']['McpConnectionCreateIn'];
export type McpConnectionUpdateInput = components['schemas']['McpConnectionUpdateIn'];
export type McpSyncResult = components['schemas']['McpSyncResultOut'];

/** 技能统一使用 v2 不可变包仓库接口：导入即发布 v1，修改元数据直接局部更新。 */
export const skillApi = {
  list: () => request<Page<SkillSummary>>('/skills?page=1&page_size=100').then((p) => p.items),
  import: (
    file: File,
    options: { visibility?: Visibility; enabled?: boolean; category?: string } = {},
  ) => {
    const body = new FormData();
    body.append('file', file);
    if (options.visibility) body.append('visibility', options.visibility);
    if (options.enabled !== undefined) body.append('enabled', String(options.enabled));
    if (options.category) body.append('category', options.category);
    return request<SkillSummary>('/skills', { method: 'POST', body });
  },
  uploadVersion: (id: number, file: File) => {
    const body = new FormData();
    body.append('file', file);
    return request<SkillSummary>(`/skills/${id}/versions`, { method: 'POST', body });
  },
  update: (skill: Pick<SkillSummary, 'id' | 'version'>, settings: Partial<SkillSettings>) =>
    request<SkillSummary>(`/skills/${skill.id}/update`, {
      method: 'POST',
      headers: ifMatch(skill.version ?? 1),
      json: settings,
    }),
  remove: (skill: Pick<SkillSummary, 'id' | 'version'>) =>
    request<void>(`/skills/${skill.id}/delete`, {
      method: 'POST',
      headers: ifMatch(skill.version ?? 1),
    }),
};

/** 远端 MCP 连接管理（v2 内嵌工具目录，支持一键同步与 If-Match 并发保护）。 */
export const connectionApi = {
  list: (scope: 'owned' | 'shared' | 'all' = 'all') =>
    request<Page<McpConnection>>(
      `/mcp-connections?scope=${scope}&include_tools=true&page=1&page_size=100`,
    ).then((p) => p.items),
  get: (id: number) => request<McpConnection>(`/mcp-connections/${id}`),
  create: (input: McpConnectionCreateInput) =>
    request<McpConnection>('/mcp-connections', { method: 'POST', json: input }),
  update: (connection: Pick<McpConnection, 'id' | 'version'>, input: McpConnectionUpdateInput) =>
    request<McpConnection>(`/mcp-connections/${connection.id}/update`, {
      method: 'POST',
      headers: ifMatch(connection.version),
      json: input,
    }),
  remove: (connection: Pick<McpConnection, 'id' | 'version'>) =>
    request<void>(`/mcp-connections/${connection.id}/delete`, {
      method: 'POST',
      headers: ifMatch(connection.version),
    }),
  sync: (id: number, dryRun = false) =>
    request<McpSyncResult>(`/mcp-connections/${id}/sync`, {
      method: 'POST',
      json: { dry_run: dryRun },
    }),
};
