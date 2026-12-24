import { ifMatch, request, requestAllPages, type Page } from './client';
import type { AssetOwnerScope } from './governance';
import type { components } from './schema.generated';

export type Visibility = components['schemas']['Visibility'];

/** 技能列表条目（v2 不可变包仓库）。 */
export type SkillSummary = components['schemas']['SkillOut'];

/** 单次批量导入最多允许上传的技能包数量（与后端 SKILL_MAX_IMPORT_FILES 对齐）。 */
export const SKILL_MAX_IMPORT_FILES = 10;

/** 批量导入技能失败项（对应后端 SkillImportFailureOut）。 */
export interface SkillImportFailure {
  filename: string;
  status: number;
  code: string;
  detail: string;
}

/** 批量导入技能响应（对应后端 SkillBatchImportOut）。 */
export interface SkillBatchImportResult {
  items: SkillSummary[];
  failed: SkillImportFailure[];
}

/** 技能轻量更新设置（不生成新包版本；可见范围与共享改由统一治理发布接口管理）。 */
export interface SkillSettings {
  display_name?: string | null;
  enabled: boolean;
  category?: string | null;
  current_version?: number;
}

/** Skill 对外展示名称：优先自定义 display_name，留空时回退规范标识 name。 */
export function skillDisplayName(skill: Pick<SkillSummary, 'name' | 'display_name'>): string {
  return skill.display_name?.trim() || skill.name;
}

export type ToolEffect = 'read' | 'write';
export type ApprovalMode = components['schemas']['ToolApprovalMode'];
export type ConnectionApprovalMode = Exclude<ApprovalMode, 'inherit'>;
export type McpAuthType = components['schemas']['McpAuthType'];
export type McpUserBindingMode = components['schemas']['McpUserBindingMode'];
export type McpConnectionScope = 'owned' | 'shared' | 'public' | 'bindable' | 'all';

/** 工具对当前用户的可调用状态：可直接调用 / 调用前需审批 / 不可调用。 */
export interface Callability {
  status: 'direct' | 'approval_required' | 'blocked';
  reason?: string | null;
  message: string;
  action: string | null;
  policy?: {
    constraints: string[];
    write_blocked?: boolean;
    access_tier?: string;
    source?: string;
  };
}

export type McpConnection = components['schemas']['McpConnectionOut'];
export type McpConnectionTool = components['schemas']['McpConnectionToolOut'];
export type McpConnectionToolUpdateInput = components['schemas']['McpConnectionToolUpdateIn'];

/** MCP 工具对外展示名称：优先自定义 display_name，其次远端 annotations.title，最后回退 remote_name。 */
export function mcpToolDisplayName(
  tool: Pick<McpConnectionTool, 'remote_name' | 'display_name' | 'annotations'>,
): string {
  const custom = tool.display_name?.trim();
  if (custom) return custom;
  const remoteTitle =
    tool.annotations && typeof tool.annotations.title === 'string'
      ? tool.annotations.title.trim()
      : '';
  return remoteTitle || tool.remote_name;
}
export type McpConnectionCreateInput = components['schemas']['McpConnectionCreateIn'];
export type McpConnectionUpdateInput = components['schemas']['McpConnectionUpdateIn'];
export type McpSyncResult = components['schemas']['McpSyncResultOut'];
export type McpUserBindingStatus = components['schemas']['McpUserBindingStatusOut'];
export type McpUserBindingStartInput = components['schemas']['McpUserBindingStartIn'];
export type McpUserBindingStart = components['schemas']['McpUserBindingStartOut'];
export type McpUserSecretUpdateInput = components['schemas']['McpUserSecretUpdateIn'];
export type McpUserBindingUnbind = components['schemas']['McpUserBindingUnbindOut'];

/** 技能统一使用 v2 不可变包仓库接口：导入即发布 v1，修改元数据直接局部更新。 */
export const skillApi = {
  list: () =>
    requestAllPages(
      (page, pageSize) => request<Page<SkillSummary>>(`/skills?page=${page}&page_size=${pageSize}`),
      { getKey: (s) => s.id },
    ),
  import: (
    files: File[],
    options: { scope?: AssetOwnerScope; enabled?: boolean; category?: string } = {},
  ) => {
    const body = new FormData();
    for (const file of files) {
      body.append('files', file);
    }
    if (options.scope) body.append('scope', options.scope);
    if (options.enabled !== undefined) body.append('enabled', String(options.enabled));
    if (options.category) body.append('category', options.category);
    return request<SkillBatchImportResult>('/skills', { method: 'POST', body });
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

/** 远端 MCP 连接管理（v2 内嵌工具目录，支持一键同步、If-Match 并发保护与调用者个人绑定）。 */
export const connectionApi = {
  list: (scope: McpConnectionScope = 'all') =>
    requestAllPages(
      (page, pageSize) =>
        request<Page<McpConnection>>(
          `/mcp-connections?scope=${scope}&include_tools=true&page=${page}&page_size=${pageSize}`,
        ),
      { getKey: (c) => c.id },
    ),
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
  updateTool: (connectionId: number, toolId: number, payload: McpConnectionToolUpdateInput) =>
    request<McpConnectionTool>(`/mcp-connections/${connectionId}/tools/${toolId}/update`, {
      method: 'POST',
      json: payload,
    }),
  getBindingStatus: (connectionId: number) =>
    request<McpUserBindingStatus>(`/mcp-connections/${connectionId}/binding`),
  startBinding: (connectionId: number, input?: McpUserBindingStartInput) =>
    request<McpUserBindingStart>(`/mcp-connections/${connectionId}/binding/start`, {
      method: 'POST',
      json: input ?? {},
    }),
  saveUserSecret: (connectionId: number, input: McpUserSecretUpdateInput) =>
    request<McpUserBindingStatus>(`/mcp-connections/${connectionId}/binding/secret`, {
      method: 'POST',
      json: input,
    }),
  unbindUser: (connectionId: number) =>
    request<McpUserBindingUnbind>(`/mcp-connections/${connectionId}/binding/unbind`, {
      method: 'POST',
    }),
};
