import { request } from './client';

export type Visibility = 'private' | 'public';

/** 技能列表条目：我的全部技能 + 他人公开且启用的技能。current_version 为 0 表示尚未发布。 */
export interface SkillSummary {
  id: number;
  owner_id: number;
  name: string;
  description: string;
  visibility: Visibility;
  enabled: boolean;
  current_version: number;
}

/** 发布时生效的设置。 */
export interface SkillSettings {
  visibility: Visibility;
  enabled: boolean;
}

/** 技能草稿：所有修改先进入草稿，发布后成为新版本。 */
export interface SkillDraft {
  revision: number;
  content_hash: string;
  settings: SkillSettings;
}

interface SkillWorkspace {
  draft: SkillDraft | null;
  versions: { version: number; content_hash: string }[];
}

interface SkillValidation {
  valid: boolean;
  errors: string[];
}

/** 工具列表中的条目：别人公开的工具不含连接配置。 */
export interface ToolSummary {
  id: number;
  owner_id: number;
  name: string;
  description: string;
  kind: 'script' | 'mcp';
  visibility: Visibility;
  enabled: boolean;
  current_version: number;
}

export type ToolEffect = 'read' | 'write';

/** 自己创建的工具详情（当前版本）。 */
export interface ToolDetail extends ToolSummary {
  mcp_url: string | null;
  mcp_tool_name: string | null;
  effect: ToolEffect;
  /** 外部写工具须经管理员验收幂等契约后才能调用。 */
  write_contract_verified: boolean;
  requires_approval: boolean;
  has_credentials: boolean;
  share_credentials: boolean;
}

/** MCP 服务上发现的远端工具；read_only 为 null 表示远端未声明读写属性。 */
export interface DiscoveredTool {
  name: string;
  description: string;
  read_only: boolean | null;
}

export interface McpToolInput {
  name: string;
  description: string;
  mcp_url: string;
  mcp_tool_name: string;
  mcp_bearer_token?: string;
  visibility: Visibility;
  share_credentials: boolean;
  requires_approval: boolean;
  /** 省略时由后端按远端声明决定；远端未声明时只有管理员可确认为只读。 */
  effect?: ToolEffect;
}

/** 更新会发布新版本，需带上当前版本号做并发保护。 */
export interface ToolChanges {
  enabled?: boolean;
  /** 修改后后端会到新地址重新发现并核对该工具。 */
  mcp_url?: string;
  effect?: ToolEffect;
  /** 只读工具须为 safe；更新时后端沿用上一版本的策略，改为只读需同时提交。 */
  recovery_policy?: 'safe' | 'manual';
  requires_approval?: boolean;
  visibility?: Visibility;
  share_credentials?: boolean;
  mcp_bearer_token?: string;
  clear_mcp_credentials?: boolean;
}

const zipForm = (file: File, revision?: number) => {
  const body = new FormData();
  if (revision !== undefined) body.append('expected_revision', String(revision));
  body.append('file', file);
  return body;
};

/** 技能统一使用文件包接口：导入或替换草稿 → 发布。 */
export const skillApi = {
  list: () => request<SkillSummary[]>('/skills'),
  /** 导入为尚未发布的私有技能，草稿修订号为 1。 */
  import: (file: File) =>
    request<SkillSummary>('/skills/packages/import', { method: 'POST', body: zipForm(file) }),
  workspace: (id: number) => request<SkillWorkspace>(`/skills/${id}/workspace`),
  /** 已有草稿时原样返回；带 fromVersion 时把该版本恢复到草稿。 */
  draft: (id: number, restore?: { fromVersion: number; revision: number }) =>
    request<SkillDraft>(`/skills/${id}/draft`, {
      method: 'POST',
      json: restore
        ? { from_version: restore.fromVersion, expected_revision: restore.revision }
        : {},
    }),
  saveSettings: (id: number, revision: number, settings: Partial<SkillSettings>) =>
    request<SkillDraft>(`/skills/${id}/draft`, {
      method: 'PUT',
      json: { expected_revision: revision, ...settings },
    }),
  /** 用完整 ZIP 整体替换草稿，已发布内容不受影响。 */
  replace: (id: number, revision: number, file: File) =>
    request<SkillDraft>(`/skills/${id}/draft/import`, {
      method: 'POST',
      body: zipForm(file, revision),
    }),
  validate: (id: number, revision: number) =>
    request<SkillValidation>(`/skills/${id}/draft/validate`, {
      method: 'POST',
      json: { expected_revision: revision },
    }),
  /** 校验未通过时返回 409，message 为后端给出的原因。 */
  publish: (id: number, revision: number) =>
    request<SkillSummary>(`/skills/${id}/draft/publish`, {
      method: 'POST',
      json: { expected_revision: revision },
    }),
  remove: (id: number) => request<void>(`/skills/${id}`, { method: 'DELETE' }),
};

export const toolApi = {
  userTools: () =>
    request<{ user_tools: ToolSummary[] }>('/tools/catalog').then((catalog) => catalog.user_tools),
  get: (id: number) => request<ToolDetail>(`/tools/${id}`),
  discover: (url: string, bearerToken?: string) =>
    request<DiscoveredTool[]>('/tools/mcp/discover', {
      method: 'POST',
      json: { url, bearer_token: bearerToken },
    }),
  createMcp: (input: McpToolInput) =>
    request<ToolDetail>('/tools', { method: 'POST', json: { kind: 'mcp', ...input } }),
  update: (tool: ToolDetail, changes: ToolChanges) =>
    request<ToolDetail>(`/tools/${tool.id}`, {
      method: 'PUT',
      json: { expected_version: tool.current_version, ...changes },
    }),
  remove: (id: number) => request<void>(`/tools/${id}`, { method: 'DELETE' }),
};
