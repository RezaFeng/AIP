import { request } from './client';

export type Visibility = 'private' | 'public';

/** 技能列表条目：我的全部技能 + 他人公开且启用的技能。 */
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

/** 工具列表中的条目：别人公开的工具不含连接配置。 */
export interface ToolSummary {
  id: number;
  owner_id: number;
  /** 不可变的内部标识。 */
  name: string;
  /** 展示名称；为空时回退到 name。 */
  display_name: string | null;
  description: string;
  kind: 'script' | 'mcp';
  visibility: Visibility;
  enabled: boolean;
  current_version: number;
}

export const toolLabel = (tool: Pick<ToolSummary, 'name' | 'display_name'>) =>
  tool.display_name || tool.name;

export type ToolEffect = 'read' | 'write';

/** 自己创建的工具详情（当前版本）。 */
export interface ToolDetail extends ToolSummary {
  /** 所属 MCP 连接；保存工具时固定连接的当前版本。 */
  mcp_connection_id: number | null;
  mcp_tool_name: string | null;
  effect: ToolEffect;
  /** 外部写工具须经管理员验收幂等契约后才能调用。 */
  write_contract_verified: boolean;
  requires_approval: boolean;
}

/** MCP 服务上发现的远端工具；read_only 为 null 表示远端未声明读写属性。 */
export interface DiscoveredTool {
  name: string;
  description: string;
  read_only: boolean | null;
}

/** 绑定 MCP 连接的工具；地址与凭据由连接提供。 */
export interface McpToolInput {
  display_name: string;
  description: string;
  mcp_connection_id: number;
  mcp_tool_name: string;
  visibility: Visibility;
  requires_approval: boolean;
  /** 省略时由后端按远端声明决定；远端未声明时只有管理员可确认为只读。 */
  effect?: ToolEffect;
}

/** 更新会发布新版本并重新绑定连接的当前版本，需带上工具当前版本号做并发保护。 */
export interface ToolChanges {
  display_name?: string;
  enabled?: boolean;
  effect?: ToolEffect;
  /** 只读工具须为 safe；更新时后端沿用上一版本的策略，改为只读需同时提交。 */
  recovery_policy?: 'safe' | 'manual';
  requires_approval?: boolean;
  visibility?: Visibility;
}

/** MCP 连接：一个外部业务系统的 MCP 服务（Streamable HTTP）。凭据只写不回显。 */
export interface McpConnection {
  id: number;
  name: string;
  version: number;
  enabled: boolean;
  url: string;
  has_credentials: boolean;
  /** 公开的工具使用带凭据的连接时须允许共享。 */
  share_credentials: boolean;
}

export interface McpConnectionInput {
  name: string;
  url: string;
  /** 留空表示保持原凭据。 */
  bearer_token?: string;
  share_credentials: boolean;
  enabled: boolean;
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
  createMcp: (input: McpToolInput) =>
    request<ToolDetail>('/tools', { method: 'POST', json: { kind: 'mcp', ...input } }),
  update: (tool: ToolDetail, changes: ToolChanges) =>
    request<ToolDetail>(`/tools/${tool.id}`, {
      method: 'PUT',
      json: { expected_version: tool.current_version, ...changes },
    }),
  remove: (id: number) => request<void>(`/tools/${id}`, { method: 'DELETE' }),
};

const connectionBody = (input: McpConnectionInput) => ({ transport: 'streamable_http', ...input });

/** MCP 连接只属于创建者；更新为整体替换，需提交全部字段与当前版本号。 */
export const connectionApi = {
  list: () => request<McpConnection[]>('/mcp-connections'),
  create: (input: McpConnectionInput) =>
    request<McpConnection>('/mcp-connections', { method: 'POST', json: connectionBody(input) }),
  update: (
    connection: McpConnection,
    input: McpConnectionInput & { clear_credentials?: boolean },
  ) =>
    request<McpConnection>(`/mcp-connections/${connection.id}`, {
      method: 'PUT',
      json: { expected_version: connection.version, ...connectionBody(input) },
    }),
  remove: (id: number) => request<void>(`/mcp-connections/${id}`, { method: 'DELETE' }),
  /** 使用已保存的凭据连接远端并列出工具。 */
  discover: (id: number) =>
    request<DiscoveredTool[]>(`/mcp-connections/${id}/discover`, { method: 'POST' }),
};
