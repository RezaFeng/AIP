import { randomUuid } from '@/utils/id';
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

/** 技能草稿：所有修改先进入草稿，发布后成为新版本；修订号用于并发保护。 */
export interface SkillDraft {
  revision: number;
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

export type ToolEffect = 'read' | 'write';

/**
 * 读写判断的来源：远端声明、所有者确认、未知（按写操作处理）或旧数据。
 * 远端声明的不可更改；其余可由所有者附理由确认为只读。
 */
export type EffectSource =
  'remote_read' | 'remote_write' | 'owner_read' | 'owner_write' | 'unknown' | 'legacy';

/** 审批方式：inherit 跟随连接器；writes 写操作需审批；always 每次都审批；never 无需审批。写操作始终需要审批。 */
export type ApprovalMode = 'inherit' | 'writes' | 'always' | 'never';

/** 自己创建的工具详情（当前版本）。 */
export interface ToolDetail extends ToolSummary {
  /** 所属 MCP 连接；保存工具时固定连接的当前版本。 */
  mcp_connection_id: number | null;
  mcp_tool_name: string | null;
  effect: ToolEffect;
  effect_source: EffectSource;
  approval_mode: ApprovalMode;
  callability: Callability;
}

/** 更新会发布新版本并重新绑定连接的当前版本，需带上工具当前版本号做并发保护。 */
export interface ToolChanges {
  display_name?: string;
  enabled?: boolean;
  approval_mode?: ApprovalMode;
  visibility?: Visibility;
  /** 所有者确认读写属性；确认为只读须附理由。 */
  effect?: ToolEffect;
  read_only_reason?: string;
}

/** 工具对当前用户的可调用状态：可直接调用 / 调用前需审批 / 不可调用（message 为原因，action 为建议）。 */
export interface Callability {
  status: 'direct' | 'approval_required' | 'blocked';
  message: string;
  action: string | null;
  /**
   * 生效的审批策略；constraints 为不受审批方式控制、强制审批的原因：
   * non_idempotent_write（未验收幂等契约的写操作）、untrusted_read_declaration（他人确认的只读）、
   * caller_requires_approval（本轮要求确认）、deployment_requires_approval（平台要求）。
   */
  policy?: { constraints: string[] };
}

/** 连接目录中的工具：当前发布版本及可调用状态。 */
export interface CatalogTool {
  tool_id: number;
  display_name: string;
  /** 模型调用标识：对话事件中的工具名即此标识。 */
  model_name: string;
  tool_version: number;
  callability: Callability;
}

/** 连接目录：我的连接与他人共享给我的连接，只含摘要与授权范围内的已发布工具。 */
export interface CatalogConnection {
  id: number;
  name: string;
  owner_id: number;
  enabled: boolean;
  tools: CatalogTool[];
}

export type McpAuthType = 'none' | 'bearer' | 'api_key';

/** 连接默认审批方式（工具可单独覆盖）。 */
export type ConnectionApprovalMode = Exclude<ApprovalMode, 'inherit'>;

/** MCP 连接：一个外部业务系统的 MCP 服务（Streamable HTTP）。密钥与敏感 Header 只写不回显。 */
export interface McpConnection {
  id: number;
  name: string;
  version: number;
  enabled: boolean;
  url: string;
  auth_type: McpAuthType;
  /** API Key 使用的 Header 名。 */
  api_key_header: string | null;
  /** 已保存 Bearer Token 或 API Key。 */
  has_auth_key: boolean;
  /** 已保存的普通 Header 名（值不回显）。 */
  header_names: string[];
  /** 已保存的敏感 Header 名（值不回显）。 */
  sensitive_header_names: string[];
  /** 密钥或敏感 Header 任一存在。 */
  has_credentials: boolean;
  /** 公开的工具使用带凭据的连接时须允许共享。 */
  share_credentials: boolean;
  approval_mode: ConnectionApprovalMode;
}

/**
 * 连接的整体配置。密钥留空表示保持；普通 Header 省略表示保持、提交即整体替换；
 * 敏感 Header 按名称合并，值为 null 删除。
 */
export interface McpConnectionInput {
  name: string;
  url: string;
  auth_type: McpAuthType;
  bearer_token?: string;
  api_key?: string;
  api_key_header?: string;
  headers?: Record<string, string>;
  sensitive_headers: Record<string, string | null>;
  share_credentials: boolean;
  enabled: boolean;
  approval_mode: ConnectionApprovalMode;
}

/** MCP 服务上发现的远端工具（只用于展示说明）。 */
export interface DiscoveredTool {
  name: string;
  description: string;
}

/** 远端工具相对已发布工具的变化：新增 / 有变化 / 远端已移除 / 无变化。 */
export type SyncState = 'added' | 'changed' | 'removed' | 'unchanged';

export interface SyncItem {
  /** 新增的远端工具为空。 */
  tool_id: number | null;
  remote_name: string;
  current_version: number | null;
  state: SyncState;
  /** 变化原因，如 schema、execution_config（连接配置变化）、disabled。 */
  changes: string[];
  /** 远端声明，readOnlyHint 为 true 表示只读。 */
  annotations: { readOnlyHint?: boolean };
  /** 曾由所有者确认为只读、定义已变化的工具，更新时须重新确认。 */
  requires_read_confirmation: boolean;
}

export interface SyncPreview {
  connection_version: number;
  items: SyncItem[];
  preview_hash: string;
}

export interface SyncResult {
  remote_name: string;
  tool_id: number | null;
  status: 'published' | 'disabled' | 'failed';
  message?: string;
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
  catalog: () => request<CatalogConnection[]>('/mcp-connections/catalog'),
  create: (input: McpConnectionInput) =>
    request<McpConnection>('/mcp-connections', { method: 'POST', json: connectionBody(input) }),
  update: (connection: McpConnection, input: McpConnectionInput) =>
    request<McpConnection>(`/mcp-connections/${connection.id}`, {
      method: 'PUT',
      json: { expected_version: connection.version, ...connectionBody(input) },
    }),
  remove: (id: number) => request<void>(`/mcp-connections/${id}`, { method: 'DELETE' }),
  /** 使用已保存的凭据列出远端工具（对比预览不含说明，展示时与之合并）。 */
  discover: (id: number) =>
    request<DiscoveredTool[]>(`/mcp-connections/${id}/discover`, { method: 'POST' }),
  /** 使用已保存的凭据连接远端，对比已发布的工具。 */
  syncPreview: (id: number) =>
    request<SyncPreview>(`/mcp-connections/${id}/sync-preview`, { method: 'POST' }),
  /** 发布预览中选定的工具（新增创建为私有工具，有变化的发布新版本）。 */
  sync: (id: number, preview: SyncPreview, items: SyncItem[], readOnlyReason?: string) =>
    request<{ items: SyncResult[] }>(`/mcp-connections/${id}/sync`, {
      method: 'POST',
      json: {
        request_id: randomUuid(),
        expected_version: preview.connection_version,
        preview_hash: preview.preview_hash,
        selections: items.map((item) => ({
          remote_name: item.remote_name,
          tool_id: item.tool_id ?? undefined,
          expected_version: item.current_version ?? undefined,
          ...(readOnlyReason && { effect: 'read', read_only_reason: readOnlyReason }),
        })),
      },
    }).then((result) => result.items),
};
