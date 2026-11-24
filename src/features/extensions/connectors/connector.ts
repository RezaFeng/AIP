import type {
  ConnectionApprovalMode,
  McpAuthType,
  McpConnection,
  McpConnectionInput,
  SyncItem,
  ToolDetail,
  ToolEffect,
  Visibility,
} from '@/api/extensions';

/** 工具列表每页条数（远端工具可能多达上百个）。 */
export const TOOL_PAGE_SIZE = 10;

/** 额外 Header：值只写不回显；saved 为已保存的项，值留空表示保持不变。 */
export interface HeaderValue {
  name: string;
  value?: string;
  saved?: boolean;
}

/** 连接配置表单（添加与编辑共用）。 */
export interface ConnectionValues {
  name: string;
  url: string;
  auth: McpAuthType;
  /** Bearer Token 或 API Key，留空表示保持已保存的密钥。 */
  secret?: string;
  apiKeyHeader?: string;
  headers: HeaderValue[];
  approvalMode: ConnectionApprovalMode;
  visibility: Visibility;
  /** 公开且带凭据时，须明确允许他人使用该凭据。 */
  shareCredentials?: boolean;
  /** 只在编辑时显示，添加的连接器默认启用。 */
  enabled?: boolean;
}

/**
 * 连接器 = 一个 MCP 连接及绑定它的工具（ADR 0003）。连接没有可见范围，
 * 可见范围保存在每个工具上，由连接器统一设置。
 */
export interface Connector {
  connection: McpConnection;
  tools: ToolDetail[];
  /** 全部工具公开时为公开，否则视为私有（修改时统一应用到全部工具）。 */
  visibility: Visibility;
}

export function groupConnectors(connections: McpConnection[], tools: ToolDetail[]): Connector[] {
  return connections.map((connection) => {
    const own = tools.filter((t) => t.mcp_connection_id === connection.id);
    return {
      connection,
      tools: own,
      visibility: own.length && own.every((t) => t.visibility === 'public') ? 'public' : 'private',
    };
  });
}

export const DEFAULT_API_KEY_HEADER = 'X-API-Key';

/** 表单初始值：添加时为空白配置，编辑时取连接器当前配置。 */
export const connectionValuesOf = (connector?: Connector): ConnectionValues =>
  connector
    ? {
        name: connector.connection.name,
        url: connector.connection.url,
        auth: connector.connection.auth_type,
        apiKeyHeader: connector.connection.api_key_header ?? DEFAULT_API_KEY_HEADER,
        headers: connector.connection.sensitive_header_names.map((name) => ({ name, saved: true })),
        approvalMode: connector.connection.approval_mode,
        visibility: connector.visibility,
        shareCredentials: connector.connection.share_credentials,
        enabled: connector.connection.enabled,
      }
    : {
        name: '',
        url: '',
        auth: 'none',
        apiKeyHeader: DEFAULT_API_KEY_HEADER,
        headers: [],
        approvalMode: 'writes',
        visibility: 'private',
      };

/** 是否须重新填写密钥：首次使用该鉴权方式，或更换了鉴权方式（后端会丢弃原密钥）。 */
export const needsSecret = (auth: McpAuthType, connection?: McpConnection) =>
  auth !== 'none' && !(connection?.has_auth_key && connection.auth_type === auth);

/** 保存后是否带凭据（密钥或敏感 Header）：公开时须授权共享。 */
export const hasCredentials = (values: Pick<ConnectionValues, 'auth' | 'headers'>) =>
  values.auth !== 'none' || values.headers.length > 0;

/** Header 名称不区分大小写，后端按小写保存。 */
const headerKey = (name: string) => name.trim().toLowerCase();

/** 敏感 Header 的变化：填写了值的写入，移除的已保存项置为 null。 */
function headerChanges(values: ConnectionValues, connection?: McpConnection) {
  const changes: Record<string, string | null> = {};
  for (const header of values.headers) {
    if (header.value) changes[headerKey(header.name)] = header.value;
  }
  const kept = new Set(values.headers.map((h) => headerKey(h.name)));
  for (const name of connection?.sensitive_header_names ?? []) {
    if (!kept.has(name)) changes[name] = null;
  }
  return changes;
}

/** 表单对应的连接请求体。密钥留空表示保持原密钥；额外 Header 一律作为敏感 Header 保存。 */
export function connectionInput(
  values: ConnectionValues,
  connection?: McpConnection,
): McpConnectionInput {
  const secret = values.secret?.trim() || undefined;
  return {
    name: values.name.trim(),
    url: values.url.trim(),
    auth_type: values.auth,
    bearer_token: values.auth === 'bearer' ? secret : undefined,
    api_key: values.auth === 'api_key' ? secret : undefined,
    api_key_header:
      values.auth === 'api_key' && values.apiKeyHeader ? headerKey(values.apiKeyHeader) : undefined,
    sensitive_headers: headerChanges(values, connection),
    // 公开且带凭据时由用户在表单中授权共享（后端要求）
    share_credentials:
      values.visibility === 'public' && hasCredentials(values) && Boolean(values.shareCredentials),
    enabled: values.enabled ?? true,
    approval_mode: values.approvalMode,
  };
}

/** 表单相对已保存连接是否有修改（填写密钥或 Header 值即视为修改）。 */
export function connectionChanged(values: ConnectionValues, connection: McpConnection) {
  const input = connectionInput(values, connection);
  return (
    Boolean(input.bearer_token || input.api_key) ||
    Object.keys(input.sensitive_headers).length > 0 ||
    input.name !== connection.name ||
    input.url !== connection.url ||
    input.auth_type !== connection.auth_type ||
    (input.auth_type === 'api_key' && input.api_key_header !== connection.api_key_header) ||
    input.share_credentials !== connection.share_credentials ||
    input.enabled !== connection.enabled ||
    input.approval_mode !== connection.approval_mode
  );
}

/** 工具的显示名称：连接器名称 · 远端工具名（同一用户下显示名称不能重复）。 */
export const toolDisplayName = (connectorName: string, remote: string) =>
  `${connectorName} · ${remote}`.slice(0, 128);

/** 远端声明的读写属性；未声明时按写操作处理（与后端一致）。 */
export const declaredEffect = (item: SyncItem): ToolEffect =>
  item.annotations.readOnlyHint === true ? 'read' : 'write';

/** 汇总逐个工具操作的失败：部分失败时继续处理其余工具，再次操作即可重试。 */
export function throwFailures(failures: string[], verb: string) {
  if (failures.length) {
    throw new Error(`${failures.length} 个工具${verb}失败，请重试（${failures.join('；')}）`);
  }
}
