import type {
  Callability,
  ConnectionApprovalMode,
  McpAuthType,
  McpConnection,
  McpConnectionCreateInput,
  McpConnectionTool,
  McpConnectionUpdateInput,
  ToolEffect,
} from '@/api/extensions';

/** 工具列表每页条数（远端工具可能多达上百个）。 */
export const TOOL_PAGE_SIZE = 10;

/**
 * 额外 Header：值只写不回显。新增的一律作为敏感 Header 保存；saved 为已保存项的类型，
 * 值留空表示保持不变（普通 Header 只能整体替换，修改其中任一项时须重填其余普通 Header 的值）。
 */
export interface HeaderValue {
  name: string;
  value?: string;
  saved?: 'secret' | 'plain';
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
  stateful: boolean;
  /** 只在编辑时显示，添加的连接器默认启用。 */
  enabled?: boolean;
}

export const DEFAULT_API_KEY_HEADER = 'X-API-Key';

/** 表单初始值：添加时为空白配置，编辑时取连接当前配置。 */
export const connectionValuesOf = (connection?: McpConnection): ConnectionValues =>
  connection
    ? {
        name: connection.name,
        url: connection.url ?? '',
        auth: (connection.auth_type as McpAuthType | null | undefined) ?? 'none',
        apiKeyHeader: connection.api_key_header ?? DEFAULT_API_KEY_HEADER,
        headers: [
          ...(connection.header_names ?? []).map((name) => ({ name, saved: 'plain' as const })),
          ...(connection.sensitive_header_names ?? []).map((name) => ({
            name,
            saved: 'secret' as const,
          })),
        ],
        approvalMode: (connection.approval_mode as ConnectionApprovalMode | undefined) ?? 'writes',
        stateful: Boolean(connection.stateful),
        enabled: connection.enabled,
      }
    : {
        name: '',
        url: '',
        auth: 'none',
        apiKeyHeader: DEFAULT_API_KEY_HEADER,
        headers: [],
        approvalMode: 'writes',
        stateful: false,
      };

/** 是否须重新填写密钥：首次使用该鉴权方式，或更换了鉴权方式（后端会丢弃原密钥）。 */
export const needsSecret = (auth: McpAuthType, connection?: McpConnection) =>
  auth !== 'none' && !(connection?.has_auth_key && connection.auth_type === auth);

/** Header 名称不区分大小写，后端按小写保存。 */
const headerKey = (name: string) => name.trim().toLowerCase();

/** 后端保留的 Header（协议控制、代理与同源相关），不能自定义。 */
const RESERVED_HEADERS = new Set([
  'authorization',
  'proxy-authorization',
  'host',
  'connection',
  'content-length',
  'content-type',
  'accept',
  'accept-encoding',
  'transfer-encoding',
  'upgrade',
  'te',
  'trailer',
  'keep-alive',
  'cookie',
  'set-cookie',
  'origin',
  'referer',
  'user-agent',
]);
const RESERVED_PREFIXES = ['mcp-', 'sec-', 'proxy-', 'x-forwarded-', 'forwarded'];

/** Header 名称的校验（与后端规则一致）：合法字符、保留字段、大小写重复、与 API Key 同名。 */
export function headerNameError(name: string, others: string[], apiKeyHeader?: string) {
  const key = headerKey(name);
  if (!/^[!#$%&'*+.^_`|~0-9A-Za-z-]{1,64}$/.test(name.trim())) return '名称含不支持的字符';
  if (RESERVED_HEADERS.has(key) || RESERVED_PREFIXES.some((p) => key.startsWith(p)))
    return '该名称为保留字段';
  if (others.some((other) => headerKey(other) === key)) return '名称重复（不区分大小写）';
  if (apiKeyHeader && headerKey(apiKeyHeader) === key) return '与 API Key 的 Header 同名';
  return undefined;
}

/** 普通 Header 是否有修改：移除了已保存项或填写了新值（只能整体替换，须重填全部值）。 */
export const plainHeadersChanged = (headers: HeaderValue[], connection?: McpConnection) => {
  const plain = headers.filter((h) => h.saved === 'plain');
  return plain.length !== (connection?.header_names?.length ?? 0) || plain.some((h) => h.value);
};

/** Header 的变化：敏感 Header 按名称合并（移除的已保存项置为 null），普通 Header 有修改时整体提交。 */
function headerChanges(values: ConnectionValues, connection?: McpConnection) {
  const secrets: Record<string, string | null> = {};
  for (const header of values.headers) {
    if (header.saved !== 'plain' && header.value) secrets[headerKey(header.name)] = header.value;
  }
  const kept = new Set(values.headers.map((h) => headerKey(h.name)));
  for (const name of connection?.sensitive_header_names ?? []) {
    if (!kept.has(name)) secrets[name] = null;
  }
  const plain = values.headers.filter((h) => h.saved === 'plain');
  return {
    sensitive_headers: secrets,
    headers: plainHeadersChanged(values.headers, connection)
      ? Object.fromEntries(plain.map((h) => [headerKey(h.name), h.value ?? '']))
      : undefined,
  };
}

/** 构造新建连接请求体。 */
export function connectionCreateInput(values: ConnectionValues): McpConnectionCreateInput {
  const secret = values.secret?.trim() || undefined;
  const { sensitive_headers, headers } = headerChanges(values);
  return {
    name: values.name.trim(),
    transport: 'streamable_http',
    url: values.url.trim(),
    auth_type: values.auth,
    ...(values.auth !== 'none' && secret ? { secret } : {}),
    api_key_header:
      values.auth === 'api_key' && values.apiKeyHeader ? headerKey(values.apiKeyHeader) : null,
    headers: headers ?? {},
    sensitive_headers,
    share_credentials: false,
    enabled: true,
    stateful: values.stateful,
    approval_mode: values.approvalMode,
  };
}

/** 构造局部更新连接请求体（JSON Merge Patch：密钥留空省略表示保留）。 */
export function connectionUpdateInput(
  values: ConnectionValues,
  connection: McpConnection,
): McpConnectionUpdateInput {
  const secret = values.secret?.trim() || undefined;
  const { sensitive_headers, headers } = headerChanges(values, connection);
  return {
    name: values.name.trim(),
    url: values.url.trim(),
    auth_type: values.auth,
    ...(values.auth !== 'none' && secret ? { secret } : {}),
    api_key_header:
      values.auth === 'api_key' && values.apiKeyHeader ? headerKey(values.apiKeyHeader) : null,
    ...(headers !== undefined ? { headers } : {}),
    ...(Object.keys(sensitive_headers).length > 0 ? { sensitive_headers } : {}),
    enabled: values.enabled ?? connection.enabled,
    stateful: values.stateful,
    approval_mode: values.approvalMode,
  };
}

/** 表单相对已保存连接是否有修改（填写密钥或 Header 值即视为修改）。 */
export function connectionChanged(values: ConnectionValues, connection: McpConnection) {
  const input = connectionUpdateInput(values, connection);
  return (
    Boolean(input.secret) ||
    Boolean(input.sensitive_headers && Object.keys(input.sensitive_headers).length > 0) ||
    input.headers !== undefined ||
    input.name !== connection.name ||
    input.url !== connection.url ||
    input.auth_type !== connection.auth_type ||
    (input.auth_type === 'api_key' && input.api_key_header !== connection.api_key_header) ||
    input.enabled !== connection.enabled ||
    input.stateful !== Boolean(connection.stateful) ||
    input.approval_mode !== connection.approval_mode
  );
}

/** 安全解析工具副作用枚举。 */
export const toolEffectOf = (tool: McpConnectionTool): ToolEffect =>
  tool.effect === 'read' ? 'read' : 'write';

/** 安全解析工具可调用状态。 */
export function callabilityOf(tool: McpConnectionTool): Callability | null {
  const raw = tool.callability as Partial<Callability> | null | undefined;
  if (!raw || typeof raw.status !== 'string') return null;
  if (raw.status !== 'direct' && raw.status !== 'approval_required' && raw.status !== 'blocked') {
    return null;
  }
  return {
    status: raw.status,
    message: typeof raw.message === 'string' ? raw.message : '',
    action: typeof raw.action === 'string' ? raw.action : null,
    policy: raw.policy,
  };
}
