import type {
  ApprovalMode,
  Callability,
  ConnectionApprovalMode,
  McpAuthType,
  McpConnection,
  McpConnectionCreateInput,
  McpConnectionTool,
  McpConnectionUpdateInput,
  McpUserBindingMode,
  ToolEffect,
  Visibility,
} from '@/api/extensions';
import type { AssetOwnerScope } from '@/api/governance';

/** 工具列表每页条数（远端工具可能多达上百个）。 */
export const TOOL_PAGE_SIZE = 10;

/** 后端合计最多 16 个额外 Header。 */
export const MAX_HEADERS = 16;

export const DEFAULT_API_KEY_HEADER = 'X-API-Key';

export const USER_BINDING_MODE_LABELS: Record<McpUserBindingMode, string> = {
  none: '免绑定',
  pairing_code: '配对码',
  oauth_redirect: 'OAuth 授权',
  user_secret: '个人密钥',
  upstream_4a_token: '4A 令牌透传',
};

export const APPROVAL_MODE_LABELS: Record<ConnectionApprovalMode, string> = {
  read_only: '只读',
  controlled_write: '人工审批',
  auto_approve: '自动审批',
};

export const AGENT_APPROVAL_MODE_LABELS: Record<ApprovalMode, string> = {
  inherit: '继承连接器',
  ...APPROVAL_MODE_LABELS,
};

export interface ConnectorPrivilegeFlags {
  isPlatformAdmin: boolean;
  canIdentityPassthrough: boolean;
  can4aPassthrough: boolean;
}

const APPROVAL_TIER_RANK: Record<ConnectionApprovalMode, number> = {
  read_only: 0,
  controlled_write: 1,
  auto_approve: 2,
};

/** 安全解析连接器权限上限（禁止 inherit，回退至受控人工审批）。 */
export function connectionApprovalModeOf(raw?: string | null): ConnectionApprovalMode {
  if (raw === 'read_only' || raw === 'controlled_write' || raw === 'auto_approve') {
    return raw;
  }
  return 'controlled_write';
}

/** 安全解析 Agent-MCP 绑定权限档位。 */
export function approvalModeOf(raw?: string | null): ApprovalMode {
  if (
    raw === 'inherit' ||
    raw === 'read_only' ||
    raw === 'controlled_write' ||
    raw === 'auto_approve'
  ) {
    return raw;
  }
  return 'inherit';
}

/** 按连接器上限单调收紧 Agent-MCP 绑定权限档位。 */
export function resolveBindingApprovalMode(
  bindingMode: ApprovalMode,
  connectionCeiling?: ConnectionApprovalMode,
): ConnectionApprovalMode | undefined {
  if (!connectionCeiling) {
    return bindingMode === 'inherit' ? undefined : bindingMode;
  }
  if (bindingMode === 'inherit') return connectionCeiling;
  return APPROVAL_TIER_RANK[bindingMode] < APPROVAL_TIER_RANK[connectionCeiling]
    ? bindingMode
    : connectionCeiling;
}

/**
 * 额外 Header：值只写不回显。新增的一律作为敏感 Header 保存；saved 为已保存项的类型，
 * 值留空表示保持不变（普通 Header 只能整体替换，修改其中任一项时须重填其余普通 Header 的值）。
 */
export interface HeaderValue {
  name: string;
  value?: string;
  saved?: 'secret' | 'plain';
}

/** 连接配置表单（添加与编辑共用；共享发布已迁移至统一治理抽屉，不再写入 visibility）。 */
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
  scope: AssetOwnerScope;
  propagateUserIdentity: boolean;
  userBindingMode: McpUserBindingMode;
  shareCredentials: boolean;
  /** 只在编辑时显示，添加的连接器默认启用。 */
  enabled?: boolean;
}

/** 安全解析连接器可见范围（只读展示用，后端已移除写入字段）。 */
export const visibilityOf = (connection: Pick<McpConnection, 'visibility'>): Visibility =>
  connection.visibility === 'public' ? 'public' : 'private';

/** 安全解析连接器调用者个人绑定模式。 */
export function bindingModeOf(
  connection: Pick<McpConnection, 'user_binding_mode'>,
): McpUserBindingMode {
  const mode = connection.user_binding_mode;
  if (
    mode === 'pairing_code' ||
    mode === 'oauth_redirect' ||
    mode === 'user_secret' ||
    mode === 'upstream_4a_token'
  ) {
    return mode;
  }
  return 'none';
}

/** 是否为远端委托个人绑定模式（后端自动隐含开启身份透传，并按服务基地址派生绑定接口）。 */
export const isRemoteBindingMode = (mode: McpUserBindingMode) =>
  mode === 'pairing_code' || mode === 'oauth_redirect';

/** 是否启用了个人绑定（为 false 时前端不展示个人绑定入口）。 */
export function hasPersonalBinding(connection: Pick<McpConnection, 'user_binding_mode'>) {
  const mode = bindingModeOf(connection);
  return mode !== 'none' && mode !== 'upstream_4a_token';
}

/** 是否按调用者身份运行（开启身份透传或启用个人绑定，均自动禁用共享连接凭据）。 */
export const isPerUserMode = (
  values: Pick<ConnectionValues, 'propagateUserIdentity' | 'userBindingMode'>,
) => values.propagateUserIdentity || values.userBindingMode !== 'none';

/** 表单提交后该连接器是否包含主密钥或敏感请求头等静态连接凭据。 */
export function hasStaticCredentials(
  values: Pick<ConnectionValues, 'auth' | 'secret' | 'headers'>,
  connection?: McpConnection,
) {
  const hasPrimaryKey =
    values.auth !== 'none' &&
    (Boolean(values.secret?.trim()) ||
      Boolean(connection?.has_auth_key && connection.auth_type === values.auth));
  const hasSensitiveHeaders = values.headers.some(
    (h) => h.saved === 'secret' || (h.saved !== 'plain' && Boolean(h.value?.trim())),
  );
  return hasPrimaryKey || hasSensitiveHeaders;
}

/** 表单初始值：添加时为空白配置，编辑时取连接当前配置。 */
export const connectionValuesOf = (connection?: McpConnection): ConnectionValues =>
  connection
    ? {
        name: connection.name,
        url: connection.url ?? '',
        auth: (connection.auth_type as McpAuthType | null | undefined) ?? 'none',
        secret: '',
        apiKeyHeader: connection.api_key_header ?? DEFAULT_API_KEY_HEADER,
        headers: [
          ...(connection.header_names ?? []).map((name) => ({ name, saved: 'plain' as const })),
          ...(connection.sensitive_header_names ?? []).map((name) => ({
            name,
            saved: 'secret' as const,
          })),
        ],
        approvalMode: connectionApprovalModeOf(connection.approval_mode),
        stateful: Boolean(connection.stateful),
        scope: connection.owner_scope,
        propagateUserIdentity: Boolean(connection.propagate_user_identity),
        userBindingMode: bindingModeOf(connection),
        shareCredentials: Boolean(connection.share_credentials),
        enabled: connection.enabled,
      }
    : {
        name: '',
        url: '',
        auth: 'none',
        secret: '',
        apiKeyHeader: DEFAULT_API_KEY_HEADER,
        headers: [],
        approvalMode: 'controlled_write',
        stateful: false,
        scope: 'tenant',
        propagateUserIdentity: false,
        userBindingMode: 'none',
        shareCredentials: false,
      };

/**
 * 是否须填写主密钥：
 * - 无鉴权不需密钥；
 * - 编辑时保持同一种鉴权方式且已保存密钥，可留空保持不变；
 * - 个人密钥模式（未开身份透传）下连接级主密钥选填；
 * - 开启调用者身份透传或常规鉴权连接首次配置/更换鉴权方式时必填。
 */
export function needsSecret(
  auth: McpAuthType,
  connection?: McpConnection,
  userBindingMode: McpUserBindingMode = 'none',
  propagateUserIdentity = false,
) {
  if (auth === 'none') return false;
  if (connection?.has_auth_key && connection.auth_type === auth) return false;
  if (propagateUserIdentity) return true;
  if (userBindingMode === 'user_secret') return false;
  return true;
}

/** 校验 HTTP/HTTPS 服务地址（支持不带路径的基地址或完整端点地址，与后端 _validate_mcp_url 规则一致）。 */
export function validateEndpointUrl(value: string, label = '地址') {
  const raw = value.trim();
  if (!raw) return `请输入${label}`;
  if (raw.length > 512) return `${label}最多 512 个字符`;
  if (/\s/.test(raw) || [...raw].some((c) => c.charCodeAt(0) < 32 || c.charCodeAt(0) === 127)) {
    return `${label}不能包含空白或控制字符`;
  }
  if (raw.includes('#')) return `${label}不能包含 # 片段`;
  try {
    const parsed = new URL(raw);
    if (parsed.protocol !== 'http:' && parsed.protocol !== 'https:') {
      return '仅支持 HTTP 或 HTTPS 地址';
    }
    if (!parsed.hostname) return `${label}格式不正确`;
    if (parsed.username || parsed.password) return `${label}不能包含内嵌凭据`;
    if (parsed.port) {
      const port = Number(parsed.port);
      if (!Number.isInteger(port) || port < 1 || port > 65535) return `${label}端口范围为 1–65535`;
    }
    return undefined;
  } catch {
    return `${label}格式不正确`;
  }
}

const SECRET_ASCII = /^[\x21-\x7E]+$/;

/** 校验主密钥字符集与字节上限（与后端规则一致：可打印非空 ASCII，≤ 8192 字节）。 */
export function validateSecretValue(value: string) {
  if (!SECRET_ASCII.test(value)) return '密钥须为不含空格的英文字母、数字或符号';
  if (new TextEncoder().encode(value).length > 8192) return '密钥长度超过上限';
  return undefined;
}

/** Header 名称不区分大小写，后端按小写保存。 */
export const headerKey = (name: string) => name.trim().toLowerCase();

/** 后端保留的 Header（协议控制、代理、同源与平台身份透传相关），不能自定义。 */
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
const RESERVED_PREFIXES = ['mcp-', 'sec-', 'proxy-', 'x-forwarded-', 'forwarded', 'x-y-point-'];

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

const DEFAULT_PRIVILEGES: ConnectorPrivilegeFlags = {
  isPlatformAdmin: false,
  canIdentityPassthrough: false,
  can4aPassthrough: false,
};

/** 构造新建连接请求体。 */
export function connectionCreateInput(
  values: ConnectionValues,
  privileges: ConnectorPrivilegeFlags = DEFAULT_PRIVILEGES,
): McpConnectionCreateInput {
  const secret = values.secret?.trim() || undefined;
  const { sensitive_headers, headers } = headerChanges(values);
  const canIdentity = privileges.isPlatformAdmin || privileges.canIdentityPassthrough;
  const can4a = privileges.isPlatformAdmin || privileges.can4aPassthrough;
  let userBindingMode = values.userBindingMode;
  if (!canIdentity && isRemoteBindingMode(userBindingMode)) userBindingMode = 'none';
  if (!can4a && userBindingMode === 'upstream_4a_token') userBindingMode = 'none';

  const propagateUserIdentity =
    canIdentity && userBindingMode !== 'user_secret'
      ? isRemoteBindingMode(userBindingMode) || values.propagateUserIdentity
      : false;
  const perUser = propagateUserIdentity || userBindingMode !== 'none';
  const shareCredentials = perUser
    ? false
    : hasStaticCredentials(values)
      ? values.shareCredentials
      : false;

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
    share_credentials: shareCredentials,
    enabled: true,
    stateful: values.stateful,
    approval_mode: values.approvalMode,
    scope: privileges.isPlatformAdmin && values.scope === 'platform' ? 'platform' : 'tenant',
    propagate_user_identity: propagateUserIdentity,
    user_binding_mode: userBindingMode,
  };
}

/** 构造局部更新连接请求体（JSON Merge Patch：密钥留空省略表示保留）。 */
export function connectionUpdateInput(
  values: ConnectionValues,
  connection: McpConnection,
  privileges: ConnectorPrivilegeFlags = DEFAULT_PRIVILEGES,
): McpConnectionUpdateInput {
  const secret = values.secret?.trim() || undefined;
  const { sensitive_headers, headers } = headerChanges(values, connection);
  const canIdentity = privileges.isPlatformAdmin || privileges.canIdentityPassthrough;
  const can4a = privileges.isPlatformAdmin || privileges.can4aPassthrough;

  let userBindingMode = values.userBindingMode;
  if (!canIdentity && isRemoteBindingMode(userBindingMode)) {
    userBindingMode = bindingModeOf(connection);
  }
  if (!can4a && userBindingMode === 'upstream_4a_token') {
    userBindingMode = bindingModeOf(connection);
  }

  const propagateUserIdentity = canIdentity
    ? userBindingMode === 'user_secret'
      ? false
      : isRemoteBindingMode(userBindingMode) || values.propagateUserIdentity
    : Boolean(connection.propagate_user_identity);
  const perUser = propagateUserIdentity || userBindingMode !== 'none';
  const shareCredentials = perUser
    ? false
    : hasStaticCredentials(values, connection)
      ? values.shareCredentials
      : false;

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
    share_credentials: shareCredentials,
    user_binding_mode: userBindingMode,
    ...(canIdentity ? { propagate_user_identity: propagateUserIdentity } : {}),
  };
}

/** 表单相对已保存连接是否有修改（填写密钥或 Header 值即视为修改）。 */
export function connectionChanged(
  values: ConnectionValues,
  connection: McpConnection,
  privileges: ConnectorPrivilegeFlags = DEFAULT_PRIVILEGES,
) {
  const input = connectionUpdateInput(values, connection, privileges);
  const canIdentity = privileges.isPlatformAdmin || privileges.canIdentityPassthrough;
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
    input.approval_mode !== connection.approval_mode ||
    input.share_credentials !== Boolean(connection.share_credentials) ||
    input.user_binding_mode !== bindingModeOf(connection) ||
    (canIdentity && input.propagate_user_identity !== Boolean(connection.propagate_user_identity))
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
