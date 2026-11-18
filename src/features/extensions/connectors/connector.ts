import type {
  DiscoveredTool,
  ToolChanges,
  ToolDetail,
  ToolEffect,
  Visibility,
} from '@/api/extensions';

export type Auth = 'none' | 'bearer' | 'apiKey';

/** 工具列表每页条数（远端工具可能多达上百个）。 */
export const TOOL_PAGE_SIZE = 10;

/** 连接配置表单（添加与编辑共用）。 */
export interface ConnectionValues {
  serverName?: string;
  url: string;
  auth: Auth;
  token?: string;
  visibility: Visibility;
  /** 公开且带凭据时，须明确允许他人使用该凭据。 */
  shareCredentials?: boolean;
}

/**
 * 连接器 = 同一 MCP 地址下的一组工具（ADR 0002）。y-point 没有“MCP 服务”实体，
 * serverName 以工具名前缀的形式保存，凭据与可见范围随每个工具分别保存。
 */
export interface Connector {
  url: string;
  /** 工具名前缀；未设置前缀的连接器为 undefined。 */
  serverName?: string;
  /** 展示名称：serverName，未设置时为地址的域名。 */
  name: string;
  tools: ToolDetail[];
  /** 全部工具公开时为公开，否则视为私有（修改时统一应用到全部工具）。 */
  visibility: Visibility;
  hasCredentials: boolean;
}

const hostOf = (url: string) => {
  try {
    return new URL(url).host;
  } catch {
    return url;
  }
};

/** 远端工具名转为 y-point 工具名的规范形式（小写字母开头，仅小写字母、数字、下划线）。 */
const normalize = (name: string) => {
  const snake = name
    .replace(/([a-z0-9])([A-Z])/g, '$1_$2')
    .toLowerCase()
    .replace(/[^a-z0-9]+/g, '_')
    .replace(/^_+|_+$/g, '');
  return /^[a-z]/.test(snake) ? snake : `tool_${snake}`;
};

/** 从工具名反推前缀：工具名 = 前缀_规范化的远端工具名。 */
function prefixOf(tool: ToolDetail) {
  const suffix = `_${normalize(tool.mcp_tool_name ?? '')}`;
  return tool.name.length > suffix.length && tool.name.endsWith(suffix)
    ? tool.name.slice(0, -suffix.length)
    : undefined;
}

export function groupConnectors(tools: ToolDetail[]): Connector[] {
  const byUrl = new Map<string, ToolDetail[]>();
  for (const tool of tools) {
    if (!tool.mcp_url) continue;
    byUrl.set(tool.mcp_url, [...(byUrl.get(tool.mcp_url) ?? []), tool]);
  }
  return [...byUrl].map(([url, group]) => {
    const serverName = prefixOf(group[0]);
    return {
      url,
      serverName,
      name: serverName ?? hostOf(url),
      tools: group,
      visibility: group.every((t) => t.visibility === 'public') ? 'public' : 'private',
      hasCredentials: group.some((t) => t.has_credentials),
    };
  });
}

/** 编辑表单的初始值。 */
export const connectionValuesOf = (connector: Connector): ConnectionValues => ({
  serverName: connector.serverName,
  url: connector.url,
  auth: connector.hasCredentials ? 'bearer' : 'none',
  visibility: connector.visibility,
  shareCredentials: connector.tools.some((t) => t.share_credentials),
});

/**
 * 编辑表单相对连接器的修改，应用到其下每个工具；没有修改时为 undefined。
 * Token 留空表示保持原凭据；公开且带凭据时须同时授权共享凭据（后端要求）。
 */
export function connectionChanges(
  connector: Connector,
  values: ConnectionValues,
): ToolChanges | undefined {
  const changes: ToolChanges = {};
  const url = values.url.trim();
  if (url !== connector.url) changes.mcp_url = url;
  if (values.auth === 'none' && connector.hasCredentials) changes.clear_mcp_credentials = true;
  if (values.auth === 'bearer' && values.token) changes.mcp_bearer_token = values.token;
  if (values.visibility !== connector.visibility) changes.visibility = values.visibility;
  if (Object.keys(changes).length === 0) return undefined;
  const withCredentials =
    values.auth === 'bearer' && Boolean(values.token || connector.hasCredentials);
  if (values.visibility === 'public' && withCredentials) changes.share_credentials = true;
  return changes;
}

/**
 * 远端声明的读写属性；未声明时按写操作处理（与后端一致），只有管理员可在核对后确认为只读。
 * 写操作默认调用前需审批。
 */
export const declaredEffect = (tool: DiscoveredTool): ToolEffect =>
  tool.read_only === true ? 'read' : 'write';

/**
 * 生成 y-point 工具名：有 serverName 时作为前缀，最长 64 字符，与已有名称重复时追加序号。
 * 例：serverName “deepwiki” + 远端 “askQuestion” → deepwiki_ask_question。
 */
export function toolNameFor(remote: string, serverName: string | undefined, taken: Set<string>) {
  const base = normalize(serverName ? `${serverName}_${remote}` : remote).slice(0, 64);
  let name = base;
  for (let n = 2; taken.has(name); n++) name = `${base.slice(0, 60)}_${n}`;
  return name;
}

/** serverName 的规范形式（与工具名同样的字符规则）。 */
export const normalizeServerName = (value: string) => normalize(value).slice(0, 32);

/** 工具说明必填且不超过 1024 字；远端没有说明时用远端工具名。 */
export const descriptionFor = (tool: DiscoveredTool) =>
  (tool.description.trim() || tool.name).slice(0, 1024);

/** 局域网、本机等非公网地址的字面量；y-point 目前只允许连接公网 HTTPS。 */
export function isPrivateHost(url: string) {
  let host: string;
  try {
    host = new URL(url).hostname.replace(/^\[|\]$/g, '');
  } catch {
    return false;
  }
  return (
    host === 'localhost' ||
    /^(10|127)\./.test(host) ||
    /^192\.168\./.test(host) ||
    /^172\.(1[6-9]|2\d|3[01])\./.test(host) ||
    /^169\.254\./.test(host) ||
    /^(fc|fd|fe80)/i.test(host) ||
    host === '::1'
  );
}
