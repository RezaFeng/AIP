import type {
  DiscoveredTool,
  McpConnection,
  McpConnectionInput,
  ToolDetail,
  ToolEffect,
  Visibility,
} from '@/api/extensions';

export type Auth = 'none' | 'bearer';

/** 工具列表每页条数（远端工具可能多达上百个）。 */
export const TOOL_PAGE_SIZE = 10;

/** 连接配置表单（添加与编辑共用）。 */
export interface ConnectionValues {
  name: string;
  url: string;
  auth: Auth;
  token?: string;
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

/** 表单初始值：添加时为空白配置，编辑时取连接器当前配置。 */
export const connectionValuesOf = (connector?: Connector): ConnectionValues =>
  connector
    ? {
        name: connector.connection.name,
        url: connector.connection.url,
        auth: connector.connection.has_credentials ? 'bearer' : 'none',
        visibility: connector.visibility,
        shareCredentials: connector.connection.share_credentials,
        enabled: connector.connection.enabled,
      }
    : { name: '', url: '', auth: 'none', visibility: 'private' };

/** 表单对应的连接请求体与是否清除凭据。Token 留空表示保持原凭据。 */
export function connectionInput(values: ConnectionValues, current?: McpConnection) {
  const bearer = values.auth === 'bearer';
  const input: McpConnectionInput = {
    name: values.name.trim(),
    url: values.url.trim(),
    bearer_token: bearer && values.token ? values.token : undefined,
    // 公开且带凭据时由用户在表单中授权共享（后端要求）
    share_credentials: values.visibility === 'public' && bearer && Boolean(values.shareCredentials),
    enabled: values.enabled ?? true,
  };
  return { input, clear: !bearer && Boolean(current?.has_credentials) };
}

/** 表单相对已保存连接是否有修改（Token 填写即视为修改）。 */
export function connectionChanged(values: ConnectionValues, connection: McpConnection) {
  const { input, clear } = connectionInput(values, connection);
  return (
    clear ||
    Boolean(input.bearer_token) ||
    input.name !== connection.name ||
    input.url !== connection.url ||
    input.share_credentials !== connection.share_credentials ||
    input.enabled !== connection.enabled
  );
}

/** 工具的显示名称：连接器名称 · 远端工具名（同一用户下显示名称不能重复）。 */
export const toolDisplayName = (connectorName: string, remote: string) =>
  `${connectorName} · ${remote}`.slice(0, 128);

/**
 * 远端声明的读写属性；未声明时按写操作处理（与后端一致），只有管理员可在核对后确认为只读。
 * 写操作默认调用前需审批。
 */
export const declaredEffect = (tool: DiscoveredTool): ToolEffect =>
  tool.read_only === true ? 'read' : 'write';

/** 工具说明必填且不超过 1024 字；远端没有说明时用远端工具名。 */
export const descriptionFor = (tool: DiscoveredTool) =>
  (tool.description.trim() || tool.name).slice(0, 1024);

/**
 * 依次执行对每个工具的操作：远端偶发失败时继续处理其余工具，最后汇总报错，
 * 避免中途停下造成更多工具处于不一致的状态；再次操作即可重试。
 */
export async function forEachTool(
  tools: ToolDetail[],
  action: (tool: ToolDetail) => Promise<unknown>,
  verb: string,
) {
  const failures: string[] = [];
  for (const tool of tools) {
    try {
      await action(tool);
    } catch (error) {
      failures.push(`${tool.mcp_tool_name}：${(error as Error).message}`);
    }
  }
  if (failures.length) {
    throw new Error(`${failures.length} 个工具${verb}失败，请重试（${failures.join('；')}）`);
  }
}
