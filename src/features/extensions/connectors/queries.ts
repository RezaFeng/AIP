import { useQuery, useQueryClient } from '@tanstack/react-query';
import { useCallback } from 'react';
import {
  connectionApi,
  toolApi,
  type McpConnection,
  type ToolDetail,
  type SyncItem,
  type SyncPreview,
  type SyncResult,
  type Visibility,
} from '@/api/extensions';
import { useCurrentUser } from '@/features/auth/useCurrentUser';
import { chatKeys } from '@/features/chat/queries';
import {
  connectionChanged,
  connectionInput,
  groupConnectors,
  throwFailures,
  toolDisplayName,
  type ConnectionValues,
  type Connector,
} from './connector';

const connectorsKey = ['connectors'];

/**
 * 我的连接器：MCP 连接及绑定它们的工具。工具目录与对话页共用缓存；目录不含所属连接，
 * 需逐个读取自己的 MCP 工具详情后按连接归组。
 */
export function useConnectors() {
  const client = useQueryClient();
  const { data: me } = useCurrentUser();
  return useQuery({
    queryKey: [...connectorsKey, me?.id],
    enabled: me !== undefined,
    queryFn: async () => {
      const [connections, tools] = await Promise.all([
        connectionApi.list(),
        client.fetchQuery({ queryKey: chatKeys.tools, queryFn: toolApi.userTools }),
      ]);
      const mine = tools.filter((t) => t.owner_id === me!.id && t.kind === 'mcp');
      const details = await Promise.all(mine.map((t) => toolApi.get(t.id)));
      return groupConnectors(connections, details);
    },
  });
}

/** 工具变化后刷新连接器、连接目录，以及对话页中 AI员工的能力列表。 */
export function useRefreshConnectors() {
  const client = useQueryClient();
  return useCallback(
    () =>
      Promise.all([
        client.invalidateQueries({ queryKey: chatKeys.tools }),
        client.invalidateQueries({ queryKey: connectorsKey }),
        client.invalidateQueries({ queryKey: chatKeys.catalog }),
      ]),
    [client],
  );
}

/** 按表单保存连接：没有时新建，有修改时更新，否则原样返回。 */
export async function saveConnection(values: ConnectionValues, current?: McpConnection) {
  if (!current) return connectionApi.create(connectionInput(values));
  if (!connectionChanged(values, current)) return current;
  return connectionApi.update(current, connectionInput(values, current));
}

/** 逐个执行工具操作并收集失败（远端偶发失败时继续处理其余工具）。 */
async function eachTool<T>(
  items: T[],
  label: (item: T) => string,
  action: (item: T) => Promise<unknown>,
) {
  const failures: string[] = [];
  for (const item of items) {
    await action(item).catch((error: Error) => failures.push(`${label(item)}：${error.message}`));
  }
  return failures;
}

const syncFailures = (results: SyncResult[]) =>
  results
    .filter((r) => r.status === 'failed')
    .map((r) => `${r.remote_name}：${r.message ?? '发布失败'}`);

/** 后端每次同步最多接受的工具数。 */
const SYNC_BATCH = 128;

/** 分批同步：每批发布后对比结果随之变化，下一批须按重新对比的结果提交。 */
async function syncInBatches(
  connectionId: number,
  preview: SyncPreview,
  items: SyncItem[],
  readOnlyReason?: string,
) {
  const results: SyncResult[] = [];
  let current = preview;
  let remaining = items;
  while (remaining.length) {
    const batch = remaining.slice(0, SYNC_BATCH);
    results.push(...(await connectionApi.sync(connectionId, current, batch, readOnlyReason)));
    remaining = remaining.slice(SYNC_BATCH);
    if (remaining.length) {
      current = await connectionApi.syncPreview(connectionId);
      const latest = new Map(current.items.map((i) => [i.remote_name, i]));
      remaining = remaining.flatMap((i) => latest.get(i.remote_name) ?? []);
    }
  }
  return results;
}

/**
 * 发布远端工具：新增的创建为私有工具，有变化的发布新版本。连接器公开时，
 * 再把新建的工具设为公开（批量发布只能创建私有工具）。返回失败说明。
 */
export async function publishTools(
  connection: McpConnection,
  preview: SyncPreview,
  items: SyncItem[],
  visibility: Visibility,
  readOnlyReason?: string,
) {
  const results = await syncInBatches(connection.id, preview, items, readOnlyReason);
  const created = results.filter((r) => r.status === 'published' && r.tool_id !== null);
  const failures = syncFailures(results);
  if (visibility === 'public') {
    const fresh = created.filter((r) =>
      items.some((i) => i.remote_name === r.remote_name && !i.tool_id),
    );
    failures.push(
      ...(await eachTool(
        fresh,
        (r) => r.remote_name,
        async (r) => toolApi.update(await toolApi.get(r.tool_id!), { visibility }),
      )),
    );
  }
  return failures;
}

/** 远端工具与已发布工具的对比，附上远端说明（对比结果本身不含说明）。 */
export interface RemotePreview extends SyncPreview {
  descriptions: Map<string, string>;
}

export async function previewRemote(connectionId: number): Promise<RemotePreview> {
  const [preview, remote] = await Promise.all([
    connectionApi.syncPreview(connectionId),
    connectionApi.discover(connectionId),
  ]);
  return { ...preview, descriptions: new Map(remote.map((t) => [t.name, t.description])) };
}

/** 远端定义或连接配置变化、需要发布新版本的工具（仅停用状态的变化无需发布）。 */
export const isOutdated = (item: SyncItem) =>
  item.state === 'changed' && item.changes.some((c) => c !== 'disabled');

export const outdated = (preview: SyncPreview) => preview.items.filter(isOutdated);

/**
 * 修改或发布新版本前须由所有者重新确认只读（附理由）的工具：旧数据中的只读，
 * 以及曾确认为只读、远端定义或连接配置已变化的工具。
 */
export const needsReadReason = (tool: ToolDetail, item?: SyncItem) =>
  tool.effect === 'read' &&
  (tool.effect_source === 'legacy' || Boolean(item?.requires_read_confirmation));

/**
 * 保存连接器：先保存连接；名称或可见范围变化的工具逐个更新；其余工具若因地址、凭据等变化
 * 而过期，经同步发布新版本以使用新配置。须重新确认只读的工具不在这里处理，
 * 返回它们的名称，由用户在工具页逐个确认。停用的连接不能发布工具，重新启用并保存时再处理。
 */
export async function saveConnector({ connection, tools }: Connector, values: ConnectionValues) {
  const saved = await saveConnection(values, connection);
  if (!saved.enabled) return [];
  const preview = await connectionApi.syncPreview(saved.id);
  const byTool = new Map(preview.items.map((i) => [i.tool_id, i]));
  const pending = tools.filter((t) => needsReadReason(t, byTool.get(t.id)));
  const ready = tools.filter((t) => !pending.includes(t));
  const renamed = ready.filter(
    (t) =>
      t.display_name !== toolDisplayName(saved.name, t.mcp_tool_name ?? '') ||
      t.visibility !== values.visibility,
  );
  const failures = await eachTool(
    renamed,
    (t) => t.mcp_tool_name ?? t.name,
    (t) =>
      toolApi.update(t, {
        display_name: toolDisplayName(saved.name, t.mcp_tool_name ?? ''),
        visibility: values.visibility,
      }),
  );
  // 逐个更新会改变工具版本，发布前重新对比
  const latest = renamed.length ? await connectionApi.syncPreview(saved.id) : preview;
  const stale = outdated(latest).filter((i) => ready.some((t) => t.id === i.tool_id));
  if (stale.length) failures.push(...(await publishTools(saved, latest, stale, values.visibility)));
  throwFailures(failures, '保存');
  return pending.map((t) => t.mcp_tool_name ?? t.name);
}

/** 删除连接器：后端删除连接时不会删除工具，先删工具（不连接远端，可并行），全部成功后再删连接。 */
export async function removeConnector({ connection, tools }: Connector) {
  const results = await Promise.allSettled(tools.map((tool) => toolApi.remove(tool.id)));
  throwFailures(
    results.flatMap((result, i) =>
      result.status === 'rejected'
        ? [`${tools[i].mcp_tool_name}：${(result.reason as Error).message}`]
        : [],
    ),
    '删除',
  );
  await connectionApi.remove(connection.id);
}
