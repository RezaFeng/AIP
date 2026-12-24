import { Ellipsis, Plug } from 'lucide-react';
import { useState } from 'react';
import { createPortal } from 'react-dom';
import {
  connectionApi,
  mcpToolDisplayName,
  type McpConnection,
  type McpConnectionScope,
} from '@/api/extensions';
import { confirmDialog } from '@/components/ConfirmDialog';
import { EmptyState } from '@/components/EmptyState';
import { PageFilters } from '@/components/PageShell';
import { OwnerScopeBadge, PublishStatusBadge, shareScopeLabel } from '@/components/ResourceBadges';
import { SearchInput } from '@/components/SearchInput';
import { SegmentedControl, type SegmentedOption } from '@/components/SegmentedControl';
import { Badge } from '@/components/ui/badge';
import { Button } from '@/components/ui/button';
import {
  DropdownMenu,
  DropdownMenuContent,
  DropdownMenuItem,
  DropdownMenuSeparator,
  DropdownMenuTrigger,
} from '@/components/ui/dropdown-menu';
import { usePermissions } from '@/features/auth/permissions';
import { displayName, useCurrentUser } from '@/features/auth/useCurrentUser';
import {
  PublishGrantDrawer,
  type PublishableAsset,
} from '@/features/governance/PublishGrantDrawer';
import { useAction } from '@/hooks/useAction';
import { matchesKeyword } from '@/utils/search';
import { CardGridSkeleton, ResourceCard, ResourceGrid } from '../ExtensionsLayout';
import { AddConnectorDrawer } from './AddConnectorDrawer';
import {
  bindingModeOf,
  connectionApprovalModeOf,
  hasPersonalBinding,
  USER_BINDING_MODE_LABELS,
} from './connector';
import { ConnectorDrawer, type ConnectorDrawerTab } from './ConnectorDrawer';
import { useConnectors, useRefreshConnectors } from './queries';

type Overlay =
  | { type: 'add' }
  | { type: 'detail'; id: number; tab?: ConnectorDrawerTab }
  | { type: 'publish'; id: number };

const scopeOptions: SegmentedOption<McpConnectionScope>[] = [
  { value: 'all', label: '全部' },
  { value: 'owned', label: '我的' },
  { value: 'public', label: '公开' },
  { value: 'shared', label: '共享给我' },
  { value: 'bindable', label: '需绑定' },
];

function toPublishableConnection(connection: McpConnection): PublishableAsset {
  const bindingMode = bindingModeOf(connection);
  return {
    resourceType: 'mcp_connection',
    id: connection.id,
    name: connection.name,
    version: connection.version,
    ownerScope: connection.owner_scope,
    publishStatus: connection.publish_status,
    publishedVersion: connection.published_version,
    hasUnpublishedChanges: connection.has_unpublished_changes,
    pendingTicketId: connection.pending_ticket_id,
    shareScope: connection.share_scope,
    canPublish: connection.can_publish,
    canGrant: connection.can_grant,
    mcpTools: connection.tools ?? [],
    mcpHasStaticCredentials: Boolean(connection.has_credentials),
    mcpPerUserMode: Boolean(connection.propagate_user_identity) || bindingMode !== 'none',
    mcpApprovalMode: connectionApprovalModeOf(connection.approval_mode),
    mcpUserBindingMode: bindingMode,
    mcpPropagateUserIdentity: Boolean(connection.propagate_user_identity),
  };
}

/** 连接器：支持全部 / 我的 / 公开 / 共享给我 / 需绑定筛选，所有者编辑、发布共享授权与调用者个人绑定。 */
export function ConnectorsTab({ actionsHost }: { actionsHost: HTMLElement | null }) {
  const { canCreateMcp } = usePermissions();
  const [scope, setScope] = useState<McpConnectionScope>('all');
  const [keyword, setKeyword] = useState('');
  const [overlay, setOverlay] = useState<Overlay>();
  const [overlayOpen, setOverlayOpen] = useState(false);
  const [sessionKey, setSessionKey] = useState(0);
  const { data: connectors = [], isPending } = useConnectors(scope);
  const refresh = useRefreshConnectors();

  const openOverlay = (next: Overlay) => {
    setOverlay(next);
    setOverlayOpen(true);
    setSessionKey((k) => k + 1);
  };

  const activeConnection =
    overlay && overlay.type !== 'add' ? connectors.find((c) => c.id === overlay.id) : undefined;
  const visible = connectors.filter((c) => {
    const toolTerms = (c.tools ?? []).flatMap((t) => [t.display_name ?? '', t.remote_name]);
    return matchesKeyword(keyword, c.name, c.url ?? '', ...toolTerms);
  });

  return (
    <>
      {actionsHost &&
        canCreateMcp &&
        createPortal(
          <Button type="button" onClick={() => openOverlay({ type: 'add' })}>
            添加连接器
          </Button>,
          actionsHost,
        )}

      <PageFilters>
        <SegmentedControl<McpConnectionScope>
          value={scope}
          onChange={setScope}
          aria-label="连接器范围"
          options={scopeOptions}
        />
        <SearchInput
          value={keyword}
          onChange={setKeyword}
          placeholder="搜索连接器名称或地址"
          className="w-full md:w-[260px]"
        />
        <Button
          type="button"
          variant="outline"
          onClick={() => {
            setKeyword('');
            setScope('all');
          }}
        >
          重置
        </Button>
      </PageFilters>

      {isPending ? (
        <CardGridSkeleton />
      ) : visible.length === 0 ? (
        <ConnectorsEmpty
          scope={scope}
          filtered={keyword.trim() !== ''}
          canCreate={canCreateMcp}
          onAdd={() => openOverlay({ type: 'add' })}
        />
      ) : (
        <ResourceGrid
          items={visible}
          render={(connection) =>
            connection.can_edit !== false ? (
              <MyConnectorCard
                key={connection.id}
                connection={connection}
                onEdit={() => openOverlay({ type: 'detail', id: connection.id, tab: 'basic' })}
                onBind={() => openOverlay({ type: 'detail', id: connection.id, tab: 'binding' })}
                onPublish={
                  connection.can_publish || connection.can_grant
                    ? () => openOverlay({ type: 'publish', id: connection.id })
                    : undefined
                }
              />
            ) : (
              <ReadOnlyConnectorCard
                key={connection.id}
                connection={connection}
                onOpen={() =>
                  openOverlay({
                    type: 'detail',
                    id: connection.id,
                    tab: hasPersonalBinding(connection) ? 'binding' : 'tools',
                  })
                }
                onBind={() => openOverlay({ type: 'detail', id: connection.id, tab: 'binding' })}
                onPublish={
                  connection.can_publish || connection.can_grant
                    ? () => openOverlay({ type: 'publish', id: connection.id })
                    : undefined
                }
              />
            )
          }
        />
      )}

      <AddConnectorDrawer
        open={overlayOpen && overlay?.type === 'add'}
        sessionKey={sessionKey}
        onOpenChange={setOverlayOpen}
      />
      <ConnectorDrawer
        open={overlayOpen && overlay?.type === 'detail' && Boolean(activeConnection)}
        connection={overlay?.type === 'detail' ? activeConnection : undefined}
        initialTab={overlay?.type === 'detail' ? overlay.tab : undefined}
        sessionKey={sessionKey}
        onOpenChange={setOverlayOpen}
        onPublish={(conn) => openOverlay({ type: 'publish', id: conn.id })}
      />
      <PublishGrantDrawer
        open={overlayOpen && overlay?.type === 'publish' && Boolean(activeConnection)}
        asset={
          overlay?.type === 'publish' && activeConnection
            ? toPublishableConnection(activeConnection)
            : undefined
        }
        sessionKey={sessionKey}
        onOpenChange={setOverlayOpen}
        onChanged={async () => {
          await refresh();
        }}
      />
    </>
  );
}

function statusOf(connection: McpConnection) {
  if (!connection.enabled) return '已停用';
  const tools = connection.tools ?? [];
  const disabled = tools.filter((t) => t.enabled === false).length;
  if (disabled) return `${disabled} 个工具已停用`;
  const mode = bindingModeOf(connection);
  if (mode === 'user_secret') {
    return connection.has_user_credentials ? '已配置个人凭据' : '需配置个人密钥';
  }
  if (mode === 'pairing_code') return `${USER_BINDING_MODE_LABELS[mode]}绑定`;
  if (mode === 'oauth_redirect') return USER_BINDING_MODE_LABELS[mode];
  if (connection.propagate_user_identity) return '身份透传';
  return connection.has_credentials ? '已配置凭据' : '';
}

function BindingTag({ connection }: { connection: McpConnection }) {
  const mode = bindingModeOf(connection);
  if (mode === 'none') return null;
  if (mode === 'user_secret') {
    return connection.has_user_credentials ? (
      <Badge
        variant="outline"
        className="border-[var(--nw-success-border)] bg-[var(--nw-success-bg)] font-normal text-[var(--nw-success)]"
      >
        已配置凭据
      </Badge>
    ) : (
      <Badge
        variant="outline"
        className="border-[var(--nw-warning-border)] bg-[var(--nw-warning-bg)] font-normal text-[var(--nw-warning-strong)]"
      >
        需配置密钥
      </Badge>
    );
  }
  return (
    <Badge variant="outline" className="border-border bg-muted font-normal text-muted-foreground">
      {USER_BINDING_MODE_LABELS[mode]}
    </Badge>
  );
}

function formatToolsSummary(tools: McpConnection['tools'], emptyLabel: string): string {
  const list = tools ?? [];
  if (list.length === 0) return emptyLabel;
  const names = list.map((t) => mcpToolDisplayName(t).trim()).filter(Boolean);
  return names.length > 0 ? `${list.length} 项工具 · ${names.join('、')}` : `${list.length} 项工具`;
}

function StatusMeta({ enabled, label }: { enabled: boolean; label: string }) {
  return (
    <span className="inline-flex min-w-0 items-center gap-1.5">
      <span
        aria-hidden="true"
        className={
          enabled
            ? 'size-1.5 shrink-0 rounded-full bg-[var(--nw-success)]'
            : 'size-1.5 shrink-0 rounded-full bg-[var(--nw-text-tertiary)]'
        }
      />
      <span className="truncate">{label}</span>
    </span>
  );
}

function MyConnectorCard({
  connection,
  onEdit,
  onBind,
  onPublish,
}: {
  connection: McpConnection;
  onEdit: () => void;
  onBind: () => void;
  onPublish?: () => void;
}) {
  const { data: me } = useCurrentUser();
  const refresh = useRefreshConnectors();
  const { run } = useAction(refresh);
  const tools = connection.tools ?? [];
  const bindable = hasPersonalBinding(connection);

  const remove = () =>
    confirmDialog({
      title: `删除连接器“${connection.name}”？`,
      description: `将同时移除其下 ${tools.length} 个已同步工具，使用这些工具的 AI员工将无法再调用。`,
      confirmText: '删除',
      destructive: true,
      onConfirm: () => run(() => connectionApi.remove(connection), '连接器已删除'),
    });

  const statusLabel = [
    me ? displayName(me) : '',
    statusOf(connection) || (connection.enabled ? '已连通' : '已停用'),
  ]
    .filter(Boolean)
    .join(' · ');

  return (
    <ResourceCard
      icon={<Plug className="size-[18px]" />}
      title={connection.name}
      subtitle={
        connection.url ? (
          <span className="font-mono" title={connection.url}>
            {connection.url}
          </span>
        ) : undefined
      }
      onOpen={onEdit}
      extra={
        <DropdownMenu>
          <DropdownMenuTrigger
            render={<Button type="button" variant="ghost" size="icon-xs" aria-label="更多操作" />}
          >
            <Ellipsis className="size-4" />
          </DropdownMenuTrigger>
          <DropdownMenuContent align="end">
            <DropdownMenuItem onClick={onEdit}>编辑</DropdownMenuItem>
            {onPublish && <DropdownMenuItem onClick={onPublish}>发布与共享</DropdownMenuItem>}
            {bindable && <DropdownMenuItem onClick={onBind}>个人绑定</DropdownMenuItem>}
            <DropdownMenuSeparator />
            <DropdownMenuItem variant="destructive" onClick={() => void remove()}>
              删除
            </DropdownMenuItem>
          </DropdownMenuContent>
        </DropdownMenu>
      }
      description={formatToolsSummary(tools, '暂无已同步工具')}
      meta={<StatusMeta enabled={connection.enabled} label={statusLabel} />}
      tag={
        <div className="flex shrink-0 items-center gap-1.5">
          <BindingTag connection={connection} />
          {connection.owner_scope === 'platform' && (
            <OwnerScopeBadge scope={connection.owner_scope} />
          )}
          <PublishStatusBadge
            status={connection.publish_status}
            version={connection.published_version}
          />
        </div>
      }
    />
  );
}

function ReadOnlyConnectorCard({
  connection,
  onOpen,
  onBind,
  onPublish,
}: {
  connection: McpConnection;
  onOpen: () => void;
  onBind: () => void;
  onPublish?: () => void;
}) {
  const tools = connection.tools ?? [];
  const bindable = hasPersonalBinding(connection);
  const mode = bindingModeOf(connection);

  const meta = !connection.enabled
    ? '已停用'
    : mode === 'user_secret'
      ? connection.has_user_credentials
        ? '已配置个人凭据'
        : '未配置个人凭据'
      : mode === 'pairing_code'
        ? `${USER_BINDING_MODE_LABELS[mode]}绑定`
        : mode === 'oauth_redirect'
          ? USER_BINDING_MODE_LABELS[mode]
          : shareScopeLabel(connection.share_scope);

  return (
    <ResourceCard
      icon={<Plug className="size-[18px]" />}
      title={connection.name}
      subtitle={
        connection.url ? (
          <span className="font-mono" title={connection.url}>
            {connection.url}
          </span>
        ) : undefined
      }
      onOpen={onOpen}
      extra={
        <div className="flex items-center gap-1.5">
          {onPublish && (
            <Button type="button" variant="outline" size="xs" onClick={onPublish}>
              分发授权
            </Button>
          )}
          {bindable && (
            <Button type="button" variant="outline" size="xs" onClick={onBind}>
              个人绑定
            </Button>
          )}
        </div>
      }
      description={formatToolsSummary(tools, '暂无可用工具')}
      meta={<StatusMeta enabled={connection.enabled} label={meta} />}
      tag={
        <div className="flex shrink-0 items-center gap-1.5">
          <BindingTag connection={connection} />
          <OwnerScopeBadge scope={connection.owner_scope} />
        </div>
      }
    />
  );
}

function ConnectorsEmpty({
  scope,
  filtered,
  canCreate,
  onAdd,
}: {
  scope: McpConnectionScope;
  filtered: boolean;
  canCreate: boolean;
  onAdd: () => void;
}) {
  if (filtered) return <EmptyState description="没有匹配的连接器" />;
  if (scope === 'public') return <EmptyState description="暂时还没有公开的连接器" />;
  if (scope === 'shared') return <EmptyState description="暂时还没有共享给你的连接器" />;
  if (scope === 'bindable') return <EmptyState description="当前没有需要个人绑定的连接器" />;
  return (
    <EmptyState
      description="还没有连接器，接入业务系统的远端服务后，AI员工即可调用其中的工具"
      action={
        canCreate ? (
          <Button type="button" onClick={onAdd}>
            添加连接器
          </Button>
        ) : undefined
      }
    />
  );
}
