import { Ellipsis, Plug } from 'lucide-react';
import { useState } from 'react';
import { createPortal } from 'react-dom';
import { connectionApi, type McpConnection, type McpConnectionScope } from '@/api/extensions';
import { confirmDialog } from '@/components/ConfirmDialog';
import { EmptyState } from '@/components/EmptyState';
import { PageFilters } from '@/components/PageShell';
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
import { displayName, useCurrentUser } from '@/features/auth/useCurrentUser';
import { useAction } from '@/hooks/useAction';
import { matchesKeyword } from '@/utils/search';
import { CardGridSkeleton, ResourceCard, ResourceGrid, VisibilityTag } from '../ExtensionsLayout';
import { AddConnectorDrawer } from './AddConnectorDrawer';
import { ConnectorDrawer, type ConnectorDrawerTab } from './ConnectorDrawer';
import {
  bindingModeOf,
  hasPersonalBinding,
  USER_BINDING_MODE_LABELS,
  visibilityOf,
} from './connector';
import { useConnectors, useRefreshConnectors } from './queries';

type Overlay = { type: 'add' } | { type: 'detail'; id: number; tab?: ConnectorDrawerTab };

const scopeOptions: SegmentedOption<McpConnectionScope>[] = [
  { value: 'all', label: '全部' },
  { value: 'owned', label: '我的' },
  { value: 'public', label: '公开' },
  { value: 'shared', label: '共享给我' },
  { value: 'bindable', label: '需绑定' },
];

/** 连接器：支持全部 / 我的 / 公开 / 共享给我 / 需绑定筛选，以及所有者编辑与调用者个人绑定。 */
export function ConnectorsTab({ actionsHost }: { actionsHost: HTMLElement | null }) {
  const [scope, setScope] = useState<McpConnectionScope>('all');
  const [keyword, setKeyword] = useState('');
  const [overlay, setOverlay] = useState<Overlay>();
  const [overlayOpen, setOverlayOpen] = useState(false);
  const [sessionKey, setSessionKey] = useState(0);
  const { data: connectors = [], isPending } = useConnectors(scope);

  const openOverlay = (next: Overlay) => {
    setOverlay(next);
    setOverlayOpen(true);
    setSessionKey((k) => k + 1);
  };

  const activeConnection =
    overlay?.type === 'detail' ? connectors.find((c) => c.id === overlay.id) : undefined;
  const visible = connectors.filter((c) => matchesKeyword(keyword, c.name, c.url ?? ''));

  return (
    <>
      {actionsHost &&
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
        connection={activeConnection}
        initialTab={overlay?.type === 'detail' ? overlay.tab : undefined}
        sessionKey={sessionKey}
        onOpenChange={setOverlayOpen}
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
  const names = list.map((t) => t.remote_name?.trim()).filter((n): n is string => Boolean(n));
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
}: {
  connection: McpConnection;
  onEdit: () => void;
  onBind: () => void;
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
          <VisibilityTag visibility={visibilityOf(connection)} />
        </div>
      }
    />
  );
}

function ReadOnlyConnectorCard({
  connection,
  onOpen,
  onBind,
}: {
  connection: McpConnection;
  onOpen: () => void;
  onBind: () => void;
}) {
  const tools = connection.tools ?? [];
  const visibility = visibilityOf(connection);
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
          : visibility === 'public'
            ? '平台公开连接器'
            : '获共享连接器';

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
        bindable ? (
          <Button type="button" variant="outline" size="xs" onClick={onBind}>
            个人绑定
          </Button>
        ) : undefined
      }
      description={formatToolsSummary(tools, '暂无可用工具')}
      meta={<StatusMeta enabled={connection.enabled} label={meta} />}
      tag={
        <div className="flex shrink-0 items-center gap-1.5">
          <BindingTag connection={connection} />
          {visibility === 'public' ? (
            <VisibilityTag visibility="public" />
          ) : (
            <Badge
              variant="outline"
              className="border-[var(--nw-primary-border)] bg-[var(--nw-primary-subtle)] font-normal text-[var(--nw-type-accent)]"
            >
              共享授权
            </Badge>
          )}
        </div>
      }
    />
  );
}

function ConnectorsEmpty({
  scope,
  filtered,
  onAdd,
}: {
  scope: McpConnectionScope;
  filtered: boolean;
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
        <Button type="button" onClick={onAdd}>
          添加连接器
        </Button>
      }
    />
  );
}
