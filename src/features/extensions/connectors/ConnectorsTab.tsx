import { Ellipsis, Plug } from 'lucide-react';
import { useState } from 'react';
import { createPortal } from 'react-dom';
import { connectionApi, type McpConnection } from '@/api/extensions';
import { confirmDialog } from '@/components/ConfirmDialog';
import { EmptyState } from '@/components/EmptyState';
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
import {
  CardGridSkeleton,
  ResourceCard,
  ResourceFilters,
  ResourceGrid,
  VisibilityTag,
  type Scope,
} from '../ExtensionsLayout';
import { AddConnectorDrawer } from './AddConnectorDrawer';
import { ConnectorDrawer } from './ConnectorDrawer';
import { useConnectors, useRefreshConnectors } from './queries';

type Overlay = { type: 'add' } | { type: 'edit'; id: number };

/** 连接器：个人页为我的连接，共享资源为他人共享给我的连接。 */
export function ConnectorsTab({ actionsHost }: { actionsHost: HTMLElement | null }) {
  const [scope, setScope] = useState<Scope>('mine');
  const [keyword, setKeyword] = useState('');
  const [overlay, setOverlay] = useState<Overlay>();
  const [overlayOpen, setOverlayOpen] = useState(false);
  const [sessionKey, setSessionKey] = useState(0);
  const { data: connectors = [], isPending } = useConnectors();

  const openOverlay = (next: Overlay) => {
    setOverlay(next);
    setOverlayOpen(true);
    setSessionKey((k) => k + 1);
  };

  const editing =
    overlay?.type === 'edit' ? connectors.find((c) => c.id === overlay.id) : undefined;
  const scoped = connectors.filter((c) =>
    scope === 'mine' ? c.can_edit !== false : c.can_edit === false,
  );
  const visible = scoped.filter((c) => matchesKeyword(keyword, c.name, c.url ?? ''));

  return (
    <>
      {actionsHost &&
        createPortal(
          <Button type="button" onClick={() => openOverlay({ type: 'add' })}>
            添加连接器
          </Button>,
          actionsHost,
        )}
      <ResourceFilters
        scope={scope}
        onScopeChange={setScope}
        keyword={keyword}
        onKeywordChange={setKeyword}
        placeholder="搜索连接器名称或地址"
      />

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
                onEdit={() => openOverlay({ type: 'edit', id: connection.id })}
              />
            ) : (
              <SharedConnectorCard key={connection.id} connection={connection} />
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
        open={overlayOpen && overlay?.type === 'edit' && Boolean(editing)}
        connection={editing}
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
  return connection.has_credentials ? '已配置凭据' : '';
}

function MyConnectorCard({
  connection,
  onEdit,
}: {
  connection: McpConnection;
  onEdit: () => void;
}) {
  const { data: me } = useCurrentUser();
  const refresh = useRefreshConnectors();
  const { run } = useAction(refresh);
  const tools = connection.tools ?? [];

  const remove = () =>
    confirmDialog({
      title: `删除连接器“${connection.name}”？`,
      description: `将同时移除其下 ${tools.length} 个已同步工具，使用这些工具的 AI员工将无法再调用。`,
      confirmText: '删除',
      destructive: true,
      onConfirm: () => run(() => connectionApi.remove(connection), '连接器已删除'),
    });

  return (
    <ResourceCard
      icon={<Plug className="size-[18px]" />}
      title={connection.name}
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
            <DropdownMenuSeparator />
            <DropdownMenuItem variant="destructive" onClick={() => void remove()}>
              删除
            </DropdownMenuItem>
          </DropdownMenuContent>
        </DropdownMenu>
      }
      description={
        tools.length
          ? `${tools.length} 个工具：${tools.map((t) => t.remote_name).join('、')}`
          : '还没有同步工具'
      }
      meta={[me ? displayName(me) : '', statusOf(connection)].filter(Boolean).join(' · ')}
      tag={<VisibilityTag visibility="private" />}
    />
  );
}

function SharedConnectorCard({ connection }: { connection: McpConnection }) {
  const tools = connection.tools ?? [];
  return (
    <ResourceCard
      icon={<Plug className="size-[18px]" />}
      title={connection.name}
      description={
        tools.length
          ? `${tools.length} 个工具：${tools.map((t) => t.remote_name).join('、')}`
          : '暂无可用工具'
      }
      meta={connection.enabled ? '获共享连接' : '已停用'}
      tag={
        <Badge
          variant="outline"
          className="border-[var(--nw-primary-border)] bg-[var(--nw-primary-subtle)] font-normal text-[var(--nw-type-accent)]"
        >
          共享授权
        </Badge>
      }
    />
  );
}

function ConnectorsEmpty({
  scope,
  filtered,
  onAdd,
}: {
  scope: Scope;
  filtered: boolean;
  onAdd: () => void;
}) {
  if (filtered) return <EmptyState description="没有匹配的连接器" />;
  if (scope === 'shared') return <EmptyState description="暂时还没有共享给你的连接器" />;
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
