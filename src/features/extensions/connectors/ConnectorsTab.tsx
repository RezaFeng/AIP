import { Check, CloudSun, Ellipsis, Globe, Info, Monitor, Plug, Plus } from 'lucide-react';
import { useState } from 'react';
import { toast } from 'sonner';
import { confirmDialog } from '@/components/ConfirmDialog';
import { EmptyState } from '@/components/EmptyState';
import { PageShell } from '@/components/PageShell';
import { Alert, AlertTitle } from '@/components/ui/alert';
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
  ExtensionsHeader,
  ResourceCard,
  ResourceFilters,
  ResourceGrid,
  VisibilityTag,
  type Scope,
} from '../ExtensionsLayout';
import { AddConnectorDrawer } from './AddConnectorDrawer';
import type { Connector } from './connector';
import { ConnectorDrawer } from './ConnectorDrawer';
import { removeConnector, useConnectors, useRefreshConnectors } from './queries';

/** 编辑中的连接器以连接 ID 定位，始终读取列表中的最新数据。 */
type Overlay = { type: 'add' } | { type: 'edit'; id: number };

/** 连接器：个人页为我的 MCP 连接及其工具，共享资源暂为静态示例。 */
export function ConnectorsTab() {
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

  // 连接器被删除后抽屉自然关闭
  const editing =
    overlay?.type === 'edit' ? connectors.find((c) => c.connection.id === overlay.id) : undefined;
  const edit = (connector: Connector) => openOverlay({ type: 'edit', id: connector.connection.id });

  return (
    <PageShell>
      <ExtensionsHeader
        tab="connectors"
        actions={
          <Button type="button" onClick={() => openOverlay({ type: 'add' })}>
            添加连接器
          </Button>
        }
      />
      <ResourceFilters
        scope={scope}
        onScopeChange={setScope}
        keyword={keyword}
        onKeywordChange={setKeyword}
        placeholder="搜索连接器名称或地址"
      />

      {scope === 'shared' ? (
        <SharedSamples keyword={keyword} />
      ) : isPending ? (
        <CardGridSkeleton />
      ) : connectors.length === 0 ? (
        <EmptyState
          description="还没有连接器，接入业务系统的 MCP 服务后，AI员工即可调用其中的工具"
          action={
            <Button type="button" onClick={() => openOverlay({ type: 'add' })}>
              添加连接器
            </Button>
          }
        />
      ) : (
        <ResourceGrid
          items={connectors.filter((c) =>
            matchesKeyword(keyword, c.connection.name, c.connection.url),
          )}
          render={(connector) => (
            <ConnectorCard
              key={connector.connection.id}
              connector={connector}
              onEdit={() => edit(connector)}
            />
          )}
        />
      )}

      <AddConnectorDrawer
        open={overlayOpen && overlay?.type === 'add'}
        sessionKey={sessionKey}
        onOpenChange={setOverlayOpen}
      />
      <ConnectorDrawer
        open={overlayOpen && overlay?.type === 'edit' && Boolean(editing)}
        connector={editing}
        sessionKey={sessionKey}
        onOpenChange={setOverlayOpen}
      />
    </PageShell>
  );
}

interface CardProps {
  connector: Connector;
  onEdit: () => void;
}

/** 卡片底部状态：停用 > 有工具停用 > 已配置凭据。 */
function statusOf({ connection, tools }: Connector) {
  if (!connection.enabled) return '已停用';
  const disabled = tools.filter((t) => !t.enabled).length;
  if (disabled) return `${disabled} 个工具已停用`;
  return connection.has_credentials ? '已配置凭据' : '';
}

/** 连接器卡片：点击编辑；“…”菜单为编辑与删除。 */
function ConnectorCard({ connector, onEdit }: CardProps) {
  const { data: me } = useCurrentUser();
  const refresh = useRefreshConnectors();
  const { run } = useAction(refresh);
  const { connection, tools } = connector;

  const remove = () =>
    confirmDialog({
      title: `删除连接器“${connection.name}”？`,
      description: `将删除其下 ${tools.length} 个工具，使用这些工具的 AI员工将无法再调用。`,
      confirmText: '删除',
      destructive: true,
      onConfirm: () => run(() => removeConnector(connector), '连接器已删除'),
    });

  return (
    <ResourceCard
      icon={<Plug className="size-[18px]" />}
      title={connection.name}
      onOpen={onEdit}
      extra={
        <DropdownMenu>
          <DropdownMenuTrigger asChild>
            <Button type="button" variant="ghost" size="icon-xs" aria-label="更多操作">
              <Ellipsis className="size-4" />
            </Button>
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
          ? `${tools.length} 个工具：${tools.map((t) => t.mcp_tool_name).join('、')}`
          : '还没有添加工具'
      }
      meta={[me ? displayName(me) : '', statusOf(connector)].filter(Boolean).join(' · ')}
      tag={<VisibilityTag visibility={connector.visibility} />}
    />
  );
}

/** 共享资源：后端暂无共享连接器，按原型展示示例，添加操作提示暂未开放。 */
const samples = [
  {
    name: 'PMS 生产管理系统',
    icon: Globe,
    description: '打开系统网页并登录，复用登录态查询台账与缺陷记录。',
    owner: '张工 · 生产技术部',
    domain: '资产域',
    added: true,
  },
  {
    name: '生产指挥系统',
    icon: Monitor,
    description: '复用当前登录态读取告警、运行信息与处置记录。',
    owner: '王工 · 生产指挥中心',
    domain: '输配电域',
  },
  {
    name: '气象预警服务',
    icon: CloudSun,
    description: '通过服务凭证获取天气与预警信息，支持自动任务。',
    owner: '李工 · 应急管理部',
    domain: '输配电域',
  },
  {
    name: '统一工作票服务',
    icon: Plug,
    description: '连接工作票查询与状态跟踪能力，供 AI员工调用。',
    owner: '陈工 · 安全监管部',
    domain: '资产域',
  },
];

function SharedSamples({ keyword }: { keyword: string }) {
  return (
    <div className="flex flex-col gap-4">
      <Alert className="border-[var(--nw-primary-border)] bg-[var(--nw-primary-subtle)] text-foreground">
        <Info className="text-primary" />
        <AlertTitle>共享连接器暂未开放，以下为示例。</AlertTitle>
      </Alert>
      <ResourceGrid
        items={samples.filter((s) => matchesKeyword(keyword, s.name))}
        render={(sample) => (
          <ResourceCard
            key={sample.name}
            icon={<sample.icon className="size-[18px]" />}
            title={sample.name}
            extra={
              sample.added ? (
                <Badge
                  variant="outline"
                  className="border-[var(--nw-primary-border)] bg-[var(--nw-primary-subtle)] font-normal text-[var(--nw-type-accent)]"
                >
                  <Check className="size-3" />
                  已添加
                </Badge>
              ) : (
                <Button
                  type="button"
                  variant="ghost"
                  size="icon-xs"
                  aria-label="添加"
                  onClick={() => toast.info('共享连接器暂未开放')}
                >
                  <Plus className="size-4" />
                </Button>
              )
            }
            description={sample.description}
            meta={sample.owner}
            tag={
              <Badge
                variant="outline"
                className="border-[var(--nw-primary-border)] bg-[var(--nw-primary-subtle)] font-normal text-[var(--nw-type-accent)]"
              >
                {sample.domain}
              </Badge>
            }
          />
        )}
      />
    </div>
  );
}
