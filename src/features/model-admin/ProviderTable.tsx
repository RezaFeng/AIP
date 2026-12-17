import { Ellipsis } from 'lucide-react';
import { useState } from 'react';
import { providerApi, type Model, type Provider } from '@/api/models';
import { confirmDialog } from '@/components/ConfirmDialog';
import { PageFilters } from '@/components/PageShell';
import { ResponsiveTable, type ResponsiveColumn } from '@/components/ResponsiveTable';
import { SearchInput } from '@/components/SearchInput';
import { Button } from '@/components/ui/button';
import {
  DropdownMenu,
  DropdownMenuContent,
  DropdownMenuItem,
  DropdownMenuSeparator,
  DropdownMenuTrigger,
} from '@/components/ui/dropdown-menu';
import {
  Select,
  SelectContent,
  SelectItem,
  SelectTrigger,
  SelectValue,
} from '@/components/ui/select';
import { OwnerScopeBadge } from '@/features/governance/labels';
import { useAction } from '@/hooks/useAction';
import { formatTime } from '@/utils/format';
import { matchesKeyword } from '@/utils/search';
import { failureLabel } from './labels';
import { ProviderDeactivateDialog } from './ProviderDeactivateDialog';
import { useModelAdminCache, useProviderKinds, useProviderTests } from './queries';
import { TestStatus } from './TestStatus';

interface Props {
  providers: Provider[];
  models: Model[];
  loading: boolean;
  onEdit: (provider: Provider) => void;
  onImport: (provider: Provider) => void;
}

type Health = 'checking' | 'healthy' | 'failed' | 'disabled';

interface Row extends Provider {
  health: Health;
  failure: string;
  checkedAt?: number;
}

const ALL = '__all__';

const healthOptions = [
  { value: 'healthy', label: '连接正常' },
  { value: 'failed', label: '连接异常' },
  { value: 'disabled', label: '已停用' },
] as const;

export function ProviderTable({ providers, models, loading, onEdit, onImport }: Props) {
  const cache = useModelAdminCache();
  const { data: kinds = [] } = useProviderKinds();
  const tests = useProviderTests(providers);
  const [keyword, setKeyword] = useState('');
  const [health, setHealth] = useState<Health>();
  const [deactivating, setDeactivating] = useState<{ provider: Provider; key: number }>();
  const [deactivateOpen, setDeactivateOpen] = useState(false);

  const rows: Row[] = providers.map((provider, i) => {
    const { data, error, isFetching, dataUpdatedAt, errorUpdatedAt } = tests[i];
    const base = {
      ...provider,
      failure: '',
      checkedAt: dataUpdatedAt || errorUpdatedAt || undefined,
    };
    if (provider.status !== 1) return { ...base, health: 'disabled' };
    if (isFetching) return { ...base, health: 'checking' };
    if (error) return { ...base, health: 'failed', failure: error.message };
    if (data && !data.available)
      return { ...base, health: 'failed', failure: failureLabel(data.failure) };
    return { ...base, health: data ? 'healthy' : 'checking' };
  });
  const visible = rows.filter(
    (r) => matchesKeyword(keyword, r.name) && (health === undefined || r.health === health),
  );

  const { run } = useAction(cache.refreshProviders);

  const openDeactivate = (provider: Provider) => {
    setDeactivating((prev) => ({ provider, key: (prev?.key ?? 0) + 1 }));
    setDeactivateOpen(true);
  };

  const confirmDelete = (provider: Provider) =>
    confirmDialog({
      title: `删除供应商 ${provider.name}？`,
      description: '只有未接入任何模型的供应商可以删除。',
      confirmText: '删除',
      destructive: true,
      onConfirm: () => run(() => providerApi.remove(provider), '供应商已删除'),
    });

  const columns: ResponsiveColumn<Row>[] = [
    {
      key: 'name',
      title: '供应商',
      render: (_, p) => (
        <div>
          <div className="flex flex-wrap items-center gap-1.5 font-medium text-foreground">
            <span>{p.name}</span>
            <OwnerScopeBadge scope={p.owner_scope} />
          </div>
          <div className="text-xs break-all text-muted-foreground">{p.base_url}</div>
        </div>
      ),
    },
    {
      key: 'kind',
      title: '接口协议',
      render: (_, p) => kinds.find((k) => k.kind === p.kind)?.display_name ?? p.kind,
    },
    {
      key: 'models',
      title: '已接入模型',
      render: (_, p) => `${models.filter((m) => m.provider_id === p.id).length} 个`,
    },
    { key: 'health', title: '连接状态', render: (_, p) => <HealthTag row={p} /> },
    {
      key: 'checkedAt',
      title: '最近检测',
      render: (_, p) => (p.checkedAt ? formatTime(p.checkedAt) : '—'),
    },
    {
      key: 'actions',
      title: '操作',
      render: (_, p) => (
        <div className="flex items-center gap-1">
          <Button
            type="button"
            variant="link"
            size="sm"
            className="h-auto px-1.5 py-0.5 font-normal"
            onClick={() => onEdit(p)}
          >
            {p.can_edit ? '编辑' : '查看'}
          </Button>
          {p.can_edit &&
            (p.health === 'failed' ? (
              <Button
                type="button"
                variant="link"
                size="sm"
                className="h-auto px-1.5 py-0.5 font-normal"
                onClick={() => void cache.retestProvider(p.id)}
              >
                重试
              </Button>
            ) : (
              <Button
                type="button"
                variant="link"
                size="sm"
                disabled={p.status !== 1}
                className="h-auto px-1.5 py-0.5 font-normal"
                onClick={() => onImport(p)}
              >
                获取模型
              </Button>
            ))}
          {p.can_edit && (
            <DropdownMenu>
              <DropdownMenuTrigger
                render={
                  <Button type="button" variant="ghost" size="icon-xs" aria-label="更多操作" />
                }
              >
                <Ellipsis className="size-4" />
              </DropdownMenuTrigger>
              <DropdownMenuContent align="end">
                <DropdownMenuItem
                  disabled={p.status !== 1}
                  onClick={() => void cache.retestProvider(p.id)}
                >
                  检测
                </DropdownMenuItem>
                {p.status === 1 ? (
                  <DropdownMenuItem onClick={() => openDeactivate(p)}>停用</DropdownMenuItem>
                ) : (
                  <DropdownMenuItem
                    onClick={() =>
                      void run(() => providerApi.update(p, { status: 1 }), '供应商已启用')
                    }
                  >
                    启用
                  </DropdownMenuItem>
                )}
                <DropdownMenuSeparator />
                <DropdownMenuItem variant="destructive" onClick={() => void confirmDelete(p)}>
                  删除
                </DropdownMenuItem>
              </DropdownMenuContent>
            </DropdownMenu>
          )}
        </div>
      ),
    },
  ];

  return (
    <div className="flex flex-col gap-4">
      <PageFilters>
        <SearchInput
          value={keyword}
          onChange={setKeyword}
          placeholder="搜索供应商名称"
          className="w-full md:w-[260px]"
        />
        <Select
          value={health ?? ALL}
          items={[{ value: ALL, label: '全部连接状态' }, ...healthOptions]}
          onValueChange={(value) => setHealth(value === ALL ? undefined : (value as Health))}
        >
          <SelectTrigger className="w-full sm:w-[150px]" aria-label="按连接状态筛选">
            <SelectValue placeholder="全部连接状态" />
          </SelectTrigger>
          <SelectContent>
            <SelectItem value={ALL}>全部连接状态</SelectItem>
            {healthOptions.map((item) => (
              <SelectItem key={item.value} value={item.value}>
                {item.label}
              </SelectItem>
            ))}
          </SelectContent>
        </Select>
        <Button
          type="button"
          variant="outline"
          onClick={() => {
            setKeyword('');
            setHealth(undefined);
          }}
        >
          重置
        </Button>
      </PageFilters>

      <ResponsiveTable
        columns={columns}
        dataSource={visible}
        rowKey="id"
        loading={loading}
        emptyText="没有符合条件的供应商"
        summary={`共 ${providers.length} 家供应商`}
      />

      <ProviderDeactivateDialog
        open={deactivateOpen}
        provider={deactivating?.provider}
        allModels={models}
        sessionKey={deactivating?.key ?? 0}
        onOpenChange={setDeactivateOpen}
      />
    </div>
  );
}

function HealthTag({ row }: { row: Row }) {
  switch (row.health) {
    case 'checking':
      return <TestStatus status="testing">检测中</TestStatus>;
    case 'healthy':
      return <TestStatus status="passed">连接正常</TestStatus>;
    case 'failed':
      return <TestStatus status="failed">{row.failure}</TestStatus>;
    case 'disabled':
      return <TestStatus status="neutral">已停用</TestStatus>;
  }
}
