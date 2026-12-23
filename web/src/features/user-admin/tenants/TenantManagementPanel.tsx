import { Building2, Ellipsis, Power } from 'lucide-react';
import { useMemo, useState } from 'react';
import { tenantApi, type OrgSyncMode, type Tenant } from '@/api/tenants';
import { confirmDialog } from '@/components/ConfirmDialog';
import { PageFilters } from '@/components/PageShell';
import { ResponsiveTable, type ResponsiveColumn } from '@/components/ResponsiveTable';
import { SearchInput } from '@/components/SearchInput';
import { SegmentedControl } from '@/components/SegmentedControl';
import { Badge } from '@/components/ui/badge';
import { Button } from '@/components/ui/button';
import {
  DropdownMenu,
  DropdownMenuContent,
  DropdownMenuItem,
  DropdownMenuTrigger,
} from '@/components/ui/dropdown-menu';
import {
  Select,
  SelectContent,
  SelectItem,
  SelectTrigger,
  SelectValue,
} from '@/components/ui/select';
import { useMyTenants, useSwitchTenant } from '@/features/auth/useCurrentUser';
import { useAction } from '@/hooks/useAction';
import { useDebouncedValue } from '@/hooks/useDebouncedValue';
import { formatTime } from '@/utils/format';
import {
  DEFAULT_TENANT_ID,
  ORG_SYNC_MODE_LABELS,
  TENANT_KIND_LABELS,
  tenantMaxConcurrency,
} from '../constants';
import { usePlatformTenants, useRefreshUserAdmin } from '../queries';
import { STATUS_BADGE_CLASSES } from '../validation';

type StatusFilter = 'all' | 'active' | 'disabled';
type SyncModeFilter = 'all' | OrgSyncMode;

const SYNC_MODE_FILTER_OPTIONS: { value: SyncModeFilter; label: string }[] = [
  { value: 'all', label: '全部组织来源' },
  { value: 'local', label: '本地维护' },
  { value: 'external_readonly', label: '外部目录只读同步' },
];

interface Props {
  onEdit: (tenant: Tenant) => void;
  /** 切换到某单位后，进入该单位的成员管理。 */
  onSwitched: () => void;
}

/** 单位管理：平台管理员维护全部单位。 */
export function TenantManagementPanel({ onEdit, onSwitched }: Props) {
  const [keyword, setKeyword] = useState('');
  const [status, setStatus] = useState<StatusFilter>('all');
  const [syncMode, setSyncMode] = useState<SyncModeFilter>('all');
  const q = useDebouncedValue(keyword.trim()) || undefined;
  const tenants = usePlatformTenants({ q, page_size: 100 });
  const myTenants = useMyTenants();
  const switchTenant = useSwitchTenant();
  const refresh = useRefreshUserAdmin();
  const { run, pending } = useAction(() => refresh());

  const memberOf = useMemo(
    () => new Map((myTenants.data ?? []).map((item) => [item.tenant_id, item])),
    [myTenants.data],
  );

  const syncFiltered = useMemo(() => {
    const items = tenants.data?.items ?? [];
    if (syncMode === 'all') return items;
    return items.filter((tenant) => tenant.org_sync_mode === syncMode);
  }, [tenants.data, syncMode]);

  const countsAvailable =
    tenants.data !== undefined && tenants.data.total <= tenants.data.items.length;

  const statusOptions = useMemo(() => {
    if (!countsAvailable) {
      return [
        { value: 'all' as StatusFilter, label: '全部' },
        { value: 'active' as StatusFilter, label: '已启用' },
        { value: 'disabled' as StatusFilter, label: '已停用' },
      ];
    }
    const activeCount = syncFiltered.filter((tenant) => tenant.status === 1).length;
    const disabledCount = syncFiltered.filter((tenant) => tenant.status === 0).length;
    return [
      { value: 'all' as StatusFilter, label: `全部 (${syncFiltered.length})` },
      { value: 'active' as StatusFilter, label: `已启用 (${activeCount})` },
      { value: 'disabled' as StatusFilter, label: `已停用 (${disabledCount})` },
    ];
  }, [countsAvailable, syncFiltered]);

  const visibleTenants = useMemo(() => {
    if (status === 'all') return syncFiltered;
    const target = status === 'active' ? 1 : 0;
    return syncFiltered.filter((tenant) => tenant.status === target);
  }, [syncFiltered, status]);

  const toggleStatus = (tenant: Tenant) => {
    if (tenant.status !== 1) {
      void run(() => tenantApi.updateTenant(tenant, { status: 1 }), '单位已启用');
      return;
    }
    void confirmDialog({
      title: `停用「${tenant.name}」？`,
      description: '停用后，该单位的成员将无法继续使用本单位的资源，数据会被保留。',
      confirmText: '停用',
      destructive: true,
      onConfirm: () => run(() => tenantApi.updateTenant(tenant, { status: 0 }), '单位已停用'),
    });
  };

  const columns: ResponsiveColumn<Tenant>[] = [
    {
      key: 'name',
      title: '单位',
      render: (_, tenant) => {
        const active = memberOf.get(tenant.id)?.is_active;
        return (
          <div className="flex items-center gap-3">
            <span className="flex size-8 shrink-0 items-center justify-center rounded-lg bg-[var(--nw-primary-subtle)] text-[var(--nw-type-accent)]">
              <Building2 className="size-4" />
            </span>
            <div className="min-w-0">
              <div className="flex flex-wrap items-center gap-1.5">
                <span className="truncate text-sm font-medium text-foreground">{tenant.name}</span>
                {active && <Badge variant="secondary">当前单位</Badge>}
                {tenant.id === DEFAULT_TENANT_ID && (
                  <Badge variant="outline" className="font-normal text-muted-foreground">
                    默认
                  </Badge>
                )}
              </div>
              <div className="truncate font-mono text-xs text-muted-foreground">{tenant.slug}</div>
            </div>
          </div>
        );
      },
    },
    { key: 'kind', title: '类型', render: (_, tenant) => TENANT_KIND_LABELS[tenant.kind] },
    {
      key: 'sync',
      title: '组织维护',
      render: (_, tenant) => ORG_SYNC_MODE_LABELS[tenant.org_sync_mode],
    },
    {
      key: 'concurrency',
      title: '模型并发上限',
      render: (_, tenant) => tenantMaxConcurrency(tenant) ?? '不限制',
    },
    {
      key: 'status',
      title: '状态',
      render: (_, tenant) => (
        <Badge
          variant="outline"
          className={
            tenant.status === 1 ? STATUS_BADGE_CLASSES.active : STATUS_BADGE_CLASSES.disabled
          }
        >
          {tenant.status === 1 ? '已启用' : '已停用'}
        </Badge>
      ),
    },
    { key: 'created', title: '创建时间', render: (_, tenant) => formatTime(tenant.created_at) },
    {
      key: 'actions',
      title: '操作',
      className: 'w-[220px] text-right',
      render: (_, tenant) => {
        const membership = memberOf.get(tenant.id);
        const canEnter = Boolean(membership) && !membership?.is_active && tenant.status === 1;
        return (
          <div className="flex items-center justify-end gap-1">
            {canEnter && (
              <Button
                type="button"
                variant="ghost"
                size="sm"
                className="text-primary hover:text-primary"
                disabled={switchTenant.isPending}
                onClick={() =>
                  switchTenant.mutate(
                    { tenantId: tenant.id, tenantName: tenant.name },
                    { onSuccess: onSwitched },
                  )
                }
              >
                进入管理
              </Button>
            )}
            <Button type="button" variant="ghost" size="sm" onClick={() => onEdit(tenant)}>
              编辑
            </Button>
            <DropdownMenu>
              <DropdownMenuTrigger
                render={
                  <Button
                    type="button"
                    variant="ghost"
                    size="icon-sm"
                    disabled={pending}
                    aria-label={`更多操作：${tenant.name}`}
                  />
                }
              >
                <Ellipsis className="size-4" />
              </DropdownMenuTrigger>
              <DropdownMenuContent align="end">
                <DropdownMenuItem
                  disabled={tenant.id === DEFAULT_TENANT_ID && tenant.status === 1}
                  onClick={() => toggleStatus(tenant)}
                >
                  <Power className="size-4" />
                  {tenant.status === 1 ? '停用单位' : '启用单位'}
                </DropdownMenuItem>
              </DropdownMenuContent>
            </DropdownMenu>
          </div>
        );
      },
    },
  ];

  const summaryCount =
    status === 'all' && syncMode === 'all' ? (tenants.data?.total ?? 0) : visibleTenants.length;

  return (
    <div className="flex flex-col gap-4">
      <PageFilters>
        <SearchInput
          value={keyword}
          onChange={setKeyword}
          placeholder="搜索单位名称或标识"
          className="min-w-[220px] flex-1 sm:max-w-[320px]"
        />
        <Select
          value={syncMode}
          items={SYNC_MODE_FILTER_OPTIONS}
          onValueChange={(next) => {
            if (next) setSyncMode(next as SyncModeFilter);
          }}
        >
          <SelectTrigger aria-label="组织来源筛选" className="w-[180px]">
            <SelectValue placeholder="全部组织来源" />
          </SelectTrigger>
          <SelectContent>
            {SYNC_MODE_FILTER_OPTIONS.map((item) => (
              <SelectItem key={item.value} value={item.value}>
                {item.label}
              </SelectItem>
            ))}
          </SelectContent>
        </Select>
        <SegmentedControl<StatusFilter>
          aria-label="单位状态筛选"
          value={status}
          options={statusOptions}
          onChange={setStatus}
        />
      </PageFilters>

      <ResponsiveTable
        columns={columns}
        dataSource={visibleTenants}
        rowKey="id"
        loading={tenants.isPending}
        emptyText="暂无单位"
        summary={`共 ${summaryCount} 个单位`}
      />
    </div>
  );
}
