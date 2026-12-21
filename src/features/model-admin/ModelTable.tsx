import { Ellipsis } from 'lucide-react';
import { useState } from 'react';
import { toast } from 'sonner';
import {
  modelApi,
  type Capability,
  type Model,
  type ModelDefaultSlot,
  type Provider,
} from '@/api/models';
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
import { Tooltip, TooltipContent, TooltipTrigger } from '@/components/ui/tooltip';
import { usePermissions } from '@/features/auth/permissions';
import { useAction } from '@/hooks/useAction';
import { matchesKeyword } from '@/utils/search';
import {
  availabilityFailureLabel,
  capabilityLabels,
  capabilityOrder,
  defaultSlotLabels,
  effectiveCapabilitiesOf,
  formatContextLength,
  modelShareScopeLabel,
} from './labels';
import { ModelCapabilityBadges, ModelOwnerScopeBadge } from './ModelBadges';
import { ModelMigrationDialog, type ModelLifecycleAction } from './ModelMigrationDialog';
import { useModelAdminCache } from './queries';
import { describeError, testModel } from './testing';

interface Props {
  models: Model[];
  allModels: Model[];
  providers: Provider[];
  loading: boolean;
  onEdit: (model: Model) => void;
  onGrant: (model: Model) => void;
}

type ScopeFilter = 'all' | 'platform' | 'tenant';
type StatusFilter = 'all' | 'enabled' | 'disabled';

interface Filters {
  scope: ScopeFilter;
  keyword: string;
  providerId?: number;
  status: StatusFilter;
  capability?: Capability;
}

const ALL = '__all__';

export function ModelTable({ models, allModels, providers, loading, onEdit, onGrant }: Props) {
  const { isPlatformAdmin } = usePermissions();
  const cache = useModelAdminCache();
  const [filters, setFilters] = useState<Filters>({ scope: 'all', keyword: '', status: 'all' });
  const [migrationState, setMigrationState] = useState<{
    action: ModelLifecycleAction;
    model: Model;
    key: number;
  }>();
  const [migrationOpen, setMigrationOpen] = useState(false);

  const providerName = (id: number) => providers.find((p) => p.id === id)?.name ?? '—';

  const rows = models.filter(
    (m) =>
      (!isPlatformAdmin || filters.scope === 'all' || m.owner_scope === filters.scope) &&
      matchesKeyword(filters.keyword, m.display_name, m.external_id, m.standard_model ?? '') &&
      (filters.providerId === undefined || m.provider_id === filters.providerId) &&
      (filters.status === 'all' ||
        (filters.status === 'enabled' ? m.status === 1 : m.status !== 1)) &&
      (filters.capability === undefined || effectiveCapabilitiesOf(m).includes(filters.capability)),
  );

  const { run } = useAction(cache.refreshModels);

  const openMigration = (action: ModelLifecycleAction, model: Model) => {
    setMigrationState((prev) => ({ action, model, key: (prev?.key ?? 0) + 1 }));
    setMigrationOpen(true);
  };

  const runTest = async (model: Model) => {
    const toastId = toast.loading(`正在测试 ${model.display_name}…`);
    const outcome = await testModel(model).catch(describeError);
    await cache.refreshModels();
    if (outcome.status === 'passed') {
      toast.success(`${model.display_name} 测试通过（${outcome.latency} ms）`, { id: toastId });
    } else if (outcome.status === 'failed') {
      toast.error(`${model.display_name}：${outcome.reason}`, { id: toastId });
    } else {
      toast.dismiss(toastId);
    }
  };

  const columns: ResponsiveColumn<Model>[] = [
    {
      key: 'name',
      title: '模型名称',
      render: (_, m) => (
        <div>
          <div className="flex flex-wrap items-center gap-1.5 font-medium text-foreground">
            <span>{m.display_name}</span>
            <ModelOwnerScopeBadge scope={m.owner_scope} />
            {(m.default_slots ?? []).map((slot) => (
              <Badge
                key={slot}
                variant="outline"
                className="border-[var(--nw-primary-border)] bg-[var(--nw-primary-subtle)] font-normal text-[var(--nw-type-accent)]"
              >
                {defaultSlotLabels[slot]}
              </Badge>
            ))}
          </div>
          <div className="font-mono text-xs text-muted-foreground">{m.external_id}</div>
        </div>
      ),
    },
    { key: 'provider', title: '供应商', render: (_, m) => providerName(m.provider_id) },
    {
      key: 'capabilities',
      title: '模型能力',
      render: (_, m) => <ModelCapabilityBadges model={m} />,
    },
    { key: 'context', title: '上下文', render: (_, m) => <ModelContextCell model={m} /> },
    {
      key: 'share_scope',
      title: '授权范围',
      render: (_, m) => (
        <div className="flex flex-wrap items-center gap-1.5">
          <span className="text-sm text-foreground">
            {modelShareScopeLabel(m.share_scope, m.owner_scope)}
          </span>
          {m.publish_status === 'pending_approval' && (
            <Badge
              variant="outline"
              className="border-[var(--nw-warning-border)] bg-[var(--nw-warning-bg)] font-normal text-[var(--nw-warning-strong)]"
            >
              审批中
            </Badge>
          )}
        </div>
      ),
    },
    {
      key: 'status',
      title: '状态',
      render: (_, m) => {
        if (m.status !== 1) {
          return (
            <Badge
              variant="outline"
              className="border-border bg-muted font-normal text-muted-foreground"
            >
              已停用
            </Badge>
          );
        }
        if (m.availability_failure) {
          return (
            <Tooltip>
              <TooltipTrigger
                render={
                  <Badge
                    variant="outline"
                    className="cursor-help border-[var(--nw-error-border)] bg-[var(--nw-error-bg)] font-normal text-[var(--nw-error)]"
                  />
                }
              >
                暂不可用
              </TooltipTrigger>
              <TooltipContent className="max-w-xs">
                {availabilityFailureLabel(m.availability_failure)}
              </TooltipContent>
            </Tooltip>
          );
        }
        return (
          <Badge
            variant="outline"
            className="border-[var(--nw-success-border)] bg-[var(--nw-success-bg)] font-normal text-[var(--nw-success)]"
          >
            已启用
          </Badge>
        );
      },
    },
    {
      key: 'actions',
      title: '操作',
      render: (_, m) => {
        const canGrant = m.can_publish || m.can_grant;
        const availableSlots = slotsForModel(m);
        const hasMoreMenu = m.can_edit || availableSlots.length > 0;
        return (
          <div className="flex items-center gap-1">
            {canGrant && (
              <Button
                type="button"
                variant="link"
                size="sm"
                className="h-auto px-1.5 py-0.5 font-normal"
                onClick={() => onGrant(m)}
              >
                授权
              </Button>
            )}
            <Button
              type="button"
              variant="link"
              size="sm"
              className="h-auto px-1.5 py-0.5 font-normal"
              onClick={() => onEdit(m)}
            >
              {m.can_edit ? '编辑' : '查看'}
            </Button>
            {hasMoreMenu && (
              <DropdownMenu>
                <DropdownMenuTrigger
                  render={
                    <Button type="button" variant="ghost" size="icon-xs" aria-label="更多操作" />
                  }
                >
                  <Ellipsis className="size-4" />
                </DropdownMenuTrigger>
                <DropdownMenuContent align="end">
                  {m.can_edit && (
                    <DropdownMenuItem disabled={m.status !== 1} onClick={() => void runTest(m)}>
                      连通性测试
                    </DropdownMenuItem>
                  )}
                  {availableSlots.map((slot) => {
                    const active = (m.default_slots ?? []).includes(slot);
                    return (
                      <DropdownMenuItem
                        key={slot}
                        disabled={m.status !== 1 || active}
                        onClick={() =>
                          void run(
                            () => modelApi.updateDefaults({ [slot]: m.id }),
                            `已设为${defaultSlotLabels[slot]}`,
                          )
                        }
                      >
                        设为{defaultSlotLabels[slot]}
                      </DropdownMenuItem>
                    );
                  })}
                  {m.can_edit && (
                    <>
                      <DropdownMenuSeparator />
                      {m.status === 1 ? (
                        <DropdownMenuItem onClick={() => openMigration('deactivate', m)}>
                          停用
                        </DropdownMenuItem>
                      ) : (
                        <DropdownMenuItem
                          onClick={() =>
                            void run(() => modelApi.update(m, { status: 1 }), '模型已启用')
                          }
                        >
                          启用
                        </DropdownMenuItem>
                      )}
                      <DropdownMenuItem
                        variant="destructive"
                        onClick={() => openMigration('delete', m)}
                      >
                        删除
                      </DropdownMenuItem>
                    </>
                  )}
                </DropdownMenuContent>
              </DropdownMenu>
            )}
          </div>
        );
      },
    },
  ];

  const enabled = models.filter((m) => m.status === 1).length;
  const hasFilters =
    (isPlatformAdmin && filters.scope !== 'all') ||
    Boolean(filters.keyword) ||
    filters.providerId !== undefined ||
    filters.status !== 'all' ||
    filters.capability !== undefined;

  return (
    <div className="flex flex-col gap-4">
      <PageFilters>
        {isPlatformAdmin && (
          <SegmentedControl<ScopeFilter>
            size="sm"
            value={filters.scope}
            onChange={(scope) => setFilters((prev) => ({ ...prev, scope }))}
            aria-label="按来源筛选"
            options={[
              { value: 'all', label: '全部来源' },
              { value: 'platform', label: '平台共享' },
              { value: 'tenant', label: '本单位自建' },
            ]}
          />
        )}
        <SearchInput
          value={filters.keyword}
          onChange={(keyword) => setFilters((prev) => ({ ...prev, keyword }))}
          placeholder="搜索模型名称或模型 ID"
          className="w-full md:w-[240px]"
        />
        <Select
          value={filters.providerId === undefined ? ALL : String(filters.providerId)}
          items={[
            { value: ALL, label: '全部供应商' },
            ...providers.map((p) => ({ value: String(p.id), label: p.name })),
          ]}
          onValueChange={(value) =>
            setFilters((prev) => ({
              ...prev,
              providerId: value === ALL || !value ? undefined : Number(value),
            }))
          }
        >
          <SelectTrigger className="w-full sm:w-[150px]" aria-label="按供应商筛选">
            <SelectValue placeholder="全部供应商" />
          </SelectTrigger>
          <SelectContent>
            <SelectItem value={ALL}>全部供应商</SelectItem>
            {providers.map((p) => (
              <SelectItem key={p.id} value={String(p.id)}>
                {p.name}
              </SelectItem>
            ))}
          </SelectContent>
        </Select>
        <Select
          value={filters.status}
          items={[
            { value: 'all', label: '全部状态' },
            { value: 'enabled', label: '已启用' },
            { value: 'disabled', label: '已停用' },
          ]}
          onValueChange={(value) =>
            setFilters((prev) => ({
              ...prev,
              status: (value as StatusFilter) || 'all',
            }))
          }
        >
          <SelectTrigger className="w-full sm:w-[130px]" aria-label="按状态筛选">
            <SelectValue placeholder="全部状态" />
          </SelectTrigger>
          <SelectContent>
            <SelectItem value="all">全部状态</SelectItem>
            <SelectItem value="enabled">已启用</SelectItem>
            <SelectItem value="disabled">已停用</SelectItem>
          </SelectContent>
        </Select>
        <Select
          value={filters.capability ?? ALL}
          items={[
            { value: ALL, label: '全部能力' },
            ...capabilityOrder.map((value) => ({ value, label: capabilityLabels[value] })),
          ]}
          onValueChange={(value) =>
            setFilters((prev) => ({
              ...prev,
              capability: value === ALL || !value ? undefined : (value as Capability),
            }))
          }
        >
          <SelectTrigger className="w-full sm:w-[150px]" aria-label="按能力筛选">
            <SelectValue placeholder="全部能力" />
          </SelectTrigger>
          <SelectContent>
            <SelectItem value={ALL}>全部能力</SelectItem>
            {capabilityOrder.map((value) => (
              <SelectItem key={value} value={value}>
                {capabilityLabels[value]}
              </SelectItem>
            ))}
          </SelectContent>
        </Select>
        {hasFilters && (
          <Button
            type="button"
            variant="outline"
            onClick={() => setFilters({ scope: 'all', keyword: '', status: 'all' })}
          >
            重置
          </Button>
        )}
      </PageFilters>

      <ResponsiveTable
        columns={columns}
        dataSource={rows}
        rowKey="id"
        loading={loading}
        emptyText="没有符合条件的模型"
        summary={`共 ${models.length} 个模型，已启用 ${enabled} 个`}
      />

      <ModelMigrationDialog
        open={migrationOpen}
        action={migrationState?.action ?? 'deactivate'}
        model={migrationState?.model}
        allModels={allModels}
        sessionKey={migrationState?.key ?? 0}
        onOpenChange={setMigrationOpen}
      />
    </div>
  );
}

function ModelContextCell({ model }: { model: Model }) {
  const effective = model.effective_context_window ?? model.context_window;
  const isManual = Boolean(model.context_window);
  const isMapped = !isManual && Boolean(model.standard_model && effective);
  const isProbed =
    !isManual &&
    !model.standard_model &&
    Boolean(model.probed_context_window && model.probed_context_window === effective);
  const isAuto = !isManual && !model.standard_model && !isProbed && Boolean(effective);

  if (!effective && !model.standard_model) {
    return <span>—</span>;
  }

  const tooltip = isManual
    ? model.standard_model
      ? `手动配置：${model.context_window!.toLocaleString('en-US')} Token（已映射 ${model.standard_model}）`
      : `手动配置：${model.context_window!.toLocaleString('en-US')} Token`
    : isMapped
      ? `来自标准模型映射 ${model.standard_model}：${effective!.toLocaleString('en-US')} Token`
      : isProbed
        ? `上游自动探测：${model.probed_context_window!.toLocaleString('en-US')} Token`
        : isAuto
          ? `按模型 ID 自动识别：${effective!.toLocaleString('en-US')} Token`
          : undefined;

  return (
    <div data-model-context={model.id} className="flex flex-col">
      <div className="flex items-center gap-1.5">
        {tooltip ? (
          <Tooltip>
            <TooltipTrigger
              render={
                <span tabIndex={0} className="cursor-help tabular-nums">
                  {formatContextLength(effective)}
                </span>
              }
            />
            <TooltipContent>{tooltip}</TooltipContent>
          </Tooltip>
        ) : (
          <span className="tabular-nums">{formatContextLength(effective)}</span>
        )}
        {isAuto && <span className="text-xs text-muted-foreground">自动</span>}
      </div>
      {model.standard_model && (
        <span className="max-w-[180px] truncate font-mono text-xs text-muted-foreground">
          {model.standard_model}
        </span>
      )}
    </div>
  );
}

function slotsForModel(model: Model): ModelDefaultSlot[] {
  if (model.model_kind === 'embedding') return ['embedding_default'];
  if (model.model_kind === 'rerank') return ['rerank_default'];
  return ['chat_default', 'summary_default'];
}
