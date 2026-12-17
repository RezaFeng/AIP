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
import { OwnerScopeBadge, PublishStatusBadge, shareScopeLabel } from '@/features/governance/labels';
import { useAction } from '@/hooks/useAction';
import { matchesKeyword } from '@/utils/search';
import {
  availabilityFailureLabel,
  capabilityLabels,
  capabilityOrder,
  defaultSlotLabels,
  effectiveCapabilitiesOf,
  formatContextLength,
  modelKindLabels,
} from './labels';
import { ModelMigrationDialog, type ModelLifecycleAction } from './ModelMigrationDialog';
import { useModelAdminCache } from './queries';
import { describeError, testModel } from './testing';

interface Props {
  models: Model[];
  providers: Provider[];
  loading: boolean;
  onEdit: (model: Model) => void;
  onPublish: (model: Model) => void;
}

interface Filters {
  keyword: string;
  providerId?: number;
  status?: 0 | 1;
  capability?: Capability;
}

const ALL = '__all__';

export function ModelTable({ models, providers, loading, onEdit, onPublish }: Props) {
  const cache = useModelAdminCache();
  const [filters, setFilters] = useState<Filters>({ keyword: '' });
  const [migrationState, setMigrationState] = useState<{
    action: ModelLifecycleAction;
    model: Model;
    key: number;
  }>();
  const [migrationOpen, setMigrationOpen] = useState(false);

  const providerName = (id: number) => providers.find((p) => p.id === id)?.name ?? '—';

  const rows = models.filter(
    (m) =>
      matchesKeyword(filters.keyword, m.display_name, m.external_id, m.standard_model ?? '') &&
      (filters.providerId === undefined || m.provider_id === filters.providerId) &&
      (filters.status === undefined || m.status === filters.status) &&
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
      toast.success(`${model.display_name} 测试通过 · ${outcome.latency} ms`, { id: toastId });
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
            <OwnerScopeBadge scope={m.owner_scope} />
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
          <div className="text-xs text-muted-foreground">{m.external_id}</div>
        </div>
      ),
    },
    { key: 'provider', title: '供应商', render: (_, m) => providerName(m.provider_id) },
    {
      key: 'capabilities',
      title: '模型能力',
      render: (_, m) => <ModelCapabilityTags model={m} />,
    },
    { key: 'context', title: '上下文', render: (_, m) => <ModelContextCell model={m} /> },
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
      key: 'governance',
      title: '发布与授权',
      render: (_, m) => (
        <div className="flex flex-col items-start gap-1">
          <PublishStatusBadge status={m.publish_status} version={m.published_version} />
          <span className="text-xs text-muted-foreground">{shareScopeLabel(m.share_scope)}</span>
        </div>
      ),
    },
    {
      key: 'actions',
      title: '操作',
      render: (_, m) => {
        const canPublishOrGrant = m.can_publish || m.can_grant;
        return (
          <div className="flex items-center gap-1">
            <Button
              type="button"
              variant="link"
              size="sm"
              className="h-auto px-1.5 py-0.5 font-normal"
              onClick={() => onEdit(m)}
            >
              {m.can_edit ? '编辑' : '查看'}
            </Button>
            {canPublishOrGrant && (
              <Button
                type="button"
                variant="link"
                size="sm"
                className="h-auto px-1.5 py-0.5 font-normal"
                onClick={() => onPublish(m)}
              >
                发布授权
              </Button>
            )}
            {m.can_edit &&
              (m.status === 1 ? (
                <Button
                  type="button"
                  variant="link"
                  size="sm"
                  className="h-auto px-1.5 py-0.5 font-normal"
                  onClick={() => openMigration('deactivate', m)}
                >
                  停用
                </Button>
              ) : (
                <Button
                  type="button"
                  variant="link"
                  size="sm"
                  className="h-auto px-1.5 py-0.5 font-normal"
                  onClick={() => void run(() => modelApi.update(m, { status: 1 }), '模型已启用')}
                >
                  启用
                </Button>
              ))}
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
                    一键测试
                  </DropdownMenuItem>
                )}
                {slotsForModel(m).map((slot) => {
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
          </div>
        );
      },
    },
  ];

  const enabled = models.filter((m) => m.status === 1).length;

  return (
    <div className="flex flex-col gap-4">
      <PageFilters>
        <SearchInput
          value={filters.keyword}
          onChange={(keyword) => setFilters((prev) => ({ ...prev, keyword }))}
          placeholder="搜索模型名称或模型 ID"
          className="w-full md:w-[260px]"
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
          value={filters.status === undefined ? ALL : String(filters.status)}
          items={[
            { value: ALL, label: '全部状态' },
            { value: '1', label: '已启用' },
            { value: '0', label: '已停用' },
          ]}
          onValueChange={(value) =>
            setFilters((prev) => ({
              ...prev,
              status: value === ALL || !value ? undefined : (Number(value) as 0 | 1),
            }))
          }
        >
          <SelectTrigger className="w-full sm:w-[150px]" aria-label="按状态筛选">
            <SelectValue placeholder="全部状态" />
          </SelectTrigger>
          <SelectContent>
            <SelectItem value={ALL}>全部状态</SelectItem>
            <SelectItem value="1">已启用</SelectItem>
            <SelectItem value="0">已停用</SelectItem>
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
        <Button type="button" variant="outline" onClick={() => setFilters({ keyword: '' })}>
          重置
        </Button>
      </PageFilters>

      <ResponsiveTable
        columns={columns}
        dataSource={rows}
        rowKey="id"
        loading={loading}
        emptyText="没有符合条件的模型"
        summary={`共 ${models.length} 个模型 · ${enabled} 个已启用`}
      />

      <ModelMigrationDialog
        open={migrationOpen}
        action={migrationState?.action ?? 'deactivate'}
        model={migrationState?.model}
        allModels={models}
        sessionKey={migrationState?.key ?? 0}
        onOpenChange={setMigrationOpen}
      />
    </div>
  );
}

function ModelCapabilityTags({ model }: { model: Model }) {
  const capsSet = new Set(effectiveCapabilitiesOf(model));
  const overrides = model.capability_overrides ?? {};
  const nativeSet = new Set(model.native_capabilities ?? []);
  const capabilities = capabilityOrder.filter((c) => capsSet.has(c));
  const forcedOff = capabilityOrder.filter((c) => overrides[c] === false && nativeSet.has(c));

  if (capabilities.length === 0 && forcedOff.length === 0) {
    return (
      <Badge
        variant="outline"
        className="border-border bg-secondary font-normal text-muted-foreground"
      >
        {modelKindLabels[model.model_kind]}
      </Badge>
    );
  }

  return (
    <div
      data-model-capabilities={model.id}
      className="flex max-w-[260px] flex-wrap items-center gap-1.5"
    >
      {capabilities.map((cap) => {
        const isForcedOn = overrides[cap] === true;
        if (!isForcedOn) {
          return (
            <Badge
              key={cap}
              variant="outline"
              data-capability={cap}
              data-source="native"
              className="border-border bg-secondary font-normal text-foreground"
            >
              {capabilityLabels[cap]}
            </Badge>
          );
        }
        return (
          <Tooltip key={cap}>
            <TooltipTrigger
              render={
                <Badge
                  variant="outline"
                  tabIndex={0}
                  data-capability={cap}
                  data-source="override-on"
                  className="cursor-help border-[var(--nw-primary-border)] bg-[var(--nw-primary-subtle)] font-normal text-[var(--nw-type-accent)]"
                />
              }
            >
              +{capabilityLabels[cap]}
            </TooltipTrigger>
            <TooltipContent>人工覆写：强制开启</TooltipContent>
          </Tooltip>
        );
      })}
      {forcedOff.map((cap) => (
        <Tooltip key={`off-${cap}`}>
          <TooltipTrigger
            render={
              <Badge
                variant="outline"
                tabIndex={0}
                data-capability={cap}
                data-source="override-off"
                className="cursor-help border-dashed border-[var(--nw-error-border)] bg-[var(--nw-error-bg)] font-normal text-[var(--nw-error)] line-through"
              />
            }
          >
            {capabilityLabels[cap]}
          </TooltipTrigger>
          <TooltipContent>人工覆写：已强制关闭原生能力</TooltipContent>
        </Tooltip>
      ))}
    </div>
  );
}

function ModelContextCell({ model }: { model: Model }) {
  const effective = model.effective_context_window ?? model.context_window;
  const isManual = Boolean(model.context_window);
  const isMapped = !isManual && Boolean(model.standard_model && effective);
  const isAuto = !isManual && !model.standard_model && Boolean(effective);

  if (!effective && !model.standard_model) {
    return <span>—</span>;
  }

  const tooltip = isManual
    ? model.standard_model
      ? `手动配置：${model.context_window!.toLocaleString('en-US')} Token（已映射 ${model.standard_model}）`
      : `手动配置：${model.context_window!.toLocaleString('en-US')} Token`
    : isMapped
      ? `来自标准模型映射 ${model.standard_model}：${effective!.toLocaleString('en-US')} Token`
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
