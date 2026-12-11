import { CircleAlert, Ellipsis } from 'lucide-react';
import { useState } from 'react';
import { toast } from 'sonner';
import { modelApi, type Model, type ModelDefaultSlot, type Provider } from '@/api/models';
import { confirmDialog } from '@/components/ConfirmDialog';
import { InfoPanel } from '@/components/InfoPanel';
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
import { useAction } from '@/hooks/useAction';
import { matchesKeyword } from '@/utils/search';
import {
  availabilityFailureLabel,
  availabilityLabel,
  capabilityLabels,
  defaultSlotLabels,
  formatContextLength,
  modelType,
  modelTypeLabels,
  unverifiedCapabilities,
  type ModelType,
} from './labels';
import { useModelAdminCache } from './queries';
import { describeError, testModel } from './testing';

interface Props {
  models: Model[];
  providers: Provider[];
  loading: boolean;
  onEdit: (model: Model) => void;
}

interface Filters {
  keyword: string;
  providerId?: number;
  status?: 0 | 1;
  type?: ModelType;
}

const ALL = '__all__';

export function ModelTable({ models, providers, loading, onEdit }: Props) {
  const cache = useModelAdminCache();
  const [filters, setFilters] = useState<Filters>({ keyword: '' });
  const providerName = (id: number) => providers.find((p) => p.id === id)?.name ?? '—';

  const rows = models.filter(
    (m) =>
      matchesKeyword(filters.keyword, m.display_name, m.external_id) &&
      (filters.providerId === undefined || m.provider_id === filters.providerId) &&
      (filters.status === undefined || m.status === filters.status) &&
      (filters.type === undefined || modelType(m) === filters.type),
  );

  const { run } = useAction(cache.refreshModels);

  const confirmDisable = (model: Model) =>
    confirmDialog({
      title: `停用 ${model.display_name}？`,
      description: (
        <div className="flex flex-col gap-3">
          <p>停用后，该模型将从用户端的模型选择器中隐藏，并停止接受新的调用。</p>
          <InfoPanel
            items={[
              { key: 'id', label: '模型 ID', value: model.external_id },
              { key: 'provider', label: '供应商', value: providerName(model.provider_id) },
              { key: 'scope', label: '当前可用范围', value: availabilityLabel(model) },
            ]}
          />
        </div>
      ),
      confirmText: '确认',
      destructive: true,
      onConfirm: () => run(() => modelApi.update(model, { status: 0 }), '模型已停用'),
    });

  const confirmDelete = (model: Model) =>
    confirmDialog({
      title: `删除 ${model.display_name}？`,
      description: '删除后不可恢复；仍被 AI员工使用的模型无法删除。',
      confirmText: '删除',
      destructive: true,
      onConfirm: () => run(() => modelApi.remove(model), '模型已删除'),
    });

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
          <div className="flex flex-wrap items-center gap-2 font-medium text-foreground">
            <span>{m.display_name}</span>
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
      key: 'type',
      title: '模型类型',
      render: (_, m) => {
        const pending = unverifiedCapabilities(m);
        return (
          <span className="inline-flex items-center gap-1.5">
            {modelTypeLabels[modelType(m)]}
            {pending.length > 0 && (
              <Tooltip>
                <TooltipTrigger
                  render={
                    <span
                      tabIndex={0}
                      className="inline-flex cursor-help items-center text-[var(--nw-warning)]"
                      aria-label={`待验证：${pending.map((c) => capabilityLabels[c]).join('、')}`}
                    />
                  }
                >
                  <CircleAlert className="size-3.5" />
                </TooltipTrigger>
                <TooltipContent>
                  待验证：{pending.map((c) => capabilityLabels[c]).join('、')}
                </TooltipContent>
              </Tooltip>
            )}
          </span>
        );
      },
    },
    { key: 'context', title: '上下文', render: (_, m) => formatContextLength(m.context_window) },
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
    { key: 'availability', title: '可用范围', render: (_, m) => availabilityLabel(m) },
    {
      key: 'actions',
      title: '操作',
      render: (_, m) => (
        <div className="flex items-center gap-1">
          <Button
            type="button"
            variant="link"
            size="sm"
            className="h-auto px-1.5 py-0.5 font-normal"
            onClick={() => onEdit(m)}
          >
            编辑
          </Button>
          {m.status === 1 ? (
            <Button
              type="button"
              variant="link"
              size="sm"
              className="h-auto px-1.5 py-0.5 font-normal"
              onClick={() => void confirmDisable(m)}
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
          )}
          <DropdownMenu>
            <DropdownMenuTrigger
              render={<Button type="button" variant="ghost" size="icon-xs" aria-label="更多操作" />}
            >
              <Ellipsis className="size-4" />
            </DropdownMenuTrigger>
            <DropdownMenuContent align="end">
              <DropdownMenuItem disabled={m.status !== 1} onClick={() => void runTest(m)}>
                一键测试
              </DropdownMenuItem>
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
              <DropdownMenuSeparator />
              <DropdownMenuItem variant="destructive" onClick={() => void confirmDelete(m)}>
                删除
              </DropdownMenuItem>
            </DropdownMenuContent>
          </DropdownMenu>
        </div>
      ),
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
          value={filters.type ?? ALL}
          items={[
            { value: ALL, label: '全部模型类型' },
            ...Object.entries(modelTypeLabels).map(([value, label]) => ({ value, label })),
          ]}
          onValueChange={(value) =>
            setFilters((prev) => ({
              ...prev,
              type: value === ALL || !value ? undefined : (value as ModelType),
            }))
          }
        >
          <SelectTrigger className="w-full sm:w-[150px]" aria-label="按模型类型筛选">
            <SelectValue placeholder="全部模型类型" />
          </SelectTrigger>
          <SelectContent>
            <SelectItem value={ALL}>全部模型类型</SelectItem>
            {Object.entries(modelTypeLabels).map(([value, label]) => (
              <SelectItem key={value} value={value}>
                {label}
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
    </div>
  );
}

function slotsForModel(model: Model): ModelDefaultSlot[] {
  if (model.model_kind === 'embedding') return ['embedding_default'];
  if (model.model_kind === 'rerank') return ['rerank_default'];
  return ['chat_default', 'summary_default'];
}
