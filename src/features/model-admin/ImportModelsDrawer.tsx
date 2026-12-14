import { useMutation, useQuery, type UseQueryResult } from '@tanstack/react-query';
import { LoaderCircle, X } from 'lucide-react';
import { useState } from 'react';
import { toast } from 'sonner';
import {
  modelApi,
  providerApi,
  type DiscoveredModel,
  type Model,
  type ModelDiscovery,
  type ModelParams,
} from '@/api/models';
import { breakpoints } from '@/app/breakpoints';
import { EmptyState } from '@/components/EmptyState';
import { MultiSelect } from '@/components/MultiSelect';
import { SearchInput } from '@/components/SearchInput';
import { Button } from '@/components/ui/button';
import { Checkbox } from '@/components/ui/checkbox';
import { Label } from '@/components/ui/label';
import {
  Select,
  SelectContent,
  SelectItem,
  SelectTrigger,
  SelectValue,
} from '@/components/ui/select';
import {
  Sheet,
  SheetContent,
  SheetDescription,
  SheetFooter,
  SheetHeader,
  SheetTitle,
} from '@/components/ui/sheet';
import { useMinWidth } from '@/hooks/useMediaQuery';
import { cn } from '@/lib/utils';
import { matchesKeyword } from '@/utils/search';
import { effectiveCapabilitiesOf, failureLabel, toCapabilityOverrides } from './labels';
import { ModelCard } from './ModelCard';
import { ModelParamsForm } from './ModelParamsForm';
import { useModelAdminCache, useProviders } from './queries';
import { describeError, testModel, type TestOutcome } from './testing';

interface Props {
  open: boolean;
  providerId?: number;
  sessionKey: number;
  onOpenChange: (open: boolean) => void;
}

const PARAMS_FORM_ID = 'import-model-params';

export function ImportModelsDrawer({ open, providerId, sessionKey, onOpenChange }: Props) {
  const isLaptopUp = useMinWidth(breakpoints.laptop);
  const [editing, setEditing] = useState(false);

  const widthClass = !isLaptopUp
    ? 'w-full max-w-full sm:max-w-full'
    : editing
      ? 'w-full sm:max-w-[min(1200px,95vw)]'
      : 'w-full sm:max-w-[700px]';

  return (
    <Sheet open={open} onOpenChange={onOpenChange}>
      <SheetContent side="right" className={cn('gap-0 p-0', widthClass)}>
        <ImportModelsBody
          key={sessionKey}
          initialProviderId={providerId}
          isLaptopUp={isLaptopUp}
          onEditingChange={setEditing}
          onClose={() => onOpenChange(false)}
        />
      </SheetContent>
    </Sheet>
  );
}

function ImportModelsBody({
  initialProviderId,
  isLaptopUp,
  onEditingChange,
  onClose,
}: {
  initialProviderId?: number;
  isLaptopUp: boolean;
  onEditingChange: (editing: boolean) => void;
  onClose: () => void;
}) {
  const cache = useModelAdminCache();
  const { data: providers = [] } = useProviders();
  const [providerId, setProviderId] = useState(initialProviderId);
  const [keyword, setKeyword] = useState('');
  const [selected, setSelected] = useState<string[]>([]);
  const [drafts, setDrafts] = useState<Record<string, ModelParams>>({});
  const [editing, setEditingModel] = useState<DiscoveredModel>();
  const [imported, setImported] = useState<Model[]>();
  const [outcomes, setOutcomes] = useState<Record<number, TestOutcome>>({});

  const updateEditing = (next?: DiscoveredModel) => {
    setEditingModel(next);
    onEditingChange(Boolean(next));
  };

  const discovery = useQuery({
    queryKey: ['provider-models', providerId],
    queryFn: () => providerApi.discover(providerId!),
    enabled: providerId !== undefined,
    staleTime: 0,
  });
  const candidates = discovery.data?.models ?? [];
  const selectable = candidates.filter((m) => !m.already_added);
  const visible = candidates.filter((m) => matchesKeyword(keyword, m.external_id, m.display_name));
  const paramsOf = (m: DiscoveredModel) => drafts[m.external_id] ?? defaultParams(m);

  const switchProvider = (id: number) => {
    setProviderId(id);
    setSelected([]);
    setDrafts({});
    updateEditing(undefined);
  };

  const toggle = (id: string, checked: boolean) =>
    setSelected((prev) => (checked ? [...prev, id] : prev.filter((x) => x !== id)));

  const testAll = async (models: Model[]) => {
    setOutcomes(Object.fromEntries(models.map((m) => [m.id, { status: 'testing' }])));
    await Promise.all(
      models.map(async (model) => {
        const outcome = await testModel(model).catch(describeError);
        setOutcomes((prev) => ({ ...prev, [model.id]: outcome }));
      }),
    );
    await cache.refreshModels();
  };

  /** 导入勾选的模型，随后逐个测试（测试结果决定模型能否在用户端使用）。 */
  const save = useMutation({
    mutationFn: () =>
      modelApi.import(
        providerId!,
        candidates
          .filter((m) => selected.includes(m.external_id))
          .map((m) => {
            const p = paramsOf(m);
            return {
              external_id: m.external_id,
              display_name: p.display_name,
              model_kind: p.model_kind,
              capability_overrides: toCapabilityOverrides(p.capabilities),
              context_window: p.context_window,
              standard_model: p.standard_model,
              max_output_tokens: p.max_output_tokens,
              status: 1,
            };
          }),
      ),
    onSuccess: async (result) => {
      if (result.skipped_existing.length) {
        toast.warning(`已跳过已接入的模型：${result.skipped_existing.join('、')}`);
      }
      updateEditing(undefined);
      setImported(result.created);
      await cache.refreshModels();
      await testAll(result.created);
    },
    onError: (error) => {
      toast.error(error.message);
    },
  });

  const showList = !editing || isLaptopUp;
  const twoPane = Boolean(editing) && isLaptopUp;
  const selectAllState: boolean | 'indeterminate' =
    selectable.length > 0 && selected.length === selectable.length
      ? true
      : selected.length > 0
        ? 'indeterminate'
        : false;

  return (
    <>
      <SheetHeader className="border-b border-border px-6 py-4 pr-12">
        <SheetTitle>从供应商接入模型</SheetTitle>
        <SheetDescription className="sr-only">
          从已启用供应商获取模型列表、调整参数并导入测试
        </SheetDescription>
      </SheetHeader>

      <div className="flex-1 overflow-y-auto px-6 py-6">
        <div className={cn('grid h-full gap-6', twoPane ? 'grid-cols-2' : 'grid-cols-1')}>
          {showList && (
            <section className="flex min-w-0 flex-col gap-3">
              {imported ? (
                <>
                  <h3 className="text-base font-medium text-foreground">测试已接入的模型</h3>
                  {imported.map((model) => (
                    <ModelCard
                      key={model.id}
                      name={model.display_name}
                      externalId={model.external_id}
                      params={{
                        model_kind: model.model_kind,
                        capabilities: effectiveCapabilitiesOf(model),
                        context_window: model.context_window,
                        effective_context_window: model.effective_context_window,
                        standard_model: model.standard_model,
                      }}
                      outcome={outcomes[model.id]}
                    />
                  ))}
                </>
              ) : (
                <>
                  <div className="flex flex-wrap items-center gap-3">
                    <span className="text-sm text-foreground">供应商</span>
                    <Select
                      value={providerId === undefined ? null : String(providerId)}
                      items={providers
                        .filter((p) => p.status === 1)
                        .map((p) => ({ value: String(p.id), label: p.name }))}
                      onValueChange={(value) => value && switchProvider(Number(value))}
                    >
                      <SelectTrigger className="w-[220px]">
                        <SelectValue placeholder="选择供应商" />
                      </SelectTrigger>
                      <SelectContent>
                        {providers
                          .filter((p) => p.status === 1)
                          .map((p) => (
                            <SelectItem key={p.id} value={String(p.id)}>
                              {p.name}
                            </SelectItem>
                          ))}
                      </SelectContent>
                    </Select>
                    <Button
                      type="button"
                      variant="outline"
                      disabled={providerId === undefined}
                      loading={discovery.isFetching}
                      onClick={() => void discovery.refetch()}
                    >
                      获取模型
                    </Button>
                    <DiscoveryStatus discovery={discovery} />
                  </div>

                  <h3 className="mt-2 text-base font-medium text-foreground">选择模型</h3>
                  <SearchInput
                    value={keyword}
                    onChange={setKeyword}
                    placeholder="搜索模型 ID 或名称"
                  />

                  <Label className="w-fit cursor-pointer gap-2 py-1 font-normal text-foreground">
                    <Checkbox
                      disabled={!selectable.length}
                      checked={selectAllState === true}
                      indeterminate={selectAllState === 'indeterminate'}
                      onCheckedChange={(checked) =>
                        setSelected(checked === true ? selectable.map((m) => m.external_id) : [])
                      }
                    />
                    <span>
                      全选 · 已选择 {selected.length} / {selectable.length} 个模型
                    </span>
                  </Label>

                  <div className="relative flex flex-col gap-3">
                    {discovery.isFetching && (
                      <div className="flex items-center justify-center gap-2 rounded-lg border border-border bg-card/80 py-6 text-sm text-muted-foreground">
                        <LoaderCircle className="size-4 animate-spin text-primary motion-reduce:animate-pulse" />
                        正在获取模型列表…
                      </div>
                    )}
                    {visible.map((m) => (
                      <ModelCard
                        key={m.external_id}
                        name={paramsOf(m).display_name}
                        externalId={m.external_id}
                        params={paramsOf(m)}
                        added={m.already_added}
                        active={editing?.external_id === m.external_id}
                        checked={selected.includes(m.external_id)}
                        onCheck={(checked) => toggle(m.external_id, checked)}
                        onEdit={() => updateEditing(m)}
                      />
                    ))}
                    {!visible.length && !discovery.isFetching && (
                      <EmptyState
                        compact
                        description={providerId ? '没有可接入的模型' : '请先选择供应商'}
                      />
                    )}
                  </div>

                  <div className="mt-2 flex flex-col gap-3 border-t border-border pt-4">
                    <h3 className="text-base font-medium text-foreground">
                      单位授权{' '}
                      <span className="ml-1 text-sm font-normal text-[var(--nw-text-tertiary)]">
                        暂未开放
                      </span>
                    </h3>
                    <MultiSelect
                      value={[]}
                      onChange={() => {}}
                      disabled
                      placeholder="单位授权暂未开放，启用的模型对全部组织可见"
                    />
                  </div>
                </>
              )}
            </section>
          )}

          {editing && (
            <section
              className={cn(
                'flex min-w-0 flex-col gap-4',
                twoPane && 'border-l border-border pl-6',
              )}
            >
              <header className="flex items-center justify-between gap-2">
                <h3 className="truncate text-base font-medium text-foreground">
                  编辑参数 · {paramsOf(editing).display_name}
                </h3>
                <Button
                  type="button"
                  variant="ghost"
                  size="icon-sm"
                  onClick={() => updateEditing(undefined)}
                  aria-label="关闭参数编辑"
                >
                  <X className="size-4" />
                </Button>
              </header>
              <ModelParamsForm
                id={PARAMS_FORM_ID}
                externalId={editing.external_id}
                value={paramsOf(editing)}
                onSubmit={(params) => {
                  setDrafts((prev) => ({ ...prev, [editing.external_id]: params }));
                  updateEditing(undefined);
                }}
              />
              <div>
                <Button type="submit" form={PARAMS_FORM_ID}>
                  完成
                </Button>
              </div>
            </section>
          )}
        </div>
      </div>

      <SheetFooter className="flex-row justify-end gap-3 px-6 py-4">
        {imported ? (
          <Button type="button" onClick={onClose}>
            完成
          </Button>
        ) : (
          <>
            <Button type="button" variant="outline" onClick={onClose}>
              取消
            </Button>
            <Button
              type="button"
              disabled={!selected.length}
              loading={save.isPending}
              onClick={() => save.mutate()}
            >
              保存{selected.length > 0 ? `（${selected.length}）` : ''}
            </Button>
          </>
        )}
      </SheetFooter>
    </>
  );
}

function DiscoveryStatus({ discovery }: { discovery: UseQueryResult<ModelDiscovery> }) {
  const { data, error, isFetching } = discovery;
  if (isFetching) return null;
  if (error) return <span className="text-sm text-destructive">{(error as Error).message}</span>;
  if (!data) return null;
  if (!data.available) {
    return <span className="text-sm text-destructive">{failureLabel(data.failure)}</span>;
  }
  return (
    <span className="text-sm text-[var(--nw-success)]">
      已获取全部 {data.models?.length ?? 0} 个模型 · 刚刚更新
    </span>
  );
}

/** 结合后端推断的模态与模型 ID 预填默认参数。 */
function defaultParams({ external_id, display_name, inferred_kind }: DiscoveredModel): ModelParams {
  const id = external_id.toLowerCase();
  const kind =
    inferred_kind ?? (/embed/.test(id) ? 'embedding' : /rerank/.test(id) ? 'rerank' : 'chat');
  const capabilities: ModelParams['capabilities'] =
    kind === 'embedding'
      ? ['embedding']
      : kind === 'rerank'
        ? ['rerank']
        : [
            'text',
            'streaming',
            ...(/vl|vision/.test(id) ? (['vision'] as const) : []),
            ...(/reason|r1|think/.test(id) ? (['reasoning'] as const) : []),
          ];
  return {
    display_name,
    model_kind: kind,
    capabilities,
    context_window: null,
    standard_model: null,
    max_output_tokens: null,
  };
}
