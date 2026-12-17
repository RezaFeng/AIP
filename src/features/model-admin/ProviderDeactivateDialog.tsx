import { useMutation, useQuery } from '@tanstack/react-query';
import { AlertTriangle, ChevronDown, ChevronRight } from 'lucide-react';
import { useState } from 'react';
import { toast } from 'sonner';
import {
  providerApi,
  type Model,
  type ModelMigrationInput,
  type Provider,
  type ProviderDeactivateInput,
} from '@/api/models';
import { Alert, AlertDescription, AlertTitle } from '@/components/ui/alert';
import { Badge } from '@/components/ui/badge';
import { Button } from '@/components/ui/button';
import { Checkbox } from '@/components/ui/checkbox';
import { Collapsible, CollapsibleContent, CollapsibleTrigger } from '@/components/ui/collapsible';
import {
  Dialog,
  DialogContent,
  DialogDescription,
  DialogFooter,
  DialogHeader,
  DialogTitle,
} from '@/components/ui/dialog';
import { Label } from '@/components/ui/label';
import { RadioGroup, RadioGroupItem } from '@/components/ui/radio-group';
import {
  Select,
  SelectContent,
  SelectItem,
  SelectTrigger,
  SelectValue,
} from '@/components/ui/select';
import { Skeleton } from '@/components/ui/skeleton';
import { usePermissions } from '@/features/auth/permissions';
import { cn } from '@/lib/utils';
import { useModelAdminCache } from './queries';

interface Props {
  open: boolean;
  provider?: Provider;
  allModels: Model[];
  sessionKey: number;
  onOpenChange: (open: boolean) => void;
}

const DEFAULT_STRATEGY = '__default__';
const FOLLOW_CONVERSATION = '__follow__';

export function ProviderDeactivateDialog({
  open,
  provider,
  allModels,
  sessionKey,
  onOpenChange,
}: Props) {
  return (
    <Dialog open={open} onOpenChange={onOpenChange}>
      <DialogContent className="sm:max-w-[640px]">
        {provider && (
          <ProviderDeactivateBody
            key={`${sessionKey}-${provider.id}`}
            provider={provider}
            allModels={allModels}
            onClose={() => onOpenChange(false)}
          />
        )}
      </DialogContent>
    </Dialog>
  );
}

function ProviderDeactivateBody({
  provider,
  allModels,
  onClose,
}: {
  provider: Provider;
  allModels: Model[];
  onClose: () => void;
}) {
  const cache = useModelAdminCache();
  const { isPlatformAdmin } = usePermissions();

  const refsQuery = useQuery({
    queryKey: ['provider-references', provider.id],
    queryFn: () => providerApi.references(provider.id),
    staleTime: 0,
  });

  const externalCandidates = allModels.filter(
    (m) => m.provider_id !== provider.id && m.status === 1 && m.model_kind === 'chat',
  );

  const [mode, setMode] = useState<'replace' | 'follow_conversation'>(() =>
    externalCandidates.length > 0 ? 'replace' : 'follow_conversation',
  );
  const [targetModelId, setTargetModelId] = useState<string>(() =>
    externalCandidates[0] ? String(externalCandidates[0].id) : '',
  );
  const [inheritTenantGrants, setInheritTenantGrants] = useState(
    () => isPlatformAdmin && provider.owner_scope === 'platform',
  );
  const [perModelOpen, setPerModelOpen] = useState(false);
  const [perModelChoice, setPerModelChoice] = useState<Record<number, string>>({});

  const refs = refsQuery.data;
  const affectedModels = (refs?.models ?? []).filter(
    (m) =>
      m.total_agents > 0 ||
      (m.default_slots?.length ?? 0) > 0 ||
      m.project_count > 0 ||
      m.space_count > 0 ||
      m.automation_count > 0,
  );
  const totalSlots = affectedModels.reduce((sum, m) => sum + (m.default_slots?.length ?? 0), 0);
  const totalProjects = affectedModels.reduce((sum, m) => sum + m.project_count, 0);
  const totalSpaces = affectedModels.reduce((sum, m) => sum + m.space_count, 0);
  const totalAutomations = affectedModels.reduce((sum, m) => sum + m.automation_count, 0);
  const hasRefs = Boolean(refs && (refs.total_agents > 0 || affectedModels.length > 0));
  const selectedTarget = externalCandidates.find((c) => String(c.id) === targetModelId);
  const showInheritGrants =
    isPlatformAdmin &&
    mode === 'replace' &&
    (provider.owner_scope === 'platform' || selectedTarget?.owner_scope === 'platform');

  const submit = useMutation({
    mutationFn: async () => {
      let body: ProviderDeactivateInput | null = null;
      if (hasRefs) {
        const defaultMigration: ModelMigrationInput = {
          mode,
          target_model_id: mode === 'replace' && targetModelId ? Number(targetModelId) : null,
          inherit_tenant_grants: showInheritGrants ? inheritTenantGrants : false,
        };
        const perModel: Record<string, ModelMigrationInput> = {};
        for (const [modelIdStr, choice] of Object.entries(perModelChoice)) {
          if (!choice || choice === DEFAULT_STRATEGY) continue;
          if (choice === FOLLOW_CONVERSATION) {
            perModel[modelIdStr] = {
              mode: 'follow_conversation',
              target_model_id: null,
              inherit_tenant_grants: false,
            };
          } else {
            perModel[modelIdStr] = {
              mode: 'replace',
              target_model_id: Number(choice),
              inherit_tenant_grants: showInheritGrants ? inheritTenantGrants : false,
            };
          }
        }
        body = {
          migration: defaultMigration,
          ...(Object.keys(perModel).length > 0 ? { per_model: perModel } : {}),
        };
      }
      return providerApi.deactivate(provider, body);
    },
    onSuccess: async (result) => {
      await Promise.all([cache.refreshProviders(), cache.refreshModels()]);
      if (result.migrated_agents > 0) {
        toast.success(`供应商已停用，已迁移 ${result.migrated_agents} 个 AI员工`);
      } else {
        toast.success('供应商已停用');
      }
      onClose();
    },
    onError: (error) => {
      toast.error(error.message);
    },
  });

  const canConfirm =
    !refsQuery.isPending &&
    !refsQuery.isError &&
    (!hasRefs || mode === 'follow_conversation' || Boolean(targetModelId));

  return (
    <>
      <DialogHeader>
        <DialogTitle>停用供应商「{provider.name}」？</DialogTitle>
        <DialogDescription>
          停用后该供应商下全部模型将不可调用，系统将按迁移策略处理所有受影响的引用。
        </DialogDescription>
      </DialogHeader>

      <div className="flex max-h-[65vh] flex-col gap-4 overflow-y-auto py-1">
        {refsQuery.isPending ? (
          <div className="flex flex-col gap-2">
            <Skeleton className="h-14 w-full" />
            <Skeleton className="h-24 w-full" />
          </div>
        ) : refsQuery.isError ? (
          <Alert className="border-[var(--nw-error-border)] bg-[var(--nw-error-bg)] text-foreground">
            <AlertTriangle className="text-[var(--nw-error)]" />
            <AlertTitle>引用盘点失败</AlertTitle>
            <AlertDescription className="text-foreground">
              {refsQuery.error.message}
            </AlertDescription>
          </Alert>
        ) : !hasRefs ? (
          <p className="text-sm text-muted-foreground">
            该供应商下的模型暂未被 AI员工、默认模型配置或其他业务引用，可直接停用。
          </p>
        ) : (
          <>
            <Alert className="border-[var(--nw-warning-border)] bg-[var(--nw-warning-bg)] text-foreground">
              <AlertTriangle className="text-[var(--nw-warning)]" />
              <AlertTitle className="line-clamp-none">
                共有 {affectedModels.length} 个模型存在业务引用
              </AlertTitle>
              <AlertDescription className="text-foreground">
                <div className="mt-1.5 flex flex-wrap gap-1.5">
                  {refs!.total_agents > 0 && (
                    <Badge
                      variant="outline"
                      className="rounded-full border-[var(--nw-warning-border)] bg-card font-normal text-foreground"
                    >
                      AI员工 {refs!.total_agents} 个
                    </Badge>
                  )}
                  {totalSlots > 0 && (
                    <Badge
                      variant="outline"
                      className="rounded-full border-[var(--nw-warning-border)] bg-card font-normal text-foreground"
                    >
                      默认模型配置 {totalSlots} 项
                    </Badge>
                  )}
                  {totalProjects > 0 && (
                    <Badge
                      variant="outline"
                      className="rounded-full border-[var(--nw-warning-border)] bg-card font-normal text-foreground"
                    >
                      项目工作区 {totalProjects} 个
                    </Badge>
                  )}
                  {totalSpaces > 0 && (
                    <Badge
                      variant="outline"
                      className="rounded-full border-[var(--nw-warning-border)] bg-card font-normal text-foreground"
                    >
                      协作空间 {totalSpaces} 个
                    </Badge>
                  )}
                  {totalAutomations > 0 && (
                    <Badge
                      variant="outline"
                      className="rounded-full border-[var(--nw-warning-border)] bg-card font-normal text-foreground"
                    >
                      自动化任务 {totalAutomations} 个
                    </Badge>
                  )}
                </div>
              </AlertDescription>
            </Alert>

            <div className="flex flex-col gap-3">
              <Label>默认迁移策略</Label>
              <RadioGroup
                value={mode}
                onValueChange={(v) => setMode(v as 'replace' | 'follow_conversation')}
                className="flex flex-col gap-2.5"
              >
                <Label
                  htmlFor="prov-mig-replace"
                  className={cn(
                    'flex cursor-pointer items-start gap-2.5 rounded-lg border p-3.5 font-normal transition-colors',
                    mode === 'replace'
                      ? 'border-primary bg-[var(--nw-primary-subtle)]'
                      : 'border-border bg-card hover:bg-accent/40',
                  )}
                >
                  <RadioGroupItem
                    id="prov-mig-replace"
                    value="replace"
                    disabled={externalCandidates.length === 0}
                    className="mt-0.5"
                  />
                  <div className="flex flex-col gap-0.5">
                    <span className="font-medium text-foreground">切换至其他模型</span>
                    <span className="text-xs text-muted-foreground">
                      统一将受影响 AI员工切换至其他已启用供应商的模型。
                    </span>
                  </div>
                </Label>
                <Label
                  htmlFor="prov-mig-follow"
                  className={cn(
                    'flex cursor-pointer items-start gap-2.5 rounded-lg border p-3.5 font-normal transition-colors',
                    mode === 'follow_conversation'
                      ? 'border-primary bg-[var(--nw-primary-subtle)]'
                      : 'border-border bg-card hover:bg-accent/40',
                  )}
                >
                  <RadioGroupItem
                    id="prov-mig-follow"
                    value="follow_conversation"
                    className="mt-0.5"
                  />
                  <div className="flex flex-col gap-0.5">
                    <span className="font-medium text-foreground">转为跟随对话模型</span>
                    <span className="text-xs text-muted-foreground">
                      清空受影响 AI员工的固定模型，运行时跟随对话所选模型。
                    </span>
                  </div>
                </Label>
              </RadioGroup>
            </div>

            {mode === 'replace' && (
              <div className="flex flex-col gap-3 rounded-lg border border-border bg-[var(--nw-surface-muted)] p-4">
                <div className="flex flex-col gap-1.5">
                  <Label htmlFor="prov-mig-target">默认目标模型</Label>
                  <Select
                    value={targetModelId || null}
                    items={externalCandidates.map((m) => ({
                      value: String(m.id),
                      label: `${m.display_name}（${m.external_id}）`,
                    }))}
                    onValueChange={(v) => v && setTargetModelId(v)}
                  >
                    <SelectTrigger id="prov-mig-target" className="w-full bg-background">
                      <SelectValue placeholder="请选择目标模型" />
                    </SelectTrigger>
                    <SelectContent>
                      {externalCandidates.map((m) => (
                        <SelectItem key={m.id} value={String(m.id)}>
                          {m.display_name}（{m.external_id}）
                        </SelectItem>
                      ))}
                    </SelectContent>
                  </Select>
                </div>

                {showInheritGrants && (
                  <Label className="w-fit cursor-pointer gap-2 font-normal text-foreground">
                    <Checkbox
                      checked={inheritTenantGrants}
                      onCheckedChange={(checked) => setInheritTenantGrants(checked === true)}
                    />
                    <span>跨单位替换时自动继承原模型的单位授权范围</span>
                  </Label>
                )}
              </div>
            )}

            {affectedModels.length > 0 && (
              <Collapsible open={perModelOpen} onOpenChange={setPerModelOpen}>
                <CollapsibleTrigger
                  render={
                    <button
                      type="button"
                      className="flex w-full cursor-pointer items-center justify-between rounded-lg border border-border bg-card px-3 py-2 text-left text-xs font-medium text-foreground hover:bg-accent"
                    />
                  }
                >
                  <span>按单个模型指定迁移策略（{affectedModels.length}）</span>
                  {perModelOpen ? (
                    <ChevronDown className="size-4 text-muted-foreground" />
                  ) : (
                    <ChevronRight className="size-4 text-muted-foreground" />
                  )}
                </CollapsibleTrigger>
                <CollapsibleContent className="mt-2">
                  <ul className="flex flex-col gap-2 rounded-lg border border-border bg-[var(--nw-surface-muted)] p-2.5">
                    {affectedModels.map((ref) => {
                      const source = allModels.find((m) => m.id === ref.model_id);
                      const sameKindCandidates = allModels.filter(
                        (m) =>
                          m.provider_id !== provider.id &&
                          m.status === 1 &&
                          (!source || m.model_kind === source.model_kind),
                      );
                      const val = perModelChoice[ref.model_id] ?? DEFAULT_STRATEGY;
                      return (
                        <li
                          key={ref.model_id}
                          className="flex flex-wrap items-center justify-between gap-2 rounded-md border border-border bg-card px-3 py-2"
                        >
                          <div className="min-w-0 flex-1">
                            <div className="truncate text-xs font-medium text-foreground">
                              {source?.display_name ?? `模型 #${ref.model_id}`}
                            </div>
                            <div className="mt-0.5 flex flex-wrap gap-1.5 text-xs text-muted-foreground">
                              <Badge
                                variant="outline"
                                className="rounded-full border-border bg-secondary px-1.5 py-0 text-xs font-normal"
                              >
                                AI员工 {ref.total_agents}
                              </Badge>
                              {(ref.default_slots?.length ?? 0) > 0 && (
                                <Badge
                                  variant="outline"
                                  className="rounded-full border-border bg-secondary px-1.5 py-0 text-xs font-normal"
                                >
                                  默认配置 {ref.default_slots!.length}
                                </Badge>
                              )}
                            </div>
                          </div>
                          <Select
                            value={val}
                            items={[
                              { value: DEFAULT_STRATEGY, label: '沿用默认策略' },
                              { value: FOLLOW_CONVERSATION, label: '转为跟随对话模型' },
                              ...sameKindCandidates.map((m) => ({
                                value: String(m.id),
                                label: m.display_name,
                              })),
                            ]}
                            onValueChange={(next) =>
                              next &&
                              setPerModelChoice((prev) => ({
                                ...prev,
                                [ref.model_id]: next,
                              }))
                            }
                          >
                            <SelectTrigger size="sm" className="h-8 w-44 bg-background text-xs">
                              <SelectValue />
                            </SelectTrigger>
                            <SelectContent align="end">
                              <SelectItem value={DEFAULT_STRATEGY}>沿用默认策略</SelectItem>
                              <SelectItem value={FOLLOW_CONVERSATION}>转为跟随对话模型</SelectItem>
                              {sameKindCandidates.map((m) => (
                                <SelectItem key={m.id} value={String(m.id)}>
                                  {m.display_name}
                                </SelectItem>
                              ))}
                            </SelectContent>
                          </Select>
                        </li>
                      );
                    })}
                  </ul>
                </CollapsibleContent>
              </Collapsible>
            )}
          </>
        )}
      </div>

      <DialogFooter>
        <Button type="button" variant="outline" disabled={submit.isPending} onClick={onClose}>
          取消
        </Button>
        <Button
          type="button"
          variant="destructive"
          disabled={!canConfirm}
          loading={submit.isPending}
          onClick={() => submit.mutate()}
        >
          {hasRefs ? '确认迁移并停用' : '确认停用'}
        </Button>
      </DialogFooter>
    </>
  );
}
