import { useMutation, useQuery } from '@tanstack/react-query';
import { AlertTriangle, ChevronDown, ChevronUp } from 'lucide-react';
import { useState } from 'react';
import { toast } from 'sonner';
import { modelApi, type Model, type ModelMigrationInput, type ModelReferences } from '@/api/models';
import { Alert, AlertDescription, AlertTitle } from '@/components/ui/alert';
import { Badge } from '@/components/ui/badge';
import { Button } from '@/components/ui/button';
import { Checkbox } from '@/components/ui/checkbox';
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
import {
  capabilityLabels,
  capabilityOrder,
  defaultSlotLabels,
  effectiveCapabilitiesOf,
  usageFieldLabels,
} from './labels';
import { useModelAdminCache } from './queries';

export type ModelLifecycleAction = 'deactivate' | 'delete';

interface Props {
  open: boolean;
  action: ModelLifecycleAction;
  model?: Model;
  allModels: Model[];
  sessionKey: number;
  onOpenChange: (open: boolean) => void;
}

const DEFAULT_STRATEGY = '__default__';
const FOLLOW_CONVERSATION = '__follow__';

export function ModelMigrationDialog({
  open,
  action,
  model,
  allModels,
  sessionKey,
  onOpenChange,
}: Props) {
  return (
    <Dialog open={open} onOpenChange={onOpenChange}>
      <DialogContent className="sm:max-w-[640px]">
        {model && (
          <ModelMigrationBody
            key={`${sessionKey}-${action}-${model.id}`}
            action={action}
            model={model}
            allModels={allModels}
            onClose={() => onOpenChange(false)}
          />
        )}
      </DialogContent>
    </Dialog>
  );
}

function totalReferenceCount(refs: ModelReferences): number {
  return (
    refs.total_agents +
    (refs.default_slots?.length ?? 0) +
    refs.project_count +
    refs.space_count +
    refs.automation_count
  );
}

function ModelMigrationBody({
  action,
  model,
  allModels,
  onClose,
}: {
  action: ModelLifecycleAction;
  model: Model;
  allModels: Model[];
  onClose: () => void;
}) {
  const cache = useModelAdminCache();
  const { isPlatformAdmin } = usePermissions();
  const isDelete = action === 'delete';

  const refsQuery = useQuery({
    queryKey: ['model-references', model.id],
    queryFn: () => modelApi.references(model.id),
    staleTime: 0,
  });

  const candidates = allModels.filter(
    (m) => m.id !== model.id && m.status === 1 && m.model_kind === model.model_kind,
  );

  const [mode, setMode] = useState<'replace' | 'follow_conversation'>(() =>
    candidates.length > 0 ? 'replace' : 'follow_conversation',
  );
  const [targetModelId, setTargetModelId] = useState<string>(() =>
    candidates[0] ? String(candidates[0].id) : '',
  );
  const [inheritTenantGrants, setInheritTenantGrants] = useState(
    () => isPlatformAdmin && model.owner_scope === 'platform',
  );
  const [showAllAgents, setShowAllAgents] = useState(false);
  const [agentOverrides, setAgentOverrides] = useState<Record<number, string>>({});

  const refs = refsQuery.data;
  const totalRefs = refs ? totalReferenceCount(refs) : 0;
  const hasRefs = totalRefs > 0;
  const agents = refs?.agents ?? [];
  const slots = refs?.default_slots ?? [];
  const selectedTarget = candidates.find((c) => String(c.id) === targetModelId);
  const followGlobalLabel = selectedTarget
    ? `跟随全局（${selectedTarget.display_name}）`
    : '跟随全局';
  const overriddenAgentCount = agents.filter((agent) => {
    const val = agentOverrides[agent.agent_id];
    return Boolean(val && val !== DEFAULT_STRATEGY);
  }).length;
  const visibleAgents = showAllAgents ? agents : agents.slice(0, 3);
  const remainingAgentCount = Math.max(0, agents.length - visibleAgents.length);
  const showInheritGrants =
    isPlatformAdmin &&
    mode === 'replace' &&
    (model.owner_scope === 'platform' || selectedTarget?.owner_scope === 'platform');

  const sourceCaps = effectiveCapabilitiesOf(model);
  const targetCapsSet = new Set(selectedTarget ? effectiveCapabilitiesOf(selectedTarget) : []);
  const missingCapabilities =
    mode === 'replace' && selectedTarget
      ? capabilityOrder.filter((c) => sourceCaps.includes(c) && !targetCapsSet.has(c))
      : [];

  const submit = useMutation({
    mutationFn: async () => {
      let migration: ModelMigrationInput | null = null;
      if (hasRefs) {
        const overridesPayload: Record<string, number | null> = {};
        if (mode === 'replace') {
          for (const [agentId, val] of Object.entries(agentOverrides)) {
            if (val === DEFAULT_STRATEGY || !val) continue;
            overridesPayload[agentId] = val === FOLLOW_CONVERSATION ? null : Number(val);
          }
        }
        migration = {
          mode,
          target_model_id: mode === 'replace' && targetModelId ? Number(targetModelId) : null,
          ...(Object.keys(overridesPayload).length > 0
            ? { agent_overrides: overridesPayload }
            : {}),
          inherit_tenant_grants: showInheritGrants ? inheritTenantGrants : false,
        };
      }
      if (isDelete) {
        await modelApi.remove(model, migration);
        return null;
      }
      return modelApi.deactivate(model, migration);
    },
    onSuccess: async (result) => {
      await cache.refreshModels();
      if (isDelete) {
        toast.success('模型已删除');
      } else if (result && result.migrated_agents > 0) {
        toast.success(`模型已停用，已迁移 ${result.migrated_agents} 个 AI员工`);
      } else {
        toast.success('模型已停用');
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
        <DialogTitle>
          {hasRefs
            ? isDelete
              ? `删除「${model.display_name}」前请处理 ${totalRefs} 处关联`
              : `停用「${model.display_name}」前请处理 ${totalRefs} 处关联`
            : isDelete
              ? `删除模型「${model.display_name}」？`
              : `停用模型「${model.display_name}」？`}
        </DialogTitle>
        <DialogDescription>
          {isDelete
            ? '删除后不可恢复，系统将先完成关联引用迁移再移除该模型。'
            : '停用后该模型将从模型选择器中隐藏，系统将按所选策略迁移现有引用。'}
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
            未检测到 AI员工、默认模型配置、项目工作区、协作空间或自动化任务引用，可直接
            {isDelete ? '删除' : '停用'}。
          </p>
        ) : (
          <>
            <div className="grid grid-cols-2 gap-2.5 sm:grid-cols-4">
              {[
                {
                  key: 'agents',
                  label: 'AI员工',
                  count: refs!.total_agents,
                  unit: '个',
                },
                {
                  key: 'defaults',
                  label: '系统默认模型',
                  count: slots.length,
                  unit: '项',
                  detail:
                    slots
                      .map((slot) => defaultSlotLabels[slot] ?? slot)
                      .filter(Boolean)
                      .join('、') || undefined,
                },
                {
                  key: 'spaces_projects',
                  label: '协作群与项目',
                  count: refs!.space_count + refs!.project_count,
                  unit: '个',
                },
                {
                  key: 'automations',
                  label: '自动任务',
                  count: refs!.automation_count,
                  unit: '个',
                },
              ].map((stat) => {
                const active = stat.count > 0;
                return (
                  <div
                    key={stat.key}
                    className={cn(
                      'flex flex-col gap-1 rounded-lg border px-3 py-2.5',
                      active
                        ? 'border-[var(--nw-warning-border)] bg-[var(--nw-warning-bg)]'
                        : 'border-border bg-[var(--nw-surface-muted)] opacity-60',
                    )}
                  >
                    <span className="text-xs text-muted-foreground">{stat.label}</span>
                    <div className="flex items-baseline gap-1">
                      <span
                        className={cn(
                          'text-lg leading-none font-semibold tabular-nums',
                          active ? 'text-[var(--nw-warning-strong)]' : 'text-muted-foreground',
                        )}
                      >
                        {stat.count}
                      </span>
                      <span className="text-xs text-muted-foreground">{stat.unit}</span>
                    </div>
                    {stat.detail && (
                      <span title={stat.detail} className="truncate text-xs text-muted-foreground">
                        {stat.detail}
                      </span>
                    )}
                  </div>
                );
              })}
            </div>

            <div className="flex flex-col gap-3">
              <Label>迁移策略</Label>
              <RadioGroup
                value={mode}
                onValueChange={(v) => setMode(v as 'replace' | 'follow_conversation')}
                className="flex flex-col gap-2.5"
              >
                <Label
                  htmlFor="mig-mode-replace"
                  className={cn(
                    'flex cursor-pointer items-start gap-2.5 rounded-lg border p-3.5 font-normal transition-colors',
                    mode === 'replace'
                      ? 'border-primary bg-[var(--nw-primary-subtle)]'
                      : 'border-border bg-card hover:bg-accent/40',
                  )}
                >
                  <RadioGroupItem
                    id="mig-mode-replace"
                    value="replace"
                    disabled={candidates.length === 0}
                    className="mt-0.5"
                  />
                  <div className="flex flex-col gap-0.5">
                    <span className="font-medium text-foreground">切换至其他模型</span>
                    <span className="text-xs text-muted-foreground">
                      将受影响的 AI员工与默认模型配置统一切换至同类型的可用模型。
                    </span>
                  </div>
                </Label>

                <Label
                  htmlFor="mig-mode-follow"
                  className={cn(
                    'flex cursor-pointer items-start gap-2.5 rounded-lg border p-3.5 font-normal transition-colors',
                    mode === 'follow_conversation'
                      ? 'border-primary bg-[var(--nw-primary-subtle)]'
                      : 'border-border bg-card hover:bg-accent/40',
                  )}
                >
                  <RadioGroupItem
                    id="mig-mode-follow"
                    value="follow_conversation"
                    className="mt-0.5"
                  />
                  <div className="flex flex-col gap-0.5">
                    <span className="font-medium text-foreground">转为跟随对话模型</span>
                    <span className="text-xs text-muted-foreground">
                      清除受影响 AI员工的固定模型配置，运行时自动跟随当前对话所选模型。
                    </span>
                  </div>
                </Label>
              </RadioGroup>
            </div>

            {mode === 'replace' && (
              <div className="flex flex-col gap-3 rounded-lg border border-border bg-[var(--nw-surface-muted)] p-4">
                <div className="flex flex-col gap-1.5">
                  <Label htmlFor="mig-target-model">目标模型</Label>
                  <Select
                    value={targetModelId || null}
                    items={candidates.map((m) => ({
                      value: String(m.id),
                      label: `${m.display_name}（${m.external_id}）`,
                    }))}
                    onValueChange={(v) => v && setTargetModelId(v)}
                  >
                    <SelectTrigger id="mig-target-model" className="w-full bg-background">
                      <SelectValue placeholder="请选择目标模型" />
                    </SelectTrigger>
                    <SelectContent>
                      {candidates.map((m) => (
                        <SelectItem key={m.id} value={String(m.id)}>
                          {m.display_name}（{m.external_id}）
                        </SelectItem>
                      ))}
                    </SelectContent>
                  </Select>
                </div>

                {missingCapabilities.length > 0 && (
                  <Alert className="border-[var(--nw-warning-border)] bg-[var(--nw-warning-bg)] text-foreground">
                    <AlertTriangle className="text-[var(--nw-warning)]" />
                    <AlertTitle className="line-clamp-none">目标模型缺少部分能力</AlertTitle>
                    <AlertDescription className="text-foreground">
                      <div className="mt-1 flex flex-wrap items-center gap-1.5">
                        {missingCapabilities.map((cap) => (
                          <Badge
                            key={cap}
                            variant="outline"
                            className="rounded-full border-[var(--nw-warning-border)] bg-card font-normal text-foreground"
                          >
                            {capabilityLabels[cap]}
                          </Badge>
                        ))}
                      </div>
                    </AlertDescription>
                  </Alert>
                )}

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

            {mode === 'replace' && agents.length > 0 && (
              <div className="flex flex-col gap-2.5">
                <div className="flex items-center justify-between gap-2">
                  <span className="text-xs font-medium text-foreground">
                    按 AI员工单独指定（{agents.length} 项）
                  </span>
                  <span
                    className={cn(
                      'text-xs',
                      overriddenAgentCount > 0 ? 'text-primary' : 'text-muted-foreground',
                    )}
                  >
                    {overriddenAgentCount} 项已单独指定
                  </span>
                </div>
                <ul className="flex flex-col gap-2 rounded-lg border border-border bg-[var(--nw-surface-muted)] p-2.5">
                  {visibleAgents.map((agent) => {
                    const overrideVal = agentOverrides[agent.agent_id] ?? DEFAULT_STRATEGY;
                    return (
                      <li
                        key={agent.agent_id}
                        className="flex flex-wrap items-center justify-between gap-2 rounded-md border border-border bg-card px-3 py-2"
                      >
                        <div className="min-w-0 flex-1">
                          <div className="flex flex-wrap items-center gap-1.5 text-xs font-medium text-foreground">
                            <span className="truncate">{agent.name}</span>
                            {agent.tenant_name && (
                              <span className="text-muted-foreground">（{agent.tenant_name}）</span>
                            )}
                          </div>
                          <div className="mt-1 flex flex-wrap gap-1">
                            {agent.usage_fields.map((field) => (
                              <Badge
                                key={field}
                                variant="outline"
                                className="rounded-full border-border bg-secondary px-1.5 py-0 text-xs font-normal text-muted-foreground"
                              >
                                {usageFieldLabels[field]}
                              </Badge>
                            ))}
                          </div>
                        </div>
                        <Select
                          value={overrideVal}
                          items={[
                            { value: DEFAULT_STRATEGY, label: followGlobalLabel },
                            { value: FOLLOW_CONVERSATION, label: '转为跟随对话模型' },
                            ...candidates.map((m) => ({
                              value: String(m.id),
                              label: m.display_name,
                            })),
                          ]}
                          onValueChange={(v) =>
                            v &&
                            setAgentOverrides((prev) => ({
                              ...prev,
                              [agent.agent_id]: v,
                            }))
                          }
                        >
                          <SelectTrigger size="sm" className="h-8 w-48 bg-background text-xs">
                            <SelectValue />
                          </SelectTrigger>
                          <SelectContent align="end">
                            <SelectItem value={DEFAULT_STRATEGY}>{followGlobalLabel}</SelectItem>
                            <SelectItem value={FOLLOW_CONVERSATION}>转为跟随对话模型</SelectItem>
                            {candidates.map((m) => (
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
                {agents.length > 3 && (
                  <Button
                    type="button"
                    variant="ghost"
                    size="sm"
                    onClick={() => setShowAllAgents((prev) => !prev)}
                    className="w-full text-xs text-muted-foreground hover:text-foreground"
                  >
                    {showAllAgents ? (
                      <>
                        收起部分 AI员工
                        <ChevronUp className="size-3.5" />
                      </>
                    ) : (
                      <>
                        展开剩余 {remainingAgentCount} 个 AI员工
                        <ChevronDown className="size-3.5" />
                      </>
                    )}
                  </Button>
                )}
              </div>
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
          {hasRefs
            ? isDelete
              ? '确认迁移并删除'
              : '确认迁移并停用'
            : isDelete
              ? '确认删除'
              : '确认停用'}
        </Button>
      </DialogFooter>
    </>
  );
}
