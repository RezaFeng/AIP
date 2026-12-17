import { useMutation, useQuery } from '@tanstack/react-query';
import { AlertTriangle, Clock3, ShieldCheck } from 'lucide-react';
import { useMemo, useState } from 'react';
import { toast } from 'sonner';
import {
  governanceApi,
  type PublicationGrantItemInput,
  type ResourceGrant,
} from '@/api/governance';
import type { Model } from '@/api/models';
import { tenantApi, type OrgUnit } from '@/api/tenants';
import { confirmDialog } from '@/components/ConfirmDialog';
import { EmptyState } from '@/components/EmptyState';
import { SearchInput } from '@/components/SearchInput';
import { SegmentedControl } from '@/components/SegmentedControl';
import { Alert, AlertTitle } from '@/components/ui/alert';
import { Badge } from '@/components/ui/badge';
import { Button } from '@/components/ui/button';
import { Checkbox } from '@/components/ui/checkbox';
import { Label } from '@/components/ui/label';
import { RadioGroup, RadioGroupItem } from '@/components/ui/radio-group';
import {
  Sheet,
  SheetContent,
  SheetDescription,
  SheetFooter,
  SheetHeader,
  SheetTitle,
} from '@/components/ui/sheet';
import { Skeleton } from '@/components/ui/skeleton';
import { usePermissions } from '@/features/auth/permissions';
import { useMessageCenterStore } from '@/features/governance/messageCenterStore';
import { useRefreshGovernance, useResourceGrants } from '@/features/governance/queries';
import { cn } from '@/lib/utils';
import { formatTime } from '@/utils/format';
import { matchesKeyword } from '@/utils/search';
import { ModelOwnerScopeBadge } from './ModelBadges';
import { modelShareScopeLabel } from './labels';
import { useModelAdminCache } from './queries';

interface Props {
  open: boolean;
  model?: Model;
  sessionKey: number;
  onOpenChange: (open: boolean) => void;
}

type GrantMode = 'all' | 'selected';
type GrantFilter = 'all' | 'granted' | 'ungranted';

interface TargetRow {
  id: string;
  name: string;
  code: string;
  indent?: number;
}

export function ModelGrantDrawer({ open, model, sessionKey, onOpenChange }: Props) {
  return (
    <Sheet open={open} onOpenChange={onOpenChange}>
      <SheetContent side="right" className="w-full gap-0 p-0 sm:max-w-[600px]">
        {model && (
          <ModelGrantLoader
            key={`${sessionKey}-${model.id}`}
            model={model}
            onClose={() => onOpenChange(false)}
          />
        )}
      </SheetContent>
    </Sheet>
  );
}

function ModelGrantLoader({ model, onClose }: { model: Model; onClose: () => void }) {
  const { isPlatformAdmin } = usePermissions();
  const isPlatformLayer = model.owner_scope === 'platform' && isPlatformAdmin;
  const publishLayer: 'platform' | 'tenant' = isPlatformLayer ? 'platform' : 'tenant';

  const grantsQuery = useResourceGrants('model', model.id, true);

  const tenantsQuery = useQuery({
    queryKey: ['model-grant-tenants'],
    queryFn: () => tenantApi.listTenants({ status: 1, page_size: 100 }).then((p) => p.items),
    enabled: isPlatformLayer,
    retry: false,
  });

  const orgsQuery = useQuery({
    queryKey: ['model-grant-orgs'],
    queryFn: () => tenantApi.listOrgs(),
    enabled: !isPlatformLayer,
    retry: false,
  });

  const layerGrants = useMemo(
    () =>
      (grantsQuery.data ?? []).filter((g) =>
        isPlatformLayer ? g.tenant_id === null : g.tenant_id !== null,
      ),
    [grantsQuery.data, isPlatformLayer],
  );

  const targets: TargetRow[] = useMemo(() => {
    if (isPlatformLayer) {
      return (tenantsQuery.data ?? []).map((t) => ({
        id: String(t.id),
        name: t.name,
        code: t.slug,
      }));
    }
    return flattenOrgTree(orgsQuery.data ?? []).map(({ org, depth }) => ({
      id: String(org.id),
      name: org.name,
      code: org.code,
      indent: depth,
    }));
  }, [isPlatformLayer, tenantsQuery.data, orgsQuery.data]);

  const loading =
    grantsQuery.isPending || (isPlatformLayer ? tenantsQuery.isPending : orgsQuery.isPending);

  return (
    <>
      <SheetHeader className="shrink-0 border-b border-border px-6 py-4 pr-12">
        <div className="flex flex-wrap items-center gap-2">
          <SheetTitle className="truncate">模型授权</SheetTitle>
          <ModelOwnerScopeBadge scope={model.owner_scope} />
          <Badge
            variant="outline"
            className="border-border bg-secondary font-normal text-muted-foreground"
          >
            {modelShareScopeLabel(model.share_scope, model.owner_scope)}
          </Badge>
        </div>
        <div className="mt-1 flex flex-wrap items-center gap-2 text-xs text-muted-foreground">
          <span className="font-medium text-foreground">{model.display_name}</span>
          <span className="font-mono">{model.external_id}</span>
        </div>
        <SheetDescription className="sr-only">
          配置模型的可用范围，支持全部单位可用或指定单位授权与撤销
        </SheetDescription>
      </SheetHeader>

      {loading ? (
        <div className="flex min-h-0 flex-1 flex-col gap-4 overflow-y-auto px-6 py-6">
          <Skeleton className="h-20 w-full" />
          <Skeleton className="h-10 w-full" />
          <Skeleton className="h-48 w-full" />
        </div>
      ) : (
        <ModelGrantBody
          model={model}
          publishLayer={publishLayer}
          layerGrants={layerGrants}
          targets={targets}
          targetLoadError={isPlatformLayer ? tenantsQuery.isError : orgsQuery.isError}
          onClose={onClose}
        />
      )}
    </>
  );
}

function ModelGrantBody({
  model,
  publishLayer,
  layerGrants,
  targets,
  targetLoadError,
  onClose,
}: {
  model: Model;
  publishLayer: 'platform' | 'tenant';
  layerGrants: ResourceGrant[];
  targets: TargetRow[];
  targetLoadError: boolean;
  onClose: () => void;
}) {
  const { user, isPlatformAdmin } = usePermissions();
  const openMessageCenter = useMessageCenterStore((s) => s.openCenter);
  const refreshGovernance = useRefreshGovernance();
  const cache = useModelAdminCache();

  const isPlatformLayer = publishLayer === 'platform';
  const canOperate = model.can_publish || model.can_grant;

  const activeAllGrant = useMemo(
    () =>
      layerGrants.find((g) =>
        isPlatformLayer ? g.grantee_type === 'platform_all' : g.grantee_type === 'tenant',
      ),
    [layerGrants, isPlatformLayer],
  );

  const activeScopedGrants = useMemo(() => {
    const map = new Map<string, ResourceGrant>();
    for (const grant of layerGrants) {
      if (isPlatformLayer && grant.grantee_type === 'tenant') {
        map.set(grant.grantee_id, grant);
      } else if (
        !isPlatformLayer &&
        (grant.grantee_type === 'org_subtree' || grant.grantee_type === 'org_unit')
      ) {
        map.set(grant.grantee_id, grant);
      }
    }
    return map;
  }, [layerGrants, isPlatformLayer]);

  const [mode, setMode] = useState<GrantMode>(() => (activeAllGrant ? 'all' : 'selected'));
  const [selectedIds, setSelectedIds] = useState<Set<string>>(
    () => new Set(activeScopedGrants.keys()),
  );
  const [keyword, setKeyword] = useState('');
  const [statusFilter, setStatusFilter] = useState<GrantFilter>('all');

  const refreshAll = async () => {
    await Promise.all([refreshGovernance(), cache.refreshModels()]);
  };

  const toggleTarget = (id: string, checked: boolean) => {
    setSelectedIds((prev) => {
      const next = new Set(prev);
      if (checked) {
        next.add(id);
      } else {
        next.delete(id);
      }
      return next;
    });
  };

  const saveMutation = useMutation({
    mutationFn: async () => {
      if (mode === 'all') {
        const grants: PublicationGrantItemInput[] = isPlatformLayer
          ? [
              {
                grantee_type: 'platform_all',
                grantee_id: '*',
                access_level: 'use',
                policy_payload: {},
              },
            ]
          : [
              {
                grantee_type: 'tenant',
                grantee_id: String(user?.tenant_id ?? ''),
                access_level: 'use',
                policy_payload: {},
              },
            ];
        return governanceApi.submitPublication({
          resource_type: 'model',
          resource_id: model.id,
          publish_layer: publishLayer,
          grants,
          keep_existing_grants: false,
          expected_version: model.version,
          reason: '',
        });
      }

      if (selectedIds.size === 0) {
        if (layerGrants.length > 0 || model.publish_status !== 'draft') {
          await governanceApi.unpublish({
            resource_type: 'model',
            resource_id: model.id,
            publish_layer: publishLayer,
          });
          return null;
        }
        throw new Error(isPlatformLayer ? '请至少选择一个单位' : '请至少选择一个组织');
      }

      const grants: PublicationGrantItemInput[] = Array.from(selectedIds).map((id) => ({
        grantee_type: isPlatformLayer ? 'tenant' : 'org_subtree',
        grantee_id: id,
        access_level: 'use',
        policy_payload: {},
      }));

      return governanceApi.submitPublication({
        resource_type: 'model',
        resource_id: model.id,
        publish_layer: publishLayer,
        grants,
        keep_existing_grants: false,
        expected_version: model.version,
        reason: '',
      });
    },
    onSuccess: async (result) => {
      await refreshAll();
      if (result === null) {
        toast.success('已取消全部授权');
      } else if (result.status === 'pending_approval') {
        toast.success('已提交授权审批，可在消息中心查看进度');
      } else {
        toast.success('模型授权已保存');
      }
      onClose();
    },
    onError: (error) => {
      toast.error(error.message);
    },
  });

  const revokeMutation = useMutation({
    mutationFn: (grant: ResourceGrant) => governanceApi.revokeGrant(grant),
    onSuccess: async (_, grant) => {
      setSelectedIds((prev) => {
        const next = new Set(prev);
        next.delete(grant.grantee_id);
        return next;
      });
      await refreshAll();
      toast.success('授权已撤销');
    },
    onError: (error) => {
      toast.error(error.message);
    },
  });

  const unpublishMutation = useMutation({
    mutationFn: () =>
      governanceApi.unpublish({
        resource_type: 'model',
        resource_id: model.id,
        publish_layer: publishLayer,
      }),
    onSuccess: async (result) => {
      await refreshAll();
      toast.success(
        result.revoked_grants > 0
          ? `已取消全部授权（共撤销 ${result.revoked_grants} 条）`
          : '已取消全部授权',
      );
      onClose();
    },
    onError: (error) => {
      toast.error(error.message);
    },
  });

  const handleRevoke = (grant: ResourceGrant, label: string) => {
    void confirmDialog({
      title: `撤销对「${label}」的授权？`,
      description: '撤销后该对象将立即失去对此模型的使用权限。',
      confirmText: '撤销',
      destructive: true,
      onConfirm: async () => {
        await revokeMutation.mutateAsync(grant);
      },
    });
  };

  const handleUnpublish = () => {
    void confirmDialog({
      title: `取消「${model.display_name}」的全部授权？`,
      description: '取消后将撤销当前层级的全部可用授权，并撤回关联的待审工单。',
      confirmText: '取消全部授权',
      destructive: true,
      onConfirm: async () => {
        await unpublishMutation.mutateAsync();
      },
    });
  };

  const grantedCount = useMemo(
    () => targets.filter((t) => activeScopedGrants.has(t.id)).length,
    [targets, activeScopedGrants],
  );
  const ungrantedCount = targets.length - grantedCount;

  const pendingRevokeCount = useMemo(() => {
    if (mode !== 'selected') return 0;
    let count = 0;
    for (const id of activeScopedGrants.keys()) {
      if (!selectedIds.has(id)) count += 1;
    }
    return count;
  }, [mode, activeScopedGrants, selectedIds]);

  const allSelected = targets.length > 0 && targets.every((t) => selectedIds.has(t.id));

  const filteredTargets = useMemo(() => {
    return targets.filter((item) => {
      if (!matchesKeyword(keyword, item.name, item.code)) return false;
      const isActiveGranted = activeScopedGrants.has(item.id);
      if (statusFilter === 'granted') return isActiveGranted;
      if (statusFilter === 'ungranted') return !isActiveGranted;
      return true;
    });
  }, [targets, keyword, statusFilter, activeScopedGrants]);

  const busy = saveMutation.isPending || revokeMutation.isPending || unpublishMutation.isPending;
  const hasAnyActiveGrant = layerGrants.length > 0 || model.publish_status !== 'draft';
  const entityLabel = isPlatformLayer ? '单位' : '组织';

  return (
    <>
      <div className="flex min-h-0 flex-1 flex-col gap-5 overflow-y-auto px-6 py-6">
        {model.pending_ticket_id && (
          <Alert className="border-[var(--nw-primary-border)] bg-[var(--nw-primary-subtle)] text-foreground">
            <Clock3 className="text-primary" />
            <div className="col-start-2 flex flex-wrap items-center justify-between gap-2">
              <AlertTitle className="col-start-auto">存在审批中的授权申请</AlertTitle>
              <Button
                type="button"
                variant="outline"
                size="xs"
                onClick={() => {
                  onClose();
                  openMessageCenter({
                    tab: 'approvals',
                    ticketId: model.pending_ticket_id ?? null,
                  });
                }}
              >
                查看审批单
              </Button>
            </div>
          </Alert>
        )}

        {model.owner_scope === 'platform' && !isPlatformAdmin && (
          <Alert className="border-border bg-muted text-foreground">
            <ShieldCheck className="text-primary" />
            <AlertTitle className="line-clamp-none">
              该模型归属平台，当前可在本单位内配置可用范围
            </AlertTitle>
          </Alert>
        )}

        <div className="flex flex-col gap-3">
          <Label>可用范围</Label>
          <RadioGroup
            value={mode}
            onValueChange={(v) => setMode(v as GrantMode)}
            className="grid grid-cols-1 gap-3 sm:grid-cols-2"
          >
            <Label
              htmlFor="grant-mode-all"
              className={cn(
                'flex cursor-pointer items-start gap-2.5 rounded-lg border p-3.5 font-normal transition-colors',
                mode === 'all'
                  ? 'border-primary bg-[var(--nw-primary-subtle)]'
                  : 'border-border bg-card hover:bg-accent/40',
              )}
            >
              <RadioGroupItem
                id="grant-mode-all"
                value="all"
                disabled={!canOperate}
                className="mt-0.5"
              />
              <div className="flex flex-col gap-0.5">
                <span className="font-medium text-foreground">
                  {isPlatformLayer ? '全部单位可用' : '本单位全员可用'}
                </span>
                <span className="text-xs text-muted-foreground">
                  {isPlatformLayer
                    ? '所有已启用单位均可调用该模型'
                    : '本单位内全部成员均可调用该模型'}
                </span>
              </div>
            </Label>

            <Label
              htmlFor="grant-mode-selected"
              className={cn(
                'flex cursor-pointer items-start gap-2.5 rounded-lg border p-3.5 font-normal transition-colors',
                mode === 'selected'
                  ? 'border-primary bg-[var(--nw-primary-subtle)]'
                  : 'border-border bg-card hover:bg-accent/40',
              )}
            >
              <RadioGroupItem
                id="grant-mode-selected"
                value="selected"
                disabled={!canOperate}
                className="mt-0.5"
              />
              <div className="flex flex-col gap-0.5">
                <span className="font-medium text-foreground">
                  {isPlatformLayer ? '指定单位可用' : '指定组织可用'}
                </span>
                <span className="text-xs text-muted-foreground">
                  {isPlatformLayer ? '仅勾选的单位可使用该模型' : '仅勾选的组织及下级部门可使用'}
                </span>
              </div>
            </Label>
          </RadioGroup>
        </div>

        {mode === 'all' ? (
          <div className="flex flex-col gap-2 rounded-lg border border-border bg-[var(--nw-surface-muted)] p-4">
            <div className="flex items-center justify-between gap-2">
              <span className="text-sm font-medium text-foreground">
                {isPlatformLayer ? '已面向全部单位开放' : '已面向本单位全员开放'}
              </span>
              {activeAllGrant ? (
                <Badge
                  variant="outline"
                  className="border-[var(--nw-success-border)] bg-[var(--nw-success-bg)] font-normal text-[var(--nw-success)]"
                >
                  已生效
                </Badge>
              ) : (
                <Badge
                  variant="outline"
                  className="border-[var(--nw-primary-border)] bg-[var(--nw-primary-subtle)] font-normal text-[var(--nw-type-accent)]"
                >
                  待保存
                </Badge>
              )}
            </div>
            {activeAllGrant && (
              <div className="flex items-center justify-between gap-2 text-xs text-muted-foreground">
                <span>授权时间：{formatTime(activeAllGrant.created_at)}</span>
                {canOperate && (
                  <Button
                    type="button"
                    variant="link"
                    size="sm"
                    disabled={busy}
                    className="h-auto px-0 py-0 text-xs font-normal text-destructive"
                    onClick={() =>
                      handleRevoke(activeAllGrant, isPlatformLayer ? '全部单位' : '本单位全员')
                    }
                  >
                    撤销授权
                  </Button>
                )}
              </div>
            )}
          </div>
        ) : (
          <div className="flex flex-col gap-3">
            <div className="flex flex-wrap items-center justify-between gap-2">
              <span className="text-sm font-medium text-foreground">
                授权{entityLabel}（已选 {selectedIds.size} / {targets.length}）
              </span>
              {canOperate && targets.length > 0 && (
                <Button
                  type="button"
                  variant="link"
                  size="sm"
                  disabled={busy}
                  className="h-auto px-0 py-0 text-xs font-normal"
                  onClick={() =>
                    setSelectedIds(allSelected ? new Set() : new Set(targets.map((t) => t.id)))
                  }
                >
                  {allSelected ? '取消全选' : '全选'}
                </Button>
              )}
            </div>

            <div className="flex flex-wrap items-center gap-2">
              <SearchInput
                value={keyword}
                onChange={setKeyword}
                placeholder={isPlatformLayer ? '搜索单位名称或标识' : '搜索组织名称或编码'}
                className="min-w-[180px] flex-1"
              />
              <SegmentedControl<GrantFilter>
                size="sm"
                value={statusFilter}
                onChange={setStatusFilter}
                aria-label="按授权状态筛选"
                options={[
                  { value: 'all', label: `全部 ${targets.length}` },
                  { value: 'granted', label: `已授权 ${grantedCount}` },
                  { value: 'ungranted', label: `未授权 ${ungrantedCount}` },
                ]}
              />
            </div>

            {targetLoadError ? (
              <EmptyState compact description={`暂无权限读取${entityLabel}列表`} />
            ) : filteredTargets.length === 0 ? (
              <EmptyState compact description={`没有符合条件的${entityLabel}`} />
            ) : (
              <ul className="divide-y divide-border overflow-hidden rounded-lg border border-border bg-card">
                {filteredTargets.map((target) => {
                  const checked = selectedIds.has(target.id);
                  const activeGrant = activeScopedGrants.get(target.id);
                  const isPendingRevoke = Boolean(activeGrant && !checked);
                  const isPendingAdd = Boolean(!activeGrant && checked);
                  return (
                    <li
                      key={target.id}
                      className={cn(
                        'flex items-center justify-between gap-3 px-4 py-3 transition-colors',
                        isPendingRevoke
                          ? 'bg-[var(--nw-warning-bg)]'
                          : isPendingAdd
                            ? 'bg-[var(--nw-primary-subtle)]'
                            : 'bg-card',
                      )}
                    >
                      <Label
                        htmlFor={`grant-target-${target.id}`}
                        className="flex min-w-0 flex-1 cursor-pointer items-center gap-3 font-normal"
                      >
                        <Checkbox
                          id={`grant-target-${target.id}`}
                          checked={checked}
                          disabled={!canOperate || busy}
                          onCheckedChange={(v) => toggleTarget(target.id, v === true)}
                        />
                        <div className="min-w-0 flex-1">
                          <div className="flex flex-wrap items-center gap-2">
                            <span className="truncate text-sm font-medium text-foreground">
                              {target.indent ? '　'.repeat(target.indent) : ''}
                              {target.name}
                            </span>
                            {target.code && (
                              <span className="font-mono text-xs text-muted-foreground">
                                {target.code}
                              </span>
                            )}
                          </div>
                          {activeGrant && (
                            <div className="mt-0.5 text-xs text-muted-foreground">
                              授权于 {formatTime(activeGrant.created_at)}
                            </div>
                          )}
                        </div>
                      </Label>

                      <div className="flex shrink-0 items-center gap-2">
                        {isPendingRevoke ? (
                          <Badge
                            variant="outline"
                            className="border-[var(--nw-warning-border)] bg-background font-normal text-[var(--nw-warning-strong)]"
                          >
                            拟取消授权
                          </Badge>
                        ) : activeGrant ? (
                          <Badge
                            variant="outline"
                            className="border-[var(--nw-success-border)] bg-[var(--nw-success-bg)] font-normal text-[var(--nw-success)]"
                          >
                            已生效
                          </Badge>
                        ) : isPendingAdd ? (
                          <Badge
                            variant="outline"
                            className="border-[var(--nw-primary-border)] bg-background font-normal text-[var(--nw-type-accent)]"
                          >
                            本次新增
                          </Badge>
                        ) : (
                          <Badge
                            variant="outline"
                            className="border-border bg-muted font-normal text-muted-foreground"
                          >
                            未授权
                          </Badge>
                        )}
                      </div>
                    </li>
                  );
                })}
              </ul>
            )}
          </div>
        )}
      </div>

      {pendingRevokeCount > 0 && (
        <div className="shrink-0 border-t border-[var(--nw-warning-border)] bg-[var(--nw-warning-bg)] px-6 py-2.5 text-xs text-[var(--nw-warning-strong)]">
          <div className="flex items-center gap-2">
            <AlertTriangle className="size-3.5 shrink-0 text-[var(--nw-warning)]" />
            <span>
              拟取消 {pendingRevokeCount} {isPlatformLayer ? '家单位' : '个组织'}
              的授权，保存后将立即生效
            </span>
          </div>
        </div>
      )}

      <SheetFooter className="shrink-0 flex-row items-center justify-between gap-3 border-t border-border px-6 py-4">
        <div>
          {canOperate && hasAnyActiveGrant && (
            <Button
              type="button"
              variant="outline"
              disabled={busy}
              loading={unpublishMutation.isPending}
              className="text-destructive hover:text-destructive"
              onClick={handleUnpublish}
            >
              取消全部授权
            </Button>
          )}
        </div>
        <div className="flex items-center gap-3">
          <Button type="button" variant="outline" disabled={busy} onClick={onClose}>
            {canOperate ? '取消' : '关闭'}
          </Button>
          {canOperate && (
            <Button
              type="button"
              disabled={busy}
              loading={saveMutation.isPending}
              onClick={() => saveMutation.mutate()}
            >
              保存
            </Button>
          )}
        </div>
      </SheetFooter>
    </>
  );
}

function flattenOrgTree(orgs: OrgUnit[]): Array<{ org: OrgUnit; depth: number }> {
  const byParent = new Map<number | null, OrgUnit[]>();
  for (const org of orgs) {
    const key = org.parent_id ?? null;
    const list = byParent.get(key) ?? [];
    list.push(org);
    byParent.set(key, list);
  }
  for (const list of byParent.values()) {
    list.sort((a, b) => a.sort_order - b.sort_order || a.id - b.id);
  }
  const result: Array<{ org: OrgUnit; depth: number }> = [];
  const walk = (parentId: number | null, depth: number) => {
    for (const org of byParent.get(parentId) ?? []) {
      result.push({ org, depth });
      walk(org.id, depth + 1);
    }
  };
  walk(null, 0);
  return result;
}
