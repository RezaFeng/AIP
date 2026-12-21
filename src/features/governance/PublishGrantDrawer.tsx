import { useMutation } from '@tanstack/react-query';
import { ChevronDown, Clock3, Send, ShieldCheck } from 'lucide-react';
import { useMemo, useState } from 'react';
import { toast } from 'sonner';
import {
  governanceApi,
  type PublicationGrantItemInput,
  type PublicationPreviewResult,
  type ResourceGrant,
} from '@/api/governance';
import { confirmDialog } from '@/components/ConfirmDialog';
import { SegmentedControl } from '@/components/SegmentedControl';
import { Alert, AlertTitle } from '@/components/ui/alert';
import { Badge } from '@/components/ui/badge';
import { Button } from '@/components/ui/button';
import { Collapsible, CollapsibleContent, CollapsibleTrigger } from '@/components/ui/collapsible';
import { Input } from '@/components/ui/input';
import { Label } from '@/components/ui/label';
import {
  Sheet,
  SheetContent,
  SheetDescription,
  SheetFooter,
  SheetHeader,
  SheetTitle,
} from '@/components/ui/sheet';
import { Textarea } from '@/components/ui/textarea';
import { usePermissions } from '@/features/auth/permissions';
import { cn } from '@/lib/utils';
import { OwnerScopeBadge, PublishStatusBadge, RESOURCE_TYPE_LABELS } from './labels';
import { useMessageCenterStore } from '@/features/messages/messageCenterStore';
import { PreviewResultPanel } from './publish/PreviewResultPanel';
import { ShareScopeSection } from './publish/ShareScopeSection';
import type { PublishableAsset, PublishLayer, StagedGrant } from './publish/types';
import { useRefreshGovernance, useResourceGrants } from './queries';

export type { PublishableAsset } from './publish/types';

interface Props {
  open: boolean;
  asset?: PublishableAsset;
  sessionKey: number;
  onOpenChange: (open: boolean) => void;
  onChanged?: () => void | Promise<void>;
}

/** 统一「发布与共享」抽屉（600px，覆盖 AI员工 / 技能 / 连接器 / 模型）。 */
export function PublishGrantDrawer({ open, asset, sessionKey, onOpenChange, onChanged }: Props) {
  return (
    <Sheet open={open} onOpenChange={onOpenChange}>
      <SheetContent side="right" className="w-full gap-0 p-0 sm:max-w-[600px]">
        {asset && (
          <PublishGrantBody
            key={`${sessionKey}-${asset.resourceType}-${asset.id}`}
            asset={asset}
            onClose={() => onOpenChange(false)}
            onChanged={onChanged}
          />
        )}
      </SheetContent>
    </Sheet>
  );
}

function PublishGrantBody({
  asset,
  onClose,
  onChanged,
}: {
  asset: PublishableAsset;
  onClose: () => void;
  onChanged?: () => void | Promise<void>;
}) {
  const openMessageCenter = useMessageCenterStore((s) => s.openCenter);
  const { isPlatformAdmin } = usePermissions();
  const refreshGovernance = useRefreshGovernance();
  const canOperate = asset.canPublish || asset.canGrant;

  const allowLayerSwitch = asset.ownerScope === 'platform' && isPlatformAdmin;
  const [publishLayer, setPublishLayer] = useState<PublishLayer>(() =>
    asset.ownerScope === 'platform' && isPlatformAdmin ? 'platform' : 'tenant',
  );

  const grantsQuery = useResourceGrants(asset.resourceType, asset.id, true);
  const allGrants = useMemo(() => grantsQuery.data ?? [], [grantsQuery.data]);
  const layerGrants = useMemo(
    () =>
      allGrants.filter((g) =>
        publishLayer === 'platform' ? g.tenant_id === null : g.tenant_id !== null,
      ),
    [allGrants, publishLayer],
  );

  const [keepExistingGrants, setKeepExistingGrants] = useState(
    () => asset.hasUnpublishedChanges && asset.publishedVersion != null,
  );
  const [stagedGrants, setStagedGrants] = useState<StagedGrant[]>([]);
  const [reason, setReason] = useState('');
  const [externalOaRef, setExternalOaRef] = useState('');
  const [advancedOpen, setAdvancedOpen] = useState(false);
  const [preview, setPreview] = useState<PublicationPreviewResult>();

  const handleLayerChange = (next: PublishLayer) => {
    setPublishLayer(next);
    setStagedGrants([]);
    setPreview(undefined);
  };

  const handleAddGrant = (item: StagedGrant) => {
    setStagedGrants((prev) => [
      ...prev.filter(
        (g) => !(g.grantee_type === item.grantee_type && g.grantee_id === item.grantee_id),
      ),
      item,
    ]);
    setPreview(undefined);
  };

  const handleRemoveGrant = (target: StagedGrant) => {
    setStagedGrants((prev) =>
      prev.filter(
        (g) => !(g.grantee_type === target.grantee_type && g.grantee_id === target.grantee_id),
      ),
    );
    setPreview(undefined);
  };

  const toGrantInputs = (): PublicationGrantItemInput[] =>
    stagedGrants.map((item) => ({
      grantee_type: item.grantee_type,
      grantee_id: item.grantee_id,
      access_level: item.access_level,
      policy_payload: item.policy_payload,
      expires_at: item.expires_at,
    }));

  const canPreviewOrSubmit = keepExistingGrants || stagedGrants.length > 0;

  const previewMutation = useMutation({
    mutationFn: () =>
      governanceApi.previewPublication({
        resource_type: asset.resourceType,
        resource_id: asset.id,
        publish_layer: publishLayer,
        grants: toGrantInputs(),
        keep_existing_grants: keepExistingGrants,
      }),
    onSuccess: (result) => {
      setPreview(result);
    },
    onError: (error) => {
      toast.error(error.message);
    },
  });

  const submitMutation = useMutation({
    mutationFn: () =>
      governanceApi.submitPublication({
        resource_type: asset.resourceType,
        resource_id: asset.id,
        publish_layer: publishLayer,
        grants: toGrantInputs(),
        keep_existing_grants: keepExistingGrants,
        expected_version: asset.version,
        reason: reason.trim(),
        external_oa_ref: externalOaRef.trim() || null,
      }),
    onSuccess: async (result) => {
      await Promise.all([refreshGovernance(), onChanged?.()]);
      if (result.status === 'pending_approval') {
        toast.success('已提交发布审批申请，可在消息中心查看进度');
      } else {
        toast.success(
          result.published_version != null
            ? `已发布生效（v${result.published_version}）`
            : '已发布生效',
        );
      }
      onClose();
    },
    onError: (error) => {
      toast.error(error.message);
    },
  });

  const revokeMutation = useMutation({
    mutationFn: (grant: ResourceGrant) => governanceApi.revokeGrant(grant),
    onSuccess: async () => {
      await Promise.all([refreshGovernance(), onChanged?.()]);
      toast.success('授权已撤销');
    },
    onError: (error) => {
      toast.error(error.message);
    },
  });

  const unpublishMutation = useMutation({
    mutationFn: () =>
      governanceApi.unpublish({
        resource_type: asset.resourceType,
        resource_id: asset.id,
        publish_layer: publishLayer,
      }),
    onSuccess: async (result) => {
      await Promise.all([refreshGovernance(), onChanged?.()]);
      toast.success(
        `已停止公开（撤销 ${result.revoked_grants} 条授权${result.cancelled_tickets > 0 ? `，撤回 ${result.cancelled_tickets} 张审批单` : ''}）`,
      );
      onClose();
    },
    onError: (error) => {
      toast.error(error.message);
    },
  });

  const handleRevoke = (grant: ResourceGrant) => {
    void confirmDialog({
      title: `撤销对「${grant.grantee_name || grant.grantee_id}」的授权？`,
      description: '撤销后该对象将立即失去对此资源的共享使用权限。',
      confirmText: '撤销',
      destructive: true,
      onConfirm: async () => {
        await revokeMutation.mutateAsync(grant);
      },
    });
  };

  const handleUnpublish = () => {
    void confirmDialog({
      title: `停止公开「${asset.name}」的${publishLayer === 'platform' ? '平台共享' : '本单位分发'}？`,
      description: '停止公开后将撤销当前层的全部共享授权，并撤回关联的待审工单，仅创建者本人可用。',
      confirmText: '确认停止公开',
      destructive: true,
      onConfirm: async () => {
        await unpublishMutation.mutateAsync();
      },
    });
  };

  const showVersionBar = asset.publishedVersion != null || asset.hasUnpublishedChanges;
  const canUnpublish = canOperate && (asset.publishStatus !== 'draft' || layerGrants.length > 0);
  const busy = submitMutation.isPending || unpublishMutation.isPending || revokeMutation.isPending;

  const submitLabel =
    preview?.mode === 'approval_required'
      ? '提交审批'
      : asset.hasUnpublishedChanges
        ? '发布更新'
        : '发布生效';

  return (
    <>
      <SheetHeader className="shrink-0 border-b border-border px-6 py-4 pr-12">
        <div className="flex flex-col gap-2">
          <div className="flex flex-wrap items-center gap-2">
            <SheetTitle>发布与共享</SheetTitle>
            <PublishStatusBadge status={asset.publishStatus} version={asset.publishedVersion} />
          </div>
          <div className="flex flex-wrap items-center gap-2">
            <span className="truncate text-sm font-medium text-foreground">{asset.name}</span>
            <Badge
              variant="outline"
              className="border-border bg-secondary font-normal text-muted-foreground"
            >
              {RESOURCE_TYPE_LABELS[asset.resourceType]}
            </Badge>
            <OwnerScopeBadge scope={asset.ownerScope} />
          </div>
        </div>
        <SheetDescription className="sr-only">
          管理资产的发布版本、共享授权范围、审批预检与停止公开操作
        </SheetDescription>
      </SheetHeader>

      <div className="min-h-0 flex-1 overflow-y-auto px-6 py-6">
        <div className="flex flex-col gap-6">
          {showVersionBar && (
            <div
              className={cn(
                'flex flex-col gap-2 rounded-lg border px-4 py-3',
                asset.hasUnpublishedChanges
                  ? 'border-[var(--nw-warning-border)] bg-[var(--nw-warning-bg)]'
                  : 'border-border bg-[var(--nw-surface-muted)]',
              )}
            >
              <div className="flex flex-wrap items-center gap-2">
                {asset.publishedVersion != null && (
                  <Badge
                    variant="outline"
                    className="border-border bg-card font-normal text-foreground"
                  >
                    线上版本 v{asset.publishedVersion}
                  </Badge>
                )}
                {asset.hasUnpublishedChanges && (
                  <Badge
                    variant="outline"
                    className="border-[var(--nw-warning-border)] bg-card font-normal text-[var(--nw-warning-strong)]"
                  >
                    当前草稿
                  </Badge>
                )}
              </div>
              <p className="text-xs text-foreground">
                {asset.hasUnpublishedChanges
                  ? '私有更新不影响他人，点击发布更新同步共享'
                  : '当前内容与线上共享版本一致'}
              </p>
            </div>
          )}

          {asset.pendingTicketId && (
            <Alert className="border-[var(--nw-primary-border)] bg-[var(--nw-primary-subtle)] text-foreground">
              <Clock3 className="text-primary" />
              <div className="col-start-2 flex flex-wrap items-center justify-between gap-2">
                <AlertTitle className="col-start-auto">存在审批中的发布申请</AlertTitle>
                <Button
                  type="button"
                  variant="outline"
                  size="xs"
                  onClick={() => {
                    onClose();
                    openMessageCenter({
                      tab: 'approvals',
                      ticketId: asset.pendingTicketId ?? null,
                    });
                  }}
                >
                  查看审批单
                </Button>
              </div>
            </Alert>
          )}

          {allowLayerSwitch && (
            <div className="flex flex-col gap-2">
              <Label>发布层级</Label>
              <SegmentedControl<PublishLayer>
                value={publishLayer}
                onChange={handleLayerChange}
                aria-label="发布层级"
                options={[
                  { value: 'platform', label: '平台共享' },
                  { value: 'tenant', label: '本单位分发' },
                ]}
              />
            </div>
          )}

          {asset.ownerScope === 'platform' && !isPlatformAdmin && (
            <Alert className="border-border bg-muted/60 text-foreground">
              <ShieldCheck className="text-primary" />
              <AlertTitle className="line-clamp-none">
                该资产归属平台，当前可在本单位内执行本单位分发授权
              </AlertTitle>
            </Alert>
          )}

          <ShareScopeSection
            asset={asset}
            publishLayer={publishLayer}
            activeGrants={layerGrants}
            loading={grantsQuery.isPending}
            canOperate={canOperate}
            busy={busy}
            keepExistingGrants={keepExistingGrants}
            onKeepExistingChange={(checked) => {
              setKeepExistingGrants(checked);
              setPreview(undefined);
            }}
            stagedGrants={stagedGrants}
            onAddGrant={handleAddGrant}
            onRemoveGrant={handleRemoveGrant}
            onRevokeGrant={handleRevoke}
          />

          {canOperate && (
            <>
              <section className="flex flex-col gap-3">
                <div className="flex flex-col gap-2">
                  <Label htmlFor="pub-reason">发布说明</Label>
                  <Textarea
                    id="pub-reason"
                    rows={2}
                    maxLength={512}
                    value={reason}
                    onChange={(e) => setReason(e.target.value)}
                    placeholder="可选，简要说明更新内容或适用业务场景"
                  />
                </div>

                <Collapsible open={advancedOpen} onOpenChange={setAdvancedOpen}>
                  <CollapsibleTrigger className="flex cursor-pointer items-center gap-1.5 text-xs font-medium text-muted-foreground transition-colors hover:text-foreground">
                    <ChevronDown
                      className={cn(
                        'size-3.5 transition-transform duration-150',
                        advancedOpen && 'rotate-180',
                      )}
                    />
                    <span>高级选项（外部 OA 单号）</span>
                    {!advancedOpen && externalOaRef.trim() && (
                      <Badge
                        variant="outline"
                        className="border-border bg-secondary font-mono font-normal text-foreground"
                      >
                        {externalOaRef.trim()}
                      </Badge>
                    )}
                  </CollapsibleTrigger>
                  <CollapsibleContent className="pt-2">
                    <div className="flex flex-col gap-2">
                      <Label htmlFor="pub-oa-ref">外部 OA 审批单号</Label>
                      <Input
                        id="pub-oa-ref"
                        maxLength={128}
                        value={externalOaRef}
                        onChange={(e) => setExternalOaRef(e.target.value)}
                        placeholder="可选，例如 OA-2026-0001"
                      />
                    </div>
                  </CollapsibleContent>
                </Collapsible>
              </section>

              <section className="flex flex-col gap-3">
                <div className="flex items-center justify-between gap-2">
                  <span className="text-sm font-semibold text-foreground">发布预检</span>
                  <Button
                    type="button"
                    variant="outline"
                    size="sm"
                    disabled={!canPreviewOrSubmit}
                    loading={previewMutation.isPending}
                    onClick={() => previewMutation.mutate()}
                  >
                    预检发布影响
                  </Button>
                </div>

                {preview && <PreviewResultPanel preview={preview} />}
              </section>
            </>
          )}
        </div>
      </div>

      <SheetFooter className="shrink-0 flex-row items-center justify-between gap-3 border-t border-border px-6 py-4">
        <div>
          {canUnpublish && (
            <Button
              type="button"
              variant="outline"
              disabled={busy}
              className="border-[var(--nw-error-border)] text-[var(--nw-error)] hover:bg-[var(--nw-error-bg)]"
              onClick={handleUnpublish}
            >
              停止公开
            </Button>
          )}
        </div>
        <div className="flex items-center gap-3">
          <Button type="button" variant="outline" onClick={onClose}>
            {canOperate ? '取消' : '关闭'}
          </Button>
          {canOperate && (
            <Button
              type="button"
              disabled={!canPreviewOrSubmit || busy}
              loading={submitMutation.isPending}
              onClick={() => submitMutation.mutate()}
            >
              <Send className="size-3.5" />
              {submitLabel}
            </Button>
          )}
        </div>
      </SheetFooter>
    </>
  );
}
