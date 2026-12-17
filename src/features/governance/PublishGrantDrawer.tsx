import { useMutation, useQuery } from '@tanstack/react-query';
import {
  AlertTriangle,
  ArrowRight,
  CheckCircle2,
  Clock3,
  ExternalLink,
  Plus,
  Send,
  ShieldCheck,
  Trash2,
  X,
} from 'lucide-react';
import { useMemo, useState } from 'react';
import { toast } from 'sonner';
import type { ApprovalMode, McpConnectionTool } from '@/api/extensions';
import {
  governanceApi,
  type AssetOwnerScope,
  type AssetPublishStatus,
  type GrantAccessLevel,
  type GranteeType,
  type PublicationGrantItemInput,
  type PublicationPreviewResult,
  type ResourceGrant,
  type ResourceType,
} from '@/api/governance';
import { spaceApi } from '@/api/spaces';
import { tenantApi, type OrgUnit } from '@/api/tenants';
import { confirmDialog } from '@/components/ConfirmDialog';
import { EmptyState } from '@/components/EmptyState';
import { InfoPanel, type InfoItem } from '@/components/InfoPanel';
import { MultiSelect } from '@/components/MultiSelect';
import { SegmentedControl } from '@/components/SegmentedControl';
import { Alert, AlertDescription, AlertTitle } from '@/components/ui/alert';
import { Badge } from '@/components/ui/badge';
import { Button } from '@/components/ui/button';
import { Checkbox } from '@/components/ui/checkbox';
import { Input } from '@/components/ui/input';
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
import { Skeleton } from '@/components/ui/skeleton';
import { Switch } from '@/components/ui/switch';
import { Textarea } from '@/components/ui/textarea';
import { usePermissions } from '@/features/auth/permissions';
import {
  AGENT_APPROVAL_MODE_LABELS,
  APPROVAL_MODE_LABELS,
} from '@/features/extensions/connectors/connector';
import { formatTime } from '@/utils/format';
import {
  ACCESS_LEVEL_LABELS,
  CHAIN_STEP_STATUS_LABELS,
  GRANTEE_TYPE_LABELS,
  OwnerScopeBadge,
  PublishStatusBadge,
  RESOURCE_TYPE_LABELS,
  shareScopeLabel,
} from './labels';
import { useMessageCenterStore } from './messageCenterStore';
import { useRefreshGovernance, useResourceGrants } from './queries';

export interface PublishableAsset {
  resourceType: ResourceType;
  id: number;
  name: string;
  version: number;
  ownerScope: AssetOwnerScope;
  publishStatus: AssetPublishStatus;
  publishedVersion?: number | null;
  hasUnpublishedChanges: boolean;
  pendingTicketId?: string | null;
  shareScope: string;
  canPublish: boolean;
  canGrant: boolean;
  /** 仅连接器传入，用于工具白名单与凭据借用策略配置。 */
  mcpTools?: McpConnectionTool[];
  mcpHasStaticCredentials?: boolean;
  mcpPerUserMode?: boolean;
}

interface StagedGrant extends PublicationGrantItemInput {
  displayLabel: string;
}

interface Props {
  open: boolean;
  asset?: PublishableAsset;
  sessionKey: number;
  onOpenChange: (open: boolean) => void;
  onChanged?: () => void | Promise<void>;
}

const PLATFORM_GRANTEE_TYPES: readonly GranteeType[] = ['platform_all', 'tenant'];
const TENANT_GRANTEE_TYPES: readonly GranteeType[] = [
  'tenant',
  'org_subtree',
  'org_unit',
  'role',
  'collab_space',
  'user',
];

const MCP_ACCESS_TIERS: readonly ApprovalMode[] = [
  'inherit',
  'read_only',
  'controlled_write',
  'auto_approve',
];

/** 统一「发布 & 共享授权」抽屉（模型 / AI员工 / 技能 / 连接器四处复用）。 */
export function PublishGrantDrawer({ open, asset, sessionKey, onOpenChange, onChanged }: Props) {
  return (
    <Sheet open={open} onOpenChange={onOpenChange}>
      <SheetContent side="right" className="w-full gap-0 p-0 sm:max-w-[680px]">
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
  const { user, isPlatformAdmin } = usePermissions();
  const refreshGovernance = useRefreshGovernance();
  const canOperate = asset.canPublish || asset.canGrant;

  const allowLayerSwitch = asset.ownerScope === 'platform' && isPlatformAdmin;
  const [publishLayer, setPublishLayer] = useState<'platform' | 'tenant'>(() =>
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
  const [preview, setPreview] = useState<PublicationPreviewResult>();

  const availableGranteeTypes =
    publishLayer === 'platform' ? PLATFORM_GRANTEE_TYPES : TENANT_GRANTEE_TYPES;
  const [granteeType, setGranteeType] = useState<GranteeType>(() => availableGranteeTypes[0]);
  const [granteeId, setGranteeId] = useState('');
  const [userSearch, setUserSearch] = useState('');
  const [selectedUserLabel, setSelectedUserLabel] = useState('');
  const [accessLevel, setAccessLevel] = useState<GrantAccessLevel>('use');

  // MCP 细粒度策略
  const [mcpSelectionMode, setMcpSelectionMode] = useState<'all' | 'selected'>('all');
  const [mcpAllowedTools, setMcpAllowedTools] = useState<string[]>([]);
  const [mcpAccessTier, setMcpAccessTier] = useState<ApprovalMode>('inherit');
  const [mcpAllowCredentials, setMcpAllowCredentials] = useState(false);

  const tenantsQuery = useQuery({
    queryKey: ['governance-picker-tenants'],
    queryFn: () => tenantApi.listTenants({ status: 1, page_size: 100 }).then((p) => p.items),
    enabled: publishLayer === 'platform' && isPlatformAdmin,
    retry: false,
  });

  const orgsQuery = useQuery({
    queryKey: ['governance-picker-orgs', user?.tenant_id],
    queryFn: () => tenantApi.listOrgs(),
    enabled:
      publishLayer === 'tenant' && (granteeType === 'org_subtree' || granteeType === 'org_unit'),
    retry: false,
  });

  const rolesQuery = useQuery({
    queryKey: ['governance-picker-roles', user?.tenant_id],
    queryFn: () => tenantApi.listRoles(),
    enabled: publishLayer === 'tenant' && granteeType === 'role',
    retry: false,
  });

  const spacesQuery = useQuery({
    queryKey: ['governance-picker-spaces', user?.tenant_id],
    queryFn: () => spaceApi.list(false),
    enabled: publishLayer === 'tenant' && granteeType === 'collab_space',
    retry: false,
  });

  const usersQuery = useQuery({
    queryKey: ['governance-picker-users', user?.tenant_id, userSearch.trim()],
    queryFn: () => spaceApi.searchUsers(userSearch.trim(), 20),
    enabled: publishLayer === 'tenant' && granteeType === 'user',
    retry: false,
  });

  const sortedOrgs = useMemo(() => flattenOrgTree(orgsQuery.data ?? []), [orgsQuery.data]);

  const handleLayerChange = (next: 'platform' | 'tenant') => {
    setPublishLayer(next);
    setGranteeType(next === 'platform' ? 'platform_all' : 'tenant');
    setGranteeId('');
    setSelectedUserLabel('');
    setStagedGrants([]);
    setPreview(undefined);
  };

  const handleGranteeTypeChange = (next: GranteeType) => {
    setGranteeType(next);
    setGranteeId('');
    setSelectedUserLabel('');
  };

  const buildPolicyPayload = (): Record<string, unknown> => {
    if (asset.resourceType !== 'mcp_connection') return {};
    const payload: Record<string, unknown> = {
      selection_mode: mcpSelectionMode,
      access_tier: mcpAccessTier,
    };
    if (mcpSelectionMode === 'selected') {
      payload.allowed_tool_names = mcpAllowedTools;
    }
    if (asset.mcpHasStaticCredentials && !asset.mcpPerUserMode) {
      payload.allow_credentials = mcpAllowCredentials;
    }
    return payload;
  };

  const handleAddGrant = () => {
    let resolvedId = granteeId.trim();
    let displayLabel = '';

    if (granteeType === 'platform_all') {
      resolvedId = '*';
      displayLabel = '平台全部单位与成员';
    } else if (granteeType === 'tenant') {
      if (publishLayer === 'tenant') {
        if (!user?.tenant_id) {
          toast.error('当前账号未绑定活动单位');
          return;
        }
        resolvedId = String(user.tenant_id);
        displayLabel = '当前单位全员';
      } else {
        const found = (tenantsQuery.data ?? []).find((t) => String(t.id) === resolvedId);
        if (!found) {
          toast.error('请选择目标单位');
          return;
        }
        displayLabel = `${found.name}（${found.slug}）`;
      }
    } else if (granteeType === 'org_subtree' || granteeType === 'org_unit') {
      const found = (orgsQuery.data ?? []).find((o) => String(o.id) === resolvedId);
      if (!found) {
        toast.error('请选择目标组织');
        return;
      }
      displayLabel = `${found.name}（${found.code}）`;
    } else if (granteeType === 'role') {
      const found = (rolesQuery.data ?? []).find((r) => String(r.id) === resolvedId);
      if (!found) {
        toast.error('请选择目标角色');
        return;
      }
      displayLabel = found.name;
    } else if (granteeType === 'collab_space') {
      const found = (spacesQuery.data ?? []).find((s) => s.id === resolvedId);
      if (!found) {
        toast.error('请选择目标协作群');
        return;
      }
      displayLabel = found.title;
    } else if (granteeType === 'user') {
      if (!resolvedId) {
        toast.error('请选择目标成员');
        return;
      }
      displayLabel = selectedUserLabel || `成员 #${resolvedId}`;
    }

    if (
      asset.resourceType === 'mcp_connection' &&
      mcpSelectionMode === 'selected' &&
      mcpAllowedTools.length === 0
    ) {
      toast.error('请至少选择一个白名单工具');
      return;
    }

    const item: StagedGrant = {
      grantee_type: granteeType,
      grantee_id: resolvedId,
      access_level: accessLevel,
      policy_payload: buildPolicyPayload(),
      displayLabel,
    };

    setStagedGrants((prev) => [
      ...prev.filter(
        (g) => !(g.grantee_type === item.grantee_type && g.grantee_id === item.grantee_id),
      ),
      item,
    ]);
    setPreview(undefined);
    if (
      granteeType !== 'platform_all' &&
      !(granteeType === 'tenant' && publishLayer === 'tenant')
    ) {
      setGranteeId('');
      setSelectedUserLabel('');
    }
  };

  const removeStaged = (target: StagedGrant) => {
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
        `已下架发布（撤销 ${result.revoked_grants} 条授权${result.cancelled_tickets > 0 ? `，撤回 ${result.cancelled_tickets} 张审批单` : ''}）`,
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
      title: `下架「${asset.name}」的${publishLayer === 'platform' ? '平台级' : '单位级'}发布？`,
      description: '下架后将撤销当前层的全部共享授权，并撤回关联的待审工单，仅创建者本人可用。',
      confirmText: '确认下架',
      destructive: true,
      onConfirm: async () => {
        await unpublishMutation.mutateAsync();
      },
    });
  };

  const statusItems: InfoItem[] = [
    {
      key: 'type',
      label: '资产类型',
      value: RESOURCE_TYPE_LABELS[asset.resourceType],
    },
    {
      key: 'owner',
      label: '归属层级',
      value: <OwnerScopeBadge scope={asset.ownerScope} />,
    },
    {
      key: 'status',
      label: '发布状态',
      value: <PublishStatusBadge status={asset.publishStatus} version={asset.publishedVersion} />,
    },
    {
      key: 'share',
      label: '共享范围',
      value: shareScopeLabel(asset.shareScope),
    },
  ];

  const enabledMcpTools = (asset.mcpTools ?? []).filter((t) => t.enabled !== false);
  const canUnpublish = canOperate && (asset.publishStatus !== 'draft' || layerGrants.length > 0);
  const busy = submitMutation.isPending || unpublishMutation.isPending || revokeMutation.isPending;

  return (
    <>
      <SheetHeader className="border-b border-border px-6 py-4 pr-12">
        <div className="flex flex-wrap items-center gap-2">
          <SheetTitle className="truncate">发布与共享 · {asset.name}</SheetTitle>
          <OwnerScopeBadge scope={asset.ownerScope} />
          <PublishStatusBadge status={asset.publishStatus} version={asset.publishedVersion} />
        </div>
        <SheetDescription className="sr-only">
          管理资产的发布版本、共享授权范围、审批预检与下架操作
        </SheetDescription>
      </SheetHeader>

      <div className="flex flex-1 flex-col gap-6 overflow-y-auto px-6 py-6">
        <InfoPanel items={statusItems} />

        {asset.hasUnpublishedChanges && (
          <Alert className="border-[var(--nw-warning-border)] bg-[var(--nw-warning-bg)] text-foreground">
            <AlertTriangle className="text-[var(--nw-warning)]" />
            <AlertTitle className="line-clamp-none">当前有未发布的私有修改</AlertTitle>
            <AlertDescription className="text-foreground">
              私有更新仅对您自己即时生效，不影响已获授权的其他成员；勾选「保留现有授权」并点击「发布更新」即可同步新版本内容。
            </AlertDescription>
          </Alert>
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
                <ExternalLink className="size-3" />
              </Button>
            </div>
          </Alert>
        )}

        {allowLayerSwitch && (
          <div className="flex flex-col gap-2">
            <Label>发布层级</Label>
            <SegmentedControl<'platform' | 'tenant'>
              value={publishLayer}
              onChange={handleLayerChange}
              aria-label="发布层级"
              options={[
                { value: 'platform', label: '平台级统发' },
                { value: 'tenant', label: '当前单位二次分发' },
              ]}
            />
          </div>
        )}

        {asset.ownerScope === 'platform' && !isPlatformAdmin && (
          <Alert className="border-border bg-muted/60 text-foreground">
            <ShieldCheck className="text-primary" />
            <AlertTitle className="line-clamp-none">
              该资产归属平台，当前可在本单位内执行二次分发授权
            </AlertTitle>
          </Alert>
        )}

        {/* 当前生效授权列表 */}
        <section className="flex flex-col gap-3">
          <div className="flex items-center justify-between">
            <h3 className="text-sm font-semibold text-foreground">
              当前生效授权（{layerGrants.length}）
            </h3>
          </div>

          {grantsQuery.isPending ? (
            <div className="flex flex-col gap-2">
              <Skeleton className="h-12 w-full" />
              <Skeleton className="h-12 w-full" />
            </div>
          ) : layerGrants.length === 0 ? (
            <EmptyState compact description="当前发布层暂无生效授权" />
          ) : (
            <ul className="divide-y divide-border rounded-lg border border-border bg-card">
              {layerGrants.map((grant) => (
                <li key={grant.id} className="flex items-start justify-between gap-3 px-4 py-3">
                  <div className="min-w-0 flex-1">
                    <div className="flex flex-wrap items-center gap-1.5">
                      <Badge
                        variant="outline"
                        className="border-border bg-secondary font-normal text-muted-foreground"
                      >
                        {GRANTEE_TYPE_LABELS[grant.grantee_type]}
                      </Badge>
                      <span className="truncate text-sm font-medium text-foreground">
                        {grant.grantee_name ||
                          (grant.grantee_type === 'platform_all'
                            ? '平台全部单位与成员'
                            : grant.grantee_id)}
                      </span>
                      {grant.grantee_detail && (
                        <span className="font-mono text-xs text-muted-foreground">
                          {grant.grantee_detail}
                        </span>
                      )}
                      <Badge
                        variant="outline"
                        className="border-[var(--nw-primary-border)] bg-[var(--nw-primary-subtle)] font-normal text-[var(--nw-type-accent)]"
                      >
                        {ACCESS_LEVEL_LABELS[grant.access_level]}
                      </Badge>
                    </div>
                    <div className="mt-1 flex flex-wrap items-center gap-2 text-xs text-muted-foreground">
                      <span>授予于 {formatTime(grant.created_at)}</span>
                      {grant.expires_at && <span>· 有效期至 {formatTime(grant.expires_at)}</span>}
                      {formatPolicySummary(asset.resourceType, grant.policy_payload)}
                    </div>
                  </div>
                  {canOperate && (
                    <Button
                      type="button"
                      variant="ghost"
                      size="xs"
                      disabled={busy}
                      className="shrink-0 text-destructive hover:text-destructive"
                      onClick={() => handleRevoke(grant)}
                    >
                      <Trash2 className="size-3.5" />
                      撤销
                    </Button>
                  )}
                </li>
              ))}
            </ul>
          )}
        </section>

        {/* 配置发布 / 共享授权 */}
        {canOperate && (
          <section className="flex flex-col gap-4 border-t border-border pt-5">
            <div className="flex items-center justify-between gap-2">
              <h3 className="text-sm font-semibold text-foreground">
                {asset.hasUnpublishedChanges ? '发布更新与授权配置' : '配置发布与共享范围'}
              </h3>
            </div>

            <Label className="w-fit cursor-pointer gap-2 font-normal text-foreground">
              <Checkbox
                checked={keepExistingGrants}
                onCheckedChange={(checked) => {
                  setKeepExistingGrants(checked === true);
                  setPreview(undefined);
                }}
              />
              <span>保留当前层已有授权（可仅推送新版本内容，或在存量基础上追加授权）</span>
            </Label>

            {/* 新增授权目标构造器 */}
            <div className="flex flex-col gap-3 rounded-lg border border-border bg-[var(--nw-surface-muted)] p-4">
              <div className="grid grid-cols-1 gap-3 sm:grid-cols-2">
                <div className="flex flex-col gap-1.5">
                  <Label htmlFor="pub-grantee-type">授权对象类型</Label>
                  <Select
                    value={granteeType}
                    items={availableGranteeTypes.map((t) => ({
                      value: t,
                      label:
                        t === 'tenant' && publishLayer === 'tenant'
                          ? '当前单位全员'
                          : GRANTEE_TYPE_LABELS[t],
                    }))}
                    onValueChange={(v) => v && handleGranteeTypeChange(v as GranteeType)}
                  >
                    <SelectTrigger id="pub-grantee-type" className="w-full bg-background">
                      <SelectValue />
                    </SelectTrigger>
                    <SelectContent>
                      {availableGranteeTypes.map((t) => (
                        <SelectItem key={t} value={t}>
                          {t === 'tenant' && publishLayer === 'tenant'
                            ? '当前单位全员'
                            : GRANTEE_TYPE_LABELS[t]}
                        </SelectItem>
                      ))}
                    </SelectContent>
                  </Select>
                </div>

                <div className="flex flex-col gap-1.5">
                  <Label htmlFor="pub-access-level">访问级别</Label>
                  <Select
                    value={accessLevel}
                    items={[
                      { value: 'use', label: '使用（默认）' },
                      { value: 'manage', label: '管理' },
                    ]}
                    onValueChange={(v) => v && setAccessLevel(v as GrantAccessLevel)}
                  >
                    <SelectTrigger id="pub-access-level" className="w-full bg-background">
                      <SelectValue />
                    </SelectTrigger>
                    <SelectContent>
                      <SelectItem value="use">使用（默认）</SelectItem>
                      <SelectItem value="manage">管理</SelectItem>
                    </SelectContent>
                  </Select>
                </div>
              </div>

              {/* 按类型渲染目标选择器 */}
              {granteeType === 'tenant' && publishLayer === 'platform' && (
                <div className="flex flex-col gap-1.5">
                  <Label htmlFor="pub-target-tenant">选择单位</Label>
                  <Select
                    value={granteeId || null}
                    items={(tenantsQuery.data ?? []).map((t) => ({
                      value: String(t.id),
                      label: `${t.name}（${t.slug}）`,
                    }))}
                    onValueChange={(v) => v && setGranteeId(v)}
                  >
                    <SelectTrigger id="pub-target-tenant" className="w-full bg-background">
                      <SelectValue placeholder="请选择目标单位" />
                    </SelectTrigger>
                    <SelectContent>
                      {(tenantsQuery.data ?? []).map((t) => (
                        <SelectItem key={t.id} value={String(t.id)}>
                          {t.name}（{t.slug}）
                        </SelectItem>
                      ))}
                    </SelectContent>
                  </Select>
                </div>
              )}

              {(granteeType === 'org_subtree' || granteeType === 'org_unit') && (
                <div className="flex flex-col gap-1.5">
                  <Label htmlFor="pub-target-org">选择组织</Label>
                  <Select
                    value={granteeId || null}
                    items={sortedOrgs.map(({ org, depth }) => ({
                      value: String(org.id),
                      label: `${'　'.repeat(depth)}${org.name}`,
                    }))}
                    onValueChange={(v) => v && setGranteeId(v)}
                  >
                    <SelectTrigger id="pub-target-org" className="w-full bg-background">
                      <SelectValue
                        placeholder={orgsQuery.isError ? '无权读取组织架构' : '请选择组织'}
                      />
                    </SelectTrigger>
                    <SelectContent>
                      {sortedOrgs.map(({ org, depth }) => (
                        <SelectItem key={org.id} value={String(org.id)}>
                          {'　'.repeat(depth)}
                          {org.name}
                        </SelectItem>
                      ))}
                    </SelectContent>
                  </Select>
                </div>
              )}

              {granteeType === 'role' && (
                <div className="flex flex-col gap-1.5">
                  <Label htmlFor="pub-target-role">选择角色</Label>
                  <Select
                    value={granteeId || null}
                    items={(rolesQuery.data ?? []).map((r) => ({
                      value: String(r.id),
                      label: r.name,
                    }))}
                    onValueChange={(v) => v && setGranteeId(v)}
                  >
                    <SelectTrigger id="pub-target-role" className="w-full bg-background">
                      <SelectValue
                        placeholder={rolesQuery.isError ? '无权读取角色列表' : '请选择角色'}
                      />
                    </SelectTrigger>
                    <SelectContent>
                      {(rolesQuery.data ?? []).map((r) => (
                        <SelectItem key={r.id} value={String(r.id)}>
                          {r.name}
                        </SelectItem>
                      ))}
                    </SelectContent>
                  </Select>
                </div>
              )}

              {granteeType === 'collab_space' && (
                <div className="flex flex-col gap-1.5">
                  <Label htmlFor="pub-target-space">选择协作群</Label>
                  <Select
                    value={granteeId || null}
                    items={(spacesQuery.data ?? []).map((s) => ({
                      value: s.id,
                      label: s.title,
                    }))}
                    onValueChange={(v) => v && setGranteeId(v)}
                  >
                    <SelectTrigger id="pub-target-space" className="w-full bg-background">
                      <SelectValue placeholder="请选择协作群" />
                    </SelectTrigger>
                    <SelectContent>
                      {(spacesQuery.data ?? []).map((s) => (
                        <SelectItem key={s.id} value={s.id}>
                          {s.title}
                        </SelectItem>
                      ))}
                    </SelectContent>
                  </Select>
                </div>
              )}

              {granteeType === 'user' && (
                <div className="flex flex-col gap-2">
                  <Label htmlFor="pub-user-search">搜索成员</Label>
                  <Input
                    id="pub-user-search"
                    value={userSearch}
                    onChange={(e) => setUserSearch(e.target.value)}
                    placeholder="输入姓名、用户名或邮箱检索"
                    className="bg-background"
                  />
                  {(usersQuery.data ?? []).length > 0 && (
                    <ul className="max-h-36 divide-y divide-border overflow-y-auto rounded-md border border-border bg-background">
                      {(usersQuery.data ?? []).map((member) => {
                        const label = member.nickname || member.username || String(member.id);
                        const selected = granteeId === String(member.id);
                        return (
                          <li key={member.id}>
                            <button
                              type="button"
                              onClick={() => {
                                setGranteeId(String(member.id));
                                setSelectedUserLabel(label);
                              }}
                              className={
                                selected
                                  ? 'flex w-full cursor-pointer items-center justify-between bg-[var(--nw-primary-subtle)] px-3 py-1.5 text-left text-xs font-medium text-[var(--nw-type-accent)]'
                                  : 'flex w-full cursor-pointer items-center justify-between px-3 py-1.5 text-left text-xs text-foreground hover:bg-accent'
                              }
                            >
                              <span className="truncate">{label}</span>
                              {member.username && (
                                <span className="font-mono text-muted-foreground">
                                  {member.username}
                                </span>
                              )}
                            </button>
                          </li>
                        );
                      })}
                    </ul>
                  )}
                </div>
              )}

              {/* 连接器细粒度策略 */}
              {asset.resourceType === 'mcp_connection' && (
                <div className="flex flex-col gap-3 border-t border-border pt-3">
                  <div className="grid grid-cols-1 gap-3 sm:grid-cols-2">
                    <div className="flex flex-col gap-1.5">
                      <Label htmlFor="pub-mcp-scope">工具开放范围</Label>
                      <Select
                        value={mcpSelectionMode}
                        items={[
                          { value: 'all', label: '全部已同步工具' },
                          { value: 'selected', label: '仅开放白名单工具' },
                        ]}
                        onValueChange={(v) => v && setMcpSelectionMode(v as 'all' | 'selected')}
                      >
                        <SelectTrigger id="pub-mcp-scope" className="w-full bg-background">
                          <SelectValue />
                        </SelectTrigger>
                        <SelectContent>
                          <SelectItem value="all">全部已同步工具</SelectItem>
                          <SelectItem value="selected">仅开放白名单工具</SelectItem>
                        </SelectContent>
                      </Select>
                    </div>

                    <div className="flex flex-col gap-1.5">
                      <Label htmlFor="pub-mcp-tier">授权权限档位</Label>
                      <Select
                        value={mcpAccessTier}
                        items={MCP_ACCESS_TIERS.map((mode) => ({
                          value: mode,
                          label: AGENT_APPROVAL_MODE_LABELS[mode],
                        }))}
                        onValueChange={(v) => v && setMcpAccessTier(v as ApprovalMode)}
                      >
                        <SelectTrigger id="pub-mcp-tier" className="w-full bg-background">
                          <SelectValue />
                        </SelectTrigger>
                        <SelectContent>
                          {MCP_ACCESS_TIERS.map((mode) => (
                            <SelectItem key={mode} value={mode}>
                              {AGENT_APPROVAL_MODE_LABELS[mode]}
                            </SelectItem>
                          ))}
                        </SelectContent>
                      </Select>
                    </div>
                  </div>

                  {mcpSelectionMode === 'selected' && (
                    <div className="flex flex-col gap-1.5">
                      <Label>工具白名单</Label>
                      <MultiSelect<string>
                        value={mcpAllowedTools}
                        onChange={setMcpAllowedTools}
                        options={enabledMcpTools.map((t) => ({
                          value: t.remote_name,
                          label: t.remote_name,
                          description: t.description ?? undefined,
                        }))}
                        placeholder="选择允许调用的工具"
                        searchPlaceholder="搜索工具名称…"
                        emptyText="没有可选工具"
                      />
                    </div>
                  )}

                  {asset.mcpHasStaticCredentials && !asset.mcpPerUserMode && (
                    <div className="flex items-center justify-between gap-3">
                      <Label htmlFor="pub-mcp-borrow" className="font-normal">
                        允许获授对象借用连接静态凭据
                      </Label>
                      <Switch
                        id="pub-mcp-borrow"
                        checked={mcpAllowCredentials}
                        onCheckedChange={setMcpAllowCredentials}
                      />
                    </div>
                  )}
                </div>
              )}

              <div className="flex justify-end">
                <Button type="button" variant="outline" size="sm" onClick={handleAddGrant}>
                  <Plus className="size-3.5" />
                  添加到本次发布列表
                </Button>
              </div>
            </div>

            {/* 待提交授权列表 */}
            {stagedGrants.length > 0 && (
              <div className="flex flex-col gap-2">
                <Label>本次新增 / 更新的授权对象（{stagedGrants.length}）</Label>
                <ul className="flex flex-col gap-2">
                  {stagedGrants.map((item) => (
                    <li
                      key={`${item.grantee_type}:${item.grantee_id}`}
                      className="flex items-center justify-between gap-2 rounded-md border border-[var(--nw-primary-border)] bg-[var(--nw-primary-subtle)]/50 px-3 py-2 text-xs"
                    >
                      <div className="flex min-w-0 flex-wrap items-center gap-1.5">
                        <Badge
                          variant="outline"
                          className="border-border bg-card font-normal text-muted-foreground"
                        >
                          {GRANTEE_TYPE_LABELS[item.grantee_type]}
                        </Badge>
                        <span className="truncate font-medium text-foreground">
                          {item.displayLabel}
                        </span>
                        <span className="text-muted-foreground">
                          · {ACCESS_LEVEL_LABELS[item.access_level]}
                        </span>
                        {formatPolicySummary(asset.resourceType, item.policy_payload)}
                      </div>
                      <button
                        type="button"
                        aria-label={`移除 ${item.displayLabel}`}
                        onClick={() => removeStaged(item)}
                        className="cursor-pointer rounded p-0.5 text-muted-foreground hover:bg-accent hover:text-foreground"
                      >
                        <X className="size-3.5" />
                      </button>
                    </li>
                  ))}
                </ul>
              </div>
            )}

            <div className="grid grid-cols-1 gap-3 sm:grid-cols-2">
              <div className="flex flex-col gap-1.5 sm:col-span-2">
                <Label htmlFor="pub-reason">发布说明 / 申请理由（可选）</Label>
                <Textarea
                  id="pub-reason"
                  rows={2}
                  maxLength={512}
                  value={reason}
                  onChange={(e) => setReason(e.target.value)}
                  placeholder="简要说明更新内容或适用业务场景"
                />
              </div>
              <div className="flex flex-col gap-1.5 sm:col-span-2">
                <Label htmlFor="pub-oa-ref">外部 OA 审批单号（可选）</Label>
                <Input
                  id="pub-oa-ref"
                  maxLength={128}
                  value={externalOaRef}
                  onChange={(e) => setExternalOaRef(e.target.value)}
                  placeholder="如：OA-2026-0001"
                />
              </div>
            </div>

            {/* 预检结果 */}
            <div className="flex flex-col gap-3">
              <div className="flex items-center justify-between gap-2">
                <span className="text-xs text-muted-foreground">
                  提交前可预检审批链路及私有依赖风险
                </span>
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

              {preview && <PreviewPanel preview={preview} />}
            </div>
          </section>
        )}
      </div>

      <SheetFooter className="flex-row items-center justify-between gap-3 border-t border-border px-6 py-4">
        <div>
          {canUnpublish && (
            <Button
              type="button"
              variant="outline"
              disabled={busy}
              className="border-[var(--nw-error-border)] text-[var(--nw-error)] hover:bg-[var(--nw-error-bg)]"
              onClick={handleUnpublish}
            >
              下架发布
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
              {asset.hasUnpublishedChanges ? '发布更新' : '提交发布'}
            </Button>
          )}
        </div>
      </SheetFooter>
    </>
  );
}

function PreviewPanel({ preview }: { preview: PublicationPreviewResult }) {
  const chain = preview.approval_chain ?? [];
  const warnings = preview.dependency_warnings ?? [];

  return (
    <div className="flex flex-col gap-3 rounded-lg border border-border bg-card p-4">
      <div className="flex flex-wrap items-center gap-2">
        {preview.mode === 'direct' ? (
          <Badge
            variant="outline"
            className="border-[var(--nw-success-border)] bg-[var(--nw-success-bg)] font-normal text-[var(--nw-success)]"
          >
            <CheckCircle2 className="size-3" />
            免审直发
          </Badge>
        ) : (
          <Badge
            variant="outline"
            className="border-[var(--nw-warning-border)] bg-[var(--nw-warning-bg)] font-normal text-[var(--nw-warning-strong)]"
          >
            <Clock3 className="size-3" />
            需走审批流程
          </Badge>
        )}
        <span className="text-xs text-muted-foreground">{preview.reason}</span>
      </div>

      {chain.length > 0 && (
        <div className="flex flex-col gap-1.5">
          <span className="text-xs font-medium text-foreground">组织冒泡审批链</span>
          <div className="flex flex-wrap items-center gap-1.5">
            {chain.map((step, index) => (
              <div key={`${step.org_unit_id}-${index}`} className="flex items-center gap-1.5">
                {index > 0 && <ArrowRight className="size-3 text-muted-foreground" />}
                <Badge
                  variant="outline"
                  className="border-border bg-secondary font-normal text-foreground"
                >
                  {index + 1}. {step.org_name}
                  {step.status && CHAIN_STEP_STATUS_LABELS[step.status]
                    ? `（${CHAIN_STEP_STATUS_LABELS[step.status]}）`
                    : ''}
                </Badge>
              </div>
            ))}
          </div>
        </div>
      )}

      {warnings.length > 0 && (
        <Alert className="border-[var(--nw-warning-border)] bg-[var(--nw-warning-bg)] text-foreground">
          <AlertTriangle className="text-[var(--nw-warning)]" />
          <AlertTitle className="line-clamp-none">
            检测到 {warnings.length} 项私有依赖告警
          </AlertTitle>
          <AlertDescription className="text-foreground">
            <ul className="mt-1 flex flex-col gap-1 text-xs">
              {warnings.map((w) => (
                <li key={`${w.resource_type}-${w.resource_id}-${w.code}`}>
                  <span className="font-medium">{w.name}</span>：{w.message}
                </li>
              ))}
            </ul>
          </AlertDescription>
        </Alert>
      )}
    </div>
  );
}

function formatPolicySummary(
  resourceType: ResourceType,
  payload?: Record<string, unknown>,
): string | null {
  if (resourceType !== 'mcp_connection' || !payload) return null;
  const parts: string[] = [];
  if (payload.selection_mode === 'selected') {
    const names = Array.isArray(payload.allowed_tool_names) ? payload.allowed_tool_names : [];
    parts.push(`白名单 ${names.length} 项`);
  }
  const tier = payload.access_tier;
  if (typeof tier === 'string' && tier in APPROVAL_MODE_LABELS) {
    parts.push(`权限 ${APPROVAL_MODE_LABELS[tier as keyof typeof APPROVAL_MODE_LABELS]}`);
  }
  if (payload.allow_credentials === true) {
    parts.push('允许借用凭据');
  }
  return parts.length > 0 ? `· ${parts.join(' · ')}` : null;
}

function flattenOrgTree(orgs: OrgUnit[]): { org: OrgUnit; depth: number }[] {
  const byParent = new Map<number | null, OrgUnit[]>();
  for (const org of orgs) {
    const key = org.parent_id ?? null;
    const list = byParent.get(key) ?? [];
    list.push(org);
    byParent.set(key, list);
  }
  const result: { org: OrgUnit; depth: number }[] = [];
  const visit = (parentId: number | null, depth: number) => {
    const children = byParent.get(parentId) ?? [];
    for (const child of children) {
      result.push({ org: child, depth });
      visit(child.id, depth + 1);
    }
  };
  visit(null, 0);
  if (result.length < orgs.length) {
    const seen = new Set(result.map((r) => r.org.id));
    for (const org of orgs) {
      if (!seen.has(org.id)) result.push({ org, depth: 0 });
    }
  }
  return result;
}
