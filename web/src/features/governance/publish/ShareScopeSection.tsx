import { useQuery } from '@tanstack/react-query';
import { Plus, ShieldAlert, Trash2, X } from 'lucide-react';
import { useMemo, useState } from 'react';
import { toast } from 'sonner';
import type { GrantAccessLevel, GranteeType, ResourceGrant } from '@/api/governance';
import { spaceApi } from '@/api/spaces';
import { tenantApi } from '@/api/tenants';
import { EmptyState } from '@/components/EmptyState';
import { SearchInput } from '@/components/SearchInput';
import { Alert, AlertDescription, AlertTitle } from '@/components/ui/alert';
import { Badge } from '@/components/ui/badge';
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
import { Skeleton } from '@/components/ui/skeleton';
import { usePermissions } from '@/features/auth/permissions';
import { useDebouncedValue } from '@/hooks/useDebouncedValue';
import { cn } from '@/lib/utils';
import { formatTime } from '@/utils/format';
import { ACCESS_LEVEL_LABELS, GRANTEE_TYPE_LABELS } from '../labels';
import {
  buildMcpPolicyPayload,
  extractPolicyTags,
  flattenOrgTree,
  granteeTypeOptionLabel,
  hasBroadCredentialShare,
  PLATFORM_GRANTEE_TYPES,
  TENANT_GRANTEE_TYPES,
} from './helpers';
import { McpPolicySection } from './McpPolicySection';
import type { McpGrantPolicyState, PublishableAsset, PublishLayer, StagedGrant } from './types';

interface Props {
  asset: PublishableAsset;
  publishLayer: PublishLayer;
  activeGrants: ResourceGrant[];
  loading: boolean;
  canOperate: boolean;
  busy: boolean;
  keepExistingGrants: boolean;
  onKeepExistingChange: (checked: boolean) => void;
  stagedGrants: StagedGrant[];
  onAddGrant: (grant: StagedGrant) => void;
  onRemoveGrant: (grant: StagedGrant) => void;
  onRevokeGrant: (grant: ResourceGrant) => void;
}

const DEFAULT_MCP_POLICY: McpGrantPolicyState = {
  selectionMode: 'all',
  allowedTools: [],
  accessTier: 'inherit',
  allowCredentials: false,
};

export function ShareScopeSection({
  asset,
  publishLayer,
  activeGrants,
  loading,
  canOperate,
  busy,
  keepExistingGrants,
  onKeepExistingChange,
  stagedGrants,
  onAddGrant,
  onRemoveGrant,
  onRevokeGrant,
}: Props) {
  const { user, isPlatformAdmin } = usePermissions();
  const availableGranteeTypes =
    publishLayer === 'platform' ? PLATFORM_GRANTEE_TYPES : TENANT_GRANTEE_TYPES;

  const [granteeType, setGranteeType] = useState<GranteeType>(() => availableGranteeTypes[0]);
  const [granteeId, setGranteeId] = useState('');
  const [userSearch, setUserSearch] = useState('');
  const debouncedUserSearch = useDebouncedValue(userSearch.trim(), 250);
  const [selectedUserLabel, setSelectedUserLabel] = useState('');
  const [selectedUserDetail, setSelectedUserDetail] = useState('');
  const [accessLevel, setAccessLevel] = useState<GrantAccessLevel>('use');
  const [mcpPolicy, setMcpPolicy] = useState<McpGrantPolicyState>(DEFAULT_MCP_POLICY);

  const effectiveGranteeType = availableGranteeTypes.includes(granteeType)
    ? granteeType
    : availableGranteeTypes[0];

  const tenantsQuery = useQuery({
    queryKey: ['governance-picker-tenants'],
    queryFn: () => tenantApi.listTenants({ status: 1, page_size: 100 }).then((p) => p.items),
    enabled: canOperate && publishLayer === 'platform' && isPlatformAdmin,
    retry: false,
  });

  const orgsQuery = useQuery({
    queryKey: ['governance-picker-orgs', user?.tenant_id],
    queryFn: () => tenantApi.listOrgs(),
    enabled:
      canOperate &&
      publishLayer === 'tenant' &&
      (effectiveGranteeType === 'org_subtree' || effectiveGranteeType === 'org_unit'),
    retry: false,
  });

  const rolesQuery = useQuery({
    queryKey: ['governance-picker-roles', user?.tenant_id],
    queryFn: () => tenantApi.listRoles(),
    enabled: canOperate && publishLayer === 'tenant' && effectiveGranteeType === 'role',
    retry: false,
  });

  const spacesQuery = useQuery({
    queryKey: ['governance-picker-spaces', user?.tenant_id],
    queryFn: () => spaceApi.list(false),
    enabled: canOperate && publishLayer === 'tenant' && effectiveGranteeType === 'collab_space',
    retry: false,
  });

  const usersQuery = useQuery({
    queryKey: ['governance-picker-users', user?.tenant_id, debouncedUserSearch],
    queryFn: () => spaceApi.searchUsers(debouncedUserSearch, 20),
    enabled: canOperate && publishLayer === 'tenant' && effectiveGranteeType === 'user',
    retry: false,
  });

  const sortedOrgs = useMemo(() => flattenOrgTree(orgsQuery.data ?? []), [orgsQuery.data]);

  const handleGranteeTypeChange = (next: GranteeType) => {
    setGranteeType(next);
    setGranteeId('');
    setSelectedUserLabel('');
    setSelectedUserDetail('');
  };

  const handleAdd = () => {
    let resolvedId = granteeId.trim();
    let displayLabel = '';
    let displayDetail: string | undefined;

    if (effectiveGranteeType === 'platform_all') {
      resolvedId = '*';
      displayLabel = '平台全部单位与成员';
    } else if (effectiveGranteeType === 'tenant') {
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
        displayLabel = found.name;
        displayDetail = found.slug;
      }
    } else if (effectiveGranteeType === 'org_subtree' || effectiveGranteeType === 'org_unit') {
      const found = (orgsQuery.data ?? []).find((o) => String(o.id) === resolvedId);
      if (!found) {
        toast.error('请选择目标组织');
        return;
      }
      displayLabel = found.name;
      displayDetail = found.code;
    } else if (effectiveGranteeType === 'role') {
      const found = (rolesQuery.data ?? []).find((r) => String(r.id) === resolvedId);
      if (!found) {
        toast.error('请选择目标角色');
        return;
      }
      displayLabel = found.name;
    } else if (effectiveGranteeType === 'collab_space') {
      const found = (spacesQuery.data ?? []).find((s) => s.id === resolvedId);
      if (!found) {
        toast.error('请选择目标协作群');
        return;
      }
      displayLabel = found.title;
    } else if (effectiveGranteeType === 'user') {
      if (!resolvedId) {
        toast.error('请选择目标成员');
        return;
      }
      displayLabel = selectedUserLabel || `成员 #${resolvedId}`;
      displayDetail = selectedUserDetail || undefined;
    }

    if (
      asset.resourceType === 'mcp_connection' &&
      mcpPolicy.selectionMode === 'selected' &&
      mcpPolicy.allowedTools.length === 0
    ) {
      toast.error('请至少选择一个指定工具');
      return;
    }

    onAddGrant({
      grantee_type: effectiveGranteeType,
      grantee_id: resolvedId,
      access_level: accessLevel,
      policy_payload: buildMcpPolicyPayload(asset, mcpPolicy),
      displayLabel,
      displayDetail,
    });

    if (
      effectiveGranteeType !== 'platform_all' &&
      !(effectiveGranteeType === 'tenant' && publishLayer === 'tenant')
    ) {
      setGranteeId('');
      setSelectedUserLabel('');
      setSelectedUserDetail('');
    }
  };

  const showKeepExistingOption = activeGrants.length > 0 || asset.publishedVersion != null;
  const totalCount = activeGrants.length + stagedGrants.length;
  const stagedHasBroadCredentialShare =
    asset.resourceType === 'mcp_connection' &&
    hasBroadCredentialShare(stagedGrants) &&
    !mcpPolicy.allowCredentials;

  return (
    <section className="flex flex-col gap-3">
      <div className="flex flex-wrap items-center justify-between gap-2">
        <h3 className="text-sm font-semibold text-foreground">共享范围（{totalCount}）</h3>
        {canOperate && showKeepExistingOption && (
          <Label className="cursor-pointer gap-2 text-xs font-normal text-foreground">
            <Checkbox
              checked={keepExistingGrants}
              onCheckedChange={(checked) => onKeepExistingChange(checked === true)}
            />
            <span>保持现有授权范围，仅推送新版本</span>
          </Label>
        )}
      </div>

      {canOperate && (
        <div className="flex flex-col gap-3 rounded-lg border border-border bg-[var(--nw-surface-muted)] p-3">
          <div className="grid grid-cols-1 gap-2 sm:grid-cols-[148px_minmax(0,1fr)_84px_auto] sm:items-center">
            <Select
              value={effectiveGranteeType}
              items={availableGranteeTypes.map((type) => ({
                value: type,
                label: granteeTypeOptionLabel(type, publishLayer),
              }))}
              onValueChange={(value) => value && handleGranteeTypeChange(value as GranteeType)}
            >
              <SelectTrigger aria-label="共享对象类型" className="w-full bg-background">
                <SelectValue />
              </SelectTrigger>
              <SelectContent>
                {availableGranteeTypes.map((type) => (
                  <SelectItem key={type} value={type}>
                    {granteeTypeOptionLabel(type, publishLayer)}
                  </SelectItem>
                ))}
              </SelectContent>
            </Select>

            <div className="min-w-0">
              {effectiveGranteeType === 'platform_all' && (
                <div className="flex h-8 items-center rounded-lg border border-border bg-background/70 px-3 text-xs text-muted-foreground">
                  <span className="truncate">平台全部单位与成员</span>
                </div>
              )}

              {effectiveGranteeType === 'tenant' && publishLayer === 'tenant' && (
                <div className="flex h-8 items-center rounded-lg border border-border bg-background/70 px-3 text-xs text-muted-foreground">
                  <span className="truncate">当前单位全员</span>
                </div>
              )}

              {effectiveGranteeType === 'tenant' && publishLayer === 'platform' && (
                <Select
                  value={granteeId || null}
                  items={(tenantsQuery.data ?? []).map((t) => ({
                    value: String(t.id),
                    label: `${t.name}（${t.slug}）`,
                  }))}
                  onValueChange={(value) => value && setGranteeId(value)}
                >
                  <SelectTrigger aria-label="选择目标单位" className="w-full bg-background">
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
              )}

              {(effectiveGranteeType === 'org_subtree' || effectiveGranteeType === 'org_unit') && (
                <Select
                  value={granteeId || null}
                  items={sortedOrgs.map(({ org, depth }) => ({
                    value: String(org.id),
                    label: `${'　'.repeat(depth)}${org.name}`,
                  }))}
                  onValueChange={(value) => value && setGranteeId(value)}
                >
                  <SelectTrigger aria-label="选择目标组织" className="w-full bg-background">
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
              )}

              {effectiveGranteeType === 'role' && (
                <Select
                  value={granteeId || null}
                  items={(rolesQuery.data ?? []).map((r) => ({
                    value: String(r.id),
                    label: r.name,
                  }))}
                  onValueChange={(value) => value && setGranteeId(value)}
                >
                  <SelectTrigger aria-label="选择目标角色" className="w-full bg-background">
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
              )}

              {effectiveGranteeType === 'collab_space' && (
                <Select
                  value={granteeId || null}
                  items={(spacesQuery.data ?? []).map((s) => ({
                    value: s.id,
                    label: s.title,
                  }))}
                  onValueChange={(value) => value && setGranteeId(value)}
                >
                  <SelectTrigger aria-label="选择目标协作群" className="w-full bg-background">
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
              )}

              {effectiveGranteeType === 'user' && (
                <SearchInput
                  value={userSearch}
                  onChange={setUserSearch}
                  placeholder={selectedUserLabel ? `已选：${selectedUserLabel}` : '搜索姓名/用户名'}
                  aria-label="搜索成员"
                  className="w-full"
                />
              )}
            </div>

            <Select
              value={accessLevel}
              items={[
                { value: 'use', label: '使用' },
                { value: 'manage', label: '管理' },
              ]}
              onValueChange={(value) => value && setAccessLevel(value as GrantAccessLevel)}
            >
              <SelectTrigger aria-label="访问级别" className="w-full bg-background">
                <SelectValue />
              </SelectTrigger>
              <SelectContent>
                <SelectItem value="use">使用</SelectItem>
                <SelectItem value="manage">管理</SelectItem>
              </SelectContent>
            </Select>

            <Button
              type="button"
              variant="outline"
              size="sm"
              onClick={handleAdd}
              className="w-full sm:w-auto"
            >
              <Plus className="size-3.5" />
              添加
            </Button>
          </div>

          {effectiveGranteeType === 'user' && (usersQuery.data ?? []).length > 0 && (
            <ul className="max-h-36 divide-y divide-border overflow-y-auto rounded-lg border border-border bg-background">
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
                        setSelectedUserDetail(member.username ?? '');
                      }}
                      className={cn(
                        'flex w-full cursor-pointer items-center justify-between gap-2 px-3 py-2 text-left text-xs transition-colors',
                        selected
                          ? 'bg-[var(--nw-primary-subtle)] font-medium text-[var(--nw-type-accent)]'
                          : 'text-foreground hover:bg-accent',
                      )}
                    >
                      <span className="truncate">{label}</span>
                      {member.username && (
                        <span className="shrink-0 font-mono text-muted-foreground">
                          {member.username}
                        </span>
                      )}
                    </button>
                  </li>
                );
              })}
            </ul>
          )}

          {asset.resourceType === 'mcp_connection' && (
            <McpPolicySection
              asset={asset}
              granteeType={effectiveGranteeType}
              policy={mcpPolicy}
              onChange={setMcpPolicy}
            />
          )}
        </div>
      )}

      {loading ? (
        <div className="flex flex-col gap-2">
          <Skeleton className="h-12 w-full" />
          <Skeleton className="h-12 w-full" />
        </div>
      ) : totalCount === 0 ? (
        <EmptyState
          compact
          description={
            canOperate ? '当前发布层暂无共享范围，请在上方添加' : '当前发布层暂无生效授权'
          }
        />
      ) : (
        <ul className="divide-y divide-border rounded-lg border border-border bg-card">
          {stagedGrants.map((item) => {
            const policyTags = extractPolicyTags(asset.resourceType, item.policy_payload);
            return (
              <li
                key={`staged:${item.grantee_type}:${item.grantee_id}`}
                className="flex items-start justify-between gap-3 bg-[var(--nw-primary-subtle)]/35 px-4 py-3"
              >
                <div className="min-w-0 flex-1">
                  <div className="flex flex-wrap items-center gap-2">
                    <Badge
                      variant="outline"
                      className="border-[var(--nw-primary-border)] bg-[var(--nw-primary-subtle)] font-normal text-[var(--nw-type-accent)]"
                    >
                      本次新增
                    </Badge>
                    <Badge
                      variant="outline"
                      className="border-border bg-card font-normal text-muted-foreground"
                    >
                      {GRANTEE_TYPE_LABELS[item.grantee_type]}
                    </Badge>
                    <span className="truncate text-sm font-medium text-foreground">
                      {item.displayLabel}
                    </span>
                    {item.displayDetail && (
                      <span className="font-mono text-xs text-muted-foreground">
                        {item.displayDetail}
                      </span>
                    )}
                    <Badge
                      variant="outline"
                      className="border-[var(--nw-primary-border)] bg-card font-normal text-[var(--nw-type-accent)]"
                    >
                      {ACCESS_LEVEL_LABELS[item.access_level]}
                    </Badge>
                  </div>

                  {policyTags.length > 0 && (
                    <div className="mt-2 flex flex-wrap items-center gap-2">
                      {policyTags.map((tag) => (
                        <Badge
                          key={tag}
                          variant="outline"
                          className="border-border bg-card font-normal text-muted-foreground"
                        >
                          {tag}
                        </Badge>
                      ))}
                    </div>
                  )}
                </div>

                <Button
                  type="button"
                  variant="ghost"
                  size="xs"
                  aria-label={`移除 ${item.displayLabel}`}
                  onClick={() => onRemoveGrant(item)}
                  className="shrink-0 text-muted-foreground hover:text-foreground"
                >
                  <X className="size-3.5" />
                  移除
                </Button>
              </li>
            );
          })}

          {activeGrants.map((grant) => {
            const policyTags = extractPolicyTags(asset.resourceType, grant.policy_payload);
            const displayName =
              grant.grantee_name ||
              (grant.grantee_type === 'platform_all' ? '平台全部单位与成员' : grant.grantee_id);

            return (
              <li key={grant.id} className="flex items-start justify-between gap-3 px-4 py-3">
                <div className="min-w-0 flex-1">
                  <div className="flex flex-wrap items-center gap-2">
                    <Badge
                      variant="outline"
                      className="border-[var(--nw-success-border)] bg-[var(--nw-success-bg)] font-normal text-[var(--nw-success)]"
                    >
                      已生效
                    </Badge>
                    <Badge
                      variant="outline"
                      className="border-border bg-secondary font-normal text-muted-foreground"
                    >
                      {GRANTEE_TYPE_LABELS[grant.grantee_type]}
                    </Badge>
                    <span className="truncate text-sm font-medium text-foreground">
                      {displayName}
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

                  {policyTags.length > 0 && (
                    <div className="mt-2 flex flex-wrap items-center gap-2">
                      {policyTags.map((tag) => (
                        <Badge
                          key={tag}
                          variant="outline"
                          className="border-border bg-muted font-normal text-muted-foreground"
                        >
                          {tag}
                        </Badge>
                      ))}
                    </div>
                  )}

                  <div className="mt-2 flex flex-wrap items-center gap-3 text-xs text-muted-foreground">
                    <span>授予于 {formatTime(grant.created_at)}</span>
                    {grant.expires_at && <span>有效期至 {formatTime(grant.expires_at)}</span>}
                  </div>
                </div>

                {canOperate && (
                  <Button
                    type="button"
                    variant="ghost"
                    size="xs"
                    disabled={busy}
                    className="shrink-0 text-destructive hover:text-destructive"
                    onClick={() => onRevokeGrant(grant)}
                  >
                    <Trash2 className="size-3.5" />
                    撤销
                  </Button>
                )}
              </li>
            );
          })}
        </ul>
      )}

      {stagedHasBroadCredentialShare && (
        <Alert className="border-[var(--nw-warning-border)] bg-[var(--nw-warning-bg)] text-foreground">
          <ShieldAlert className="text-[var(--nw-warning)]" />
          <AlertTitle className="line-clamp-none text-[var(--nw-warning-strong)]">
            已包含大范围静态凭据共享配置
          </AlertTitle>
          <AlertDescription className="text-foreground">
            待提交列表中存在向较大范围共享静态凭据的授权项，提交后需经管理员审批生效。
          </AlertDescription>
        </Alert>
      )}
    </section>
  );
}
