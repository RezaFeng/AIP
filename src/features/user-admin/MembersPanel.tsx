import { X } from 'lucide-react';
import { useEffect, useMemo, useState } from 'react';
import { tenantApi, type OrgUnit, type Tenant, type TenantMember } from '@/api/tenants';
import { confirmDialog } from '@/components/ConfirmDialog';
import { PageFilters } from '@/components/PageShell';
import { SearchInput } from '@/components/SearchInput';
import { SegmentedControl } from '@/components/SegmentedControl';
import { Badge } from '@/components/ui/badge';
import { useCurrentUser } from '@/features/auth/useCurrentUser';
import { useAction } from '@/hooks/useAction';
import {
  resolveMemberRoles,
  type EffectivePermissions,
  type ResolvedMemberRole,
} from './constants';
import { OrgTreePanel, type OrgAction } from './OrgTreePanel';
import {
  useOrgTree,
  useRefreshUserAdmin,
  useTenantMembers,
  useTenantRoleBindings,
  useTenantRoles,
} from './queries';
import { TenantMemberTable } from './TenantMemberTable';

type StatusFilter = 'all' | 'active' | 'suspended';

const STATUS_OPTIONS: { value: StatusFilter; label: string }[] = [
  { value: 'all', label: '全部' },
  { value: 'active', label: '正常' },
  { value: 'suspended', label: '已停用' },
];

export type OrgOverlayAction = Exclude<OrgAction, { type: 'delete' }>;

interface Props {
  tenant?: Tenant;
  permissions: EffectivePermissions & { isPlatformAdmin: boolean };
  selectedOrgId: number | null;
  onSelectOrg: (orgId: number | null) => void;
  onOrgAction: (action: OrgOverlayAction) => void;
  onEditMember: (member: TenantMember) => void;
  onResetPassword: (member: TenantMember) => void;
}

/** 成员与组织：左侧组织架构树，右侧按所选组织（含下级）筛选的成员列表。 */
export function MembersPanel({
  tenant,
  permissions,
  selectedOrgId,
  onSelectOrg,
  onOrgAction,
  onEditMember,
  onResetPassword,
}: Props) {
  const currentUser = useCurrentUser().data;
  const refresh = useRefreshUserAdmin();
  const { run } = useAction(() => refresh());
  const { tree, isPending: orgsPending } = useOrgTree();
  const [keyword, setKeyword] = useState('');
  const [debouncedKeyword, setDebouncedKeyword] = useState('');
  const [statusFilter, setStatusFilter] = useState<StatusFilter>('all');
  const [page, setPage] = useState(1);
  const [pageSize, setPageSize] = useState(20);

  useEffect(() => {
    const timer = window.setTimeout(() => {
      setDebouncedKeyword(keyword);
      setPage(1);
    }, 250);
    return () => window.clearTimeout(timer);
  }, [keyword]);

  const members = useTenantMembers({
    q: debouncedKeyword || undefined,
    org_unit_id: selectedOrgId ?? undefined,
    member_status: statusFilter === 'all' ? undefined : statusFilter,
    page,
    page_size: pageSize,
  });

  const canReadRoles =
    permissions.isPlatformAdmin || permissions.canManageRole || permissions.canManageMember;
  const roles = useTenantRoles(canReadRoles);
  const bindings = useTenantRoleBindings({}, canReadRoles);

  const rolesByUser = useMemo(() => {
    if (!roles.data || !bindings.data) return undefined;
    const map = new Map<number, ResolvedMemberRole[]>();
    for (const member of members.data?.items ?? []) {
      map.set(member.user_id, resolveMemberRoles(member, roles.data, bindings.data, tree.byId));
    }
    return map;
  }, [roles.data, bindings.data, members.data, tree.byId]);

  const selectedOrg = selectedOrgId === null ? undefined : tree.byId.get(selectedOrgId);
  const hasFilters = Boolean(keyword.trim()) || statusFilter !== 'all' || selectedOrgId !== null;

  const resetFilters = () => {
    setKeyword('');
    setDebouncedKeyword('');
    setStatusFilter('all');
    setPage(1);
    onSelectOrg(null);
  };

  const handleOrgAction = (action: OrgAction) => {
    if (action.type !== 'delete') {
      onOrgAction(action);
      return;
    }
    const org: OrgUnit = action.org;
    void confirmDialog({
      title: `删除组织「${org.name}」？`,
      description: '仅没有下级组织且没有成员的组织可以删除，删除后相关角色授权一并清除。',
      confirmText: '删除',
      destructive: true,
      onConfirm: async () => {
        const ok = await run(() => tenantApi.deleteOrg(org), '组织已删除');
        if (!ok) throw new Error('删除失败');
        if (selectedOrgId === org.id) onSelectOrg(null);
      },
    });
  };

  return (
    <div className="flex flex-col gap-4 lg:flex-row lg:items-start">
      <OrgTreePanel
        tree={tree}
        loading={orgsPending}
        selectedId={selectedOrgId}
        onSelect={(id) => {
          onSelectOrg(id);
          setPage(1);
        }}
        editable={permissions.canManageOrg}
        externalReadonly={tenant?.org_sync_mode === 'external_readonly'}
        onAction={handleOrgAction}
      />

      <div className="flex min-w-0 flex-1 flex-col gap-4">
        <PageFilters>
          {selectedOrg && (
            <Badge variant="outline" className="h-8 gap-1.5 pr-1.5 pl-3 text-sm font-normal">
              {selectedOrg.name}
              <span className="text-xs text-muted-foreground">含下级</span>
              <button
                type="button"
                aria-label="清除组织筛选"
                onClick={() => {
                  onSelectOrg(null);
                  setPage(1);
                }}
                className="cursor-pointer rounded-full p-0.5 text-muted-foreground transition-colors hover:bg-accent hover:text-foreground focus-visible:ring-2 focus-visible:ring-ring focus-visible:outline-none"
              >
                <X className="size-3.5" />
              </button>
            </Badge>
          )}
          <SearchInput
            value={keyword}
            onChange={setKeyword}
            placeholder="搜索用户名、昵称、邮箱或工号"
            className="min-w-[220px] flex-1 sm:max-w-[320px]"
          />
          <SegmentedControl<StatusFilter>
            aria-label="成员状态筛选"
            value={statusFilter}
            options={STATUS_OPTIONS}
            onChange={(next) => {
              setStatusFilter(next);
              setPage(1);
            }}
          />
        </PageFilters>

        <TenantMemberTable
          members={members.data?.items ?? []}
          total={members.data?.total ?? 0}
          page={page}
          pageSize={pageSize}
          loading={members.isPending}
          hasFilters={hasFilters}
          currentUserId={currentUser?.id}
          rolesByUser={rolesByUser}
          editable={permissions.canManageMember}
          isPlatformAdmin={permissions.isPlatformAdmin}
          onPageChange={(nextPage, nextSize) => {
            setPage(nextPage);
            setPageSize(nextSize);
          }}
          onResetFilters={resetFilters}
          onEdit={onEditMember}
          onResetPassword={onResetPassword}
        />
      </div>
    </div>
  );
}
