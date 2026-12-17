import { Pencil } from 'lucide-react';
import { Fragment, useEffect, useMemo, useState } from 'react';
import { tenantApi, type OrgUnit, type Tenant, type TenantMember } from '@/api/tenants';
import { confirmDialog } from '@/components/ConfirmDialog';
import { PageFilters } from '@/components/PageShell';
import { SearchInput } from '@/components/SearchInput';
import { SegmentedControl } from '@/components/SegmentedControl';
import { Badge } from '@/components/ui/badge';
import { Button } from '@/components/ui/button';
import {
  Select,
  SelectContent,
  SelectItem,
  SelectTrigger,
  SelectValue,
} from '@/components/ui/select';
import { useCurrentUser } from '@/features/auth/useCurrentUser';
import { useAction } from '@/hooks/useAction';
import {
  parseOrgPathIds,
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

/** 组织与成员：左侧组织架构树，右侧部门面包屑与成员列表。 */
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
  const [roleFilter, setRoleFilter] = useState('all');
  const [page, setPage] = useState(1);
  const [pageSize, setPageSize] = useState(20);

  useEffect(() => {
    const timer = window.setTimeout(() => {
      setDebouncedKeyword(keyword);
      setPage(1);
    }, 250);
    return () => window.clearTimeout(timer);
  }, [keyword]);

  const canReadRoles =
    permissions.isPlatformAdmin || permissions.canManageRole || permissions.canManageMember;
  const roles = useTenantRoles(canReadRoles);
  const bindings = useTenantRoleBindings({}, canReadRoles);

  const roleFilterId = canReadRoles && roleFilter !== 'all' ? Number(roleFilter) : null;

  const members = useTenantMembers({
    q: debouncedKeyword || undefined,
    org_unit_id: selectedOrgId ?? undefined,
    member_status: statusFilter === 'all' ? undefined : statusFilter,
    page: roleFilterId !== null ? 1 : page,
    page_size: roleFilterId !== null ? 100 : pageSize,
  });

  const rolesByUser = useMemo(() => {
    if (!roles.data || !bindings.data) return undefined;
    const map = new Map<number, ResolvedMemberRole[]>();
    for (const member of members.data?.items ?? []) {
      map.set(member.user_id, resolveMemberRoles(member, roles.data, bindings.data, tree.byId));
    }
    return map;
  }, [roles.data, bindings.data, members.data, tree.byId]);

  const roleFilterOptions = useMemo(
    () => [
      { value: 'all', label: '全部角色' },
      ...(roles.data ?? []).map((role) => ({ value: String(role.id), label: role.name })),
    ],
    [roles.data],
  );

  const filteredMembers = useMemo(() => {
    const items = members.data?.items ?? [];
    if (roleFilterId === null || !rolesByUser) return items;
    return items.filter((member) =>
      (rolesByUser.get(member.user_id) ?? []).some((item) => item.role.id === roleFilterId),
    );
  }, [members.data, roleFilterId, rolesByUser]);

  const visibleMembers = useMemo(() => {
    if (roleFilterId === null) return filteredMembers;
    return filteredMembers.slice((page - 1) * pageSize, page * pageSize);
  }, [filteredMembers, roleFilterId, page, pageSize]);

  const visibleTotal = roleFilterId !== null ? filteredMembers.length : (members.data?.total ?? 0);

  const selectedOrg = selectedOrgId === null ? undefined : tree.byId.get(selectedOrgId);
  const breadcrumbOrgs = useMemo(() => {
    if (!selectedOrg) return [];
    return parseOrgPathIds(selectedOrg.path)
      .map((id) => tree.byId.get(id))
      .filter((org): org is OrgUnit => org !== undefined);
  }, [selectedOrg, tree.byId]);

  const externalReadonly = tenant?.org_sync_mode === 'external_readonly';
  const hasFilters =
    Boolean(keyword.trim()) ||
    statusFilter !== 'all' ||
    roleFilterId !== null ||
    selectedOrgId !== null;

  const resetFilters = () => {
    setKeyword('');
    setDebouncedKeyword('');
    setStatusFilter('all');
    setRoleFilter('all');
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
        externalReadonly={externalReadonly}
        onAction={handleOrgAction}
      />

      <div className="flex min-w-0 flex-1 flex-col gap-4">
        {selectedOrg && (
          <div className="flex flex-wrap items-center justify-between gap-3 rounded-xl border border-border bg-card px-4 py-2.5">
            <div className="flex min-w-0 flex-wrap items-center gap-2">
              <nav
                aria-label="当前部门路径"
                className="flex min-w-0 flex-wrap items-center gap-1.5 text-sm"
              >
                {breadcrumbOrgs.map((org, idx) => {
                  const isCurrent = idx === breadcrumbOrgs.length - 1;
                  return (
                    <Fragment key={org.id}>
                      {idx > 0 && (
                        <span className="text-muted-foreground" aria-hidden="true">
                          /
                        </span>
                      )}
                      {isCurrent ? (
                        <span className="font-medium text-foreground">{org.name}</span>
                      ) : (
                        <button
                          type="button"
                          onClick={() => {
                            onSelectOrg(org.id);
                            setPage(1);
                          }}
                          className="cursor-pointer rounded-sm text-muted-foreground transition-colors outline-none hover:text-foreground focus-visible:ring-2 focus-visible:ring-ring"
                        >
                          {org.name}
                        </button>
                      )}
                    </Fragment>
                  );
                })}
              </nav>
              {members.data !== undefined && (
                <Badge variant="secondary" className="font-normal tabular-nums">
                  {visibleTotal} 人
                </Badge>
              )}
            </div>
            <div className="flex shrink-0 items-center gap-2">
              {permissions.canManageOrg && !externalReadonly && (
                <Button
                  type="button"
                  variant="outline"
                  size="xs"
                  onClick={() => onOrgAction({ type: 'edit', org: selectedOrg })}
                >
                  <Pencil />
                  编辑部门
                </Button>
              )}
              <Button
                type="button"
                variant="ghost"
                size="xs"
                onClick={() => {
                  onSelectOrg(null);
                  setPage(1);
                }}
              >
                查看全部
              </Button>
            </div>
          </div>
        )}

        <PageFilters>
          <SearchInput
            value={keyword}
            onChange={setKeyword}
            placeholder="搜索用户名、昵称、邮箱或工号"
            className="min-w-[220px] flex-1 sm:max-w-[320px]"
          />
          {canReadRoles && (
            <Select
              value={roleFilter}
              items={roleFilterOptions}
              onValueChange={(next) => {
                if (!next) return;
                setRoleFilter(next);
                setPage(1);
              }}
            >
              <SelectTrigger aria-label="角色筛选" className="w-[160px]">
                <SelectValue placeholder="全部角色" />
              </SelectTrigger>
              <SelectContent>
                {roleFilterOptions.map((item) => (
                  <SelectItem key={item.value} value={item.value}>
                    {item.label}
                  </SelectItem>
                ))}
              </SelectContent>
            </Select>
          )}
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
          members={visibleMembers}
          total={visibleTotal}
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
