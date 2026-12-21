import { Plus } from 'lucide-react';
import { useEffect, useState, type ReactNode } from 'react';
import { Navigate, useSearchParams } from 'react-router';
import { toast } from 'sonner';
import { ApiError } from '@/api/client';
import type { Tenant, TenantMember, TenantRole } from '@/api/tenants';
import { userApi, type ManagedUser } from '@/api/users';
import { breakpoints } from '@/app/breakpoints';
import { PageHeader, PageShell } from '@/components/PageShell';
import { Button } from '@/components/ui/button';
import { Tabs, TabsList, TabsTrigger, TabsContent } from '@/components/ui/tabs';
import { usePermissions } from '@/features/auth/permissions';
import { useCurrentUser } from '@/features/auth/useCurrentUser';
import { useMinWidth } from '@/hooks/useMediaQuery';
import { useTouchHorizontalSwipe } from '@/hooks/useTouchHorizontalSwipe';
import { AccountsPanel } from './accounts/AccountsPanel';
import { MemberAddDrawer } from './members/MemberAddDrawer';
import { MemberEditDrawer } from './members/MemberEditDrawer';
import { MembersPanel, type OrgOverlayAction } from './members/MembersPanel';
import { OrgUnitDialog, type OrgDialogState } from './orgs/OrgUnitDialog';
import { useActiveTenantId, useCurrentTenant, useOrgTree, useTenantRoles } from './queries';
import { ResetPasswordDialog } from './accounts/ResetPasswordDialog';
import { RoleBindingDialog } from './roles/RoleBindingDialog';
import { RoleFormDrawer } from './roles/RoleFormDrawer';
import { RoleManagementPanel } from './roles/RoleManagementPanel';
import { TenantFormDrawer } from './tenants/TenantFormDrawer';
import { TenantManagementPanel } from './tenants/TenantManagementPanel';
import { TenantSwitcher } from './tenants/TenantSwitcher';
import { UserFormDrawer } from './accounts/UserFormDrawer';

type Tab = 'members' | 'roles' | 'tenants' | 'accounts';

const PLATFORM_TABS: Tab[] = ['tenants', 'accounts'];

const TAB_LABELS: Record<Tab, string> = {
  members: '组织与成员',
  roles: '角色与权限',
  tenants: '单位管理',
  accounts: '全局账号',
};

type Overlay =
  | { type: 'member-add'; user?: ManagedUser }
  | { type: 'member-edit'; member: TenantMember }
  | { type: 'org'; state: OrgDialogState }
  | { type: 'role-form'; role?: TenantRole }
  | { type: 'role-binding'; roleId?: number }
  | { type: 'tenant-form'; tenant?: Tenant }
  | { type: 'account-form'; user?: ManagedUser }
  | { type: 'account-reset'; user: ManagedUser };

export function UserManagementPage() {
  const [params, setParams] = useSearchParams();
  const currentUser = useCurrentUser().data;
  const authPerms = usePermissions();
  const permissions = {
    isPlatformAdmin: authPerms.isPlatformAdmin,
    canManageOrg: authPerms.hasPermission('org:manage'),
    canManageMember: authPerms.hasPermission('member:manage'),
    canManageRole: authPerms.hasPermission('role:manage'),
  };
  const tenantQuery = useCurrentTenant();
  const tenantId = useActiveTenantId();
  const { orgs, tree } = useOrgTree();
  const roles = useTenantRoles(permissions.isPlatformAdmin || permissions.canManageRole);

  const [selection, setSelection] = useState<{ tenantId?: number; orgId: number | null }>({
    orgId: null,
  });
  const [overlay, setOverlay] = useState<Overlay>();
  const [overlayOpen, setOverlayOpen] = useState(false);
  const [sessionKey, setSessionKey] = useState(0);
  const isLaptopUp = useMinWidth(breakpoints.laptop);

  const forbidden = tenantQuery.error instanceof ApiError && tenantQuery.error.status === 403;
  const isForbidden = forbidden && !permissions.isPlatformAdmin;
  useEffect(() => {
    if (isForbidden) toast.error('当前账号没有管理本单位用户的权限');
  }, [isForbidden]);

  const requested = params.get('tab') as Tab | null;
  const tab: Tab =
    requested &&
    requested in TAB_LABELS &&
    (permissions.isPlatformAdmin || !PLATFORM_TABS.includes(requested))
      ? requested
      : 'members';
  const visibleTabs = (Object.keys(TAB_LABELS) as Tab[]).filter(
    (key) => permissions.isPlatformAdmin || !PLATFORM_TABS.includes(key),
  );
  const setTab = (next: Tab) =>
    setParams(next === 'members' ? {} : { tab: next }, { replace: true });
  const tabIndex = visibleTabs.indexOf(tab);
  const swipeHandlers = useTouchHorizontalSwipe({
    enabled: !isLaptopUp && !isForbidden,
    onSwipeLeft:
      tabIndex >= 0 && tabIndex < visibleTabs.length - 1
        ? () => setTab(visibleTabs[tabIndex + 1])
        : undefined,
    onSwipeRight: tabIndex > 0 ? () => setTab(visibleTabs[tabIndex - 1]) : undefined,
  });

  if (isForbidden) return <Navigate to="/" replace />;

  const selectedOrgId = selection.tenantId === tenantId ? selection.orgId : null;

  const openOverlay = (next: Overlay) => {
    setOverlay(next);
    setSessionKey((key) => key + 1);
    setOverlayOpen(true);
  };
  const selectOrg = (orgId: number | null) => setSelection({ tenantId, orgId });

  const openResetPassword = async (member: TenantMember) => {
    try {
      openOverlay({ type: 'account-reset', user: await userApi.get(member.user_id) });
    } catch (error) {
      toast.error((error as Error).message);
    }
  };

  const actions: Record<Tab, ReactNode> = {
    members: permissions.canManageMember && (
      <Button type="button" onClick={() => openOverlay({ type: 'member-add' })}>
        <Plus className="size-4" />
        添加成员
      </Button>
    ),
    roles: permissions.canManageRole && (
      <Button type="button" onClick={() => openOverlay({ type: 'role-form' })}>
        <Plus className="size-4" />
        新建角色
      </Button>
    ),
    tenants: (
      <Button type="button" onClick={() => openOverlay({ type: 'tenant-form' })}>
        <Plus className="size-4" />
        新建单位
      </Button>
    ),
    accounts: (
      <Button type="button" onClick={() => openOverlay({ type: 'account-form' })}>
        <Plus className="size-4" />
        新建账号
      </Button>
    ),
  };

  return (
    <PageShell className="min-h-full touch-pan-y" {...swipeHandlers}>
      <PageHeader
        title={
          <span className="flex flex-wrap items-center gap-3">
            用户管理
            <TenantSwitcher tenant={tenantQuery.data} />
          </span>
        }
        actions={actions[tab]}
      />

      <Tabs value={tab} onValueChange={(key) => setTab(key as Tab)} className="gap-4">
        <TabsList variant="line" className="overflow-x-auto">
          {visibleTabs.map((key) => (
            <TabsTrigger key={key} value={key}>
              {TAB_LABELS[key]}
            </TabsTrigger>
          ))}
        </TabsList>

        <TabsContent value="members">
          <MembersPanel
            tenant={tenantQuery.data}
            permissions={permissions}
            selectedOrgId={selectedOrgId}
            onSelectOrg={selectOrg}
            onOrgAction={(action: OrgOverlayAction) =>
              openOverlay({ type: 'org', state: toOrgState(action) })
            }
            onEditMember={(member) => openOverlay({ type: 'member-edit', member })}
            onResetPassword={(member) => void openResetPassword(member)}
          />
        </TabsContent>
        <TabsContent value="roles">
          <RoleManagementPanel
            canManage={permissions.canManageRole}
            onEditRole={(role) => openOverlay({ type: 'role-form', role })}
            onAddBinding={(role) => openOverlay({ type: 'role-binding', roleId: role.id })}
          />
        </TabsContent>
        {permissions.isPlatformAdmin && (
          <>
            <TabsContent value="tenants">
              <TenantManagementPanel
                onEdit={(tenant) => openOverlay({ type: 'tenant-form', tenant })}
                onSwitched={() => {
                  setTab('members');
                  setSelection({ orgId: null });
                }}
              />
            </TabsContent>
            <TabsContent value="accounts">
              <AccountsPanel
                onEdit={(user) => openOverlay({ type: 'account-form', user })}
                onResetPassword={(user) => openOverlay({ type: 'account-reset', user })}
                onJoinTenant={(user) => openOverlay({ type: 'member-add', user })}
              />
            </TabsContent>
          </>
        )}
      </Tabs>

      {overlay?.type === 'member-add' && (
        <MemberAddDrawer
          open={overlayOpen}
          sessionKey={sessionKey}
          presetUser={overlay.user}
          defaultOrgId={selectedOrgId}
          onOpenChange={setOverlayOpen}
        />
      )}
      {overlay?.type === 'member-edit' && (
        <MemberEditDrawer
          open={overlayOpen}
          sessionKey={sessionKey}
          member={overlay.member}
          currentUserId={currentUser?.id}
          canManageRole={permissions.canManageRole}
          isPlatformAdmin={permissions.isPlatformAdmin}
          onResetPassword={(member) => void openResetPassword(member)}
          onOpenChange={setOverlayOpen}
        />
      )}
      {overlay?.type === 'org' && (
        <OrgUnitDialog
          state={overlayOpen ? overlay.state : null}
          tree={tree}
          orgs={orgs}
          onClose={() => setOverlayOpen(false)}
        />
      )}
      {overlay?.type === 'role-form' && (
        <RoleFormDrawer
          open={overlayOpen}
          sessionKey={sessionKey}
          role={overlay.role}
          onOpenChange={setOverlayOpen}
        />
      )}
      {overlay?.type === 'role-binding' && (
        <RoleBindingDialog
          open={overlayOpen}
          sessionKey={sessionKey}
          roles={roles.data ?? []}
          roleId={overlay.roleId}
          onOpenChange={setOverlayOpen}
        />
      )}
      {overlay?.type === 'tenant-form' && (
        <TenantFormDrawer
          open={overlayOpen}
          sessionKey={sessionKey}
          tenant={overlay.tenant}
          onOpenChange={setOverlayOpen}
        />
      )}
      {overlay?.type === 'account-form' && (
        <UserFormDrawer
          open={overlayOpen}
          user={overlay.user}
          currentUserId={currentUser?.id}
          sessionKey={sessionKey}
          onOpenChange={setOverlayOpen}
        />
      )}
      {overlay?.type === 'account-reset' && (
        <ResetPasswordDialog
          user={overlayOpen ? overlay.user : null}
          onClose={() => setOverlayOpen(false)}
        />
      )}
    </PageShell>
  );
}

function toOrgState(action: OrgOverlayAction): OrgDialogState {
  switch (action.type) {
    case 'create':
      return { mode: 'create', parent: action.parent };
    case 'edit':
      return { mode: 'edit', org: action.org };
    case 'move':
      return { mode: 'move', org: action.org };
  }
}
