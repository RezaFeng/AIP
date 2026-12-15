import { Plus } from 'lucide-react';
import { useEffect, useState, type ReactNode } from 'react';
import { Navigate, useSearchParams } from 'react-router';
import { toast } from 'sonner';
import { ApiError } from '@/api/client';
import type { Tenant, TenantMember, TenantRole } from '@/api/tenants';
import { userApi, type ManagedUser } from '@/api/users';
import { PageHeader, PageShell } from '@/components/PageShell';
import { Button } from '@/components/ui/button';
import { Tabs, TabsList, TabsTrigger, TabsContent } from '@/components/ui/tabs';
import { useCurrentUser } from '@/features/auth/useCurrentUser';
import { AccountsPanel } from './AccountsPanel';
import { MemberAddDrawer } from './MemberAddDrawer';
import { MemberEditDrawer } from './MemberEditDrawer';
import { MembersPanel, type OrgOverlayAction } from './MembersPanel';
import { OrgUnitDialog, type OrgDialogState } from './OrgUnitDialog';
import {
  useActiveTenantId,
  useActorPermissions,
  useCurrentTenant,
  useOrgTree,
  useTenantRoles,
} from './queries';
import { ResetPasswordDialog } from './ResetPasswordDialog';
import { RoleBindingDialog } from './RoleBindingDialog';
import { RoleFormDrawer } from './RoleFormDrawer';
import { RoleManagementPanel } from './RoleManagementPanel';
import { TenantFormDrawer } from './TenantFormDrawer';
import { TenantManagementPanel } from './TenantManagementPanel';
import { TenantSwitcher } from './TenantSwitcher';
import { UserFormDrawer } from './UserFormDrawer';

type Tab = 'members' | 'roles' | 'tenants' | 'accounts';

const PLATFORM_TABS: Tab[] = ['tenants', 'accounts'];

const TAB_LABELS: Record<Tab, string> = {
  members: '成员与组织',
  roles: '角色与权限',
  tenants: '单位管理',
  accounts: '平台账号',
};

const DESCRIPTIONS: Record<Tab, string> = {
  members: '按组织架构管理本单位成员、归属组织与角色授权。',
  roles: '维护本单位角色的权限范围，并将角色授予成员或组织。',
  tenants: '维护平台内的全部单位及其组织维护方式与配额策略。',
  accounts: '管理平台全局账号，同一账号可加入一个或多个单位。',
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
  const permissions = useActorPermissions();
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

  const forbidden = tenantQuery.error instanceof ApiError && tenantQuery.error.status === 403;
  useEffect(() => {
    if (forbidden && !permissions.isPlatformAdmin) toast.error('当前账号没有管理本单位用户的权限');
  }, [forbidden, permissions.isPlatformAdmin]);
  if (forbidden && !permissions.isPlatformAdmin) return <Navigate to="/" replace />;

  const requested = params.get('tab') as Tab | null;
  const tab: Tab =
    requested &&
    requested in TAB_LABELS &&
    (permissions.isPlatformAdmin || !PLATFORM_TABS.includes(requested))
      ? requested
      : 'members';
  const selectedOrgId = selection.tenantId === tenantId ? selection.orgId : null;

  const openOverlay = (next: Overlay) => {
    setOverlay(next);
    setSessionKey((key) => key + 1);
    setOverlayOpen(true);
  };
  const setTab = (next: Tab) =>
    setParams(next === 'members' ? {} : { tab: next }, { replace: true });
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
        添加用户
      </Button>
    ),
  };

  const visibleTabs = (Object.keys(TAB_LABELS) as Tab[]).filter(
    (key) => permissions.isPlatformAdmin || !PLATFORM_TABS.includes(key),
  );
  const isOpen = (type: Overlay['type']) => overlayOpen && overlay?.type === type;

  return (
    <PageShell>
      <PageHeader
        title={
          <span className="flex flex-wrap items-center gap-3">
            用户管理
            <TenantSwitcher tenant={tenantQuery.data} />
          </span>
        }
        description={DESCRIPTIONS[tab]}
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

      <MemberAddDrawer
        open={isOpen('member-add')}
        sessionKey={sessionKey}
        presetUser={overlay?.type === 'member-add' ? overlay.user : undefined}
        defaultOrgId={selectedOrgId}
        onOpenChange={setOverlayOpen}
      />
      <MemberEditDrawer
        open={isOpen('member-edit')}
        sessionKey={sessionKey}
        member={overlay?.type === 'member-edit' ? overlay.member : undefined}
        currentUserId={currentUser?.id}
        canManageRole={permissions.canManageRole}
        onOpenChange={setOverlayOpen}
      />
      <OrgUnitDialog
        state={isOpen('org') && overlay?.type === 'org' ? overlay.state : null}
        tree={tree}
        orgs={orgs}
        onClose={() => setOverlayOpen(false)}
      />
      <RoleFormDrawer
        open={isOpen('role-form')}
        sessionKey={sessionKey}
        role={overlay?.type === 'role-form' ? overlay.role : undefined}
        onOpenChange={setOverlayOpen}
      />
      <RoleBindingDialog
        open={isOpen('role-binding')}
        sessionKey={sessionKey}
        roles={roles.data ?? []}
        roleId={overlay?.type === 'role-binding' ? overlay.roleId : undefined}
        onOpenChange={setOverlayOpen}
      />
      <TenantFormDrawer
        open={isOpen('tenant-form')}
        sessionKey={sessionKey}
        tenant={overlay?.type === 'tenant-form' ? overlay.tenant : undefined}
        onOpenChange={setOverlayOpen}
      />
      <UserFormDrawer
        open={isOpen('account-form')}
        user={overlay?.type === 'account-form' ? overlay.user : undefined}
        currentUserId={currentUser?.id}
        sessionKey={sessionKey}
        onOpenChange={setOverlayOpen}
      />
      <ResetPasswordDialog
        user={isOpen('account-reset') && overlay?.type === 'account-reset' ? overlay.user : null}
        onClose={() => setOverlayOpen(false)}
      />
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
