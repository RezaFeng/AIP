import { Bell, BellOff, Brain, Building2, LogOut, Repeat } from 'lucide-react';
import { lazy, Suspense, useState } from 'react';
import { useNavigate } from 'react-router';
import type { UserTenantMembership } from '@/api/auth';
import { MemberAvatar } from '@/components/EntityAvatar';
import {
  DropdownMenu,
  DropdownMenuContent,
  DropdownMenuGroup,
  DropdownMenuItem,
  DropdownMenuLabel,
  DropdownMenuRadioGroup,
  DropdownMenuRadioItem,
  DropdownMenuSeparator,
  DropdownMenuSub,
  DropdownMenuSubContent,
  DropdownMenuSubTrigger,
  DropdownMenuTrigger,
} from '@/components/ui/dropdown-menu';
import { SidebarMenu, SidebarMenuButton, SidebarMenuItem } from '@/components/ui/sidebar';
import { isPlatformAdminUser } from '@/features/auth/permissions';
import {
  displayName,
  useCurrentUser,
  useMyTenants,
  useSignOut,
  useSwitchTenant,
} from '@/features/auth/useCurrentUser';
import { useMemoryOverview } from '@/features/memories/queries';
import { useDesktopNotifyControl } from './DesktopNotifyControl';

const MemoryCenterDialog = lazy(() =>
  import('@/features/memories/MemoryCenterDialog').then((m) => ({
    default: m.MemoryCenterDialog,
  })),
);

export interface ShellSwitch {
  label: string;
  path: string;
}

interface Props {
  switchTo?: ShellSwitch;
}

const roleLabel = { admin: '平台管理员', user: '普通用户' } as const;

export function AccountMenu({ switchTo }: Props) {
  const navigate = useNavigate();
  const signOut = useSignOut();
  const [menuEverOpened, setMenuEverOpened] = useState(false);
  const [memoryMounted, setMemoryMounted] = useState(false);
  const [memoryOpen, setMemoryOpen] = useState(false);
  const { data: user } = useCurrentUser();
  const { data: memoryOverview } = useMemoryOverview(
    Boolean(user) && (menuEverOpened || memoryOpen),
  );
  const { data: tenants = [] } = useMyTenants();
  const switchTenant = useSwitchTenant();
  const desktopNotify = useDesktopNotifyControl();
  if (!user) return null;

  const pendingMemoryCount = memoryOverview?.total_pending_review ?? 0;

  const name = displayName(user);
  const avatarName = (name || user.username || '我').trim();
  const activeTenant = tenants.find((tenant) => tenant.is_active) ?? tenants[0];
  const userRoleText = isPlatformAdminUser(user) ? roleLabel.admin : roleLabel[user.role];
  const subtitle = activeTenant ? `${activeTenant.tenant_name} · ${userRoleText}` : userRoleText;

  const handleSwitch = (tenantId: string) => {
    const target = tenants.find((tenant) => String(tenant.tenant_id) === tenantId);
    if (!target || target.is_active) return;
    switchTenant.mutate({ tenantId: target.tenant_id, tenantName: target.tenant_name });
  };

  return (
    <>
      <SidebarMenu>
        <SidebarMenuItem>
          <DropdownMenu
            onOpenChange={(nextOpen) => {
              if (nextOpen) setMenuEverOpened(true);
            }}
          >
            <DropdownMenuTrigger render={<SidebarMenuButton type="button" size="lg" />}>
              <MemberAvatar
                name={avatarName}
                kind="human"
                size="sm"
                className="size-8 rounded-lg"
              />
              <span className="grid flex-1 text-left text-sm leading-tight">
                <span className="truncate font-medium text-foreground">{avatarName}</span>
                <span className="truncate text-xs text-muted-foreground">{subtitle}</span>
              </span>
            </DropdownMenuTrigger>
            <DropdownMenuContent side="top" align="start" sideOffset={8} className="min-w-52">
              {activeTenant && tenants.length > 1 && (
                <>
                  <DropdownMenuSub>
                    <DropdownMenuSubTrigger>
                      <Building2 className="size-4" />
                      切换单位
                    </DropdownMenuSubTrigger>
                    <DropdownMenuSubContent className="min-w-48">
                      <DropdownMenuRadioGroup
                        value={String(activeTenant.tenant_id)}
                        onValueChange={handleSwitch}
                      >
                        {tenants.map((tenant) => (
                          <TenantRadioItem key={tenant.tenant_id} tenant={tenant} />
                        ))}
                      </DropdownMenuRadioGroup>
                    </DropdownMenuSubContent>
                  </DropdownMenuSub>
                  <DropdownMenuSeparator />
                </>
              )}
              {activeTenant && tenants.length === 1 && (
                <>
                  <DropdownMenuGroup>
                    <DropdownMenuLabel className="flex items-center gap-2">
                      <Building2 className="size-4 shrink-0" />
                      <span className="truncate">{activeTenant.tenant_name}</span>
                      {activeTenant.employee_no && (
                        <span className="ml-auto font-mono">{activeTenant.employee_no}</span>
                      )}
                    </DropdownMenuLabel>
                  </DropdownMenuGroup>
                  <DropdownMenuSeparator />
                </>
              )}
              <DropdownMenuItem
                onClick={() => {
                  setMemoryMounted(true);
                  setMemoryOpen(true);
                }}
              >
                <Brain className="size-4" />
                <span>记忆管理</span>
                {pendingMemoryCount > 0 && (
                  <span className="ml-auto inline-flex h-5 min-w-5 items-center justify-center rounded-full border border-[var(--nw-warning-border)] bg-[var(--nw-warning-bg)] px-1.5 text-xs font-medium text-[var(--nw-warning-strong)] tabular-nums">
                    {pendingMemoryCount > 99 ? '99+' : pendingMemoryCount}
                  </span>
                )}
              </DropdownMenuItem>
              <DropdownMenuItem onClick={() => void desktopNotify.toggle()}>
                {desktopNotify.isActive ? (
                  <BellOff className="size-4" />
                ) : (
                  <Bell className="size-4" />
                )}
                {desktopNotify.menuLabel}
              </DropdownMenuItem>
              {switchTo && (
                <DropdownMenuItem onClick={() => navigate(switchTo.path)}>
                  <Repeat className="size-4" />
                  {switchTo.label}
                </DropdownMenuItem>
              )}
              <DropdownMenuItem onClick={signOut}>
                <LogOut className="size-4" />
                退出登录
              </DropdownMenuItem>
            </DropdownMenuContent>
          </DropdownMenu>
        </SidebarMenuItem>
      </SidebarMenu>
      {memoryMounted && (
        <Suspense fallback={null}>
          <MemoryCenterDialog open={memoryOpen} onOpenChange={setMemoryOpen} />
        </Suspense>
      )}
    </>
  );
}

function TenantRadioItem({ tenant }: { tenant: UserTenantMembership }) {
  return (
    <DropdownMenuRadioItem value={String(tenant.tenant_id)} closeOnClick>
      <span className="truncate">{tenant.tenant_name}</span>
      {tenant.employee_no && (
        <span className="ml-auto pr-1 font-mono text-xs text-muted-foreground">
          {tenant.employee_no}
        </span>
      )}
    </DropdownMenuRadioItem>
  );
}
