import { AnimateIcon } from '@animate-ui/react/icons';
import { Repeat } from 'lucide-react';
import { useNavigate } from 'react-router';
import { LogOut } from '@/components/animate-ui/icons/log-out';
import { Avatar, AvatarFallback } from '@/components/ui/avatar';
import {
  DropdownMenu,
  DropdownMenuContent,
  DropdownMenuItem,
  DropdownMenuTrigger,
} from '@/components/ui/dropdown-menu';
import { SidebarMenu, SidebarMenuButton, SidebarMenuItem } from '@/components/ui/sidebar';
import { displayName, useCurrentUser, useSignOut } from '@/features/auth/useCurrentUser';

export interface ShellSwitch {
  label: string;
  path: string;
}

interface Props {
  collapsed: boolean;
  switchTo?: ShellSwitch;
}

const roleLabel = { admin: '平台管理员', user: '普通用户' } as const;

export function AccountMenu({ collapsed, switchTo }: Props) {
  const navigate = useNavigate();
  const signOut = useSignOut();
  const { data: user } = useCurrentUser();
  if (!user) return null;

  const name = displayName(user);

  return (
    <div className="border-t border-[var(--sidebar-border)] pt-2">
      <SidebarMenu>
        <SidebarMenuItem>
          <DropdownMenu>
            <DropdownMenuTrigger asChild>
              <SidebarMenuButton
                type="button"
                size="lg"
                data-collapsed={collapsed}
                className="px-1.5 group-data-[collapsible=icon]:mx-auto group-data-[collapsible=icon]:size-10!"
              >
                <Avatar className="size-[30px] shrink-0">
                  <AvatarFallback className="bg-[var(--nw-avatar-bg)] text-xs font-semibold text-[var(--nw-type-accent)]">
                    {name.slice(0, 1).toUpperCase()}
                  </AvatarFallback>
                </Avatar>
                {!collapsed && (
                  <span className="flex min-w-0 flex-col">
                    <span className="truncate text-sm font-medium text-foreground">{name}</span>
                    <span className="truncate text-xs text-muted-foreground">
                      {roleLabel[user.role]}
                    </span>
                  </span>
                )}
              </SidebarMenuButton>
            </DropdownMenuTrigger>
            <DropdownMenuContent side="top" align="start" sideOffset={8} className="min-w-40">
              {switchTo && (
                <DropdownMenuItem onSelect={() => navigate(switchTo.path)}>
                  <Repeat className="size-4" />
                  {switchTo.label}
                </DropdownMenuItem>
              )}
              <AnimateIcon animateOnHover asChild>
                <DropdownMenuItem onSelect={signOut}>
                  <LogOut size={16} />
                  退出登录
                </DropdownMenuItem>
              </AnimateIcon>
            </DropdownMenuContent>
          </DropdownMenu>
        </SidebarMenuItem>
      </SidebarMenu>
    </div>
  );
}
