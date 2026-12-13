import { Bell, BellOff, LogOut, Repeat } from 'lucide-react';
import { useNavigate } from 'react-router';
import { Avatar, AvatarFallback } from '@/components/ui/avatar';
import {
  DropdownMenu,
  DropdownMenuContent,
  DropdownMenuItem,
  DropdownMenuTrigger,
} from '@/components/ui/dropdown-menu';
import { SidebarMenu, SidebarMenuButton, SidebarMenuItem } from '@/components/ui/sidebar';
import { displayName, useCurrentUser, useSignOut } from '@/features/auth/useCurrentUser';
import { useDesktopNotifyControl } from './DesktopNotifyControl';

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
  const { data: user } = useCurrentUser();
  const desktopNotify = useDesktopNotifyControl();
  if (!user) return null;

  const name = displayName(user);

  return (
    <SidebarMenu>
      <SidebarMenuItem>
        <DropdownMenu>
          <DropdownMenuTrigger render={<SidebarMenuButton type="button" size="lg" />}>
            <Avatar className="size-8 shrink-0 rounded-lg">
              <AvatarFallback className="rounded-lg bg-[var(--nw-avatar-bg)] text-xs font-semibold text-[var(--nw-type-accent)]">
                {name.slice(0, 1).toUpperCase()}
              </AvatarFallback>
            </Avatar>
            <span className="grid flex-1 text-left text-sm leading-tight">
              <span className="truncate font-medium text-foreground">{name}</span>
              <span className="truncate text-xs text-muted-foreground">{roleLabel[user.role]}</span>
            </span>
          </DropdownMenuTrigger>
          <DropdownMenuContent side="top" align="start" sideOffset={8} className="min-w-44">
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
  );
}
