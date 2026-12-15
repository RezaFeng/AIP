import { Bell, BellOff, LogOut, Repeat } from 'lucide-react';
import { useNavigate } from 'react-router';
import { MemberAvatar } from '@/components/EntityAvatar';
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
  const avatarName = (name || user.username || '我').trim();

  return (
    <SidebarMenu>
      <SidebarMenuItem>
        <DropdownMenu>
          <DropdownMenuTrigger render={<SidebarMenuButton type="button" size="lg" />}>
            <MemberAvatar name={avatarName} kind="human" size="sm" className="size-8 rounded-lg" />
            <span className="grid flex-1 text-left text-sm leading-tight">
              <span className="truncate font-medium text-foreground">{avatarName}</span>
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
