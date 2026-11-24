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
import { displayName, useCurrentUser, useSignOut } from '@/features/auth/useCurrentUser';
import { cn } from '@/lib/utils';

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
      <DropdownMenu>
        <DropdownMenuTrigger asChild>
          <button
            type="button"
            data-collapsed={collapsed}
            className={cn(
              'flex w-full cursor-pointer items-center gap-3 rounded-md px-1.5 py-1.5 text-start transition-colors hover:bg-accent focus-visible:ring-2 focus-visible:ring-ring focus-visible:outline-none',
              collapsed && 'justify-center px-0',
            )}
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
          </button>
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
    </div>
  );
}
