import * as SidebarPrimitive from '@animate-ui/react/primitives/sidebar';
import { Link, matchPath, useLocation } from 'react-router';
import { PanelLeftClose } from '@/components/animate-ui/icons/panel-left-close';
import { PanelLeftOpen } from '@/components/animate-ui/icons/panel-left-open';
import { BrandMark } from '@/components/BrandMark';
import {
  SidebarContent,
  SidebarFooter,
  SidebarGroup,
  SidebarGroupContent,
  SidebarHeader,
  SidebarMenu,
  SidebarMenuButton,
  SidebarMenuItem,
  SidebarSeparator,
  SidebarTrigger,
  useSidebar,
} from '@/components/ui/sidebar';
import { useSpaces } from '@/features/chat/collab/queries';
import { AccountMenu, type ShellSwitch } from './AccountMenu';
import { DesktopNotifyButton } from './DesktopNotifyControl';
import type { NavItem } from './navigation';

interface Props {
  items: NavItem[];
  collapsed: boolean;
  /** 不传时不显示折叠按钮。 */
  onToggle?: () => void;
  switchTo?: ShellSwitch;
}

export function SideNav({ items, collapsed, onToggle, switchTo }: Props) {
  const { pathname } = useLocation();
  const selected = items.find((item) => pathname.startsWith(item.path))?.path;
  const { isMobile } = useSidebar();
  const { data: spaces = [] } = useSpaces(false);
  const activeSpaceId = matchPath('/chat/spaces/:spaceId', pathname)?.params.spaceId;
  const totalSpaceUnread = spaces.reduce(
    (sum, s) => sum + (s.id === activeSpaceId ? 0 : (s.unread_count ?? 0)),
    0,
  );

  return (
    <>
      <SidebarHeader>
        <div
          data-sidebar="menu-button"
          className="flex h-12 w-full items-center gap-2 overflow-hidden rounded-md p-2 transition-[width,height,padding] motion-reduce:transition-none group-data-[collapsible=icon]:size-8 group-data-[collapsible=icon]:p-0"
        >
          <div className="flex size-8 shrink-0 items-center justify-center">
            <BrandMark size={26} />
          </div>
          <span className="truncate text-base font-bold text-foreground">元贝</span>
        </div>
      </SidebarHeader>

      <SidebarContent>
        <SidebarGroup>
          <SidebarGroupContent>
            <SidebarMenu>
              {items.map(({ path, label, icon: Icon, hasConversations }) => {
                const isSelected = path === selected;
                const showUnreadBadge = Boolean(
                  hasConversations && !isSelected && totalSpaceUnread > 0,
                );

                return (
                  <SidebarMenuItem key={path}>
                    <SidebarMenuButton
                      render={<Link to={path} />}
                      isActive={isSelected}
                      tooltip={label}
                    >
                      <Icon />
                      <span>{label}</span>
                      {showUnreadBadge && (
                        <span
                          data-nav-unread
                          className="ml-auto inline-flex h-4.5 min-w-4.5 shrink-0 items-center justify-center rounded-full bg-[var(--nw-error)] px-1.5 text-[11px] leading-none font-semibold text-primary-foreground tabular-nums group-data-[collapsible=icon]:hidden"
                        >
                          {totalSpaceUnread >= 100 ? '99+' : totalSpaceUnread}
                        </span>
                      )}
                    </SidebarMenuButton>
                  </SidebarMenuItem>
                );
              })}
            </SidebarMenu>
          </SidebarGroupContent>
        </SidebarGroup>
      </SidebarContent>

      <SidebarFooter>
        {onToggle && !isMobile && (
          <div className="flex items-center justify-between">
            <SidebarTrigger aria-label={collapsed ? '展开菜单' : '收起菜单'}>
              <SidebarPrimitive.TriggerIcon
                open={<PanelLeftClose size={16} />}
                closed={<PanelLeftOpen size={16} />}
              />
            </SidebarTrigger>
            <DesktopNotifyButton />
          </div>
        )}

        <SidebarSeparator className="mx-0" />
        <AccountMenu switchTo={switchTo} />
      </SidebarFooter>
    </>
  );
}
