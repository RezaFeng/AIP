import * as SidebarPrimitive from '@animate-ui/react/primitives/sidebar';
import { useQuery } from '@tanstack/react-query';
import { ChevronLeft, ChevronRight } from 'lucide-react';
import { Link, matchPath, useLocation } from 'react-router';
import { fetchSpaceList, spaceListKey } from '@/api/spaceSummary';
import { breakpoints } from '@/app/breakpoints';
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
import { Tooltip, TooltipContent, TooltipTrigger } from '@/components/ui/tooltip';
import { MessageCenterButton } from '@/features/messages/MessageCenterButton';
import { useMinWidth } from '@/hooks/useMediaQuery';
import { AccountMenu, type ShellSwitch } from './AccountMenu';
import type { NavItem } from './navigation';
import { useUiStore } from './uiStore';

interface Props {
  items: NavItem[];
  collapsed: boolean;
  /** 不传时不显示折叠按钮。 */
  onToggle?: () => void;
  switchTo?: ShellSwitch;
}

export function SideNav({ items, collapsed, onToggle, switchTo }: Props) {
  const { pathname } = useLocation();
  const activeItem = items.find((item) => pathname.startsWith(item.path));
  const selected = activeItem?.path;
  const { isMobile } = useSidebar();
  const isLaptopUp = useMinWidth(breakpoints.laptop);
  const conversationsHidden = useUiStore((s) => s.conversationsHidden);
  const toggleConversations = useUiStore((s) => s.toggleConversations);
  const showConversationsToggle = Boolean(activeItem?.hasConversations && isLaptopUp && !isMobile);
  const activeSpaceId = matchPath('/chat/spaces/:spaceId', pathname)?.params.spaceId;
  const { data: totalSpaceUnread = 0 } = useQuery({
    queryKey: spaceListKey(false),
    queryFn: ({ signal }) => fetchSpaceList(false, signal),
    select: (spaces) =>
      spaces.reduce((sum, s) => sum + (s.id === activeSpaceId ? 0 : (s.unread_count ?? 0)), 0),
  });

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
          <div className="flex items-center justify-between group-data-[collapsible=icon]:flex-col group-data-[collapsible=icon]:items-center group-data-[collapsible=icon]:gap-1">
            <SidebarTrigger aria-label={collapsed ? '展开菜单' : '收起菜单'}>
              <SidebarPrimitive.TriggerIcon
                open={<PanelLeftClose size={16} />}
                closed={<PanelLeftOpen size={16} />}
              />
            </SidebarTrigger>
            <MessageCenterButton tooltipSide="right" />
          </div>
        )}

        <SidebarSeparator className="mx-0" />
        <AccountMenu switchTo={switchTo} />
      </SidebarFooter>

      {showConversationsToggle && (
        <Tooltip>
          <TooltipTrigger
            render={
              <button
                type="button"
                data-slot="conversations-edge-toggle"
                aria-label={conversationsHidden ? '展开会话列表' : '收起会话列表'}
                aria-expanded={!conversationsHidden}
                onPointerDown={(e) => e.stopPropagation()}
                onClick={(e) => {
                  e.stopPropagation();
                  toggleConversations();
                }}
                className="absolute top-1/2 right-0 z-30 inline-flex size-6 translate-x-1/2 -translate-y-1/2 cursor-pointer items-center justify-center rounded-full border border-border bg-card text-muted-foreground shadow-sm transition-colors hover:border-[var(--nw-primary-border)] hover:bg-[var(--nw-primary-subtle)] hover:text-[var(--nw-type-accent)] focus-visible:ring-2 focus-visible:ring-ring focus-visible:outline-none"
              />
            }
          >
            {conversationsHidden ? (
              <ChevronRight className="size-3.5" aria-hidden="true" />
            ) : (
              <ChevronLeft className="size-3.5" aria-hidden="true" />
            )}
          </TooltipTrigger>
          <TooltipContent side="right" sideOffset={8}>
            {conversationsHidden ? '展开会话列表' : '收起会话列表'}
          </TooltipContent>
        </Tooltip>
      )}
    </>
  );
}
