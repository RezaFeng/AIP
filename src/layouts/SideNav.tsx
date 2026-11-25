import * as SidebarPrimitive from '@animate-ui/react/primitives/sidebar';
import { ArrowLeftRight } from 'lucide-react';
import type { ReactNode } from 'react';
import { Link, useLocation } from 'react-router';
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
  SidebarMenuAction,
  SidebarMenuButton,
  SidebarMenuItem,
  SidebarSeparator,
  SidebarTrigger,
  useSidebar,
} from '@/components/ui/sidebar';
import { Tooltip, TooltipContent, TooltipTrigger } from '@/components/ui/tooltip';
import { AccountMenu, type ShellSwitch } from './AccountMenu';
import type { NavItem } from './navigation';
import { useUiStore } from './uiStore';

interface Props {
  items: NavItem[];
  collapsed: boolean;
  /** 不传时不显示折叠按钮。 */
  onToggle?: () => void;
  badge?: ReactNode;
  switchTo?: ShellSwitch;
}

export function SideNav({ items, collapsed, onToggle, badge, switchTo }: Props) {
  const { pathname } = useLocation();
  const selected = items.find((item) => pathname.startsWith(item.path))?.path;
  const { isMobile } = useSidebar();
  const conversationsHidden = useUiStore((s) => s.conversationsHidden);
  const toggleConversations = useUiStore((s) => s.toggleConversations);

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
          <span className="truncate text-base font-bold text-foreground">南枢</span>
        </div>

        {badge && (
          <div data-sidebar="badge" className="px-2 group-data-[collapsible=icon]:hidden">
            {badge}
          </div>
        )}
      </SidebarHeader>

      <SidebarContent>
        <SidebarGroup>
          <SidebarGroupContent>
            <SidebarMenu>
              {items.map(({ path, label, icon: Icon, hasConversations }) => {
                const isSelected = path === selected;
                const showPanelToggle = Boolean(hasConversations && isSelected);

                return (
                  <SidebarMenuItem key={path}>
                    <SidebarMenuButton
                      render={<Link to={path} />}
                      isActive={isSelected}
                      tooltip={label}
                    >
                      <Icon />
                      <span>{label}</span>
                    </SidebarMenuButton>
                    {showPanelToggle && (
                      <Tooltip>
                        <TooltipTrigger
                          render={
                            <SidebarMenuAction
                              type="button"
                              aria-label={conversationsHidden ? '展开会话列表' : '收起会话列表'}
                              aria-pressed={!conversationsHidden}
                              onClick={toggleConversations}
                            />
                          }
                        >
                          <ArrowLeftRight />
                        </TooltipTrigger>
                        <TooltipContent side="right" sideOffset={8}>
                          {conversationsHidden ? '展开会话列表' : '收起会话列表'}
                        </TooltipContent>
                      </Tooltip>
                    )}
                  </SidebarMenuItem>
                );
              })}
            </SidebarMenu>
          </SidebarGroupContent>
        </SidebarGroup>
      </SidebarContent>

      <SidebarFooter>
        {onToggle && !isMobile && (
          <div className="flex">
            <SidebarTrigger aria-label={collapsed ? '展开菜单' : '收起菜单'}>
              <SidebarPrimitive.TriggerIcon
                open={<PanelLeftClose size={16} />}
                closed={<PanelLeftOpen size={16} />}
              />
            </SidebarTrigger>
          </div>
        )}

        <SidebarSeparator className="mx-0" />
        <AccountMenu switchTo={switchTo} />
      </SidebarFooter>
    </>
  );
}
