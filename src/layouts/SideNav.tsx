import { AnimateIcon } from '@animate-ui/react/icons';
import * as SidebarPrimitive from '@animate-ui/react/primitives/sidebar';
import {
  blur,
  transition as motionTransition,
  useTempoTransition,
} from '@animate-ui/react/utils/motion';
import { ArrowLeftRight } from 'lucide-react';
import { AnimatePresence, motion } from 'motion/react';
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
  SidebarTrigger,
} from '@/components/ui/sidebar';
import { Tooltip, TooltipContent, TooltipTrigger } from '@/components/ui/tooltip';
import { cn } from '@/lib/utils';
import { AccountMenu, type ShellSwitch } from './AccountMenu';
import type { NavItem } from './navigation';
import { useUiStore } from './uiStore';

interface Props {
  items: NavItem[];
  collapsed: boolean;
  /** 不传时不显示折叠按钮（如移动端抽屉）。 */
  onToggle?: () => void;
  badge?: ReactNode;
  switchTo?: ShellSwitch;
}

export const COLLAPSED_NAV_WIDTH = 64;

export function SideNav({ items, collapsed, onToggle, badge, switchTo }: Props) {
  const { pathname } = useLocation();
  const selected = items.find((item) => pathname.startsWith(item.path))?.path;
  const { conversationsHidden, toggleConversations } = useUiStore();
  const labelTransition = useTempoTransition(motionTransition.collapseLabel);

  return (
    <>
      <SidebarHeader className="gap-3 p-3 pb-2">
        <div
          className={cn(
            'flex h-9 items-center gap-2.5 overflow-hidden px-1.5',
            collapsed && 'justify-center px-0',
          )}
        >
          <BrandMark size={26} />
          <AnimatePresence initial={false}>
            {!collapsed && (
              <motion.span
                key="brand-name"
                initial={{ opacity: 0, filter: blur.icon }}
                animate={{ opacity: 1, filter: 'blur(0px)' }}
                exit={{ opacity: 0, filter: blur.icon }}
                transition={labelTransition}
                className="text-base font-bold whitespace-nowrap text-foreground"
              >
                南枢
              </motion.span>
            )}
          </AnimatePresence>
        </div>

        {badge && !collapsed && <div className="px-1">{badge}</div>}
      </SidebarHeader>

      <SidebarContent>
        <SidebarGroup className="px-2.5 py-1">
          <SidebarGroupContent>
            <SidebarMenu>
              {items.map(({ path, label, icon: Icon, hasConversations }) => {
                const isSelected = path === selected;
                const showPanelToggle = Boolean(hasConversations && isSelected && !collapsed);

                return (
                  <SidebarMenuItem key={path}>
                    <SidebarMenuButton
                      render={<Link to={path} />}
                      isActive={isSelected}
                      tooltip={label}
                      className="group-data-[collapsible=icon]:mx-auto group-data-[collapsible=icon]:size-10!"
                    >
                      <Icon size={18} />
                      <span>{label}</span>
                    </SidebarMenuButton>
                    {showPanelToggle && (
                      <Tooltip side="right" sideOffset={8}>
                        <TooltipTrigger asChild>
                          <SidebarMenuAction
                            type="button"
                            aria-label={conversationsHidden ? '展开会话列表' : '收起会话列表'}
                            aria-pressed={!conversationsHidden}
                            onClick={toggleConversations}
                          >
                            <ArrowLeftRight />
                          </SidebarMenuAction>
                        </TooltipTrigger>
                        <TooltipContent>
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

      <SidebarFooter className="gap-2 p-2.5 pt-1">
        {onToggle && (
          <div className={cn('flex', collapsed ? 'justify-center' : 'justify-end')}>
            <AnimateIcon animateOnHover asChild>
              <SidebarTrigger aria-label={collapsed ? '展开菜单' : '收起菜单'}>
                <SidebarPrimitive.TriggerIcon
                  open={<PanelLeftClose size={18} />}
                  closed={<PanelLeftOpen size={18} />}
                />
              </SidebarTrigger>
            </AnimateIcon>
          </div>
        )}

        <AccountMenu collapsed={collapsed} switchTo={switchTo} />
      </SidebarFooter>
    </>
  );
}
