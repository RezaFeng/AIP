import { AnimateIcon } from '@animate-ui/react/icons';
import * as Sidebar from '@animate-ui/react/primitives/sidebar';
import {
  blur,
  ReducedMotionConfig,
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
import { Button } from '@/components/ui/button';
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

  const navBody = (
    <nav
      aria-label="主导航"
      className="flex h-full flex-col gap-3 overflow-hidden bg-[var(--sidebar)] px-2 pt-6 pb-4"
    >
      <div
        data-collapsed={collapsed}
        className={cn('flex min-h-8 items-center gap-2 px-1', collapsed && 'justify-center px-0')}
      >
        <BrandMark size={collapsed ? 24 : 30} />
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

      <ul className="flex flex-col gap-1.5">
        {items.map(({ path, label, icon: Icon, hasConversations }) => {
          const isSelected = path === selected;
          const showPanelToggle = Boolean(hasConversations && isSelected && !collapsed);

          const link = (
            <AnimateIcon animateOnHover asChild>
              <Link
                to={path}
                data-sidebar="menu-button"
                data-active={isSelected ? 'true' : undefined}
                aria-current={isSelected ? 'page' : undefined}
                className={cn(
                  'relative z-10 flex h-full min-w-0 flex-1 items-center gap-3 rounded-md px-3 text-sm transition-colors focus-visible:ring-2 focus-visible:ring-ring focus-visible:outline-none',
                  collapsed && 'justify-center px-0',
                  isSelected
                    ? 'bg-[var(--sidebar-accent)] font-semibold text-[var(--sidebar-accent-foreground)]'
                    : 'text-[var(--sidebar-foreground)] hover:bg-accent hover:text-foreground',
                )}
              >
                <Icon size={19} className="shrink-0" />
                {!collapsed && <span className="truncate">{label}</span>}
              </Link>
            </AnimateIcon>
          );

          return (
            <li key={path} className="relative flex h-10 items-center rounded-md">
              {collapsed ? (
                <Tooltip side="right">
                  <TooltipTrigger asChild>{link}</TooltipTrigger>
                  <TooltipContent>{label}</TooltipContent>
                </Tooltip>
              ) : (
                link
              )}
              {showPanelToggle && (
                <Tooltip side="right">
                  <TooltipTrigger asChild>
                    <Button
                      type="button"
                      variant="ghost"
                      size="icon-xs"
                      className="relative z-10 mr-1.5 text-muted-foreground hover:text-foreground"
                      aria-label={conversationsHidden ? '展开会话列表' : '收起会话列表'}
                      aria-pressed={!conversationsHidden}
                      onClick={toggleConversations}
                    >
                      <ArrowLeftRight size={14} />
                    </Button>
                  </TooltipTrigger>
                  <TooltipContent>
                    {conversationsHidden ? '展开会话列表' : '收起会话列表'}
                  </TooltipContent>
                </Tooltip>
              )}
            </li>
          );
        })}
      </ul>

      <div className="flex-1" />

      {onToggle && (
        <AnimateIcon animateOnHover asChild>
          <Button
            type="button"
            variant="ghost"
            size="icon-sm"
            data-collapsed={collapsed}
            className={cn(
              'text-muted-foreground hover:text-foreground',
              collapsed ? 'self-center' : 'self-end',
            )}
            onClick={onToggle}
            aria-label={collapsed ? '展开菜单' : '收起菜单'}
          >
            <Sidebar.TriggerIcon
              open={<PanelLeftClose size={18} />}
              closed={<PanelLeftOpen size={18} />}
            />
          </Button>
        </AnimateIcon>
      )}

      <AccountMenu collapsed={collapsed} switchTo={switchTo} />
    </nav>
  );

  return (
    <ReducedMotionConfig>
      {onToggle ? (
        <Sidebar.Highlight className="flex h-full min-h-0 flex-1 flex-col">
          {navBody}
        </Sidebar.Highlight>
      ) : (
        navBody
      )}
    </ReducedMotionConfig>
  );
}
