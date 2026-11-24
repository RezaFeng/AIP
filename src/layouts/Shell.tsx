import {
  ReducedMotionConfig,
  transition as motionTransition,
  useTempoTransition,
} from '@animate-ui/react/utils/motion';
import { Menu as MenuIcon } from 'lucide-react';
import { motion } from 'motion/react';
import { useState, type ReactNode } from 'react';
import { Outlet, useLocation } from 'react-router';
import { breakpoints } from '@/app/breakpoints';
import { BrandMark } from '@/components/BrandMark';
import { Button } from '@/components/ui/button';
import { Sheet, SheetContent, SheetTitle } from '@/components/ui/sheet';
import { useMinWidth } from '@/hooks/useMediaQuery';
import type { ShellSwitch } from './AccountMenu';
import type { NavItem } from './navigation';
import { COLLAPSED_NAV_WIDTH, SideNav } from './SideNav';
import { useUiStore } from './uiStore';

interface Props {
  items: NavItem[];
  navWidth: number;
  badge?: ReactNode;
  switchTo?: ShellSwitch;
}

/** 应用外壳：桌面端为可折叠侧边导航，移动端为顶栏 + 抽屉导航。 */
export function Shell(props: Props) {
  const isTabletUp = useMinWidth(breakpoints.tablet);
  const { navCollapsed, toggleNav } = useUiStore();
  const collapseTransition = useTempoTransition(motionTransition.collapse);

  const content = (
    <main className="min-w-0 flex-1 overflow-auto bg-background">
      <Outlet />
    </main>
  );

  if (!isTabletUp) {
    return (
      <div className="flex h-dvh w-full flex-col overflow-hidden bg-background">
        <MobileHeader {...props} />
        {content}
      </div>
    );
  }

  return (
    <div className="flex h-dvh w-full overflow-hidden bg-background">
      <ReducedMotionConfig>
        <motion.aside
          initial={false}
          animate={{ width: navCollapsed ? COLLAPSED_NAV_WIDTH : props.navWidth }}
          transition={collapseTransition}
          className="h-full shrink-0 overflow-hidden border-r border-[var(--sidebar-border)] bg-[var(--sidebar)]"
        >
          <SideNav {...props} collapsed={navCollapsed} onToggle={toggleNav} />
        </motion.aside>
      </ReducedMotionConfig>
      {content}
    </div>
  );
}

function MobileHeader(props: Props) {
  const [open, setOpen] = useState(false);
  const { pathname } = useLocation();
  const [lastPath, setLastPath] = useState(pathname);
  if (pathname !== lastPath) {
    setLastPath(pathname);
    setOpen(false);
  }

  return (
    <header className="flex h-14 shrink-0 items-center gap-2 border-b border-[var(--sidebar-border)] bg-[var(--sidebar)] px-3">
      <Button
        type="button"
        variant="ghost"
        size="icon"
        onClick={() => setOpen(true)}
        aria-label="打开菜单"
      >
        <MenuIcon className="size-5" />
      </Button>
      <BrandMark size={24} />
      <span className="text-base font-bold text-foreground">南枢</span>
      <Sheet open={open} onOpenChange={setOpen}>
        <SheetContent
          side="left"
          showCloseButton={false}
          aria-describedby={undefined}
          className="gap-0 border-r border-[var(--sidebar-border)] bg-[var(--sidebar)] p-0"
          style={{ width: props.navWidth + 64 }}
        >
          <SheetTitle className="sr-only">导航菜单</SheetTitle>
          <SideNav {...props} collapsed={false} />
        </SheetContent>
      </Sheet>
    </header>
  );
}
