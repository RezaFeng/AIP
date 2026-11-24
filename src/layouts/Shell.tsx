import { Menu as MenuIcon } from 'lucide-react';
import { useState, type CSSProperties, type ReactNode } from 'react';
import { Outlet, useLocation } from 'react-router';
import { breakpoints } from '@/app/breakpoints';
import { BrandMark } from '@/components/BrandMark';
import { Button } from '@/components/ui/button';
import { Sheet, SheetContent, SheetTitle } from '@/components/ui/sheet';
import { Sidebar, SidebarInset, SidebarProvider } from '@/components/ui/sidebar';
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

/** 应用外壳：桌面端基于官方 Animate UI Base UI Sidebar 原语驱动折叠与悬停高亮滑移，移动端为顶栏 + 抽屉导航。 */
export function Shell(props: Props) {
  const isTabletUp = useMinWidth(breakpoints.tablet);
  const { navCollapsed, setNavCollapsed, toggleNav } = useUiStore();

  if (!isTabletUp) {
    return (
      <div className="flex h-dvh w-full flex-col overflow-hidden bg-background">
        <MobileHeader {...props} />
        <main className="min-w-0 flex-1 overflow-auto bg-background">
          <Outlet />
        </main>
      </div>
    );
  }

  return (
    <SidebarProvider
      open={!navCollapsed}
      onOpenChange={(open) => setNavCollapsed(!open)}
      style={
        {
          '--sidebar-width': `${props.navWidth}px`,
          '--sidebar-width-icon': `${COLLAPSED_NAV_WIDTH}px`,
        } as CSSProperties
      }
    >
      <Sidebar collapsible="icon">
        <SideNav {...props} collapsed={navCollapsed} onToggle={toggleNav} />
      </Sidebar>
      <SidebarInset>
        <Outlet />
      </SidebarInset>
    </SidebarProvider>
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
