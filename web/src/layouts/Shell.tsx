import { useEffect, useRef, type CSSProperties } from 'react';
import { Outlet, useLocation, useNavigate } from 'react-router';
import { BrandMark } from '@/components/BrandMark';
import {
  Sidebar,
  SidebarInset,
  SidebarProvider,
  SidebarRail,
  SidebarTrigger,
  useSidebar,
} from '@/components/ui/sidebar';
import { useTenantContextSync } from '@/features/auth/useCurrentUser';
import { MessageCenterButton } from '@/features/messages/MessageCenterButton';
import {
  buildMessageCenterPath,
  useMessageCenterStore,
} from '@/features/messages/messageCenterStore';
import { useTouchHorizontalSwipe } from '@/hooks/useTouchHorizontalSwipe';
import type { ShellSwitch } from './AccountMenu';
import type { NavItem } from './navigation';
import { SideNav } from './SideNav';
import { useUiStore } from './uiStore';

interface Props {
  items: NavItem[];
  navWidth: number;
  switchTo?: ShellSwitch;
}

/** 应用外壳：基于官方 Animate UI Base UI Sidebar 原语驱动桌面折叠与移动端抽屉导航。 */
export function Shell(props: Props) {
  useTenantContextSync();
  const navigate = useNavigate();
  const navCollapsed = useUiStore((s) => s.navCollapsed);
  const setNavCollapsed = useUiStore((s) => s.setNavCollapsed);
  const pendingTarget = useMessageCenterStore((s) => s.pendingTarget);
  const consumeTarget = useMessageCenterStore((s) => s.consumeTarget);

  useEffect(() => {
    if (!pendingTarget) return;
    consumeTarget();
    void navigate(buildMessageCenterPath(pendingTarget));
  }, [pendingTarget, consumeTarget, navigate]);

  return (
    <SidebarProvider
      open={!navCollapsed}
      onOpenChange={(open) => setNavCollapsed(!open)}
      style={{ '--sidebar-width': `${props.navWidth}px` } as CSSProperties}
    >
      <ShellContent {...props} />
    </SidebarProvider>
  );
}

function ShellContent(props: Props) {
  const { isMobile, openMobile, setOpenMobile } = useSidebar();
  const { pathname } = useLocation();
  const navCollapsed = useUiStore((s) => s.navCollapsed);
  const toggleNav = useUiStore((s) => s.toggleNav);

  const swipeHandlers = useTouchHorizontalSwipe({
    enabled: isMobile && !openMobile && !pathname.startsWith('/chat'),
    onSwipeRight: () => setOpenMobile(true),
  });

  return (
    <>
      <Sidebar collapsible="icon">
        <SideNav {...props} collapsed={navCollapsed} onToggle={toggleNav} />
        <SidebarRail />
      </Sidebar>
      <SidebarInset className="touch-pan-y" {...swipeHandlers}>
        <MobileHeader />
        <Outlet />
      </SidebarInset>
    </>
  );
}

function MobileHeader() {
  const { setOpenMobile } = useSidebar();
  const { pathname } = useLocation();
  const prevPathRef = useRef(pathname);

  useEffect(() => {
    if (pathname === prevPathRef.current) return;
    prevPathRef.current = pathname;
    setOpenMobile(false);
  }, [pathname, setOpenMobile]);

  return (
    <header className="flex h-14 shrink-0 items-center gap-2 border-b border-sidebar-border bg-sidebar px-3 md:hidden">
      <SidebarTrigger aria-label="打开菜单" />
      <BrandMark size={24} />
      <span className="text-base font-bold text-foreground">元贝</span>
      <MessageCenterButton tooltipSide="bottom" className="ml-auto" />
    </header>
  );
}
