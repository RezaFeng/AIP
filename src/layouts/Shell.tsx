import { Button, Drawer } from 'antd';
import { Menu as MenuIcon } from 'lucide-react';
import { useState, type ReactNode } from 'react';
import { Outlet, useLocation } from 'react-router';
import { breakpoints } from '@/app/breakpoints';
import { BrandMark } from '@/components/BrandMark';
import { useMinWidth } from '@/hooks/useMediaQuery';
import type { ShellSwitch } from './AccountMenu';
import type { NavItem } from './navigation';
import { SideNav } from './SideNav';
import { useUiStore } from './uiStore';
import styles from './Shell.module.css';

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

  return (
    <div className={styles.shell}>
      {isTabletUp ? (
        <SideNav {...props} width={props.navWidth} collapsed={navCollapsed} onToggle={toggleNav} />
      ) : (
        <MobileHeader {...props} />
      )}
      <main className={styles.main}>
        <Outlet />
      </main>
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
    <header className={styles.mobileHeader}>
      <Button
        type="text"
        icon={<MenuIcon size={20} />}
        onClick={() => setOpen(true)}
        aria-label="打开菜单"
      />
      <BrandMark size={24} />
      <span className={styles.product}>南枢</span>
      <Drawer
        open={open}
        onClose={() => setOpen(false)}
        placement="left"
        size={props.navWidth + 64}
        closable={false}
        styles={{ body: { padding: 0 } }}
      >
        <SideNav {...props} width={props.navWidth + 64} collapsed={false} />
      </Drawer>
    </header>
  );
}
