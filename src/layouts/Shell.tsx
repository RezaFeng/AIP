import { Button, Drawer, Layout } from 'antd';
import { Menu as MenuIcon } from 'lucide-react';
import { useState, type ReactNode } from 'react';
import { Outlet, useLocation } from 'react-router';
import { breakpoints } from '@/app/breakpoints';
import { BrandMark } from '@/components/BrandMark';
import { useMinWidth } from '@/hooks/useMediaQuery';
import type { ShellSwitch } from './AccountMenu';
import type { NavItem } from './navigation';
import { COLLAPSED_NAV_WIDTH, SideNav } from './SideNav';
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
    <Layout hasSider={isTabletUp} className={styles.shell}>
      {isTabletUp ? (
        <Layout.Sider
          theme="light"
          width={props.navWidth}
          collapsedWidth={COLLAPSED_NAV_WIDTH}
          collapsed={navCollapsed}
          trigger={null}
          className={styles.sider}
        >
          <SideNav {...props} collapsed={navCollapsed} onToggle={toggleNav} />
        </Layout.Sider>
      ) : (
        <MobileHeader {...props} />
      )}
      <Layout.Content className={styles.main}>
        <Outlet />
      </Layout.Content>
    </Layout>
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
        <SideNav {...props} collapsed={false} />
      </Drawer>
    </header>
  );
}
