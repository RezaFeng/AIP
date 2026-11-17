import { Button, Menu, Tooltip } from 'antd';
import { ArrowLeftRight, PanelLeftClose, PanelLeftOpen } from 'lucide-react';
import type { ReactNode } from 'react';
import { Link, useLocation } from 'react-router';
import { BrandMark } from '@/components/BrandMark';
import { AccountMenu, type ShellSwitch } from './AccountMenu';
import type { NavItem } from './navigation';
import { useUiStore } from './uiStore';
import styles from './SideNav.module.css';

interface Props {
  items: NavItem[];
  collapsed: boolean;
  /** 不传时不显示折叠按钮（如移动端抽屉）。 */
  onToggle?: () => void;
  badge?: ReactNode;
  switchTo?: ShellSwitch;
  width: number;
}

export const COLLAPSED_NAV_WIDTH = 64;

export function SideNav({ items, collapsed, onToggle, badge, switchTo, width }: Props) {
  const { pathname } = useLocation();
  const selected = items.find((item) => pathname.startsWith(item.path))?.path;
  const { conversationsHidden, toggleConversations } = useUiStore();

  return (
    <nav className={styles.nav} style={{ width: collapsed ? COLLAPSED_NAV_WIDTH : width }}>
      <div className={styles.brand} data-collapsed={collapsed}>
        <BrandMark size={collapsed ? 24 : 30} />
        {!collapsed && <span className={styles.product}>南枢</span>}
      </div>

      {badge && !collapsed && <div className={styles.badge}>{badge}</div>}

      <Menu
        mode="inline"
        inlineCollapsed={collapsed}
        selectedKeys={selected ? [selected] : []}
        items={items.map(({ path, label, icon: Icon, hasConversations }) => ({
          key: path,
          icon: <Icon size={19} />,
          label: (
            <span className={styles.label}>
              <Link to={path}>{label}</Link>
              {hasConversations && path === selected && (
                <Tooltip title={conversationsHidden ? '展开会话列表' : '收起会话列表'}>
                  <Button
                    type="text"
                    size="small"
                    icon={<ArrowLeftRight size={14} />}
                    className={styles.panelToggle}
                    aria-label={conversationsHidden ? '展开会话列表' : '收起会话列表'}
                    aria-pressed={!conversationsHidden}
                    onClick={toggleConversations}
                  />
                </Tooltip>
              )}
            </span>
          ),
        }))}
      />

      <div className={styles.spacer} />

      {onToggle && (
        <Button
          type="text"
          className={styles.toggle}
          data-collapsed={collapsed}
          icon={collapsed ? <PanelLeftOpen size={18} /> : <PanelLeftClose size={18} />}
          onClick={onToggle}
          aria-label={collapsed ? '展开菜单' : '收起菜单'}
        />
      )}
      <AccountMenu collapsed={collapsed} switchTo={switchTo} />
    </nav>
  );
}
