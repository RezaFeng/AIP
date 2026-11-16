import { Avatar, Dropdown, type MenuProps } from 'antd';
import { LogOut, Repeat } from 'lucide-react';
import { useNavigate } from 'react-router';
import { displayName, useCurrentUser, useSignOut } from '@/features/auth/useCurrentUser';
import styles from './AccountMenu.module.css';

export interface ShellSwitch {
  label: string;
  path: string;
}

interface Props {
  collapsed: boolean;
  switchTo?: ShellSwitch;
}

const roleLabel = { admin: '平台管理员', user: '普通用户' } as const;

export function AccountMenu({ collapsed, switchTo }: Props) {
  const navigate = useNavigate();
  const signOut = useSignOut();
  const { data: user } = useCurrentUser();
  if (!user) return null;

  const name = displayName(user);
  const items: MenuProps['items'] = [
    ...(switchTo
      ? [
          {
            key: 'switch',
            icon: <Repeat size={16} />,
            label: switchTo.label,
            onClick: () => navigate(switchTo.path),
          },
        ]
      : []),
    { key: 'logout', icon: <LogOut size={16} />, label: '退出登录', onClick: signOut },
  ];

  return (
    <Dropdown menu={{ items }} trigger={['click']} placement="topLeft">
      <button type="button" className={styles.account} data-collapsed={collapsed}>
        <Avatar size={30} className={styles.avatar}>
          {name.slice(0, 1).toUpperCase()}
        </Avatar>
        {!collapsed && (
          <span className={styles.info}>
            <span className={styles.name}>{name}</span>
            <span className={styles.role}>{roleLabel[user.role]}</span>
          </span>
        )}
      </button>
    </Dropdown>
  );
}
