import { Building2, Ellipsis, KeyRound, LogOut, Power, Trash2, Users } from 'lucide-react';
import { userApi, type ManagedUser } from '@/api/users';
import { confirmDialog } from '@/components/ConfirmDialog';
import { EmptyState } from '@/components/EmptyState';
import { MemberAvatar } from '@/components/EntityAvatar';
import { InfoPanel } from '@/components/InfoPanel';
import { ResponsiveTable, type ResponsiveColumn } from '@/components/ResponsiveTable';
import { Badge } from '@/components/ui/badge';
import { Button } from '@/components/ui/button';
import {
  DropdownMenu,
  DropdownMenuContent,
  DropdownMenuItem,
  DropdownMenuSeparator,
  DropdownMenuTrigger,
} from '@/components/ui/dropdown-menu';
import { useAction } from '@/hooks/useAction';
import { formatTime } from '@/utils/format';
import { useRefreshUserAdmin } from '../queries';
import {
  ROLE_BADGE_CLASSES,
  ROLE_LABELS,
  STATUS_BADGE_CLASSES,
  userDisplayLabel,
} from '../validation';

interface Props {
  users: ManagedUser[];
  total: number;
  page: number;
  pageSize: number;
  loading: boolean;
  hasFilters: boolean;
  currentUserId?: number;
  onPageChange: (page: number, pageSize: number) => void;
  onResetFilters: () => void;
  onEdit: (user: ManagedUser) => void;
  onResetPassword: (user: ManagedUser) => void;
  onJoinTenant: (user: ManagedUser) => void;
}

export function UserTable({
  users,
  total,
  page,
  pageSize,
  loading,
  hasFilters,
  currentUserId,
  onPageChange,
  onResetFilters,
  onEdit,
  onResetPassword,
  onJoinTenant,
}: Props) {
  const refresh = useRefreshUserAdmin();
  const { run, pending } = useAction(() => refresh(false));

  const confirmToggleStatus = (user: ManagedUser) => {
    const enabled = user.status === 1;
    if (!enabled) {
      void run(() => userApi.update(user, { status: 1 }), '用户已启用');
      return;
    }
    void confirmDialog({
      title: `停用 ${userDisplayLabel(user)}？`,
      description: (
        <div className="flex flex-col gap-3">
          <p>停用后，该用户将立即被强制下线且无法继续登录。</p>
          <InfoPanel
            items={[
              { label: '用户名', value: user.username ?? '—' },
              { label: '平台角色', value: ROLE_LABELS[user.role] },
            ]}
          />
        </div>
      ),
      confirmText: '停用',
      destructive: true,
      onConfirm: () => run(() => userApi.update(user, { status: 0 }), '用户已停用'),
    });
  };

  const confirmRevokeSessions = (user: ManagedUser) => {
    void confirmDialog({
      title: `强制下线 ${userDisplayLabel(user)}？`,
      description: '将清除该用户在所有设备上的登录状态，需重新输入密码登录。',
      confirmText: '强制下线',
      destructive: true,
      onConfirm: () => run(() => userApi.revokeSessions(user.id), '已强制下线'),
    });
  };

  const confirmDelete = (user: ManagedUser) => {
    void confirmDialog({
      title: `删除 ${userDisplayLabel(user)}？`,
      description: (
        <div className="flex flex-col gap-3">
          <p>删除后该账号无法恢复，且其全部登录状态将立即失效。</p>
          <InfoPanel
            items={[
              { label: '用户名', value: user.username ?? '—' },
              { label: '邮箱', value: user.mail || '—' },
              { label: '平台角色', value: ROLE_LABELS[user.role] },
            ]}
          />
        </div>
      ),
      confirmText: '删除',
      destructive: true,
      onConfirm: () => run(() => userApi.remove(user), '用户已删除'),
    });
  };

  const columns: ResponsiveColumn<ManagedUser>[] = [
    {
      key: 'user',
      title: '用户',
      render: (_, user) => <UserIdentityCell user={user} isSelf={user.id === currentUserId} />,
    },
    {
      key: 'mail',
      title: '邮箱',
      className: 'text-sm text-muted-foreground',
      render: (_, user) => user.mail || '—',
    },
    {
      key: 'role',
      title: '平台角色',
      render: (_, user) => (
        <Badge variant="outline" className={ROLE_BADGE_CLASSES[user.role]}>
          {ROLE_LABELS[user.role]}
        </Badge>
      ),
    },
    {
      key: 'status',
      title: '状态',
      render: (_, user) => (
        <Badge
          variant="outline"
          className={
            user.status === 1 ? STATUS_BADGE_CLASSES.active : STATUS_BADGE_CLASSES.disabled
          }
        >
          {user.status === 1 ? '已启用' : '已停用'}
        </Badge>
      ),
    },
    {
      key: 'last_login_at',
      title: '最近登录',
      className: 'text-sm text-muted-foreground',
      render: (_, user) => (user.last_login_at ? formatTime(user.last_login_at) : '从未登录'),
    },
    {
      key: 'created_at',
      title: '创建时间',
      className: 'text-sm text-muted-foreground',
      render: (_, user) => formatTime(user.created_at),
    },
    {
      key: 'actions',
      title: '操作',
      width: 124,
      className: 'text-right',
      render: (_, user) => {
        const isSelf = user.id === currentUserId;
        const enabled = user.status === 1;
        return (
          <div className="flex items-center justify-end gap-1">
            <Button
              type="button"
              variant="ghost"
              size="sm"
              disabled={pending}
              onClick={() => onEdit(user)}
            >
              编辑
            </Button>
            <DropdownMenu>
              <DropdownMenuTrigger
                render={
                  <Button
                    type="button"
                    variant="ghost"
                    size="icon-sm"
                    disabled={pending}
                    aria-label={`更多操作：${userDisplayLabel(user)}`}
                  />
                }
              >
                <Ellipsis className="size-4" />
              </DropdownMenuTrigger>
              <DropdownMenuContent align="end">
                <DropdownMenuItem onClick={() => onJoinTenant(user)}>
                  <Building2 className="size-4" />
                  加入当前单位
                </DropdownMenuItem>
                <DropdownMenuItem onClick={() => onResetPassword(user)}>
                  <KeyRound className="size-4" />
                  重置密码
                </DropdownMenuItem>
                <DropdownMenuItem onClick={() => confirmToggleStatus(user)}>
                  <Power className="size-4" />
                  {enabled ? '停用账号' : '启用账号'}
                </DropdownMenuItem>
                <DropdownMenuItem onClick={() => confirmRevokeSessions(user)}>
                  <LogOut className="size-4" />
                  强制下线
                </DropdownMenuItem>
                <DropdownMenuSeparator />
                <DropdownMenuItem
                  variant="destructive"
                  disabled={isSelf}
                  onClick={() => confirmDelete(user)}
                >
                  <Trash2 className="size-4" />
                  删除
                </DropdownMenuItem>
              </DropdownMenuContent>
            </DropdownMenu>
          </div>
        );
      },
    },
  ];

  return (
    <ResponsiveTable
      columns={columns}
      dataSource={users}
      rowKey="id"
      loading={loading}
      summary={`共 ${total} 位用户`}
      pagination={{
        current: page,
        pageSize,
        total,
        onChange: onPageChange,
        showSizeChanger: true,
      }}
      emptyState={
        <EmptyState
          compact
          icon={<Users className="size-6" />}
          title={hasFilters ? '没有匹配的用户' : '暂无用户'}
          action={
            hasFilters ? (
              <Button type="button" variant="outline" size="sm" onClick={onResetFilters}>
                重置筛选
              </Button>
            ) : undefined
          }
        />
      }
    />
  );
}

function UserIdentityCell({ user, isSelf }: { user: ManagedUser; isSelf: boolean }) {
  const label = userDisplayLabel(user);

  return (
    <div className="flex items-center gap-3">
      <MemberAvatar name={label} kind="human" size="sm" />
      <div className="min-w-0">
        <div className="flex flex-wrap items-center gap-1.5">
          <span className="truncate text-sm font-medium text-foreground">{label}</span>
          {isSelf && (
            <Badge variant="secondary" className="font-normal">
              当前账号
            </Badge>
          )}
        </div>
        {user.username && (
          <div className="truncate font-mono text-xs text-muted-foreground">@{user.username}</div>
        )}
      </div>
    </div>
  );
}
