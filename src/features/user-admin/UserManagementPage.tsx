import { Plus } from 'lucide-react';
import { useEffect, useState } from 'react';
import type { ManagedUser, UserRole } from '@/api/users';
import { PageFilters, PageHeader, PageShell } from '@/components/PageShell';
import { SearchInput } from '@/components/SearchInput';
import { SegmentedControl } from '@/components/SegmentedControl';
import { Button } from '@/components/ui/button';
import {
  Select,
  SelectContent,
  SelectItem,
  SelectTrigger,
  SelectValue,
} from '@/components/ui/select';
import { useCurrentUser } from '@/features/auth/useCurrentUser';
import { useManagedUsers } from './queries';
import { ResetPasswordDialog } from './ResetPasswordDialog';
import { UserFormDrawer } from './UserFormDrawer';
import { UserTable } from './UserTable';
import { ROLE_LABELS } from './validation';

type RoleFilter = 'all' | UserRole;
type StatusFilter = 'all' | 'active' | 'disabled';

const ROLE_FILTER_OPTIONS: { value: RoleFilter; label: string }[] = [
  { value: 'all', label: '全部角色' },
  { value: 'admin', label: ROLE_LABELS.admin },
  { value: 'user', label: ROLE_LABELS.user },
];

const STATUS_FILTER_OPTIONS: { value: StatusFilter; label: string }[] = [
  { value: 'all', label: '全部' },
  { value: 'active', label: '已启用' },
  { value: 'disabled', label: '已停用' },
];

export function UserManagementPage() {
  const currentUser = useCurrentUser().data;
  const [keyword, setKeyword] = useState('');
  const [debouncedKeyword, setDebouncedKeyword] = useState('');
  const [roleFilter, setRoleFilter] = useState<RoleFilter>('all');
  const [statusFilter, setStatusFilter] = useState<StatusFilter>('all');
  const [page, setPage] = useState(1);
  const [pageSize, setPageSize] = useState(20);

  const [drawerOpen, setDrawerOpen] = useState(false);
  const [editingUser, setEditingUser] = useState<ManagedUser | undefined>();
  const [drawerKey, setDrawerKey] = useState(0);
  const [resetUser, setResetUser] = useState<ManagedUser | null>(null);

  useEffect(() => {
    const timer = window.setTimeout(() => {
      setDebouncedKeyword(keyword);
      setPage(1);
    }, 250);
    return () => window.clearTimeout(timer);
  }, [keyword]);

  const usersQuery = useManagedUsers({
    q: debouncedKeyword || undefined,
    role: roleFilter === 'all' ? undefined : roleFilter,
    status: statusFilter === 'all' ? undefined : statusFilter === 'active' ? 1 : 0,
    page,
    page_size: pageSize,
  });

  const openCreate = () => {
    setEditingUser(undefined);
    setDrawerKey((k) => k + 1);
    setDrawerOpen(true);
  };

  const openEdit = (user: ManagedUser) => {
    setEditingUser(user);
    setDrawerKey((k) => k + 1);
    setDrawerOpen(true);
  };

  const resetFilters = () => {
    setKeyword('');
    setDebouncedKeyword('');
    setRoleFilter('all');
    setStatusFilter('all');
    setPage(1);
  };

  const hasFilters = Boolean(keyword.trim()) || roleFilter !== 'all' || statusFilter !== 'all';

  return (
    <PageShell>
      <PageHeader
        title="用户管理"
        actions={
          <Button type="button" onClick={openCreate}>
            <Plus className="size-4" />
            添加用户
          </Button>
        }
      />

      <PageFilters>
        <SearchInput
          value={keyword}
          onChange={setKeyword}
          placeholder="搜索用户名、昵称或邮箱"
          className="min-w-[220px] flex-1 sm:max-w-[320px]"
        />

        <Select
          value={roleFilter}
          items={ROLE_FILTER_OPTIONS}
          onValueChange={(val) => {
            if (!val) return;
            setRoleFilter(val as RoleFilter);
            setPage(1);
          }}
        >
          <SelectTrigger size="sm" aria-label="角色筛选" className="w-[136px]">
            <SelectValue />
          </SelectTrigger>
          <SelectContent align="start">
            {ROLE_FILTER_OPTIONS.map((opt) => (
              <SelectItem key={opt.value} value={opt.value}>
                {opt.label}
              </SelectItem>
            ))}
          </SelectContent>
        </Select>

        <SegmentedControl<StatusFilter>
          aria-label="账号状态筛选"
          value={statusFilter}
          options={STATUS_FILTER_OPTIONS}
          onChange={(next) => {
            setStatusFilter(next);
            setPage(1);
          }}
        />
      </PageFilters>

      <UserTable
        users={usersQuery.data?.items ?? []}
        total={usersQuery.data?.total ?? 0}
        page={page}
        pageSize={pageSize}
        loading={usersQuery.isPending}
        hasFilters={hasFilters}
        currentUserId={currentUser?.id}
        onPageChange={(nextPage, nextSize) => {
          setPage(nextPage);
          setPageSize(nextSize);
        }}
        onResetFilters={resetFilters}
        onEdit={openEdit}
        onResetPassword={setResetUser}
      />

      <UserFormDrawer
        open={drawerOpen}
        user={editingUser}
        currentUserId={currentUser?.id}
        sessionKey={drawerKey}
        onOpenChange={setDrawerOpen}
      />

      <ResetPasswordDialog user={resetUser} onClose={() => setResetUser(null)} />
    </PageShell>
  );
}
