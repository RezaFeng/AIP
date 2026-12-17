import { Pencil, Plus, ShieldCheck, Trash2 } from 'lucide-react';
import { useMemo, useState } from 'react';
import { tenantApi, type RoleBinding, type TenantRole } from '@/api/tenants';
import { confirmDialog } from '@/components/ConfirmDialog';
import { EmptyState } from '@/components/EmptyState';
import { MemberAvatar } from '@/components/EntityAvatar';
import { Badge } from '@/components/ui/badge';
import { Button } from '@/components/ui/button';
import { Skeleton } from '@/components/ui/skeleton';
import { useAction } from '@/hooks/useAction';
import { cn } from '@/lib/utils';
import { formatTime } from '@/utils/format';
import {
  memberDisplayLabel,
  PERMISSION_GROUPS,
  PERMISSION_LABELS,
  ROLE_SUBJECT_TYPE_LABELS,
  scopeName,
} from './constants';
import {
  useOrgTree,
  useRefreshUserAdmin,
  useTenantMembers,
  useTenantRoleBindings,
  useTenantRoles,
} from './queries';

interface Props {
  /** 是否拥有角色管理权限（role:manage）。 */
  canManage: boolean;
  onEditRole: (role?: TenantRole) => void;
  onAddBinding: (role: TenantRole) => void;
}

/** 角色与权限：左侧角色列表，右侧权限分组与授权对象。 */
export function RoleManagementPanel({ canManage, onEditRole, onAddBinding }: Props) {
  const roles = useTenantRoles();
  const bindings = useTenantRoleBindings();
  const members = useTenantMembers({ page_size: 100 });
  const { tree } = useOrgTree();
  const refresh = useRefreshUserAdmin();
  const { run, pending } = useAction(() => refresh());
  const [selectedId, setSelectedId] = useState<number | null>(null);

  const list = roles.data ?? [];
  const selected = list.find((role) => role.id === selectedId) ?? list[0];
  const roleBindings = useMemo(
    () => (bindings.data ?? []).filter((binding) => binding.role_id === selected?.id),
    [bindings.data, selected?.id],
  );
  const memberNames = useMemo(
    () => new Map((members.data?.items ?? []).map((m) => [m.user_id, memberDisplayLabel(m)])),
    [members.data],
  );

  const subjectLabel = (binding: RoleBinding) =>
    binding.subject_type === 'user'
      ? (memberNames.get(binding.subject_id) ?? `用户 #${binding.subject_id}`)
      : (tree.byId.get(binding.subject_id)?.name ?? `组织 #${binding.subject_id}`);

  const deleteRole = (role: TenantRole) => {
    void confirmDialog({
      title: `删除角色「${role.name}」？`,
      description: '删除后，该角色的全部授权绑定将一并失效。',
      confirmText: '删除',
      destructive: true,
      onConfirm: async () => {
        const ok = await run(() => tenantApi.deleteRole(role), '角色已删除');
        if (!ok) throw new Error('删除失败');
        setSelectedId(null);
      },
    });
  };

  if (roles.isPending) {
    return (
      <div className="flex flex-col gap-3 lg:flex-row">
        <Skeleton className="h-64 w-full lg:w-[264px]" />
        <Skeleton className="h-64 flex-1" />
      </div>
    );
  }

  if (list.length === 0 || !selected) {
    return (
      <EmptyState
        icon={<ShieldCheck className="size-6" />}
        title="暂无角色"
        action={
          canManage && (
            <Button type="button" size="sm" onClick={() => onEditRole()}>
              新建角色
            </Button>
          )
        }
      />
    );
  }

  const custom = !selected.is_builtin;
  const totalPermissions = PERMISSION_GROUPS.reduce(
    (sum, group) => sum + group.permissions.length,
    0,
  );
  const grantedSet = new Set(selected.permissions ?? []);
  const grantedCount = PERMISSION_GROUPS.reduce(
    (sum, group) => sum + group.permissions.filter((code) => grantedSet.has(code)).length,
    0,
  );

  return (
    <div className="flex flex-col gap-4 lg:flex-row lg:items-start">
      <nav
        aria-label="角色列表"
        className="flex max-h-60 w-full shrink-0 flex-col gap-0.5 overflow-y-auto rounded-xl border border-border bg-card p-2 lg:max-h-none lg:w-[264px]"
      >
        {list.map((role) => (
          <button
            key={role.id}
            type="button"
            aria-current={role.id === selected.id}
            onClick={() => setSelectedId(role.id)}
            className={cn(
              'flex cursor-pointer items-center justify-between gap-2 rounded-md px-3 py-2 text-left text-sm transition-colors outline-none focus-visible:ring-2 focus-visible:ring-ring',
              role.id === selected.id
                ? 'bg-[var(--nw-primary-subtle)] font-medium text-[var(--nw-type-accent)]'
                : 'text-foreground hover:bg-accent/60',
            )}
          >
            <span className="truncate">{role.name}</span>
            <Badge variant="outline" className="font-normal text-muted-foreground">
              {role.is_builtin ? '内置' : '自定义'}
            </Badge>
          </button>
        ))}
      </nav>

      <div className="flex min-w-0 flex-1 flex-col gap-4">
        <section
          aria-label="角色详情"
          className="flex flex-col gap-4 rounded-xl border border-border bg-card p-4"
        >
          <header className="flex flex-wrap items-start justify-between gap-3">
            <div className="min-w-0">
              <h2 className="text-base font-semibold text-foreground">{selected.name}</h2>
              <p className="mt-0.5 font-mono text-xs text-muted-foreground">{selected.code}</p>
              {selected.description && (
                <p className="mt-2 text-sm text-muted-foreground">{selected.description}</p>
              )}
            </div>
            {canManage && custom && (
              <div className="flex items-center gap-2">
                <Button
                  type="button"
                  variant="outline"
                  size="sm"
                  onClick={() => onEditRole(selected)}
                >
                  <Pencil />
                  编辑
                </Button>
                <Button
                  type="button"
                  variant="outline"
                  size="sm"
                  disabled={pending}
                  onClick={() => deleteRole(selected)}
                >
                  <Trash2 />
                  删除
                </Button>
              </div>
            )}
          </header>

          <div className="flex flex-col gap-3 border-t border-border pt-4">
            <div className="flex items-center justify-between gap-2">
              <h3 className="text-sm font-medium text-foreground">
                功能权限 ({grantedCount}/{totalPermissions})
              </h3>
            </div>
            {PERMISSION_GROUPS.map((group) => {
              const granted = group.permissions.filter((code) => grantedSet.has(code));
              if (granted.length === 0) return null;
              return (
                <div key={group.key} className="flex flex-col gap-1.5">
                  <span className="text-xs text-muted-foreground">
                    {group.label} ({granted.length}/{group.permissions.length})
                  </span>
                  <div className="flex flex-wrap gap-1.5">
                    {granted.map((code) => (
                      <Badge key={code} variant="secondary" className="font-normal">
                        {PERMISSION_LABELS[code]}
                      </Badge>
                    ))}
                  </div>
                </div>
              );
            })}
            {grantedCount === 0 && (
              <p className="text-sm text-muted-foreground">该角色未包含任何权限</p>
            )}
          </div>
        </section>

        <section
          aria-label="授权对象"
          className="flex flex-col gap-3 rounded-xl border border-border bg-card p-4"
        >
          <header className="flex items-center justify-between gap-3">
            <h2 className="text-base font-semibold text-foreground">授权对象</h2>
            {canManage && (
              <Button type="button" size="sm" onClick={() => onAddBinding(selected)}>
                <Plus />
                添加授权
              </Button>
            )}
          </header>

          {roleBindings.length === 0 ? (
            <EmptyState compact title="尚未授予任何成员或组织" />
          ) : (
            <ul className="flex flex-col divide-y divide-border">
              {roleBindings.map((binding) => (
                <li
                  key={binding.id}
                  className="flex flex-wrap items-center justify-between gap-3 py-3 first:pt-0 last:pb-0"
                >
                  <div className="flex min-w-0 items-center gap-3">
                    {binding.subject_type === 'user' && (
                      <MemberAvatar name={subjectLabel(binding)} kind="human" size="sm" />
                    )}
                    <div className="min-w-0">
                      <div className="truncate text-sm text-foreground">
                        {subjectLabel(binding)}
                      </div>
                      <div className="mt-1 flex flex-wrap items-center gap-2 text-xs text-muted-foreground">
                        <span>{ROLE_SUBJECT_TYPE_LABELS[binding.subject_type]}</span>
                        <Badge variant="outline" className="font-normal text-muted-foreground">
                          {scopeName(binding.scope_org_unit_id, tree.byId)}
                        </Badge>
                        <span>{formatTime(binding.created_at)}</span>
                      </div>
                    </div>
                  </div>
                  {canManage && (
                    <Button
                      type="button"
                      variant="ghost"
                      size="icon-sm"
                      disabled={pending}
                      aria-label={`移除授权：${subjectLabel(binding)}`}
                      onClick={() =>
                        void run(() => tenantApi.deleteRoleBinding(binding.id), '角色授权已移除')
                      }
                    >
                      <Trash2 className="size-4" />
                    </Button>
                  )}
                </li>
              ))}
            </ul>
          )}
        </section>
      </div>
    </div>
  );
}
