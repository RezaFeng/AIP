import { Check, Minus, Pencil, Plus, ShieldCheck, Trash2 } from 'lucide-react';
import { useMemo, useState } from 'react';
import { tenantApi, type PermissionCode, type RoleBinding, type TenantRole } from '@/api/tenants';
import { confirmDialog } from '@/components/ConfirmDialog';
import { EmptyState } from '@/components/EmptyState';
import { MemberAvatar } from '@/components/EntityAvatar';
import { Badge } from '@/components/ui/badge';
import { Button } from '@/components/ui/button';
import { Skeleton } from '@/components/ui/skeleton';
import { Switch } from '@/components/ui/switch';
import { Tabs, TabsContent, TabsList, TabsTrigger } from '@/components/ui/tabs';
import { useAction } from '@/hooks/useAction';
import { cn } from '@/lib/utils';
import { formatTime } from '@/utils/format';
import {
  memberDisplayLabel,
  PERMISSION_GROUPS,
  PERMISSION_LABELS,
  ROLE_SUBJECT_TYPE_LABELS,
  scopeName,
} from '../constants';
import {
  useOrgTree,
  useRefreshUserAdmin,
  useTenantMembers,
  useTenantRoleBindings,
  useTenantRoles,
} from '../queries';

const ALL_PERMISSION_CODES: PermissionCode[] = PERMISSION_GROUPS.flatMap(
  (group) => group.permissions,
);

interface Props {
  /** 是否拥有角色管理权限（role:manage）。 */
  canManage: boolean;
  onEditRole: (role?: TenantRole) => void;
  onAddBinding: (role: TenantRole) => void;
}

/** 角色与权限：左侧内置/自定义分组角色列表，右侧单卡片双标签（权限矩阵 + 成员与部门）。 */
export function RoleManagementPanel({ canManage, onEditRole, onAddBinding }: Props) {
  const roles = useTenantRoles();
  const bindings = useTenantRoleBindings();
  const members = useTenantMembers({ page_size: 100 });
  const { tree } = useOrgTree();
  const refresh = useRefreshUserAdmin();
  const { run, pending } = useAction(() => refresh());
  const [selectedId, setSelectedId] = useState<number | null>(null);

  const list = useMemo(() => roles.data ?? [], [roles.data]);
  const builtinRoles = useMemo(() => list.filter((role) => role.is_builtin), [list]);
  const customRoles = useMemo(() => list.filter((role) => !role.is_builtin), [list]);

  const bindingCountByRole = useMemo(() => {
    const counts = new Map<number, number>();
    for (const binding of bindings.data ?? []) {
      counts.set(binding.role_id, (counts.get(binding.role_id) ?? 0) + 1);
    }
    return counts;
  }, [bindings.data]);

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
      <div className="flex flex-col gap-4 lg:flex-row">
        <Skeleton className="h-64 w-full lg:w-[264px]" />
        <Skeleton className="h-80 flex-1" />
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

  const renderRoleGroup = (title: string, items: TenantRole[]) => {
    if (items.length === 0) return null;
    return (
      <div className="flex flex-col gap-1">
        <div className="px-2 pt-1 pb-0.5 text-xs font-medium text-muted-foreground">{title}</div>
        <div className="flex flex-col gap-0.5">
          {items.map((role) => {
            const count = bindingCountByRole.get(role.id) ?? 0;
            const active = role.id === selected.id;
            return (
              <button
                key={role.id}
                type="button"
                aria-current={active}
                onClick={() => setSelectedId(role.id)}
                className={cn(
                  'flex cursor-pointer items-center justify-between gap-2 rounded-md px-3 py-2 text-left text-sm transition-colors outline-none focus-visible:ring-2 focus-visible:ring-ring',
                  active
                    ? 'bg-[var(--nw-primary-subtle)] font-medium text-[var(--nw-type-accent)]'
                    : 'text-foreground hover:bg-accent/60',
                )}
              >
                <span className="truncate">{role.name}</span>
                <span
                  className={cn(
                    'shrink-0 text-xs tabular-nums',
                    active ? 'text-[var(--nw-type-accent)]' : 'text-muted-foreground',
                  )}
                >
                  {count}
                </span>
              </button>
            );
          })}
        </div>
      </div>
    );
  };

  return (
    <div className="flex flex-col gap-4 lg:flex-row lg:items-start">
      <nav
        aria-label="角色列表"
        className="flex max-h-64 w-full shrink-0 flex-col gap-3 overflow-y-auto rounded-xl border border-border bg-card p-2 lg:max-h-none lg:w-[264px]"
      >
        {renderRoleGroup('内置角色', builtinRoles)}
        {renderRoleGroup('自定义角色', customRoles)}
      </nav>

      <RoleDetailCard
        key={`${selected.id}-${selected.version}`}
        role={selected}
        canManage={canManage}
        pending={pending}
        roleBindings={roleBindings}
        subjectLabel={subjectLabel}
        scopeLabel={(scopeOrgUnitId) => scopeName(scopeOrgUnitId, tree.byId)}
        onEditRole={onEditRole}
        onDeleteRole={deleteRole}
        onAddBinding={onAddBinding}
        onRemoveBinding={(bindingId) =>
          void run(() => tenantApi.deleteRoleBinding(bindingId), '角色授权已移除')
        }
        onSavePermissions={(permissions) =>
          run(() => tenantApi.updateRole(selected, { permissions }), '权限配置已保存')
        }
      />
    </div>
  );
}

interface RoleDetailCardProps {
  role: TenantRole;
  canManage: boolean;
  pending: boolean;
  roleBindings: RoleBinding[];
  subjectLabel: (binding: RoleBinding) => string;
  scopeLabel: (scopeOrgUnitId: number) => string;
  onEditRole: (role: TenantRole) => void;
  onDeleteRole: (role: TenantRole) => void;
  onAddBinding: (role: TenantRole) => void;
  onRemoveBinding: (bindingId: number) => void;
  onSavePermissions: (permissions: PermissionCode[]) => Promise<boolean>;
}

function RoleDetailCard({
  role,
  canManage,
  pending,
  roleBindings,
  subjectLabel,
  scopeLabel,
  onEditRole,
  onDeleteRole,
  onAddBinding,
  onRemoveBinding,
  onSavePermissions,
}: RoleDetailCardProps) {
  const custom = !role.is_builtin;
  const canEditPermissions = canManage && custom;
  const savedSet = useMemo(() => new Set<string>(role.permissions ?? []), [role.permissions]);
  const [draft, setDraft] = useState<Set<string>>(() => new Set(savedSet));

  const activeSet = canEditPermissions ? draft : savedSet;
  const totalPermissions = ALL_PERMISSION_CODES.length;
  const grantedCount = useMemo(
    () => ALL_PERMISSION_CODES.filter((code) => activeSet.has(code)).length,
    [activeSet],
  );
  const changedCount = useMemo(() => {
    if (!canEditPermissions) return 0;
    let diff = 0;
    for (const code of ALL_PERMISSION_CODES) {
      if (draft.has(code) !== savedSet.has(code)) diff += 1;
    }
    return diff;
  }, [canEditPermissions, draft, savedSet]);

  const toggleCodes = (codes: PermissionCode[], checked: boolean) => {
    setDraft((prev) => {
      const next = new Set(prev);
      for (const code of codes) {
        if (checked) next.add(code);
        else next.delete(code);
      }
      return next;
    });
  };

  const handleSave = () => {
    const permissions = ALL_PERMISSION_CODES.filter((code) => draft.has(code));
    void onSavePermissions(permissions);
  };

  return (
    <section
      aria-label="角色详情"
      className="flex min-w-0 flex-1 flex-col overflow-hidden rounded-xl border border-border bg-card"
    >
      <header className="flex flex-wrap items-start justify-between gap-3 p-4">
        <div className="min-w-0">
          <div className="flex flex-wrap items-center gap-2">
            <h2 className="text-base font-semibold text-foreground">{role.name}</h2>
            <Badge variant="outline" className="font-normal text-muted-foreground">
              {role.is_builtin ? '内置角色' : '自定义角色'}
            </Badge>
          </div>
          <p className="mt-0.5 font-mono text-xs text-muted-foreground">{role.code}</p>
          {role.description && (
            <p className="mt-2 text-sm text-muted-foreground">{role.description}</p>
          )}
        </div>

        {canManage && (
          <div className="flex flex-wrap items-center gap-2">
            <Button type="button" size="sm" onClick={() => onAddBinding(role)}>
              <Plus />
              添加成员或部门
            </Button>
            {custom && (
              <>
                <Button type="button" variant="outline" size="sm" onClick={() => onEditRole(role)}>
                  <Pencil />
                  编辑信息
                </Button>
                <Button
                  type="button"
                  variant="outline"
                  size="sm"
                  disabled={pending}
                  onClick={() => onDeleteRole(role)}
                >
                  <Trash2 />
                  删除
                </Button>
              </>
            )}
          </div>
        )}
      </header>

      <Tabs defaultValue="permissions" className="gap-0">
        <div className="border-b border-border px-4">
          <TabsList variant="line">
            <TabsTrigger value="permissions">
              功能权限 ({grantedCount}/{totalPermissions})
            </TabsTrigger>
            <TabsTrigger value="members">成员与部门 ({roleBindings.length})</TabsTrigger>
          </TabsList>
        </div>

        <TabsContent value="permissions" className="flex flex-col">
          <div className="flex flex-col gap-3 p-4">
            {PERMISSION_GROUPS.map((group) => {
              const count = group.permissions.filter((code) => activeSet.has(code)).length;
              const allSelected = count === group.permissions.length;
              const groupId = `role-matrix-group-${role.id}-${group.key}`;

              return (
                <div
                  key={group.key}
                  className="flex flex-col gap-3 rounded-lg border border-border p-3"
                >
                  <div className="flex items-center justify-between gap-2 border-b border-border pb-2">
                    <div className="flex items-center gap-2">
                      {canEditPermissions ? (
                        <label
                          htmlFor={groupId}
                          className="cursor-pointer text-sm font-medium text-foreground"
                        >
                          {group.label}
                        </label>
                      ) : (
                        <span className="text-sm font-medium text-foreground">{group.label}</span>
                      )}
                      <span className="text-xs tabular-nums text-muted-foreground">
                        {count}/{group.permissions.length}
                      </span>
                    </div>
                    {canEditPermissions && (
                      <Switch
                        id={groupId}
                        size="sm"
                        disabled={pending}
                        checked={allSelected}
                        aria-label={`全选${group.label}`}
                        onCheckedChange={(checked) => toggleCodes(group.permissions, checked)}
                      />
                    )}
                  </div>

                  <div className="grid grid-cols-1 gap-2 sm:grid-cols-2">
                    {group.permissions.map((code) => {
                      const enabled = activeSet.has(code);
                      const permId = `role-matrix-perm-${role.id}-${code}`;
                      if (canEditPermissions) {
                        return (
                          <div
                            key={code}
                            className="flex items-center justify-between gap-3 rounded-md bg-muted/40 px-3 py-2"
                          >
                            <label
                              htmlFor={permId}
                              className={cn(
                                'cursor-pointer text-sm',
                                enabled ? 'text-foreground' : 'text-muted-foreground',
                              )}
                            >
                              {PERMISSION_LABELS[code]}
                            </label>
                            <Switch
                              id={permId}
                              size="sm"
                              disabled={pending}
                              checked={enabled}
                              onCheckedChange={(checked) => toggleCodes([code], checked)}
                            />
                          </div>
                        );
                      }

                      return (
                        <div
                          key={code}
                          className={cn(
                            'flex items-center justify-between gap-3 rounded-md px-3 py-2',
                            enabled ? 'bg-muted/50' : 'bg-muted/20',
                          )}
                        >
                          <span
                            className={cn(
                              'text-sm',
                              enabled ? 'text-foreground' : 'text-muted-foreground',
                            )}
                          >
                            {PERMISSION_LABELS[code]}
                          </span>
                          {enabled ? (
                            <span className="inline-flex shrink-0 items-center gap-1 text-xs text-[var(--nw-success)]">
                              <Check className="size-3.5" />
                              已开启
                            </span>
                          ) : (
                            <span className="inline-flex shrink-0 items-center gap-1 text-xs text-muted-foreground">
                              <Minus className="size-3.5" />
                              未开启
                            </span>
                          )}
                        </div>
                      );
                    })}
                  </div>
                </div>
              );
            })}
          </div>

          {canEditPermissions && changedCount > 0 && (
            <div className="flex flex-wrap items-center justify-between gap-3 border-t border-border bg-muted/40 px-4 py-3">
              <span className="text-sm text-foreground">已修改 {changedCount} 项权限</span>
              <div className="flex items-center gap-2">
                <Button
                  type="button"
                  variant="outline"
                  size="sm"
                  disabled={pending}
                  onClick={() => setDraft(new Set(savedSet))}
                >
                  还原更改
                </Button>
                <Button type="button" size="sm" loading={pending} onClick={handleSave}>
                  保存权限配置
                </Button>
              </div>
            </div>
          )}
        </TabsContent>

        <TabsContent value="members" className="p-4">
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
                          {scopeLabel(binding.scope_org_unit_id)}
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
                      onClick={() => onRemoveBinding(binding.id)}
                    >
                      <Trash2 className="size-4" />
                    </Button>
                  )}
                </li>
              ))}
            </ul>
          )}
        </TabsContent>
      </Tabs>
    </section>
  );
}
