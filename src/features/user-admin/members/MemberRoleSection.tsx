import { Trash2 } from 'lucide-react';
import { useMemo, useState } from 'react';
import {
  tenantApi,
  type OrgUnit,
  type RoleBinding,
  type TenantMember,
  type TenantRole,
} from '@/api/tenants';
import { FormField } from '@/components/FieldLabel';
import { Badge } from '@/components/ui/badge';
import { Button } from '@/components/ui/button';
import { useAction } from '@/hooks/useAction';
import { resolveMemberRoles, type OrgTree } from '../constants';
import { OrgSelect } from '../orgs/OrgSelect';
import { useRefreshUserAdmin } from '../queries';
import { RoleSelect } from '../roles/RoleSelect';

interface Props {
  member: TenantMember;
  roles: TenantRole[];
  bindings: RoleBinding[];
  orgs: OrgUnit[];
  tree: OrgTree;
  /** 是否拥有角色授权权限（role:manage）。 */
  canManageRole: boolean;
}

const SCOPE_ALL = '0';
const SCOPE_ALL_OPTIONS = [{ value: SCOPE_ALL, label: '全单位' }];

/** 成员的单位角色授权：区分已分配与部门继承来源，维护个人直接授权。注意：本区块不是表单，避免嵌套 form。 */
export function MemberRoleSection({ member, roles, bindings, orgs, tree, canManageRole }: Props) {
  const refresh = useRefreshUserAdmin();
  const { run, pending } = useAction(() => refresh());
  const [roleId, setRoleId] = useState('');
  const [scopeId, setScopeId] = useState(SCOPE_ALL);

  const resolved = useMemo(
    () => resolveMemberRoles(member, roles, bindings, new Map(orgs.map((org) => [org.id, org]))),
    [member, roles, bindings, orgs],
  );
  const direct = resolved.filter((item) => item.source === 'direct');
  const inherited = resolved.filter((item) => item.source === 'inherited');

  const addBinding = async () => {
    const ok = await run(
      () =>
        tenantApi.createRoleBinding({
          role_id: Number(roleId),
          subject_type: 'user',
          subject_id: member.user_id,
          scope_org_unit_id: Number(scopeId),
        }),
      '角色授权已添加',
    );
    if (ok) setRoleId('');
  };

  return (
    <section aria-label="单位角色授权" className="flex flex-col gap-4">
      <h3 className="text-sm font-medium text-foreground">单位角色授权</h3>

      <div className="flex flex-col gap-2">
        <div className="flex items-center justify-between gap-2">
          <span className="text-xs font-medium text-muted-foreground">已分配</span>
          <span className="text-xs tabular-nums text-muted-foreground">{direct.length}</span>
        </div>
        {direct.length === 0 ? (
          <p className="text-sm text-muted-foreground">暂无直接分配的角色</p>
        ) : (
          <ul className="flex flex-col gap-2">
            {direct.map((item) => (
              <li
                key={item.binding.id}
                className="flex items-center justify-between gap-2 rounded-lg border border-border bg-card px-3 py-2"
              >
                <span className="flex min-w-0 flex-wrap items-center gap-2 text-sm">
                  <span className="truncate text-foreground">{item.role.name}</span>
                  <Badge variant="outline" className="font-normal text-muted-foreground">
                    {item.scopeName}
                  </Badge>
                </span>
                {canManageRole && (
                  <Button
                    type="button"
                    variant="ghost"
                    size="icon-sm"
                    disabled={pending}
                    aria-label={`移除角色：${item.role.name}`}
                    onClick={() =>
                      void run(() => tenantApi.deleteRoleBinding(item.binding.id), '角色授权已移除')
                    }
                  >
                    <Trash2 className="size-4" />
                  </Button>
                )}
              </li>
            ))}
          </ul>
        )}
      </div>

      <div className="flex flex-col gap-2">
        <div className="flex items-center justify-between gap-2">
          <span className="text-xs font-medium text-muted-foreground">部门继承</span>
          <span className="text-xs tabular-nums text-muted-foreground">{inherited.length}</span>
        </div>
        {inherited.length === 0 ? (
          <p className="text-sm text-muted-foreground">暂无从部门继承的角色</p>
        ) : (
          <ul className="flex flex-col gap-2 rounded-lg bg-muted px-3 py-2">
            {inherited.map((item) => (
              <li
                key={item.binding.id}
                className="flex flex-wrap items-center justify-between gap-2 text-sm"
              >
                <span className="text-foreground">{item.role.name}</span>
                <span className="flex flex-wrap items-center gap-1.5 text-xs text-muted-foreground">
                  <span>继承自「{item.viaOrgName}」</span>
                  <Badge variant="outline" className="font-normal text-muted-foreground">
                    {item.scopeName}
                  </Badge>
                </span>
              </li>
            ))}
          </ul>
        )}
      </div>

      {canManageRole && (
        <div className="flex flex-col gap-3 rounded-lg border border-dashed border-border p-3">
          <FormField id="member-binding-role" label="添加角色">
            <RoleSelect
              id="member-binding-role"
              roles={roles}
              value={roleId}
              disabled={pending}
              onChange={setRoleId}
            />
          </FormField>
          <FormField id="member-binding-scope" label="生效范围">
            <OrgSelect
              id="member-binding-scope"
              tree={tree}
              value={scopeId}
              extraOptions={SCOPE_ALL_OPTIONS}
              disabled={pending}
              onChange={setScopeId}
            />
          </FormField>
          <Button
            type="button"
            variant="outline"
            size="sm"
            className="self-end"
            disabled={!roleId}
            loading={pending}
            onClick={() => void addBinding()}
          >
            添加授权
          </Button>
        </div>
      )}
    </section>
  );
}
