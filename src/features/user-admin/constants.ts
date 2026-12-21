import type {
  OrgSyncMode,
  OrgUnit,
  OrgUnitKind,
  PermissionCode,
  RoleBinding,
  RoleSubjectType,
  TenantKind,
  Tenant,
  TenantMember,
  TenantMemberStatus,
  TenantRole,
} from '@/api/tenants';
import { parseOrgPathIds } from '@/utils/orgTree';

export {
  MAX_ORG_DEPTH,
  type OrgTreeNode,
  type OrgTree,
  parseOrgPathIds,
  buildOrgTree,
  flattenOrgTree,
  formatOrgPath,
  collectSubtreeIds,
  getMaxRelativeDepth,
  movableParentOptions,
} from '@/utils/orgTree';

/** 默认单位：不可停用。 */
export const DEFAULT_TENANT_ID = 1;

export const ORG_UNIT_KIND_LABELS: Record<OrgUnitKind, string> = {
  company: '公司',
  bureau: '局 / 二级单位',
  department: '部门',
  team: '班组 / 团队',
  virtual: '虚拟组织',
};

export const ORG_UNIT_KIND_OPTIONS = (
  Object.entries(ORG_UNIT_KIND_LABELS) as [OrgUnitKind, string][]
).map(([value, label]) => ({ value, label }));

export const TENANT_KIND_LABELS: Record<TenantKind, string> = {
  enterprise: '企业单位',
  personal: '个人空间',
};

export const TENANT_KIND_OPTIONS = (
  Object.entries(TENANT_KIND_LABELS) as [TenantKind, string][]
).map(([value, label]) => ({ value, label }));

export const ORG_SYNC_MODE_LABELS: Record<OrgSyncMode, string> = {
  local: '本地维护',
  external_readonly: '外部目录只读',
};

export const ORG_SYNC_MODE_OPTIONS = (
  Object.entries(ORG_SYNC_MODE_LABELS) as [OrgSyncMode, string][]
).map(([value, label]) => ({ value, label }));

export const MEMBER_STATUS_LABELS: Record<TenantMemberStatus, string> = {
  active: '正常',
  suspended: '已停用',
};

export const ROLE_SUBJECT_TYPE_LABELS: Record<RoleSubjectType, string> = {
  user: '指定成员',
  org_unit: '本级组织',
  org_subtree: '组织及所有下级',
};

export const ROLE_SUBJECT_TYPE_OPTIONS = (
  Object.entries(ROLE_SUBJECT_TYPE_LABELS) as [RoleSubjectType, string][]
).map(([value, label]) => ({ value, label }));

export const PERMISSION_LABELS: Record<PermissionCode, string> = {
  'tenant:read': '查看单位信息',
  'tenant:manage': '管理单位',
  'org:read': '查看组织架构',
  'org:manage': '管理组织架构',
  'member:read': '查看成员',
  'member:manage': '管理成员',
  'role:read': '查看角色',
  'role:manage': '管理角色与授权',
  'audit:read': '查看审计日志',
  'agent:create': '创建AI员工',
  'agent:grant': '授权AI员工',
  'skill:create': '创建技能',
  'skill:grant': '授权技能',
  'mcp:create': '创建连接器',
  'mcp:grant': '授权连接器',
  'mcp:configure_identity_passthrough': '配置身份透传',
  'mcp:configure_4a_token_passthrough': '配置4A令牌透传',
  'provider:manage': '管理模型供应商',
  'model:grant': '授权模型',
  'approval:review': '审批工单',
  'space:create': '创建协作群',
  'automation:create': '创建自动任务',
};

export interface PermissionGroup {
  key: string;
  label: string;
  permissions: PermissionCode[];
}

export const PERMISSION_GROUPS: PermissionGroup[] = [
  {
    key: 'tenant',
    label: '单位与组织治理',
    permissions: ['tenant:read', 'tenant:manage', 'org:read', 'org:manage'],
  },
  {
    key: 'member',
    label: '成员与角色权限',
    permissions: ['member:read', 'member:manage', 'role:read', 'role:manage'],
  },
  {
    key: 'agent',
    label: 'AI员工与技能',
    permissions: ['agent:create', 'agent:grant', 'skill:create', 'skill:grant'],
  },
  {
    key: 'connector',
    label: '连接器与身份透传',
    permissions: [
      'mcp:create',
      'mcp:grant',
      'mcp:configure_identity_passthrough',
      'mcp:configure_4a_token_passthrough',
    ],
  },
  {
    key: 'model',
    label: '模型与业务协同',
    permissions: ['provider:manage', 'model:grant', 'space:create', 'automation:create'],
  },
  {
    key: 'audit',
    label: '治理审批与审计',
    permissions: ['audit:read', 'approval:review'],
  },
];

export const permissionLabel = (code: string): string =>
  PERMISSION_LABELS[code as PermissionCode] ?? code;

export interface ResolvedMemberRole {
  binding: RoleBinding;
  role: TenantRole;
  source: 'direct' | 'inherited';
  /** 继承来源的组织名称（直接授权为空）。 */
  viaOrgName?: string;
  /** 权限生效范围名称。 */
  scopeName: string;
}

export function scopeName(scopeOrgUnitId: number, byId: Map<number, OrgUnit>): string {
  if (scopeOrgUnitId === 0) return '全单位';
  return byId.get(scopeOrgUnitId)?.name ?? `组织 #${scopeOrgUnitId}`;
}

/** 汇总成员在当前单位的生效角色：个人直接绑定 + 由所属组织（含上级子树）继承。 */
export function resolveMemberRoles(
  member: Pick<TenantMember, 'user_id' | 'affiliations'>,
  roles: TenantRole[],
  bindings: RoleBinding[],
  orgById: Map<number, OrgUnit>,
): ResolvedMemberRole[] {
  const roleById = new Map(roles.map((role) => [role.id, role]));
  const resolved: ResolvedMemberRole[] = [];
  for (const binding of bindings) {
    const role = roleById.get(binding.role_id);
    if (!role) continue;
    const common = { binding, role, scopeName: scopeName(binding.scope_org_unit_id, orgById) };
    if (binding.subject_type === 'user') {
      if (binding.subject_id === member.user_id) {
        resolved.push({ ...common, source: 'direct' });
      }
      continue;
    }
    const matched = (member.affiliations ?? []).some((aff) =>
      binding.subject_type === 'org_unit'
        ? aff.org_unit_id === binding.subject_id
        : parseOrgPathIds(aff.org_path).includes(binding.subject_id),
    );
    if (matched) {
      resolved.push({
        ...common,
        source: 'inherited',
        viaOrgName: orgById.get(binding.subject_id)?.name ?? `组织 #${binding.subject_id}`,
      });
    }
  }
  return resolved;
}

export const memberDisplayLabel = (member: {
  user_id: number;
  nickname: string | null;
  username: string | null;
}): string => member.nickname?.trim() || member.username?.trim() || `用户 #${member.user_id}`;

export function primaryAffiliation(member: Pick<TenantMember, 'affiliations'>) {
  const affiliations = member.affiliations ?? [];
  return affiliations.find((aff) => aff.is_primary) ?? affiliations[0];
}

/** 单位配额策略中的模型最大并发数（未配置返回 null）。 */
export function tenantMaxConcurrency(tenant: Pick<Tenant, 'quota_policy'>): number | null {
  const value = tenant.quota_policy?.max_model_concurrency;
  return typeof value === 'number' && Number.isInteger(value) && value > 0 ? value : null;
}

/** 单位治理策略中的 4A 令牌透传可信主机白名单。 */
export function tenantTrustedHosts(tenant: Pick<Tenant, 'governance_policy'>): string[] {
  const value = tenant.governance_policy?.trusted_4a_passthrough_hosts;
  return Array.isArray(value)
    ? value.filter((host): host is string => typeof host === 'string')
    : [];
}

/** 浅合并策略字段：保留其他键，`undefined` 表示移除该键。 */
export function withPolicyValue(
  policy: Record<string, unknown> | undefined,
  key: string,
  value: unknown,
): Record<string, unknown> {
  const next = { ...policy };
  if (value === undefined) delete next[key];
  else next[key] = value;
  return next;
}
