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

/** 后端组织架构最大层级（根为 1）。 */
export const MAX_ORG_DEPTH = 12;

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

/** 解析物化路径（如 `/1/14/89/`）中的全部组织单元 ID。 */
export function parseOrgPathIds(path: string): number[] {
  return path
    .split('/')
    .filter((part) => /^\d+$/.test(part))
    .map(Number);
}

export interface OrgTreeNode {
  org: OrgUnit;
  children: OrgTreeNode[];
}

export interface OrgTree {
  roots: OrgTreeNode[];
  byId: Map<number, OrgUnit>;
}

const byOrder = (a: OrgUnit, b: OrgUnit) => a.sort_order - b.sort_order || a.id - b.id;

export function buildOrgTree(orgs: OrgUnit[]): OrgTree {
  const byId = new Map(orgs.map((org) => [org.id, org]));
  const nodes = new Map(orgs.map((org) => [org.id, { org, children: [] as OrgTreeNode[] }]));
  const roots: OrgTreeNode[] = [];
  for (const org of [...orgs].sort(byOrder)) {
    const node = nodes.get(org.id)!;
    const parent = org.parent_id === null ? undefined : nodes.get(org.parent_id);
    if (parent) parent.children.push(node);
    else roots.push(node);
  }
  return { roots, byId };
}

/** 按树的先序展开为扁平列表（父在前，同级按排序号）。 */
export function flattenOrgTree(roots: OrgTreeNode[]): OrgUnit[] {
  return roots.flatMap((node) => [node.org, ...flattenOrgTree(node.children)]);
}

/** 以 ` / ` 连接的组织全路径名称。 */
export function formatOrgPath(org: OrgUnit, byId: Map<number, OrgUnit>): string {
  return parseOrgPathIds(org.path)
    .map((id) => byId.get(id)?.name)
    .filter(Boolean)
    .join(' / ');
}

/** 目标组织自身及全部下级的 ID。 */
export function collectSubtreeIds(target: OrgUnit, orgs: OrgUnit[]): Set<number> {
  return new Set(orgs.filter((org) => org.path.startsWith(target.path)).map((org) => org.id));
}

/** 目标组织子树相对目标自身的最大深度（无下级为 0）。 */
export function getMaxRelativeDepth(target: OrgUnit, orgs: OrgUnit[]): number {
  return orgs
    .filter((org) => org.path.startsWith(target.path))
    .reduce((max, org) => Math.max(max, org.depth - target.depth), 0);
}

/** 移动组织时可选的新上级：排除自身与全部下级，且移动后子树不超过最大层级。 */
export function movableParentOptions(target: OrgUnit, orgs: OrgUnit[]): OrgUnit[] {
  const excluded = collectSubtreeIds(target, orgs);
  const subtreeDepth = getMaxRelativeDepth(target, orgs);
  return orgs
    .filter((org) => !excluded.has(org.id) && org.id !== target.parent_id)
    .filter((org) => org.depth + 1 + subtreeDepth <= MAX_ORG_DEPTH)
    .sort(byOrder);
}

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

export interface EffectivePermissions {
  canManageOrg: boolean;
  canManageMember: boolean;
  canManageRole: boolean;
  canManageTenant: boolean;
}

export const NO_PERMISSIONS: EffectivePermissions = {
  canManageOrg: false,
  canManageMember: false,
  canManageRole: false,
  canManageTenant: false,
};

/** 与后端 `RequestActorContext.has_permission` 对齐：仅全单位范围（scope=0）的角色权限算作单位级权限。 */
export function computeEffectivePermissions(input: {
  isPlatformAdmin: boolean;
  member?: Pick<TenantMember, 'user_id' | 'affiliations'>;
  roles: TenantRole[];
  bindings: RoleBinding[];
  orgById: Map<number, OrgUnit>;
}): EffectivePermissions {
  if (input.isPlatformAdmin) {
    return {
      canManageOrg: true,
      canManageMember: true,
      canManageRole: true,
      canManageTenant: true,
    };
  }
  if (!input.member) return NO_PERMISSIONS;
  const granted = new Set<string>();
  for (const item of resolveMemberRoles(input.member, input.roles, input.bindings, input.orgById)) {
    if (item.binding.scope_org_unit_id === 0) {
      for (const permission of item.role.permissions ?? []) granted.add(permission);
    }
  }
  return {
    canManageOrg: granted.has('org:manage'),
    canManageMember: granted.has('member:manage'),
    canManageRole: granted.has('role:manage'),
    canManageTenant: false,
  };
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
