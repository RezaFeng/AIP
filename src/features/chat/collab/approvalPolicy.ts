import type { SpaceApprovalPolicy, SpaceDefaultApprovalPolicy } from '@/api/spaces';

export interface ApprovalPolicyOption<T extends string = SpaceApprovalPolicy> {
  value: T;
  label: string;
}

/** 协作群写操作审批人策略（不可为 inherit 的三档具体策略）。 */
export const SPACE_DEFAULT_APPROVAL_LABELS: Record<SpaceDefaultApprovalPolicy, string> = {
  trigger_user: '发起人或管理员',
  space_admin: '仅群主与管理员',
  agent_owner: '仅 AI员工所有者',
};

export const SPACE_DEFAULT_APPROVAL_OPTIONS: readonly ApprovalPolicyOption<SpaceDefaultApprovalPolicy>[] =
  [
    { value: 'trigger_user', label: SPACE_DEFAULT_APPROVAL_LABELS.trigger_user },
    { value: 'space_admin', label: SPACE_DEFAULT_APPROVAL_LABELS.space_admin },
    { value: 'agent_owner', label: SPACE_DEFAULT_APPROVAL_LABELS.agent_owner },
  ];

/** 群成员 AI员工写操作审批人策略（四选一：跟随群默认 + 三种具体策略）。 */
export const SPACE_APPROVAL_POLICY_LABELS: Record<SpaceApprovalPolicy, string> = {
  inherit: '跟随群默认',
  ...SPACE_DEFAULT_APPROVAL_LABELS,
};

export const SPACE_APPROVAL_POLICY_OPTIONS: readonly ApprovalPolicyOption<SpaceApprovalPolicy>[] = [
  { value: 'inherit', label: '跟随群默认' },
  ...SPACE_DEFAULT_APPROVAL_OPTIONS,
];

export function concreteSpaceApprovalPolicyOf(raw?: string | null): SpaceDefaultApprovalPolicy {
  if (raw === 'trigger_user' || raw === 'space_admin' || raw === 'agent_owner') {
    return raw;
  }
  return 'trigger_user';
}

export function spaceApprovalPolicyOf(raw?: string | null): SpaceApprovalPolicy {
  if (
    raw === 'inherit' ||
    raw === 'trigger_user' ||
    raw === 'space_admin' ||
    raw === 'agent_owner'
  ) {
    return raw;
  }
  return 'inherit';
}

export function resolveEffectiveSpaceApprovalPolicy(
  configured: SpaceApprovalPolicy,
  spaceDefault?: string | null,
): SpaceDefaultApprovalPolicy {
  if (configured === 'inherit') return concreteSpaceApprovalPolicyOf(spaceDefault);
  return configured;
}

export function formatEffectiveApprovalSummary(
  configured: string | null | undefined,
  effective?: string | null,
  spaceDefault?: string | null,
): string {
  const cfg = spaceApprovalPolicyOf(configured);
  const resolved =
    effective && effective !== 'inherit'
      ? concreteSpaceApprovalPolicyOf(effective)
      : resolveEffectiveSpaceApprovalPolicy(cfg, spaceDefault);
  if (cfg === 'inherit') {
    return `跟随群默认（${SPACE_DEFAULT_APPROVAL_LABELS[resolved]}）`;
  }
  return SPACE_DEFAULT_APPROVAL_LABELS[resolved];
}
