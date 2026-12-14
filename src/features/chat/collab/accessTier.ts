import type { SpaceAccessTier } from '@/api/spaces';

export type AccessTierDisplayValue = SpaceAccessTier | 'auto_approve';

export interface AccessTierOption {
  value: AccessTierDisplayValue;
  label: string;
  description: string;
  disabled?: boolean;
  pendingHint?: string;
}

/** 全站协作群执行权限三档统一文案（自动授权待后端开放，界面诚实置灰）。 */
export const ACCESS_TIER_LABELS: Record<SpaceAccessTier, string> = {
  read_only: '只读',
  controlled_write: '手动授权',
};

export const ACCESS_TIER_OPTIONS: readonly AccessTierOption[] = [
  {
    value: 'read_only',
    label: '只读',
    description: '仅可调用只读查询类工具，无法执行写入操作',
  },
  {
    value: 'controlled_write',
    label: '手动授权',
    description: '触发写入类工具时需经审批确认后执行',
  },
  {
    value: 'auto_approve',
    label: '自动授权',
    description: '允许直接执行写操作（暂未开放）',
    disabled: true,
    pendingHint: '自动授权暂未开放',
  },
];

export function accessTierLabel(tier: SpaceAccessTier): string {
  return ACCESS_TIER_LABELS[tier];
}
