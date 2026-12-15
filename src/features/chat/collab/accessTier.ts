import type { SpaceAccessTier, SpaceAmbientAccessTier, SpaceDefaultAccessTier } from '@/api/spaces';

export interface AccessTierOption<T extends string = SpaceAccessTier> {
  value: T;
  label: string;
  description: string;
}

/** 统一三档权限文案：只读 / 人工审批 / 自动审批。 */
export const SPACE_DEFAULT_TIER_LABELS: Record<SpaceDefaultAccessTier, string> = {
  read_only: '只读',
  controlled_write: '人工审批',
  auto_approve: '自动审批',
};

export const SPACE_DEFAULT_TIER_OPTIONS: readonly AccessTierOption<SpaceDefaultAccessTier>[] = [
  {
    value: 'read_only',
    label: '只读',
    description: '仅可执行读工具，外部连接器与群持久化写操作将被拦截（沙箱分析与交付物生成不受限）',
  },
  {
    value: 'controlled_write',
    label: '人工审批',
    description: '外部连接器与群持久化写操作需经人工审批确认后执行',
  },
  {
    value: 'auto_approve',
    label: '自动审批',
    description: '外部连接器与群持久化写操作自动放行，仍受跨用户凭据等安全底线约束',
  },
];

export const SPACE_ACCESS_TIER_BOUNDARY_HINT =
  '三档权限仅管控外部连接器（MCP）与群持久化写操作（如自动任务、看板改单/取消、专职转交）；沙箱工作区模式独立管控隔离容器内的脚本运行与交付物生成，即使在「只读」群下也允许运行分析脚本并生成报告/表格交付物。';

export const SPACE_ACCESS_TIER_SHORT_NOTE =
  '三档权限仅管外部连接器与群写操作；只读档位下仍可运行沙箱分析脚本并生成报告/表格交付物';

export type SpaceWorkspaceMode = 'isolated' | 'readonly';

export const SPACE_WORKSPACE_MODE_LABELS: Record<SpaceWorkspaceMode, string> = {
  isolated: '隔离读写',
  readonly: '只读隔离',
};

export const SPACE_WORKSPACE_MODE_OPTIONS: readonly {
  value: SpaceWorkspaceMode;
  label: string;
  description: string;
}[] = [
  {
    value: 'isolated',
    label: '隔离读写',
    description: '允许在隔离沙箱内运行分析脚本并生成报告/表格交付物',
  },
  {
    value: 'readonly',
    label: '只读隔离',
    description: '仅可读取输入与技能目录，禁止向沙箱工作区写入文件',
  },
];

export const SPACE_WORKSPACE_MODE_HINT =
  '沙箱工作区模式独立管控隔离容器内的脚本运行与交付物生成，不受群「只读」权限限制；“隔离读写”允许运行分析脚本并生成报告/表格交付物，“只读隔离”禁止写入工作区文件。';

export function spaceWorkspaceModeOf(raw?: string | null): SpaceWorkspaceMode {
  return raw === 'readonly' ? 'readonly' : 'isolated';
}

export const SPACE_AMBIENT_TIER_LABELS: Record<SpaceAmbientAccessTier, string> = {
  inherit: '跟随群/成员权限',
  controlled_write: '人工审批',
  read_only: '只读',
};

export const SPACE_AMBIENT_TIER_OPTIONS: readonly AccessTierOption<SpaceAmbientAccessTier>[] = [
  {
    value: 'inherit',
    label: '跟随群/成员权限',
    description: '智能感知触发时沿用群默认或单员权限',
  },
  {
    value: 'controlled_write',
    label: '人工审批',
    description: '智能感知触发时写操作上限为人工审批',
  },
  {
    value: 'read_only',
    label: '只读',
    description: '智能感知触发时仅可执行读工具',
  },
];

/** 群成员智能体与群助手执行权限四选一文案。 */
export const ACCESS_TIER_LABELS: Record<SpaceAccessTier, string> = {
  inherit: '跟随群默认',
  ...SPACE_DEFAULT_TIER_LABELS,
};

export const ACCESS_TIER_OPTIONS: readonly AccessTierOption<SpaceAccessTier>[] = [
  {
    value: 'inherit',
    label: '跟随群默认',
    description: '继承当前协作群的默认权限档位',
  },
  ...SPACE_DEFAULT_TIER_OPTIONS,
];

export function concreteSpaceTierOf(raw?: string | null): SpaceDefaultAccessTier {
  if (raw === 'read_only' || raw === 'controlled_write' || raw === 'auto_approve') {
    return raw;
  }
  return 'controlled_write';
}

export function spaceAccessTierOf(raw?: string | null): SpaceAccessTier {
  if (
    raw === 'inherit' ||
    raw === 'read_only' ||
    raw === 'controlled_write' ||
    raw === 'auto_approve'
  ) {
    return raw;
  }
  return 'inherit';
}

export function ambientAccessTierOf(raw?: string | null): SpaceAmbientAccessTier {
  if (raw === 'inherit' || raw === 'controlled_write' || raw === 'read_only') {
    return raw;
  }
  return 'inherit';
}

export function resolveEffectiveSpaceTier(
  configured: SpaceAccessTier,
  spaceDefault?: string | null,
): SpaceDefaultAccessTier {
  if (configured === 'inherit') return concreteSpaceTierOf(spaceDefault);
  return configured;
}

export function accessTierLabel(tier: SpaceAccessTier): string {
  return ACCESS_TIER_LABELS[tier];
}

export function formatEffectiveTierSummary(
  configured: string | null | undefined,
  effective?: string | null,
  spaceDefault?: string | null,
): string {
  const cfg = spaceAccessTierOf(configured);
  const resolved =
    effective && effective !== 'inherit'
      ? concreteSpaceTierOf(effective)
      : resolveEffectiveSpaceTier(cfg, spaceDefault);
  if (cfg === 'inherit') {
    return `跟随群默认（${SPACE_DEFAULT_TIER_LABELS[resolved]}）`;
  }
  return SPACE_DEFAULT_TIER_LABELS[resolved];
}
