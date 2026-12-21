import type { SpaceAccessTier, SpaceAmbientAccessTier, SpaceDefaultAccessTier } from '@/api/spaces';
import { Badge } from '@/components/ui/badge';
import {
  Select,
  SelectContent,
  SelectItem,
  SelectTrigger,
  SelectValue,
} from '@/components/ui/select';
import {
  ACCESS_TIER_OPTIONS,
  formatEffectiveTierSummary,
  SPACE_AMBIENT_TIER_LABELS,
  SPACE_AMBIENT_TIER_OPTIONS,
  SPACE_DEFAULT_TIER_LABELS,
  SPACE_DEFAULT_TIER_OPTIONS,
} from './spacePolicies';

interface BaseSelectProps {
  id?: string;
  ariaLabel?: string;
  disabled?: boolean;
  size?: 'sm' | 'default';
  align?: 'start' | 'center' | 'end';
  triggerClassName?: string;
}

export interface SpaceDefaultTierSelectProps extends BaseSelectProps {
  value: SpaceDefaultAccessTier;
  onValueChange: (value: SpaceDefaultAccessTier) => void;
}

/** 协作群默认权限档位选择器（只读 / 人工审批 / 自动审批）。 */
export function SpaceDefaultTierSelect({
  value,
  onValueChange,
  id,
  ariaLabel,
  disabled,
  size,
  align,
  triggerClassName = 'w-full',
}: SpaceDefaultTierSelectProps) {
  return (
    <Select
      value={value}
      disabled={disabled}
      onValueChange={(val) => val && onValueChange(val as SpaceDefaultAccessTier)}
    >
      <SelectTrigger id={id} size={size} aria-label={ariaLabel} className={triggerClassName}>
        <SelectValue>{SPACE_DEFAULT_TIER_LABELS[value]}</SelectValue>
      </SelectTrigger>
      <SelectContent align={align}>
        {SPACE_DEFAULT_TIER_OPTIONS.map((opt) => (
          <SelectItem key={opt.value} value={opt.value}>
            {opt.label}
          </SelectItem>
        ))}
      </SelectContent>
    </Select>
  );
}

export interface SpaceAmbientTierSelectProps extends BaseSelectProps {
  value: SpaceAmbientAccessTier;
  onValueChange: (value: SpaceAmbientAccessTier) => void;
}

/** 智能感知权限上限选择器。 */
export function SpaceAmbientTierSelect({
  value,
  onValueChange,
  id,
  ariaLabel,
  disabled,
  size,
  align,
  triggerClassName = 'w-full',
}: SpaceAmbientTierSelectProps) {
  return (
    <Select
      value={value}
      disabled={disabled}
      onValueChange={(val) => val && onValueChange(val as SpaceAmbientAccessTier)}
    >
      <SelectTrigger id={id} size={size} aria-label={ariaLabel} className={triggerClassName}>
        <SelectValue>{SPACE_AMBIENT_TIER_LABELS[value]}</SelectValue>
      </SelectTrigger>
      <SelectContent align={align}>
        {SPACE_AMBIENT_TIER_OPTIONS.map((opt) => (
          <SelectItem key={opt.value} value={opt.value}>
            {opt.label}
          </SelectItem>
        ))}
      </SelectContent>
    </Select>
  );
}

export interface SpaceAgentTierSelectProps extends BaseSelectProps {
  value: SpaceAccessTier;
  defaultAccessTier: SpaceDefaultAccessTier;
  effectiveAccessTier?: string | null;
  labelPrefix?: string;
  onValueChange: (value: SpaceAccessTier) => void;
}

/** 群内 AI员工 / 群助手执行权限档位选择器（含“跟随群默认”生效摘要提示）。 */
export function SpaceAgentTierSelect({
  value,
  defaultAccessTier,
  effectiveAccessTier,
  labelPrefix,
  onValueChange,
  id,
  ariaLabel,
  disabled,
  size,
  align,
  triggerClassName = 'w-full',
}: SpaceAgentTierSelectProps) {
  const summary = formatEffectiveTierSummary(value, effectiveAccessTier, defaultAccessTier);
  return (
    <Select
      value={value}
      disabled={disabled}
      onValueChange={(val) => val && onValueChange(val as SpaceAccessTier)}
    >
      <SelectTrigger id={id} size={size} aria-label={ariaLabel} className={triggerClassName}>
        <SelectValue>{labelPrefix ? `${labelPrefix}${summary}` : summary}</SelectValue>
      </SelectTrigger>
      <SelectContent align={align}>
        {ACCESS_TIER_OPTIONS.map((opt) => (
          <SelectItem key={opt.value} value={opt.value}>
            {opt.value === 'inherit'
              ? `跟随群默认（${SPACE_DEFAULT_TIER_LABELS[defaultAccessTier]}）`
              : opt.label}
          </SelectItem>
        ))}
      </SelectContent>
    </Select>
  );
}

/** 实际生效权限档位徽标。 */
export function SpaceEffectiveTierBadge({ tier }: { tier: SpaceDefaultAccessTier }) {
  return (
    <Badge
      variant="outline"
      className="h-5 border-[var(--nw-primary-border)] bg-[var(--nw-primary-subtle)] px-1.5 text-[11px] font-normal text-[var(--nw-type-accent)]"
    >
      实际生效：{SPACE_DEFAULT_TIER_LABELS[tier]}
    </Badge>
  );
}
