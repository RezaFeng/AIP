import {
  transition as motionTransition,
  useShouldReduceMotion,
  useTempoTransition,
} from '@animate-ui/react/utils/motion';
import { motion } from 'motion/react';
import { useId, type ReactNode } from 'react';
import { ToggleGroup, ToggleGroupItem } from '@/components/ui/toggle-group';
import { cn } from '@/lib/utils';

export interface SegmentedOption<T extends string> {
  value: T;
  label: ReactNode;
  disabled?: boolean;
}

interface Props<T extends string> {
  value: T;
  onChange: (value: T) => void;
  options: SegmentedOption<T>[];
  block?: boolean;
  size?: 'default' | 'sm';
  className?: string;
  'aria-label'?: string;
}

/** 分段控制器：复用 ToggleGroup 语义并由共享 layoutId 驱动胶囊滑移高亮。 */
export function SegmentedControl<T extends string>({
  value,
  onChange,
  options,
  block = false,
  size = 'default',
  className,
  'aria-label': ariaLabel,
}: Props<T>) {
  const indicatorId = useId();
  const reduce = useShouldReduceMotion();
  const pillTransition = useTempoTransition(motionTransition.menu);

  return (
    <ToggleGroup
      value={[value]}
      aria-label={ariaLabel}
      onValueChange={(next) => {
        if (next[0]) onChange(next[0] as T);
      }}
      spacing={1}
      className={cn('rounded-lg bg-muted p-0.5', block && 'w-full', className)}
    >
      {options.map((option) => {
        const active = option.value === value;
        return (
          <ToggleGroupItem
            key={option.value}
            value={option.value}
            disabled={option.disabled}
            className={cn(
              'relative z-0 cursor-pointer rounded-md border-0 bg-transparent font-normal text-muted-foreground shadow-none hover:bg-transparent hover:text-foreground data-pressed:bg-transparent data-pressed:font-medium data-pressed:text-foreground data-pressed:shadow-none',
              block && 'flex-1',
              size === 'sm' ? 'h-7 px-2.5 text-xs' : 'h-8 px-3 text-sm',
            )}
          >
            {active && (
              <motion.span
                layoutId={indicatorId}
                aria-hidden="true"
                transition={reduce ? motionTransition.instant : pillTransition}
                className="pointer-events-none absolute inset-0 -z-10 rounded-md bg-card shadow-xs"
              />
            )}
            <span className="relative z-10">{option.label}</span>
          </ToggleGroupItem>
        );
      })}
    </ToggleGroup>
  );
}
