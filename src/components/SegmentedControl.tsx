import type { ReactNode } from 'react';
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

/** 分段控制器：底层由 Animate UI ToggleGroup 驱动滑移高亮。 */
export function SegmentedControl<T extends string>({
  value,
  onChange,
  options,
  block = false,
  size = 'default',
  className,
  'aria-label': ariaLabel,
}: Props<T>) {
  return (
    <ToggleGroup
      type="single"
      value={value}
      aria-label={ariaLabel}
      onValueChange={(next) => {
        if (next) onChange(next as T);
      }}
      spacing={1}
      className={cn('rounded-md bg-muted p-0.5', block && 'w-full', className)}
    >
      {options.map((option) => (
        <ToggleGroupItem
          key={option.value}
          value={option.value}
          disabled={option.disabled}
          className={cn(
            'cursor-pointer rounded-sm border-0 bg-transparent font-normal text-muted-foreground shadow-none hover:bg-transparent hover:text-foreground data-[state=on]:bg-background data-[state=on]:font-medium data-[state=on]:text-foreground data-[state=on]:shadow-xs',
            block && 'flex-1',
            size === 'sm' ? 'h-7 px-2.5 text-xs' : 'h-8 px-3 text-sm',
          )}
        >
          {option.label}
        </ToggleGroupItem>
      ))}
    </ToggleGroup>
  );
}
