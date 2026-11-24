import { spring, useShouldReduceMotion, useTempoTransition } from '@animate-ui/react/utils/motion';
import { Check, ChevronDown, X } from 'lucide-react';
import { AnimatePresence, motion } from 'motion/react';
import { useState, type ReactNode } from 'react';
import { Badge } from '@/components/ui/badge';
import {
  Command,
  CommandEmpty,
  CommandGroup,
  CommandInput,
  CommandItem,
  CommandList,
} from '@/components/ui/command';
import { Popover, PopoverContent, PopoverTrigger } from '@/components/ui/popover';
import { cn } from '@/lib/utils';

export interface MultiSelectOption<T extends string | number = string | number> {
  value: T;
  label: string;
  description?: string;
  disabled?: boolean;
  extra?: ReactNode;
}

export interface MultiSelectGroup<T extends string | number = string | number> {
  label: string;
  options: MultiSelectOption<T>[];
}

interface Props<T extends string | number> {
  value: T[];
  onChange: (next: T[]) => void;
  groups?: MultiSelectGroup<T>[];
  options?: MultiSelectOption<T>[];
  placeholder?: string;
  searchPlaceholder?: string;
  emptyText?: string;
  allowClear?: boolean;
  disabled?: boolean;
  invalid?: boolean;
  className?: string;
  renderOption?: (option: MultiSelectOption<T>, selected: boolean) => ReactNode;
}

/** 支持分组与关键词过滤的多选下拉组件。 */
export function MultiSelect<T extends string | number>({
  value,
  onChange,
  groups,
  options,
  placeholder = '请选择',
  searchPlaceholder = '搜索选项…',
  emptyText = '没有匹配的选项',
  allowClear = true,
  disabled = false,
  invalid = false,
  className,
  renderOption,
}: Props<T>) {
  const [open, setOpen] = useState(false);
  const reduce = useShouldReduceMotion();
  const reflow = useTempoTransition(spring.reflow);

  const normalizedGroups: MultiSelectGroup<T>[] =
    groups ?? (options ? [{ label: '', options }] : []);
  const allOptions = normalizedGroups.flatMap((g) => g.options);
  const byValue = new Map(allOptions.map((o) => [o.value, o]));
  const selectedSet = new Set(value);

  const toggle = (itemValue: T) => {
    onChange(
      selectedSet.has(itemValue) ? value.filter((v) => v !== itemValue) : [...value, itemValue],
    );
  };

  return (
    <Popover open={open && !disabled} onOpenChange={(next) => !disabled && setOpen(next)}>
      <PopoverTrigger asChild>
        <div
          role="combobox"
          tabIndex={disabled ? -1 : 0}
          aria-expanded={open}
          aria-disabled={disabled}
          aria-invalid={invalid}
          onKeyDown={(e) => {
            if (disabled) return;
            if (e.key === 'Enter' || e.key === ' ' || e.key === 'ArrowDown') {
              e.preventDefault();
              setOpen(true);
            }
          }}
          className={cn(
            'flex min-h-9 w-full cursor-pointer items-center justify-between gap-2 rounded-md border border-input bg-background px-3 py-1.5 text-sm shadow-xs transition-colors outline-none focus-visible:border-ring focus-visible:ring-[3px] focus-visible:ring-ring/50',
            invalid && 'border-destructive ring-[3px] ring-destructive/20',
            disabled && 'pointer-events-none cursor-not-allowed bg-muted/60 opacity-60',
            className,
          )}
        >
          <div className="flex min-w-0 flex-1 flex-wrap items-center gap-1.5">
            {value.length === 0 ? (
              <span className="truncate text-muted-foreground">{placeholder}</span>
            ) : (
              <AnimatePresence initial={false}>
                {value.map((item) => {
                  const option = byValue.get(item);
                  const label = option?.label ?? String(item);
                  return (
                    <motion.span
                      key={String(item)}
                      layout={!reduce}
                      initial={{ opacity: 0, scale: reduce ? 1 : 0.9 }}
                      animate={{ opacity: 1, scale: 1 }}
                      exit={{ opacity: 0, scale: reduce ? 1 : 0.9 }}
                      transition={reflow}
                    >
                      <Badge
                        variant="secondary"
                        className="max-w-[200px] gap-1 pr-1 font-normal text-foreground"
                      >
                        <span className="truncate">{label}</span>
                        {!disabled && (
                          <button
                            type="button"
                            aria-label={`移除 ${label}`}
                            onMouseDown={(e) => {
                              e.preventDefault();
                              e.stopPropagation();
                            }}
                            onClick={(e) => {
                              e.stopPropagation();
                              toggle(item);
                            }}
                            className="cursor-pointer rounded-xs p-0.5 text-muted-foreground hover:bg-accent hover:text-foreground"
                          >
                            <X className="size-3" />
                          </button>
                        )}
                      </Badge>
                    </motion.span>
                  );
                })}
              </AnimatePresence>
            )}
          </div>
          <div className="flex shrink-0 items-center gap-1 text-muted-foreground">
            {allowClear && value.length > 0 && !disabled && (
              <button
                type="button"
                aria-label="清空所选"
                onMouseDown={(e) => {
                  e.preventDefault();
                  e.stopPropagation();
                }}
                onClick={(e) => {
                  e.stopPropagation();
                  onChange([]);
                }}
                className="cursor-pointer rounded p-0.5 hover:bg-accent hover:text-foreground"
              >
                <X className="size-3.5" />
              </button>
            )}
            <ChevronDown
              className={cn('size-4 transition-transform duration-200', open && 'rotate-180')}
            />
          </div>
        </div>
      </PopoverTrigger>
      <PopoverContent align="start" className="w-[var(--radix-popover-trigger-width)] p-0">
        <Command>
          <CommandInput placeholder={searchPlaceholder} />
          <CommandList>
            <CommandEmpty>{emptyText}</CommandEmpty>
            {normalizedGroups.map((group) => (
              <CommandGroup key={group.label || '_default'} heading={group.label || undefined}>
                {group.options.map((option) => {
                  const selected = selectedSet.has(option.value);
                  return (
                    <CommandItem
                      key={String(option.value)}
                      value={`${option.label} ${option.description ?? ''}`}
                      disabled={option.disabled}
                      onSelect={() => toggle(option.value)}
                      className="flex items-center justify-between gap-2"
                    >
                      <div className="min-w-0 flex-1">
                        {renderOption ? (
                          renderOption(option, selected)
                        ) : (
                          <div className="flex items-center justify-between gap-2">
                            <span className="truncate">{option.label}</span>
                            {option.extra}
                          </div>
                        )}
                      </div>
                      <Check
                        className={cn(
                          'size-4 shrink-0 text-primary transition-opacity',
                          selected ? 'opacity-100' : 'opacity-0',
                        )}
                      />
                    </CommandItem>
                  );
                })}
              </CommandGroup>
            ))}
          </CommandList>
        </Command>
      </PopoverContent>
    </Popover>
  );
}
