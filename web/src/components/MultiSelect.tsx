import { X } from 'lucide-react';
import { useCallback, useMemo, useRef, type ReactNode } from 'react';
import {
  Combobox,
  ComboboxChip,
  ComboboxChips,
  ComboboxChipsInput,
  ComboboxCollection,
  ComboboxContent,
  ComboboxEmpty,
  ComboboxGroup,
  ComboboxGroupLabel,
  ComboboxItem,
  ComboboxList,
  ComboboxTrigger,
  ComboboxValue,
  useComboboxAnchor,
  useComboboxFilter,
} from '@/components/ui/combobox';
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

interface ComboboxGroupData<T extends string | number> {
  value: string;
  items: MultiSelectOption<T>[];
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

/** 支持分组、搜索过滤、标签 FLIP 重排与悬停滑移的多选下拉组件（基于 Animate UI Base UI Combobox）。 */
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
  const containerRef = useRef<HTMLDivElement>(null);
  const anchorRef = useComboboxAnchor();
  const { contains } = useComboboxFilter();

  const comboboxGroups = useMemo<ComboboxGroupData<T>[]>(() => {
    const raw = groups ?? (options ? [{ label: '', options }] : []);
    return raw.map((g) => ({ value: g.label, items: g.options }));
  }, [groups, options]);

  const byValue = useMemo(() => {
    const map = new Map<T, MultiSelectOption<T>>();
    for (const g of comboboxGroups) {
      for (const o of g.items) map.set(o.value, o);
    }
    return map;
  }, [comboboxGroups]);

  const selectedSet = useMemo(() => new Set(value), [value]);

  const selectedItems = useMemo(
    () =>
      value.map(
        (v) => byValue.get(v) ?? ({ value: v, label: String(v) } satisfies MultiSelectOption<T>),
      ),
    [value, byValue],
  );

  const handleValueChange = useCallback(
    (next: MultiSelectOption<T>[]) => onChange(next.map((item) => item.value)),
    [onChange],
  );

  const itemToStringLabel = useCallback((item: MultiSelectOption<T>) => item.label, []);

  const isItemEqualToValue = useCallback(
    (a: MultiSelectOption<T>, b: MultiSelectOption<T>) => a.value === b.value,
    [],
  );

  const filterOption = useCallback(
    (item: MultiSelectOption<T>, query: string) =>
      contains(item.label, query) || (item.description ? contains(item.description, query) : false),
    [contains],
  );

  return (
    <div ref={containerRef} className="relative w-full">
      <Combobox
        multiple
        disabled={disabled}
        items={comboboxGroups}
        value={selectedItems}
        onValueChange={handleValueChange}
        itemToStringLabel={itemToStringLabel}
        isItemEqualToValue={isItemEqualToValue}
        filter={filterOption}
      >
        <ComboboxChips
          ref={anchorRef}
          aria-invalid={invalid}
          className={cn(
            disabled && 'pointer-events-none cursor-not-allowed bg-muted/60 opacity-60',
            className,
          )}
        >
          <ComboboxValue>
            {(selected: MultiSelectOption<T>[]) => (
              <>
                {selected.map((option) => (
                  <ComboboxChip
                    key={String(option.value)}
                    aria-label={option.label}
                    showRemove={!disabled}
                  >
                    <span className="truncate">{option.label}</span>
                  </ComboboxChip>
                ))}
                <ComboboxChipsInput
                  placeholder={selected.length === 0 ? placeholder : searchPlaceholder}
                  aria-label={placeholder}
                  disabled={disabled}
                />
              </>
            )}
          </ComboboxValue>

          <div className="ml-auto flex shrink-0 items-center gap-1 pl-1">
            {allowClear && value.length > 0 && !disabled && (
              <button
                type="button"
                aria-label="清空所选"
                onMouseDown={(e) => e.preventDefault()}
                onClick={(e) => {
                  e.stopPropagation();
                  onChange([]);
                }}
                className="cursor-pointer rounded p-0.5 text-muted-foreground hover:bg-accent hover:text-foreground"
              >
                <X className="size-3.5" />
              </button>
            )}
            <ComboboxTrigger disabled={disabled} aria-label="展开选项" />
          </div>
        </ComboboxChips>

        <ComboboxContent anchor={anchorRef} container={containerRef}>
          <ComboboxEmpty>{emptyText}</ComboboxEmpty>
          <ComboboxList>
            {(group: ComboboxGroupData<T>, index: number) => (
              <ComboboxGroup key={group.value || `_group_${index}`} items={group.items}>
                {group.value && <ComboboxGroupLabel>{group.value}</ComboboxGroupLabel>}
                <ComboboxCollection>
                  {(option: MultiSelectOption<T>) => (
                    <ComboboxItem
                      key={String(option.value)}
                      value={option}
                      disabled={option.disabled}
                    >
                      <div className="min-w-0 flex-1">
                        {renderOption ? (
                          renderOption(option, selectedSet.has(option.value))
                        ) : (
                          <div className="flex items-center justify-between gap-2">
                            <span className="truncate">{option.label}</span>
                            {option.extra}
                          </div>
                        )}
                      </div>
                    </ComboboxItem>
                  )}
                </ComboboxCollection>
              </ComboboxGroup>
            )}
          </ComboboxList>
        </ComboboxContent>
      </Combobox>
    </div>
  );
}
