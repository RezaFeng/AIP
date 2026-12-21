import { Users } from 'lucide-react';
import { useCallback, useMemo, useRef, useState } from 'react';
import type { UserDirectoryItem } from '@/api/spaces';
import {
  Combobox,
  ComboboxChip,
  ComboboxChips,
  ComboboxChipsInput,
  ComboboxContent,
  ComboboxEmpty,
  ComboboxItem,
  ComboboxList,
  ComboboxValue,
  useComboboxAnchor,
} from '@/components/ui/combobox';
import { useDebouncedValue } from '@/hooks/useDebouncedValue';
import { cn } from '@/lib/utils';
import { useUserDirectory } from './queries';

export interface UserDirectoryPickerProps {
  id?: string;
  selectedUsers: UserDirectoryItem[];
  onChange: (users: UserDirectoryItem[]) => void;
  excludeUserIds?: number[];
  placeholder?: string;
  emptyText?: string;
  disabled?: boolean;
  dropdownClassName?: string;
  chipsClassName?: string;
}

/** 协作群同事目录选择器：基于 Base UI Combobox 的远程搜索多选芯片框。 */
export function UserDirectoryPicker({
  id,
  selectedUsers,
  onChange,
  excludeUserIds = [],
  placeholder = '输入同事账号或姓名搜索',
  emptyText = '未找到匹配同事',
  disabled = false,
  dropdownClassName,
  chipsClassName,
}: UserDirectoryPickerProps) {
  const containerRef = useRef<HTMLDivElement>(null);
  const anchorRef = useComboboxAnchor();
  const [searchText, setSearchText] = useState('');
  const trimmedSearch = searchText.trim();
  const debouncedQuery = useDebouncedValue(trimmedSearch, 200);
  const effectiveQuery = trimmedSearch ? debouncedQuery : '';
  const directoryQuery = useUserDirectory(effectiveQuery);
  const isSearching = Boolean(
    trimmedSearch && (directoryQuery.isFetching || trimmedSearch !== debouncedQuery),
  );

  const items = useMemo<UserDirectoryItem[]>(() => {
    const excludeSet = new Set(excludeUserIds);
    const seen = new Set<number>();
    const merged: UserDirectoryItem[] = [];

    if (!trimmedSearch) {
      for (const user of selectedUsers) {
        if (!seen.has(user.id)) {
          seen.add(user.id);
          merged.push(user);
        }
      }
      return merged;
    }

    if (!effectiveQuery) {
      return merged;
    }

    for (const user of directoryQuery.data ?? []) {
      if (!excludeSet.has(user.id) && !seen.has(user.id)) {
        seen.add(user.id);
        merged.push(user);
      }
    }

    return merged;
  }, [directoryQuery.data, effectiveQuery, excludeUserIds, selectedUsers, trimmedSearch]);

  const itemToStringLabel = useCallback(
    (user: UserDirectoryItem) => user.nickname || user.username,
    [],
  );
  const isItemEqualToValue = useCallback(
    (a: UserDirectoryItem, b: UserDirectoryItem) => a.id === b.id,
    [],
  );

  return (
    <div ref={containerRef} className="relative w-full">
      <Combobox
        multiple
        disabled={disabled}
        items={items}
        value={selectedUsers}
        inputValue={searchText}
        onOpenChange={(nextOpen) => {
          if (!nextOpen) {
            setSearchText('');
          }
        }}
        onValueChange={(next, details) => {
          // 下拉收起时按 Escape 不清空已选同事，并放行事件冒泡以关闭外层弹窗
          if (details?.reason === 'escape-key') {
            details.allowPropagation();
            return;
          }
          const added = next.length > selectedUsers.length;
          onChange(next);
          if (added) {
            setSearchText('');
          }
        }}
        onInputValueChange={(next, details) => {
          if (details.reason === 'input-change') {
            setSearchText(next);
          } else if (details.reason === 'input-clear' || details.reason === 'clear-press') {
            setSearchText('');
          }
        }}
        isItemEqualToValue={isItemEqualToValue}
        itemToStringLabel={itemToStringLabel}
        filter={null}
      >
        <ComboboxChips
          ref={anchorRef}
          className={cn(
            disabled && 'pointer-events-none cursor-not-allowed bg-muted/60 opacity-60',
            chipsClassName,
          )}
        >
          <ComboboxValue>
            {(selected: UserDirectoryItem[]) => (
              <>
                {selected.map((user) => {
                  const label = user.nickname || user.username;
                  return (
                    <ComboboxChip key={user.id} aria-label={label} showRemove={!disabled}>
                      <span className="truncate">{label}</span>
                    </ComboboxChip>
                  );
                })}
                <ComboboxChipsInput
                  id={id}
                  disabled={disabled}
                  placeholder={selected.length === 0 ? placeholder : '继续搜索同事…'}
                />
              </>
            )}
          </ComboboxValue>
        </ComboboxChips>

        <ComboboxContent anchor={anchorRef} container={containerRef}>
          <ComboboxEmpty>
            {!trimmedSearch ? placeholder : isSearching ? '搜索中…' : emptyText}
          </ComboboxEmpty>
          <ComboboxList className={cn('max-h-44', dropdownClassName)}>
            {(user: UserDirectoryItem) => (
              <ComboboxItem key={user.id} value={user} className="text-xs">
                <div className="flex min-w-0 flex-1 items-center justify-between gap-2">
                  <span className="flex min-w-0 items-center gap-1.5 font-medium text-foreground">
                    <Users className="size-3.5 shrink-0 text-muted-foreground" />
                    <span className="truncate">{user.nickname || user.username}</span>
                  </span>
                  <span className="shrink-0 text-[11px] text-muted-foreground">
                    {user.username}
                  </span>
                </div>
              </ComboboxItem>
            )}
          </ComboboxList>
        </ComboboxContent>
      </Combobox>
    </div>
  );
}
