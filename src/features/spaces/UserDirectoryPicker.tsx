import { Users, X } from 'lucide-react';
import { useState } from 'react';
import type { UserDirectoryItem } from '@/api/spaces';
import { Badge } from '@/components/ui/badge';
import { Input } from '@/components/ui/input';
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

/** 协作群同事目录选择器：搜索框、候选下拉列表与已选成员标签。 */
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
  const [query, setQuery] = useState('');
  const directoryQuery = useUserDirectory(query);
  const excludeSet = new Set(excludeUserIds);
  const candidates = (directoryQuery.data ?? []).filter(
    (user) => !excludeSet.has(user.id) && !selectedUsers.some((item) => item.id === user.id),
  );

  const handleSelect = (user: UserDirectoryItem) => {
    if (selectedUsers.some((item) => item.id === user.id)) return;
    onChange([...selectedUsers, user]);
    setQuery('');
  };

  const handleRemove = (userId: number) => {
    onChange(selectedUsers.filter((item) => item.id !== userId));
  };

  return (
    <div className="flex flex-col gap-2">
      <div className="relative">
        <Input
          id={id}
          value={query}
          disabled={disabled}
          onChange={(e) => setQuery(e.target.value)}
          placeholder={placeholder}
        />
        {query.trim().length > 0 && (
          <div
            className={cn(
              'mt-1 max-h-44 overflow-y-auto rounded-lg border border-border bg-popover p-1 shadow-md',
              dropdownClassName,
            )}
          >
            {directoryQuery.isFetching ? (
              <div className="px-2.5 py-2 text-xs text-muted-foreground">搜索中…</div>
            ) : candidates.length === 0 ? (
              <div className="px-2.5 py-2 text-xs text-muted-foreground">{emptyText}</div>
            ) : (
              candidates.map((user) => (
                <button
                  key={user.id}
                  type="button"
                  onClick={() => handleSelect(user)}
                  className="flex w-full cursor-pointer items-center justify-between gap-2 rounded-md px-2.5 py-1.5 text-left text-xs transition-colors hover:bg-accent"
                >
                  <span className="flex items-center gap-1.5 font-medium text-foreground">
                    <Users className="size-3.5 text-muted-foreground" />
                    {user.nickname || user.username}
                  </span>
                  <span className="text-[11px] text-muted-foreground">{user.username}</span>
                </button>
              ))
            )}
          </div>
        )}
      </div>

      {selectedUsers.length > 0 && (
        <div className={cn('flex flex-wrap gap-1.5', chipsClassName)}>
          {selectedUsers.map((user) => {
            const label = user.nickname || user.username;
            return (
              <Badge
                key={user.id}
                variant="outline"
                className="gap-1 bg-muted font-normal text-foreground"
              >
                <span>{label}</span>
                <button
                  type="button"
                  disabled={disabled}
                  aria-label={`移除 ${label}`}
                  onClick={() => handleRemove(user.id)}
                  className="cursor-pointer text-muted-foreground hover:text-foreground disabled:cursor-not-allowed disabled:opacity-50"
                >
                  <X className="size-3" />
                </button>
              </Badge>
            );
          })}
        </div>
      )}
    </div>
  );
}
