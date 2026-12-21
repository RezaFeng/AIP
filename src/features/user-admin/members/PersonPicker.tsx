import { MemberAvatar } from '@/components/EntityAvatar';
import { SearchInput } from '@/components/SearchInput';
import { Badge } from '@/components/ui/badge';
import { cn } from '@/lib/utils';

export interface PersonItem {
  id: number;
  label: string;
  detail: string;
  /** 不可选时的原因标签（如“已在本单位”）。 */
  disabledReason?: string;
}

interface Props {
  items: PersonItem[];
  loading: boolean;
  keyword: string;
  onKeywordChange: (keyword: string) => void;
  /** 选中的 ID（字符串，空串为未选择）。 */
  value: string;
  onChange: (id: string) => void;
  ariaLabel: string;
  invalid?: boolean;
  disabled?: boolean;
}

/** 可检索的人员单选列表。 */
export function PersonPicker({
  items,
  loading,
  keyword,
  onKeywordChange,
  value,
  onChange,
  ariaLabel,
  invalid,
  disabled,
}: Props) {
  return (
    <div className="flex flex-col gap-2">
      <SearchInput
        value={keyword}
        onChange={onKeywordChange}
        placeholder="搜索用户名、昵称或邮箱"
        disabled={disabled}
      />
      <ul
        aria-label={ariaLabel}
        className={cn(
          'flex max-h-56 flex-col gap-0.5 overflow-y-auto rounded-lg border bg-card p-1',
          invalid ? 'border-destructive' : 'border-border',
        )}
      >
        {items.length === 0 && (
          <li className="px-3 py-6 text-center text-sm text-muted-foreground">
            {loading ? '加载中…' : '没有匹配的账号'}
          </li>
        )}
        {items.map((item) => {
          const selected = value === String(item.id);
          return (
            <li key={item.id}>
              <button
                type="button"
                disabled={disabled || Boolean(item.disabledReason)}
                aria-pressed={selected}
                onClick={() => onChange(String(item.id))}
                className={cn(
                  'flex w-full cursor-pointer items-center gap-3 rounded-md px-2 py-1.5 text-left transition-colors outline-none focus-visible:ring-2 focus-visible:ring-ring disabled:cursor-not-allowed disabled:opacity-60',
                  selected ? 'bg-[var(--nw-primary-subtle)]' : 'hover:bg-accent/60',
                )}
              >
                <MemberAvatar name={item.label} kind="human" size="sm" />
                <span className="min-w-0 flex-1">
                  <span className="block truncate text-sm text-foreground">{item.label}</span>
                  <span className="block truncate font-mono text-xs text-muted-foreground">
                    {item.detail}
                  </span>
                </span>
                {item.disabledReason && (
                  <Badge variant="outline" className="font-normal text-muted-foreground">
                    {item.disabledReason}
                  </Badge>
                )}
              </button>
            </li>
          );
        })}
      </ul>
    </div>
  );
}
