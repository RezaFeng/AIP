import { Search, X } from 'lucide-react';
import { Input } from '@/components/ui/input';
import { cn } from '@/lib/utils';

interface Props {
  value: string;
  onChange: (value: string) => void;
  placeholder?: string;
  className?: string;
  disabled?: boolean;
  'aria-label'?: string;
}

/** 带前置搜索图标与一键清除按钮的输入框。 */
export function SearchInput({
  value,
  onChange,
  placeholder,
  className,
  disabled,
  'aria-label': ariaLabel,
}: Props) {
  return (
    <div className={cn('relative flex items-center', className)}>
      <Search
        className="pointer-events-none absolute left-3 size-4 text-[var(--nw-text-tertiary)]"
        aria-hidden="true"
      />
      <Input
        value={value}
        disabled={disabled}
        placeholder={placeholder}
        aria-label={ariaLabel ?? placeholder}
        onChange={(e) => onChange(e.target.value)}
        className={cn('pl-9', value && !disabled && 'pr-8')}
      />
      {value && !disabled && (
        <button
          type="button"
          onClick={() => onChange('')}
          aria-label="清除搜索"
          className="absolute right-2 cursor-pointer rounded p-0.5 text-[var(--nw-text-tertiary)] transition-colors hover:bg-accent hover:text-foreground focus-visible:ring-2 focus-visible:ring-ring focus-visible:outline-none"
        >
          <X className="size-3.5" />
        </button>
      )}
    </div>
  );
}
