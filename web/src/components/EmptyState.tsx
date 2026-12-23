import { Inbox } from 'lucide-react';
import type { ReactNode } from 'react';
import { cn } from '@/lib/utils';

interface Props {
  icon?: ReactNode;
  title?: ReactNode;
  description?: ReactNode;
  action?: ReactNode;
  compact?: boolean;
  className?: string;
}

/** 列表为空、尚未配置或未选择对象时的统一空状态占位。 */
export function EmptyState({
  icon,
  title,
  description,
  action,
  compact = false,
  className,
}: Props) {
  return (
    <div
      className={cn(
        'flex flex-col items-center justify-center gap-3 px-4 text-center',
        compact ? 'py-8' : 'py-16',
        className,
      )}
    >
      <div className="inline-flex size-12 items-center justify-center rounded-xl bg-muted text-muted-foreground">
        {icon ?? <Inbox className="size-6" />}
      </div>
      {title && <div className="text-base font-semibold text-foreground">{title}</div>}
      {description && <div className="max-w-md text-sm text-muted-foreground">{description}</div>}
      {action && (
        <div className="mt-1 flex flex-wrap items-center justify-center gap-2">{action}</div>
      )}
    </div>
  );
}
