import type { ReactNode } from 'react';
import { cn } from '@/lib/utils';

export interface InfoItem {
  key?: string;
  label: ReactNode;
  value: ReactNode;
}

interface Props {
  items: InfoItem[];
  className?: string;
}

/** 浅底只读键值对面板，用于确认弹窗、抽屉详情与移动端表格卡片。 */
export function InfoPanel({ items, className }: Props) {
  return (
    <dl className={cn('flex flex-col gap-2 rounded-md bg-muted px-4 py-3 text-sm', className)}>
      {items.map((item, index) => (
        <div key={item.key ?? index} className="flex items-baseline justify-between gap-4">
          <dt className="shrink-0 text-muted-foreground">{item.label}</dt>
          <dd className="min-w-0 text-end break-all text-foreground">{item.value}</dd>
        </div>
      ))}
    </dl>
  );
}
