import { Badge } from '@/components/ui/badge';
import { adminNav } from './navigation';
import { Shell } from './Shell';

export function AdminLayout() {
  return (
    <Shell
      items={adminNav}
      navWidth={208}
      badge={
        <Badge
          variant="outline"
          className="border-[var(--nw-primary-border)] bg-[var(--nw-primary-subtle)] font-medium text-[var(--nw-type-accent)]"
        >
          管理控制台
        </Badge>
      }
      switchTo={{ label: '返回工作台', path: '/' }}
    />
  );
}
