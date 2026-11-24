import { LoaderCircle } from 'lucide-react';
import { Badge } from '@/components/ui/badge';
import { cn } from '@/lib/utils';

type TestStatusKind = 'testing' | 'passed' | 'failed' | 'neutral';

const toneClasses: Record<Exclude<TestStatusKind, 'testing'>, string> = {
  passed: 'border-[var(--nw-success-border)] bg-[var(--nw-success-bg)] text-[var(--nw-success)]',
  failed: 'border-[var(--nw-error-border)] bg-[var(--nw-error-bg)] text-[var(--nw-error)]',
  neutral: 'border-border bg-muted text-muted-foreground',
};

/** 连接检测与模型测试的统一状态：进行中为加载圈加文字，结果为标签（失败原因可换行）。 */
export function TestStatus({ status, children }: { status: TestStatusKind; children: string }) {
  if (status === 'testing') {
    return (
      <span className="inline-flex shrink-0 items-center gap-1.5 text-xs text-muted-foreground">
        <LoaderCircle
          className="size-3.5 animate-spin text-primary motion-reduce:animate-pulse"
          aria-hidden="true"
        />
        {children}
      </span>
    );
  }
  return (
    <Badge
      variant="outline"
      className={cn('leading-snug font-normal whitespace-normal text-left', toneClasses[status])}
    >
      {children}
    </Badge>
  );
}
