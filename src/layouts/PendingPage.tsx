import { Layers } from 'lucide-react';
import { Badge } from '@/components/ui/badge';

interface Props {
  title: string;
}

/** 功能尚在开发中的占位页，按交付顺序逐步替换。 */
export function PendingPage({ title }: Props) {
  return (
    <section className="flex h-full min-h-[60vh] flex-col items-center justify-center gap-3 px-4 text-center">
      <span className="inline-flex size-12 items-center justify-center rounded-xl bg-[var(--nw-primary-subtle)] text-primary">
        <Layers className="size-6" />
      </span>
      <h1 className="text-lg font-semibold text-foreground">{title}</h1>
      <Badge variant="secondary" className="text-muted-foreground">
        开发中 · 暂未开放
      </Badge>
    </section>
  );
}
