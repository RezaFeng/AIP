import type { ToolEffect } from '@/api/extensions';
import { Badge } from '@/components/ui/badge';

/** 工具的读写属性。 */
export function EffectTag({ effect }: { effect: ToolEffect }) {
  return effect === 'read' ? (
    <Badge
      variant="outline"
      className="border-[var(--nw-success-border)] bg-[var(--nw-success-bg)] font-normal text-[var(--nw-success)]"
    >
      只读
    </Badge>
  ) : (
    <Badge
      variant="outline"
      className="border-[var(--nw-warning-border)] bg-[var(--nw-warning-bg)] font-normal text-[var(--nw-warning)]"
    >
      写操作
    </Badge>
  );
}
