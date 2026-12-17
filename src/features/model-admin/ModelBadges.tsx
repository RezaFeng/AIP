import type { AssetOwnerScope } from '@/api/governance';
import type { Model } from '@/api/models';
import { Badge } from '@/components/ui/badge';
import { cn } from '@/lib/utils';
import {
  capabilityLabels,
  capabilityOrder,
  effectiveCapabilitiesOf,
  modelKindLabels,
  modelOwnerScopeLabels,
} from './labels';

export function ModelOwnerScopeBadge({
  scope,
  className,
}: {
  scope: AssetOwnerScope;
  className?: string;
}) {
  return (
    <Badge
      variant="outline"
      className={cn(
        'font-normal',
        scope === 'platform'
          ? 'border-[var(--nw-primary-border)] bg-[var(--nw-primary-subtle)] text-[var(--nw-type-accent)]'
          : 'border-border bg-secondary text-muted-foreground',
        className,
      )}
    >
      {modelOwnerScopeLabels[scope] ?? scope}
    </Badge>
  );
}

export function ModelCapabilityBadges({ model }: { model: Model }) {
  const capsSet = new Set(effectiveCapabilitiesOf(model));
  const capabilities = capabilityOrder.filter((c) => capsSet.has(c));

  if (capabilities.length === 0) {
    return (
      <Badge
        variant="outline"
        className="rounded-full border-border bg-secondary font-normal text-foreground"
      >
        {modelKindLabels[model.model_kind]}
      </Badge>
    );
  }

  return (
    <div
      data-model-capabilities={model.id}
      className="flex max-w-[260px] flex-wrap items-center gap-1.5"
    >
      {capabilities.map((cap) => (
        <Badge
          key={cap}
          variant="outline"
          data-capability={cap}
          className="rounded-full border-border bg-secondary font-normal text-foreground"
        >
          {capabilityLabels[cap]}
        </Badge>
      ))}
    </div>
  );
}
