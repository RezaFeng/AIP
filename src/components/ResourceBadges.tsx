import type { AssetOwnerScope, AssetPublishStatus } from '@/api/governance';
import { Badge } from '@/components/ui/badge';
import { cn } from '@/lib/utils';

export const OWNER_SCOPE_LABELS: Record<AssetOwnerScope, string> = {
  platform: '平台级',
  tenant: '单位级',
};

export const PUBLISH_STATUS_LABELS: Record<AssetPublishStatus, string> = {
  draft: '草稿',
  pending_approval: '审批中',
  published: '已发布',
  published_with_draft: '待发布更新',
};

export const SHARE_SCOPE_LABELS: Record<string, string> = {
  private: '仅自己',
  scoped: '定向共享',
  tenant: '全单位共享',
  platform: '平台共享',
};

export function shareScopeLabel(scope?: string | null): string {
  if (!scope) return SHARE_SCOPE_LABELS.private;
  return SHARE_SCOPE_LABELS[scope] ?? scope;
}

export function OwnerScopeBadge({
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
      {OWNER_SCOPE_LABELS[scope]}
    </Badge>
  );
}

export function PublishStatusBadge({
  status,
  version,
  className,
}: {
  status: AssetPublishStatus;
  version?: number | null;
  className?: string;
}) {
  const tone =
    status === 'published'
      ? 'border-[var(--nw-success-border)] bg-[var(--nw-success-bg)] text-[var(--nw-success)]'
      : status === 'published_with_draft' || status === 'pending_approval'
        ? 'border-[var(--nw-warning-border)] bg-[var(--nw-warning-bg)] text-[var(--nw-warning-strong)]'
        : 'border-border bg-muted text-muted-foreground';

  const suffix =
    version != null && (status === 'published' || status === 'published_with_draft')
      ? ` v${version}`
      : '';

  return (
    <Badge variant="outline" className={cn('font-normal', tone, className)}>
      {PUBLISH_STATUS_LABELS[status]}
      {suffix}
    </Badge>
  );
}
