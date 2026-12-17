import { Trash2 } from 'lucide-react';
import type { ResourceGrant, ResourceType } from '@/api/governance';
import { EmptyState } from '@/components/EmptyState';
import { Badge } from '@/components/ui/badge';
import { Button } from '@/components/ui/button';
import { Skeleton } from '@/components/ui/skeleton';
import { formatTime } from '@/utils/format';
import { ACCESS_LEVEL_LABELS, GRANTEE_TYPE_LABELS } from '../labels';
import { extractPolicyTags } from './helpers';

interface Props {
  resourceType: ResourceType;
  grants: ResourceGrant[];
  loading: boolean;
  canOperate: boolean;
  busy: boolean;
  onRevoke: (grant: ResourceGrant) => void;
}

export function ActiveGrantsSection({
  resourceType,
  grants,
  loading,
  canOperate,
  busy,
  onRevoke,
}: Props) {
  return (
    <section className="flex flex-col gap-3">
      <div className="flex items-center justify-between gap-2">
        <h3 className="text-sm font-semibold text-foreground">当前生效授权（{grants.length}）</h3>
      </div>

      {loading ? (
        <div className="flex flex-col gap-2">
          <Skeleton className="h-12 w-full" />
          <Skeleton className="h-12 w-full" />
        </div>
      ) : grants.length === 0 ? (
        <EmptyState compact description="当前发布层暂无生效授权" />
      ) : (
        <ul className="divide-y divide-border rounded-lg border border-border bg-card">
          {grants.map((grant) => {
            const policyTags = extractPolicyTags(resourceType, grant.policy_payload);
            const displayName =
              grant.grantee_name ||
              (grant.grantee_type === 'platform_all' ? '平台全部单位与成员' : grant.grantee_id);

            return (
              <li key={grant.id} className="flex items-start justify-between gap-3 px-4 py-3">
                <div className="min-w-0 flex-1">
                  <div className="flex flex-wrap items-center gap-2">
                    <Badge
                      variant="outline"
                      className="border-border bg-secondary font-normal text-muted-foreground"
                    >
                      {GRANTEE_TYPE_LABELS[grant.grantee_type]}
                    </Badge>
                    <span className="truncate text-sm font-medium text-foreground">
                      {displayName}
                    </span>
                    {grant.grantee_detail && (
                      <span className="font-mono text-xs text-muted-foreground">
                        {grant.grantee_detail}
                      </span>
                    )}
                    <Badge
                      variant="outline"
                      className="border-[var(--nw-primary-border)] bg-[var(--nw-primary-subtle)] font-normal text-[var(--nw-type-accent)]"
                    >
                      {ACCESS_LEVEL_LABELS[grant.access_level]}
                    </Badge>
                  </div>

                  {policyTags.length > 0 && (
                    <div className="mt-2 flex flex-wrap items-center gap-2">
                      {policyTags.map((tag) => (
                        <Badge
                          key={tag}
                          variant="outline"
                          className="border-border bg-muted font-normal text-muted-foreground"
                        >
                          {tag}
                        </Badge>
                      ))}
                    </div>
                  )}

                  <div className="mt-2 flex flex-wrap items-center gap-3 text-xs text-muted-foreground">
                    <span>授予于 {formatTime(grant.created_at)}</span>
                    {grant.expires_at && <span>有效期至 {formatTime(grant.expires_at)}</span>}
                  </div>
                </div>

                {canOperate && (
                  <Button
                    type="button"
                    variant="ghost"
                    size="xs"
                    disabled={busy}
                    className="shrink-0 text-destructive hover:text-destructive"
                    onClick={() => onRevoke(grant)}
                  >
                    <Trash2 className="size-3.5" />
                    撤销
                  </Button>
                )}
              </li>
            );
          })}
        </ul>
      )}
    </section>
  );
}
