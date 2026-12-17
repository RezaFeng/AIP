import { AlertTriangle, CheckCircle2, Clock3 } from 'lucide-react';
import type { PublicationPreviewResult } from '@/api/governance';
import { Alert, AlertDescription, AlertTitle } from '@/components/ui/alert';
import { Badge } from '@/components/ui/badge';
import { CHAIN_STEP_STATUS_LABELS } from '../labels';
import { DEPENDENCY_RESOURCE_TYPE_LABELS } from './helpers';

interface Props {
  preview: PublicationPreviewResult;
}

export function PreviewResultPanel({ preview }: Props) {
  const chain = preview.approval_chain ?? [];
  const warnings = preview.dependency_warnings ?? [];

  return (
    <div className="flex flex-col gap-3 rounded-lg border border-border bg-card p-4">
      <div className="flex flex-wrap items-center gap-2">
        {preview.mode === 'direct' ? (
          <Badge
            variant="outline"
            className="border-[var(--nw-success-border)] bg-[var(--nw-success-bg)] font-normal text-[var(--nw-success)]"
          >
            <CheckCircle2 className="size-3" />
            免审直发
          </Badge>
        ) : (
          <Badge
            variant="outline"
            className="border-[var(--nw-warning-border)] bg-[var(--nw-warning-bg)] font-normal text-[var(--nw-warning-strong)]"
          >
            <Clock3 className="size-3" />
            需审批生效
          </Badge>
        )}
        {preview.reason && <span className="text-xs text-muted-foreground">{preview.reason}</span>}
      </div>

      {chain.length > 0 && (
        <div className="flex flex-col gap-2">
          <span className="text-xs font-medium text-foreground">审批流程</span>
          <ol className="flex flex-wrap items-center gap-2">
            {chain.map((step, index) => {
              const statusText = step.status ? CHAIN_STEP_STATUS_LABELS[step.status] : undefined;
              return (
                <li
                  key={`${step.org_unit_id}-${index}`}
                  className="inline-flex items-center gap-2 rounded-md border border-border bg-secondary px-3 py-1 text-xs text-foreground"
                >
                  <span className="inline-flex size-4 shrink-0 items-center justify-center rounded-full bg-[var(--nw-primary-subtle)] text-xs font-medium text-[var(--nw-type-accent)]">
                    {index + 1}
                  </span>
                  <span>{step.org_name}</span>
                  {statusText && <span className="text-muted-foreground">{statusText}</span>}
                </li>
              );
            })}
          </ol>
        </div>
      )}

      {warnings.length > 0 && (
        <Alert className="border-[var(--nw-warning-border)] bg-[var(--nw-warning-bg)] text-foreground">
          <AlertTriangle className="text-[var(--nw-warning)]" />
          <AlertTitle className="line-clamp-none text-[var(--nw-warning-strong)]">
            检测到 {warnings.length} 项关联依赖未覆盖当前共享范围
          </AlertTitle>
          <AlertDescription className="flex flex-col gap-2 text-foreground">
            <ul className="flex flex-col gap-2 text-xs">
              {warnings.map((warning) => (
                <li
                  key={`${warning.resource_type}-${warning.resource_id}-${warning.code}`}
                  className="flex flex-wrap items-center gap-2"
                >
                  <Badge
                    variant="outline"
                    className="border-[var(--nw-warning-border)] bg-card font-normal text-[var(--nw-warning-strong)]"
                  >
                    {DEPENDENCY_RESOURCE_TYPE_LABELS[warning.resource_type] ??
                      warning.resource_type}
                  </Badge>
                  <span className="font-medium text-foreground">{warning.name}</span>
                  <span className="text-muted-foreground">{warning.message}</span>
                </li>
              ))}
            </ul>
            <p className="text-xs text-[var(--nw-warning-strong)]">
              当前暂不支持联动提交关联依赖，请先单独发布上述依赖并调整其共享范围，避免获授成员无法正常调用。
            </p>
          </AlertDescription>
        </Alert>
      )}
    </div>
  );
}
