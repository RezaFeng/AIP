import { Pencil } from 'lucide-react';
import type { Capability, ModelParams } from '@/api/models';
import { Button } from '@/components/ui/button';
import { Checkbox } from '@/components/ui/checkbox';
import { cn } from '@/lib/utils';
import { capabilityLabels, formatContextLength, modelKindLabels } from './labels';
import type { TestOutcome } from './testing';
import { TestStatus } from './TestStatus';

interface Props {
  name: string;
  externalId: string;
  params: {
    model_kind?: ModelParams['model_kind'];
    capabilities?: Capability[];
    capability_overrides?: Record<string, boolean>;
    context_window?: number | null;
    effective_context_window?: number | null;
    standard_model?: string | null;
  };
  /** 以下为选择阶段使用。 */
  added?: boolean;
  active?: boolean;
  checked?: boolean;
  onCheck?: (checked: boolean) => void;
  onEdit?: () => void;
  /** 测试阶段使用。 */
  outcome?: TestOutcome;
}

export function ModelCard({
  name,
  externalId,
  params,
  added,
  active,
  checked,
  onCheck,
  onEdit,
  outcome,
}: Props) {
  const effectiveContext = params.effective_context_window ?? params.context_window;
  const overrideParts = params.capability_overrides
    ? Object.entries(params.capability_overrides).map(
        ([cap, enabled]) => `${enabled ? '+' : '-'}${capabilityLabels[cap as Capability] ?? cap}`,
      )
    : [];
  const capSummary = params.capabilities
    ? params.capabilities.map((c) => capabilityLabels[c])
    : overrideParts.length > 0
      ? [`能力覆写 ${overrideParts.join(' / ')}`]
      : ['遵循原生能力'];

  const summary = [
    ...(params.model_kind ? [modelKindLabels[params.model_kind]] : []),
    ...capSummary,
    ...(effectiveContext ? [`上下文 ${formatContextLength(effectiveContext)}`] : []),
    ...(params.standard_model ? [`映射 ${params.standard_model}`] : []),
  ].join(' · ');

  return (
    <div
      data-active={active || undefined}
      data-checked={checked || undefined}
      className={cn(
        'flex items-center gap-3 rounded-lg border border-border bg-card p-4 transition-colors',
        checked && 'border-[var(--nw-primary-border)]',
        active && 'border-primary bg-[var(--nw-primary-subtle)]',
      )}
    >
      {onCheck && (
        <Checkbox
          disabled={added}
          checked={Boolean(checked)}
          onCheckedChange={(value) => onCheck(value === true)}
          aria-label={`选择 ${name}`}
        />
      )}
      <div className="min-w-0 flex-1">
        <div className="truncate font-semibold text-foreground">{name}</div>
        <div className="truncate text-xs text-muted-foreground">{externalId}</div>
        <div className="mt-0.5 text-xs text-primary">{summary}</div>
      </div>
      {added ? (
        <TestStatus status="neutral">已接入</TestStatus>
      ) : (
        <OutcomeText outcome={outcome} pending={Boolean(onCheck)} />
      )}
      {onEdit && !added && (
        <Button
          type="button"
          variant="outline"
          size="icon-sm"
          onClick={onEdit}
          aria-label="编辑参数"
        >
          <Pencil className="size-3.5" />
        </Button>
      )}
    </div>
  );
}

function OutcomeText({ outcome, pending }: { outcome?: TestOutcome; pending: boolean }) {
  if (!outcome) {
    return pending ? (
      <span className="shrink-0 text-xs text-[var(--nw-text-tertiary)]">保存后测试</span>
    ) : null;
  }
  switch (outcome.status) {
    case 'testing':
      return <TestStatus status="testing">测试中</TestStatus>;
    case 'passed':
      return <TestStatus status="passed">{`测试通过 · ${outcome.latency} ms`}</TestStatus>;
    case 'failed':
      return <TestStatus status="failed">{outcome.reason}</TestStatus>;
  }
}
