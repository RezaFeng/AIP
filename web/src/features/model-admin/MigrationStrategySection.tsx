import { AlertTriangle } from 'lucide-react';
import type { Capability, Model } from '@/api/models';
import { Alert, AlertDescription, AlertTitle } from '@/components/ui/alert';
import { Badge } from '@/components/ui/badge';
import { Checkbox } from '@/components/ui/checkbox';
import { Label } from '@/components/ui/label';
import { RadioGroup, RadioGroupItem } from '@/components/ui/radio-group';
import {
  Select,
  SelectContent,
  SelectItem,
  SelectTrigger,
  SelectValue,
} from '@/components/ui/select';
import { Skeleton } from '@/components/ui/skeleton';
import { cn } from '@/lib/utils';
import { capabilityLabels } from './labels';

export const DEFAULT_STRATEGY = '__default__';
export const FOLLOW_CONVERSATION = '__follow__';

export type MigrationMode = 'replace' | 'follow_conversation';

export function MigrationRefsStatus({
  isPending,
  isError,
  errorMessage,
}: {
  isPending: boolean;
  isError: boolean;
  errorMessage?: string;
}) {
  if (isPending) {
    return (
      <div className="flex flex-col gap-2">
        <Skeleton className="h-14 w-full" />
        <Skeleton className="h-24 w-full" />
      </div>
    );
  }
  if (isError) {
    return (
      <Alert className="border-[var(--nw-error-border)] bg-[var(--nw-error-bg)] text-foreground">
        <AlertTriangle className="text-[var(--nw-error)]" />
        <AlertTitle>引用盘点失败</AlertTitle>
        <AlertDescription className="text-foreground">{errorMessage}</AlertDescription>
      </Alert>
    );
  }
  return null;
}

export interface MigrationModeAndTargetSectionProps {
  mode: MigrationMode;
  onModeChange: (mode: MigrationMode) => void;
  candidates: Model[];
  targetModelId: string;
  onTargetModelIdChange: (id: string) => void;
  strategyLabel: string;
  replaceOptionId: string;
  replaceDescription: string;
  followOptionId: string;
  followDescription: string;
  targetLabel: string;
  targetSelectId: string;
  missingCapabilities?: Capability[];
  showInheritGrants: boolean;
  inheritTenantGrants: boolean;
  onInheritTenantGrantsChange: (checked: boolean) => void;
}

export function MigrationModeAndTargetSection({
  mode,
  onModeChange,
  candidates,
  targetModelId,
  onTargetModelIdChange,
  strategyLabel,
  replaceOptionId,
  replaceDescription,
  followOptionId,
  followDescription,
  targetLabel,
  targetSelectId,
  missingCapabilities,
  showInheritGrants,
  inheritTenantGrants,
  onInheritTenantGrantsChange,
}: MigrationModeAndTargetSectionProps) {
  return (
    <>
      <div className="flex flex-col gap-3">
        <Label>{strategyLabel}</Label>
        <RadioGroup
          value={mode}
          onValueChange={(v) => onModeChange(v as MigrationMode)}
          className="flex flex-col gap-2.5"
        >
          <Label
            htmlFor={replaceOptionId}
            className={cn(
              'flex cursor-pointer items-start gap-2.5 rounded-lg border p-3.5 font-normal transition-colors',
              mode === 'replace'
                ? 'border-primary bg-[var(--nw-primary-subtle)]'
                : 'border-border bg-card hover:bg-accent/40',
            )}
          >
            <RadioGroupItem
              id={replaceOptionId}
              value="replace"
              disabled={candidates.length === 0}
              className="mt-0.5"
            />
            <div className="flex flex-col gap-0.5">
              <span className="font-medium text-foreground">切换至其他模型</span>
              <span className="text-xs text-muted-foreground">{replaceDescription}</span>
            </div>
          </Label>

          <Label
            htmlFor={followOptionId}
            className={cn(
              'flex cursor-pointer items-start gap-2.5 rounded-lg border p-3.5 font-normal transition-colors',
              mode === 'follow_conversation'
                ? 'border-primary bg-[var(--nw-primary-subtle)]'
                : 'border-border bg-card hover:bg-accent/40',
            )}
          >
            <RadioGroupItem id={followOptionId} value="follow_conversation" className="mt-0.5" />
            <div className="flex flex-col gap-0.5">
              <span className="font-medium text-foreground">转为跟随对话模型</span>
              <span className="text-xs text-muted-foreground">{followDescription}</span>
            </div>
          </Label>
        </RadioGroup>
      </div>

      {mode === 'replace' && (
        <div className="flex flex-col gap-3 rounded-lg border border-border bg-[var(--nw-surface-muted)] p-4">
          <div className="flex flex-col gap-1.5">
            <Label htmlFor={targetSelectId}>{targetLabel}</Label>
            <Select
              value={targetModelId || null}
              items={candidates.map((m) => ({
                value: String(m.id),
                label: `${m.display_name}（${m.external_id}）`,
              }))}
              onValueChange={(v) => v && onTargetModelIdChange(v)}
            >
              <SelectTrigger id={targetSelectId} className="w-full bg-background">
                <SelectValue placeholder="请选择目标模型" />
              </SelectTrigger>
              <SelectContent>
                {candidates.map((m) => (
                  <SelectItem key={m.id} value={String(m.id)}>
                    {m.display_name}（{m.external_id}）
                  </SelectItem>
                ))}
              </SelectContent>
            </Select>
          </div>

          {missingCapabilities && missingCapabilities.length > 0 && (
            <Alert className="border-[var(--nw-warning-border)] bg-[var(--nw-warning-bg)] text-foreground">
              <AlertTriangle className="text-[var(--nw-warning)]" />
              <AlertTitle className="line-clamp-none">目标模型缺少部分能力</AlertTitle>
              <AlertDescription className="text-foreground">
                <div className="mt-1 flex flex-wrap items-center gap-1.5">
                  {missingCapabilities.map((cap) => (
                    <Badge
                      key={cap}
                      variant="outline"
                      className="rounded-full border-[var(--nw-warning-border)] bg-card font-normal text-foreground"
                    >
                      {capabilityLabels[cap]}
                    </Badge>
                  ))}
                </div>
              </AlertDescription>
            </Alert>
          )}

          {showInheritGrants && (
            <Label className="w-fit cursor-pointer gap-2 font-normal text-foreground">
              <Checkbox
                checked={inheritTenantGrants}
                onCheckedChange={(checked) => onInheritTenantGrantsChange(checked === true)}
              />
              <span>跨单位替换时自动继承原模型的单位授权范围</span>
            </Label>
          )}
        </div>
      )}
    </>
  );
}

export interface MigrationOverrideSelectProps {
  value: string;
  defaultLabel: string;
  candidates: Model[];
  onValueChange: (value: string) => void;
  className?: string;
}

export function MigrationOverrideSelect({
  value,
  defaultLabel,
  candidates,
  onValueChange,
  className,
}: MigrationOverrideSelectProps) {
  return (
    <Select
      value={value}
      items={[
        { value: DEFAULT_STRATEGY, label: defaultLabel },
        { value: FOLLOW_CONVERSATION, label: '转为跟随对话模型' },
        ...candidates.map((m) => ({
          value: String(m.id),
          label: m.display_name,
        })),
      ]}
      onValueChange={(next) => next && onValueChange(next)}
    >
      <SelectTrigger size="sm" className={cn('h-8 w-48 bg-background text-xs', className)}>
        <SelectValue />
      </SelectTrigger>
      <SelectContent align="end">
        <SelectItem value={DEFAULT_STRATEGY}>{defaultLabel}</SelectItem>
        <SelectItem value={FOLLOW_CONVERSATION}>转为跟随对话模型</SelectItem>
        {candidates.map((m) => (
          <SelectItem key={m.id} value={String(m.id)}>
            {m.display_name}
          </SelectItem>
        ))}
      </SelectContent>
    </Select>
  );
}
