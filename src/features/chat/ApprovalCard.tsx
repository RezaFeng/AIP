import { AlertTriangle, HelpCircle, ShieldAlert } from 'lucide-react';
import { useId, useState, type ReactNode } from 'react';
import { toast } from 'sonner';
import type { ApprovalScope } from '@/api/chat';
import { Button } from '@/components/ui/button';
import { Checkbox } from '@/components/ui/checkbox';
import { Input } from '@/components/ui/input';
import { RadioGroup, RadioGroupItem } from '@/components/ui/radio-group';
import { cn } from '@/lib/utils';
import { toggled } from '@/utils/set';
import { useChatActions } from './chatContext';
import { useCallLabel } from './queries';
import type { Approval, ApprovalAction } from './reply';
import type { ApprovalDecision } from './submit';

type Pending = 'stop' | 'reject' | 'confirm';

const SCOPE_LABELS: Record<ApprovalScope, string> = {
  once: '仅本次',
  tool: '本对话允许该工具',
  all: '本对话全部允许',
};

const previewValue = (value: unknown) =>
  Array.isArray(value)
    ? `${value.length} 项`
    : value !== null && typeof value === 'object'
      ? `${Object.keys(value).length} 项`
      : String(value);

function formatActionDetail(action: ApprovalAction): string {
  const parts: string[] = [];
  if (action.resource_name) parts.push(action.resource_name);
  const preview = Object.entries(action.preview ?? {});
  if (preview.length > 0) {
    parts.push(preview.map(([key, value]) => `${key}: ${previewValue(value)}`).join(' · '));
  }
  return parts.join(' · ');
}

function buildSingleDetails(
  actions: ApprovalAction[],
  callLabel: (name: string) => string,
): { label: string; value: string }[] {
  const first = actions[0];
  if (actions.length === 1 && first) {
    const details: { label: string; value: string }[] = [];
    if (first.resource_name) {
      details.push({ label: '连接器', value: first.resource_name });
    }
    for (const [key, value] of Object.entries(first.preview ?? {})) {
      details.push({ label: key, value: previewValue(value) });
    }
    return details;
  }
  return actions.map((action) => ({
    label: callLabel(action.name),
    value: formatActionDetail(action) || '默认参数',
  }));
}

function confirmLabel(allowed: number, total: number) {
  if (allowed === 0) return '全部拒绝';
  if (allowed === total) return '全部允许';
  return `允许 ${allowed} 项`;
}

/**
 * 人工中断处置卡片：支持工具调用审批（含逐项勾选与对话放行范围）、用户提问作答及停滞告警确认。
 */
export function ApprovalCard({
  approval,
  onDecide,
  headerBadge,
  identityNote,
  readOnlyMessage,
}: {
  approval: Approval;
  onDecide?: (decision: ApprovalDecision) => Promise<void>;
  headerBadge?: ReactNode;
  identityNote?: string;
  readOnlyMessage?: string;
}) {
  if (approval.kind === 'stagnation_alert') {
    return (
      <StagnationAlertCard
        approval={approval}
        onDecide={onDecide}
        headerBadge={headerBadge}
        readOnlyMessage={readOnlyMessage}
      />
    );
  }
  if (approval.kind === 'user_question' && approval.question) {
    return (
      <QuestionCard
        approval={approval}
        onDecide={onDecide}
        headerBadge={headerBadge}
        readOnlyMessage={readOnlyMessage}
      />
    );
  }
  return (
    <ToolApprovalCard
      approval={approval}
      onDecide={onDecide}
      headerBadge={headerBadge}
      identityNote={identityNote}
      readOnlyMessage={readOnlyMessage}
    />
  );
}

function ToolApprovalCard({
  approval,
  onDecide,
  headerBadge,
  identityNote,
  readOnlyMessage,
}: {
  approval: Approval;
  onDecide?: (decision: ApprovalDecision) => Promise<void>;
  headerBadge?: ReactNode;
  identityNote?: string;
  readOnlyMessage?: string;
}) {
  const titleId = useId();
  const { decide: contextDecide } = useChatActions();
  const decide = onDecide ?? contextDecide;
  const callLabel = useCallLabel();
  const [pending, setPending] = useState<Pending>();
  const [scope, setScope] = useState<ApprovalScope>(approval.allowedScopes[0] ?? 'once');
  const itemized = approval.actions.length > 1 && approval.actions.every((a) => a.call_id);
  const [allowed, setAllowed] = useState(() => new Set(approval.actions.map((_, i) => i)));

  const submit = async (kind: Pending, decision: ApprovalDecision) => {
    setPending(kind);
    try {
      await decide(decision);
    } catch (error) {
      toast.error(error instanceof Error ? error.message : '操作失败，请重试');
    } finally {
      setPending(undefined);
    }
  };

  const confirmItemized = () => {
    if (allowed.size === approval.actions.length) {
      return submit('confirm', { kind: 'tool_approval', decision: 'approve', scope });
    }
    if (allowed.size === 0) {
      return submit('confirm', { kind: 'tool_approval', decision: 'reject_continue' });
    }
    return submit('confirm', {
      kind: 'tool_approval',
      decision: 'resolve',
      scope: 'once',
      decisions: approval.actions.map((action, i) => ({
        call_id: action.call_id!,
        decision: allowed.has(i) ? 'approve' : 'reject',
      })),
    });
  };

  const first = approval.actions[0];
  const isSingle = approval.actions.length === 1 && Boolean(first);
  const title = isSingle ? callLabel(first!.name) : `确认执行 ${approval.actions.length} 项操作`;
  const subtitle = itemized
    ? `已选择允许 ${allowed.size} / ${approval.actions.length} 项`
    : isSingle
      ? '需要你的确认后才会继续执行'
      : '需全部允许、拒绝并继续或停止本轮';

  const details = itemized ? [] : buildSingleDetails(approval.actions, callLabel);
  const showScopes = approval.allowedScopes.length > 1;

  return (
    <div
      role="group"
      data-slot="approval-card"
      aria-labelledby={titleId}
      className="flex w-full flex-col gap-3 rounded-2xl border border-border bg-card p-4 shadow-[var(--nw-composer-shadow)]"
    >
      <div className="flex items-center gap-3">
        <span
          aria-hidden
          className="flex size-9 shrink-0 items-center justify-center rounded-xl bg-[var(--nw-warning-bg)] text-[var(--nw-warning)]"
        >
          <ShieldAlert className="size-4" />
        </span>
        <div className="flex min-w-0 flex-1 flex-col">
          <p id={titleId} className="truncate text-sm font-medium text-foreground">
            {title}
          </p>
          <p className="text-xs text-muted-foreground">{identityNote || subtitle}</p>
        </div>
        {headerBadge && <div className="shrink-0">{headerBadge}</div>}
      </div>

      {itemized ? (
        <div className="flex max-h-48 flex-col gap-1 overflow-y-auto rounded-xl bg-muted/60 p-2">
          {approval.actions.map((action, index) => {
            const detail = formatActionDetail(action);
            return (
              <label
                key={action.call_id!}
                className="flex cursor-pointer items-start gap-3 rounded-lg px-2 py-2 transition-colors hover:bg-background/80"
              >
                <Checkbox
                  checked={allowed.has(index)}
                  disabled={Boolean(pending)}
                  onCheckedChange={(checked) =>
                    setAllowed((prev) => toggled(prev, index, Boolean(checked)))
                  }
                  className="mt-0.5"
                />
                <div className="flex min-w-0 flex-col gap-1">
                  <span className="text-xs font-medium text-foreground">
                    {callLabel(action.name)}
                  </span>
                  {detail && (
                    <span className="text-xs break-words text-muted-foreground">{detail}</span>
                  )}
                </div>
              </label>
            );
          })}
        </div>
      ) : (
        details.length > 0 && (
          <dl className="flex flex-col gap-2 rounded-xl bg-muted/60 px-4 py-3">
            {details.map((detail, index) => (
              <div
                key={`${detail.label}-${index}`}
                className="grid grid-cols-[minmax(0,1fr)_minmax(0,2fr)] gap-4 text-xs"
              >
                <dt className="truncate font-mono text-muted-foreground">{detail.label}</dt>
                <dd className="break-words text-foreground">{detail.value}</dd>
              </div>
            ))}
          </dl>
        )
      )}

      {!readOnlyMessage && showScopes && (
        <div className="flex flex-wrap items-center gap-1.5">
          {approval.allowedScopes.map((item) => (
            <button
              key={item}
              type="button"
              disabled={Boolean(pending)}
              onClick={() => setScope(item)}
              className={cn(
                'cursor-pointer rounded-full border px-2.5 py-1 text-xs transition-colors',
                scope === item
                  ? 'border-primary bg-[var(--nw-primary-subtle)] font-medium text-primary'
                  : 'border-border bg-background text-muted-foreground hover:text-foreground',
              )}
            >
              {SCOPE_LABELS[item]}
            </button>
          ))}
        </div>
      )}

      {readOnlyMessage ? (
        <div className="flex items-center justify-end text-xs font-medium text-[var(--nw-warning-strong)]">
          {readOnlyMessage}
        </div>
      ) : (
        <div className="flex min-h-8 flex-wrap items-center justify-end gap-2">
          <Button
            type="button"
            variant="ghost"
            size="sm"
            className="rounded-full text-muted-foreground hover:text-foreground"
            disabled={Boolean(pending)}
            loading={pending === 'stop'}
            onClick={() => void submit('stop', { kind: 'tool_approval', decision: 'stop' })}
          >
            停止本轮
          </Button>

          {!itemized ? (
            <>
              <Button
                type="button"
                variant="ghost"
                size="sm"
                className="rounded-full text-muted-foreground hover:text-foreground"
                disabled={Boolean(pending)}
                loading={pending === 'reject'}
                onClick={() =>
                  void submit('reject', { kind: 'tool_approval', decision: 'reject_continue' })
                }
              >
                拒绝并继续
              </Button>
              <Button
                type="button"
                variant="default"
                size="sm"
                className="rounded-full px-4"
                disabled={Boolean(pending)}
                loading={pending === 'confirm'}
                onClick={() =>
                  void submit('confirm', { kind: 'tool_approval', decision: 'approve', scope })
                }
              >
                允许执行
              </Button>
            </>
          ) : (
            <>
              {allowed.size > 0 && (
                <Button
                  type="button"
                  variant="ghost"
                  size="sm"
                  className="rounded-full text-muted-foreground hover:text-foreground"
                  disabled={Boolean(pending)}
                  loading={pending === 'reject'}
                  onClick={() =>
                    void submit('reject', { kind: 'tool_approval', decision: 'reject_continue' })
                  }
                >
                  全部拒绝
                </Button>
              )}
              <Button
                type="button"
                variant="default"
                size="sm"
                className="rounded-full px-4"
                disabled={Boolean(pending)}
                loading={pending === 'confirm'}
                onClick={() => void confirmItemized()}
              >
                {confirmLabel(allowed.size, approval.actions.length)}
              </Button>
            </>
          )}
        </div>
      )}
    </div>
  );
}

function QuestionCard({
  approval,
  onDecide,
  headerBadge,
  readOnlyMessage,
}: {
  approval: Approval;
  onDecide?: (decision: ApprovalDecision) => Promise<void>;
  headerBadge?: ReactNode;
  readOnlyMessage?: string;
}) {
  const titleId = useId();
  const { decide: contextDecide } = useChatActions();
  const decide = onDecide ?? contextDecide;
  const question = approval.question!;
  const [pending, setPending] = useState<Pending>();
  const [selected, setSelected] = useState<string[]>([]);
  const [customText, setCustomText] = useState('');

  const submit = async (kind: Pending, decision: ApprovalDecision) => {
    setPending(kind);
    try {
      await decide(decision);
    } catch (error) {
      toast.error(error instanceof Error ? error.message : '操作失败，请重试');
    } finally {
      setPending(undefined);
    }
  };

  const canAnswer = selected.length > 0 || customText.trim().length > 0;

  return (
    <div
      role="group"
      data-slot="approval-card"
      aria-labelledby={titleId}
      className="flex w-full flex-col gap-3 rounded-2xl border border-border bg-card p-4 shadow-[var(--nw-composer-shadow)]"
    >
      <div className="flex items-center gap-3">
        <span
          aria-hidden
          className="flex size-9 shrink-0 items-center justify-center rounded-xl bg-[var(--nw-primary-subtle)] text-primary"
        >
          <HelpCircle className="size-4" />
        </span>
        <p id={titleId} className="min-w-0 flex-1 text-sm font-medium text-foreground">
          {question.question}
        </p>
        {headerBadge && <div className="shrink-0">{headerBadge}</div>}
      </div>

      {question.options.length > 0 &&
        (question.allow_multiple ? (
          <div className="flex flex-col gap-1.5 rounded-xl bg-muted/60 p-2">
            {question.options.map((option) => (
              <label
                key={option.label}
                className="flex cursor-pointer items-start gap-2.5 rounded-lg px-2 py-1.5 transition-colors hover:bg-background/80"
              >
                <Checkbox
                  checked={selected.includes(option.label)}
                  disabled={Boolean(pending)}
                  onCheckedChange={(checked) =>
                    setSelected((prev) =>
                      checked === true
                        ? [...prev, option.label]
                        : prev.filter((item) => item !== option.label),
                    )
                  }
                  className="mt-0.5"
                />
                <div className="flex flex-col">
                  <span className="text-xs font-medium text-foreground">{option.label}</span>
                  {option.description && (
                    <span className="text-xs text-muted-foreground">{option.description}</span>
                  )}
                </div>
              </label>
            ))}
          </div>
        ) : (
          <RadioGroup
            value={selected[0] ?? ''}
            disabled={Boolean(pending)}
            onValueChange={(value) => setSelected(value ? [value] : [])}
            className="flex flex-col gap-1.5 rounded-xl bg-muted/60 p-2"
          >
            {question.options.map((option) => (
              <label
                key={option.label}
                className="flex cursor-pointer items-start gap-2.5 rounded-lg px-2 py-1.5 transition-colors hover:bg-background/80"
              >
                <RadioGroupItem value={option.label} className="mt-0.5" />
                <div className="flex flex-col">
                  <span className="text-xs font-medium text-foreground">{option.label}</span>
                  {option.description && (
                    <span className="text-xs text-muted-foreground">{option.description}</span>
                  )}
                </div>
              </label>
            ))}
          </RadioGroup>
        ))}

      {question.allow_custom !== false && (
        <Input
          value={customText}
          disabled={Boolean(pending)}
          placeholder={question.custom_placeholder || '输入补充说明（可选）'}
          onChange={(e) => setCustomText(e.target.value)}
        />
      )}

      {readOnlyMessage ? (
        <div className="rounded-xl bg-muted/60 px-3 py-2 text-xs text-muted-foreground">
          {readOnlyMessage}
        </div>
      ) : (
        <div className="flex min-h-8 flex-wrap items-center justify-end gap-2">
          <Button
            type="button"
            variant="ghost"
            size="sm"
            className="rounded-full text-muted-foreground hover:text-foreground"
            disabled={Boolean(pending)}
            loading={pending === 'stop'}
            onClick={() => void submit('stop', { kind: 'user_question', decision: 'stop' })}
          >
            停止本轮
          </Button>
          <Button
            type="button"
            variant="default"
            size="sm"
            className="rounded-full px-4"
            disabled={Boolean(pending) || !canAnswer}
            loading={pending === 'confirm'}
            onClick={() =>
              void submit('confirm', {
                kind: 'user_question',
                decision: 'answer',
                answer: { selected, custom_text: customText.trim() || null },
              })
            }
          >
            提交回答
          </Button>
        </div>
      )}
    </div>
  );
}

function StagnationAlertCard({
  approval,
  onDecide,
  headerBadge,
  readOnlyMessage,
}: {
  approval: Approval;
  onDecide?: (decision: ApprovalDecision) => Promise<void>;
  headerBadge?: ReactNode;
  readOnlyMessage?: string;
}) {
  const titleId = useId();
  const { decide: contextDecide } = useChatActions();
  const decide = onDecide ?? contextDecide;
  const [pending, setPending] = useState<Pending>();
  const [guidance, setGuidance] = useState('');

  const stagnation = approval.stagnation;
  const reason = stagnation?.reason || '检测到连续多步未产生有效进展，已暂停等待你的确认';
  const diagnosticEntries = Object.entries(stagnation?.diagnostics ?? {}).filter(
    ([, value]) => value !== null && value !== undefined && value !== '',
  );
  const suggestedPrompts = stagnation?.suggestedPrompts ?? [];

  const submit = async (kind: Pending, decision: ApprovalDecision) => {
    setPending(kind);
    try {
      await decide(decision);
    } catch (error) {
      toast.error(error instanceof Error ? error.message : '操作失败，请重试');
    } finally {
      setPending(undefined);
    }
  };

  return (
    <div
      role="group"
      data-slot="approval-card"
      aria-labelledby={titleId}
      className="flex w-full flex-col gap-3 rounded-2xl border border-[var(--nw-warning-border)] bg-card p-4 shadow-[var(--nw-composer-shadow)]"
    >
      <div className="flex items-center gap-3">
        <span
          aria-hidden
          className="flex size-9 shrink-0 items-center justify-center rounded-xl bg-[var(--nw-warning-bg)] text-[var(--nw-warning)]"
        >
          <AlertTriangle className="size-4" />
        </span>
        <div className="flex min-w-0 flex-1 flex-col">
          <p id={titleId} className="truncate text-sm font-medium text-foreground">
            执行停滞，等待你的确认
          </p>
          <p className="text-xs text-muted-foreground">可补充纠偏指导后继续执行，或停止当前轮次</p>
        </div>
        {headerBadge && <div className="shrink-0">{headerBadge}</div>}
      </div>

      <div className="flex flex-col gap-2 rounded-xl bg-muted/60 px-3.5 py-2.5 text-xs">
        <p className="leading-relaxed break-words text-foreground">{reason}</p>
        {diagnosticEntries.length > 0 && (
          <dl className="flex flex-col gap-1 border-t border-border/60 pt-2">
            {diagnosticEntries.slice(0, 4).map(([key, value]) => (
              <div key={key} className="grid grid-cols-[minmax(0,1fr)_minmax(0,2fr)] gap-3 text-xs">
                <dt className="truncate font-mono text-muted-foreground">{key}</dt>
                <dd className="break-words text-foreground">{previewValue(value)}</dd>
              </div>
            ))}
          </dl>
        )}
      </div>

      {!readOnlyMessage && suggestedPrompts.length > 0 && (
        <div className="flex flex-wrap items-center gap-1.5">
          {suggestedPrompts.slice(0, 3).map((item) => (
            <button
              key={item}
              type="button"
              disabled={Boolean(pending)}
              onClick={() => setGuidance(item)}
              className="max-w-full cursor-pointer truncate rounded-full border border-border bg-background px-2.5 py-1 text-xs text-muted-foreground transition-colors hover:border-[var(--nw-primary-border)] hover:text-foreground"
            >
              {item}
            </button>
          ))}
        </div>
      )}

      {!readOnlyMessage && (
        <Input
          value={guidance}
          disabled={Boolean(pending)}
          placeholder="输入纠偏指导或新的排查方向（可选）"
          onChange={(e) => setGuidance(e.target.value)}
        />
      )}

      {readOnlyMessage ? (
        <div className="flex items-center justify-end text-xs font-medium text-[var(--nw-warning-strong)]">
          {readOnlyMessage}
        </div>
      ) : (
        <div className="flex min-h-8 flex-wrap items-center justify-end gap-2">
          <Button
            type="button"
            variant="ghost"
            size="sm"
            className="rounded-full text-muted-foreground hover:text-foreground"
            disabled={Boolean(pending)}
            loading={pending === 'stop'}
            onClick={() => void submit('stop', { kind: 'stagnation_alert', decision: 'stop' })}
          >
            停止
          </Button>
          <Button
            type="button"
            variant="default"
            size="sm"
            className="rounded-full px-4"
            disabled={Boolean(pending)}
            loading={pending === 'confirm'}
            onClick={() => {
              const trimmed = guidance.trim();
              void submit('confirm', {
                kind: 'stagnation_alert',
                decision: 'approve',
                answer: trimmed ? { guidance: trimmed } : undefined,
              });
            }}
          >
            继续执行
          </Button>
        </div>
      )}
    </div>
  );
}
