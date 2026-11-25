import { ShieldAlert } from 'lucide-react';
import { useId, useState } from 'react';
import { toast } from 'sonner';
import { Button } from '@/components/ui/button';
import { Checkbox } from '@/components/ui/checkbox';
import { toggled } from '@/utils/set';
import { useChatActions } from './chatContext';
import { useCallLabel } from './queries';
import type { Approval, ApprovalAction } from './reply';
import type { ApprovalDecision } from './submit';

type Pending = 'stop' | 'reject' | 'confirm';

/** 预览中的值：只展示简短的标量，数组与对象显示数量。 */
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
 * 工具调用审批卡（对齐 assistant-ui ApprovalCard 布局与平台语义 token）：
 * 停靠于对话输入框上方；单调用或无动作 ID 的旧数据展示摘要与胶囊决策按钮，
 * 多调用支持逐项勾选后提交。
 */
export function ApprovalCard({ approval }: { approval: Approval }) {
  const titleId = useId();
  const { decide } = useChatActions();
  const callLabel = useCallLabel();
  const [pending, setPending] = useState<Pending>();
  // 旧数据没有动作 ID，只能整体决定
  const itemized = approval.actions.length > 1 && approval.actions.every((a) => a.action_id);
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
    if (allowed.size === approval.actions.length) return submit('confirm', { decision: 'approve' });
    if (allowed.size === 0) return submit('confirm', { decision: 'reject_continue' });
    return submit('confirm', {
      decision: 'resolve',
      decisions: approval.actions.map((action, i) => ({
        action_id: action.action_id!,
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
        <div className="flex min-w-0 flex-col">
          <p id={titleId} className="truncate text-sm font-medium text-foreground">
            {title}
          </p>
          <p className="text-xs text-muted-foreground">{subtitle}</p>
        </div>
      </div>

      {itemized ? (
        <div className="flex max-h-48 flex-col gap-1 overflow-y-auto rounded-xl bg-muted/60 p-2">
          {approval.actions.map((action, index) => {
            const detail = formatActionDetail(action);
            return (
              <label
                key={action.action_id!}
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

      <div className="flex min-h-8 flex-wrap items-center justify-end gap-2">
        <Button
          type="button"
          variant="ghost"
          size="sm"
          className="rounded-full text-muted-foreground hover:text-foreground"
          disabled={Boolean(pending)}
          loading={pending === 'stop'}
          onClick={() => void submit('stop', { decision: 'stop' })}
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
              onClick={() => void submit('reject', { decision: 'reject_continue' })}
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
              onClick={() => void submit('confirm', { decision: 'approve' })}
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
                onClick={() => void submit('reject', { decision: 'reject_continue' })}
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
    </div>
  );
}
