import { ShieldAlert } from 'lucide-react';
import { useState } from 'react';
import { Button } from '@/components/ui/button';
import { Checkbox } from '@/components/ui/checkbox';
import { Label } from '@/components/ui/label';
import { Tooltip, TooltipContent, TooltipTrigger } from '@/components/ui/tooltip';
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

/**
 * 工具调用审批。每个调用默认允许，可逐个取消勾选（不执行，AI 继续处理）；
 * “停止”不执行任何调用并结束本轮。后端不下发完整参数，只展示工具、目标文件与脱敏预览。
 */
export function ApprovalCard({ approval }: { approval: Approval }) {
  const { decide } = useChatActions();
  const [pending, setPending] = useState<Pending>();
  // 旧数据没有动作 ID，只能整体决定
  const itemized = approval.actions.length > 1 && approval.actions.every((a) => a.action_id);
  const [allowed, setAllowed] = useState(() => new Set(approval.actions.map((_, i) => i)));

  const submit = async (kind: Pending, decision: ApprovalDecision) => {
    setPending(kind);
    try {
      await decide(decision);
    } finally {
      setPending(undefined);
    }
  };

  const confirm = () => {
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

  return (
    <section className="flex flex-col gap-3 rounded-lg border border-[var(--nw-warning-border)] bg-[var(--nw-warning-bg)]/60 p-4">
      <header className="flex items-center gap-2 text-sm font-semibold text-foreground">
        <ShieldAlert className="size-4 text-[var(--nw-warning)]" />
        <span>需要你的确认</span>
      </header>
      <ul className="flex flex-col gap-2">
        {approval.actions.map((action, index) => (
          <li key={action.action_id ?? index} className="text-sm text-foreground">
            {itemized ? (
              <Label className="cursor-pointer items-start font-normal">
                <Checkbox
                  className="mt-0.5"
                  checked={allowed.has(index)}
                  disabled={Boolean(pending)}
                  onCheckedChange={(checked) =>
                    setAllowed((prev) => toggled(prev, index, checked === true))
                  }
                />
                <span className="flex flex-wrap items-center gap-x-2 gap-y-1">
                  <ActionText action={action} />
                </span>
              </Label>
            ) : (
              <div className="flex flex-wrap items-center gap-x-2 gap-y-1">
                <ActionText action={action} />
              </div>
            )}
          </li>
        ))}
      </ul>
      <footer className="flex flex-wrap items-center justify-end gap-2">
        <Tooltip>
          <TooltipTrigger asChild>
            <Button
              type="button"
              variant="ghost"
              size="sm"
              disabled={Boolean(pending)}
              loading={pending === 'stop'}
              onClick={() => void submit('stop', { decision: 'stop' })}
            >
              停止
            </Button>
          </TooltipTrigger>
          <TooltipContent>不执行任何调用，并结束本轮</TooltipContent>
        </Tooltip>
        {!itemized && (
          <Tooltip>
            <TooltipTrigger asChild>
              <Button
                type="button"
                variant="outline"
                size="sm"
                disabled={Boolean(pending)}
                loading={pending === 'reject'}
                onClick={() => void submit('reject', { decision: 'reject_continue' })}
              >
                拒绝
              </Button>
            </TooltipTrigger>
            <TooltipContent>不执行这次调用，AI 会继续处理</TooltipContent>
          </Tooltip>
        )}
        <Button
          type="button"
          size="sm"
          disabled={Boolean(pending)}
          loading={pending === 'confirm'}
          onClick={() => void confirm()}
        >
          {confirmLabel(itemized, allowed.size, approval.actions.length)}
        </Button>
      </footer>
    </section>
  );
}

/** 确认按钮的文案随勾选数变化。 */
function confirmLabel(itemized: boolean, allowed: number, total: number) {
  if (!itemized) return '允许';
  if (allowed === 0) return '全部拒绝';
  if (allowed === total) return '全部允许';
  return `允许 ${allowed} 项`;
}

/** 一个待审批的调用：工具名、目标文件与脱敏预览。 */
function ActionText({ action }: { action: ApprovalAction }) {
  const callLabel = useCallLabel();
  const preview = Object.entries(action.preview ?? {});
  return (
    <>
      <span className="font-medium text-foreground">{callLabel(action.name)}</span>
      {action.resource_name && (
        <span className="rounded bg-background/80 px-1.5 py-0.5 font-mono text-xs text-muted-foreground">
          {action.resource_name}
        </span>
      )}
      {preview.length > 0 && (
        <span className="text-xs text-muted-foreground">
          {preview.map(([key, value]) => `${key}: ${previewValue(value)}`).join(' · ')}
        </span>
      )}
    </>
  );
}
