import { ShieldAlert } from 'lucide-react';
import { useState } from 'react';
import { Button } from '@/components/ui/button';
import {
  Questionnaire,
  QuestionnaireChoice,
  QuestionnaireChoiceIndicator,
  QuestionnaireChoiceLabel,
  QuestionnaireChoices,
  QuestionnaireFooter,
  QuestionnaireHeader,
  QuestionnaireItem,
  QuestionnaireTitle,
} from '@/components/ui/questionnaire';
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
    <Questionnaire onSubmit={(e) => e.preventDefault()}>
      <QuestionnaireHeader>
        <div className="flex items-center gap-2">
          <span className="inline-flex size-6 shrink-0 items-center justify-center rounded-md bg-[var(--nw-warning-bg)] text-[var(--nw-warning)]">
            <ShieldAlert className="size-3.5" />
          </span>
          <span className="text-sm font-semibold text-foreground">需要你的确认</span>
        </div>
        {itemized && (
          <span className="rounded-full bg-background px-2 py-0.5 text-xs text-muted-foreground tabular-nums">
            已选 {allowed.size} / {approval.actions.length} 项
          </span>
        )}
      </QuestionnaireHeader>

      <QuestionnaireItem name="approval" multiple={itemized}>
        <QuestionnaireTitle className="sr-only">需要你的确认</QuestionnaireTitle>
        <QuestionnaireChoices>
          {approval.actions.map((action, index) =>
            itemized ? (
              <QuestionnaireChoice
                key={action.action_id!}
                value={action.action_id!}
                checked={allowed.has(index)}
                disabled={Boolean(pending)}
                onChange={(e) => setAllowed((prev) => toggled(prev, index, e.target.checked))}
              >
                <QuestionnaireChoiceIndicator type="checkbox" />
                <QuestionnaireChoiceLabel>
                  <ActionText action={action} />
                </QuestionnaireChoiceLabel>
              </QuestionnaireChoice>
            ) : (
              <div
                key={action.action_id ?? index}
                className="flex flex-wrap items-center gap-x-2 gap-y-1 rounded-lg border border-border bg-background px-3.5 py-2.5 text-sm"
              >
                <ActionText action={action} />
              </div>
            ),
          )}
        </QuestionnaireChoices>
      </QuestionnaireItem>

      <QuestionnaireFooter>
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
      </QuestionnaireFooter>
    </Questionnaire>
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
        <span className="rounded bg-muted px-1.5 py-0.5 font-mono text-xs text-muted-foreground">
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
