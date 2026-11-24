import { ShieldAlert } from 'lucide-react';
import { useState } from 'react';
import { Button } from '@/components/ui/button';
import {
  Questionnaire,
  QuestionnaireActions,
  QuestionnaireChoice,
  QuestionnaireChoiceDescription,
  QuestionnaireChoices,
  QuestionnaireDescription,
  QuestionnaireItem,
  QuestionnaireProgress,
  QuestionnaireTitle,
} from '@/components/ui/questionnaire';
import { toggled } from '@/utils/set';
import { useChatActions } from './chatContext';
import { useCallLabel } from './queries';
import type { Approval, ApprovalAction } from './reply';
import type { ApprovalDecision } from './submit';

type Pending = 'stop' | 'reject' | 'confirm';
type SingleDecision = 'approve' | 'reject_continue' | 'stop';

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

function singleActionLabel(decision: SingleDecision) {
  if (decision === 'stop') return '停止';
  if (decision === 'reject_continue') return '拒绝';
  return '允许';
}

function confirmLabel(allowed: number, total: number) {
  if (allowed === 0) return '全部拒绝';
  if (allowed === total) return '全部允许';
  return `允许 ${allowed} 项`;
}

/**
 * 工具调用审批，停靠于对话输入框正上方，采用 Animate UI Questionnaire 样式：
 * 单调用与无动作 ID 的旧数据展示单选选项（允许 / 拒绝并继续 / 停止本轮）；
 * 多调用展示多选列表，可逐项勾选并动态决定。
 */
export function ApprovalCard({ approval }: { approval: Approval }) {
  const { decide } = useChatActions();
  const callLabel = useCallLabel();
  const [pending, setPending] = useState<Pending>();
  // 旧数据没有动作 ID，只能整体决定
  const itemized = approval.actions.length > 1 && approval.actions.every((a) => a.action_id);
  const [selectedDecision, setSelectedDecision] = useState<SingleDecision>('approve');
  const [allowed, setAllowed] = useState(() => new Set(approval.actions.map((_, i) => i)));

  const submit = async (kind: Pending, decision: ApprovalDecision) => {
    setPending(kind);
    try {
      await decide(decision);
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

  const confirmSingle = () => {
    const kind: Pending =
      selectedDecision === 'stop'
        ? 'stop'
        : selectedDecision === 'reject_continue'
          ? 'reject'
          : 'confirm';
    return submit(kind, { decision: selectedDecision });
  };

  if (!itemized) {
    const first = approval.actions[0];
    const title =
      approval.actions.length === 1 && first
        ? callLabel(first.name)
        : `确认以下 ${approval.actions.length} 项操作`;
    const description =
      approval.actions.length === 1 && first
        ? formatActionDetail(first)
        : approval.actions
            .map((action) => {
              const detail = formatActionDetail(action);
              return detail ? `${callLabel(action.name)}（${detail}）` : callLabel(action.name);
            })
            .join('、');

    return (
      <div className="rounded-xl border border-border bg-card p-4 shadow-lg ring-1 ring-foreground/5">
        <Questionnaire shortcuts="numbers" onSubmit={(e) => e.preventDefault()}>
          <QuestionnaireProgress className="flex items-center gap-1.5">
            <ShieldAlert className="size-3.5 text-[var(--nw-warning)]" />
            <span>需要你的确认</span>
          </QuestionnaireProgress>

          <QuestionnaireItem name="approval">
            <QuestionnaireTitle>{title}</QuestionnaireTitle>
            {description && <QuestionnaireDescription>{description}</QuestionnaireDescription>}
            <QuestionnaireChoices>
              <QuestionnaireChoice
                value="approve"
                checked={selectedDecision === 'approve'}
                disabled={Boolean(pending)}
                onChange={() => setSelectedDecision('approve')}
              >
                <span className="font-medium text-foreground">允许执行</span>
                <QuestionnaireChoiceDescription>执行本次调用并继续</QuestionnaireChoiceDescription>
              </QuestionnaireChoice>
              <QuestionnaireChoice
                value="reject_continue"
                checked={selectedDecision === 'reject_continue'}
                disabled={Boolean(pending)}
                onChange={() => setSelectedDecision('reject_continue')}
              >
                <span className="font-medium text-foreground">拒绝并继续</span>
                <QuestionnaireChoiceDescription>
                  不执行此次调用，由 AI 继续处理
                </QuestionnaireChoiceDescription>
              </QuestionnaireChoice>
              <QuestionnaireChoice
                value="stop"
                checked={selectedDecision === 'stop'}
                disabled={Boolean(pending)}
                onChange={() => setSelectedDecision('stop')}
              >
                <span className="font-medium text-foreground">停止本轮</span>
                <QuestionnaireChoiceDescription>
                  不执行任何调用并结束本轮
                </QuestionnaireChoiceDescription>
              </QuestionnaireChoice>
            </QuestionnaireChoices>
          </QuestionnaireItem>

          <QuestionnaireActions>
            <Button
              type="button"
              size="sm"
              disabled={Boolean(pending)}
              loading={Boolean(pending)}
              onClick={() => void confirmSingle()}
              className="col-start-3 justify-self-end"
            >
              {singleActionLabel(selectedDecision)}
            </Button>
          </QuestionnaireActions>
        </Questionnaire>
      </div>
    );
  }

  return (
    <div className="rounded-xl border border-border bg-card p-4 shadow-lg ring-1 ring-foreground/5">
      <Questionnaire shortcuts="numbers" onSubmit={(e) => e.preventDefault()}>
        <QuestionnaireProgress className="flex items-center gap-1.5">
          <ShieldAlert className="size-3.5 text-[var(--nw-warning)]" />
          <span>
            需要你的确认 · 已选 {allowed.size} / {approval.actions.length} 项
          </span>
        </QuestionnaireProgress>

        <QuestionnaireItem name="approval" multiple>
          <QuestionnaireTitle>选择允许执行的操作</QuestionnaireTitle>
          <QuestionnaireChoices>
            {approval.actions.map((action, index) => {
              const detail = formatActionDetail(action);
              return (
                <QuestionnaireChoice
                  key={action.action_id!}
                  value={action.action_id!}
                  checked={allowed.has(index)}
                  disabled={Boolean(pending)}
                  onChange={(e) => setAllowed((prev) => toggled(prev, index, e.target.checked))}
                >
                  <span className="font-medium text-foreground">{callLabel(action.name)}</span>
                  {detail && (
                    <QuestionnaireChoiceDescription>{detail}</QuestionnaireChoiceDescription>
                  )}
                </QuestionnaireChoice>
              );
            })}
          </QuestionnaireChoices>
        </QuestionnaireItem>

        <QuestionnaireActions>
          <Button
            type="button"
            variant="outline"
            size="sm"
            disabled={Boolean(pending)}
            loading={pending === 'stop'}
            onClick={() => void submit('stop', { decision: 'stop' })}
            className="col-start-1 justify-self-start"
          >
            停止本轮
          </Button>
          <Button
            type="button"
            size="sm"
            disabled={Boolean(pending)}
            loading={pending === 'confirm'}
            onClick={() => void confirmItemized()}
            className="col-start-3 justify-self-end"
          >
            {confirmLabel(allowed.size, approval.actions.length)}
          </Button>
        </QuestionnaireActions>
      </Questionnaire>
    </div>
  );
}
