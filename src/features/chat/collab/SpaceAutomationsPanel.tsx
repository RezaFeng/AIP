import { ChevronRight, Plus } from 'lucide-react';
import { useMemo, useState } from 'react';
import { toast } from 'sonner';
import {
  spaceApi,
  type SpaceAgent,
  type SpaceAutomation,
  type SpaceAutomationApprovalPolicy,
  type SpaceTriggerType,
} from '@/api/spaces';
import { EmptyState } from '@/components/EmptyState';
import { Badge } from '@/components/ui/badge';
import { Button } from '@/components/ui/button';
import {
  Dialog,
  DialogContent,
  DialogFooter,
  DialogHeader,
  DialogTitle,
} from '@/components/ui/dialog';
import { Input } from '@/components/ui/input';
import { Label } from '@/components/ui/label';
import {
  Select,
  SelectContent,
  SelectItem,
  SelectTrigger,
  SelectValue,
} from '@/components/ui/select';
import { Textarea } from '@/components/ui/textarea';
import {
  APPROVAL_POLICY_OPTIONS,
  buildCronExpression,
  CRON_PRESET_OPTIONS,
  DEFAULT_TIMEZONE,
  defaultOnceDatetimeLocal,
  fromDatetimeLocal,
  INTERVAL_UNIT_OPTIONS,
  PAUSE_REASON_LABELS,
  toIntervalMinutes,
  TRIGGER_TYPE_LABELS,
  type CronPresetKind,
  type IntervalUnit,
} from '@/features/automations/schedule';
import { cn } from '@/lib/utils';
import { formatTime } from '@/utils/format';
import { TONE_BADGE_CLASS, TONE_DOT_CLASS, type SubagentTone } from '../subagentStatus';
import { useSpaceCache } from './queries';

export function automationStatusView(item: SpaceAutomation): {
  label: string;
  tone: SubagentTone;
  actionLabel: string;
} {
  if ((item.waiting_approval_count ?? 0) > 0 || item.last_dispatch_status === 'waiting_approval') {
    return { label: '待审批', tone: 'warning', actionLabel: '去审批' };
  }
  if (item.last_dispatch_status === 'running' || item.last_dispatch_status === 'dispatched') {
    return { label: '运行中', tone: 'running', actionLabel: '查看运行' };
  }
  if (item.state === 'paused' && item.pause_reason === 'consecutive_failures') {
    return { label: '异常暂停', tone: 'error', actionLabel: '修复并启用' };
  }
  if (item.state === 'paused') {
    return { label: '已暂停', tone: 'muted', actionLabel: '详情与记录' };
  }
  if (item.state === 'completed') {
    return { label: '已结束', tone: 'muted', actionLabel: '详情与记录' };
  }
  return { label: '已开启', tone: 'success', actionLabel: '详情与记录' };
}

interface Props {
  spaceId: string;
  automations: SpaceAutomation[];
  agents: SpaceAgent[];
  canManage: boolean;
  onOpenDetail: (automationId: string, title: string, tone: SubagentTone) => void;
}

/** 协作群右侧「自动任务」根标签：全覆盖运行中 / 待审批 / 已开启 / 异常暂停 4 类状态与快捷新建。 */
export function SpaceAutomationsPanel({
  spaceId,
  automations,
  agents,
  canManage,
  onOpenDetail,
}: Props) {
  const [createOpen, setCreateOpen] = useState(false);

  const summary = useMemo(() => {
    let running = 0;
    let approval = 0;
    let active = 0;
    let failed = 0;
    for (const item of automations) {
      const { tone } = automationStatusView(item);
      if (tone === 'running') running += 1;
      else if (tone === 'warning') approval += 1;
      else if (tone === 'error') failed += 1;
      else if (tone === 'success') active += 1;
    }
    return [
      running > 0 ? `${running} 运行中` : null,
      approval > 0 ? `${approval} 待审批` : null,
      active > 0 ? `${active} 已开启` : null,
      failed > 0 ? `${failed} 异常` : null,
    ]
      .filter(Boolean)
      .join(' · ');
  }, [automations]);

  return (
    <div className="relative flex h-full min-h-0 flex-col overflow-hidden">
      <div className="flex shrink-0 items-center justify-between gap-2 border-b border-border px-3 py-2.5">
        <span className="truncate text-xs text-muted-foreground">
          {summary || '暂无群自动任务'}
        </span>
        {canManage && (
          <Button
            type="button"
            size="xs"
            onClick={() => setCreateOpen(true)}
            className="shrink-0 gap-1"
          >
            <Plus className="size-3.5" />
            新建
          </Button>
        )}
      </div>

      <div className="min-h-0 flex-1 overflow-y-auto p-3">
        {automations.length === 0 ? (
          <EmptyState
            compact
            title="暂无群自动任务"
            description="绑定定时或回调触发规则后，执行结果将全状态自动播报至本群"
          />
        ) : (
          <div className="flex flex-col gap-2.5">
            {automations.map((item) => {
              const status = automationStatusView(item);
              const grantCount = item.standing_grants?.tools?.length ?? 0;
              const footLeft =
                status.tone === 'running'
                  ? '刚刚触发'
                  : status.tone === 'warning'
                    ? '策略：写操作需确认'
                    : status.tone === 'error'
                      ? item.last_triggered_at
                        ? `上次尝试：${formatTime(item.last_triggered_at)}`
                        : `连续失败 ${item.consecutive_failures} 次`
                      : [
                          item.next_run_at ? `下次：${formatTime(item.next_run_at)}` : null,
                          grantCount > 0 ? `常驻授权 ${grantCount} 项` : null,
                        ]
                          .filter(Boolean)
                          .join(' · ');

              const pauseLabel = item.pause_reason ? PAUSE_REASON_LABELS[item.pause_reason] : null;

              return (
                <button
                  key={item.id}
                  type="button"
                  onClick={() => onOpenDetail(item.id, item.name, status.tone)}
                  className={cn(
                    'flex w-full cursor-pointer flex-col gap-2 rounded-xl border p-3 text-left transition-colors outline-none focus-visible:ring-2 focus-visible:ring-ring',
                    status.tone === 'warning'
                      ? 'border-[var(--nw-warning-border)] bg-[var(--nw-warning-bg)]/50 hover:bg-[var(--nw-warning-bg)]'
                      : status.tone === 'error'
                        ? 'border-[var(--nw-error-border)] bg-[var(--nw-error-bg)]/60 hover:bg-[var(--nw-error-bg)]'
                        : status.tone === 'running'
                          ? 'border-[var(--nw-primary-border)] bg-card hover:bg-[var(--nw-primary-subtle)]/30'
                          : 'border-border bg-card hover:bg-muted/40',
                  )}
                >
                  <div className="flex w-full items-start justify-between gap-2">
                    <div className="flex min-w-0 flex-col gap-0.5">
                      <span className="truncate text-sm font-semibold text-foreground">
                        {item.name}
                      </span>
                      <span className="truncate text-xs text-muted-foreground">
                        {item.schedule_summary} · {item.agent_name || 'AI员工'}
                      </span>
                    </div>
                    <Badge
                      variant="outline"
                      className={cn('shrink-0 gap-1.5 font-medium', TONE_BADGE_CLASS[status.tone])}
                    >
                      <span className={cn('size-1.5 rounded-full', TONE_DOT_CLASS[status.tone])} />
                      {status.label}
                    </Badge>
                  </div>

                  {(item.description || pauseLabel) && (
                    <p
                      className={cn(
                        'line-clamp-2 text-xs leading-relaxed',
                        status.tone === 'error'
                          ? 'text-[var(--nw-error)]'
                          : 'text-muted-foreground',
                      )}
                    >
                      {status.tone === 'error' && pauseLabel ? pauseLabel : item.description}
                    </p>
                  )}

                  <div className="flex w-full items-center justify-between gap-2 text-xs">
                    <span className="truncate text-[var(--nw-text-tertiary)]">{footLeft}</span>
                    <span
                      className={cn(
                        'inline-flex shrink-0 items-center gap-0.5 font-medium',
                        status.tone === 'warning'
                          ? 'text-[var(--nw-warning-strong)]'
                          : status.tone === 'error'
                            ? 'text-[var(--nw-error)]'
                            : 'text-[var(--nw-type-accent)]',
                      )}
                    >
                      {status.actionLabel}
                      <ChevronRight className="size-3.5" />
                    </span>
                  </div>
                </button>
              );
            })}
          </div>
        )}
      </div>

      <CreateSpaceAutomationDialog
        spaceId={spaceId}
        agents={agents}
        open={createOpen}
        onOpenChange={setCreateOpen}
      />
    </div>
  );
}

function CreateSpaceAutomationDialog({
  spaceId,
  agents,
  open,
  onOpenChange,
}: {
  spaceId: string;
  agents: SpaceAgent[];
  open: boolean;
  onOpenChange: (open: boolean) => void;
}) {
  const cache = useSpaceCache();
  const eligibleAgents = agents.filter(
    (a) => a.enabled && a.credential_mode === 'shared_delegated',
  );
  const [name, setName] = useState('');
  const [agentId, setAgentId] = useState<string>('');
  const [triggerType, setTriggerType] = useState<SpaceTriggerType>('cron');
  const [cronPreset, setCronPreset] = useState<CronPresetKind>('daily');
  const [cronTime, setCronTime] = useState('08:00');
  const [cronExpression, setCronExpression] = useState('0 8 * * *');
  const [intervalValue, setIntervalValue] = useState(30);
  const [intervalUnit, setIntervalUnit] = useState<IntervalUnit>('minutes');
  const [onceRunAt, setOnceRunAt] = useState(() => defaultOnceDatetimeLocal());
  const [approvalPolicy, setApprovalPolicy] =
    useState<SpaceAutomationApprovalPolicy>('wait_approval');
  const [prompt, setPrompt] = useState('');
  const [submitting, setSubmitting] = useState(false);

  const effectiveAgentId =
    agentId && eligibleAgents.some((a) => String(a.agent_id) === agentId)
      ? agentId
      : eligibleAgents[0]
        ? String(eligibleAgents[0].agent_id)
        : '';

  const buildTriggerConfig = (): Record<string, unknown> => {
    if (triggerType === 'cron') {
      return {
        expression: buildCronExpression({
          cron_preset: cronPreset,
          cron_time: cronTime,
          cron_weekdays: [1, 2, 3, 4, 5],
          cron_month_day: 1,
          cron_expression: cronExpression,
        }),
      };
    }
    if (triggerType === 'interval') {
      return { every_minutes: Math.max(1, toIntervalMinutes(intervalValue, intervalUnit)) };
    }
    if (triggerType === 'once') {
      return { run_at: fromDatetimeLocal(onceRunAt) };
    }
    return { auth_mode: 'bearer_token', header_name: 'Authorization' };
  };

  const handleSubmit = async () => {
    if (!name.trim() || !prompt.trim()) {
      toast.warning('请填写自动任务名称与执行指令');
      return;
    }
    const targetAgent = Number(effectiveAgentId);
    if (!targetAgent) {
      toast.warning('请先在「成员」中将至少一位 AI员工设为「授权全群共用」');
      return;
    }
    setSubmitting(true);
    try {
      await spaceApi.createAutomation(spaceId, {
        name: name.trim(),
        agent_id: targetAgent,
        trigger_type: triggerType,
        trigger_config: buildTriggerConfig(),
        timezone: DEFAULT_TIMEZONE,
        session_mode: 'fresh',
        approval_policy: approvalPolicy,
        prompt: prompt.trim(),
      });
      await cache.refreshAutomations(spaceId);
      setName('');
      setPrompt('');
      onOpenChange(false);
      toast.success('已创建群自动任务');
    } catch (error) {
      toast.error(error instanceof Error ? error.message : '创建自动任务失败');
    } finally {
      setSubmitting(false);
    }
  };

  return (
    <Dialog open={open} onOpenChange={onOpenChange}>
      <DialogContent className="sm:max-w-[500px]">
        <DialogHeader>
          <DialogTitle>新建群自动任务</DialogTitle>
        </DialogHeader>

        <div className="flex flex-col gap-3 py-1">
          <div className="flex flex-col gap-1.5">
            <Label htmlFor="auto-name">任务名称</Label>
            <Input
              id="auto-name"
              value={name}
              onChange={(e) => setName(e.target.value)}
              placeholder="例如：每日设备缺陷早报"
            />
          </div>

          <div className="grid grid-cols-2 gap-3">
            <div className="flex flex-col gap-1.5">
              <Label>执行 AI员工</Label>
              <Select
                value={effectiveAgentId}
                disabled={eligibleAgents.length === 0}
                onValueChange={(v) => v && setAgentId(v)}
              >
                <SelectTrigger className="w-full">
                  <SelectValue>
                    {eligibleAgents.find((a) => String(a.agent_id) === effectiveAgentId)?.name ??
                      '需先设 AI员工为授权共用'}
                  </SelectValue>
                </SelectTrigger>
                <SelectContent>
                  {eligibleAgents.map((a) => (
                    <SelectItem key={a.agent_id} value={String(a.agent_id)}>
                      {a.name}
                    </SelectItem>
                  ))}
                </SelectContent>
              </Select>
            </div>

            <div className="flex flex-col gap-1.5">
              <Label>触发方式</Label>
              <Select
                value={triggerType}
                onValueChange={(v) => v && setTriggerType(v as SpaceTriggerType)}
              >
                <SelectTrigger className="w-full">
                  <SelectValue>{TRIGGER_TYPE_LABELS[triggerType]}</SelectValue>
                </SelectTrigger>
                <SelectContent>
                  <SelectItem value="cron">定时周期</SelectItem>
                  <SelectItem value="interval">固定间隔</SelectItem>
                  <SelectItem value="once">仅一次</SelectItem>
                  <SelectItem value="webhook">外部回调</SelectItem>
                </SelectContent>
              </Select>
            </div>
          </div>

          {triggerType === 'cron' && (
            <div className="grid grid-cols-2 gap-3">
              <div className="flex flex-col gap-1.5">
                <Label>周期</Label>
                <Select
                  value={cronPreset}
                  onValueChange={(v) => v && setCronPreset(v as CronPresetKind)}
                >
                  <SelectTrigger className="w-full">
                    <SelectValue>
                      {CRON_PRESET_OPTIONS.find((o) => o.value === cronPreset)?.label ?? '每天'}
                    </SelectValue>
                  </SelectTrigger>
                  <SelectContent>
                    {CRON_PRESET_OPTIONS.map((opt) => (
                      <SelectItem key={opt.value} value={opt.value}>
                        {opt.label}
                      </SelectItem>
                    ))}
                  </SelectContent>
                </Select>
              </div>
              {cronPreset === 'custom' ? (
                <div className="flex flex-col gap-1.5">
                  <Label htmlFor="auto-cron-expr">Cron 表达式</Label>
                  <Input
                    id="auto-cron-expr"
                    value={cronExpression}
                    onChange={(e) => setCronExpression(e.target.value)}
                    placeholder="0 8 * * *"
                  />
                </div>
              ) : (
                <div className="flex flex-col gap-1.5">
                  <Label htmlFor="auto-cron-time">执行时间</Label>
                  <Input
                    id="auto-cron-time"
                    type="time"
                    value={cronTime}
                    onChange={(e) => setCronTime(e.target.value)}
                  />
                </div>
              )}
            </div>
          )}

          {triggerType === 'interval' && (
            <div className="grid grid-cols-2 gap-3">
              <div className="flex flex-col gap-1.5">
                <Label htmlFor="auto-interval-val">间隔数值</Label>
                <Input
                  id="auto-interval-val"
                  type="number"
                  min={1}
                  value={intervalValue}
                  onChange={(e) => setIntervalValue(Math.max(1, Number(e.target.value) || 1))}
                />
              </div>
              <div className="flex flex-col gap-1.5">
                <Label>单位</Label>
                <Select
                  value={intervalUnit}
                  onValueChange={(v) => v && setIntervalUnit(v as IntervalUnit)}
                >
                  <SelectTrigger className="w-full">
                    <SelectValue>
                      {INTERVAL_UNIT_OPTIONS.find((o) => o.value === intervalUnit)?.label ?? '分钟'}
                    </SelectValue>
                  </SelectTrigger>
                  <SelectContent>
                    {INTERVAL_UNIT_OPTIONS.map((opt) => (
                      <SelectItem key={opt.value} value={opt.value}>
                        {opt.label}
                      </SelectItem>
                    ))}
                  </SelectContent>
                </Select>
              </div>
            </div>
          )}

          {triggerType === 'once' && (
            <div className="flex flex-col gap-1.5">
              <Label htmlFor="auto-once-at">执行时间</Label>
              <Input
                id="auto-once-at"
                type="datetime-local"
                value={onceRunAt}
                onChange={(e) => setOnceRunAt(e.target.value)}
              />
            </div>
          )}

          <div className="flex flex-col gap-1.5">
            <Label>写操作审批策略</Label>
            <Select
              value={approvalPolicy}
              onValueChange={(v) => v && setApprovalPolicy(v as SpaceAutomationApprovalPolicy)}
            >
              <SelectTrigger className="w-full">
                <SelectValue>
                  {APPROVAL_POLICY_OPTIONS.find((o) => o.value === approvalPolicy)?.label}
                </SelectValue>
              </SelectTrigger>
              <SelectContent>
                {APPROVAL_POLICY_OPTIONS.map((opt) => (
                  <SelectItem key={opt.value} value={opt.value}>
                    {opt.label}
                  </SelectItem>
                ))}
              </SelectContent>
            </Select>
          </div>

          <div className="flex flex-col gap-1.5">
            <Label htmlFor="auto-prompt">执行指令</Label>
            <Textarea
              id="auto-prompt"
              value={prompt}
              onChange={(e) => setPrompt(e.target.value)}
              rows={3}
              placeholder="描述触发时希望 AI员工执行的检查、汇总与交付要求"
            />
          </div>
        </div>

        <DialogFooter>
          <Button type="button" variant="outline" onClick={() => onOpenChange(false)}>
            取消
          </Button>
          <Button
            type="button"
            disabled={eligibleAgents.length === 0}
            loading={submitting}
            onClick={() => void handleSubmit()}
          >
            创建
          </Button>
        </DialogFooter>
      </DialogContent>
    </Dialog>
  );
}
