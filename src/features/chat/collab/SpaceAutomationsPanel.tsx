import { ChevronRight, Plus } from 'lucide-react';
import { useMemo, useState } from 'react';
import { toast } from 'sonner';
import type { WebhookAuthMode } from '@/api/automations';
import {
  spaceApi,
  type Space,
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
  SPACE_APPROVAL_POLICY_HINT,
  automationToFormValues,
  buildCronExpression,
  CRON_PRESET_OPTIONS,
  DEFAULT_TIMEZONE,
  fromDatetimeLocal,
  INTERVAL_UNIT_OPTIONS,
  PAUSE_REASON_LABELS,
  toIntervalMinutes,
  TRIGGER_TYPE_LABELS,
  WEBHOOK_AUTH_OPTIONS,
  WEEKDAY_OPTIONS,
  type CronPresetKind,
  type IntervalUnit,
} from '@/features/automations/schedule';
import {
  WebhookSecretDialog,
  type WebhookSecretPayload,
} from '@/features/automations/WebhookSecretDialog';
import { FieldHint } from '@/features/extensions/ExtensionsLayout';
import { cn } from '@/lib/utils';
import { formatTime } from '@/utils/format';
import { TONE_BADGE_CLASS, TONE_DOT_CLASS, type SubagentTone } from '../subagentStatus';
import { SPACE_DEFAULT_TIER_LABELS, concreteSpaceTierOf } from './accessTier';
import { useSpaceCache } from './queries';

export function automationStatusView(item: SpaceAutomation): {
  label: string;
  tone: SubagentTone;
  actionLabel: string;
} {
  if ((item.waiting_approval_count ?? 0) > 0 || item.last_dispatch_status === 'waiting_approval') {
    return { label: '待审批', tone: 'warning', actionLabel: '去审批' };
  }
  if (
    item.active_run_id ||
    item.last_dispatch_status === 'running' ||
    item.last_dispatch_status === 'dispatched'
  ) {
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
  space?: Space;
  automations: SpaceAutomation[];
  agents: SpaceAgent[];
  canManage: boolean;
  onOpenDetail: (automationId: string, title: string, tone: SubagentTone) => void;
}

/** 协作群右侧「自动任务」根标签：全覆盖运行中 / 待审批 / 已开启 / 异常暂停 4 类状态与快捷新建。 */
export function SpaceAutomationsPanel({
  spaceId,
  space,
  automations,
  agents,
  canManage,
  onOpenDetail,
}: Props) {
  const [createOpen, setCreateOpen] = useState(false);
  const [webhookSecret, setWebhookSecret] = useState<WebhookSecretPayload | null>(null);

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
                  ? '运行中'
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
              const subtitle = [
                item.schedule_summary,
                item.agent_name || (item.agent_id == null ? '群助手' : 'AI员工'),
                item.owner_name || null,
              ]
                .filter(Boolean)
                .join(' · ');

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
                      <span className="truncate text-xs text-muted-foreground">{subtitle}</span>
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

      {createOpen && (
        <SpaceAutomationFormDialog
          spaceId={spaceId}
          space={space}
          agents={agents}
          open={createOpen}
          onOpenChange={setCreateOpen}
          onCreatedWebhook={setWebhookSecret}
        />
      )}

      <WebhookSecretDialog payload={webhookSecret} onClose={() => setWebhookSecret(null)} />
    </div>
  );
}

export interface SpaceAutomationFormDialogProps {
  spaceId: string;
  space?: Space;
  agents: SpaceAgent[];
  current?: SpaceAutomation;
  open: boolean;
  onOpenChange: (open: boolean) => void;
  onCreatedWebhook?: (payload: WebhookSecretPayload) => void;
  onSaved?: (automation: SpaceAutomation) => void;
}

const SPACE_ASSISTANT_VALUE = 'space_assistant';

/** 协作群自动任务创建 / 编辑弹窗：支持内置「群助手」（agent_id: null）与本群已启用专职 AI员工，支持定时/间隔/单次/Webhook。 */
export function SpaceAutomationFormDialog({
  spaceId,
  space,
  agents,
  current,
  open,
  onOpenChange,
  onCreatedWebhook,
  onSaved,
}: SpaceAutomationFormDialogProps) {
  const cache = useSpaceCache();
  const isEdit = Boolean(current);
  const initial = useMemo(() => automationToFormValues(current), [current]);

  const assistantAgent = useMemo(() => agents.find((a) => a.is_space_assistant), [agents]);
  const specialistAgents = useMemo(
    () => agents.filter((a) => !a.is_space_assistant && a.enabled && a.agent_id != null),
    [agents],
  );

  const [name, setName] = useState(initial.name);
  const [description, setDescription] = useState(initial.description);
  const [agentValue, setAgentValue] = useState<string>(() => {
    if (current) {
      return current.agent_id == null ? SPACE_ASSISTANT_VALUE : String(current.agent_id);
    }
    return SPACE_ASSISTANT_VALUE;
  });
  const [triggerType, setTriggerType] = useState<SpaceTriggerType>(initial.trigger_type);
  const [cronPreset, setCronPreset] = useState<CronPresetKind>(initial.cron_preset);
  const [cronTime, setCronTime] = useState(initial.cron_time);
  const [cronWeekdays, setCronWeekdays] = useState<number[]>(initial.cron_weekdays);
  const [cronMonthDay, setCronMonthDay] = useState<number>(initial.cron_month_day);
  const [cronExpression, setCronExpression] = useState(initial.cron_expression);
  const [intervalValue, setIntervalValue] = useState(initial.interval_value);
  const [intervalUnit, setIntervalUnit] = useState<IntervalUnit>(initial.interval_unit);
  const [onceRunAt, setOnceRunAt] = useState(initial.once_run_at);
  const [webhookAuthMode, setWebhookAuthMode] = useState<WebhookAuthMode>(
    initial.webhook_auth_mode,
  );
  const [webhookHeaderName, setWebhookHeaderName] = useState(initial.webhook_header_name);
  const [approvalPolicy, setApprovalPolicy] = useState<SpaceAutomationApprovalPolicy>(
    current ? initial.approval_policy : 'wait_approval',
  );
  const [prompt, setPrompt] = useState(initial.prompt);
  const [submitting, setSubmitting] = useState(false);

  const effectiveAgentValue =
    agentValue === SPACE_ASSISTANT_VALUE ||
    specialistAgents.some((a) => String(a.agent_id) === agentValue)
      ? agentValue
      : SPACE_ASSISTANT_VALUE;

  const selectedSpecialist = specialistAgents.find(
    (a) => String(a.agent_id) === effectiveAgentValue,
  );
  const selectedAgentLabel =
    effectiveAgentValue === SPACE_ASSISTANT_VALUE
      ? (assistantAgent?.name ?? '群助手')
      : (selectedSpecialist?.name ?? assistantAgent?.name ?? '群助手');

  const isSpaceAdmin = space?.current_user_role === 'owner' || space?.current_user_role === 'admin';

  const resolveTargetEffectiveTier = (agentKey: string) => {
    const target =
      agentKey === SPACE_ASSISTANT_VALUE
        ? assistantAgent
        : specialistAgents.find((a) => String(a.agent_id) === agentKey);
    if (target?.effective_access_tier) {
      return concreteSpaceTierOf(target.effective_access_tier);
    }
    if (space?.default_access_tier) {
      return concreteSpaceTierOf(space.default_access_tier);
    }
    return undefined;
  };

  const targetEffectiveTier = resolveTargetEffectiveTier(effectiveAgentValue);
  const targetAllowsAutoApprove = targetEffectiveTier === 'auto_approve';
  const canUseAutoApprove = Boolean(space && isSpaceAdmin && targetAllowsAutoApprove);
  const autoApproveDisabledSubtext = !space
    ? '群权限加载中'
    : !isSpaceAdmin
      ? '仅群主或管理员可用'
      : '需目标生效权限为自动审批';
  const autoApproveBlockedReason = !space
    ? '正在核验群权限配置，暂不可开启「自动放行」'
    : !isSpaceAdmin
      ? '仅群主或管理员可为群自动任务开启「自动放行」'
      : `目标「${selectedAgentLabel}」在群内生效权限为「${
          targetEffectiveTier ? SPACE_DEFAULT_TIER_LABELS[targetEffectiveTier] : '非自动审批'
        }」，仅当生效权限为「自动审批」时才可开启「自动放行」`;
  const autoApproveViolated = approvalPolicy === 'auto_approve' && !canUseAutoApprove;

  const handleAgentChange = (nextAgentValue: string) => {
    setAgentValue(nextAgentValue);
    if (approvalPolicy === 'auto_approve') {
      const nextTier = resolveTargetEffectiveTier(nextAgentValue);
      if (!isSpaceAdmin || nextTier !== 'auto_approve') {
        setApprovalPolicy('wait_approval');
        toast.info('所选 AI员工生效权限非「自动审批」，已将写操作审批切换为「写操作等待审批」');
      }
    }
  };

  const toggleWeekday = (day: number) => {
    setCronWeekdays((prev) =>
      prev.includes(day)
        ? prev.length > 1
          ? prev.filter((d) => d !== day)
          : prev
        : [...prev, day],
    );
  };

  const buildTriggerConfig = (): Record<string, unknown> => {
    if (triggerType === 'cron') {
      return {
        expression: buildCronExpression({
          cron_preset: cronPreset,
          cron_time: cronTime,
          cron_weekdays: cronWeekdays,
          cron_month_day: cronMonthDay,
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
    return {
      auth_mode: webhookAuthMode,
      header_name:
        webhookHeaderName.trim() ||
        (webhookAuthMode === 'hmac_sha256' ? 'X-Webhook-Signature' : 'Authorization'),
    };
  };

  const handleSubmit = async () => {
    if (!name.trim() || !prompt.trim()) {
      toast.warning('请填写自动任务名称与执行指令');
      return;
    }
    if (approvalPolicy === 'auto_approve' && !canUseAutoApprove) {
      toast.warning(autoApproveBlockedReason);
      return;
    }
    const targetAgentId =
      effectiveAgentValue === SPACE_ASSISTANT_VALUE ? null : Number(effectiveAgentValue);
    setSubmitting(true);
    try {
      const payload = {
        name: name.trim(),
        description: description.trim() || null,
        agent_id: targetAgentId,
        trigger_type: triggerType,
        trigger_config: buildTriggerConfig(),
        timezone: current?.timezone || DEFAULT_TIMEZONE,
        session_mode: current?.session_mode || ('fresh' as const),
        approval_policy: approvalPolicy,
        prompt: prompt.trim(),
      };

      if (current) {
        const updated = await spaceApi.updateAutomation(spaceId, current, payload);
        await cache.refreshAutomationDetail(spaceId, current.id);
        onSaved?.(updated);
        onOpenChange(false);
        toast.success('已更新群自动任务');
      } else {
        const created = await spaceApi.createAutomation(spaceId, payload);
        await cache.refreshAutomations(spaceId);
        onSaved?.(created);
        onOpenChange(false);
        toast.success('已创建群自动任务');
        if (created.webhook_secret && created.webhook) {
          onCreatedWebhook?.({
            automationName: created.name,
            webhook: created.webhook,
            secret: created.webhook_secret,
          });
        }
      }
    } catch (error) {
      toast.error(
        error instanceof Error ? error.message : isEdit ? '更新自动任务失败' : '创建自动任务失败',
      );
    } finally {
      setSubmitting(false);
    }
  };

  return (
    <Dialog open={open} onOpenChange={onOpenChange}>
      <DialogContent className="sm:max-w-[520px]">
        <DialogHeader>
          <DialogTitle>{isEdit ? '编辑群自动任务' : '新建群自动任务'}</DialogTitle>
        </DialogHeader>

        <div className="flex max-h-[68vh] flex-col gap-3 overflow-y-auto py-1 pr-1">
          <div className="flex flex-col gap-1.5">
            <Label htmlFor="auto-name">任务名称</Label>
            <Input
              id="auto-name"
              value={name}
              onChange={(e) => setName(e.target.value)}
              placeholder="例如：每日设备缺陷早报"
            />
          </div>

          <div className="flex flex-col gap-1.5">
            <Label htmlFor="auto-desc">任务说明</Label>
            <Input
              id="auto-desc"
              value={description}
              onChange={(e) => setDescription(e.target.value)}
              placeholder="可选，简述任务用途与播报目标"
            />
          </div>

          <div className="grid grid-cols-2 gap-3">
            <div className="flex flex-col gap-1.5">
              <Label>执行 AI员工</Label>
              <Select value={effectiveAgentValue} onValueChange={(v) => v && handleAgentChange(v)}>
                <SelectTrigger className="w-full" aria-label="选择执行 AI员工">
                  <SelectValue>{selectedAgentLabel}</SelectValue>
                </SelectTrigger>
                <SelectContent>
                  <SelectItem value={SPACE_ASSISTANT_VALUE}>
                    <span className="flex flex-col">
                      <span>{assistantAgent?.name ?? '群助手'}</span>
                      <span className="text-[11px] text-muted-foreground">
                        内置群助手 · 无需个人凭据
                      </span>
                    </span>
                  </SelectItem>
                  {specialistAgents.map((a) => (
                    <SelectItem key={a.agent_id} value={String(a.agent_id)}>
                      <span className="flex flex-col">
                        <span>{a.name}</span>
                        <span className="text-[11px] text-muted-foreground">
                          {a.delegated_by_name ? `${a.delegated_by_name}委托共用` : '全群共享'}
                        </span>
                      </span>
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
                <SelectTrigger className="w-full" aria-label="选择触发方式">
                  <SelectValue>{TRIGGER_TYPE_LABELS[triggerType]}</SelectValue>
                </SelectTrigger>
                <SelectContent>
                  <SelectItem value="cron">定时周期</SelectItem>
                  <SelectItem value="interval">固定间隔</SelectItem>
                  <SelectItem value="once">仅一次</SelectItem>
                  <SelectItem value="webhook">Webhook</SelectItem>
                </SelectContent>
              </Select>
            </div>
          </div>

          {triggerType === 'cron' && (
            <div className="flex flex-col gap-2.5">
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

              {cronPreset === 'weekly' && (
                <div className="flex flex-wrap gap-1.5">
                  {WEEKDAY_OPTIONS.map((opt) => {
                    const active = cronWeekdays.includes(opt.value);
                    return (
                      <button
                        key={opt.value}
                        type="button"
                        onClick={() => toggleWeekday(opt.value)}
                        className={cn(
                          'cursor-pointer rounded-md border px-2 py-1 text-xs transition-colors',
                          active
                            ? 'border-[var(--nw-primary-border)] bg-[var(--nw-primary-subtle)] font-medium text-[var(--nw-type-accent)]'
                            : 'border-border bg-muted text-muted-foreground hover:text-foreground',
                        )}
                      >
                        {opt.label}
                      </button>
                    );
                  })}
                </div>
              )}

              {cronPreset === 'monthly' && (
                <div className="flex items-center gap-2">
                  <Label htmlFor="auto-month-day" className="shrink-0">
                    每月第
                  </Label>
                  <Input
                    id="auto-month-day"
                    type="number"
                    min={1}
                    max={31}
                    value={cronMonthDay}
                    onChange={(e) =>
                      setCronMonthDay(Math.min(31, Math.max(1, Number(e.target.value) || 1)))
                    }
                    className="w-24"
                  />
                  <span className="text-xs text-muted-foreground">日</span>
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

          {triggerType === 'webhook' && (
            <div className="grid grid-cols-2 gap-3">
              <div className="flex flex-col gap-1.5">
                <Label>鉴权方式</Label>
                <Select
                  value={webhookAuthMode}
                  onValueChange={(v) => {
                    if (!v) return;
                    const mode = v as WebhookAuthMode;
                    setWebhookAuthMode(mode);
                    setWebhookHeaderName(
                      mode === 'hmac_sha256' ? 'X-Webhook-Signature' : 'Authorization',
                    );
                  }}
                >
                  <SelectTrigger className="w-full">
                    <SelectValue>
                      {WEBHOOK_AUTH_OPTIONS.find((o) => o.value === webhookAuthMode)?.label}
                    </SelectValue>
                  </SelectTrigger>
                  <SelectContent>
                    {WEBHOOK_AUTH_OPTIONS.map((opt) => (
                      <SelectItem key={opt.value} value={opt.value}>
                        {opt.label}
                      </SelectItem>
                    ))}
                  </SelectContent>
                </Select>
              </div>
              <div className="flex flex-col gap-1.5">
                <Label htmlFor="auto-webhook-header">鉴权请求头</Label>
                <Input
                  id="auto-webhook-header"
                  value={webhookHeaderName}
                  onChange={(e) => setWebhookHeaderName(e.target.value)}
                  placeholder="Authorization"
                />
              </div>
            </div>
          )}

          <div className="flex flex-col gap-1.5">
            <FieldHint
              htmlFor="space-auto-approval"
              label="写操作审批策略"
              hint={SPACE_APPROVAL_POLICY_HINT}
            />
            <Select
              value={approvalPolicy}
              onValueChange={(v) => v && setApprovalPolicy(v as SpaceAutomationApprovalPolicy)}
            >
              <SelectTrigger
                id="space-auto-approval"
                aria-invalid={autoApproveViolated}
                aria-describedby={autoApproveViolated ? 'space-auto-approval-error' : undefined}
                className="w-full"
              >
                <SelectValue>
                  {APPROVAL_POLICY_OPTIONS.find((o) => o.value === approvalPolicy)?.label}
                </SelectValue>
              </SelectTrigger>
              <SelectContent>
                {APPROVAL_POLICY_OPTIONS.map((opt) => {
                  const itemDisabled = opt.value === 'auto_approve' && !canUseAutoApprove;
                  return (
                    <SelectItem key={opt.value} value={opt.value} disabled={itemDisabled}>
                      {itemDisabled ? (
                        <span className="flex flex-col">
                          <span>{opt.label}</span>
                          <span className="text-[11px] text-muted-foreground">
                            {autoApproveDisabledSubtext}
                          </span>
                        </span>
                      ) : (
                        opt.label
                      )}
                    </SelectItem>
                  );
                })}
              </SelectContent>
            </Select>
            {autoApproveViolated && (
              <p id="space-auto-approval-error" role="alert" className="text-xs text-destructive">
                {autoApproveBlockedReason}
              </p>
            )}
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
          <Button type="button" loading={submitting} onClick={() => void handleSubmit()}>
            {isEdit ? '保存' : '创建'}
          </Button>
        </DialogFooter>
      </DialogContent>
    </Dialog>
  );
}
