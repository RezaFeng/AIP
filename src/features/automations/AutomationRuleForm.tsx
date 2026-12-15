import { zodResolver } from '@hookform/resolvers/zod';
import {
  AlertCircle,
  ArrowUpRight,
  CalendarClock,
  KeyRound,
  RefreshCw,
  ShieldCheck,
  Trash2,
} from 'lucide-react';
import { useEffect, useMemo, useState } from 'react';
import { Controller, useForm, useWatch } from 'react-hook-form';
import { useNavigate } from 'react-router';
import { z } from 'zod';
import type { Agent, AvailableModel } from '@/api/agents';
import type { Automation, AutomationTriggerType } from '@/api/automations';
import type { Project } from '@/api/projects';
import { confirmDialog } from '@/components/ConfirmDialog';
import { CopyActionButton } from '@/components/CopyActionButton';
import { InfoPanel } from '@/components/InfoPanel';
import { SegmentedControl } from '@/components/SegmentedControl';
import { Badge } from '@/components/ui/badge';
import { Button } from '@/components/ui/button';
import { Input } from '@/components/ui/input';
import {
  Select,
  SelectContent,
  SelectItem,
  SelectTrigger,
  SelectValue,
} from '@/components/ui/select';
import { Textarea } from '@/components/ui/textarea';
import { displayName, useCurrentUser } from '@/features/auth/useCurrentUser';
import { cn } from '@/lib/utils';
import { FieldLabel } from './FieldLabel';
import { useSchedulePreview } from './queries';
import {
  APPROVAL_POLICY_HINT,
  APPROVAL_POLICY_OPTIONS,
  SPACE_APPROVAL_POLICY_HINT,
  automationToFormValues,
  buildCronExpression,
  buildWebhookUrl,
  CRON_PRESET_OPTIONS,
  formValuesToTriggerConfig,
  INTERVAL_UNIT_OPTIONS,
  SESSION_MODE_OPTIONS,
  TIMEZONE_OPTIONS,
  toIntervalMinutes,
  TRIGGER_TYPE_LABELS,
  WEBHOOK_AUTH_OPTIONS,
  WEEKDAY_OPTIONS,
  type AutomationFormValues,
} from './schedule';

const DEFAULT_AGENT_VALUE = '__default__';
const DEFAULT_MODEL_VALUE = '__inherit__';
const DEFAULT_PROJECT_VALUE = '__default_workspace__';

const MONTH_DAY_OPTIONS = Array.from({ length: 31 }, (_, i) => ({
  value: String(i + 1),
  label: `每月 ${i + 1} 日`,
}));

const TRIGGER_OPTIONS: { value: AutomationTriggerType; label: string }[] = [
  { value: 'cron', label: TRIGGER_TYPE_LABELS.cron },
  { value: 'interval', label: TRIGGER_TYPE_LABELS.interval },
  { value: 'once', label: TRIGGER_TYPE_LABELS.once },
  { value: 'webhook', label: TRIGGER_TYPE_LABELS.webhook },
];

const formSchema = z
  .object({
    name: z.string().trim().min(1, '请输入自动任务名称').max(128, '最多 128 个字'),
    description: z.string().max(512, '最多 512 个字'),
    prompt: z.string().trim().min(1, '请输入自动任务内容').max(16384, '最多 16384 个字'),
    project_id: z.string().nullable(),
    agent_id: z.number().int().positive().nullable(),
    model_id: z.number().int().positive().nullable(),
    session_mode: z.enum(['fresh', 'reuse']),
    approval_policy: z.enum(['wait_approval', 'deny_unapproved', 'auto_approve']),
    trigger_type: z.enum(['once', 'cron', 'interval', 'webhook']),
    timezone: z.string().trim().min(1, '请选择时区').max(64),
    cron_preset: z.enum(['daily', 'weekdays', 'weekly', 'monthly', 'custom']),
    cron_time: z.string(),
    cron_weekdays: z.array(z.number()),
    cron_month_day: z.number().int().min(1).max(31),
    cron_expression: z.string(),
    interval_value: z.number(),
    interval_unit: z.enum(['minutes', 'hours', 'days']),
    once_run_at: z.string(),
    webhook_auth_mode: z.enum(['bearer_token', 'hmac_sha256']),
    webhook_header_name: z.string(),
  })
  .superRefine((val, ctx) => {
    if (val.trigger_type === 'cron') {
      if (val.cron_preset === 'weekly' && val.cron_weekdays.length === 0) {
        ctx.addIssue({
          code: 'custom',
          path: ['cron_weekdays'],
          message: '请至少选择一个星期',
        });
      }
      if (val.cron_preset === 'custom') {
        const parts = val.cron_expression.trim().split(/\s+/).filter(Boolean);
        if (parts.length !== 5) {
          ctx.addIssue({
            code: 'custom',
            path: ['cron_expression'],
            message: '请输入标准 5 段 Cron 表达式（分 时 日 月 周）',
          });
        }
      }
    }
    if (val.trigger_type === 'interval') {
      const mins = toIntervalMinutes(val.interval_value, val.interval_unit);
      if (!Number.isFinite(mins) || mins < 5) {
        ctx.addIssue({
          code: 'custom',
          path: ['interval_value'],
          message: '固定间隔不能小于 5 分钟',
        });
      } else if (mins > 43200) {
        ctx.addIssue({
          code: 'custom',
          path: ['interval_value'],
          message: '固定间隔不能超过 30 天',
        });
      }
    }
    if (val.trigger_type === 'once' && !val.once_run_at.trim()) {
      ctx.addIssue({
        code: 'custom',
        path: ['once_run_at'],
        message: '请选择执行时间',
      });
    }
    if (val.trigger_type === 'webhook') {
      const header = val.webhook_header_name.trim();
      if (!header || header.length > 64 || !/^[A-Za-z0-9-]+$/.test(header)) {
        ctx.addIssue({
          code: 'custom',
          path: ['webhook_header_name'],
          message: '请求头名称仅支持字母、数字和连字符',
        });
      }
    }
  });

interface Props {
  formId: string;
  current?: Automation;
  agents: Agent[];
  defaultAgentName?: string | null;
  models: AvailableModel[];
  projects?: Project[];
  disabled?: boolean;
  spaceAutoApprovePolicy?: {
    allowed: boolean;
    reason?: string;
  };
  onSubmit: (values: AutomationFormValues) => Promise<void> | void;
  onDirtyChange?: (dirty: boolean) => void;
  onRotateWebhookSecret?: () => Promise<void>;
  onRevokeStandingGrant?: (toolId: number | null) => Promise<void>;
}

export function AutomationRuleForm({
  formId,
  current,
  agents,
  defaultAgentName,
  models,
  projects = [],
  disabled = false,
  spaceAutoApprovePolicy,
  onSubmit,
  onDirtyChange,
  onRotateWebhookSecret,
  onRevokeStandingGrant,
}: Props) {
  const navigate = useNavigate();
  const userQuery = useCurrentUser();

  const defaultValues = useMemo(() => automationToFormValues(current), [current]);
  const form = useForm<AutomationFormValues>({
    resolver: zodResolver(formSchema),
    defaultValues,
  });

  const {
    control,
    register,
    handleSubmit,
    setValue,
    setError,
    clearErrors,
    formState: { errors, isDirty },
  } = form;

  const isSpaceScope = Boolean(
    current?.scope === 'space' || current?.space_id || spaceAutoApprovePolicy,
  );
  const autoApproveAllowed = !isSpaceScope || Boolean(spaceAutoApprovePolicy?.allowed);
  const autoApproveBlockedReason =
    spaceAutoApprovePolicy?.reason ||
    '协作群内仅群主或管理员且目标 AI员工生效权限为「自动审批」时才可开启「自动放行」';

  useEffect(() => {
    onDirtyChange?.(isDirty);
  }, [isDirty, onDirtyChange]);

  const watched = useWatch({ control });
  const approvalPolicy = watched.approval_policy ?? defaultValues.approval_policy;
  const autoApproveViolated =
    isSpaceScope && !autoApproveAllowed && approvalPolicy === 'auto_approve';
  const triggerType = watched.trigger_type ?? defaultValues.trigger_type;
  const cronPreset = watched.cron_preset ?? defaultValues.cron_preset;
  const cronTime = watched.cron_time ?? defaultValues.cron_time;
  const cronWeekdays = watched.cron_weekdays ?? defaultValues.cron_weekdays;
  const cronMonthDay = watched.cron_month_day ?? defaultValues.cron_month_day;
  const cronExpression = watched.cron_expression ?? defaultValues.cron_expression;
  const intervalValue = watched.interval_value ?? defaultValues.interval_value;
  const intervalUnit = watched.interval_unit ?? defaultValues.interval_unit;
  const onceRunAt = watched.once_run_at ?? defaultValues.once_run_at;
  const timezone = watched.timezone ?? defaultValues.timezone;

  const previewCandidate = useMemo(() => {
    if (triggerType === 'webhook') return null;
    const merged: AutomationFormValues = {
      ...defaultValues,
      trigger_type: triggerType,
      cron_preset: cronPreset,
      cron_time: cronTime,
      cron_weekdays: cronWeekdays,
      cron_month_day: cronMonthDay,
      cron_expression: cronExpression,
      interval_value: intervalValue,
      interval_unit: intervalUnit,
      once_run_at: onceRunAt,
      timezone,
    };
    const trigger_config = formValuesToTriggerConfig(merged);
    if (triggerType === 'once' && !onceRunAt.trim()) return null;
    if (triggerType === 'cron' && !buildCronExpression(merged).trim()) return null;
    return {
      trigger_type: triggerType,
      trigger_config,
      timezone,
      count: 3,
    };
  }, [
    defaultValues,
    triggerType,
    cronPreset,
    cronTime,
    cronWeekdays,
    cronMonthDay,
    cronExpression,
    intervalValue,
    intervalUnit,
    onceRunAt,
    timezone,
  ]);

  const [debouncedPreview, setDebouncedPreview] = useState(previewCandidate);
  useEffect(() => {
    const timer = window.setTimeout(() => setDebouncedPreview(previewCandidate), 350);
    return () => window.clearTimeout(timer);
  }, [previewCandidate]);

  const previewQuery = useSchedulePreview(debouncedPreview, triggerType !== 'webhook');

  const resolvedDefaultAgentName =
    defaultAgentName || (current?.agent_id == null ? current?.agent_name : null);
  const defaultAgentLabel = resolvedDefaultAgentName
    ? `${resolvedDefaultAgentName}（默认）`
    : '默认 AI员工';

  const agentItems = useMemo(() => {
    const base = [
      { value: DEFAULT_AGENT_VALUE, label: defaultAgentLabel },
      ...agents.map((a) => ({
        value: String(a.id),
        label: a.enabled ? a.name : `${a.name}（已停用）`,
      })),
    ];
    if (current?.agent_id != null && !agents.some((a) => a.id === current.agent_id)) {
      base.push({
        value: String(current.agent_id),
        label: current.agent_name
          ? `${current.agent_name}（不可用）`
          : `AI员工 #${current.agent_id}`,
      });
    }
    return base;
  }, [agents, current, defaultAgentLabel]);

  const modelItems = useMemo(() => {
    const base = [
      { value: DEFAULT_MODEL_VALUE, label: '跟随 AI员工默认模型' },
      ...models.map((m) => ({
        value: String(m.id),
        label: m.notice ? `${m.display_name}（${m.notice}）` : m.display_name,
      })),
    ];
    if (current?.model_id != null && !models.some((m) => m.id === current.model_id)) {
      base.push({
        value: String(current.model_id),
        label: `模型 #${current.model_id}（不可用）`,
      });
    }
    return base;
  }, [models, current]);

  const projectItems = useMemo(() => {
    const base = [
      { value: DEFAULT_PROJECT_VALUE, label: '默认工作区' },
      ...projects.map((p) => ({ value: p.id, label: p.name })),
    ];
    if (current?.project_id && !projects.some((p) => p.id === current.project_id)) {
      base.push({
        value: current.project_id,
        label: current.project_name ? `${current.project_name}（不可用）` : '原关联项目（不可用）',
      });
    }
    return base;
  }, [projects, current]);

  const timezoneItems = useMemo(() => {
    if (TIMEZONE_OPTIONS.some((tz) => tz.value === timezone)) return TIMEZONE_OPTIONS;
    return [{ value: timezone, label: timezone }, ...TIMEZONE_OPTIONS];
  }, [timezone]);

  const linkedSessionId = current?.dedicated_session_id || current?.source_session_id || null;
  const standingTools = current?.standing_grants.tools ?? [];
  const hasStandingGrants =
    Boolean(current) && (standingTools.length > 0 || current!.standing_grants.mode !== 'ask');

  return (
    <form
      id={formId}
      className="flex flex-col gap-6"
      onSubmit={handleSubmit((values) => {
        if (isSpaceScope && !autoApproveAllowed && values.approval_policy === 'auto_approve') {
          setError('approval_policy', { type: 'manual', message: autoApproveBlockedReason });
          return;
        }
        return onSubmit(values);
      })}
      noValidate
    >
      <div className="flex flex-col gap-4">
        <div className="flex flex-col gap-2">
          <FieldLabel htmlFor={`${formId}-name`} label="自动任务名称" />
          <Input
            id={`${formId}-name`}
            maxLength={128}
            disabled={disabled}
            placeholder="例如：每日设备缺陷汇总"
            aria-invalid={Boolean(errors.name)}
            {...register('name')}
          />
          {errors.name && <p className="text-xs text-destructive">{errors.name.message}</p>}
        </div>

        <div className="flex flex-col gap-2">
          <FieldLabel htmlFor={`${formId}-prompt`} label="自动任务内容" />
          <Textarea
            id={`${formId}-prompt`}
            rows={4}
            maxLength={16384}
            disabled={disabled}
            placeholder="描述任务触发后希望 AI员工完成的具体工作与输出要求"
            aria-invalid={Boolean(errors.prompt)}
            {...register('prompt')}
          />
          {errors.prompt && <p className="text-xs text-destructive">{errors.prompt.message}</p>}
        </div>

        <div className="flex flex-col gap-2">
          <FieldLabel htmlFor={`${formId}-desc`} label="补充说明" />
          <Input
            id={`${formId}-desc`}
            maxLength={512}
            disabled={disabled}
            placeholder="选填，一句话概括用途"
            aria-invalid={Boolean(errors.description)}
            {...register('description')}
          />
          {errors.description && (
            <p className="text-xs text-destructive">{errors.description.message}</p>
          )}
        </div>
      </div>

      <div className="divide-y divide-border rounded-lg border border-border bg-card">
        <div className="flex items-center justify-between gap-4 px-4 py-2.5">
          <FieldLabel htmlFor={`${formId}-agent`} label="执行 AI员工" />
          <Controller
            control={control}
            name="agent_id"
            render={({ field }) => (
              <Select
                disabled={disabled}
                value={field.value == null ? DEFAULT_AGENT_VALUE : String(field.value)}
                items={agentItems}
                onValueChange={(val) => {
                  if (!val || val === DEFAULT_AGENT_VALUE) field.onChange(null);
                  else field.onChange(Number(val));
                }}
              >
                <SelectTrigger id={`${formId}-agent`} size="sm" className="w-[180px] sm:w-[220px]">
                  <SelectValue />
                </SelectTrigger>
                <SelectContent align="end">
                  <SelectItem value={DEFAULT_AGENT_VALUE}>{defaultAgentLabel}</SelectItem>
                  {agents.map((a) => (
                    <SelectItem key={a.id} value={String(a.id)} disabled={!a.enabled}>
                      {a.name}
                      {!a.enabled ? '（已停用）' : ''}
                    </SelectItem>
                  ))}
                </SelectContent>
              </Select>
            )}
          />
        </div>

        <div className="flex items-center justify-between gap-4 px-4 py-2.5">
          <FieldLabel htmlFor={`${formId}-model`} label="使用模型" />
          <Controller
            control={control}
            name="model_id"
            render={({ field }) => (
              <Select
                disabled={disabled}
                value={field.value == null ? DEFAULT_MODEL_VALUE : String(field.value)}
                items={modelItems}
                onValueChange={(val) => {
                  if (!val || val === DEFAULT_MODEL_VALUE) field.onChange(null);
                  else field.onChange(Number(val));
                }}
              >
                <SelectTrigger id={`${formId}-model`} size="sm" className="w-[180px] sm:w-[220px]">
                  <SelectValue />
                </SelectTrigger>
                <SelectContent align="end">
                  <SelectItem value={DEFAULT_MODEL_VALUE}>跟随 AI员工默认模型</SelectItem>
                  {models.map((m) => (
                    <SelectItem key={m.id} value={String(m.id)} disabled={m.selectable === false}>
                      {m.display_name}
                      {m.notice ? `（${m.notice}）` : ''}
                    </SelectItem>
                  ))}
                </SelectContent>
              </Select>
            )}
          />
        </div>

        <div className="flex items-center justify-between gap-4 px-4 py-2.5">
          <FieldLabel htmlFor={`${formId}-session-mode`} label="执行位置" />
          <Controller
            control={control}
            name="session_mode"
            render={({ field }) => (
              <Select
                disabled={disabled}
                value={field.value}
                items={SESSION_MODE_OPTIONS}
                onValueChange={(val) => val && field.onChange(val)}
              >
                <SelectTrigger
                  id={`${formId}-session-mode`}
                  size="sm"
                  className="w-[180px] sm:w-[220px]"
                >
                  <SelectValue />
                </SelectTrigger>
                <SelectContent align="end">
                  {SESSION_MODE_OPTIONS.map((opt) => (
                    <SelectItem key={opt.value} value={opt.value}>
                      {opt.label}
                    </SelectItem>
                  ))}
                </SelectContent>
              </Select>
            )}
          />
        </div>

        <div className="flex flex-col gap-1.5 px-4 py-2.5">
          <div className="flex items-center justify-between gap-4">
            <FieldLabel
              htmlFor={`${formId}-approval`}
              label="写操作审批"
              hint={isSpaceScope ? SPACE_APPROVAL_POLICY_HINT : APPROVAL_POLICY_HINT}
            />
            <Controller
              control={control}
              name="approval_policy"
              render={({ field }) => (
                <Select
                  disabled={disabled}
                  value={field.value}
                  items={APPROVAL_POLICY_OPTIONS}
                  onValueChange={(val) => {
                    if (!val) return;
                    field.onChange(val);
                    if (val !== 'auto_approve' || autoApproveAllowed) {
                      clearErrors('approval_policy');
                    }
                  }}
                >
                  <SelectTrigger
                    id={`${formId}-approval`}
                    size="sm"
                    aria-invalid={Boolean(errors.approval_policy || autoApproveViolated)}
                    aria-describedby={
                      errors.approval_policy || autoApproveViolated
                        ? `${formId}-approval-error`
                        : undefined
                    }
                    className="w-[180px] sm:w-[220px]"
                  >
                    <SelectValue />
                  </SelectTrigger>
                  <SelectContent align="end">
                    {APPROVAL_POLICY_OPTIONS.map((opt) => {
                      const itemDisabled =
                        opt.value === 'auto_approve' && isSpaceScope && !autoApproveAllowed;
                      return (
                        <SelectItem key={opt.value} value={opt.value} disabled={itemDisabled}>
                          {itemDisabled ? (
                            <span className="flex flex-col">
                              <span>{opt.label}</span>
                              <span className="text-[11px] text-muted-foreground">
                                仅群主/管理员且目标为自动审批时可用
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
              )}
            />
          </div>
          {(errors.approval_policy || autoApproveViolated) && (
            <p
              id={`${formId}-approval-error`}
              role="alert"
              className="text-end text-xs text-destructive"
            >
              {errors.approval_policy?.message || autoApproveBlockedReason}
            </p>
          )}
        </div>

        <div className="flex items-center justify-between gap-4 px-4 py-2.5">
          <FieldLabel htmlFor={`${formId}-project`} label="关联个人项目" />
          <Controller
            control={control}
            name="project_id"
            render={({ field }) => (
              <Select
                disabled={disabled}
                value={field.value ?? DEFAULT_PROJECT_VALUE}
                items={projectItems}
                onValueChange={(val) => {
                  if (!val || val === DEFAULT_PROJECT_VALUE) field.onChange(null);
                  else field.onChange(val);
                }}
              >
                <SelectTrigger
                  id={`${formId}-project`}
                  size="sm"
                  className="w-[180px] sm:w-[220px]"
                >
                  <SelectValue />
                </SelectTrigger>
                <SelectContent align="end">
                  <SelectItem value={DEFAULT_PROJECT_VALUE}>默认工作区</SelectItem>
                  {projects.map((p) => (
                    <SelectItem key={p.id} value={p.id}>
                      {p.name}
                    </SelectItem>
                  ))}
                </SelectContent>
              </Select>
            )}
          />
        </div>

        <div
          className={cn(
            'flex items-center justify-between gap-4 px-4 py-2.5',
            !current?.space_title && 'opacity-60',
          )}
        >
          <span className="text-sm font-medium text-foreground">关联协作空间</span>
          <Badge variant="secondary" className="font-normal">
            {current?.space_title || '暂未开放'}
          </Badge>
        </div>
      </div>

      <div className="flex flex-col gap-3">
        <div className="flex flex-wrap items-center justify-between gap-2">
          <span className="text-sm font-medium text-foreground">运行时间</span>
          <Controller
            control={control}
            name="trigger_type"
            render={({ field }) => (
              <SegmentedControl
                size="sm"
                aria-label="触发方式"
                value={field.value}
                options={TRIGGER_OPTIONS.map((opt) => ({
                  ...opt,
                  disabled,
                }))}
                onChange={field.onChange}
              />
            )}
          />
        </div>

        <div className="divide-y divide-border rounded-lg border border-border bg-card">
          {triggerType === 'cron' && (
            <>
              <div className="flex items-center justify-between gap-4 px-4 py-2.5">
                <FieldLabel htmlFor={`${formId}-cron-preset`} label="重复" />
                <Controller
                  control={control}
                  name="cron_preset"
                  render={({ field }) => (
                    <Select
                      disabled={disabled}
                      value={field.value}
                      items={CRON_PRESET_OPTIONS}
                      onValueChange={(val) => {
                        if (!val) return;
                        field.onChange(val);
                        if (val === 'custom') {
                          const currentExpr = buildCronExpression({
                            cron_preset: cronPreset,
                            cron_time: cronTime,
                            cron_weekdays: cronWeekdays,
                            cron_month_day: cronMonthDay,
                            cron_expression: cronExpression,
                          });
                          setValue('cron_expression', currentExpr, { shouldDirty: true });
                        }
                      }}
                    >
                      <SelectTrigger id={`${formId}-cron-preset`} size="sm" className="w-[200px]">
                        <SelectValue />
                      </SelectTrigger>
                      <SelectContent align="end">
                        {CRON_PRESET_OPTIONS.map((opt) => (
                          <SelectItem key={opt.value} value={opt.value}>
                            {opt.label}
                          </SelectItem>
                        ))}
                      </SelectContent>
                    </Select>
                  )}
                />
              </div>

              {cronPreset === 'weekly' && (
                <div className="flex flex-col gap-2 px-4 py-2.5">
                  <div className="flex items-center justify-between gap-2">
                    <span className="text-sm font-medium text-foreground">星期</span>
                    <Controller
                      control={control}
                      name="cron_weekdays"
                      render={({ field }) => (
                        <div className="flex flex-wrap justify-end gap-1">
                          {WEEKDAY_OPTIONS.map((day) => {
                            const active = field.value.includes(day.value);
                            return (
                              <Button
                                key={day.value}
                                type="button"
                                size="sm"
                                variant={active ? 'default' : 'outline'}
                                disabled={disabled}
                                className="h-7 px-2 text-xs"
                                onClick={() =>
                                  field.onChange(
                                    active
                                      ? field.value.filter((d) => d !== day.value)
                                      : [...field.value, day.value],
                                  )
                                }
                              >
                                {day.label}
                              </Button>
                            );
                          })}
                        </div>
                      )}
                    />
                  </div>
                  {errors.cron_weekdays && (
                    <p className="text-end text-xs text-destructive">
                      {errors.cron_weekdays.message}
                    </p>
                  )}
                </div>
              )}

              {cronPreset === 'monthly' && (
                <div className="flex items-center justify-between gap-4 px-4 py-2.5">
                  <FieldLabel htmlFor={`${formId}-month-day`} label="日期" />
                  <Controller
                    control={control}
                    name="cron_month_day"
                    render={({ field }) => (
                      <Select
                        disabled={disabled}
                        value={String(field.value)}
                        items={MONTH_DAY_OPTIONS}
                        onValueChange={(val) => val && field.onChange(Number(val))}
                      >
                        <SelectTrigger id={`${formId}-month-day`} size="sm" className="w-[200px]">
                          <SelectValue />
                        </SelectTrigger>
                        <SelectContent align="end">
                          {MONTH_DAY_OPTIONS.map((opt) => (
                            <SelectItem key={opt.value} value={opt.value}>
                              {opt.label}
                            </SelectItem>
                          ))}
                        </SelectContent>
                      </Select>
                    )}
                  />
                </div>
              )}

              {cronPreset !== 'custom' ? (
                <div className="flex items-center justify-between gap-4 px-4 py-2.5">
                  <FieldLabel htmlFor={`${formId}-cron-time`} label="触发时刻" />
                  <Input
                    id={`${formId}-cron-time`}
                    type="time"
                    disabled={disabled}
                    className="h-8 w-[200px] font-mono text-sm"
                    {...register('cron_time')}
                  />
                </div>
              ) : (
                <div className="flex flex-col gap-2 px-4 py-2.5">
                  <div className="flex items-center justify-between gap-4">
                    <FieldLabel
                      htmlFor={`${formId}-cron-expr`}
                      label="Cron 表达式"
                      hint="标准 5 段格式：分 时 日 月 周，例如 0 9 * * 1-5"
                    />
                    <Input
                      id={`${formId}-cron-expr`}
                      disabled={disabled}
                      placeholder="0 9 * * 1-5"
                      className="h-8 w-[200px] font-mono text-sm"
                      aria-invalid={Boolean(errors.cron_expression)}
                      {...register('cron_expression')}
                    />
                  </div>
                  {errors.cron_expression && (
                    <p className="text-end text-xs text-destructive">
                      {errors.cron_expression.message}
                    </p>
                  )}
                </div>
              )}
            </>
          )}

          {triggerType === 'interval' && (
            <div className="flex flex-col gap-2 px-4 py-2.5">
              <div className="flex items-center justify-between gap-4">
                <FieldLabel htmlFor={`${formId}-interval-val`} label="每隔" />
                <div className="flex items-center gap-2">
                  <Input
                    id={`${formId}-interval-val`}
                    type="number"
                    min={1}
                    disabled={disabled}
                    className="h-8 w-24 text-sm"
                    aria-invalid={Boolean(errors.interval_value)}
                    {...register('interval_value', { valueAsNumber: true })}
                  />
                  <Controller
                    control={control}
                    name="interval_unit"
                    render={({ field }) => (
                      <Select
                        disabled={disabled}
                        value={field.value}
                        items={INTERVAL_UNIT_OPTIONS}
                        onValueChange={(val) => val && field.onChange(val)}
                      >
                        <SelectTrigger aria-label="间隔单位" size="sm" className="w-[100px]">
                          <SelectValue />
                        </SelectTrigger>
                        <SelectContent align="end">
                          {INTERVAL_UNIT_OPTIONS.map((opt) => (
                            <SelectItem key={opt.value} value={opt.value}>
                              {opt.label}
                            </SelectItem>
                          ))}
                        </SelectContent>
                      </Select>
                    )}
                  />
                </div>
              </div>
              {errors.interval_value && (
                <p className="text-end text-xs text-destructive">{errors.interval_value.message}</p>
              )}
            </div>
          )}

          {triggerType === 'once' && (
            <div className="flex flex-col gap-2 px-4 py-2.5">
              <div className="flex items-center justify-between gap-4">
                <FieldLabel htmlFor={`${formId}-once`} label="执行时间" />
                <Input
                  id={`${formId}-once`}
                  type="datetime-local"
                  disabled={disabled}
                  className="h-8 w-[180px] font-mono text-sm sm:w-[220px]"
                  aria-invalid={Boolean(errors.once_run_at)}
                  {...register('once_run_at')}
                />
              </div>
              {errors.once_run_at && (
                <p className="text-end text-xs text-destructive">{errors.once_run_at.message}</p>
              )}
            </div>
          )}

          {triggerType === 'webhook' && (
            <>
              <div className="flex items-center justify-between gap-4 px-4 py-2.5">
                <FieldLabel htmlFor={`${formId}-wh-auth`} label="鉴权方式" />
                <Controller
                  control={control}
                  name="webhook_auth_mode"
                  render={({ field }) => (
                    <Select
                      disabled={disabled}
                      value={field.value}
                      items={WEBHOOK_AUTH_OPTIONS}
                      onValueChange={(val) => {
                        if (!val) return;
                        field.onChange(val);
                        const currentHeader = form.getValues('webhook_header_name').trim();
                        if (val === 'hmac_sha256' && currentHeader === 'Authorization') {
                          setValue('webhook_header_name', 'X-Webhook-Signature', {
                            shouldDirty: true,
                          });
                        } else if (
                          val === 'bearer_token' &&
                          currentHeader === 'X-Webhook-Signature'
                        ) {
                          setValue('webhook_header_name', 'Authorization', {
                            shouldDirty: true,
                          });
                        }
                      }}
                    >
                      <SelectTrigger id={`${formId}-wh-auth`} size="sm" className="w-[200px]">
                        <SelectValue />
                      </SelectTrigger>
                      <SelectContent align="end">
                        {WEBHOOK_AUTH_OPTIONS.map((opt) => (
                          <SelectItem key={opt.value} value={opt.value}>
                            {opt.label}
                          </SelectItem>
                        ))}
                      </SelectContent>
                    </Select>
                  )}
                />
              </div>

              <div className="flex flex-col gap-2 px-4 py-2.5">
                <div className="flex items-center justify-between gap-4">
                  <FieldLabel htmlFor={`${formId}-wh-header`} label="鉴权请求头" />
                  <Input
                    id={`${formId}-wh-header`}
                    disabled={disabled}
                    maxLength={64}
                    placeholder="Authorization"
                    className="h-8 w-[200px] font-mono text-sm"
                    aria-invalid={Boolean(errors.webhook_header_name)}
                    {...register('webhook_header_name')}
                  />
                </div>
                {errors.webhook_header_name && (
                  <p className="text-end text-xs text-destructive">
                    {errors.webhook_header_name.message}
                  </p>
                )}
              </div>
            </>
          )}

          {triggerType !== 'webhook' && (
            <div className="flex items-center justify-between gap-4 px-4 py-2.5">
              <FieldLabel htmlFor={`${formId}-tz`} label="时区" />
              <Controller
                control={control}
                name="timezone"
                render={({ field }) => (
                  <Select
                    disabled={disabled}
                    value={field.value}
                    items={timezoneItems}
                    onValueChange={(val) => val && field.onChange(val)}
                  >
                    <SelectTrigger id={`${formId}-tz`} size="sm" className="w-[180px] sm:w-[220px]">
                      <SelectValue />
                    </SelectTrigger>
                    <SelectContent align="end">
                      {timezoneItems.map((tz) => (
                        <SelectItem key={tz.value} value={tz.value}>
                          {tz.label}
                        </SelectItem>
                      ))}
                    </SelectContent>
                  </Select>
                )}
              />
            </div>
          )}
        </div>

        {triggerType !== 'webhook' && previewQuery.data && (
          <div
            className={cn(
              'flex flex-col gap-2 rounded-md border px-3 py-2.5 text-xs',
              previewQuery.data.valid
                ? 'border-border bg-muted text-muted-foreground'
                : 'border-[var(--nw-error-border)] bg-[var(--nw-error-bg)] text-[var(--nw-error)]',
            )}
          >
            {previewQuery.data.valid ? (
              <>
                <div className="flex items-center gap-1.5 font-medium text-foreground">
                  <CalendarClock className="size-3.5 text-primary" />
                  <span>{previewQuery.data.schedule_summary}</span>
                </div>
                {previewQuery.data.next_runs.length > 0 && (
                  <div className="flex flex-wrap items-center gap-1.5">
                    <span>预计触发：</span>
                    {previewQuery.data.next_runs.map((time) => (
                      <code
                        key={time}
                        className="rounded-sm bg-background px-1.5 py-0.5 font-mono text-xs text-foreground"
                      >
                        {time}
                      </code>
                    ))}
                  </div>
                )}
              </>
            ) : (
              <div className="flex items-center gap-1.5">
                <AlertCircle className="size-3.5 shrink-0" />
                <span>{previewQuery.data.error}</span>
              </div>
            )}
          </div>
        )}
      </div>

      {current?.trigger_type === 'webhook' && current.webhook && (
        <div className="flex flex-col gap-3">
          <div className="flex items-center justify-between gap-2">
            <span className="inline-flex items-center gap-1.5 text-sm font-medium text-foreground">
              <KeyRound className="size-4 text-muted-foreground" />
              Webhook 回调接入
            </span>
            {onRotateWebhookSecret && (
              <Button
                type="button"
                variant="outline"
                size="sm"
                disabled={disabled}
                onClick={async () => {
                  if (current.webhook?.has_secret) {
                    const ok = await confirmDialog({
                      title: '轮换 Webhook 密钥？',
                      description: '生成新密钥后，旧密钥将立即失效，外部调用方需同步更新。',
                      confirmText: '确认轮换',
                      destructive: true,
                    });
                    if (!ok) return;
                  }
                  await onRotateWebhookSecret();
                }}
              >
                <RefreshCw className="size-3.5" />
                {current.webhook.has_secret ? '轮换密钥' : '生成密钥'}
              </Button>
            )}
          </div>

          <InfoPanel
            items={[
              {
                label: '回调地址',
                value: (
                  <span className="inline-flex items-center justify-end gap-1.5 font-mono text-xs">
                    <span className="break-all">
                      {buildWebhookUrl(current.webhook.callback_path)}
                    </span>
                    <CopyActionButton
                      text={buildWebhookUrl(current.webhook.callback_path)}
                      label="复制回调地址"
                    />
                  </span>
                ),
              },
              {
                label: '当前密钥',
                value: current.webhook.has_secret ? (
                  <span className="font-mono text-xs">
                    {current.webhook.secret_hint ?? '已配置'}
                  </span>
                ) : (
                  <span className="text-[var(--nw-warning-strong)]">尚未生成</span>
                ),
              },
            ]}
          />
        </div>
      )}

      {hasStandingGrants && current && (
        <div className="flex flex-col gap-3">
          <div className="flex items-center justify-between gap-2">
            <span className="inline-flex items-center gap-1.5 text-sm font-medium text-foreground">
              <ShieldCheck className="size-4 text-[var(--nw-success)]" />
              常驻免审批工具
            </span>
            {onRevokeStandingGrant && (
              <Button
                type="button"
                variant="ghost"
                size="sm"
                disabled={disabled}
                className="h-7 px-2 text-xs text-destructive hover:text-destructive"
                onClick={async () => {
                  const ok = await confirmDialog({
                    title: '撤销全部常驻授权？',
                    description: '撤销后，该自动任务下次调用写操作工具时将重新等待审批。',
                    confirmText: '全部撤销',
                    destructive: true,
                    onConfirm: () => onRevokeStandingGrant(null),
                  });
                  void ok;
                }}
              >
                全部撤销
              </Button>
            )}
          </div>

          <div className="divide-y divide-border rounded-lg border border-border bg-card">
            {standingTools.length > 0 ? (
              standingTools.map((tool, index) => (
                <div
                  key={`${tool.tool_id ?? 'tool'}-${tool.remote_name ?? index}`}
                  className="flex items-center justify-between gap-3 px-4 py-2.5"
                >
                  <div className="min-w-0">
                    <div className="truncate text-sm text-foreground">{tool.name}</div>
                    {tool.remote_name && tool.remote_name !== tool.name && (
                      <div className="truncate font-mono text-xs text-muted-foreground">
                        {tool.remote_name}
                      </div>
                    )}
                  </div>
                  {onRevokeStandingGrant && tool.tool_id != null && (
                    <Button
                      type="button"
                      variant="ghost"
                      size="sm"
                      disabled={disabled}
                      className="h-7 px-2 text-xs text-muted-foreground hover:text-destructive"
                      onClick={async () => {
                        await confirmDialog({
                          title: `撤销「${tool.name}」常驻授权？`,
                          confirmText: '撤销',
                          destructive: true,
                          onConfirm: () => onRevokeStandingGrant(tool.tool_id!),
                        });
                      }}
                    >
                      <Trash2 className="size-3.5" />
                      撤销
                    </Button>
                  )}
                </div>
              ))
            ) : (
              <div className="px-4 py-2.5 text-xs text-muted-foreground">
                当前策略模式：
                {current.standing_grants.mode === 'allow_all' ? '全部工具放行' : '按工具放行'}
              </div>
            )}
          </div>
        </div>
      )}

      {current && (
        <div className="flex items-center justify-between gap-4 border-t border-border pt-4 text-sm">
          <div className="flex items-center gap-2 text-muted-foreground">
            <span>任务责任人</span>
            <span className="font-medium text-foreground">
              {userQuery.data ? displayName(userQuery.data) : '当前用户'}
            </span>
          </div>

          {linkedSessionId && (
            <Button
              type="button"
              variant="link"
              size="sm"
              className="h-auto p-0 text-sm"
              onClick={() => void navigate(`/chat/${linkedSessionId}`)}
            >
              查看关联对话
              <ArrowUpRight className="size-3.5" />
            </Button>
          )}
        </div>
      )}
    </form>
  );
}
