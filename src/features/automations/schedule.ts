import type {
  Automation,
  AutomationApprovalPolicy,
  AutomationCreateInput,
  AutomationDispatchSource,
  AutomationDispatchState,
  AutomationPauseReason,
  AutomationSessionMode,
  AutomationState,
  AutomationTriggerType,
  AutomationUpdateInput,
  WebhookAuthMode,
} from '@/api/automations';

export type CronPresetKind = 'daily' | 'weekdays' | 'weekly' | 'monthly' | 'custom';
export type IntervalUnit = 'minutes' | 'hours' | 'days';

export interface AutomationFormValues {
  name: string;
  description: string;
  prompt: string;
  project_id: string | null;
  agent_id: number | null;
  model_id: number | null;
  session_mode: AutomationSessionMode;
  approval_policy: AutomationApprovalPolicy;
  trigger_type: AutomationTriggerType;
  timezone: string;
  cron_preset: CronPresetKind;
  cron_time: string;
  cron_weekdays: number[];
  cron_month_day: number;
  cron_expression: string;
  interval_value: number;
  interval_unit: IntervalUnit;
  once_run_at: string;
  webhook_auth_mode: WebhookAuthMode;
  webhook_header_name: string;
}

export const AUTOMATION_STATE_META: Record<
  AutomationState,
  { label: string; textClass: string; badgeClass: string }
> = {
  active: {
    label: '已开启',
    textClass: 'text-[var(--nw-success)]',
    badgeClass:
      'border-[var(--nw-success-border)] bg-[var(--nw-success-bg)] text-[var(--nw-success)]',
  },
  paused: {
    label: '已暂停',
    textClass: 'text-muted-foreground',
    badgeClass: 'border-border bg-muted text-muted-foreground',
  },
  completed: {
    label: '已结束',
    textClass: 'text-muted-foreground',
    badgeClass: 'border-border bg-muted text-muted-foreground',
  },
};

export const DISPATCH_STATE_META: Record<
  AutomationDispatchState,
  { label: string; badgeClass: string; active?: boolean }
> = {
  completed: {
    label: '成功',
    badgeClass:
      'border-[var(--nw-success-border)] bg-[var(--nw-success-bg)] text-[var(--nw-success)]',
  },
  running: {
    label: '运行中',
    badgeClass:
      'border-[var(--nw-primary-border)] bg-[var(--nw-primary-subtle)] text-[var(--nw-type-accent)]',
    active: true,
  },
  dispatched: {
    label: '排队中',
    badgeClass: 'border-border bg-muted text-muted-foreground',
    active: true,
  },
  waiting_approval: {
    label: '待审批',
    badgeClass:
      'border-[var(--nw-warning-border)] bg-[var(--nw-warning-bg)] text-[var(--nw-warning-strong)]',
  },
  failed: {
    label: '失败',
    badgeClass: 'border-[var(--nw-error-border)] bg-[var(--nw-error-bg)] text-[var(--nw-error)]',
  },
  skipped: {
    label: '已跳过',
    badgeClass: 'border-border bg-muted text-muted-foreground',
  },
  missed: {
    label: '已错过',
    badgeClass:
      'border-[var(--nw-warning-border)] bg-[var(--nw-warning-bg)] text-[var(--nw-warning-strong)]',
  },
  cancelled: {
    label: '已取消',
    badgeClass: 'border-border bg-muted text-muted-foreground',
  },
};

export const TRIGGER_TYPE_LABELS: Record<AutomationTriggerType, string> = {
  cron: '定时周期',
  interval: '固定间隔',
  once: '仅一次',
  webhook: 'Webhook',
};

export const TRIGGER_SOURCE_LABELS: Record<AutomationDispatchSource, string> = {
  schedule: '定时',
  manual: '手动试跑',
  webhook: 'Webhook',
};

export const SESSION_MODE_OPTIONS: { value: AutomationSessionMode; label: string }[] = [
  { value: 'fresh', label: '每次新建独立对话' },
  { value: 'reuse', label: '复用专属对话' },
];

export const APPROVAL_POLICY_OPTIONS: {
  value: AutomationApprovalPolicy;
  label: string;
}[] = [
  { value: 'auto_approve', label: '自动放行' },
  { value: 'wait_approval', label: '写操作等待审批' },
  { value: 'deny_unapproved', label: '自动拒绝未放行' },
];

export const APPROVAL_POLICY_HINT =
  '无人值守运行时遇到写操作工具的处理策略：“等待审批”会挂起并通知处理，“自动拒绝”直接跳过该调用，“自动放行”按策略自动执行（协作群内仅限群主/管理员且目标生效权限为“自动审批”时可用，且受平台强制审批红线约束）。';

export const SPACE_APPROVAL_POLICY_HINT =
  '无人值守运行时写操作的处理策略：协作群内开启“自动放行”仅限群主或管理员，且目标 AI员工在群内生效权限须为“自动审批”（仍受平台强制审批红线约束）。';

export const WEBHOOK_AUTH_OPTIONS: { value: WebhookAuthMode; label: string }[] = [
  { value: 'bearer_token', label: 'Bearer Token' },
  { value: 'hmac_sha256', label: 'HMAC-SHA256 签名' },
];

export const PAUSE_REASON_LABELS: Record<AutomationPauseReason, string> = {
  manual: '已手动暂停',
  consecutive_failures: '连续失败已自动暂停',
  agent_deleted: '关联 AI员工已删除',
  owner_inactive: '账号状态不可用',
  project_archived: '所属项目已归档',
  project_deleted: '所属项目已删除',
};

export const DISPATCH_REASON_LABELS: Record<string, string> = {
  previous_run_active: '上次运行尚未结束，已跳过本次触发',
  misfire_expired: '超出补跑宽限窗口，本次已错过',
  agent_deleted: '关联 AI员工已删除，任务已自动暂停',
  session_conflict: '专属对话正被占用，请稍后重试',
  dispatch_failed: '派发失败，请检查配置或模型状态',
};

export const CRON_PRESET_OPTIONS: { value: CronPresetKind; label: string }[] = [
  { value: 'daily', label: '每天' },
  { value: 'weekdays', label: '每个工作日' },
  { value: 'weekly', label: '每周指定日' },
  { value: 'monthly', label: '每月指定日' },
  { value: 'custom', label: '自定义 Cron' },
];

export const WEEKDAY_OPTIONS: { value: number; label: string }[] = [
  { value: 1, label: '周一' },
  { value: 2, label: '周二' },
  { value: 3, label: '周三' },
  { value: 4, label: '周四' },
  { value: 5, label: '周五' },
  { value: 6, label: '周六' },
  { value: 0, label: '周日' },
];

export const INTERVAL_UNIT_OPTIONS: { value: IntervalUnit; label: string }[] = [
  { value: 'minutes', label: '分钟' },
  { value: 'hours', label: '小时' },
  { value: 'days', label: '天' },
];

export const TIMEZONE_OPTIONS: { value: string; label: string }[] = [
  { value: 'Asia/Shanghai', label: '北京时间 (Asia/Shanghai)' },
  { value: 'UTC', label: '协调世界时 (UTC)' },
  { value: 'Asia/Tokyo', label: '东京时间 (Asia/Tokyo)' },
  { value: 'America/New_York', label: '纽约时间 (America/New_York)' },
  { value: 'Europe/London', label: '伦敦时间 (Europe/London)' },
];

export const DEFAULT_TIMEZONE = 'Asia/Shanghai';

const pad = (n: number) => String(n).padStart(2, '0');

export function defaultOnceDatetimeLocal(): string {
  const next = new Date();
  next.setMinutes(0, 0, 0);
  next.setHours(next.getHours() + 1);
  return `${next.getFullYear()}-${pad(next.getMonth() + 1)}-${pad(next.getDate())}T${pad(next.getHours())}:${pad(next.getMinutes())}`;
}

export function toDatetimeLocal(iso: unknown): string {
  if (typeof iso !== 'string' || !iso.trim()) return defaultOnceDatetimeLocal();
  const match = iso.trim().match(/^(\d{4}-\d{2}-\d{2})T(\d{2}:\d{2})/);
  if (match) return `${match[1]}T${match[2]}`;
  const date = new Date(iso);
  if (Number.isNaN(date.getTime())) return defaultOnceDatetimeLocal();
  return `${date.getFullYear()}-${pad(date.getMonth() + 1)}-${pad(date.getDate())}T${pad(date.getHours())}:${pad(date.getMinutes())}`;
}

export function fromDatetimeLocal(value: string): string {
  const trimmed = value.trim();
  if (!trimmed) return '';
  return trimmed.length === 16 ? `${trimmed}:00` : trimmed;
}

export interface ParsedCron {
  preset: CronPresetKind;
  time: string;
  weekdays: number[];
  monthDay: number;
  expression: string;
}

export function parseCronExpression(raw: unknown): ParsedCron {
  const expr = typeof raw === 'string' ? raw.trim().replace(/\s+/g, ' ') : '';
  const fallback: ParsedCron = {
    preset: 'daily',
    time: '09:00',
    weekdays: [1, 2, 3, 4, 5],
    monthDay: 1,
    expression: expr || '0 9 * * *',
  };
  if (!expr) return fallback;

  const parts = expr.split(' ');
  if (parts.length !== 5) {
    return { ...fallback, preset: 'custom', expression: expr };
  }
  const [minute, hour, dom, month, dow] = parts;
  const isSimpleTime = /^\d{1,2}$/.test(minute) && /^\d{1,2}$/.test(hour);
  if (isSimpleTime && month === '*') {
    const m = Number(minute);
    const h = Number(hour);
    if (m >= 0 && m <= 59 && h >= 0 && h <= 23) {
      const time = `${pad(h)}:${pad(m)}`;
      if (dom === '*' && dow === '*') {
        return { ...fallback, preset: 'daily', time, expression: expr };
      }
      if (dom === '*' && dow === '1-5') {
        return {
          ...fallback,
          preset: 'weekdays',
          time,
          weekdays: [1, 2, 3, 4, 5],
          expression: expr,
        };
      }
      if (dom === '*' && /^[0-7](,[0-7])*$/.test(dow)) {
        const days = Array.from(
          new Set(dow.split(',').map((d) => (Number(d) === 7 ? 0 : Number(d)))),
        );
        return { ...fallback, preset: 'weekly', time, weekdays: days, expression: expr };
      }
      if (dow === '*' && /^\d{1,2}$/.test(dom)) {
        const dayNum = Number(dom);
        if (dayNum >= 1 && dayNum <= 31) {
          return { ...fallback, preset: 'monthly', time, monthDay: dayNum, expression: expr };
        }
      }
    }
  }
  return { ...fallback, preset: 'custom', expression: expr };
}

export function buildCronExpression(values: {
  cron_preset: CronPresetKind;
  cron_time: string;
  cron_weekdays: number[];
  cron_month_day: number;
  cron_expression: string;
}): string {
  if (values.cron_preset === 'custom') return values.cron_expression.trim();
  const [rawH = '9', rawM = '0'] = values.cron_time.split(':');
  const h = Number(rawH);
  const m = Number(rawM);
  const hour = Number.isFinite(h) ? h : 9;
  const minute = Number.isFinite(m) ? m : 0;

  if (values.cron_preset === 'daily') return `${minute} ${hour} * * *`;
  if (values.cron_preset === 'weekdays') return `${minute} ${hour} * * 1-5`;
  if (values.cron_preset === 'weekly') {
    const days = values.cron_weekdays.length > 0 ? values.cron_weekdays : [1];
    const order = [1, 2, 3, 4, 5, 6, 0];
    const sorted = [...new Set(days)].sort((a, b) => order.indexOf(a) - order.indexOf(b));
    return `${minute} ${hour} * * ${sorted.join(',')}`;
  }
  const day = Math.min(31, Math.max(1, Math.round(values.cron_month_day || 1)));
  return `${minute} ${hour} ${day} * *`;
}

export function splitIntervalMinutes(raw: unknown): { value: number; unit: IntervalUnit } {
  const mins = typeof raw === 'number' && Number.isFinite(raw) && raw > 0 ? Math.round(raw) : 60;
  if (mins % 1440 === 0) return { value: mins / 1440, unit: 'days' };
  if (mins % 60 === 0) return { value: mins / 60, unit: 'hours' };
  return { value: mins, unit: 'minutes' };
}

export function toIntervalMinutes(value: number, unit: IntervalUnit): number {
  const num = Number.isFinite(value) ? Math.round(value) : 0;
  if (unit === 'days') return num * 1440;
  if (unit === 'hours') return num * 60;
  return num;
}

export function formatDuration(startedAt: string, finishedAt: string | null | undefined): string {
  if (!finishedAt) return '进行中';
  const ms = new Date(finishedAt).getTime() - new Date(startedAt).getTime();
  if (!Number.isFinite(ms) || ms < 0) return '';
  const totalSec = Math.round(ms / 1000);
  if (totalSec < 1) return '耗时 < 1 秒';
  const hours = Math.floor(totalSec / 3600);
  const mins = Math.floor((totalSec % 3600) / 60);
  const secs = totalSec % 60;
  if (hours > 0) return `耗时 ${hours} 小时 ${mins} 分`;
  if (mins > 0) return secs > 0 ? `耗时 ${mins} 分 ${secs} 秒` : `耗时 ${mins} 分`;
  return `耗时 ${secs} 秒`;
}

export function buildWebhookUrl(callbackPath: string): string {
  if (typeof window === 'undefined') return callbackPath;
  return `${window.location.origin}${callbackPath}`;
}

export function automationToFormValues(item?: Automation): AutomationFormValues {
  const cfg = item?.trigger_config ?? {};
  const parsedCron = parseCronExpression(
    item?.trigger_type === 'cron' ? cfg.expression : '0 9 * * *',
  );
  const interval = splitIntervalMinutes(item?.trigger_type === 'interval' ? cfg.every_minutes : 60);
  const authMode: WebhookAuthMode =
    cfg.auth_mode === 'hmac_sha256' ? 'hmac_sha256' : 'bearer_token';
  const headerName =
    typeof cfg.header_name === 'string' && cfg.header_name.trim()
      ? cfg.header_name.trim()
      : authMode === 'hmac_sha256'
        ? 'X-Webhook-Signature'
        : 'Authorization';

  return {
    name: item?.name ?? '',
    description: item?.description ?? '',
    prompt: item?.prompt ?? '',
    project_id: item?.project_id ?? null,
    agent_id: item?.agent_id ?? null,
    model_id: item?.model_id ?? null,
    session_mode: item?.session_mode ?? 'fresh',
    approval_policy: item?.approval_policy ?? 'auto_approve',
    trigger_type: item?.trigger_type ?? 'cron',
    timezone: item?.timezone ?? DEFAULT_TIMEZONE,
    cron_preset: parsedCron.preset,
    cron_time: parsedCron.time,
    cron_weekdays: parsedCron.weekdays,
    cron_month_day: parsedCron.monthDay,
    cron_expression: parsedCron.expression,
    interval_value: interval.value,
    interval_unit: interval.unit,
    once_run_at: toDatetimeLocal(item?.trigger_type === 'once' ? cfg.run_at : undefined),
    webhook_auth_mode: authMode,
    webhook_header_name: headerName,
  };
}

export function formValuesToTriggerConfig(values: AutomationFormValues): Record<string, unknown> {
  switch (values.trigger_type) {
    case 'cron':
      return { expression: buildCronExpression(values) };
    case 'interval':
      return { every_minutes: toIntervalMinutes(values.interval_value, values.interval_unit) };
    case 'once':
      return { run_at: fromDatetimeLocal(values.once_run_at) };
    case 'webhook':
      return {
        auth_mode: values.webhook_auth_mode,
        header_name: values.webhook_header_name.trim() || 'Authorization',
      };
  }
}

export function formValuesToCreateInput(values: AutomationFormValues): AutomationCreateInput {
  return {
    name: values.name.trim(),
    description: values.description.trim() || null,
    prompt: values.prompt.trim(),
    project_id: values.project_id,
    agent_id: values.agent_id,
    model_id: values.model_id,
    trigger_type: values.trigger_type,
    trigger_config: formValuesToTriggerConfig(values),
    timezone: values.timezone || DEFAULT_TIMEZONE,
    session_mode: values.session_mode,
    approval_policy: values.approval_policy,
  };
}

export function formValuesToUpdateInput(values: AutomationFormValues): AutomationUpdateInput {
  return {
    name: values.name.trim(),
    description: values.description.trim() || null,
    prompt: values.prompt.trim(),
    project_id: values.project_id,
    agent_id: values.agent_id,
    model_id: values.model_id,
    trigger_type: values.trigger_type,
    trigger_config: formValuesToTriggerConfig(values),
    timezone: values.timezone || DEFAULT_TIMEZONE,
    session_mode: values.session_mode,
    approval_policy: values.approval_policy,
  };
}
