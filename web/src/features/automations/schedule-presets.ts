import type { AutomationTriggerType, WebhookAuthMode } from "@/lib/api";

export type SchedulePresetKind =
  | "once"
  | "daily"
  | "weekdays"
  | "weekly"
  | "monthly"
  | "interval"
  | "webhook"
  | "custom_cron";

export type ScheduleDraft = {
  preset: SchedulePresetKind;
  onceDate: string; // YYYY-MM-DD
  timeOfDay: string; // HH:mm
  weekdays: number[]; // 1..7 (1=周一 ... 7=周日, cron uses 0 for 周日)
  monthDay: number; // 1..31
  intervalValue: number;
  intervalUnit: "minutes" | "hours";
  cronExpression: string;
  webhookAuthMode: WebhookAuthMode;
  webhookHeaderName: string;
  timezone: string;
};

export const FRIENDLY_TIMEZONES = [
  { value: "Asia/Shanghai", label: "UTC+08:00 · 中国标准时间 (Asia/Shanghai)" },
  { value: "Asia/Tokyo", label: "UTC+09:00 · 日本标准时间 (Asia/Tokyo)" },
  { value: "Asia/Singapore", label: "UTC+08:00 · 新加坡时间 (Asia/Singapore)" },
  { value: "UTC", label: "UTC+00:00 · 协调世界时 (UTC)" },
  { value: "America/New_York", label: "UTC-05:00 · 美国东部时间 (America/New_York)" },
  { value: "America/Los_Angeles", label: "UTC-08:00 · 美国太平洋时间 (America/Los_Angeles)" },
  { value: "Europe/London", label: "UTC+00:00 · 伦敦时间 (Europe/London)" },
];

export const WEEKDAY_OPTIONS = [
  { value: 1, label: "周一" },
  { value: 2, label: "周二" },
  { value: 3, label: "周三" },
  { value: 4, label: "周四" },
  { value: 5, label: "周五" },
  { value: 6, label: "周六" },
  { value: 0, label: "周日" },
];

function pad2(num: number): string {
  return String(num).padStart(2, "0");
}

export function defaultScheduleDraft(): ScheduleDraft {
  const tomorrow = new Date(Date.now() + 24 * 60 * 60 * 1000);
  const onceDate = `${tomorrow.getFullYear()}-${pad2(tomorrow.getMonth() + 1)}-${pad2(tomorrow.getDate())}`;
  return {
    preset: "daily",
    onceDate,
    timeOfDay: "09:00",
    weekdays: [1, 3, 5],
    monthDay: 1,
    intervalValue: 30,
    intervalUnit: "minutes",
    cronExpression: "0 9 * * 1-5",
    webhookAuthMode: "bearer_token",
    webhookHeaderName: "Authorization",
    timezone: "Asia/Shanghai",
  };
}

function parseTimeOfDay(timeOfDay: string): { hour: number; minute: number } {
  const [rawH, rawM] = timeOfDay.split(":");
  const hour = Math.max(0, Math.min(23, Number(rawH) || 0));
  const minute = Math.max(0, Math.min(59, Number(rawM) || 0));
  return { hour, minute };
}

export type CompiledScheduleSpec = {
  trigger_type: AutomationTriggerType;
  trigger_config: Record<string, unknown>;
  timezone: string;
};

export function compileScheduleDraft(draft: ScheduleDraft): CompiledScheduleSpec {
  const { hour, minute } = parseTimeOfDay(draft.timeOfDay);
  switch (draft.preset) {
    case "once":
      return {
        trigger_type: "once",
        trigger_config: { run_at: `${draft.onceDate}T${pad2(hour)}:${pad2(minute)}:00` },
        timezone: draft.timezone,
      };
    case "daily":
      return {
        trigger_type: "cron",
        trigger_config: { expression: `${minute} ${hour} * * *` },
        timezone: draft.timezone,
      };
    case "weekdays":
      return {
        trigger_type: "cron",
        trigger_config: { expression: `${minute} ${hour} * * 1-5` },
        timezone: draft.timezone,
      };
    case "weekly": {
      const days = draft.weekdays.length ? [...new Set(draft.weekdays)].sort((a, b) => a - b) : [1];
      return {
        trigger_type: "cron",
        trigger_config: { expression: `${minute} ${hour} * * ${days.join(",")}` },
        timezone: draft.timezone,
      };
    }
    case "monthly": {
      const day = Math.max(1, Math.min(31, Number(draft.monthDay) || 1));
      return {
        trigger_type: "cron",
        trigger_config: { expression: `${minute} ${hour} ${day} * *` },
        timezone: draft.timezone,
      };
    }
    case "interval": {
      const minutes =
        draft.intervalUnit === "hours"
          ? Math.max(1, Number(draft.intervalValue) || 1) * 60
          : Math.max(5, Number(draft.intervalValue) || 5);
      return {
        trigger_type: "interval",
        trigger_config: { every_minutes: minutes },
        timezone: draft.timezone,
      };
    }
    case "webhook":
      return {
        trigger_type: "webhook",
        trigger_config: {
          auth_mode: draft.webhookAuthMode,
          header_name: draft.webhookHeaderName.trim() || "Authorization",
        },
        timezone: draft.timezone,
      };
    case "custom_cron":
      return {
        trigger_type: "cron",
        trigger_config: { expression: draft.cronExpression.trim() },
        timezone: draft.timezone,
      };
  }
}

export function decompileScheduleDraft(
  triggerType: AutomationTriggerType,
  triggerConfig: Record<string, unknown>,
  timezone: string,
): ScheduleDraft {
  const base = defaultScheduleDraft();
  base.timezone = timezone || "Asia/Shanghai";

  if (triggerType === "once") {
    const raw = String(triggerConfig.run_at ?? "");
    const match = raw.match(/^(\d{4}-\d{2}-\d{2})[T ](\d{2}:\d{2})/);
    return {
      ...base,
      preset: "once",
      onceDate: match ? match[1] : base.onceDate,
      timeOfDay: match ? match[2] : base.timeOfDay,
    };
  }

  if (triggerType === "interval") {
    const everyMinutes = Number(triggerConfig.every_minutes) || 30;
    if (everyMinutes >= 60 && everyMinutes % 60 === 0) {
      return {
        ...base,
        preset: "interval",
        intervalValue: everyMinutes / 60,
        intervalUnit: "hours",
      };
    }
    return {
      ...base,
      preset: "interval",
      intervalValue: everyMinutes,
      intervalUnit: "minutes",
    };
  }

  if (triggerType === "webhook") {
    return {
      ...base,
      preset: "webhook",
      webhookAuthMode: (triggerConfig.auth_mode === "hmac_sha256" ? "hmac_sha256" : "bearer_token") as WebhookAuthMode,
      webhookHeaderName: String(triggerConfig.header_name || "Authorization"),
    };
  }

  const expr = String(triggerConfig.expression ?? "").trim();
  const parts = expr.split(/\s+/);
  if (parts.length === 5) {
    const [m, h, dom, month, dow] = parts;
    if (/^\d+$/.test(m) && /^\d+$/.test(h) && month === "*") {
      const timeOfDay = `${pad2(Number(h))}:${pad2(Number(m))}`;
      if (dom === "*" && dow === "*") {
        return { ...base, preset: "daily", timeOfDay, cronExpression: expr };
      }
      if (dom === "*" && dow === "1-5") {
        return { ...base, preset: "weekdays", timeOfDay, cronExpression: expr };
      }
      if (dom === "*" && /^[0-7](,[0-7])*$/.test(dow)) {
        const weekdays = dow.split(",").map((v) => (Number(v) === 7 ? 0 : Number(v)));
        return { ...base, preset: "weekly", timeOfDay, weekdays, cronExpression: expr };
      }
      if (dow === "*" && /^\d+$/.test(dom)) {
        return { ...base, preset: "monthly", timeOfDay, monthDay: Number(dom), cronExpression: expr };
      }
    }
  }
  return {
    ...base,
    preset: "custom_cron",
    cronExpression: expr || base.cronExpression,
  };
}

export function sameCompiledSchedule(a: CompiledScheduleSpec, b: CompiledScheduleSpec): boolean {
  if (a.trigger_type !== b.trigger_type || a.timezone !== b.timezone) return false;
  switch (a.trigger_type) {
    case "once":
      return String(a.trigger_config.run_at ?? "") === String(b.trigger_config.run_at ?? "");
    case "cron":
      return String(a.trigger_config.expression ?? "").trim() === String(b.trigger_config.expression ?? "").trim();
    case "interval":
      return Number(a.trigger_config.every_minutes) === Number(b.trigger_config.every_minutes);
    case "webhook":
      return (
        String(a.trigger_config.auth_mode ?? "") === String(b.trigger_config.auth_mode ?? "")
        && String(a.trigger_config.header_name ?? "Authorization").trim()
          === String(b.trigger_config.header_name ?? "Authorization").trim()
      );
  }
}
