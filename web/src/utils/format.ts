/** 全站共用的展示格式。 */

const pad = (n: number) => String(n).padStart(2, '0');

const WEEKDAY_LABELS = ['周日', '周一', '周二', '周三', '周四', '周五', '周六'] as const;

/** 时间：当天只显示时分，非当天加月日，非当年再加年。 */
export function formatTime(input: string | number) {
  const date = new Date(input);
  const now = new Date();
  const time = `${pad(date.getHours())}:${pad(date.getMinutes())}`;
  if (date.toDateString() === now.toDateString()) return time;
  const day = `${date.getMonth() + 1}月${date.getDate()}日 ${time}`;
  return date.getFullYear() === now.getFullYear() ? day : `${date.getFullYear()}年${day}`;
}

/** 列表紧凑时间：当天显示 HH:mm，当周（自然周周一至周日）显示周几，超过当周且同年显示 MM/DD，跨年显示 YYYY/MM。 */
export function formatListTime(input: string | number, nowInput?: Date): string {
  const date = new Date(input);
  if (Number.isNaN(date.getTime())) return '';
  const now = nowInput ?? new Date();
  const sameYear = date.getFullYear() === now.getFullYear();
  if (sameYear && date.getMonth() === now.getMonth() && date.getDate() === now.getDate()) {
    return `${pad(date.getHours())}:${pad(date.getMinutes())}`;
  }
  const dayOfWeek = (now.getDay() + 6) % 7;
  const startOfWeek = new Date(now.getFullYear(), now.getMonth(), now.getDate() - dayOfWeek);
  const endOfWeek = new Date(
    startOfWeek.getFullYear(),
    startOfWeek.getMonth(),
    startOfWeek.getDate() + 7,
  );
  if (date >= startOfWeek && date < endOfWeek) {
    return WEEKDAY_LABELS[date.getDay()];
  }
  if (sameYear) {
    return `${pad(date.getMonth() + 1)}/${pad(date.getDate())}`;
  }
  return `${date.getFullYear()}/${pad(date.getMonth() + 1)}`;
}

const compact = new Intl.NumberFormat('en', { notation: 'compact', maximumFractionDigits: 1 });

/** 数量缩写：27000 → “27K”，1048576 → “1M”。 */
export const formatCompact = (value: number) => compact.format(value);

/** 文件大小。 */
export function formatBytes(bytes: number) {
  if (bytes < 1024) return `${bytes} B`;
  if (bytes < 1024 * 1024) return `${(bytes / 1024).toFixed(1)} KB`;
  return `${(bytes / 1024 / 1024).toFixed(1)} MB`;
}

export interface DurationParts {
  days: number;
  hours: number;
  minutes: number;
  seconds: number;
}

/** 将总秒数拆分为 天 / 时 / 分 / 秒（非负向下取整）。 */
export function splitDuration(totalSeconds: number): DurationParts {
  const clamped = Math.max(0, Math.floor(totalSeconds));
  const days = Math.floor(clamped / 86_400);
  const hours = Math.floor((clamped % 86_400) / 3600);
  const minutes = Math.floor((clamped % 3600) / 60);
  const seconds = clamped % 60;
  return { days, hours, minutes, seconds };
}

/** 按秒 / 分 / 小时 / 天自动进位格式化总秒数。 */
export function formatDurationSeconds(totalSeconds: number): string {
  const { days, hours, minutes, seconds } = splitDuration(totalSeconds);
  if (days > 0) return hours > 0 ? `${days} 天 ${hours} 小时` : `${days} 天`;
  if (hours > 0) return minutes > 0 ? `${hours} 小时 ${minutes} 分` : `${hours} 小时`;
  if (minutes > 0) return seconds > 0 ? `${minutes} 分 ${seconds} 秒` : `${minutes} 分`;
  return `${seconds} 秒`;
}

/** 耗时格式化（毫秒）：至少显示 1 秒，依次按秒 / 分 / 小时 / 天进位。 */
export function formatDuration(ms: number): string {
  return formatDurationSeconds(Math.max(1, Math.round(ms / 1000)));
}

/** token 用量：27000 → “27K tok”。 */
export const formatTokens = (tokens: number) => `${formatCompact(tokens)} tok`;
