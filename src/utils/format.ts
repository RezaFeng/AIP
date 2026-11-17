/** 全站共用的展示格式。 */

const pad = (n: number) => String(n).padStart(2, '0');

/** 时间：当天只显示时分，非当天加月日，非当年再加年。 */
export function formatTime(input: string | number) {
  const date = new Date(input);
  const now = new Date();
  const time = `${pad(date.getHours())}:${pad(date.getMinutes())}`;
  if (date.toDateString() === now.toDateString()) return time;
  const day = `${date.getMonth() + 1}月${date.getDate()}日 ${time}`;
  return date.getFullYear() === now.getFullYear() ? day : `${date.getFullYear()}年${day}`;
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
