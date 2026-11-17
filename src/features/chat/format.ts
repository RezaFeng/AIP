const pad = (n: number) => String(n).padStart(2, '0');

/** 消息时间：当天只显示时分，非当天加月日，非当年再加年。 */
export function formatMessageTime(iso: string) {
  const date = new Date(iso);
  const now = new Date();
  const time = `${pad(date.getHours())}:${pad(date.getMinutes())}`;
  if (date.toDateString() === now.toDateString()) return time;
  const day = `${date.getMonth() + 1}月${date.getDate()}日 ${time}`;
  return date.getFullYear() === now.getFullYear() ? day : `${date.getFullYear()}年${day}`;
}

/** 耗时：一分钟内为“N 秒”，否则“M 分 S 秒”。 */
export function formatDuration(ms: number) {
  const seconds = Math.max(1, Math.round(ms / 1000));
  return seconds < 60 ? `${seconds} 秒` : `${Math.floor(seconds / 60)} 分 ${seconds % 60} 秒`;
}

const compact = new Intl.NumberFormat('en', { notation: 'compact', maximumFractionDigits: 1 });

/** token 用量：27000 → “27K tok”。 */
export const formatTokens = (tokens: number) => `${compact.format(tokens)} tok`;
