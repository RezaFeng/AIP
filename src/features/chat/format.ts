import { formatCompact } from '@/utils/format';

/** 耗时：一分钟内为“N 秒”，否则“M 分 S 秒”。 */
export function formatDuration(ms: number) {
  const seconds = Math.max(1, Math.round(ms / 1000));
  return seconds < 60 ? `${seconds} 秒` : `${Math.floor(seconds / 60)} 分 ${seconds % 60} 秒`;
}

/** token 用量：27000 → “27K tok”。 */
export const formatTokens = (tokens: number) => `${formatCompact(tokens)} tok`;
