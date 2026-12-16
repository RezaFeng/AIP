import { formatCompact, formatDuration } from '@/utils/format';

export { formatDuration };

/** token 用量：27000 → “27K tok”。 */
export const formatTokens = (tokens: number) => `${formatCompact(tokens)} tok`;
