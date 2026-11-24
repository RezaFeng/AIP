import { Tag, Tooltip } from 'antd';
import type { Callability } from '@/api/extensions';

const labels = {
  direct: { text: '可直接调用', color: 'success' },
  approval_required: { text: '需审批', color: 'processing' },
  blocked: { text: '不可调用', color: 'error' },
} as const;

/** 工具对当前用户的可调用状态；不可调用时悬停显示原因与处理建议。 */
export function CallabilityTag({ callability }: { callability: Callability }) {
  const { text, color } = labels[callability.status];
  const tag = (
    <Tag color={color} variant="outlined">
      {text}
    </Tag>
  );
  if (callability.status !== 'blocked') return tag;
  const hint = [callability.message, callability.action].filter(Boolean).join('；');
  return <Tooltip title={hint}>{tag}</Tooltip>;
}
