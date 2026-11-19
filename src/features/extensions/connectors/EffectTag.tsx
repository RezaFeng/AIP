import { Tag } from 'antd';
import type { ToolEffect } from '@/api/extensions';

/** 工具的读写属性。 */
export function EffectTag({ effect }: { effect: ToolEffect }) {
  return effect === 'read' ? (
    <Tag color="success" variant="filled">
      只读
    </Tag>
  ) : (
    <Tag color="warning" variant="filled">
      写操作
    </Tag>
  );
}
