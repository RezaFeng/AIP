import { Tag, Tooltip } from 'antd';
import type { ToolEffect } from '@/api/extensions';

/** 读写属性；远端未声明时按写操作处理并注明。 */
export function EffectTag({
  effect,
  undeclared = false,
}: {
  effect: ToolEffect;
  undeclared?: boolean;
}) {
  return effect === 'read' ? (
    <Tag color="success" variant="filled">
      只读
    </Tag>
  ) : (
    <Tag color="warning" variant="filled">
      {undeclared ? '写操作 · 未声明' : '写操作'}
    </Tag>
  );
}

/** 外部写工具未经管理员验收幂等契约时，y-point 会拒绝执行。 */
export function UncallableTag() {
  return (
    <Tooltip title="外部写工具需配置幂等契约并经管理员验收后才能调用；只读工具不受限制。">
      <Tag color="error" variant="filled">
        暂不可调用
      </Tag>
    </Tooltip>
  );
}
