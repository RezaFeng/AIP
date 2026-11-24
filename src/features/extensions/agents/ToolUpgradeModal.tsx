import { Checkbox, Modal, Tag } from 'antd';
import { useState } from 'react';
import { agentApi, type Agent, type ToolUpgradeItem, type ToolUpgradePreview } from '@/api/agents';
import { useAction } from '@/hooks/useAction';
import { toggled } from '@/utils/set';
import { CallabilityTag } from '../connectors/CallabilityTag';
import { useRefreshAgents } from './queries';
import styles from './Agents.module.css';

/** 新版本相对固定版本的变化项。 */
const changeLabels: Record<string, string> = {
  input_schema: '参数变化',
  effect: '读写属性变化',
  approval_mode: '审批方式变化',
  mcp_annotations: '远端声明变化',
  share_credentials: '凭据共享变化',
  mcp_config: '连接配置变化',
  access: '无权查看详情',
};

interface Props {
  agent: Agent;
  preview: ToolUpgradePreview;
  /** 有新版本且可调用的工具。 */
  items: ToolUpgradeItem[];
  onClose: () => void;
}

/** 逐个查看工具新版本的变化，勾选后更新（默认全选）。 */
export function ToolUpgradeModal({ agent, preview, items, onClose }: Props) {
  const refresh = useRefreshAgents();
  const { run, pending } = useAction(refresh);
  const [chosen, setChosen] = useState(() => new Set(items.map((i) => i.tool_id)));

  const upgrade = async () => {
    const selected = items.filter((i) => chosen.has(i.tool_id));
    if (await run(() => agentApi.upgradeTools(agent.id, preview, selected), '工具已更新'))
      onClose();
  };

  return (
    <Modal
      open
      title="更新工具版本"
      okText={`更新 ${chosen.size} 个工具`}
      okButtonProps={{ disabled: chosen.size === 0 }}
      confirmLoading={pending}
      onOk={upgrade}
      onCancel={onClose}
    >
      <ul className={styles.upgradeList}>
        {items.map((item) => (
          <li key={item.tool_id}>
            <Checkbox
              checked={chosen.has(item.tool_id)}
              onChange={(e) => setChosen((prev) => toggled(prev, item.tool_id, e.target.checked))}
            >
              {item.display_name}
            </Checkbox>
            <div className={styles.upgradeTags}>
              {item.changes.map((change) => (
                <Tag key={change} variant="filled">
                  {changeLabels[change] ?? change}
                </Tag>
              ))}
              {item.requires_read_confirmation && <Tag variant="filled">只读由所有者确认</Tag>}
              <CallabilityTag callability={item.callability} />
            </div>
          </li>
        ))}
      </ul>
    </Modal>
  );
}
