import { App, Button, Dropdown, Tag } from 'antd';
import { Bot, Ellipsis } from 'lucide-react';
import { useNavigate } from 'react-router';
import { agentApi, type SharedAgent } from '@/api/agents';
import { useAction } from '@/hooks/useAction';
import { useConnectors } from '../connectors/queries';
import { ResourceCard } from '../ExtensionsLayout';
import type { MyAgent } from './agent';
import { useRefreshAgents } from './queries';

const description = (text: string | null) =>
  text ? <span title={text}>{text}</span> : '未填写介绍';

/** 与 AI员工开始新对话。 */
function useStartChat() {
  const navigate = useNavigate();
  return (id: number) => navigate(`/chat?agent=${id}`);
}

interface CardProps {
  item: MyAgent;
  onEdit: () => void;
}

/** 我的 AI员工：点击编辑；“…”菜单为开始对话、编辑、删除。 */
export function MyAgentCard({ item: { agent, shares }, onEdit }: CardProps) {
  const { modal } = App.useApp();
  const refresh = useRefreshAgents();
  const { run } = useAction(refresh);
  const startChat = useStartChat();
  // 工具以连接器为单位关联：关联了其中任一工具即计入
  const connectors = useConnectors().data?.filter((c) =>
    c.tools.some((t) => agent.tool_ids.includes(t.id)),
  );

  const remove = () =>
    modal.confirm({
      title: `删除AI员工“${agent.name}”？`,
      content: '删除后无法恢复，与它的对话将从列表中移除，共享给他人的也会一并失效。',
      okText: '删除',
      okButtonProps: { danger: true },
      onOk: () => run(() => agentApi.remove(agent.id), 'AI员工已删除'),
    });

  return (
    <ResourceCard
      icon={<Bot size={18} />}
      title={agent.name}
      onOpen={onEdit}
      extra={
        <Dropdown
          trigger={['click']}
          menu={{
            items: [
              {
                key: 'chat',
                label: '开始对话',
                disabled: !agent.enabled,
                onClick: () => startChat(agent.id),
              },
              { key: 'edit', label: '编辑', onClick: onEdit },
              { key: 'remove', label: '删除', danger: true, onClick: remove },
            ],
          }}
        >
          <Button type="text" size="small" icon={<Ellipsis size={16} />} aria-label="更多操作" />
        </Dropdown>
      }
      description={description(agent.description)}
      meta={[
        `技能 ${agent.skill_ids.length}`,
        ...(connectors ? [`连接器 ${connectors.length}`] : []),
        ...(agent.enabled ? [] : ['已停用']),
      ].join(' · ')}
      tag={
        shares.length ? (
          <Tag color="blue" variant="filled" title={shares.map((s) => s.username).join('、')}>
            共享 {shares.length} 人
          </Tag>
        ) : (
          <Tag variant="filled">仅自己</Tag>
        )
      }
    />
  );
}

/** 他人共享给我的 AI员工：只能对话，看不到配置；共享者信息暂未开放。 */
export function SharedAgentCard({ agent }: { agent: SharedAgent }) {
  const startChat = useStartChat();
  return (
    <ResourceCard
      icon={<Bot size={18} />}
      title={agent.name}
      onOpen={agent.enabled ? () => startChat(agent.id) : undefined}
      description={description(agent.description)}
      meta="共享者 · 暂未开放"
      tag={agent.enabled ? undefined : <Tag variant="filled">已停用</Tag>}
    />
  );
}
