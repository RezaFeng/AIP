import { App, Button, Dropdown, Tag } from 'antd';
import { Bot, Ellipsis } from 'lucide-react';
import { useNavigate } from 'react-router';
import { agentApi, type Agent, type SharedAgent } from '@/api/agents';
import { useAction } from '@/hooks/useAction';
import { useConnectionCatalog } from '../connectors/queries';
import { ResourceCard, VisibilityTag } from '../ExtensionsLayout';
import { linkedToolIds } from './agent';
import { useRefreshAgents } from './queries';

const description = (text: string | null) =>
  text ? <span title={text}>{text}</span> : '未填写介绍';

/** 与 AI员工开始新对话。 */
function useStartChat() {
  const navigate = useNavigate();
  return (id: number) => navigate(`/chat?agent=${id}`);
}

interface CardProps {
  agent: Agent;
  onEdit: () => void;
}

/** 我的 AI员工：点击编辑；“…”菜单为开始对话、编辑、删除。 */
export function MyAgentCard({ agent, onEdit }: CardProps) {
  const { modal } = App.useApp();
  const refresh = useRefreshAgents();
  const { run } = useAction(refresh);
  const startChat = useStartChat();
  // 工具以连接器为单位关联：关联了其中任一工具即计入
  const linked = linkedToolIds(agent);
  const connectors = useConnectionCatalog().data?.filter((c) =>
    c.tools.some((t) => linked.has(t.tool_id)),
  );

  const remove = () =>
    modal.confirm({
      title: `删除AI员工“${agent.name}”？`,
      content: '删除后无法恢复，与它的对话将从列表中移除。',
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
      // 智能体暂不支持公开（可见范围暂未开放），均为仅自己
      tag={<VisibilityTag visibility="private" />}
    />
  );
}

/** 他人共享的 AI员工：只能对话，看不到配置；发布者信息暂未开放。 */
export function SharedAgentCard({ agent }: { agent: SharedAgent }) {
  const startChat = useStartChat();
  return (
    <ResourceCard
      icon={<Bot size={18} />}
      title={agent.name}
      onOpen={agent.enabled ? () => startChat(agent.id) : undefined}
      description={description(agent.description)}
      meta="发布者 · 暂未开放"
      tag={
        agent.enabled ? <VisibilityTag visibility="public" /> : <Tag variant="filled">已停用</Tag>
      }
    />
  );
}
