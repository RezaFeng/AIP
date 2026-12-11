import { Bot, Ellipsis } from 'lucide-react';
import { useNavigate } from 'react-router';
import { agentApi, type Agent } from '@/api/agents';
import { confirmDialog } from '@/components/ConfirmDialog';
import { Button } from '@/components/ui/button';
import {
  DropdownMenu,
  DropdownMenuContent,
  DropdownMenuItem,
  DropdownMenuSeparator,
  DropdownMenuTrigger,
} from '@/components/ui/dropdown-menu';
import { useAction } from '@/hooks/useAction';
import { ResourceCard, VisibilityTag } from '../ExtensionsLayout';
import { useRefreshAgents } from './queries';

const description = (text: string | null) =>
  text ? <span title={text}>{text}</span> : '未填写介绍';

interface CardProps {
  agent: Agent;
  onEdit: () => void;
}

/** 我的 AI员工：点击编辑；“…”菜单为开始对话（进入统一对话并预选 @该AI员工）、编辑、删除。 */
export function MyAgentCard({ agent, onEdit }: CardProps) {
  const navigate = useNavigate();
  const refresh = useRefreshAgents();
  const { run } = useAction(refresh);

  const startChat = () => navigate(`/chat?mention=${agent.id}`);

  const remove = () =>
    confirmDialog({
      title: `删除AI员工“${agent.name}”？`,
      description: '删除后无法恢复，历史对话中的引用记录仍会保留。',
      confirmText: '删除',
      destructive: true,
      onConfirm: () => run(() => agentApi.remove(agent), 'AI员工已删除'),
    });

  return (
    <ResourceCard
      icon={<Bot className="size-[18px]" />}
      title={agent.name}
      onOpen={onEdit}
      extra={
        <DropdownMenu>
          <DropdownMenuTrigger
            render={<Button type="button" variant="ghost" size="icon-xs" aria-label="更多操作" />}
          >
            <Ellipsis className="size-4" />
          </DropdownMenuTrigger>
          <DropdownMenuContent align="end">
            <DropdownMenuItem disabled={!agent.enabled} onClick={() => void startChat()}>
              开始对话
            </DropdownMenuItem>
            <DropdownMenuItem onClick={onEdit}>编辑</DropdownMenuItem>
            <DropdownMenuSeparator />
            <DropdownMenuItem variant="destructive" onClick={() => void remove()}>
              删除
            </DropdownMenuItem>
          </DropdownMenuContent>
        </DropdownMenu>
      }
      description={description(agent.description)}
      meta={[
        `技能 ${(agent.skill_ids ?? []).length}`,
        `连接器 ${(agent.mcp_connections ?? []).length}`,
        ...(agent.enabled ? [] : ['已停用']),
      ].join(' · ')}
      tag={<VisibilityTag visibility="private" />}
    />
  );
}
