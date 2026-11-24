import { Bot, Ellipsis } from 'lucide-react';
import { useNavigate } from 'react-router';
import { agentApi, type Agent, type SharedAgent } from '@/api/agents';
import { confirmDialog } from '@/components/ConfirmDialog';
import { Badge } from '@/components/ui/badge';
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
import { linkedConnectors } from './agent';
import { useRefreshAgents, useSelectableConnectors } from './queries';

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
  const refresh = useRefreshAgents();
  const { run } = useAction(refresh);
  const startChat = useStartChat();
  const connectors = useSelectableConnectors();

  const remove = () =>
    confirmDialog({
      title: `删除AI员工“${agent.name}”？`,
      description: '删除后无法恢复，与它的对话将从列表中移除。',
      confirmText: '删除',
      destructive: true,
      onConfirm: () => run(() => agentApi.remove(agent.id), 'AI员工已删除'),
    });

  return (
    <ResourceCard
      icon={<Bot className="size-[18px]" />}
      title={agent.name}
      onOpen={onEdit}
      extra={
        <DropdownMenu>
          <DropdownMenuTrigger asChild>
            <Button type="button" variant="ghost" size="icon-xs" aria-label="更多操作">
              <Ellipsis className="size-4" />
            </Button>
          </DropdownMenuTrigger>
          <DropdownMenuContent align="end">
            <DropdownMenuItem disabled={!agent.enabled} onClick={() => void startChat(agent.id)}>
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
        `技能 ${agent.skill_ids.length}`,
        ...(connectors ? [`连接器 ${linkedConnectors(agent, connectors).length}`] : []),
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
      icon={<Bot className="size-[18px]" />}
      title={agent.name}
      onOpen={agent.enabled ? () => void startChat(agent.id) : undefined}
      description={description(agent.description)}
      meta="发布者 · 暂未开放"
      tag={
        agent.enabled ? (
          <VisibilityTag visibility="public" />
        ) : (
          <Badge
            variant="outline"
            className="border-border bg-muted font-normal text-muted-foreground"
          >
            已停用
          </Badge>
        )
      }
    />
  );
}
