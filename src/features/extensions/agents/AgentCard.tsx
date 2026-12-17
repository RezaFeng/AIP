import { Bot, Ellipsis, Sparkles } from 'lucide-react';
import { useNavigate } from 'react-router';
import { agentApi, type Agent, type AvailableModel, type DefaultAgentSummary } from '@/api/agents';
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
import { OwnerScopeBadge, PublishStatusBadge, shareScopeLabel } from '@/features/governance/labels';
import { useAction } from '@/hooks/useAction';
import { ResourceCard } from '../ExtensionsLayout';
import { useRefreshAgents } from './queries';

const description = (text: string | null) =>
  text ? <span title={text}>{text}</span> : '未填写介绍';

function modelLabelOf(defaultModelId: number | null | undefined, models: AvailableModel[]): string {
  if (defaultModelId == null) return '跟随对话模型';
  return models.find((m) => m.id === defaultModelId)?.display_name ?? `模型 #${defaultModelId}`;
}

interface CardProps {
  agent: Agent;
  models: AvailableModel[];
  onEdit: () => void;
  onPublish?: () => void;
}

/** 我的 AI员工：点击编辑；“…”菜单为开始对话、编辑、发布与共享、删除。 */
export function MyAgentCard({ agent, models, onEdit, onPublish }: CardProps) {
  const navigate = useNavigate();
  const refresh = useRefreshAgents();
  const { run } = useAction(refresh);
  const canPublish = Boolean((agent.can_publish || agent.can_grant) && onPublish);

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
        <>
          <PublishStatusBadge status={agent.publish_status} version={agent.published_version} />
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
              {canPublish && <DropdownMenuItem onClick={onPublish}>发布与共享</DropdownMenuItem>}
              <DropdownMenuSeparator />
              <DropdownMenuItem variant="destructive" onClick={() => void remove()}>
                删除
              </DropdownMenuItem>
            </DropdownMenuContent>
          </DropdownMenu>
        </>
      }
      description={description(agent.description)}
      meta={[
        modelLabelOf(agent.default_model_id, models),
        `技能 ${(agent.skill_ids ?? []).length}`,
        `连接器 ${(agent.mcp_connections ?? []).length}`,
        ...(agent.enabled ? [] : ['已停用']),
      ].join(' · ')}
      tag={
        agent.owner_scope === 'platform' ? <OwnerScopeBadge scope={agent.owner_scope} /> : undefined
      }
      footerAction={
        agent.enabled ? (
          <button
            type="button"
            onClick={() => void startChat()}
            className="cursor-pointer text-xs font-medium text-[var(--nw-type-accent)] hover:underline"
          >
            开始对话
          </button>
        ) : undefined
      }
    />
  );
}

/** 他人发布并共享给当前用户的 AI员工：支持直接开始对话；持授权权限者可进行二次分发。 */
export function SharedAgentCard({
  agent,
  models,
  onPublish,
}: {
  agent: Agent;
  models: AvailableModel[];
  onPublish?: () => void;
}) {
  const navigate = useNavigate();
  const canGrant = Boolean((agent.can_publish || agent.can_grant) && onPublish);
  const startChat = () => navigate(`/chat?mention=${agent.id}`);

  return (
    <ResourceCard
      icon={<Bot className="size-[18px]" />}
      title={agent.name}
      onOpen={agent.enabled ? startChat : undefined}
      extra={
        <div className="flex items-center gap-1.5">
          <OwnerScopeBadge scope={agent.owner_scope} />
          {canGrant && (
            <Button type="button" variant="outline" size="xs" onClick={onPublish}>
              分发授权
            </Button>
          )}
        </div>
      }
      description={description(agent.description)}
      meta={[
        modelLabelOf(agent.default_model_id, models),
        shareScopeLabel(agent.share_scope),
        ...(agent.published_version != null ? [`v${agent.published_version}`] : []),
      ].join(' · ')}
      footerAction={
        agent.enabled ? (
          <button
            type="button"
            onClick={startChat}
            className="cursor-pointer text-xs font-medium text-[var(--nw-type-accent)] hover:underline"
          >
            开始对话
          </button>
        ) : undefined
      }
    />
  );
}

/** 个人专属主控助手：点击可按个人偏好编辑配置；不可删除。 */
export function DefaultAgentCard({
  agent,
  models,
  onEdit,
}: {
  agent: DefaultAgentSummary;
  models: AvailableModel[];
  onEdit?: () => void;
}) {
  const navigate = useNavigate();
  const editable = Boolean(agent.can_edit && onEdit);
  const startChat = () => navigate('/chat');

  return (
    <ResourceCard
      icon={<Sparkles className="size-[18px]" />}
      title={agent.name}
      onOpen={editable ? onEdit : startChat}
      extra={
        <>
          <Badge
            variant="outline"
            className="border-[var(--nw-primary-border)] bg-[var(--nw-primary-subtle)] font-normal text-[var(--nw-type-accent)]"
          >
            专属主控
          </Badge>
          <DropdownMenu>
            <DropdownMenuTrigger
              render={<Button type="button" variant="ghost" size="icon-xs" aria-label="更多操作" />}
            >
              <Ellipsis className="size-4" />
            </DropdownMenuTrigger>
            <DropdownMenuContent align="end">
              <DropdownMenuItem onClick={startChat}>开始对话</DropdownMenuItem>
              {editable && <DropdownMenuItem onClick={onEdit}>编辑</DropdownMenuItem>}
            </DropdownMenuContent>
          </DropdownMenu>
        </>
      }
      description={description(agent.description ?? '负责日常对话与多 AI员工协作调度')}
      meta={
        agent.config
          ? [
              agent.config.default_model_id == null
                ? '跟随平台默认模型'
                : modelLabelOf(agent.config.default_model_id, models),
              `技能 ${(agent.config.skill_ids ?? []).length}`,
              `连接器 ${(agent.config.mcp_connections ?? []).length}`,
            ].join(' · ')
          : '个人专属主控'
      }
      footerAction={
        <button
          type="button"
          onClick={startChat}
          className="cursor-pointer text-xs font-medium text-[var(--nw-type-accent)] hover:underline"
        >
          开始对话
        </button>
      }
    />
  );
}
