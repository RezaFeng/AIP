import type { ComponentPropsWithoutRef, ReactNode } from 'react';
import { MemberAvatar } from '@/components/EntityAvatar';
import { cn } from '@/lib/utils';
import { HandoffBadge } from './HandoffBadge';

/** 个人对话与协作群聊共用的消息图标操作按钮尺寸与色彩样式。 */
export const MESSAGE_ACTION_BUTTON_CLASS = 'size-7 text-muted-foreground hover:text-foreground';

/** 个人对话与协作群聊共用的悬停操作栏容器样式（末尾消息与聚焦时常显）。 */
export const MESSAGE_HOVER_BAR_CLASS =
  'flex min-h-7 flex-wrap items-center gap-2 opacity-0 transition-opacity group-last:opacity-100 group-focus-within:opacity-100 group-hover:opacity-100';

interface UserMessageBubbleProps extends ComponentPropsWithoutRef<'div'> {
  /** self：当前用户发出的提问气泡（浅品牌蓝底深字）；peer：协作群内其他同事气泡。 */
  variant?: 'self' | 'peer';
}

/** 个人对话与协作群聊统一的用户消息气泡。 */
export function UserMessageBubble({
  variant = 'self',
  className,
  children,
  ...props
}: UserMessageBubbleProps) {
  return (
    <div
      {...props}
      className={cn(
        'w-fit max-w-full rounded-2xl px-4 py-2 text-ui leading-relaxed break-words whitespace-pre-wrap text-foreground',
        variant === 'self'
          ? 'rounded-br-xs bg-[var(--nw-primary-subtle)]'
          : 'rounded-tl-xs border border-[var(--nw-bubble-peer-border)] bg-[var(--nw-bubble-peer-bg)]',
        className,
      )}
    >
      {children}
    </div>
  );
}

interface AgentMessageHeaderProps {
  name: string;
  kind?: 'agent' | 'assistant';
  /** 仅在人机混排的协作群场景开启 AI 角标，个人对话保持关闭。 */
  showAgentCornerBadge?: boolean;
  warningDot?: boolean;
  handoff?: { fromName: string; reason?: string } | null;
  badges?: ReactNode;
  trailing?: ReactNode;
  className?: string;
}

/** 个人对话与协作群聊统一的 AI员工回复头部（头像 + 名称 + 转交/状态徽章 + 右侧入口）。 */
export function AgentMessageHeader({
  name,
  kind = 'agent',
  showAgentCornerBadge = false,
  warningDot = false,
  handoff,
  badges,
  trailing,
  className,
}: AgentMessageHeaderProps) {
  return (
    <div className={cn('flex flex-wrap items-center gap-2', className)}>
      <MemberAvatar
        name={name}
        kind={kind}
        size="sm"
        showAgentCornerBadge={showAgentCornerBadge}
        warningDot={warningDot}
        className="size-7 rounded-lg"
      />
      <span className="text-ui font-semibold text-foreground">{name}</span>
      {handoff && <HandoffBadge fromName={handoff.fromName} reason={handoff.reason} />}
      {badges}
      {trailing && <div className="ml-auto flex shrink-0 items-center gap-1">{trailing}</div>}
    </div>
  );
}
