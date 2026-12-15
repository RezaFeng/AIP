import { Bot, Clock3, Ellipsis, FolderOpen, Menu, Search } from 'lucide-react';
import { toast } from 'sonner';
import type { Space } from '@/api/spaces';
import { GroupAvatar, type GroupAvatarSeed } from '@/components/EntityAvatar';
import { Badge } from '@/components/ui/badge';
import { Button } from '@/components/ui/button';
import { Tooltip, TooltipContent, TooltipTrigger } from '@/components/ui/tooltip';
import { cn } from '@/lib/utils';
import { useChatLayout } from '../ChatPage';
import { TONE_DOT_CLASS, type SubagentTone } from '../subagentStatus';
import type { SpaceRootTab } from './SpaceWorkspace';

interface Props {
  space: Space;
  activeSection: SpaceRootTab;
  workspaceOpen: boolean;
  taskCount: number;
  taskTone: SubagentTone;
  automationCount: number;
  automationTone: SubagentTone;
  fileCount: number;
  memberCount: number;
  memberTone?: SubagentTone;
  avatarSeeds?: GroupAvatarSeed[];
  onToggleSection: (section: SpaceRootTab) => void;
}

/** 协作群顶部栏：四宫格群头像、群名与人数、智能感知标签 + 纯图标工作区切换入口。 */
export function SpaceHeader({
  space,
  activeSection,
  workspaceOpen,
  taskCount,
  taskTone,
  automationCount,
  automationTone,
  fileCount,
  memberCount,
  memberTone,
  avatarSeeds,
  onToggleSection,
}: Props) {
  const { openConversations } = useChatLayout();
  const groupInfoActive =
    workspaceOpen && (activeSection === 'members' || activeSection === 'settings');

  return (
    <header className="@container flex h-14 shrink-0 items-center justify-between gap-2 border-b border-border bg-background/72 px-5 backdrop-blur-md">
      <div className="flex min-w-0 flex-1 items-center gap-2.5">
        {openConversations && (
          <Button
            type="button"
            variant="ghost"
            size="icon-sm"
            onClick={openConversations}
            aria-label="协作群列表"
          >
            <Menu className="size-4" />
          </Button>
        )}

        <GroupAvatar
          title={space.title}
          members={avatarSeeds}
          memberCount={space.member_count}
          agentCount={space.agent_count}
          size="sm"
        />

        <h1 className="truncate text-base font-semibold text-foreground">{space.title}</h1>
        <span className="shrink-0 text-sm font-medium text-muted-foreground tabular-nums">
          ({memberCount})
        </span>

        {space.archived ? (
          <Badge
            variant="outline"
            className="hidden shrink-0 rounded-full bg-muted px-2 py-0.5 text-xs font-medium text-muted-foreground @[560px]:inline-flex"
          >
            已归档
          </Badge>
        ) : space.auto_respond_mode === 'smart_assist' ? (
          <button
            type="button"
            onClick={() => onToggleSection('members')}
            className="hidden shrink-0 cursor-pointer items-center gap-1 rounded-full border border-[var(--nw-success-border)] bg-[var(--nw-success-bg)] px-2 py-0.5 text-xs font-medium text-[var(--nw-success)] transition-colors hover:opacity-90 focus-visible:ring-2 focus-visible:ring-ring focus-visible:outline-none @[580px]:inline-flex"
          >
            <span aria-hidden="true" className="size-1.5 rounded-full bg-[var(--nw-success)]" />
            <span>智能感知</span>
          </button>
        ) : null}
      </div>

      <div className="flex shrink-0 items-center gap-1">
        <HeaderIconButton
          icon={<Bot className="size-4" />}
          ariaLabel={`群任务清单（${taskCount}）`}
          tooltip={`群任务清单（${taskCount}）`}
          active={workspaceOpen && activeSection === 'tasks'}
          tone={taskCount > 0 ? taskTone : undefined}
          onClick={() => onToggleSection('tasks')}
        />
        <HeaderIconButton
          icon={<FolderOpen className="size-4" />}
          ariaLabel={`群文件（${fileCount}）`}
          tooltip={`群文件（${fileCount}）`}
          active={workspaceOpen && activeSection === 'files'}
          onClick={() => onToggleSection('files')}
        />
        <HeaderIconButton
          icon={<Clock3 className="size-4" />}
          ariaLabel={`自动任务（${automationCount}）`}
          tooltip={`自动任务（${automationCount}）`}
          active={workspaceOpen && activeSection === 'automations'}
          tone={automationCount > 0 ? automationTone : undefined}
          onClick={() => onToggleSection('automations')}
        />

        <Tooltip>
          <TooltipTrigger
            render={
              <Button
                type="button"
                variant="ghost"
                size="icon-sm"
                onClick={() => toast.info('群内搜索暂未开放')}
                aria-label="搜索群消息"
                className="size-8 rounded-lg text-muted-foreground hover:bg-muted hover:text-foreground"
              />
            }
          >
            <Search className="size-4" />
          </TooltipTrigger>
          <TooltipContent>搜索群消息</TooltipContent>
        </Tooltip>

        <HeaderIconButton
          icon={<Ellipsis className="size-4" />}
          ariaLabel={`群详情（${memberCount}）`}
          tooltip="群详情与成员"
          active={groupInfoActive}
          tone={memberTone === 'warning' ? 'warning' : undefined}
          onClick={() => onToggleSection('members')}
        />
      </div>
    </header>
  );
}

function HeaderIconButton({
  icon,
  ariaLabel,
  tooltip,
  active,
  tone,
  onClick,
}: {
  icon: React.ReactNode;
  ariaLabel: string;
  tooltip: string;
  active: boolean;
  tone?: SubagentTone;
  onClick: () => void;
}) {
  const showDot = tone === 'warning' || tone === 'running' || tone === 'error';

  return (
    <Tooltip>
      <TooltipTrigger
        render={
          <Button
            type="button"
            variant="ghost"
            size="icon-sm"
            aria-label={ariaLabel}
            aria-pressed={active}
            onClick={onClick}
            className={cn(
              'relative size-8 rounded-lg shadow-none',
              active
                ? 'border border-[var(--nw-primary-border)] bg-[var(--nw-primary-subtle)] text-[var(--nw-type-accent)] hover:bg-[var(--nw-primary-subtle)] hover:text-[var(--nw-type-accent)]'
                : 'text-muted-foreground hover:bg-muted hover:text-foreground',
            )}
          />
        }
      >
        {icon}
        {showDot && tone && (
          <span
            aria-hidden="true"
            className={cn(
              'absolute top-1 right-1 size-1.5 rounded-full',
              TONE_DOT_CLASS[tone],
              (tone === 'running' || tone === 'warning') &&
                'animate-pulse motion-reduce:animate-none',
            )}
          />
        )}
      </TooltipTrigger>
      <TooltipContent>{tooltip}</TooltipContent>
    </Tooltip>
  );
}
