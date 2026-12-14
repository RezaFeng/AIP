import { Bot, FolderOpen, Menu, Search, Settings, Timer, Users } from 'lucide-react';
import { toast } from 'sonner';
import type { Space } from '@/api/spaces';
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
  onToggleSection: (section: SpaceRootTab) => void;
}

/** 协作群顶部栏：群头像、群名与独立规模标签 + 5 个纯图标侧边栏切换入口。 */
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
  onToggleSection,
}: Props) {
  const { openConversations } = useChatLayout();
  const groupInitial = (space.title.trim() || '群').slice(0, 1);

  return (
    <header className="@container flex h-14 shrink-0 items-center justify-between gap-2 border-b border-border bg-background px-4">
      <div className="flex min-w-0 flex-1 items-center gap-2">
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

        <span
          aria-hidden="true"
          className="inline-flex size-8 shrink-0 items-center justify-center rounded-lg border border-[var(--nw-primary-border)] bg-[var(--nw-primary-subtle)] text-sm font-semibold text-[var(--nw-type-accent)]"
        >
          {groupInitial}
        </span>

        <h1 className="truncate text-base font-semibold text-foreground">{space.title}</h1>

        <Badge
          variant="outline"
          className="hidden shrink-0 rounded-md bg-[var(--nw-surface-muted)] px-1.5 py-0.5 text-xs font-medium text-muted-foreground tabular-nums @[480px]:inline-flex"
        >
          {space.member_count}人
        </Badge>
        <Badge
          variant="outline"
          className="hidden shrink-0 rounded-md border-[var(--nw-primary-border)] bg-[var(--nw-primary-subtle)] px-1.5 py-0.5 text-xs font-medium text-[var(--nw-type-accent)] tabular-nums @[480px]:inline-flex"
        >
          {space.agent_count} AI
        </Badge>

        {space.archived ? (
          <Badge
            variant="outline"
            className="hidden shrink-0 rounded-md bg-muted px-1.5 py-0.5 text-xs font-medium text-muted-foreground @[560px]:inline-flex"
          >
            已归档
          </Badge>
        ) : space.auto_respond_mode === 'smart_assist' ? (
          <button
            type="button"
            onClick={() => onToggleSection('settings')}
            className="hidden shrink-0 cursor-pointer items-center gap-1 rounded-md border border-[var(--nw-success-border)] bg-[var(--nw-success-bg)] px-1.5 py-0.5 text-xs font-medium text-[var(--nw-success)] transition-colors hover:opacity-90 focus-visible:ring-2 focus-visible:ring-ring focus-visible:outline-none @[580px]:inline-flex"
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
          icon={<Timer className="size-4" />}
          ariaLabel={`自动任务（${automationCount}）`}
          tooltip={`自动任务（${automationCount}）`}
          active={workspaceOpen && activeSection === 'automations'}
          tone={automationCount > 0 ? automationTone : undefined}
          onClick={() => onToggleSection('automations')}
        />
        <HeaderIconButton
          icon={<Users className="size-4" />}
          ariaLabel={`群成员（${memberCount}）`}
          tooltip={`群成员（${memberCount}）`}
          active={workspaceOpen && activeSection === 'members'}
          tone={memberTone === 'warning' ? 'warning' : undefined}
          onClick={() => onToggleSection('members')}
        />
        <HeaderIconButton
          icon={<Settings className="size-4" />}
          ariaLabel="群设置"
          tooltip="群设置"
          active={workspaceOpen && activeSection === 'settings'}
          onClick={() => onToggleSection('settings')}
        />

        <span aria-hidden="true" className="mx-1 h-4 w-px shrink-0 bg-border" />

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
