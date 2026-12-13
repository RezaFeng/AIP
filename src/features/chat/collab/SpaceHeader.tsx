import { Bot, FolderOpen, Menu, Search, Settings, Timer, Users } from 'lucide-react';
import { toast } from 'sonner';
import type { Space } from '@/api/spaces';
import { Badge } from '@/components/ui/badge';
import { Button } from '@/components/ui/button';
import { Tooltip, TooltipContent, TooltipTrigger } from '@/components/ui/tooltip';
import { cn } from '@/lib/utils';
import { useChatLayout } from '../ChatPage';
import { TONE_BADGE_CLASS, TONE_DOT_CLASS, type SubagentTone } from '../subagentStatus';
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
  onToggleSection: (section: SpaceRootTab) => void;
  onOpenSettings?: () => void;
}

/** 协作群顶部栏：展示群名、人/AI规模与 4 个独立右侧侧边栏切换入口。 */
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
  onToggleSection,
  onOpenSettings,
}: Props) {
  const { openConversations } = useChatLayout();

  return (
    <header className="flex h-14 shrink-0 items-center gap-2 border-b border-border bg-background px-4">
      {openConversations && (
        <Button
          type="button"
          variant="ghost"
          size="icon-sm"
          onClick={openConversations}
          aria-label="协作群列表"
        >
          <Menu className="size-[18px]" />
        </Button>
      )}

      <div className="flex min-w-0 flex-1 items-center gap-2">
        <h1 className="truncate text-base font-semibold text-foreground">{space.title}</h1>
        <Badge
          variant="outline"
          className="shrink-0 bg-[var(--nw-surface-muted)] font-normal text-muted-foreground tabular-nums"
        >
          {space.member_count}人 · {space.agent_count}AI
        </Badge>
      </div>

      <div className="flex shrink-0 items-center gap-1.5">
        <HeaderEntryButton
          icon={<Bot className="size-3.5 shrink-0" />}
          label={workspaceOpen ? String(taskCount) : `任务 ${taskCount}`}
          ariaLabel={`任务 ${taskCount}`}
          tooltip={`任务（${taskCount}）`}
          active={workspaceOpen && activeSection === 'tasks'}
          tone={taskCount > 0 ? taskTone : undefined}
          onClick={() => onToggleSection('tasks')}
        />
        <HeaderEntryButton
          icon={<Timer className="size-3.5 shrink-0" />}
          label={workspaceOpen ? String(automationCount) : `自动 ${automationCount}`}
          ariaLabel={`自动 ${automationCount}`}
          tooltip={`自动任务（${automationCount}）`}
          active={workspaceOpen && activeSection === 'automations'}
          tone={automationCount > 0 ? automationTone : undefined}
          onClick={() => onToggleSection('automations')}
        />
        <HeaderEntryButton
          icon={<FolderOpen className="size-3.5 shrink-0" />}
          label={workspaceOpen ? String(fileCount) : `文件 ${fileCount}`}
          ariaLabel={`文件 ${fileCount}`}
          tooltip={`群文件（${fileCount}）`}
          active={workspaceOpen && activeSection === 'files'}
          onClick={() => onToggleSection('files')}
        />
        <HeaderEntryButton
          icon={<Users className="size-3.5 shrink-0" />}
          label={String(memberCount)}
          ariaLabel={`成员 ${memberCount}`}
          tooltip={`成员与设置（${memberCount}）`}
          active={workspaceOpen && activeSection === 'members'}
          onClick={() => onToggleSection('members')}
        />
        {onOpenSettings && (
          <Button
            type="button"
            variant="ghost"
            size="icon-sm"
            onClick={onOpenSettings}
            aria-label="空间设置"
          >
            <Settings className="size-4" />
          </Button>
        )}
        <Button
          type="button"
          variant="ghost"
          size="icon-sm"
          onClick={() => toast.info('群内搜索暂未开放')}
          aria-label="搜索群消息"
        >
          <Search className="size-4" />
        </Button>
      </div>
    </header>
  );
}

function HeaderEntryButton({
  icon,
  label,
  ariaLabel,
  tooltip,
  active,
  tone,
  onClick,
}: {
  icon: React.ReactNode;
  label: string;
  ariaLabel?: string;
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
            variant="outline"
            size="sm"
            aria-label={ariaLabel ?? label}
            aria-pressed={active}
            onClick={onClick}
            className={cn(
              'h-8 gap-1.5 rounded-lg px-2.5 text-xs font-medium shadow-none',
              active
                ? 'border-[var(--nw-primary-border)] bg-[var(--nw-primary-subtle)] text-[var(--nw-type-accent)]'
                : tone && showDot
                  ? TONE_BADGE_CLASS[tone]
                  : 'border-border bg-background text-muted-foreground hover:text-foreground',
            )}
          />
        }
      >
        {icon}
        <span className="tabular-nums">{label}</span>
        {showDot && tone && (
          <span
            aria-hidden="true"
            className={cn(
              'size-1.5 shrink-0 rounded-full',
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
