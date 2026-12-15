import { Bot, Ellipsis, Folder, FolderOpen, Menu, Search } from 'lucide-react';
import { Fragment, type ReactNode } from 'react';
import { toast } from 'sonner';
import { Button } from '@/components/ui/button';
import {
  DropdownMenu,
  DropdownMenuContent,
  DropdownMenuItem,
  DropdownMenuSeparator,
  DropdownMenuSub,
  DropdownMenuSubContent,
  DropdownMenuSubTrigger,
  DropdownMenuTrigger,
} from '@/components/ui/dropdown-menu';
import { Tooltip, TooltipContent, TooltipTrigger } from '@/components/ui/tooltip';
import { cn } from '@/lib/utils';
import { useChatLayout } from './ChatPage';
import type { ConversationMenuItem } from './conversationActions';
import { TONE_DOT_CLASS, type SubagentTone } from './subagentStatus';
import type { ChatWorkspaceSection } from './Workspace';

export interface HeaderSubagentSummary {
  count: number;
  tone: SubagentTone;
  label: string;
}

interface Props {
  title?: ReactNode;
  projectName?: string | null;
  onOpenProject?: () => void;
  menu?: ConversationMenuItem[];
  /** 当前对话的协作成员聚合状态；存在成员时在右上角展示协作入口。 */
  subagentSummary?: HeaderSubagentSummary;
  activeSection?: ChatWorkspaceSection;
  workspaceOpen?: boolean;
  onToggleSection?: (section: ChatWorkspaceSection) => void;
  fileCount?: number;
  /** 底部分隔线，新对话页不需要。 */
  bordered?: boolean;
}

/** 个人对话顶部栏：对齐协作群顶栏纯图标风格，统一提供协作成员与会话文件独立抽屉入口。 */
export function ChatHeader({
  title,
  projectName,
  onOpenProject,
  menu,
  subagentSummary,
  activeSection = 'files',
  workspaceOpen = false,
  onToggleSection,
  fileCount = 0,
  bordered = true,
}: Props) {
  const { openConversations } = useChatLayout();
  const hasSubagents = Boolean(
    onToggleSection &&
    ((subagentSummary && subagentSummary.count > 0) ||
      (workspaceOpen && activeSection === 'subagents')),
  );

  return (
    <header
      className={cn(
        'flex h-14 shrink-0 items-center justify-between gap-2 border-b px-4 transition-colors',
        bordered
          ? 'border-border bg-background/72 backdrop-blur-md'
          : 'border-transparent bg-transparent',
      )}
    >
      <div className="flex min-w-0 flex-1 items-center gap-2">
        {openConversations && (
          <Button
            type="button"
            variant="ghost"
            size="icon-sm"
            onClick={openConversations}
            aria-label="对话列表"
          >
            <Menu className="size-4" />
          </Button>
        )}
        {projectName && (
          <Button
            type="button"
            variant="secondary"
            size="sm"
            onClick={onOpenProject}
            className="h-7 max-w-44 shrink-0 gap-1.5 rounded-md px-2 text-xs font-normal text-muted-foreground hover:text-foreground"
          >
            <Folder className="size-3.5 shrink-0 text-[var(--nw-folder)]" />
            <span className="truncate">{projectName}</span>
          </Button>
        )}
        <h1 className="min-w-0 flex-1 truncate text-base font-semibold text-foreground">{title}</h1>
      </div>

      {(onToggleSection || menu) && (
        <div className="flex shrink-0 items-center gap-1">
          {onToggleSection && (
            <>
              {hasSubagents && (
                <HeaderIconButton
                  icon={<Bot className="size-4" />}
                  ariaLabel={
                    subagentSummary
                      ? `协作成员（${subagentSummary.count} 位 · ${subagentSummary.label}）`
                      : '协作成员'
                  }
                  tooltip={
                    subagentSummary
                      ? `协作成员（${subagentSummary.count} 位 · ${subagentSummary.label}）`
                      : '协作成员'
                  }
                  active={workspaceOpen && activeSection === 'subagents'}
                  tone={subagentSummary?.tone}
                  onClick={() => onToggleSection('subagents')}
                />
              )}
              <HeaderIconButton
                icon={<FolderOpen className="size-4" />}
                ariaLabel={`会话文件（${fileCount}）`}
                tooltip={`会话文件（${fileCount}）`}
                active={workspaceOpen && activeSection === 'files'}
                onClick={() => onToggleSection('files')}
              />
            </>
          )}

          {onToggleSection && menu && (
            <span aria-hidden="true" className="mx-1 h-4 w-px shrink-0 bg-border" />
          )}

          {menu && (
            <>
              <Tooltip>
                <TooltipTrigger
                  render={
                    <Button
                      type="button"
                      variant="ghost"
                      size="icon-sm"
                      onClick={() => toast.info('对话内搜索暂未开放')}
                      aria-label="搜索对话内容"
                      className="size-8 rounded-lg text-muted-foreground hover:bg-muted hover:text-foreground"
                    />
                  }
                >
                  <Search className="size-4" />
                </TooltipTrigger>
                <TooltipContent>搜索对话内容</TooltipContent>
              </Tooltip>

              <DropdownMenu>
                <DropdownMenuTrigger
                  render={
                    <Button
                      type="button"
                      variant="ghost"
                      size="icon-sm"
                      aria-label="对话操作"
                      className="size-8 rounded-lg text-muted-foreground hover:bg-muted hover:text-foreground"
                    />
                  }
                >
                  <Ellipsis className="size-4" />
                </DropdownMenuTrigger>
                <DropdownMenuContent align="end">
                  {menu.map((item, idx) => (
                    <Fragment key={item.key}>
                      {item.destructive && idx > 0 && <DropdownMenuSeparator />}
                      {item.children ? (
                        <DropdownMenuSub>
                          <DropdownMenuSubTrigger>{item.label}</DropdownMenuSubTrigger>
                          <DropdownMenuSubContent className="max-h-64 w-52">
                            {item.children.map((child) => (
                              <DropdownMenuItem
                                key={child.key}
                                disabled={child.disabled}
                                variant={child.destructive ? 'destructive' : 'default'}
                                onClick={child.onSelect}
                              >
                                <span className="truncate">{child.label}</span>
                              </DropdownMenuItem>
                            ))}
                          </DropdownMenuSubContent>
                        </DropdownMenuSub>
                      ) : (
                        <DropdownMenuItem
                          disabled={item.disabled}
                          variant={item.destructive ? 'destructive' : 'default'}
                          onClick={item.onSelect}
                        >
                          {item.label}
                        </DropdownMenuItem>
                      )}
                    </Fragment>
                  ))}
                </DropdownMenuContent>
              </DropdownMenu>
            </>
          )}
        </div>
      )}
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
  icon: ReactNode;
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
