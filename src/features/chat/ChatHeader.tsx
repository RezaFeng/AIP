import { Bot, Ellipsis, Menu, PanelRightOpen, Search } from 'lucide-react';
import { Fragment, type ReactNode } from 'react';
import { toast } from 'sonner';
import { Button } from '@/components/ui/button';
import {
  DropdownMenu,
  DropdownMenuContent,
  DropdownMenuItem,
  DropdownMenuSeparator,
  DropdownMenuTrigger,
} from '@/components/ui/dropdown-menu';
import { Tooltip, TooltipContent, TooltipTrigger } from '@/components/ui/tooltip';
import { cn } from '@/lib/utils';
import { useChatLayout } from './ChatPage';
import type { ConversationMenuItem } from './conversationActions';
import {
  TONE_BADGE_CLASS,
  TONE_DOT_CLASS,
  TONE_HALO_CLASS,
  type SubagentTone,
} from './subagentStatus';

export interface HeaderSubagentSummary {
  count: number;
  tone: SubagentTone;
  label: string;
}

interface Props {
  title?: ReactNode;
  menu?: ConversationMenuItem[];
  /** 当前对话的协作成员聚合状态；存在成员时在右上角展示协作入口。 */
  subagentSummary?: HeaderSubagentSummary;
  onOpenSubagents?: () => void;
  subagentsActive?: boolean;
  /** 文件栏收起时显示展开按钮。 */
  onOpenFiles?: () => void;
  fileCount?: number;
  /** 底部分隔线，新对话页不需要。 */
  bordered?: boolean;
}

export function ChatHeader({
  title,
  menu,
  subagentSummary,
  onOpenSubagents,
  subagentsActive = false,
  onOpenFiles,
  fileCount = 0,
  bordered = true,
}: Props) {
  const { openConversations } = useChatLayout();
  const hasSubagents = Boolean(subagentSummary && subagentSummary.count > 0 && onOpenSubagents);
  const pulseDot = subagentSummary?.tone === 'running' || subagentSummary?.tone === 'warning';

  return (
    <header
      className={cn(
        'flex h-14 shrink-0 items-center gap-2 border-b bg-background px-4 transition-colors',
        bordered ? 'border-border' : 'border-transparent',
      )}
    >
      {openConversations && (
        <Button
          type="button"
          variant="ghost"
          size="icon-sm"
          onClick={openConversations}
          aria-label="对话列表"
        >
          <Menu className="size-[18px]" />
        </Button>
      )}
      <h1 className="min-w-0 flex-1 truncate text-base font-semibold text-foreground">{title}</h1>
      {menu && (
        <>
          <Button
            type="button"
            variant="ghost"
            size="icon-sm"
            onClick={() => toast.info('对话内搜索暂未开放')}
            aria-label="搜索对话内容"
          >
            <Search className="size-[18px]" />
          </Button>
          <DropdownMenu>
            <DropdownMenuTrigger
              render={<Button type="button" variant="ghost" size="icon-sm" aria-label="对话操作" />}
            >
              <Ellipsis className="size-[18px]" />
            </DropdownMenuTrigger>
            <DropdownMenuContent align="end">
              {menu.map((item, idx) => (
                <Fragment key={item.key}>
                  {item.destructive && idx > 0 && <DropdownMenuSeparator />}
                  <DropdownMenuItem
                    variant={item.destructive ? 'destructive' : 'default'}
                    onClick={item.onSelect}
                  >
                    {item.label}
                  </DropdownMenuItem>
                </Fragment>
              ))}
            </DropdownMenuContent>
          </DropdownMenu>
        </>
      )}
      {hasSubagents && subagentSummary && (
        <Tooltip>
          <TooltipTrigger
            render={
              <Button
                type="button"
                variant="outline"
                size="sm"
                onClick={onOpenSubagents}
                aria-label={`协作成员（${subagentSummary.count} 位 · ${subagentSummary.label}）`}
                aria-pressed={subagentsActive}
                className={cn(
                  'h-8 gap-1.5 rounded-lg px-2.5 text-xs font-semibold shadow-none',
                  TONE_BADGE_CLASS[subagentSummary.tone],
                  subagentsActive && 'ring-2 ring-ring/25',
                )}
              />
            }
          >
            <Bot className="size-4 shrink-0" />
            <span className="tabular-nums">{subagentSummary.count}</span>
            <span
              aria-hidden="true"
              className={cn(
                'inline-flex size-3 shrink-0 items-center justify-center rounded-full',
                TONE_HALO_CLASS[subagentSummary.tone],
              )}
            >
              <span
                className={cn(
                  'size-1.5 rounded-full',
                  TONE_DOT_CLASS[subagentSummary.tone],
                  pulseDot && 'animate-pulse motion-reduce:animate-none',
                )}
              />
            </span>
          </TooltipTrigger>
          <TooltipContent>
            协作成员（{subagentSummary.count} 位 · {subagentSummary.label}）
          </TooltipContent>
        </Tooltip>
      )}
      {onOpenFiles && (
        <Tooltip>
          <TooltipTrigger render={<div className="relative inline-flex" />}>
            <Button
              type="button"
              variant="ghost"
              size="icon-sm"
              onClick={onOpenFiles}
              aria-label="展开文件栏"
            >
              <PanelRightOpen className="size-[18px]" />
            </Button>
            {fileCount > 0 && (
              <span className="pointer-events-none absolute -top-0.5 -right-0.5 inline-flex h-4 min-w-4 items-center justify-center rounded-full bg-primary px-1 text-[10px] font-medium text-primary-foreground">
                {fileCount > 99 ? '99+' : fileCount}
              </span>
            )}
          </TooltipTrigger>
          <TooltipContent>会话文件</TooltipContent>
        </Tooltip>
      )}
    </header>
  );
}
