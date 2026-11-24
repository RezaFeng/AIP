import { Ellipsis, Menu, PanelRightOpen, Search } from 'lucide-react';
import type { ReactNode } from 'react';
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

interface Props {
  title?: ReactNode;
  menu?: ConversationMenuItem[];
  /** 文件栏收起时显示展开按钮。 */
  onOpenFiles?: () => void;
  fileCount?: number;
  /** 底部分隔线，新对话页不需要。 */
  bordered?: boolean;
}

export function ChatHeader({ title, menu, onOpenFiles, fileCount = 0, bordered = true }: Props) {
  const { openConversations } = useChatLayout();

  return (
    <header
      className={cn(
        'flex h-14 shrink-0 items-center gap-2 bg-background px-4',
        bordered && 'border-b border-border',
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
            <DropdownMenuTrigger asChild>
              <Button type="button" variant="ghost" size="icon-sm" aria-label="对话操作">
                <Ellipsis className="size-[18px]" />
              </Button>
            </DropdownMenuTrigger>
            <DropdownMenuContent align="end">
              {menu.map((item, idx) => (
                <div key={item.key}>
                  {item.destructive && idx > 0 && <DropdownMenuSeparator />}
                  <DropdownMenuItem
                    variant={item.destructive ? 'destructive' : 'default'}
                    onClick={item.onSelect}
                  >
                    {item.label}
                  </DropdownMenuItem>
                </div>
              ))}
            </DropdownMenuContent>
          </DropdownMenu>
        </>
      )}
      {onOpenFiles && (
        <Tooltip>
          <TooltipTrigger asChild>
            <div className="relative inline-flex">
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
            </div>
          </TooltipTrigger>
          <TooltipContent>会话文件</TooltipContent>
        </Tooltip>
      )}
    </header>
  );
}
