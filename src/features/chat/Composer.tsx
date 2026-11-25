import { useAui, useAuiState } from '@assistant-ui/react';
import {
  Blocks,
  Bot,
  ChevronDown,
  Folder,
  PanelsTopLeft,
  Paperclip,
  Plug,
  Plus,
  SlidersHorizontal,
} from 'lucide-react';
import {
  memo,
  useCallback,
  useLayoutEffect,
  useRef,
  useState,
  type ChangeEvent,
  type RefObject,
} from 'react';
import { useNavigate } from 'react-router';
import { toast } from 'sonner';
import { breakpoints } from '@/app/breakpoints';
import { Button } from '@/components/ui/button';
import {
  DropdownMenu,
  DropdownMenuCheckboxItem,
  DropdownMenuContent,
  DropdownMenuGroup,
  DropdownMenuItem,
  DropdownMenuLabel,
  DropdownMenuSeparator,
  DropdownMenuSub,
  DropdownMenuSubContent,
  DropdownMenuSubTrigger,
  DropdownMenuTrigger,
} from '@/components/ui/dropdown-menu';
import { useMinWidth } from '@/hooks/useMediaQuery';
import { useUiStore } from '@/layouts/uiStore';
import { cn } from '@/lib/utils';
import { isAssistant } from './assistant';
import { useAgentCapabilities, useChatAgents, type AgentSummary } from './queries';

export const ACCEPT = '.txt,.md,.pdf,.docx,.xlsx,.pptx,.png,.jpg,.jpeg';
export const MAX_FILES = 5;
const COMPACT_WORKSPACE_WIDTH = 480;

/** 监听输入区容器宽度，窄容器内自动把工作区按钮收入 "+" 菜单。 */
function useCompactContainer(
  anchorRef: RefObject<HTMLElement | null>,
  maxWidth: number,
  fallback: boolean,
) {
  const [compact, setCompact] = useState(fallback);

  useLayoutEffect(() => {
    const target = anchorRef.current?.closest<HTMLElement>('[data-slot="aui_composer-shell"]');
    if (!target) {
      setCompact(fallback);
      return;
    }
    const sync = (width: number) => {
      const next = width < maxWidth;
      setCompact((prev) => (prev === next ? prev : next));
    };
    sync(target.clientWidth);
    const observer = new ResizeObserver((entries) => {
      const width = entries[0]?.contentRect.width ?? target.clientWidth;
      sync(width);
    });
    observer.observe(target);
    return () => observer.disconnect();
  }, [anchorRef, maxWidth, fallback]);

  return compact;
}

/** 官方 Thread 输入框左侧通用操作区：+ 菜单（含多文件选择）与可选工作区按钮。 */
export function ComposerStartControls({
  agent,
  showWorkspace = false,
}: {
  agent: AgentSummary;
  showWorkspace?: boolean;
}) {
  const aui = useAui();
  const attachmentCount = useAuiState((s) => s.composer.attachments.length);
  const pickerRef = useRef<HTMLInputElement>(null);
  const controlsRef = useRef<HTMLDivElement>(null);
  const isTabletUp = useMinWidth(breakpoints.tablet);
  const compactWorkspace = useCompactContainer(controlsRef, COMPACT_WORKSPACE_WIDTH, !isTabletUp);

  const openFilePicker = useCallback(() => {
    pickerRef.current?.click();
  }, []);

  const pick = (event: ChangeEvent<HTMLInputElement>) => {
    const list = Array.from(event.target.files ?? []);
    event.target.value = '';
    if (!list.length) return;
    const room = MAX_FILES - attachmentCount;
    if (list.length > room) toast.warning(`最多添加 ${MAX_FILES} 个附件`);
    const accepted = list.slice(0, Math.max(room, 0));
    accepted.forEach((file) => {
      void aui.composer().addAttachment(file);
    });
  };

  return (
    <div ref={controlsRef} className="flex shrink-0 items-center gap-2">
      <input ref={pickerRef} type="file" accept={ACCEPT} multiple hidden onChange={pick} />
      <ComposerPlusMenu
        agent={agent}
        onPickFiles={openFilePicker}
        showWorkspace={Boolean(showWorkspace && compactWorkspace)}
      />
      {showWorkspace && !compactWorkspace && (
        <Button
          type="button"
          variant="ghost"
          size="sm"
          aria-label="默认工作区"
          onClick={() => toast.info('工作区暂未开放')}
          className="h-8 gap-1.5 px-2 text-xs font-normal text-muted-foreground hover:text-foreground @sm/composer:px-2.5"
        >
          <Folder className="size-3.5" />
          <span>默认工作区</span>
          <ChevronDown className="size-3.5" />
        </Button>
      )}
    </div>
  );
}

/** “+”菜单：附件与 AI员工可用；技能/连接器只读展示当前 AI员工的配置；其余为占位。 */
const ComposerPlusMenu = memo(function ComposerPlusMenu({
  agent,
  onPickFiles,
  showWorkspace,
}: {
  agent: AgentSummary;
  onPickFiles: () => void;
  showWorkspace?: boolean;
}) {
  const navigate = useNavigate();
  const { data: agents } = useChatAgents();
  const capabilities = useAgentCapabilities(agent.id, !agent.shared && !isAssistant(agent));
  const confirmTools = useUiStore((s) => s.confirmTools);
  const toggleConfirmTools = useUiStore((s) => s.toggleConfirmTools);
  const pending = () => toast.info('暂未开放');

  return (
    <DropdownMenu>
      <DropdownMenuTrigger
        render={
          <Button
            type="button"
            variant="secondary"
            size="icon-sm"
            aria-label="更多能力"
            className="shrink-0 rounded-full"
          />
        }
      >
        <Plus className="size-4" />
      </DropdownMenuTrigger>
      <DropdownMenuContent side="top" align="start" className="w-48 max-w-[calc(100vw-1rem)]">
        <DropdownMenuItem onClick={onPickFiles}>
          <Paperclip className="size-4" />
          附件
        </DropdownMenuItem>
        {showWorkspace && (
          <DropdownMenuItem onClick={() => toast.info('工作区暂未开放')}>
            <Folder className="size-4" />
            默认工作区
          </DropdownMenuItem>
        )}
        <DropdownMenuSeparator />
        <DropdownMenuItem onClick={pending}>
          <PanelsTopLeft className="size-4" />
          工作台
        </DropdownMenuItem>
        <DropdownMenuItem onClick={pending}>
          <SlidersHorizontal className="size-4" />
          模式
        </DropdownMenuItem>
        <DropdownMenuSub>
          <DropdownMenuSubTrigger>
            <Bot className="size-4" />
            AI员工
          </DropdownMenuSubTrigger>
          <DropdownMenuSubContent className="max-h-64 w-48 max-w-[calc(100vw-1rem)]">
            {[
              ...(agents?.assistant
                ? [{ id: agents.assistant.id, label: '南枢助手（通用）' }]
                : []),
              ...(agents?.employees ?? []).map((e) => ({ id: e.id, label: e.name })),
            ].map((item) => {
              const active = item.id === agent.id;
              return (
                <DropdownMenuItem
                  key={item.id}
                  aria-current={active ? 'true' : undefined}
                  className={cn(
                    'justify-between gap-2',
                    active &&
                      'bg-[var(--nw-nav-active-bg)] font-medium text-primary focus:bg-[var(--nw-nav-active-bg)] focus:text-primary focus:**:text-primary data-highlighted:bg-[var(--nw-nav-active-bg)] data-highlighted:text-primary',
                  )}
                  onClick={() => {
                    if (!active) navigate(`/chat?agent=${item.id}`);
                  }}
                >
                  <span className="truncate">{item.label}</span>
                  {active && (
                    <span
                      aria-hidden="true"
                      className="size-1.5 shrink-0 rounded-full bg-primary"
                    />
                  )}
                </DropdownMenuItem>
              );
            })}
          </DropdownMenuSubContent>
        </DropdownMenuSub>
        <DropdownMenuSub>
          <DropdownMenuSubTrigger>
            <Blocks className="size-4" />
            技能
          </DropdownMenuSubTrigger>
          <DropdownMenuSubContent className="max-h-64 w-60 max-w-[calc(100vw-1rem)]">
            <DropdownMenuGroup>
              <DropdownMenuLabel className="flex items-center justify-between gap-2 text-xs font-normal text-muted-foreground">
                <span>当前 AI员工技能</span>
                <span className="text-[var(--nw-text-tertiary)]">按对话勾选暂未开放</span>
              </DropdownMenuLabel>
            </DropdownMenuGroup>
            <DropdownMenuSeparator />
            {capabilities?.skills.length ? (
              capabilities.skills.map((name) => (
                <DropdownMenuItem key={name} disabled>
                  <span className="truncate">{name}</span>
                </DropdownMenuItem>
              ))
            ) : (
              <DropdownMenuItem disabled>未配置技能</DropdownMenuItem>
            )}
          </DropdownMenuSubContent>
        </DropdownMenuSub>
        <DropdownMenuSub>
          <DropdownMenuSubTrigger>
            <Plug className="size-4" />
            连接器
          </DropdownMenuSubTrigger>
          <DropdownMenuSubContent className="max-h-64 w-60 max-w-[calc(100vw-1rem)]">
            <DropdownMenuGroup>
              <DropdownMenuLabel className="flex items-center justify-between gap-2 text-xs font-normal text-muted-foreground">
                <span>当前 AI员工连接器</span>
                <span className="text-[var(--nw-text-tertiary)]">按对话勾选暂未开放</span>
              </DropdownMenuLabel>
            </DropdownMenuGroup>
            <DropdownMenuSeparator />
            {capabilities?.connectors.length ? (
              capabilities.connectors.map((name) => (
                <DropdownMenuItem key={name} disabled>
                  <span className="truncate">{name}</span>
                </DropdownMenuItem>
              ))
            ) : (
              <DropdownMenuItem disabled>未配置连接器</DropdownMenuItem>
            )}
            <DropdownMenuSeparator />
            <DropdownMenuCheckboxItem checked={confirmTools} onCheckedChange={toggleConfirmTools}>
              调用工具前都确认
            </DropdownMenuCheckboxItem>
          </DropdownMenuSubContent>
        </DropdownMenuSub>
      </DropdownMenuContent>
    </DropdownMenu>
  );
});
