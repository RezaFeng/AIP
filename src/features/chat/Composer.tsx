import { useAui, useAuiState } from '@assistant-ui/react';
import {
  AtSign,
  BookOpen,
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
import { toast } from 'sonner';
import type { Agent } from '@/api/agents';
import type { McpConnection, SkillSummary } from '@/api/extensions';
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

export const ACCEPT = '.txt,.md,.pdf,.docx,.xlsx,.pptx,.png,.jpg,.jpeg';
export const MAX_FILES = 5;
const COMPACT_WORKSPACE_WIDTH = 480;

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

/** 输入框左侧通用操作区：+ 菜单、@ AI员工 选择器与可选工作区按钮。 */
export function ComposerStartControls({
  employees,
  mentionedAgentIds,
  onToggleMention,
  skills,
  selectedSkillIds,
  onToggleSkill,
  connectors,
  showWorkspace = false,
}: {
  employees: Agent[];
  mentionedAgentIds: number[];
  onToggleMention: (agentId: number) => void;
  skills: SkillSummary[];
  selectedSkillIds: number[];
  onToggleSkill: (skillId: number) => void;
  connectors: McpConnection[];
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
    <div ref={controlsRef} className="flex shrink-0 items-center gap-1.5">
      <input ref={pickerRef} type="file" accept={ACCEPT} multiple hidden onChange={pick} />
      <ComposerPlusMenu
        employees={employees}
        mentionedAgentIds={mentionedAgentIds}
        onToggleMention={onToggleMention}
        skills={skills}
        selectedSkillIds={selectedSkillIds}
        onToggleSkill={onToggleSkill}
        connectors={connectors}
        onPickFiles={openFilePicker}
        showWorkspace={Boolean(showWorkspace && compactWorkspace)}
      />
      <MentionAgentPicker
        employees={employees}
        mentionedAgentIds={mentionedAgentIds}
        onToggleMention={onToggleMention}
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

/** 快捷 @ AI员工 下拉选择器：支持单轮多选，选后以药丸展示于输入框顶部。 */
const MentionAgentPicker = memo(function MentionAgentPicker({
  employees,
  mentionedAgentIds,
  onToggleMention,
}: {
  employees: Agent[];
  mentionedAgentIds: number[];
  onToggleMention: (agentId: number) => void;
}) {
  const count = mentionedAgentIds.length;
  return (
    <DropdownMenu>
      <DropdownMenuTrigger
        render={
          <Button
            type="button"
            variant="ghost"
            size="sm"
            aria-label="调用 AI员工"
            className={cn(
              'h-8 gap-1 px-2 text-xs font-normal',
              count > 0
                ? 'bg-[var(--nw-primary-subtle)] text-primary hover:bg-[var(--nw-primary-subtle)] hover:text-primary'
                : 'text-muted-foreground hover:text-foreground',
            )}
          />
        }
      >
        <AtSign className="size-3.5" />
        <span>AI员工{count > 0 ? `（${count}）` : ''}</span>
      </DropdownMenuTrigger>
      <DropdownMenuContent
        side="top"
        align="start"
        className="max-h-72 w-56 max-w-[calc(100vw-1rem)]"
      >
        <DropdownMenuGroup>
          <DropdownMenuLabel className="text-xs font-normal text-muted-foreground">
            本轮指定协作的 AI员工
          </DropdownMenuLabel>
        </DropdownMenuGroup>
        <DropdownMenuSeparator />
        {employees.length === 0 ? (
          <DropdownMenuItem disabled>暂无已启用的 AI员工</DropdownMenuItem>
        ) : (
          employees.map((employee) => (
            <DropdownMenuCheckboxItem
              key={employee.id}
              checked={mentionedAgentIds.includes(employee.id)}
              onCheckedChange={() => onToggleMention(employee.id)}
            >
              <span className="truncate">{employee.name}</span>
            </DropdownMenuCheckboxItem>
          ))
        )}
      </DropdownMenuContent>
    </DropdownMenu>
  );
});

const ComposerPlusMenu = memo(function ComposerPlusMenu({
  employees,
  mentionedAgentIds,
  onToggleMention,
  skills,
  selectedSkillIds,
  onToggleSkill,
  connectors,
  onPickFiles,
  showWorkspace,
}: {
  employees: Agent[];
  mentionedAgentIds: number[];
  onToggleMention: (agentId: number) => void;
  skills: SkillSummary[];
  selectedSkillIds: number[];
  onToggleSkill: (skillId: number) => void;
  connectors: McpConnection[];
  onPickFiles: () => void;
  showWorkspace?: boolean;
}) {
  const confirmTools = useUiStore((s) => s.confirmTools);
  const toggleConfirmTools = useUiStore((s) => s.toggleConfirmTools);
  const pending = () => toast.info('暂未开放');
  const enabledConnectors = connectors.filter((c) => c.enabled);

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
            @AI员工
          </DropdownMenuSubTrigger>
          <DropdownMenuSubContent className="max-h-64 w-48 max-w-[calc(100vw-1rem)]">
            {employees.length === 0 ? (
              <DropdownMenuItem disabled>暂无已启用的 AI员工</DropdownMenuItem>
            ) : (
              employees.map((employee) => (
                <DropdownMenuCheckboxItem
                  key={employee.id}
                  checked={mentionedAgentIds.includes(employee.id)}
                  onCheckedChange={() => onToggleMention(employee.id)}
                >
                  <span className="truncate">{employee.name}</span>
                </DropdownMenuCheckboxItem>
              ))
            )}
          </DropdownMenuSubContent>
        </DropdownMenuSub>
        <DropdownMenuSub>
          <DropdownMenuSubTrigger>
            <BookOpen className="size-4" />
            技能{selectedSkillIds.length > 0 ? `（${selectedSkillIds.length}）` : ''}
          </DropdownMenuSubTrigger>
          <DropdownMenuSubContent className="max-h-64 w-56 max-w-[calc(100vw-1rem)]">
            <DropdownMenuGroup>
              <DropdownMenuLabel className="text-xs font-normal text-muted-foreground">
                本轮临时挂载的技能
              </DropdownMenuLabel>
            </DropdownMenuGroup>
            <DropdownMenuSeparator />
            {skills.length === 0 ? (
              <DropdownMenuItem disabled>暂无可用技能</DropdownMenuItem>
            ) : (
              skills.map((skill) => (
                <DropdownMenuCheckboxItem
                  key={skill.id}
                  checked={selectedSkillIds.includes(skill.id)}
                  onCheckedChange={() => onToggleSkill(skill.id)}
                >
                  <span className="truncate">{skill.name}</span>
                </DropdownMenuCheckboxItem>
              ))
            )}
          </DropdownMenuSubContent>
        </DropdownMenuSub>
        <DropdownMenuSub>
          <DropdownMenuSubTrigger>
            <Plug className="size-4" />
            连接器
          </DropdownMenuSubTrigger>
          <DropdownMenuSubContent className="max-h-64 w-56 max-w-[calc(100vw-1rem)]">
            <DropdownMenuCheckboxItem checked={confirmTools} onCheckedChange={toggleConfirmTools}>
              调用工具前都确认
            </DropdownMenuCheckboxItem>
            <DropdownMenuSeparator />
            <DropdownMenuGroup>
              <DropdownMenuLabel className="text-xs font-normal text-muted-foreground">
                按对话勾选暂未开放
              </DropdownMenuLabel>
            </DropdownMenuGroup>
            {enabledConnectors.length === 0 ? (
              <DropdownMenuItem disabled>暂无已启用连接器</DropdownMenuItem>
            ) : (
              enabledConnectors.map((conn) => (
                <DropdownMenuItem key={conn.id} disabled>
                  <span className="truncate">{conn.name}</span>
                </DropdownMenuItem>
              ))
            )}
          </DropdownMenuSubContent>
        </DropdownMenuSub>
      </DropdownMenuContent>
    </DropdownMenu>
  );
});
