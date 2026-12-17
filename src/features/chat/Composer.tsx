import { useAui, useAuiState } from '@assistant-ui/react';
import {
  AtSign,
  BookOpen,
  Bot,
  Check,
  ChevronDown,
  Folder,
  PanelsTopLeft,
  Paperclip,
  Plug,
  Plus,
  SlidersHorizontal,
  Sparkles,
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
import type { SkillSummary } from '@/api/extensions';
import type { Project } from '@/api/projects';
import { breakpoints } from '@/app/breakpoints';
import { Button } from '@/components/ui/button';
import {
  DropdownMenu,
  DropdownMenuCheckboxItem,
  DropdownMenuContent,
  DropdownMenuItem,
  DropdownMenuSeparator,
  DropdownMenuSub,
  DropdownMenuSubContent,
  DropdownMenuSubTrigger,
  DropdownMenuTrigger,
} from '@/components/ui/dropdown-menu';
import { useMinWidth } from '@/hooks/useMediaQuery';
import { useUiStore } from '@/layouts/uiStore';
import { cn } from '@/lib/utils';
import { toggleInlineToken, type MentionSpaceAssistant } from './MentionInput';
import { filterUploadFiles, useUploadLimits } from './uploadLimits';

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
  spaceAssistant = null,
  mentionSpaceAssistant = false,
  employees,
  mentionedAgentIds,
  skills,
  selectedSkillIds,
  showWorkspace = false,
  projects = [],
  projectId = null,
  onProjectChange,
  onCreateProject,
}: {
  spaceAssistant?: MentionSpaceAssistant | null;
  mentionSpaceAssistant?: boolean;
  employees: Agent[];
  mentionedAgentIds: number[];
  skills: SkillSummary[];
  selectedSkillIds: number[];
  showWorkspace?: boolean;
  projects?: Project[];
  projectId?: string | null;
  onProjectChange?: (projectId: string | null) => void;
  onCreateProject?: () => void;
}) {
  const aui = useAui();
  const attachmentCount = useAuiState((s) => s.composer.attachments.length);
  const { uploadMaxBytes, imageUploadMaxBytes, maxFiles } = useUploadLimits();
  const pickerRef = useRef<HTMLInputElement>(null);
  const controlsRef = useRef<HTMLDivElement>(null);
  const isTabletUp = useMinWidth(breakpoints.tablet);
  const compactWorkspace = useCompactContainer(controlsRef, COMPACT_WORKSPACE_WIDTH, !isTabletUp);

  const openFilePicker = useCallback(() => {
    pickerRef.current?.click();
  }, []);

  const toggleSpaceAssistant = useCallback(() => {
    if (!spaceAssistant) return;
    const active = Boolean(mentionSpaceAssistant);
    const next = toggleInlineToken(
      aui.composer().getState().text,
      `@${spaceAssistant.name}`,
      !active,
    );
    aui.composer().setText(next);
  }, [aui, mentionSpaceAssistant, spaceAssistant]);

  const toggleEmployee = useCallback(
    (employee: Agent) => {
      const active = mentionedAgentIds.includes(employee.id);
      if (!active && mentionedAgentIds.length >= 8) {
        toast.warning('单轮最多 @ 指定 8 位 AI员工');
        return;
      }
      const next = toggleInlineToken(aui.composer().getState().text, `@${employee.name}`, !active);
      aui.composer().setText(next);
    },
    [aui, mentionedAgentIds],
  );

  const toggleSkill = useCallback(
    (skill: SkillSummary) => {
      const active = selectedSkillIds.includes(skill.id);
      const next = toggleInlineToken(aui.composer().getState().text, `/${skill.name}`, !active);
      aui.composer().setText(next);
    },
    [aui, selectedSkillIds],
  );

  const pick = (event: ChangeEvent<HTMLInputElement>) => {
    const list = Array.from(event.target.files ?? []);
    event.target.value = '';
    if (!list.length) return;
    const accepted = filterUploadFiles(list, {
      maxBytes: uploadMaxBytes,
      imageMaxBytes: imageUploadMaxBytes,
      maxFiles,
      existingCount: attachmentCount,
    });
    accepted.forEach((file) => {
      void aui.composer().addAttachment(file);
    });
  };

  return (
    <div ref={controlsRef} className="flex shrink-0 items-center gap-1.5">
      <input ref={pickerRef} type="file" multiple hidden onChange={pick} />
      <ComposerPlusMenu
        spaceAssistant={spaceAssistant}
        mentionSpaceAssistant={mentionSpaceAssistant}
        onToggleSpaceAssistant={toggleSpaceAssistant}
        employees={employees}
        mentionedAgentIds={mentionedAgentIds}
        onToggleEmployee={toggleEmployee}
        skills={skills}
        selectedSkillIds={selectedSkillIds}
        onToggleSkill={toggleSkill}
        onPickFiles={openFilePicker}
        showWorkspace={Boolean(showWorkspace && compactWorkspace)}
        projects={projects}
        projectId={projectId}
        onProjectChange={onProjectChange}
        onCreateProject={onCreateProject}
      />
      <MentionAgentPicker
        spaceAssistant={spaceAssistant}
        mentionSpaceAssistant={mentionSpaceAssistant}
        onToggleSpaceAssistant={toggleSpaceAssistant}
        employees={employees}
        mentionedAgentIds={mentionedAgentIds}
        onToggleEmployee={toggleEmployee}
      />
      {showWorkspace && !compactWorkspace && (
        <WorkspacePicker
          projects={projects}
          projectId={projectId}
          onProjectChange={onProjectChange}
          onCreateProject={onCreateProject}
        />
      )}
    </div>
  );
}

const WorkspacePicker = memo(function WorkspacePicker({
  projects,
  projectId,
  onProjectChange,
  onCreateProject,
}: {
  projects: Project[];
  projectId: string | null;
  onProjectChange?: (projectId: string | null) => void;
  onCreateProject?: () => void;
}) {
  const selected = projects.find((p) => p.id === projectId);
  const label = selected?.name ?? '默认工作区';

  return (
    <DropdownMenu>
      <DropdownMenuTrigger
        render={
          <Button
            type="button"
            variant="ghost"
            size="sm"
            aria-label={`选择工作区：${label}`}
            className={cn(
              'h-8 max-w-[180px] gap-1.5 px-2 text-xs font-normal @sm/composer:px-2.5',
              selected
                ? 'text-primary hover:text-primary'
                : 'text-muted-foreground hover:text-foreground',
            )}
          />
        }
      >
        <Folder className="size-3.5 shrink-0" />
        <span className="truncate">{label}</span>
        <ChevronDown className="size-3.5 shrink-0" />
      </DropdownMenuTrigger>
      <DropdownMenuContent
        side="top"
        align="start"
        className="max-h-72 w-56 max-w-[calc(100vw-1rem)]"
      >
        <DropdownMenuItem onClick={() => onProjectChange?.(null)}>
          <Folder className="size-4 text-muted-foreground" />
          <span className="flex-1 truncate">默认工作区</span>
          {projectId == null && <Check className="size-4 text-primary" />}
        </DropdownMenuItem>
        {projects.length > 0 && <DropdownMenuSeparator />}
        {projects.map((project) => (
          <DropdownMenuItem key={project.id} onClick={() => onProjectChange?.(project.id)}>
            <Folder className="size-4 text-[var(--nw-folder)]" />
            <span className="flex-1 truncate">{project.name}</span>
            {projectId === project.id && <Check className="size-4 text-primary" />}
          </DropdownMenuItem>
        ))}
        {onCreateProject && (
          <>
            <DropdownMenuSeparator />
            <DropdownMenuItem onClick={onCreateProject}>
              <Plus className="size-4 text-primary" />
              <span>新建项目</span>
            </DropdownMenuItem>
          </>
        )}
      </DropdownMenuContent>
    </DropdownMenu>
  );
});

/** 快捷 @ AI员工 下拉选择器：选中后在输入框内主题色内联高亮。 */
const MentionAgentPicker = memo(function MentionAgentPicker({
  spaceAssistant,
  mentionSpaceAssistant,
  onToggleSpaceAssistant,
  employees,
  mentionedAgentIds,
  onToggleEmployee,
}: {
  spaceAssistant?: MentionSpaceAssistant | null;
  mentionSpaceAssistant?: boolean;
  onToggleSpaceAssistant?: () => void;
  employees: Agent[];
  mentionedAgentIds: number[];
  onToggleEmployee: (employee: Agent) => void;
}) {
  const count = mentionedAgentIds.length + (mentionSpaceAssistant ? 1 : 0);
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
                ? 'text-primary hover:text-primary'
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
        {spaceAssistant && (
          <>
            <DropdownMenuCheckboxItem
              checked={Boolean(mentionSpaceAssistant)}
              onCheckedChange={() => onToggleSpaceAssistant?.()}
            >
              <Sparkles className="size-3.5 shrink-0 text-primary" />
              <span className="truncate">{spaceAssistant.name}</span>
              <span className="ml-auto text-[10px] text-[var(--nw-text-tertiary)]">内置</span>
            </DropdownMenuCheckboxItem>
            {employees.length > 0 && <DropdownMenuSeparator />}
          </>
        )}
        {employees.length === 0 && !spaceAssistant ? (
          <DropdownMenuItem disabled>暂无已启用的 AI员工</DropdownMenuItem>
        ) : (
          employees.map((employee) => (
            <DropdownMenuCheckboxItem
              key={employee.id}
              checked={mentionedAgentIds.includes(employee.id)}
              onCheckedChange={() => onToggleEmployee(employee)}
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
  spaceAssistant,
  mentionSpaceAssistant,
  onToggleSpaceAssistant,
  employees,
  mentionedAgentIds,
  onToggleEmployee,
  skills,
  selectedSkillIds,
  onToggleSkill,
  onPickFiles,
  showWorkspace,
  projects = [],
  projectId = null,
  onProjectChange,
  onCreateProject,
}: {
  spaceAssistant?: MentionSpaceAssistant | null;
  mentionSpaceAssistant?: boolean;
  onToggleSpaceAssistant?: () => void;
  employees: Agent[];
  mentionedAgentIds: number[];
  onToggleEmployee: (employee: Agent) => void;
  skills: SkillSummary[];
  selectedSkillIds: number[];
  onToggleSkill: (skill: SkillSummary) => void;
  onPickFiles: () => void;
  showWorkspace?: boolean;
  projects?: Project[];
  projectId?: string | null;
  onProjectChange?: (projectId: string | null) => void;
  onCreateProject?: () => void;
}) {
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
          <DropdownMenuSub>
            <DropdownMenuSubTrigger>
              <Folder className="size-4" />
              {projects.find((p) => p.id === projectId)?.name ?? '默认工作区'}
            </DropdownMenuSubTrigger>
            <DropdownMenuSubContent className="max-h-64 w-52 max-w-[calc(100vw-1rem)]">
              <DropdownMenuItem onClick={() => onProjectChange?.(null)}>
                <span className="flex-1 truncate">默认工作区</span>
                {projectId == null && <Check className="size-4 text-primary" />}
              </DropdownMenuItem>
              {projects.length > 0 && <DropdownMenuSeparator />}
              {projects.map((project) => (
                <DropdownMenuItem key={project.id} onClick={() => onProjectChange?.(project.id)}>
                  <span className="flex-1 truncate">{project.name}</span>
                  {projectId === project.id && <Check className="size-4 text-primary" />}
                </DropdownMenuItem>
              ))}
              {onCreateProject && (
                <>
                  <DropdownMenuSeparator />
                  <DropdownMenuItem onClick={onCreateProject}>
                    <Plus className="size-4 text-primary" />
                    新建项目
                  </DropdownMenuItem>
                </>
              )}
            </DropdownMenuSubContent>
          </DropdownMenuSub>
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
            {spaceAssistant && (
              <>
                <DropdownMenuCheckboxItem
                  checked={Boolean(mentionSpaceAssistant)}
                  onCheckedChange={() => onToggleSpaceAssistant?.()}
                >
                  <Sparkles className="size-3.5 shrink-0 text-primary" />
                  <span className="truncate">{spaceAssistant.name}</span>
                </DropdownMenuCheckboxItem>
                {employees.length > 0 && <DropdownMenuSeparator />}
              </>
            )}
            {employees.length === 0 && !spaceAssistant ? (
              <DropdownMenuItem disabled>暂无已启用的 AI员工</DropdownMenuItem>
            ) : (
              employees.map((employee) => (
                <DropdownMenuCheckboxItem
                  key={employee.id}
                  checked={mentionedAgentIds.includes(employee.id)}
                  onCheckedChange={() => onToggleEmployee(employee)}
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
            {skills.length === 0 ? (
              <DropdownMenuItem disabled>暂无可用技能</DropdownMenuItem>
            ) : (
              skills.map((skill) => (
                <DropdownMenuCheckboxItem
                  key={skill.id}
                  checked={selectedSkillIds.includes(skill.id)}
                  onCheckedChange={() => onToggleSkill(skill)}
                >
                  <span className="truncate">{skill.name}</span>
                </DropdownMenuCheckboxItem>
              ))
            )}
          </DropdownMenuSubContent>
        </DropdownMenuSub>
        <DropdownMenuItem onClick={pending}>
          <Plug className="size-4" />
          连接器
        </DropdownMenuItem>
        <DropdownMenuSeparator />
        <DropdownMenuCheckboxItem checked={confirmTools} onCheckedChange={toggleConfirmTools}>
          调用工具前都确认
        </DropdownMenuCheckboxItem>
      </DropdownMenuContent>
    </DropdownMenu>
  );
});
