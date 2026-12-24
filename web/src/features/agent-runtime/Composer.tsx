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
import { memo, useCallback, useRef, useState, type ChangeEvent, type UIEvent } from 'react';
import { toast } from 'sonner';
import type { Agent } from '@/api/agents';
import { skillDisplayName, type SkillSummary } from '@/api/extensions';
import type { Project } from '@/api/projects';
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
import { useUiStore } from '@/layouts/uiStore';
import { cn } from '@/lib/utils';
import {
  toggleInlineSkillToken,
  toggleInlineToken,
  type MentionSpaceAssistant,
} from './MentionInput';
import { filterUploadFiles, useUploadLimits } from './uploadLimits';

/** 共用的输入框附件选择 hook，供主对话与子智能体标签页复用。 */
export function useComposerFilePicker() {
  const aui = useAui();
  const attachmentCount = useAuiState((s) => s.composer.attachments.length);
  const { uploadMaxBytes, imageUploadMaxBytes, maxFiles } = useUploadLimits();
  const pickerRef = useRef<HTMLInputElement>(null);

  const onChange = useCallback(
    (event: ChangeEvent<HTMLInputElement>) => {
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
    },
    [aui, attachmentCount, imageUploadMaxBytes, maxFiles, uploadMaxBytes],
  );

  return {
    pickerRef,
    openPicker: useCallback(() => pickerRef.current?.click(), []),
    inputProps: { ref: pickerRef, type: 'file' as const, multiple: true, hidden: true, onChange },
  };
}

const MENU_BATCH_SIZE = 30;

function useScrollBatch(total: number) {
  const [limit, setLimit] = useState(MENU_BATCH_SIZE);
  const clamped = Math.min(total, limit);
  const hasMore = clamped < total;
  const reset = useCallback(() => setLimit(MENU_BATCH_SIZE), []);
  const handleScroll = useCallback(
    (event: UIEvent<HTMLDivElement>) => {
      if (!hasMore) return;
      const el = event.currentTarget;
      if (el.scrollHeight - el.scrollTop - el.clientHeight < 120) {
        setLimit((prev) => Math.min(total, prev + MENU_BATCH_SIZE));
      }
    },
    [hasMore, total],
  );
  return { limit: clamped, hasMore, reset, handleScroll };
}

/** 输入框左侧通用操作区：+ 菜单、@ AI员工 选择器与基于 CSS 容器查询的工作区按钮。 */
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
  const filePicker = useComposerFilePicker();

  const toggleSpaceAssistant = useCallback(() => {
    if (!spaceAssistant) return;
    const next = toggleInlineToken(
      aui.composer().getState().text,
      `@${spaceAssistant.name}`,
      !mentionSpaceAssistant,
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
      const next = toggleInlineSkillToken(aui.composer().getState().text, skill, !active);
      aui.composer().setText(next);
    },
    [aui, selectedSkillIds],
  );

  return (
    <div className="flex shrink-0 items-center gap-1.5">
      <input {...filePicker.inputProps} />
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
        onPickFiles={filePicker.openPicker}
        showWorkspace={showWorkspace}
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
      {showWorkspace && (
        <div className="hidden @[480px]/composer:inline-flex">
          <WorkspacePicker
            projects={projects}
            projectId={projectId}
            onProjectChange={onProjectChange}
            onCreateProject={onCreateProject}
          />
        </div>
      )}
    </div>
  );
}

function WorkspaceMenuItems({
  projects,
  projectId,
  onProjectChange,
  onCreateProject,
  withIcons = false,
}: {
  projects: Project[];
  projectId: string | null;
  onProjectChange?: (projectId: string | null) => void;
  onCreateProject?: () => void;
  withIcons?: boolean;
}) {
  return (
    <>
      <DropdownMenuItem onClick={() => onProjectChange?.(null)}>
        {withIcons && <Folder className="size-4 text-muted-foreground" />}
        <span className="flex-1 truncate">默认工作区</span>
        {projectId == null && <Check className="size-4 text-primary" />}
      </DropdownMenuItem>
      {projects.length > 0 && <DropdownMenuSeparator />}
      {projects.map((project) => (
        <DropdownMenuItem key={project.id} onClick={() => onProjectChange?.(project.id)}>
          {withIcons && <Folder className="size-4 text-[var(--nw-folder)]" />}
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
    </>
  );
}

function AgentMenuItems({
  spaceAssistant,
  mentionSpaceAssistant,
  onToggleSpaceAssistant,
  employees,
  mentionedAgentIds,
  onToggleEmployee,
  showBuiltinBadge = false,
}: {
  spaceAssistant?: MentionSpaceAssistant | null;
  mentionSpaceAssistant?: boolean;
  onToggleSpaceAssistant?: () => void;
  employees: Agent[];
  mentionedAgentIds: number[];
  onToggleEmployee: (employee: Agent) => void;
  showBuiltinBadge?: boolean;
}) {
  return (
    <>
      {spaceAssistant && (
        <>
          <DropdownMenuCheckboxItem
            checked={Boolean(mentionSpaceAssistant)}
            onCheckedChange={() => onToggleSpaceAssistant?.()}
          >
            <Sparkles className="size-3.5 shrink-0 text-primary" />
            <span className="truncate">{spaceAssistant.name}</span>
            {showBuiltinBadge && (
              <span className="ml-auto text-[10px] text-[var(--nw-text-tertiary)]">内置</span>
            )}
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
    </>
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
        <WorkspaceMenuItems
          projects={projects}
          projectId={projectId}
          onProjectChange={onProjectChange}
          onCreateProject={onCreateProject}
          withIcons
        />
      </DropdownMenuContent>
    </DropdownMenu>
  );
});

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
  const employeeBatch = useScrollBatch(employees.length);
  const visibleEmployees = employees.slice(0, employeeBatch.limit);
  return (
    <DropdownMenu
      onOpenChange={(open) => {
        if (!open) employeeBatch.reset();
      }}
    >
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
        onScroll={employeeBatch.handleScroll}
        className="max-h-72 w-56 max-w-[calc(100vw-1rem)]"
      >
        <AgentMenuItems
          spaceAssistant={spaceAssistant}
          mentionSpaceAssistant={mentionSpaceAssistant}
          onToggleSpaceAssistant={onToggleSpaceAssistant}
          employees={visibleEmployees}
          mentionedAgentIds={mentionedAgentIds}
          onToggleEmployee={onToggleEmployee}
          showBuiltinBadge
        />
        {employeeBatch.hasMore && (
          <DropdownMenuItem disabled className="justify-center text-xs text-muted-foreground">
            已显示 {visibleEmployees.length} / {employees.length}，向下滚动加载更多
          </DropdownMenuItem>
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
  const employeeBatch = useScrollBatch(employees.length);
  const skillBatch = useScrollBatch(skills.length);
  const visibleEmployees = employees.slice(0, employeeBatch.limit);
  const visibleSkills = skills.slice(0, skillBatch.limit);
  const pending = () => toast.info('暂未开放');

  return (
    <DropdownMenu
      onOpenChange={(open) => {
        if (!open) {
          employeeBatch.reset();
          skillBatch.reset();
        }
      }}
    >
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
          <div className="@[480px]/composer:hidden">
            <DropdownMenuSub>
              <DropdownMenuSubTrigger>
                <Folder className="size-4" />
                {projects.find((p) => p.id === projectId)?.name ?? '默认工作区'}
              </DropdownMenuSubTrigger>
              <DropdownMenuSubContent className="max-h-64 w-52 max-w-[calc(100vw-1rem)]">
                <WorkspaceMenuItems
                  projects={projects}
                  projectId={projectId}
                  onProjectChange={onProjectChange}
                  onCreateProject={onCreateProject}
                />
              </DropdownMenuSubContent>
            </DropdownMenuSub>
          </div>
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
        <DropdownMenuSub
          onOpenChange={(open) => {
            if (!open) employeeBatch.reset();
          }}
        >
          <DropdownMenuSubTrigger>
            <Bot className="size-4" />
            AI员工
          </DropdownMenuSubTrigger>
          <DropdownMenuSubContent
            onScroll={employeeBatch.handleScroll}
            className="max-h-64 w-48 max-w-[calc(100vw-1rem)]"
          >
            <AgentMenuItems
              spaceAssistant={spaceAssistant}
              mentionSpaceAssistant={mentionSpaceAssistant}
              onToggleSpaceAssistant={onToggleSpaceAssistant}
              employees={visibleEmployees}
              mentionedAgentIds={mentionedAgentIds}
              onToggleEmployee={onToggleEmployee}
            />
            {employeeBatch.hasMore && (
              <DropdownMenuItem disabled className="justify-center text-xs text-muted-foreground">
                已显示 {visibleEmployees.length} / {employees.length}，向下滚动
              </DropdownMenuItem>
            )}
          </DropdownMenuSubContent>
        </DropdownMenuSub>
        <DropdownMenuSub
          onOpenChange={(open) => {
            if (!open) skillBatch.reset();
          }}
        >
          <DropdownMenuSubTrigger>
            <BookOpen className="size-4" />
            技能{selectedSkillIds.length > 0 ? `（${selectedSkillIds.length}）` : ''}
          </DropdownMenuSubTrigger>
          <DropdownMenuSubContent
            onScroll={skillBatch.handleScroll}
            className="max-h-64 w-56 max-w-[calc(100vw-1rem)]"
          >
            {skills.length === 0 ? (
              <DropdownMenuItem disabled>暂无可用技能</DropdownMenuItem>
            ) : (
              <>
                {visibleSkills.map((skill) => (
                  <DropdownMenuCheckboxItem
                    key={skill.id}
                    checked={selectedSkillIds.includes(skill.id)}
                    onCheckedChange={() => onToggleSkill(skill)}
                  >
                    <span className="truncate" title={skill.name}>
                      {skillDisplayName(skill)}
                    </span>
                  </DropdownMenuCheckboxItem>
                ))}
                {skillBatch.hasMore && (
                  <DropdownMenuItem
                    disabled
                    className="justify-center text-xs text-muted-foreground"
                  >
                    已显示 {visibleSkills.length} / {skills.length}，向下滚动
                  </DropdownMenuItem>
                )}
              </>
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
