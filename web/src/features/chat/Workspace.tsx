import { Bot, FolderOpen, LoaderCircle, RefreshCw } from 'lucide-react';
import { useCallback, useMemo, type ReactNode } from 'react';
import type { FileRef } from '@/api/chat';
import { FileTypeIcon } from '@/components/FileTypeIcon';
import { Button } from '@/components/ui/button';
import { Tooltip, TooltipContent, TooltipTrigger } from '@/components/ui/tooltip';
import {
  subagentStateTone,
  TONE_DOT_CLASS,
  type SubagentTabTarget,
  type SubagentThreadView,
} from '@/features/agent-runtime/subagentStatus';
import {
  useSectionDynamicTabs,
  WorkspaceDrawerHeader,
  WorkspacePreviewPane,
  type DrawerTabItem,
} from '@/features/agent-runtime/WorkspaceDrawerShell';
import { cn } from '@/lib/utils';

export type { SubagentTabTarget };

export type ChatWorkspaceSection = 'files' | 'subagents';

const SECTIONS = ['files', 'subagents'] as const;
const FILE_PREFIX = 'file:';
const SUBAGENT_PREFIX = 'subagent:';

type DynamicTab =
  | { kind: 'file'; key: string; file: FileRef; annotationScope?: string }
  | { kind: 'subagent'; key: string; threadId: string; title: string };

const sectionOfTab = (tab: DynamicTab): ChatWorkspaceSection =>
  tab.kind === 'subagent' ? 'subagents' : 'files';

const sectionOfKey = (key: string): ChatWorkspaceSection =>
  key === 'subagents' || key.startsWith(SUBAGENT_PREFIX) ? 'subagents' : 'files';

/** 个人对话右侧独立工作区状态：「会话文件」与「协作成员」各自维护独立的子标签记忆。 */
export function useWorkspaceTabs() {
  const base = useSectionDynamicTabs<ChatWorkspaceSection, DynamicTab>(
    SECTIONS,
    'files',
    sectionOfTab,
    sectionOfKey,
  );
  const { openRoot, openTab } = base;

  const openSubagents = useCallback(() => openRoot('subagents'), [openRoot]);

  const openPreview = useCallback(
    (file: FileRef, options?: { scope?: string }) => {
      const key = `${FILE_PREFIX}${file.artifact_id}`;
      const annotationScope = options?.scope;
      openTab({ kind: 'file', key, file, annotationScope }, (tabs) => {
        if (tabs.some((t) => t.key === key)) {
          return tabs.map((t) =>
            t.key === key && t.kind === 'file'
              ? { ...t, file, annotationScope: annotationScope ?? t.annotationScope }
              : t,
          );
        }
        const sameNameIdx = tabs.findIndex(
          (t) =>
            t.kind === 'file' &&
            t.file.filename === file.filename &&
            !file.included_in_context &&
            !t.file.included_in_context,
        );
        if (sameNameIdx !== -1) {
          return tabs.map((t, idx) =>
            idx === sameNameIdx ? { kind: 'file', key, file, annotationScope } : t,
          );
        }
        return [...tabs, { kind: 'file', key, file, annotationScope }];
      });
    },
    [openTab],
  );

  const openSubagent = useCallback(
    ({ threadId, title }: SubagentTabTarget) => {
      const key = `${SUBAGENT_PREFIX}${threadId}`;
      openTab({ kind: 'subagent', key, threadId, title }, (tabs) =>
        tabs.some((t) => t.key === key)
          ? tabs.map((t) => (t.key === key && t.kind === 'subagent' ? { ...t, title } : t))
          : [...tabs, { kind: 'subagent', key, threadId, title }],
      );
    },
    [openTab],
  );

  return useMemo(
    () => ({
      ...base,
      activeFileId: base.active.startsWith(FILE_PREFIX)
        ? base.active.slice(FILE_PREFIX.length)
        : undefined,
      activeSubagentThreadId: base.active.startsWith(SUBAGENT_PREFIX)
        ? base.active.slice(SUBAGENT_PREFIX.length)
        : undefined,
      openSubagents,
      openPreview,
      openSubagent,
      close: base.closeTab,
    }),
    [base, openSubagents, openPreview, openSubagent],
  );
}

type WorkspaceTabs = ReturnType<typeof useWorkspaceTabs>;

interface Props {
  tabs: WorkspaceTabs;
  files: ReactNode;
  subagents: ReactNode;
  renderSubagent: (threadId: string, title: string) => ReactNode;
  fileCount: number;
  subagentCount: number;
  filesRefreshing?: boolean;
  onRefreshFiles?: () => void;
  subagentsRefreshing?: boolean;
  onRefreshSubagents?: () => void;
  subagentsByThreadId: ReadonlyMap<string, SubagentThreadView>;
  latestGeneratedByName?: ReadonlyMap<string, FileRef>;
  uploadIds?: ReadonlySet<string>;
  annotationScope?: string;
  onDownload: (file: FileRef) => void;
}

const PREVIEW_SPINNER = (
  <div className="grid h-full place-items-center bg-[var(--nw-canvas-bg)]">
    <LoaderCircle className="size-6 animate-spin text-primary motion-reduce:animate-none" />
  </div>
);

/** 个人对话右侧独立工作区抽屉：复用统一标签头部与 LRU 保活文件预览容器。 */
export function Workspace({
  tabs,
  files,
  subagents,
  renderSubagent,
  fileCount,
  subagentCount,
  filesRefreshing,
  onRefreshFiles,
  subagentsRefreshing,
  onRefreshSubagents,
  subagentsByThreadId,
  latestGeneratedByName,
  uploadIds,
  annotationScope,
  onDownload,
}: Props) {
  const rootItem: DrawerTabItem =
    tabs.section === 'subagents'
      ? {
          key: 'subagents',
          label: 'AI员工',
          count: subagentCount,
          icon: <Bot className="size-3.5 shrink-0" />,
          closable: false,
        }
      : {
          key: 'files',
          label: '会话文件',
          count: fileCount,
          icon: <FolderOpen className="size-3.5 shrink-0" />,
          closable: false,
        };

  const resolveFile = (file: FileRef) =>
    !uploadIds?.has(file.artifact_id) ? (latestGeneratedByName?.get(file.filename) ?? file) : file;

  const contentByKey = new Map<string, ReactNode>([
    ['files', files],
    ['subagents', subagents],
  ]);

  const sectionDynamicItems: DrawerTabItem[] = tabs.dynamicTabs
    .filter((tab) => sectionOfTab(tab) === tabs.section)
    .map((tab) => {
      if (tab.kind === 'file') {
        const resolved = resolveFile(tab.file);
        return {
          key: tab.key,
          label: resolved.filename,
          icon: <FileTypeIcon name={resolved.filename} size={14} />,
          closable: true,
        };
      }
      const liveInfo = subagentsByThreadId.get(tab.threadId);
      const label = liveInfo?.display_name || liveInfo?.agent_name || tab.title;
      const tone = liveInfo
        ? subagentStateTone(liveInfo.latest_state, liveInfo.interrupt_kind)
        : 'muted';
      contentByKey.set(tab.key, renderSubagent(tab.threadId, label));
      return {
        key: tab.key,
        label,
        icon: <Bot className="size-3.5 shrink-0 text-primary" />,
        dotClass: TONE_DOT_CLASS[tone],
        closable: true,
      };
    });

  const openFileTabs = tabs.dynamicTabs
    .filter((tab): tab is Extract<DynamicTab, { kind: 'file' }> => tab.kind === 'file')
    .map((tab) => ({
      key: tab.key,
      file: resolveFile(tab.file),
      annotationScope: tab.annotationScope,
    }));
  const items = [rootItem, ...sectionDynamicItems];
  const activeKey = items.some((i) => i.key === tabs.active) ? tabs.active : rootItem.key;
  const activeIsOpenFileTab =
    tabs.section === 'files' && openFileTabs.some((tab) => tab.key === activeKey);
  const hasSubTabs = sectionDynamicItems.length > 0;

  const refreshBtn =
    !hasSubTabs && tabs.section === 'files' && onRefreshFiles ? (
      <Tooltip>
        <TooltipTrigger
          render={
            <Button
              type="button"
              variant="ghost"
              size="icon-xs"
              onClick={onRefreshFiles}
              aria-label="刷新文件"
              className="text-muted-foreground hover:text-foreground"
            />
          }
        >
          <RefreshCw
            className={cn('size-3.5', filesRefreshing && 'animate-spin motion-reduce:animate-none')}
          />
        </TooltipTrigger>
        <TooltipContent>刷新文件</TooltipContent>
      </Tooltip>
    ) : !hasSubTabs && tabs.section === 'subagents' && onRefreshSubagents ? (
      <Tooltip>
        <TooltipTrigger
          render={
            <Button
              type="button"
              variant="ghost"
              size="icon-xs"
              onClick={onRefreshSubagents}
              aria-label="刷新 AI员工"
              className="text-muted-foreground hover:text-foreground"
            />
          }
        >
          <RefreshCw
            className={cn(
              'size-3.5',
              subagentsRefreshing && 'animate-spin motion-reduce:animate-none',
            )}
          />
        </TooltipTrigger>
        <TooltipContent>刷新 AI员工</TooltipContent>
      </Tooltip>
    ) : undefined;

  return (
    <aside
      aria-label="对话工作区"
      data-chat-sidebar-section={tabs.section}
      className="relative flex h-full min-h-0 min-w-0 flex-col overflow-hidden border-l border-border bg-background"
    >
      <WorkspaceDrawerHeader
        rootLabel={rootItem.label}
        rootCount={rootItem.count}
        items={items}
        activeKey={activeKey}
        onSelect={tabs.setActive}
        onCloseTab={tabs.close}
        onCollapse={tabs.collapse}
        extra={refreshBtn}
        dataAttr="chat"
      />
      <div className="relative min-h-0 flex-1 overflow-hidden">
        <WorkspacePreviewPane
          tabs={openFileTabs}
          activeKey={activeKey}
          showFiles={tabs.section === 'files'}
          fallback={PREVIEW_SPINNER}
          annotationScope={annotationScope}
          onDownload={onDownload}
        />
        {!activeIsOpenFileTab && contentByKey.get(activeKey)}
      </div>
    </aside>
  );
}
