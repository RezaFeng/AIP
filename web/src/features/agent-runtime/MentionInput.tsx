import { ComposerPrimitive, useAui, useAuiState } from '@assistant-ui/react';
import { BookOpen, Bot, Check, Sparkles, User } from 'lucide-react';
import {
  useCallback,
  useEffect,
  useLayoutEffect,
  useMemo,
  useRef,
  useState,
  type KeyboardEvent,
  type SyntheticEvent,
  type UIEvent,
} from 'react';
import { createPortal } from 'react-dom';
import { toast } from 'sonner';
import type { Agent } from '@/api/agents';
import { skillDisplayName, type SkillSummary } from '@/api/extensions';
import { FileTypeIcon } from '@/components/FileTypeIcon';
import { Badge } from '@/components/ui/badge';
import { cn } from '@/lib/utils';

const POPUP_GAP = 8;
const VIEWPORT_MARGIN = 12;
const PREFERRED_MAX_HEIGHT = 280;
const MIN_PREFERRED_SPACE = 180;
const OPTION_BATCH_SIZE = 30;

interface PopupLayout {
  left: number;
  width: number;
  placement: 'above' | 'below';
  top?: number;
  bottom?: number;
  maxHeight: number;
}

type TriggerKind = 'agent' | 'skill' | 'file';

interface InlineTrigger {
  kind: TriggerKind;
  start: number;
  end: number;
  query: string;
}

const escapeRegExp = (value: string) => value.replace(/[.*+?^${}()|[\]\\]/g, '\\$&');

/**
 * 识别光标前的 `@`（AI员工/同事）、`/`（技能）或 `#`（协作群文件）联想片段：
 * - `@` 支持行首、空白或中文字符后直接输入（如 `请@调度`），排除邮箱（`a@b.com`）。
 * - `/` 仅在行首或空白后触发，避免路径（`/api/v2`）误触。
 * - `#` 仅在启用群文件时触发，排除 URL 锚点（`https://a#b`）。
 */
function detectInlineTrigger(
  text: string,
  cursor: number,
  allowFiles: boolean,
): InlineTrigger | null {
  const before = text.slice(0, cursor);
  const atMatch = /(?:^|[^a-zA-Z0-9._-])@([^\s@]*)$/.exec(before);
  if (atMatch) {
    const query = atMatch[1] ?? '';
    const start = cursor - query.length - 1;
    if (start >= 0 && text[start] === '@') {
      return { kind: 'agent', start, end: cursor, query };
    }
  }
  const slashMatch = /(?:^|\s)\/([^\s/]*)$/.exec(before);
  if (slashMatch) {
    const query = slashMatch[1] ?? '';
    const start = cursor - query.length - 1;
    if (start >= 0 && text[start] === '/') {
      return { kind: 'skill', start, end: cursor, query };
    }
  }
  if (allowFiles) {
    const hashMatch = /(?:^|[^a-zA-Z0-9._:/-])#([^\s#]*)$/.exec(before);
    if (hashMatch) {
      const query = hashMatch[1] ?? '';
      const start = cursor - query.length - 1;
      if (start >= 0 && text[start] === '#') {
        return { kind: 'file', start, end: cursor, query };
      }
    }
  }
  return null;
}

/** 在输入框文本中插入或移除 `@员工名` / `/技能名` 标记，供菜单勾选与内联高亮共用。 */
export function toggleInlineToken(text: string, token: string, enable: boolean): string {
  const pattern = new RegExp(`(^|\\s)${escapeRegExp(token)}(?=\\s|$)`, 'g');
  if (!enable) {
    return text
      .replace(pattern, '$1')
      .replace(/[ \t]{2,}/g, ' ')
      .replace(/^ /, '');
  }
  if (pattern.test(text)) return text;
  const prefix = text && !/\s$/.test(text) ? `${text} ` : text;
  return `${prefix}${token} `;
}

function skillTokens(skill: Pick<SkillSummary, 'name' | 'display_name'>): string[] {
  const disp = skill.display_name?.trim();
  const list = disp && disp !== skill.name ? [`/${disp}`, `/${skill.name}`] : [`/${skill.name}`];
  return Array.from(new Set(list));
}

/** 在输入框文本中切换 `/技能` 标记：禁用时同时移除显示名与标识两种写法，启用时优先插入显示名。 */
export function toggleInlineSkillToken(
  text: string,
  skill: Pick<SkillSummary, 'name' | 'display_name'>,
  enable: boolean,
): string {
  const tokens = skillTokens(skill);
  if (!enable) {
    let next = text;
    for (const token of tokens) {
      const pattern = new RegExp(`(^|\\s)${escapeRegExp(token)}(?=\\s|$)`, 'g');
      next = next.replace(pattern, '$1');
    }
    return next.replace(/[ \t]{2,}/g, ' ').replace(/^ /, '');
  }
  for (const token of tokens) {
    const pattern = new RegExp(`(^|\\s)${escapeRegExp(token)}(?=\\s|$)`);
    if (pattern.test(text)) return text;
  }
  const preferred = `/${skillDisplayName(skill)}`;
  const prefix = text && !/\s$/.test(text) ? `${text} ` : text;
  return `${prefix}${preferred} `;
}

export interface MentionSpaceAssistant {
  name: string;
  description?: string | null;
}

export interface MentionMember {
  id: number;
  name: string;
  department?: string | null;
}

export interface MentionFile {
  id: string;
  filename: string;
  versionNo: number;
  sourceLabel: string;
  description?: string;
}

const EMPTY_MEMBERS: MentionMember[] = [];
const EMPTY_FILES: MentionFile[] = [];
const EMPTY_IDS: number[] = [];
const EMPTY_STRING_IDS: string[] = [];

interface TokenIndex {
  regex: RegExp | null;
  assistantToken: string | null;
  agentByToken: Map<string, number>;
  memberByToken: Map<string, number>;
  skillByToken: Map<string, number>;
}

function buildTokenIndex(
  employees: Agent[],
  skills: SkillSummary[],
  members: MentionMember[],
  spaceAssistantName?: string | null,
): TokenIndex {
  const assistantToken = spaceAssistantName ? `@${spaceAssistantName}` : null;
  const agentByToken = new Map(employees.map((e) => [`@${e.name}`, e.id]));
  const memberByToken = new Map(members.map((m) => [`@${m.name}`, m.id]));
  const skillByToken = new Map<string, number>();
  for (const s of skills) {
    skillByToken.set(`/${s.name}`, s.id);
  }
  for (const s of skills) {
    const disp = s.display_name?.trim();
    if (disp && !skillByToken.has(`/${disp}`)) {
      skillByToken.set(`/${disp}`, s.id);
    }
  }
  const tokens = [
    ...(assistantToken ? [assistantToken] : []),
    ...agentByToken.keys(),
    ...memberByToken.keys(),
    ...skillByToken.keys(),
  ]
    .filter((t) => t.length > 1)
    .sort((a, b) => b.length - a.length);
  return {
    regex: tokens.length > 0 ? new RegExp(`(${tokens.map(escapeRegExp).join('|')})`, 'g') : null,
    assistantToken,
    agentByToken,
    memberByToken,
    skillByToken,
  };
}

function parseMentionReferencesWithIndex(text: string, index: TokenIndex) {
  if (!index.regex || !text || (!text.includes('@') && !text.includes('/'))) {
    return { mentionSpaceAssistant: false, mentionedIds: [], mentionedUserIds: [], skillIds: [] };
  }
  let mentionSpaceAssistant = false;
  const mentionedIds: number[] = [];
  const mentionedUserIds: number[] = [];
  const skillIds: number[] = [];
  for (const match of text.matchAll(index.regex)) {
    const token = match[0];
    if (index.assistantToken && token === index.assistantToken) {
      mentionSpaceAssistant = true;
      continue;
    }
    const agentId = index.agentByToken.get(token);
    if (agentId !== undefined && !mentionedIds.includes(agentId) && mentionedIds.length < 8) {
      mentionedIds.push(agentId);
      continue;
    }
    const memberId = index.memberByToken.get(token);
    if (memberId !== undefined && !mentionedUserIds.includes(memberId)) {
      mentionedUserIds.push(memberId);
      continue;
    }
    const skillId = index.skillByToken.get(token);
    if (skillId !== undefined && !skillIds.includes(skillId)) {
      skillIds.push(skillId);
    }
  }
  return { mentionSpaceAssistant, mentionedIds, mentionedUserIds, skillIds };
}

export function parseMentionReferences(
  text: string,
  {
    employees,
    skills,
    members = EMPTY_MEMBERS,
    spaceAssistantName,
  }: {
    employees: Agent[];
    skills: SkillSummary[];
    members?: MentionMember[];
    spaceAssistantName?: string | null;
  },
): {
  mentionSpaceAssistant: boolean;
  mentionedIds: number[];
  mentionedUserIds: number[];
  skillIds: number[];
} {
  if (!text || (!text.includes('@') && !text.includes('/'))) {
    return { mentionSpaceAssistant: false, mentionedIds: [], mentionedUserIds: [], skillIds: [] };
  }
  return parseMentionReferencesWithIndex(
    text,
    buildTokenIndex(employees, skills, members, spaceAssistantName),
  );
}

function sameIds(a: number[], b: number[]): boolean {
  return a.length === b.length && a.every((v, i) => v === b[i]);
}

interface Props {
  autoFocus: boolean;
  placeholder?: string | undefined;
  compact?: boolean | undefined;
  spaceAssistant?: MentionSpaceAssistant | null;
  mentionSpaceAssistant?: boolean;
  onMentionSpaceAssistantChange?: (mentioned: boolean) => void;
  employees: Agent[];
  mentionedAgentIds: number[];
  onMentionIdsChange: (ids: number[]) => void;
  members?: MentionMember[];
  mentionedUserIds?: number[];
  onMentionUserIdsChange?: (ids: number[]) => void;
  skills: SkillSummary[];
  selectedSkillIds: number[];
  onSkillIdsChange: (ids: number[]) => void;
  spaceFiles?: MentionFile[];
  selectedFileIds?: string[];
  onToggleSpaceFile?: (fileId: string) => void;
  initialMentionId?: number;
}

/**
 * 对话输入框：
 * - 在输入框内以主题色内联高亮已选 `@AI员工`、`@同事` 与 `/技能`，不再堆叠外置胶囊栏；
 * - 键入 `@` 自动联想 AI员工（协作群含内置群助手与同事）、键入 `#` 联想群文件、键入 `/` 自动联想技能，支持键盘 `↑`/`↓`/`Enter`/`Tab`/`Esc`。
 */
export function ComposerMentionInput({
  autoFocus,
  placeholder,
  compact = false,
  spaceAssistant = null,
  mentionSpaceAssistant = false,
  onMentionSpaceAssistantChange,
  employees,
  mentionedAgentIds,
  onMentionIdsChange,
  members = EMPTY_MEMBERS,
  mentionedUserIds = EMPTY_IDS,
  onMentionUserIdsChange,
  skills,
  selectedSkillIds,
  onSkillIdsChange,
  spaceFiles = EMPTY_FILES,
  selectedFileIds = EMPTY_STRING_IDS,
  onToggleSpaceFile,
  initialMentionId,
}: Props) {
  const aui = useAui();
  const composerText = useAuiState((s) => s.composer.text);
  const textareaRef = useRef<HTMLTextAreaElement>(null);
  const backdropRef = useRef<HTMLDivElement>(null);
  const inputWrapperRef = useRef<HTMLDivElement>(null);
  const listboxRef = useRef<HTMLDivElement>(null);
  const appliedInitialRef = useRef(false);
  const [trigger, setTrigger] = useState<InlineTrigger | null>(null);
  const [activeIndex, setActiveIndex] = useState(0);
  const [popupLayout, setPopupLayout] = useState<PopupLayout | null>(null);
  const [optionBatch, setOptionBatch] = useState({ key: '', limit: OPTION_BATCH_SIZE });

  // URL ?mention=<id> 进入时直接往输入框写入 `@AI员工 `
  useEffect(() => {
    if (appliedInitialRef.current || !initialMentionId || employees.length === 0) return;
    const target = employees.find((e) => e.id === initialMentionId);
    if (!target) return;
    appliedInitialRef.current = true;
    const current = aui.composer().getState().text;
    const next = toggleInlineToken(current, `@${target.name}`, true);
    if (next !== current) aui.composer().setText(next);
  }, [aui, employees, initialMentionId]);

  const tokenIndex = useMemo(
    () => buildTokenIndex(employees, skills, members, spaceAssistant?.name),
    [employees, skills, members, spaceAssistant?.name],
  );
  const tokenRegex = tokenIndex.regex;

  // 文本内容变化时反向同步 mentionSpaceAssistant、mentionedAgentIds、mentionedUserIds 与 selectedSkillIds
  useEffect(() => {
    const {
      mentionSpaceAssistant: nextAssistant,
      mentionedIds,
      mentionedUserIds: nextUserIds,
      skillIds,
    } = parseMentionReferencesWithIndex(composerText, tokenIndex);
    if (onMentionSpaceAssistantChange && nextAssistant !== Boolean(mentionSpaceAssistant)) {
      onMentionSpaceAssistantChange(nextAssistant);
    }
    if (!sameIds(mentionedIds, mentionedAgentIds)) onMentionIdsChange(mentionedIds);
    if (onMentionUserIdsChange && !sameIds(nextUserIds, mentionedUserIds)) {
      onMentionUserIdsChange(nextUserIds);
    }
    if (!sameIds(skillIds, selectedSkillIds)) onSkillIdsChange(skillIds);
  }, [
    composerText,
    tokenIndex,
    mentionSpaceAssistant,
    mentionedAgentIds,
    mentionedUserIds,
    selectedSkillIds,
    onMentionSpaceAssistantChange,
    onMentionIdsChange,
    onMentionUserIdsChange,
    onSkillIdsChange,
  ]);
  const segments = useMemo(() => {
    if (!composerText) return [];
    if (!tokenRegex) return [{ text: composerText, highlighted: false }];
    const parts: { text: string; highlighted: boolean }[] = [];
    let lastIndex = 0;
    for (const match of composerText.matchAll(tokenRegex)) {
      const idx = match.index ?? 0;
      if (idx > lastIndex) {
        parts.push({ text: composerText.slice(lastIndex, idx), highlighted: false });
      }
      parts.push({ text: match[0], highlighted: true });
      lastIndex = idx + match[0].length;
    }
    if (lastIndex < composerText.length) {
      parts.push({ text: composerText.slice(lastIndex), highlighted: false });
    }
    return parts;
  }, [composerText, tokenRegex]);

  const query = (trigger?.query ?? '').trim().toLowerCase();
  const options = useMemo(() => {
    if (!trigger) return [];
    if (trigger.kind === 'agent') {
      const assistantMatches =
        spaceAssistant &&
        (!query ||
          spaceAssistant.name.toLowerCase().includes(query) ||
          (spaceAssistant.description ?? '').toLowerCase().includes(query));
      const agentList = query
        ? employees.filter(
            (a) =>
              a.name.toLowerCase().includes(query) ||
              (a.description ?? '').toLowerCase().includes(query),
          )
        : employees;
      const memberList = query
        ? members.filter(
            (m) =>
              m.name.toLowerCase().includes(query) ||
              (m.department ?? '').toLowerCase().includes(query),
          )
        : members;
      return [
        ...(assistantMatches
          ? [
              {
                kind: 'space_assistant' as const,
                id: 0,
                name: spaceAssistant.name,
                description: spaceAssistant.description ?? '协作空间内置群助手',
                token: `@${spaceAssistant.name}`,
                selected: Boolean(mentionSpaceAssistant),
              },
            ]
          : []),
        ...agentList.map((a) => ({
          kind: 'agent' as const,
          id: a.id,
          name: a.name,
          description: a.description ?? undefined,
          token: `@${a.name}`,
          selected: mentionedAgentIds.includes(a.id),
        })),
        ...memberList.map((m) => ({
          kind: 'member' as const,
          id: m.id,
          name: m.name,
          description: m.department ?? undefined,
          token: `@${m.name}`,
          selected: mentionedUserIds.includes(m.id),
        })),
      ];
    }
    if (trigger.kind === 'file') {
      const list = query
        ? spaceFiles.filter(
            (f) =>
              f.filename.toLowerCase().includes(query) ||
              f.sourceLabel.toLowerCase().includes(query) ||
              (f.description ?? '').toLowerCase().includes(query),
          )
        : spaceFiles;
      return list.map((f) => ({
        kind: 'file' as const,
        id: f.id,
        name: f.filename,
        versionNo: f.versionNo,
        sourceLabel: f.sourceLabel,
        description: f.description,
        token: '',
        selected: selectedFileIds.includes(f.id),
      }));
    }
    const list = query
      ? skills.filter(
          (s) =>
            s.name.toLowerCase().includes(query) ||
            (s.display_name ?? '').toLowerCase().includes(query) ||
            (s.description ?? '').toLowerCase().includes(query),
        )
      : skills;
    return list.map((s) => {
      const label = skillDisplayName(s);
      const disp = s.display_name?.trim();
      return {
        kind: 'skill' as const,
        id: s.id,
        name: label,
        secondaryId: disp && disp !== s.name ? s.name : undefined,
        description: s.description ?? undefined,
        token: `/${label}`,
        selected: selectedSkillIds.includes(s.id),
      };
    });
  }, [
    employees,
    members,
    mentionSpaceAssistant,
    mentionedAgentIds,
    mentionedUserIds,
    query,
    selectedFileIds,
    selectedSkillIds,
    skills,
    spaceAssistant,
    spaceFiles,
    trigger,
  ]);

  const safeIndex = options.length > 0 ? Math.min(activeIndex, options.length - 1) : 0;
  const open = trigger !== null;
  const allowFiles = Boolean(onToggleSpaceFile);
  const batchKey = trigger ? `${trigger.kind}:${query}` : '';
  const baseLimit = optionBatch.key === batchKey ? optionBatch.limit : OPTION_BATCH_SIZE;
  const visibleLimit = Math.min(options.length, Math.max(baseLimit, safeIndex + 10));
  const visibleOptions = options.slice(0, visibleLimit);
  const hasMoreOptions = visibleOptions.length < options.length;

  const handleListboxScroll = useCallback(
    (event: UIEvent<HTMLUListElement>) => {
      if (!hasMoreOptions) return;
      const el = event.currentTarget;
      if (el.scrollHeight - el.scrollTop - el.clientHeight < 120) {
        setOptionBatch({
          key: batchKey,
          limit: Math.min(options.length, visibleLimit + OPTION_BATCH_SIZE),
        });
      }
    },
    [batchKey, hasMoreOptions, options.length, visibleLimit],
  );

  useLayoutEffect(() => {
    if (!open || typeof document === 'undefined') {
      return;
    }

    const getAnchor = () =>
      textareaRef.current?.closest<HTMLElement>('[data-slot="aui_composer-shell"]') ??
      inputWrapperRef.current;

    const updatePopupLayout = () => {
      const anchorEl = getAnchor();
      if (!anchorEl) return;
      const rect = anchorEl.getBoundingClientRect();
      const viewportH = window.visualViewport?.height ?? window.innerHeight;
      const viewportW = window.visualViewport?.width ?? window.innerWidth;
      const spaceAbove = Math.max(0, rect.top - VIEWPORT_MARGIN - POPUP_GAP);
      const spaceBelow = Math.max(0, viewportH - rect.bottom - VIEWPORT_MARGIN - POPUP_GAP);
      const placement: 'above' | 'below' = !compact
        ? spaceBelow >= MIN_PREFERRED_SPACE || spaceBelow >= spaceAbove
          ? 'below'
          : 'above'
        : spaceAbove >= MIN_PREFERRED_SPACE || spaceAbove >= spaceBelow
          ? 'above'
          : 'below';
      const available = placement === 'below' ? spaceBelow : spaceAbove;
      const maxHeight = Math.max(120, Math.min(PREFERRED_MAX_HEIGHT, Math.floor(available)));
      const left = Math.max(VIEWPORT_MARGIN, rect.left);
      const width = Math.max(200, Math.min(rect.width, viewportW - left - VIEWPORT_MARGIN));
      setPopupLayout({
        left,
        width,
        placement,
        ...(placement === 'below'
          ? { top: rect.bottom + POPUP_GAP }
          : { bottom: viewportH - rect.top + POPUP_GAP }),
        maxHeight,
      });
    };

    updatePopupLayout();

    const anchorEl = getAnchor();
    const observer =
      typeof ResizeObserver !== 'undefined' && anchorEl
        ? new ResizeObserver(updatePopupLayout)
        : null;
    if (observer && anchorEl) observer.observe(anchorEl);

    window.addEventListener('resize', updatePopupLayout);
    window.addEventListener('scroll', updatePopupLayout, true);
    const vv = window.visualViewport;
    vv?.addEventListener('resize', updatePopupLayout);
    vv?.addEventListener('scroll', updatePopupLayout);

    return () => {
      observer?.disconnect();
      window.removeEventListener('resize', updatePopupLayout);
      window.removeEventListener('scroll', updatePopupLayout, true);
      vv?.removeEventListener('resize', updatePopupLayout);
      vv?.removeEventListener('scroll', updatePopupLayout);
    };
  }, [open, compact, composerText, options.length]);

  useEffect(() => {
    if (!open) return;
    listboxRef.current
      ?.querySelector<HTMLElement>('[data-active-option="true"]')
      ?.scrollIntoView({ block: 'nearest' });
  }, [open, safeIndex]);

  const syncTrigger = useCallback(
    (el: HTMLTextAreaElement) => {
      const cursor = el.selectionStart ?? el.value.length;
      const next = detectInlineTrigger(el.value, cursor, allowFiles);
      setTrigger((prev) => {
        if (prev === next) return prev;
        if (
          prev &&
          next &&
          prev.kind === next.kind &&
          prev.start === next.start &&
          prev.end === next.end &&
          prev.query === next.query
        ) {
          return prev;
        }
        return next;
      });
      if (!next) setActiveIndex(0);
    },
    [allowFiles],
  );

  const handleCursorEvent = useCallback(
    (event: SyntheticEvent<HTMLTextAreaElement>) => {
      syncTrigger(event.currentTarget);
    },
    [syncTrigger],
  );

  const handleScroll = useCallback((event: UIEvent<HTMLTextAreaElement>) => {
    if (backdropRef.current) {
      backdropRef.current.scrollTop = event.currentTarget.scrollTop;
    }
  }, []);

  const selectOption = useCallback(
    (option: (typeof options)[number]) => {
      if (!trigger) return;
      if (option.kind === 'file') {
        const el = textareaRef.current;
        const currentText = el?.value ?? aui.composer().getState().text;
        const nextText = `${currentText.slice(0, trigger.start)}${currentText.slice(trigger.end)}`;
        const nextCaret = trigger.start;
        aui.composer().setText(nextText);
        onToggleSpaceFile?.(option.id);
        setTrigger(null);
        setActiveIndex(0);
        requestAnimationFrame(() => {
          const target = textareaRef.current;
          if (!target) return;
          target.focus();
          target.setSelectionRange(nextCaret, nextCaret);
        });
        return;
      }
      if (
        option.kind === 'agent' &&
        !mentionedAgentIds.includes(option.id) &&
        mentionedAgentIds.length >= 8
      ) {
        toast.warning('单轮最多 @ 指定 8 位 AI员工');
        setTrigger(null);
        return;
      }
      const el = textareaRef.current;
      const currentText = el?.value ?? aui.composer().getState().text;
      const insert = `${option.token} `;
      const nextText = `${currentText.slice(0, trigger.start)}${insert}${currentText.slice(trigger.end)}`;
      const nextCaret = trigger.start + insert.length;

      aui.composer().setText(nextText);
      setTrigger(null);
      setActiveIndex(0);

      requestAnimationFrame(() => {
        const target = textareaRef.current;
        if (!target) return;
        target.focus();
        target.setSelectionRange(nextCaret, nextCaret);
      });
    },
    [aui, mentionedAgentIds, onToggleSpaceFile, trigger],
  );

  const handleKeyDown = useCallback(
    (event: KeyboardEvent<HTMLTextAreaElement>) => {
      if (!open || event.nativeEvent.isComposing) return;
      if (event.key === 'Escape') {
        event.preventDefault();
        setTrigger(null);
        return;
      }
      if (options.length === 0) return;
      if (event.key === 'ArrowDown') {
        event.preventDefault();
        setActiveIndex((prev) => (prev + 1) % options.length);
        return;
      }
      if (event.key === 'ArrowUp') {
        event.preventDefault();
        setActiveIndex((prev) => (prev - 1 + options.length) % options.length);
        return;
      }
      if ((event.key === 'Enter' || event.key === 'Tab') && !event.shiftKey) {
        const chosen = options[safeIndex];
        if (chosen) {
          event.preventDefault();
          selectOption(chosen);
        }
      }
    },
    [open, options, safeIndex, selectOption],
  );

  return (
    <>
      {open &&
        popupLayout &&
        typeof document !== 'undefined' &&
        createPortal(
          <div
            ref={listboxRef}
            tabIndex={-1}
            role="listbox"
            aria-label={
              trigger.kind === 'agent'
                ? '选择 AI员工'
                : trigger.kind === 'file'
                  ? '选择群文件'
                  : '选择技能'
            }
            data-placement={popupLayout.placement}
            style={{
              left: popupLayout.left,
              width: popupLayout.width,
              ...(popupLayout.placement === 'below'
                ? { top: popupLayout.top }
                : { bottom: popupLayout.bottom }),
            }}
            onBlur={(event) => {
              const next = event.relatedTarget as Node | null;
              if (!listboxRef.current?.contains(next) && next !== textareaRef.current) {
                setTrigger(null);
              }
            }}
            className="fixed z-50 overflow-hidden rounded-lg border border-border bg-popover text-popover-foreground shadow-md outline-none"
          >
            {options.length === 0 ? (
              <div className="px-3 py-3 text-center text-xs text-muted-foreground">
                {trigger.kind === 'agent'
                  ? employees.length === 0 && !spaceAssistant
                    ? '暂无已启用的 AI员工'
                    : '未找到匹配的 AI员工'
                  : trigger.kind === 'file'
                    ? spaceFiles.length === 0
                      ? '暂无群文件'
                      : '未找到匹配的群文件'
                    : skills.length === 0
                      ? '暂无可用技能'
                      : '未找到匹配的技能'}
              </div>
            ) : (
              <ul
                className="overflow-y-auto p-1"
                style={{ maxHeight: popupLayout.maxHeight }}
                onScroll={handleListboxScroll}
              >
                {visibleOptions.map((option, index) => {
                  const active = index === safeIndex;
                  return (
                    <li key={`${option.kind}-${option.id}`}>
                      <button
                        type="button"
                        role="option"
                        aria-selected={option.selected}
                        data-active-option={active ? 'true' : undefined}
                        onMouseDown={(event) => {
                          event.preventDefault();
                          selectOption(option);
                        }}
                        onMouseEnter={() => setActiveIndex(index)}
                        className={cn(
                          'flex w-full cursor-pointer items-center gap-2.5 rounded-md px-2.5 py-2 text-left text-sm transition-colors',
                          active
                            ? 'bg-accent text-accent-foreground'
                            : 'text-foreground hover:bg-accent/60',
                        )}
                      >
                        <span
                          className={cn(
                            'inline-flex size-7 shrink-0 items-center justify-center rounded-md',
                            option.kind === 'file'
                              ? 'bg-muted'
                              : 'bg-[var(--nw-primary-subtle)] text-primary',
                          )}
                        >
                          {option.kind === 'space_assistant' ? (
                            <Sparkles className="size-4" />
                          ) : option.kind === 'agent' ? (
                            <Bot className="size-4" />
                          ) : option.kind === 'member' ? (
                            <User className="size-4" />
                          ) : option.kind === 'file' ? (
                            <FileTypeIcon name={option.name} size={16} />
                          ) : (
                            <BookOpen className="size-4" />
                          )}
                        </span>
                        <span className="flex min-w-0 flex-1 flex-col">
                          <span className="flex items-center gap-1.5">
                            <span className="min-w-0 truncate font-medium">{option.name}</span>
                            {option.kind === 'skill' && option.secondaryId && (
                              <span className="shrink-0 font-mono text-[11px] text-muted-foreground">
                                {option.secondaryId}
                              </span>
                            )}
                            {option.kind === 'space_assistant' && (
                              <Badge
                                variant="outline"
                                className="h-4 shrink-0 border-[var(--nw-primary-border)] bg-[var(--nw-primary-subtle)] px-1.5 text-[10px] font-normal text-[var(--nw-type-accent)]"
                              >
                                内置
                              </Badge>
                            )}
                            {option.kind === 'file' && (
                              <Badge
                                variant="outline"
                                className="h-4 shrink-0 bg-muted px-1.5 text-[10px] font-normal text-muted-foreground"
                              >
                                v{option.versionNo}
                              </Badge>
                            )}
                          </span>
                          {option.kind === 'file' ? (
                            <span className="truncate text-xs text-muted-foreground">
                              {option.sourceLabel}
                              {option.description ? ` · ${option.description}` : ''}
                            </span>
                          ) : (
                            option.description && (
                              <span className="truncate text-xs text-muted-foreground">
                                {option.description}
                              </span>
                            )
                          )}
                        </span>
                        {option.kind === 'file' && option.selected && (
                          <Check className="size-4 shrink-0 text-primary" />
                        )}
                      </button>
                    </li>
                  );
                })}
                {hasMoreOptions && (
                  <li
                    aria-hidden="true"
                    className="px-2.5 py-1.5 text-center text-[11px] text-muted-foreground"
                  >
                    已显示 {visibleOptions.length} / {options.length}，向下滚动或输入关键词筛选
                  </li>
                )}
              </ul>
            )}
          </div>,
          document.body,
        )}

      <div ref={inputWrapperRef} className="relative w-full">
        <div
          ref={backdropRef}
          aria-hidden="true"
          data-slot="composer-highlight-backdrop"
          className="pointer-events-none absolute inset-0 overflow-hidden text-sm leading-6 break-words whitespace-pre-wrap"
        >
          {segments.map((seg, index) =>
            seg.highlighted ? (
              <span key={index} data-inline-token="true" className="text-primary">
                {seg.text}
              </span>
            ) : (
              <span key={index} className="text-foreground">
                {seg.text}
              </span>
            ),
          )}
          {composerText.endsWith('\n') && <br />}
        </div>

        <ComposerPrimitive.Input
          ref={textareaRef}
          placeholder={placeholder ?? '输入消息...'}
          className={cn(
            'aui-composer-input relative z-10 block max-h-[220px] w-full resize-none bg-transparent text-sm leading-6 text-transparent caret-primary outline-none selection:bg-primary/20 placeholder:text-muted-foreground',
            compact ? 'min-h-6' : 'min-h-[68px] @sm/composer:min-h-[84px]',
          )}
          minRows={compact ? 1 : 3}
          rows={compact ? 1 : 3}
          maxRows={9}
          autoFocus={autoFocus}
          enterKeyHint="send"
          aria-label="输入消息"
          onChange={handleCursorEvent}
          onSelect={handleCursorEvent}
          onClick={handleCursorEvent}
          onKeyUp={handleCursorEvent}
          onKeyDown={handleKeyDown}
          onScroll={handleScroll}
          onBlur={(event) => {
            if (!listboxRef.current?.contains(event.relatedTarget as Node | null)) {
              setTrigger(null);
            }
          }}
        />
      </div>
    </>
  );
}
