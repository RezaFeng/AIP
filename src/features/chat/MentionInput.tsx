import { ComposerPrimitive, useAui } from '@assistant-ui/react';
import { Bot } from 'lucide-react';
import {
  useCallback,
  useMemo,
  useRef,
  useState,
  type KeyboardEvent,
  type SyntheticEvent,
} from 'react';
import type { Agent } from '@/api/agents';
import { Badge } from '@/components/ui/badge';
import { cn } from '@/lib/utils';

interface MentionTrigger {
  start: number;
  end: number;
  query: string;
}

/**
 * 识别光标前的 `@` 联想片段：支持行首、空白后以及中文字符后直接输入 `@`（如 `请@调度`），
 * 排除邮箱等英文/数字紧邻 `@` 的场景（如 `user@example.com`）。
 */
function detectMentionTrigger(text: string, cursor: number): MentionTrigger | null {
  const before = text.slice(0, cursor);
  const match = /(?:^|[^a-zA-Z0-9._-])@([^\s@]*)$/.exec(before);
  if (!match) return null;
  const query = match[1] ?? '';
  const start = cursor - query.length - 1;
  if (start < 0 || text[start] !== '@') return null;
  return { start, end: cursor, query };
}

interface Props {
  autoFocus: boolean;
  placeholder?: string | undefined;
  employees: Agent[];
  mentionedAgentIds: number[];
  onAddMention: (agentId: number) => void;
}

/** 支持输入 `@` 自动联想并键盘选择 AI员工 的对话输入框。 */
export function ComposerMentionInput({
  autoFocus,
  placeholder,
  employees,
  mentionedAgentIds,
  onAddMention,
}: Props) {
  const aui = useAui();
  const textareaRef = useRef<HTMLTextAreaElement>(null);
  const [trigger, setTrigger] = useState<MentionTrigger | null>(null);
  const [activeIndex, setActiveIndex] = useState(0);

  const query = (trigger?.query ?? '').trim().toLowerCase();
  const filtered = useMemo(() => {
    if (!query) return employees;
    return employees.filter(
      (agent) =>
        agent.name.toLowerCase().includes(query) ||
        (agent.description ?? '').toLowerCase().includes(query),
    );
  }, [employees, query]);

  const safeIndex = filtered.length > 0 ? Math.min(activeIndex, filtered.length - 1) : 0;
  const open = trigger !== null;

  const syncTrigger = useCallback((el: HTMLTextAreaElement) => {
    const cursor = el.selectionStart ?? el.value.length;
    const next = detectMentionTrigger(el.value, cursor);
    setTrigger(next);
    if (!next) setActiveIndex(0);
  }, []);

  const handleCursorEvent = useCallback(
    (event: SyntheticEvent<HTMLTextAreaElement>) => {
      syncTrigger(event.currentTarget);
    },
    [syncTrigger],
  );

  const selectEmployee = useCallback(
    (employee: Agent) => {
      if (!trigger) return;
      const el = textareaRef.current;
      const currentText = el?.value ?? aui.composer().getState().text;
      const token = `@${employee.name} `;
      const nextText = `${currentText.slice(0, trigger.start)}${token}${currentText.slice(trigger.end)}`;
      const nextCaret = trigger.start + token.length;

      onAddMention(employee.id);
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
    [aui, onAddMention, trigger],
  );

  const handleKeyDown = useCallback(
    (event: KeyboardEvent<HTMLTextAreaElement>) => {
      if (!open || event.nativeEvent.isComposing) return;
      if (event.key === 'Escape') {
        event.preventDefault();
        setTrigger(null);
        return;
      }
      if (filtered.length === 0) return;
      if (event.key === 'ArrowDown') {
        event.preventDefault();
        setActiveIndex((prev) => (prev + 1) % filtered.length);
        return;
      }
      if (event.key === 'ArrowUp') {
        event.preventDefault();
        setActiveIndex((prev) => (prev - 1 + filtered.length) % filtered.length);
        return;
      }
      if ((event.key === 'Enter' || event.key === 'Tab') && !event.shiftKey) {
        const chosen = filtered[safeIndex];
        if (chosen) {
          event.preventDefault();
          selectEmployee(chosen);
        }
      }
    },
    [filtered, open, safeIndex, selectEmployee],
  );

  return (
    <>
      {open && (
        <div
          role="listbox"
          aria-label="选择要协作的 AI员工"
          className="absolute inset-x-0 bottom-full z-30 mb-2 overflow-hidden rounded-lg border border-border bg-popover text-popover-foreground shadow-md"
        >
          <div className="flex items-center justify-between border-b border-border px-3 py-2 text-xs text-muted-foreground">
            <span>选择要协作的 AI员工</span>
            <span className="hidden sm:inline">↑↓ 选择 · Enter 确认 · Esc 关闭</span>
          </div>
          {filtered.length === 0 ? (
            <div className="px-3 py-4 text-center text-xs text-muted-foreground">
              {employees.length === 0
                ? '暂无已启用的 AI员工，可在「拓展 · AI员工」中创建'
                : '未找到匹配的 AI员工'}
            </div>
          ) : (
            <ul className="max-h-60 overflow-y-auto p-1">
              {filtered.map((employee, index) => {
                const active = index === safeIndex;
                const chosen = mentionedAgentIds.includes(employee.id);
                return (
                  <li key={employee.id}>
                    <button
                      type="button"
                      role="option"
                      aria-selected={chosen}
                      onMouseDown={(event) => {
                        event.preventDefault();
                        selectEmployee(employee);
                      }}
                      onMouseEnter={() => setActiveIndex(index)}
                      className={cn(
                        'flex w-full cursor-pointer items-center gap-2.5 rounded-md px-2.5 py-2 text-left text-sm transition-colors',
                        active
                          ? 'bg-accent text-accent-foreground'
                          : 'text-foreground hover:bg-accent/60',
                      )}
                    >
                      <span className="inline-flex size-7 shrink-0 items-center justify-center rounded-md bg-[var(--nw-primary-subtle)] text-primary">
                        <Bot className="size-4" />
                      </span>
                      <span className="flex min-w-0 flex-1 flex-col">
                        <span className="truncate font-medium">{employee.name}</span>
                        {employee.description && (
                          <span className="truncate text-xs text-muted-foreground">
                            {employee.description}
                          </span>
                        )}
                      </span>
                      {chosen && (
                        <Badge
                          variant="outline"
                          className="shrink-0 border-[var(--nw-primary-border)] bg-[var(--nw-primary-subtle)] text-xs font-normal text-primary"
                        >
                          已选
                        </Badge>
                      )}
                    </button>
                  </li>
                );
              })}
            </ul>
          )}
        </div>
      )}

      <ComposerPrimitive.Input
        ref={textareaRef}
        placeholder={placeholder ?? '输入消息...'}
        className="aui-composer-input max-h-[220px] min-h-[60px] w-full resize-none bg-transparent text-sm leading-6 caret-primary outline-none placeholder:text-muted-foreground @sm/composer:min-h-[72px]"
        rows={3}
        maxRows={9}
        autoFocus={autoFocus}
        enterKeyHint="send"
        aria-label="输入消息"
        onChange={handleCursorEvent}
        onSelect={handleCursorEvent}
        onClick={handleCursorEvent}
        onKeyUp={handleCursorEvent}
        onKeyDown={handleKeyDown}
        onBlur={() => setTrigger(null)}
      />
    </>
  );
}
