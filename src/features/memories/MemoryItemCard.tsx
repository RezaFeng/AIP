import {
  AlertTriangle,
  Check,
  ChevronDown,
  Link2,
  Pencil,
  Pin,
  PinOff,
  Trash2,
  X,
} from 'lucide-react';
import { useState } from 'react';
import type {
  MemoryEvidence,
  MemoryItem,
  MemoryItemOrigin,
  MemoryKind,
  MemoryKindCounts,
} from '@/api/memories';
import { memoryApi } from '@/api/memories';
import type { SegmentedOption } from '@/components/SegmentedControl';
import { confirmDialog } from '@/components/ConfirmDialog';
import { Badge } from '@/components/ui/badge';
import { Button } from '@/components/ui/button';
import { useAction } from '@/hooks/useAction';
import { cn } from '@/lib/utils';
import { formatListTime, formatTime } from '@/utils/format';
import type { MemoryFormState } from './MemoryFormDialog';
import { useRefreshMemories } from './queries';

export const KIND_LABELS: Record<MemoryKind, string> = {
  preference: '偏好习惯',
  fact: '背景事实',
  decision: '重要决策',
  experience: '实战经验',
};

export const KIND_BADGE_CLASSES: Record<MemoryKind, string> = {
  preference:
    'border-[var(--nw-primary-border)] bg-[var(--nw-primary-subtle)] text-[var(--nw-type-accent)]',
  fact: 'border-[var(--nw-success-border)] bg-[var(--nw-success-bg)] text-[var(--nw-success)]',
  decision: 'border-[var(--nw-private-border)] bg-[var(--nw-private-bg)] text-[var(--nw-private)]',
  experience:
    'border-[var(--nw-warning-border)] bg-[var(--nw-warning-bg)] text-[var(--nw-warning-strong)]',
};

export type MemoryKindFilter = 'all' | MemoryKind;

const MEMORY_KINDS: readonly MemoryKind[] = ['preference', 'fact', 'decision', 'experience'];

export function buildMemoryKindOptions(
  state: 'active' | 'pending_review',
  query: string,
  byKind: MemoryKindCounts | undefined,
  pendingCount: number,
): SegmentedOption<MemoryKindFilter>[] {
  if (state === 'active' && !query && byKind) {
    const total = MEMORY_KINDS.reduce((sum, kind) => sum + byKind[kind], 0);
    return [
      { value: 'all', label: `全部 ${total}` },
      ...MEMORY_KINDS.map((kind) => ({
        value: kind,
        label: `${KIND_LABELS[kind]} ${byKind[kind]}`,
      })),
    ];
  }
  return [
    { value: 'all', label: !query && pendingCount > 0 ? `全部 ${pendingCount}` : '全部' },
    ...MEMORY_KINDS.map((kind) => ({ value: kind, label: KIND_LABELS[kind] })),
  ];
}

export function resolveMemoryEmptyCopy(
  hasFilterQuery: boolean,
  state: 'active' | 'pending_review',
  canManage: boolean,
): { title: string; description: string } {
  if (hasFilterQuery) {
    return {
      title: '未找到匹配的记忆',
      description: '可调整关键词或切换「召回预览」测试语义召回',
    };
  }
  if (state === 'pending_review') {
    return {
      title: '暂无待确认的记忆建议',
      description: 'AI员工自动提炼或提议的新记忆会在此等待确认',
    };
  }
  return {
    title: '当前范围暂无记忆',
    description: canManage
      ? '点击右上角新增记忆，或在对话中让 AI员工记住重要规则'
      : '群主或管理员确认生效的协作群记忆会展示在这里',
  };
}

export const ORIGIN_LABELS: Record<MemoryItemOrigin, string> = {
  manual: '手动添加',
  tool: '对话保存',
  extractor: '自动提炼',
};

const SOURCE_TYPE_LABELS: Record<string, string> = {
  run_message: '对话消息',
  run_steering: '中途引导',
  ask_user_answer: '提问作答',
  space_message: '协作群消息',
  project_file: '项目文件',
  space_file: '群共享文件',
  manual_entry: '手动录入',
};

const SOURCE_STATE_LABELS: Record<string, string> = {
  valid: '有效',
  revoked: '已撤回',
  deleted: '已删除',
  expired: '已过期',
};

function formatSourceId(source: MemoryEvidence): string {
  if (source.locator) return source.locator;
  if (source.source_version) return `v${source.source_version}`;
  return source.source_id.length > 16 ? `${source.source_id.slice(0, 16)}…` : source.source_id;
}

export interface MemoryItemCardProps {
  item: MemoryItem;
  scopeLabel: string;
  canManage: boolean;
  onOpenForm: (state: MemoryFormState) => void;
}

/** 单条长期记忆卡片：展示分类/来源/状态徽章、可展开证据来源列表及基于 ETag 的修订/确认操作。 */
export function MemoryItemCard({ item, scopeLabel, canManage, onOpenForm }: MemoryItemCardProps) {
  const [sourcesExpanded, setSourcesExpanded] = useState(false);
  const refresh = useRefreshMemories();
  const { run, pending } = useAction(refresh);

  const isPending = item.state === 'pending_review';
  const showNotRecallableWarning = item.state === 'active' && !item.recallable;
  const sources = item.sources ?? [];

  const handleTogglePin = () => {
    void run(
      () => memoryApi.revise(item.id, item.revision, { pinned: !item.pinned }),
      item.pinned ? '已取消置顶' : '已置顶为常驻记忆',
    );
  };

  const handleForget = () => {
    void confirmDialog({
      title: '确认遗忘这条记忆？',
      description: `遗忘后「${item.subject}」将不再参与后续对话召回，且正文会被清空。`,
      confirmText: '确认遗忘',
      destructive: true,
      onConfirm: () => run(() => memoryApi.forget(item.id, item.revision), '记忆已遗忘'),
    });
  };

  const handleApprove = () => {
    void run(
      () => memoryApi.review(item.id, item.revision, { decision: 'approve' }),
      '记忆已确认生效',
    );
  };

  const handleReject = () => {
    void run(
      () => memoryApi.review(item.id, item.revision, { decision: 'reject' }),
      '已驳回该记忆建议',
    );
  };

  return (
    <article className="space-y-2.5 rounded-xl border border-border bg-card p-4 transition-colors hover:border-[var(--nw-border-strong)]">
      <div className="flex flex-wrap items-center justify-between gap-2">
        <div className="flex flex-wrap items-center gap-1.5">
          <Badge variant="outline" className={KIND_BADGE_CLASSES[item.kind]}>
            {KIND_LABELS[item.kind]}
          </Badge>
          {item.pinned && (
            <Badge
              variant="outline"
              className="border-[var(--nw-primary-border)] bg-[var(--nw-primary-subtle)] text-primary"
            >
              <Pin className="size-3" />
              常驻
            </Badge>
          )}
          <Badge variant="secondary">{ORIGIN_LABELS[item.origin]}</Badge>
          {showNotRecallableWarning && (
            <Badge
              variant="outline"
              className="border-[var(--nw-warning-border)] bg-[var(--nw-warning-bg)] text-[var(--nw-warning-strong)]"
            >
              <AlertTriangle className="size-3" />
              来源已撤回，暂不召回
            </Badge>
          )}
        </div>
        <time
          dateTime={item.update_time}
          title={formatTime(item.update_time)}
          className="text-xs text-[var(--nw-text-tertiary)] tabular-nums"
        >
          {formatListTime(item.update_time)}
        </time>
      </div>

      <div className="space-y-1">
        <h4 className="text-sm font-semibold text-foreground">{item.subject}</h4>
        <p className="text-ui whitespace-pre-wrap text-foreground/90">{item.content}</p>
      </div>

      {(item.applies_when || (isPending && item.review_note)) && (
        <div className="flex flex-wrap items-center gap-2 text-xs text-muted-foreground">
          {item.applies_when && (
            <span className="inline-flex items-center rounded-md bg-muted px-2 py-0.5">
              适用条件：{item.applies_when}
            </span>
          )}
          {isPending && item.review_note && (
            <span className="inline-flex items-center rounded-md bg-[var(--nw-surface-muted)] px-2 py-0.5">
              说明：{item.review_note}
            </span>
          )}
        </div>
      )}

      {sources.length > 0 && (
        <div className="space-y-1.5">
          <button
            type="button"
            onClick={() => setSourcesExpanded((prev) => !prev)}
            aria-expanded={sourcesExpanded}
            className="inline-flex cursor-pointer items-center gap-1 rounded-md px-1.5 py-0.5 text-xs text-muted-foreground transition-colors hover:bg-muted hover:text-foreground"
          >
            <Link2 className="size-3 shrink-0" />
            <span className="tabular-nums">证据来源（{sources.length}）</span>
            <ChevronDown
              className={cn(
                'size-3 shrink-0 transition-transform duration-150',
                sourcesExpanded && 'rotate-180',
              )}
            />
          </button>

          {sourcesExpanded && (
            <ul className="space-y-1 rounded-lg bg-[var(--nw-surface-muted)] p-2 text-xs">
              {sources.map((source, index) => {
                const isValid = source.source_state === 'valid';
                return (
                  <li
                    key={`${source.source_type}-${source.source_id}-${index}`}
                    className="flex flex-wrap items-center justify-between gap-2 rounded-md bg-card px-2.5 py-1.5"
                  >
                    <div className="flex min-w-0 items-center gap-2">
                      <span className="shrink-0 font-medium text-foreground">
                        {SOURCE_TYPE_LABELS[source.source_type] ?? source.source_type}
                      </span>
                      <span
                        className="truncate font-mono text-muted-foreground"
                        title={source.locator ?? source.source_id}
                      >
                        {formatSourceId(source)}
                      </span>
                    </div>
                    <Badge
                      variant="outline"
                      className={cn(
                        'shrink-0 px-1.5 py-0 text-xs font-normal',
                        isValid
                          ? 'border-[var(--nw-success-border)] bg-[var(--nw-success-bg)] text-[var(--nw-success)]'
                          : 'border-[var(--nw-warning-border)] bg-[var(--nw-warning-bg)] text-[var(--nw-warning-strong)]',
                      )}
                    >
                      {SOURCE_STATE_LABELS[source.source_state] ?? source.source_state}
                    </Badge>
                  </li>
                );
              })}
            </ul>
          )}
        </div>
      )}

      {canManage && (
        <div className="flex flex-wrap items-center justify-end gap-1.5 border-t border-[var(--nw-border-subtle)] pt-2.5">
          {isPending ? (
            <>
              <Button
                type="button"
                size="xs"
                variant="ghost"
                disabled={pending}
                onClick={handleReject}
              >
                <X className="size-3" />
                驳回
              </Button>
              <Button
                type="button"
                size="xs"
                variant="outline"
                disabled={pending}
                onClick={() => onOpenForm({ mode: 'review', item, scopeLabel })}
              >
                <Pencil className="size-3" />
                编辑后确认
              </Button>
              <Button
                type="button"
                size="xs"
                variant="default"
                disabled={pending}
                onClick={handleApprove}
              >
                <Check className="size-3" />
                确认生效
              </Button>
            </>
          ) : (
            <>
              <Button
                type="button"
                size="xs"
                variant="ghost"
                disabled={pending}
                onClick={handleTogglePin}
              >
                {item.pinned ? <PinOff className="size-3" /> : <Pin className="size-3" />}
                {item.pinned ? '取消置顶' : '置顶'}
              </Button>
              <Button
                type="button"
                size="xs"
                variant="ghost"
                disabled={pending}
                onClick={() => onOpenForm({ mode: 'revise', item, scopeLabel })}
              >
                <Pencil className="size-3" />
                更正
              </Button>
              <Button
                type="button"
                size="xs"
                variant="ghost"
                disabled={pending}
                className="text-destructive hover:bg-[var(--nw-error-bg)] hover:text-destructive"
                onClick={handleForget}
              >
                <Trash2 className="size-3" />
                遗忘
              </Button>
            </>
          )}
        </div>
      )}
    </article>
  );
}
