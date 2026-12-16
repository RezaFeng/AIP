import { AlertTriangle, LoaderCircle, Pin, Search, Sparkles } from 'lucide-react';
import type { MemoryRecallItem, MemorySearchResult } from '@/api/memories';
import { EmptyState } from '@/components/EmptyState';
import { Badge } from '@/components/ui/badge';
import { KIND_BADGE_CLASSES, KIND_LABELS, ORIGIN_LABELS } from './MemoryItemCard';

export interface MemoryRecallPreviewProps {
  query: string;
  debouncedQuery: string;
  loading: boolean;
  result: MemorySearchResult | undefined;
  error: Error | null;
}

/** 记忆 Token 预算与语义/词法混合召回预览面板。 */
export function MemoryRecallPreview({
  query,
  debouncedQuery,
  loading,
  result,
  error,
}: MemoryRecallPreviewProps) {
  if (!query.trim()) {
    return (
      <EmptyState
        compact
        icon={<Sparkles className="size-6" />}
        title="召回预览模式"
        description="在上方输入一个问题，查看当前范围会命中的记忆条目、相关性得分与 Token 预算占用"
      />
    );
  }

  if (loading || query.trim() !== debouncedQuery) {
    return (
      <div className="flex items-center justify-center gap-2 py-12 text-sm text-muted-foreground">
        <LoaderCircle className="size-4 animate-spin motion-reduce:animate-pulse" />
        <span>正在计算召回结果...</span>
      </div>
    );
  }

  if (error) {
    return (
      <EmptyState
        compact
        icon={<AlertTriangle className="size-6" />}
        title="召回预览失败"
        description={error.message}
      />
    );
  }

  if (!result) return null;

  return (
    <div className="space-y-3">
      <div className="flex flex-wrap items-center justify-between gap-2 rounded-lg border border-border bg-[var(--nw-surface-muted)] px-3 py-2 text-xs">
        <div className="flex flex-wrap items-center gap-2">
          <Badge variant="secondary" className="tabular-nums">
            命中 {result.items.length} 条
          </Badge>
          <Badge variant="outline">
            {result.semantic_enabled ? '语义 + 词法融合' : '纯词法检索'}
          </Badge>
        </div>
        <span className="font-mono text-muted-foreground tabular-nums">
          预算占用 {result.used_tokens} / {result.budget_tokens} tokens
        </span>
      </div>

      {result.items.length === 0 ? (
        <EmptyState
          compact
          icon={<Search className="size-6" />}
          title="未命中可召回记忆"
          description="请尝试更具体的关键词，或确认当前范围已开启记忆读取"
        />
      ) : (
        <div className="space-y-3">
          {result.items.map((recall) => (
            <RecallResultCard key={recall.item.id} recall={recall} />
          ))}
        </div>
      )}
    </div>
  );
}

function RecallResultCard({ recall }: { recall: MemoryRecallItem }) {
  const { item } = recall;
  return (
    <article className="space-y-2 rounded-xl border border-border bg-card p-4">
      <div className="flex flex-wrap items-center justify-between gap-2">
        <div className="flex flex-wrap items-center gap-1.5">
          <Badge variant="outline" className={KIND_BADGE_CLASSES[item.kind]}>
            {KIND_LABELS[item.kind]}
          </Badge>
          {recall.pinned_resident && (
            <Badge
              variant="outline"
              className="border-[var(--nw-primary-border)] bg-[var(--nw-primary-subtle)] text-primary"
            >
              <Pin className="size-3" />
              常驻
            </Badge>
          )}
          <Badge variant="secondary">{ORIGIN_LABELS[item.origin]}</Badge>
        </div>
        <div className="flex flex-wrap items-center gap-1.5 font-mono text-xs text-muted-foreground tabular-nums">
          <span>融合 {recall.fused_score.toFixed(3)}</span>
          <span>·</span>
          <span>词法 {recall.lexical_score.toFixed(2)}</span>
          <span>·</span>
          <span>语义 {recall.semantic_score.toFixed(2)}</span>
        </div>
      </div>
      <div className="text-sm font-semibold text-foreground">{item.subject}</div>
      <p className="text-ui whitespace-pre-wrap text-foreground/90">{item.content}</p>
      {item.applies_when && (
        <div className="inline-flex items-center rounded-md bg-muted px-2 py-0.5 text-xs text-muted-foreground">
          适用条件：{item.applies_when}
        </div>
      )}
    </article>
  );
}
