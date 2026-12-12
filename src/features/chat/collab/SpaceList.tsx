import { Highlight, HighlightItem } from '@animate-ui/react/primitives/effects/highlight';
import { Archive, ArrowLeft, Ellipsis, Users } from 'lucide-react';
import { useState } from 'react';
import { useNavigate, useParams } from 'react-router';
import { toast } from 'sonner';
import { spaceApi, type SpaceSummary } from '@/api/spaces';
import { confirmDialog, promptDialog } from '@/components/ConfirmDialog';
import { EmptyState } from '@/components/EmptyState';
import { SearchInput } from '@/components/SearchInput';
import { SegmentedControl } from '@/components/SegmentedControl';
import { Badge } from '@/components/ui/badge';
import { Button } from '@/components/ui/button';
import {
  DropdownMenu,
  DropdownMenuContent,
  DropdownMenuItem,
  DropdownMenuSeparator,
  DropdownMenuTrigger,
} from '@/components/ui/dropdown-menu';
import { Skeleton } from '@/components/ui/skeleton';
import { cn } from '@/lib/utils';
import { formatTime } from '@/utils/format';
import { matchesKeyword } from '@/utils/search';
import { CreateSpaceDialog } from './CreateSpaceDialog';
import { useSpaceCache, useSpaces } from './queries';

/** 左侧协作群列表：复用个人对话侧栏骨架与分段切换，突出待审批/@我/运行中/自动异常等聚合状态。 */
export function SpaceList() {
  const navigate = useNavigate();
  const { spaceId } = useParams<{ spaceId?: string }>();
  const cache = useSpaceCache();
  const [archived, setArchived] = useState(false);
  const [keyword, setKeyword] = useState('');
  const [createOpen, setCreateOpen] = useState(false);
  const { data = [], isPending } = useSpaces(archived);

  const visible = data.filter((item) => matchesKeyword(keyword, item.title));
  const pinned = visible.filter((item) => item.pinned && !archived);
  const regular = visible.filter((item) => !item.pinned || archived);

  const groups: Array<{ label: string; items: SpaceSummary[] }> = [];
  if (pinned.length > 0) groups.push({ label: '置顶', items: pinned });
  if (regular.length > 0) groups.push({ label: archived ? '已归档' : '最近', items: regular });

  const renameSpace = async (space: SpaceSummary) => {
    const next = await promptDialog({
      title: '重命名协作群',
      defaultValue: space.title,
      placeholder: '输入新的协作群名称',
      confirmText: '保存',
    });
    if (!next || next.trim() === space.title) return;
    try {
      const detail = await spaceApi.get(space.id);
      await spaceApi.update(detail, { title: next.trim() });
      await cache.refreshList();
      toast.success('已重命名协作群');
    } catch (error) {
      toast.error(error instanceof Error ? error.message : '重命名失败');
    }
  };

  const deleteSpace = async (space: SpaceSummary) => {
    const ok = await confirmDialog({
      title: `解散「${space.title}」？`,
      description: '解散后所有成员将失去访问权限，且操作不可撤销。',
      confirmText: '解散',
      destructive: true,
    });
    if (!ok) return;
    try {
      await spaceApi.delete(space.id);
      await cache.refreshList();
      if (spaceId === space.id) void navigate('/chat/spaces');
      toast.success('已解散协作群');
    } catch (error) {
      toast.error(error instanceof Error ? error.message : '解散失败');
    }
  };

  return (
    <aside className="flex h-full flex-col gap-3 border-r border-border bg-[var(--nw-surface-muted)] p-3">
      <Button
        type="button"
        variant="outline"
        onClick={() => setCreateOpen(true)}
        className="w-full justify-center gap-2 border-[var(--nw-primary-border)] bg-[var(--nw-primary-subtle)]/50 text-[var(--nw-type-accent)] hover:bg-[var(--nw-primary-subtle)] hover:text-[var(--nw-type-accent)]"
      >
        <Users className="size-4" />
        新建协作群
      </Button>

      <SearchInput value={keyword} onChange={setKeyword} placeholder="搜索协作群" />

      {archived ? (
        <Button
          type="button"
          variant="ghost"
          size="sm"
          onClick={() => setArchived(false)}
          className="justify-start gap-2 px-2 text-muted-foreground hover:text-foreground"
        >
          <ArrowLeft className="size-4" />
          已归档协作群
        </Button>
      ) : (
        <SegmentedControl
          block
          size="sm"
          value="team"
          aria-label="对话范围"
          onChange={(next) => next === 'personal' && void navigate('/chat')}
          options={[
            { value: 'personal', label: '个人' },
            { value: 'team', label: '协作' },
          ]}
        />
      )}

      <div className="min-h-0 flex-1 overflow-y-auto">
        {isPending ? (
          <div className="flex flex-col gap-2 px-1 py-2">
            {Array.from({ length: 5 }, (_, i) => (
              <Skeleton key={i} className="h-14 w-full rounded-md" />
            ))}
          </div>
        ) : groups.length > 0 ? (
          <Highlight
            mode="parent"
            hover
            click={false}
            controlledItems
            exitDelay={0}
            className="rounded-lg bg-accent"
          >
            <div className="flex flex-col gap-3">
              {groups.map((group) => (
                <section key={group.label} className="flex flex-col gap-1">
                  <div className="px-2 py-1 text-xs font-medium text-[var(--nw-text-tertiary)]">
                    {group.label}
                  </div>
                  {group.items.map((space) => {
                    const active = space.id === spaceId;
                    return (
                      <HighlightItem key={space.id} value={space.id}>
                        <div
                          className={cn(
                            'group relative flex items-start rounded-lg transition-colors',
                            active
                              ? 'bg-[var(--nw-nav-active-bg)] text-[var(--nw-type-accent)]'
                              : 'text-foreground',
                          )}
                        >
                          <button
                            type="button"
                            onClick={() => void navigate(`/chat/spaces/${space.id}`)}
                            className="flex min-w-0 flex-1 cursor-pointer flex-col gap-1 rounded-lg px-2.5 py-2 pr-8 text-left outline-none focus-visible:ring-2 focus-visible:ring-ring"
                          >
                            <div className="flex w-full items-center justify-between gap-2">
                              <span
                                className={cn(
                                  'min-w-0 flex-1 truncate text-sm',
                                  active
                                    ? 'font-semibold text-[var(--nw-type-accent)]'
                                    : 'font-medium text-foreground',
                                )}
                              >
                                {space.title}
                              </span>
                              {space.last_message_at && (
                                <span className="shrink-0 text-[11px] text-[var(--nw-text-tertiary)] tabular-nums">
                                  {formatTime(space.last_message_at)}
                                </span>
                              )}
                            </div>

                            {space.last_message_preview && (
                              <span className="w-full truncate text-xs text-muted-foreground">
                                {space.last_message_preview}
                              </span>
                            )}

                            <SpaceStatusRow space={space} />
                          </button>

                          <DropdownMenu>
                            <DropdownMenuTrigger
                              render={
                                <Button
                                  type="button"
                                  variant="ghost"
                                  size="icon-xs"
                                  aria-label={`${space.title} 更多操作`}
                                  className="absolute top-1.5 right-1.5 opacity-0 transition-opacity group-focus-within:opacity-100 group-hover:opacity-100 data-popup-open:opacity-100"
                                />
                              }
                            >
                              <Ellipsis className="size-3.5" />
                            </DropdownMenuTrigger>
                            <DropdownMenuContent align="end">
                              <DropdownMenuItem onClick={() => void renameSpace(space)}>
                                重命名
                              </DropdownMenuItem>
                              <DropdownMenuSeparator />
                              <DropdownMenuItem
                                variant="destructive"
                                onClick={() => void deleteSpace(space)}
                              >
                                解散协作群
                              </DropdownMenuItem>
                            </DropdownMenuContent>
                          </DropdownMenu>
                        </div>
                      </HighlightItem>
                    );
                  })}
                </section>
              ))}
            </div>
          </Highlight>
        ) : (
          <EmptyState
            compact
            description={
              keyword ? '没有匹配的协作群' : archived ? '没有已归档的协作群' : '暂无协作群'
            }
          />
        )}
      </div>

      {!archived && (
        <Button
          type="button"
          variant="ghost"
          size="sm"
          onClick={() => setArchived(true)}
          className="justify-start gap-2 px-2 text-muted-foreground hover:text-foreground"
        >
          <Archive className="size-3.5" />
          已归档协作群
        </Button>
      )}

      <CreateSpaceDialog open={createOpen} onOpenChange={setCreateOpen} />
    </aside>
  );
}

function SpaceStatusRow({ space }: { space: SpaceSummary }) {
  const hasTags =
    space.pending_approval_count > 0 ||
    space.has_mention_me ||
    space.active_run_count > 0 ||
    space.failed_automation_count > 0 ||
    space.unread_count > 0;
  if (!hasTags) return null;

  return (
    <div className="flex w-full items-center justify-between gap-1 pt-0.5">
      <div className="flex flex-wrap items-center gap-1">
        {space.pending_approval_count > 0 && (
          <Badge
            variant="outline"
            className="h-4 border-[var(--nw-warning-border)] bg-[var(--nw-warning-bg)] px-1.5 text-[10px] font-medium text-[var(--nw-warning-strong)]"
          >
            待审批
          </Badge>
        )}
        {space.has_mention_me && (
          <Badge
            variant="outline"
            className="h-4 border-[var(--nw-primary-border)] bg-[var(--nw-primary-subtle)] px-1.5 text-[10px] font-medium text-[var(--nw-type-accent)]"
          >
            @我
          </Badge>
        )}
        {space.active_run_count > 0 && (
          <Badge
            variant="outline"
            className="h-4 border-[var(--nw-primary-border)] bg-[var(--nw-primary-subtle)] px-1.5 text-[10px] font-medium text-[var(--nw-type-accent)]"
          >
            {space.active_run_count}运行中
          </Badge>
        )}
        {space.failed_automation_count > 0 && (
          <Badge
            variant="outline"
            className="h-4 border-[var(--nw-error-border)] bg-[var(--nw-error-bg)] px-1.5 text-[10px] font-medium text-[var(--nw-error)]"
          >
            自动异常
          </Badge>
        )}
      </div>

      {space.unread_count > 0 && (
        <span className="inline-flex h-4 min-w-4 shrink-0 items-center justify-center rounded-full bg-[var(--nw-error)] px-1 text-[10px] font-semibold text-primary-foreground tabular-nums">
          {space.unread_count > 99 ? '99+' : space.unread_count}
        </span>
      )}
    </div>
  );
}
