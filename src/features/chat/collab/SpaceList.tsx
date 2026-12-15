import { Highlight, HighlightItem } from '@animate-ui/react/primitives/effects/highlight';
import { Archive, ArrowLeft, Plus } from 'lucide-react';
import { useState } from 'react';
import { useNavigate, useParams } from 'react-router';
import { toast } from 'sonner';
import { spaceApi, type Space } from '@/api/spaces';
import { confirmDialog, promptDialog } from '@/components/ConfirmDialog';
import { EmptyState } from '@/components/EmptyState';
import { GroupAvatar } from '@/components/EntityAvatar';
import { SearchInput } from '@/components/SearchInput';
import { SegmentedControl } from '@/components/SegmentedControl';
import { Badge } from '@/components/ui/badge';
import { Button } from '@/components/ui/button';
import {
  ContextMenu,
  ContextMenuContent,
  ContextMenuItem,
  ContextMenuSeparator,
  ContextMenuTrigger,
} from '@/components/ui/context-menu';
import { Skeleton } from '@/components/ui/skeleton';
import { Tooltip, TooltipContent, TooltipTrigger } from '@/components/ui/tooltip';
import { cn } from '@/lib/utils';
import { formatListTime } from '@/utils/format';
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

  const renameSpace = async (space: Space) => {
    const next = await promptDialog({
      title: '重命名协作群',
      defaultValue: space.title,
      placeholder: '输入新的协作群名称',
      confirmText: '保存',
    });
    if (!next || next.trim() === space.title) return;
    try {
      await spaceApi.update(space, { title: next.trim() });
      await cache.refreshList();
      toast.success('已重命名协作群');
    } catch (error) {
      toast.error(error instanceof Error ? error.message : '重命名失败');
    }
  };

  const toggleArchive = async (space: Space) => {
    try {
      await spaceApi.update(space, { archived: !space.archived });
      await cache.refreshList();
      toast.success(space.archived ? '已取消归档' : '已归档协作群');
    } catch (error) {
      toast.error(error instanceof Error ? error.message : '操作失败');
    }
  };

  const deleteSpace = async (space: Space) => {
    const ok = await confirmDialog({
      title: `解散「${space.title}」？`,
      description: '解散后所有成员将失去访问权限，且操作不可撤销。',
      confirmText: '解散',
      destructive: true,
    });
    if (!ok) return;
    try {
      await spaceApi.delete(space);
      await cache.refreshList();
      if (spaceId === space.id) void navigate('/chat/spaces');
      toast.success('已解散协作群');
    } catch (error) {
      toast.error(error instanceof Error ? error.message : '解散失败');
    }
  };

  return (
    <aside className="flex h-full flex-col gap-3 border-r border-border bg-[var(--nw-surface-muted)] p-3">
      <div className="flex items-center gap-2">
        <SearchInput
          value={keyword}
          onChange={setKeyword}
          placeholder="搜索协作群"
          className="flex-1"
        />
        <Tooltip>
          <TooltipTrigger
            render={
              <Button
                type="button"
                variant="outline"
                size="icon"
                onClick={() => setCreateOpen(true)}
                aria-label="新建协作群"
                className="shrink-0 border-[var(--nw-primary-border)] bg-[var(--nw-primary-subtle)] text-[var(--nw-type-accent)] hover:bg-[var(--nw-primary-subtle)]/80 hover:text-[var(--nw-type-accent)]"
              />
            }
          >
            <Plus className="size-4" />
          </TooltipTrigger>
          <TooltipContent side="bottom">新建协作群</TooltipContent>
        </Tooltip>
      </div>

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
        ) : visible.length > 0 ? (
          <Highlight
            mode="parent"
            hover
            click={false}
            controlledItems
            exitDelay={0}
            className="rounded-lg bg-accent"
          >
            <section className="flex flex-col gap-1">
              <div className="px-2 py-1 text-xs font-medium text-[var(--nw-text-tertiary)]">
                {archived ? '已归档' : '最近'}
              </div>
              {visible.map((space) => {
                const active = space.id === spaceId;
                const canManage =
                  space.current_user_role === 'owner' || space.current_user_role === 'admin';
                const isOwner = space.current_user_role === 'owner';
                const showUnread = !active && space.unread_count > 0;
                const showMention = !active && space.has_mention_me;
                const showSecondRow =
                  Boolean(space.last_message_preview) || showUnread || showMention;

                return (
                  <ContextMenu key={space.id} disabled={!canManage}>
                    <HighlightItem value={space.id}>
                      <ContextMenuTrigger
                        render={
                          <div
                            data-space-item={space.id}
                            className={cn(
                              'group relative flex items-start rounded-lg transition-colors',
                              active
                                ? 'bg-[var(--nw-nav-active-bg)] text-[var(--nw-type-accent)]'
                                : 'text-foreground',
                            )}
                          />
                        }
                      >
                        <button
                          type="button"
                          onClick={() => void navigate(`/chat/spaces/${space.id}`)}
                          className="flex min-w-0 flex-1 cursor-pointer items-center gap-2.5 rounded-lg px-2.5 py-2 text-left outline-none focus-visible:ring-2 focus-visible:ring-ring"
                        >
                          <GroupAvatar
                            title={space.title}
                            memberCount={space.member_count}
                            agentCount={space.agent_count}
                            size="md"
                          />
                          <div className="flex min-w-0 flex-1 flex-col gap-1">
                            <div className="flex w-full items-center justify-between gap-2">
                              <span
                                className={cn(
                                  'min-w-0 flex-1 truncate text-ui leading-5',
                                  active
                                    ? 'font-semibold text-[var(--nw-type-accent)]'
                                    : 'font-medium text-foreground',
                                )}
                              >
                                {space.title}
                              </span>
                              {space.last_message_at && (
                                <span
                                  data-space-time={space.id}
                                  className="shrink-0 text-[11px] leading-5 text-[var(--nw-text-tertiary)] tabular-nums"
                                >
                                  {formatListTime(space.last_message_at)}
                                </span>
                              )}
                            </div>

                            {showSecondRow && (
                              <div className="flex w-full items-center justify-between gap-2">
                                <div className="flex min-w-0 flex-1 items-center gap-1">
                                  {showMention && (
                                    <Badge
                                      variant="outline"
                                      data-space-mention={space.id}
                                      className="h-4 shrink-0 border-[var(--nw-primary-border)] bg-[var(--nw-primary-subtle)] px-1.5 text-[10px] font-medium text-[var(--nw-type-accent)]"
                                    >
                                      @我
                                    </Badge>
                                  )}
                                  <span
                                    data-space-preview={space.id}
                                    className="min-w-0 flex-1 truncate text-xs leading-4.5 text-muted-foreground"
                                  >
                                    {space.last_message_preview || '\u00A0'}
                                  </span>
                                </div>
                                {showUnread && (
                                  <span
                                    data-space-unread={space.id}
                                    className="inline-flex h-4.5 min-w-4.5 shrink-0 items-center justify-center rounded-full bg-[var(--nw-error)] px-1.5 text-[11px] leading-none font-semibold text-primary-foreground tabular-nums"
                                  >
                                    {space.unread_count >= 100 ? '99+' : space.unread_count}
                                  </span>
                                )}
                              </div>
                            )}

                            <SpaceStatusTags space={space} />
                          </div>
                        </button>
                      </ContextMenuTrigger>
                    </HighlightItem>

                    {canManage && (
                      <ContextMenuContent>
                        <ContextMenuItem onClick={() => void renameSpace(space)}>
                          重命名
                        </ContextMenuItem>
                        <ContextMenuItem onClick={() => void toggleArchive(space)}>
                          {space.archived ? '取消归档' : '归档'}
                        </ContextMenuItem>
                        {isOwner && (
                          <>
                            <ContextMenuSeparator />
                            <ContextMenuItem
                              variant="destructive"
                              onClick={() => void deleteSpace(space)}
                            >
                              解散协作群
                            </ContextMenuItem>
                          </>
                        )}
                      </ContextMenuContent>
                    )}
                  </ContextMenu>
                );
              })}
            </section>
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

function SpaceStatusTags({ space }: { space: Space }) {
  const hasTags =
    space.pending_approval_count > 0 ||
    space.active_run_count > 0 ||
    space.failed_automation_count > 0;

  if (!hasTags) return null;

  return (
    <div className="mt-0.5 flex flex-wrap items-center gap-1">
      {space.pending_approval_count > 0 && (
        <Badge
          variant="outline"
          className="h-4 border-[var(--nw-warning-border)] bg-[var(--nw-warning-bg)] px-1.5 text-[10px] font-medium text-[var(--nw-warning-strong)]"
        >
          待审批
        </Badge>
      )}
      {space.active_run_count > 0 && (
        <Badge
          variant="outline"
          className="h-4 border-[var(--nw-primary-border)] bg-[var(--nw-primary-subtle)] px-1.5 text-[10px] font-medium text-[var(--nw-type-accent)] tabular-nums"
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
  );
}
