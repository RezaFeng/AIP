import { Highlight, HighlightItem } from '@animate-ui/react/primitives/effects/highlight';
import {
  Archive,
  ArrowLeft,
  Bot,
  Ellipsis,
  LoaderCircle,
  MessageSquare,
  ShieldAlert,
  SquarePen,
} from 'lucide-react';
import { Fragment, useState } from 'react';
import { useNavigate, useParams } from 'react-router';
import { toast } from 'sonner';
import { EmptyState } from '@/components/EmptyState';
import { SearchInput } from '@/components/SearchInput';
import { SegmentedControl } from '@/components/SegmentedControl';
import { Button } from '@/components/ui/button';
import {
  ContextMenu,
  ContextMenuContent,
  ContextMenuItem,
  ContextMenuSeparator,
  ContextMenuTrigger,
} from '@/components/ui/context-menu';
import {
  DropdownMenu,
  DropdownMenuContent,
  DropdownMenuItem,
  DropdownMenuSeparator,
  DropdownMenuTrigger,
} from '@/components/ui/dropdown-menu';
import { Skeleton } from '@/components/ui/skeleton';
import { cn } from '@/lib/utils';
import { matchesKeyword } from '@/utils/search';
import { isAssistant } from './assistant';
import { useConversationMenu } from './conversationActions';
import { useLiveRuns } from './liveRuns';
import { useConversations, type Conversation } from './queries';

const DAY = 24 * 60 * 60 * 1000;

function timeGroup(updateTime: string) {
  const startOfToday = new Date().setHours(0, 0, 0, 0);
  const time = new Date(updateTime).getTime();
  if (time >= startOfToday) return '今天';
  if (time >= startOfToday - 6 * DAY) return '近 7 天';
  return '更早';
}

export function ConversationList() {
  const navigate = useNavigate();
  const { sessionId } = useParams();
  const [archived, setArchived] = useState(false);
  const [keyword, setKeyword] = useState('');
  const { data = [], isPending } = useConversations(archived);
  const menuFor = useConversationMenu();

  const visible = data.filter((c) => matchesKeyword(keyword, c.session.title));
  const open = ({ session }: Conversation) => navigate(`/chat/${session.agent_id}/${session.id}`);

  const groups: { label: string; items: Conversation[] }[] = [];
  for (const item of visible) {
    const label = archived ? '已归档' : timeGroup(item.session.update_time);
    const existing = groups.find((g) => g.label === label);
    if (existing) existing.items.push(item);
    else groups.push({ label, items: [item] });
  }

  return (
    <aside className="flex h-full flex-col gap-3 border-r border-border bg-[var(--nw-surface-muted)] p-3">
      <Button
        type="button"
        variant="outline"
        onClick={() => navigate('/chat')}
        className="w-full justify-center gap-2 border-[var(--nw-primary-border)] bg-[var(--nw-primary-subtle)]/50 text-[var(--nw-type-accent)] hover:bg-[var(--nw-primary-subtle)] hover:text-[var(--nw-type-accent)]"
      >
        <SquarePen className="size-4" />
        新建对话
      </Button>

      <SearchInput value={keyword} onChange={setKeyword} placeholder="搜索对话" />

      {archived ? (
        <Button
          type="button"
          variant="ghost"
          size="sm"
          onClick={() => setArchived(false)}
          className="justify-start gap-2 px-2 text-muted-foreground hover:text-foreground"
        >
          <ArrowLeft className="size-4" />
          已归档对话
        </Button>
      ) : (
        <>
          <SegmentedControl
            block
            size="sm"
            value="personal"
            aria-label="对话范围"
            onChange={(next) => next !== 'personal' && toast.info('协作对话暂未开放')}
            options={[
              { value: 'personal', label: '个人' },
              { value: 'team', label: '协作' },
            ]}
          />
          <Placeholder label="置顶" />
          <Placeholder label="项目" />
        </>
      )}

      <div className="min-h-0 flex-1 overflow-y-auto">
        {isPending ? (
          <div className="flex flex-col gap-2 px-1 py-2">
            {Array.from({ length: 6 }, (_, i) => (
              <Skeleton key={i} className="h-9 w-full rounded-md" />
            ))}
          </div>
        ) : groups.length > 0 ? (
          <Highlight
            mode="parent"
            hover
            click={false}
            controlledItems
            exitDelay={0}
            className="rounded-md bg-accent"
          >
            <div className="flex flex-col gap-3">
              {groups.map((group) => (
                <section key={group.label} className="flex flex-col gap-1">
                  <div className="px-2 py-1 text-xs font-medium text-[var(--nw-text-tertiary)]">
                    {group.label}
                  </div>
                  {group.items.map((item) => {
                    const { session, agent } = item;
                    const active = session.id === sessionId;
                    const menuItems = menuFor(session);
                    const titleText = isAssistant(agent)
                      ? session.title
                      : `${agent.name} · ${session.title}`;

                    return (
                      <ContextMenu key={session.id}>
                        <ContextMenuTrigger asChild>
                          <HighlightItem value={session.id}>
                            <div
                              className={cn(
                                'group relative flex items-center gap-1 rounded-md transition-colors',
                                active
                                  ? 'bg-[var(--nw-nav-active-bg)] text-[var(--nw-type-accent)]'
                                  : 'text-foreground',
                              )}
                            >
                              <button
                                type="button"
                                title={titleText}
                                onClick={() => open(item)}
                                className={cn(
                                  'flex min-w-0 flex-1 cursor-pointer items-center gap-2 rounded-md py-2 pr-8 pl-2 text-left text-sm outline-none focus-visible:ring-2 focus-visible:ring-ring',
                                  active
                                    ? 'font-medium text-[var(--nw-type-accent)]'
                                    : 'font-normal',
                                )}
                              >
                                <ConversationIcon
                                  sessionId={session.id}
                                  assistant={isAssistant(agent)}
                                />
                                <span className="min-w-0 flex-1 truncate">{session.title}</span>
                              </button>

                              <DropdownMenu>
                                <DropdownMenuTrigger
                                  render={
                                    <Button
                                      type="button"
                                      variant="ghost"
                                      size="icon-xs"
                                      aria-label={`${session.title} 更多操作`}
                                      className="absolute right-1.5 opacity-0 transition-opacity group-focus-within:opacity-100 group-hover:opacity-100 data-popup-open:opacity-100"
                                    />
                                  }
                                >
                                  <Ellipsis className="size-3.5" />
                                </DropdownMenuTrigger>
                                <DropdownMenuContent align="end">
                                  {menuItems.map((m, idx) => (
                                    <Fragment key={m.key}>
                                      {m.destructive && idx > 0 && <DropdownMenuSeparator />}
                                      <DropdownMenuItem
                                        variant={m.destructive ? 'destructive' : 'default'}
                                        onClick={m.onSelect}
                                      >
                                        {m.label}
                                      </DropdownMenuItem>
                                    </Fragment>
                                  ))}
                                </DropdownMenuContent>
                              </DropdownMenu>
                            </div>
                          </HighlightItem>
                        </ContextMenuTrigger>
                        <ContextMenuContent>
                          {menuItems.map((m, idx) => (
                            <Fragment key={m.key}>
                              {m.destructive && idx > 0 && <ContextMenuSeparator />}
                              <ContextMenuItem
                                variant={m.destructive ? 'destructive' : 'default'}
                                onClick={m.onSelect}
                              >
                                {m.label}
                              </ContextMenuItem>
                            </Fragment>
                          ))}
                        </ContextMenuContent>
                      </ContextMenu>
                    );
                  })}
                </section>
              ))}
            </div>
          </Highlight>
        ) : (
          <EmptyState
            compact
            description={keyword ? '没有匹配的对话' : archived ? '没有已归档的对话' : '还没有对话'}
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
          已归档对话
        </Button>
      )}
    </aside>
  );
}

/** 会话图标：回答进行中显示加载圈，等待审批显示提醒，其余按智能体类型区分。 */
function ConversationIcon({ sessionId, assistant }: { sessionId: string; assistant: boolean }) {
  const state = useLiveRuns((s) => s.runs[sessionId]?.state);
  if (state === 'waiting_for_approval') {
    return (
      <ShieldAlert className="size-4 shrink-0 text-[var(--nw-warning)]" aria-label="等待你的确认" />
    );
  }
  if (state) {
    return (
      <LoaderCircle
        className="size-4 shrink-0 animate-spin text-primary motion-reduce:animate-pulse"
        aria-label="正在回答"
      />
    );
  }
  return assistant ? (
    <MessageSquare className="size-4 shrink-0 text-muted-foreground" />
  ) : (
    <Bot className="size-4 shrink-0 text-muted-foreground" />
  );
}

function Placeholder({ label }: { label: string }) {
  return (
    <div className="flex items-center justify-between px-2 py-0.5 text-xs text-muted-foreground">
      <span>{label}</span>
      <span className="text-[11px] text-[var(--nw-text-tertiary)]">暂未开放</span>
    </div>
  );
}
