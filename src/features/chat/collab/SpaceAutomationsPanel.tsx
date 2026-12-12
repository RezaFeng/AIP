import { ChevronRight, Plus } from 'lucide-react';
import { useMemo, useState } from 'react';
import { toast } from 'sonner';
import {
  spaceApi,
  type SpaceAgent,
  type SpaceAutomation,
  type SpaceTriggerType,
} from '@/api/spaces';
import { EmptyState } from '@/components/EmptyState';
import { Badge } from '@/components/ui/badge';
import { Button } from '@/components/ui/button';
import {
  Dialog,
  DialogContent,
  DialogFooter,
  DialogHeader,
  DialogTitle,
} from '@/components/ui/dialog';
import { Input } from '@/components/ui/input';
import { Label } from '@/components/ui/label';
import {
  Select,
  SelectContent,
  SelectItem,
  SelectTrigger,
  SelectValue,
} from '@/components/ui/select';
import { Textarea } from '@/components/ui/textarea';
import { cn } from '@/lib/utils';
import { formatTime } from '@/utils/format';
import { TONE_BADGE_CLASS, TONE_DOT_CLASS, type SubagentTone } from '../subagentStatus';
import { useSpaceCache } from './queries';

export function automationStatusView(item: SpaceAutomation): {
  label: string;
  tone: SubagentTone;
  actionLabel: string;
} {
  if (item.last_dispatch_state === 'waiting_approval') {
    return { label: '待审批', tone: 'warning', actionLabel: '去审批' };
  }
  if (item.last_dispatch_state === 'running' || item.last_dispatch_state === 'dispatched') {
    return { label: '运行中', tone: 'running', actionLabel: '查看运行' };
  }
  if (item.state === 'paused' && item.pause_reason === 'consecutive_failures') {
    return { label: '异常暂停', tone: 'error', actionLabel: '修复并启用' };
  }
  if (item.state === 'paused') {
    return { label: '已暂停', tone: 'muted', actionLabel: '详情与记录' };
  }
  return { label: '已开启', tone: 'success', actionLabel: '详情与记录' };
}

interface Props {
  spaceId: string;
  automations: SpaceAutomation[];
  agents: SpaceAgent[];
  canManage: boolean;
  onOpenDetail: (automationId: string, title: string, tone: SubagentTone) => void;
}

/** 协作群右侧「自动任务」根标签：全覆盖运行中 / 待审批 / 已开启 / 异常暂停 4 类状态与快捷新建。 */
export function SpaceAutomationsPanel({
  spaceId,
  automations,
  agents,
  canManage,
  onOpenDetail,
}: Props) {
  const [createOpen, setCreateOpen] = useState(false);

  const summary = useMemo(() => {
    let running = 0;
    let approval = 0;
    let active = 0;
    let failed = 0;
    for (const item of automations) {
      const { tone } = automationStatusView(item);
      if (tone === 'running') running += 1;
      else if (tone === 'warning') approval += 1;
      else if (tone === 'error') failed += 1;
      else if (tone === 'success') active += 1;
    }
    return [
      running > 0 ? `${running} 运行中` : null,
      approval > 0 ? `${approval} 待审批` : null,
      active > 0 ? `${active} 已开启` : null,
      failed > 0 ? `${failed} 异常` : null,
    ]
      .filter(Boolean)
      .join(' · ');
  }, [automations]);

  return (
    <div className="relative flex h-full min-h-0 flex-col overflow-hidden">
      <div className="flex shrink-0 items-center justify-between gap-2 border-b border-border px-3 py-2.5">
        <span className="truncate text-xs text-muted-foreground">
          {summary || '暂无群自动任务'}
        </span>
        {canManage && (
          <Button
            type="button"
            size="xs"
            onClick={() => setCreateOpen(true)}
            className="shrink-0 gap-1"
          >
            <Plus className="size-3.5" />
            新建
          </Button>
        )}
      </div>

      <div className="min-h-0 flex-1 overflow-y-auto p-3">
        {automations.length === 0 ? (
          <EmptyState
            compact
            title="暂无群自动任务"
            description="绑定定时或回调触发规则后，执行结果将全状态自动播报至本群"
          />
        ) : (
          <div className="flex flex-col gap-2.5">
            {automations.map((item) => {
              const status = automationStatusView(item);
              const footLeft =
                status.tone === 'running'
                  ? '刚刚触发'
                  : status.tone === 'warning'
                    ? '策略：写操作需确认'
                    : status.tone === 'error'
                      ? item.last_triggered_at
                        ? `上次尝试：${formatTime(item.last_triggered_at)}`
                        : `连续失败 ${item.consecutive_failures} 次`
                      : [
                          item.next_run_at ? `下次：${formatTime(item.next_run_at)}` : null,
                          item.standing_grants.length > 0
                            ? `常驻授权 ${item.standing_grants.length} 项`
                            : null,
                        ]
                          .filter(Boolean)
                          .join(' · ');

              return (
                <button
                  key={item.id}
                  type="button"
                  onClick={() => onOpenDetail(item.id, item.name, status.tone)}
                  className={cn(
                    'flex w-full cursor-pointer flex-col gap-2 rounded-xl border p-3 text-left transition-colors outline-none focus-visible:ring-2 focus-visible:ring-ring',
                    status.tone === 'warning'
                      ? 'border-[var(--nw-warning-border)] bg-[var(--nw-warning-bg)]/50 hover:bg-[var(--nw-warning-bg)]'
                      : status.tone === 'error'
                        ? 'border-[var(--nw-error-border)] bg-[var(--nw-error-bg)]/60 hover:bg-[var(--nw-error-bg)]'
                        : status.tone === 'running'
                          ? 'border-[var(--nw-primary-border)] bg-card hover:bg-[var(--nw-primary-subtle)]/30'
                          : 'border-border bg-card hover:bg-muted/40',
                  )}
                >
                  <div className="flex w-full items-start justify-between gap-2">
                    <div className="flex min-w-0 flex-col gap-0.5">
                      <span className="truncate text-sm font-semibold text-foreground">
                        {item.name}
                      </span>
                      <span className="truncate text-xs text-muted-foreground">
                        {item.trigger_description} · {item.agent_name}
                      </span>
                    </div>
                    <Badge
                      variant="outline"
                      className={cn('shrink-0 gap-1.5 font-medium', TONE_BADGE_CLASS[status.tone])}
                    >
                      <span className={cn('size-1.5 rounded-full', TONE_DOT_CLASS[status.tone])} />
                      {status.label}
                    </Badge>
                  </div>

                  {item.summary && (
                    <p className="line-clamp-2 text-xs leading-relaxed text-muted-foreground">
                      {item.summary}
                    </p>
                  )}

                  <div className="flex w-full items-center justify-between gap-2 text-xs">
                    <span className="text-[var(--nw-text-tertiary)]">{footLeft}</span>
                    <span
                      className={cn(
                        'inline-flex items-center gap-0.5 font-medium',
                        status.tone === 'error'
                          ? 'text-[var(--nw-error)]'
                          : status.tone === 'warning'
                            ? 'text-[var(--nw-warning-strong)]'
                            : 'text-[var(--nw-type-accent)]',
                      )}
                    >
                      {status.actionLabel}
                      <ChevronRight className="size-3.5" />
                    </span>
                  </div>
                </button>
              );
            })}
          </div>
        )}
      </div>

      <CreateSpaceAutomationDialog
        spaceId={spaceId}
        agents={agents}
        open={createOpen}
        onOpenChange={setCreateOpen}
      />
    </div>
  );
}

const TRIGGER_LABELS: Record<SpaceTriggerType, string> = {
  cron: '定时计划',
  interval: '固定间隔',
  webhook: '外部回调',
  once: '一次性执行',
};

function CreateSpaceAutomationDialog({
  spaceId,
  agents,
  open,
  onOpenChange,
}: {
  spaceId: string;
  agents: SpaceAgent[];
  open: boolean;
  onOpenChange: (open: boolean) => void;
}) {
  const cache = useSpaceCache();
  const [name, setName] = useState('');
  const [agentId, setAgentId] = useState<string>(agents[0] ? String(agents[0].agent_id) : '');
  const [triggerType, setTriggerType] = useState<SpaceTriggerType>('cron');
  const [triggerDesc, setTriggerDesc] = useState('每天 08:00');
  const [prompt, setPrompt] = useState('');
  const [submitting, setSubmitting] = useState(false);

  const handleSubmit = async () => {
    if (!name.trim() || !prompt.trim()) {
      toast.warning('请填写自动任务名称与执行指令');
      return;
    }
    const targetAgent = Number(agentId || agents[0]?.agent_id);
    if (!targetAgent) {
      toast.warning('请先在群内添加 AI员工');
      return;
    }
    setSubmitting(true);
    try {
      await spaceApi.createAutomation(spaceId, {
        name: name.trim(),
        agent_id: targetAgent,
        trigger_type: triggerType,
        trigger_description: triggerDesc.trim() || TRIGGER_LABELS[triggerType],
        prompt: prompt.trim(),
        approval_policy: 'wait_approval',
      });
      await cache.refreshAutomations(spaceId);
      setName('');
      setPrompt('');
      onOpenChange(false);
      toast.success('已创建群自动任务');
    } catch (error) {
      toast.error(error instanceof Error ? error.message : '创建自动任务失败');
    } finally {
      setSubmitting(false);
    }
  };

  return (
    <Dialog open={open} onOpenChange={onOpenChange}>
      <DialogContent className="sm:max-w-[480px]">
        <DialogHeader>
          <DialogTitle>新建群自动任务</DialogTitle>
        </DialogHeader>

        <div className="flex flex-col gap-3 py-1">
          <div className="flex flex-col gap-1.5">
            <Label htmlFor="auto-name">任务名称</Label>
            <Input
              id="auto-name"
              value={name}
              onChange={(e) => setName(e.target.value)}
              placeholder="例如：每日设备缺陷早报"
            />
          </div>

          <div className="grid grid-cols-2 gap-3">
            <div className="flex flex-col gap-1.5">
              <Label>执行 AI员工</Label>
              <Select value={agentId} onValueChange={(v) => v && setAgentId(v)}>
                <SelectTrigger className="w-full">
                  <SelectValue>
                    {agents.find((a) => String(a.agent_id) === agentId)?.agent_name ??
                      agents[0]?.agent_name ??
                      '选择 AI员工'}
                  </SelectValue>
                </SelectTrigger>
                <SelectContent>
                  {agents.map((a) => (
                    <SelectItem key={a.agent_id} value={String(a.agent_id)}>
                      {a.agent_name}
                    </SelectItem>
                  ))}
                </SelectContent>
              </Select>
            </div>

            <div className="flex flex-col gap-1.5">
              <Label>触发方式</Label>
              <Select
                value={triggerType}
                onValueChange={(v) => v && setTriggerType(v as SpaceTriggerType)}
              >
                <SelectTrigger className="w-full">
                  <SelectValue>{TRIGGER_LABELS[triggerType]}</SelectValue>
                </SelectTrigger>
                <SelectContent>
                  <SelectItem value="cron">定时计划</SelectItem>
                  <SelectItem value="interval">固定间隔</SelectItem>
                  <SelectItem value="webhook">外部回调</SelectItem>
                  <SelectItem value="once">一次性执行</SelectItem>
                </SelectContent>
              </Select>
            </div>
          </div>

          <div className="flex flex-col gap-1.5">
            <Label htmlFor="auto-trigger">触发节奏</Label>
            <Input
              id="auto-trigger"
              value={triggerDesc}
              onChange={(e) => setTriggerDesc(e.target.value)}
              placeholder="例如：每天 08:00 / 每 30 分钟"
            />
          </div>

          <div className="flex flex-col gap-1.5">
            <Label htmlFor="auto-prompt">执行指令</Label>
            <Textarea
              id="auto-prompt"
              value={prompt}
              onChange={(e) => setPrompt(e.target.value)}
              rows={3}
              placeholder="描述触发时希望 AI员工执行的检查、汇总与交付要求"
            />
          </div>
        </div>

        <DialogFooter>
          <Button type="button" variant="outline" onClick={() => onOpenChange(false)}>
            取消
          </Button>
          <Button type="button" loading={submitting} onClick={() => void handleSubmit()}>
            创建
          </Button>
        </DialogFooter>
      </DialogContent>
    </Dialog>
  );
}
