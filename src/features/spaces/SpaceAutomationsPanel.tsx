import { ChevronRight, Plus } from 'lucide-react';
import { useMemo, useState } from 'react';
import { toast } from 'sonner';
import type { Agent } from '@/api/agents';
import { spaceApi, type Space, type SpaceAgent, type SpaceAutomation } from '@/api/spaces';
import { EmptyState } from '@/components/EmptyState';
import { Badge } from '@/components/ui/badge';
import { Button } from '@/components/ui/button';
import {
  Dialog,
  DialogContent,
  DialogDescription,
  DialogFooter,
  DialogHeader,
  DialogTitle,
} from '@/components/ui/dialog';
import {
  TONE_BADGE_CLASS,
  TONE_DOT_CLASS,
  type SubagentTone,
} from '@/features/agent-runtime/subagentStatus';
import { AutomationRuleForm } from '@/features/automations/AutomationRuleForm';
import { formValuesToInput, PAUSE_REASON_LABELS } from '@/features/automations/schedule';
import {
  WebhookSecretDialog,
  type WebhookSecretPayload,
} from '@/features/automations/WebhookSecretDialog';
import { cn } from '@/lib/utils';
import { formatTime } from '@/utils/format';
import { useSpaceCache } from './queries';
import { concreteSpaceTierOf, SPACE_DEFAULT_TIER_LABELS } from './spacePolicies';

export function automationStatusView(item: SpaceAutomation): {
  label: string;
  tone: SubagentTone;
  actionLabel: string;
} {
  if ((item.waiting_approval_count ?? 0) > 0 || item.last_dispatch_status === 'waiting_approval') {
    return { label: '待审批', tone: 'warning', actionLabel: '去审批' };
  }
  if (
    item.active_run_id ||
    item.last_dispatch_status === 'running' ||
    item.last_dispatch_status === 'dispatched'
  ) {
    return { label: '运行中', tone: 'running', actionLabel: '查看运行' };
  }
  if (item.state === 'paused' && item.pause_reason === 'consecutive_failures') {
    return { label: '异常暂停', tone: 'error', actionLabel: '修复并启用' };
  }
  if (item.state === 'paused') {
    return { label: '已暂停', tone: 'muted', actionLabel: '详情与记录' };
  }
  if (item.state === 'completed') {
    return { label: '已结束', tone: 'muted', actionLabel: '详情与记录' };
  }
  return { label: '已开启', tone: 'success', actionLabel: '详情与记录' };
}

interface Props {
  spaceId: string;
  space?: Space;
  automations: SpaceAutomation[];
  agents: SpaceAgent[];
  canManage: boolean;
  onOpenDetail: (automationId: string, title: string, tone: SubagentTone) => void;
}

/** 协作群右侧「自动任务」根标签：全覆盖运行中 / 待审批 / 已开启 / 异常暂停 4 类状态与快捷新建。 */
export function SpaceAutomationsPanel({
  spaceId,
  space,
  automations,
  agents,
  canManage,
  onOpenDetail,
}: Props) {
  const [createOpen, setCreateOpen] = useState(false);
  const [webhookSecret, setWebhookSecret] = useState<WebhookSecretPayload | null>(null);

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
              const grantCount = item.standing_grants?.tools?.length ?? 0;
              const footLeft =
                status.tone === 'running'
                  ? '运行中'
                  : status.tone === 'warning'
                    ? '策略：写操作需确认'
                    : status.tone === 'error'
                      ? item.last_triggered_at
                        ? `上次尝试：${formatTime(item.last_triggered_at)}`
                        : `连续失败 ${item.consecutive_failures} 次`
                      : [
                          item.next_run_at ? `下次：${formatTime(item.next_run_at)}` : null,
                          grantCount > 0 ? `常驻授权 ${grantCount} 项` : null,
                        ]
                          .filter(Boolean)
                          .join(' · ');

              const pauseLabel = item.pause_reason ? PAUSE_REASON_LABELS[item.pause_reason] : null;
              const subtitle = [
                item.schedule_summary,
                item.agent_name || (item.agent_id == null ? '群助手' : 'AI员工'),
                item.owner_name || null,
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
                      <span className="truncate text-xs text-muted-foreground">{subtitle}</span>
                    </div>
                    <Badge
                      variant="outline"
                      className={cn('shrink-0 gap-1.5 font-medium', TONE_BADGE_CLASS[status.tone])}
                    >
                      <span className={cn('size-1.5 rounded-full', TONE_DOT_CLASS[status.tone])} />
                      {status.label}
                    </Badge>
                  </div>

                  {(item.description || pauseLabel) && (
                    <p
                      className={cn(
                        'line-clamp-2 text-xs leading-relaxed',
                        status.tone === 'error'
                          ? 'text-[var(--nw-error)]'
                          : 'text-muted-foreground',
                      )}
                    >
                      {status.tone === 'error' && pauseLabel ? pauseLabel : item.description}
                    </p>
                  )}

                  <div className="flex w-full items-center justify-between gap-2 text-xs">
                    <span className="truncate text-[var(--nw-text-tertiary)]">{footLeft}</span>
                    <span
                      className={cn(
                        'inline-flex shrink-0 items-center gap-0.5 font-medium',
                        status.tone === 'warning'
                          ? 'text-[var(--nw-warning-strong)]'
                          : status.tone === 'error'
                            ? 'text-[var(--nw-error)]'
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

      {createOpen && (
        <SpaceAutomationFormDialog
          spaceId={spaceId}
          space={space}
          agents={agents}
          open={createOpen}
          onOpenChange={setCreateOpen}
          onCreatedWebhook={setWebhookSecret}
        />
      )}

      <WebhookSecretDialog payload={webhookSecret} onClose={() => setWebhookSecret(null)} />
    </div>
  );
}

interface SpaceAutomationFormDialogProps {
  spaceId: string;
  space?: Space;
  agents: SpaceAgent[];
  current?: SpaceAutomation;
  open: boolean;
  onOpenChange: (open: boolean) => void;
  onCreatedWebhook?: (payload: WebhookSecretPayload) => void;
  onSaved?: (automation: SpaceAutomation) => void;
}

const SPACE_AUTOMATION_FORM_ID = 'space-automation-form';

/** 协作群自动任务创建 / 编辑弹窗：复用通用 AutomationRuleForm（scope="space"），支持内置「群助手」与专职 AI员工。 */
export function SpaceAutomationFormDialog({
  spaceId,
  space,
  agents,
  current,
  open,
  onOpenChange,
  onCreatedWebhook,
  onSaved,
}: SpaceAutomationFormDialogProps) {
  const cache = useSpaceCache();
  const isEdit = Boolean(current);
  const [submitting, setSubmitting] = useState(false);

  const assistantAgent = useMemo(() => agents.find((a) => a.is_space_assistant), [agents]);
  const specialistAgents = useMemo(
    () => agents.filter((a) => !a.is_space_assistant && a.enabled && a.agent_id != null),
    [agents],
  );
  const formAgents = useMemo<Agent[]>(
    () =>
      specialistAgents.map(
        (a) =>
          ({
            id: a.agent_id as number,
            name: a.name,
            enabled: a.enabled,
          }) as Agent,
      ),
    [specialistAgents],
  );

  const isSpaceAdmin = space?.current_user_role === 'owner' || space?.current_user_role === 'admin';

  const resolveSpaceAutoApprovePolicy = (agentId: number | null) => {
    const target =
      agentId == null ? assistantAgent : specialistAgents.find((a) => a.agent_id === agentId);
    const label = target?.name ?? assistantAgent?.name ?? '群助手';
    const effectiveTier = target?.effective_access_tier
      ? concreteSpaceTierOf(target.effective_access_tier)
      : space?.default_access_tier
        ? concreteSpaceTierOf(space.default_access_tier)
        : undefined;
    const allowed = Boolean(space && isSpaceAdmin && effectiveTier === 'auto_approve');
    return {
      allowed,
      disabledSubtext: !space
        ? '群权限加载中'
        : !isSpaceAdmin
          ? '仅群主或管理员可用'
          : '需目标生效权限为自动审批',
      reason: !space
        ? '正在核验群权限配置，暂不可开启「自动放行」'
        : !isSpaceAdmin
          ? '仅群主或管理员可为群自动任务开启「自动放行」'
          : `目标「${label}」在群内生效权限为「${
              effectiveTier ? SPACE_DEFAULT_TIER_LABELS[effectiveTier] : '非自动审批'
            }」，仅当生效权限为「自动审批」时才可开启「自动放行」`,
    };
  };

  return (
    <Dialog open={open} onOpenChange={onOpenChange}>
      <DialogContent className="sm:max-w-[560px]">
        <DialogHeader>
          <DialogTitle>{isEdit ? '编辑群自动任务' : '新建群自动任务'}</DialogTitle>
          <DialogDescription className="sr-only">
            配置协作群自动任务的执行指令、执行 AI员工、审批策略与触发规则
          </DialogDescription>
        </DialogHeader>

        <div className="max-h-[68vh] overflow-y-auto py-1 pr-1">
          <AutomationRuleForm
            key={`${current?.id ?? 'new'}-${current?.version ?? 0}`}
            formId={SPACE_AUTOMATION_FORM_ID}
            scope="space"
            current={current}
            agents={formAgents}
            defaultAgentName={assistantAgent?.name ?? '群助手'}
            disabled={submitting}
            resolveSpaceAutoApprovePolicy={resolveSpaceAutoApprovePolicy}
            onSubmit={async (values) => {
              setSubmitting(true);
              try {
                const payload = formValuesToInput(values);
                if (current) {
                  const updated = await spaceApi.updateAutomation(spaceId, current, payload);
                  await cache.refreshAutomationDetail(spaceId, current.id);
                  onSaved?.(updated);
                  onOpenChange(false);
                  toast.success('已更新群自动任务');
                } else {
                  const created = await spaceApi.createAutomation(spaceId, payload);
                  await cache.refreshAutomations(spaceId);
                  onSaved?.(created);
                  onOpenChange(false);
                  toast.success('已创建群自动任务');
                  if (created.webhook_secret && created.webhook) {
                    onCreatedWebhook?.({
                      automationName: created.name,
                      webhook: created.webhook,
                      secret: created.webhook_secret,
                    });
                  }
                }
              } catch (error) {
                toast.error(
                  error instanceof Error
                    ? error.message
                    : isEdit
                      ? '更新自动任务失败'
                      : '创建自动任务失败',
                );
              } finally {
                setSubmitting(false);
              }
            }}
          />
        </div>

        <DialogFooter>
          <Button
            type="button"
            variant="outline"
            disabled={submitting}
            onClick={() => onOpenChange(false)}
          >
            取消
          </Button>
          <Button type="submit" form={SPACE_AUTOMATION_FORM_ID} loading={submitting}>
            {isEdit ? '保存' : '创建'}
          </Button>
        </DialogFooter>
      </DialogContent>
    </Dialog>
  );
}
