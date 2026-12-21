import { zodResolver } from '@hookform/resolvers/zod';
import { AlertTriangle, Info, Share2 } from 'lucide-react';
import { useState } from 'react';
import { FormProvider, useForm, type FieldErrors } from 'react-hook-form';
import { toast } from 'sonner';
import { z } from 'zod';
import {
  MAX_AGENT_SKILLS,
  type Agent,
  type AvailableModel,
  type BindingsHealth,
} from '@/api/agents';
import { Alert, AlertTitle } from '@/components/ui/alert';
import { Button } from '@/components/ui/button';
import {
  Sheet,
  SheetContent,
  SheetDescription,
  SheetFooter,
  SheetHeader,
  SheetTitle,
} from '@/components/ui/sheet';
import { Skeleton } from '@/components/ui/skeleton';
import { Tabs, TabsList, TabsTrigger } from '@/components/ui/tabs';
import { usePermissions } from '@/features/auth/permissions';
import { OwnerScopeBadge, PublishStatusBadge } from '@/components/ResourceBadges';
import { useAvailableModels } from '@/hooks/useCatalogQueries';
import { useAction } from '@/hooks/useAction';
import { cn } from '@/lib/utils';
import { BasicFields, CapabilityFields } from './AgentFields';
import { ToolUpgradeDialog } from './ToolUpgradeDialog';
import { agentValuesOf, saveAgent, type AgentValues } from './agent';
import { useBindingsHealth, useRefreshAgents, useSelectable, type Selectable } from './queries';

interface Props {
  open: boolean;
  /** 不传则为创建。 */
  current?: Agent;
  sessionKey: number;
  onOpenChange: (open: boolean) => void;
  onPublish?: (agent: Agent) => void;
}

const agentSchema = z.object({
  name: z.string().trim().min(1, '请输入名称').max(128, '最多 128 个字'),
  description: z.string().max(1024, '最多 1024 个字').optional(),
  system_prompt: z.string().trim().min(1, '请输入岗位职责').max(32768, '最多 32768 个字'),
  welcome_message: z.string().max(2048, '最多 2048 个字').optional(),
  default_model_id: z.number().min(1).nullable(),
  thinking_mode: z.enum(['auto', 'disabled', 'enabled', 'low', 'medium', 'high']),
  enabled: z.boolean(),
  scope: z.enum(['tenant', 'platform']).optional(),
  skill_ids: z.array(z.number()).max(MAX_AGENT_SKILLS, `最多关联 ${MAX_AGENT_SKILLS} 个技能`),
  mcp_connections: z.array(
    z.object({
      connection_id: z.number(),
      selection_mode: z.enum(['all', 'selected']),
      allowed_tool_names: z.array(z.string()).optional(),
      approval_mode: z.enum(['inherit', 'read_only', 'controlled_write', 'auto_approve']),
    }),
  ),
});

const FORM_ID = 'agent-form';

/** 创建或编辑 AI员工：基础信息、能力两页共用一张表单，一次保存。 */
export function AgentDrawer({ open, current, sessionKey, onOpenChange, onPublish }: Props) {
  return (
    <Sheet open={open} onOpenChange={onOpenChange}>
      <SheetContent side="right" className="w-full gap-0 p-0 sm:max-w-[640px]">
        <AgentDrawerBody
          key={`${sessionKey}-${current?.id ?? 'create'}`}
          current={current}
          onClose={() => onOpenChange(false)}
          onPublish={onPublish}
        />
      </SheetContent>
    </Sheet>
  );
}

function AgentDrawerBody({
  current,
  onClose,
  onPublish,
}: {
  current?: Agent;
  onClose: () => void;
  onPublish?: (agent: Agent) => void;
}) {
  const { isPlatformAdmin } = usePermissions();
  const refresh = useRefreshAgents();
  const { run, pending } = useAction(refresh);
  const models = useAvailableModels();
  const selectable = useSelectable();
  const health = useBindingsHealth(current?.id);
  const ready = Boolean(models.data && selectable);
  const canPublish = Boolean(
    current &&
    !current.is_system_default &&
    (current.can_publish || current.can_grant) &&
    onPublish,
  );

  return (
    <>
      <SheetHeader className="border-b border-border px-6 py-4 pr-12">
        <div className="flex flex-wrap items-center gap-2">
          <SheetTitle>{current ? current.name : '创建AI员工'}</SheetTitle>
          {current && !current.is_system_default && (
            <>
              <OwnerScopeBadge scope={current.owner_scope} />
              <PublishStatusBadge
                status={current.publish_status}
                version={current.published_version}
              />
            </>
          )}
        </div>
        <SheetDescription className="sr-only">
          配置 AI员工的基础信息、默认模型与关联技能和连接器
        </SheetDescription>
      </SheetHeader>

      <div className="flex-1 overflow-y-auto px-6 py-6">
        {ready ? (
          <AgentForm
            current={current}
            models={models.data!}
            selectable={selectable!}
            health={health.data}
            isPlatformAdmin={isPlatformAdmin}
            pending={pending}
            onSubmit={async (values) => {
              const done = current?.is_system_default
                ? '主控助手已保存'
                : current
                  ? 'AI员工已保存'
                  : 'AI员工已创建';
              if (await run(() => saveAgent(values, current, isPlatformAdmin), done)) onClose();
            }}
          />
        ) : (
          <div className="flex flex-col gap-4">
            <Skeleton className="h-9 w-40" />
            <Skeleton className="h-9 w-full" />
            <Skeleton className="h-20 w-full" />
            <Skeleton className="h-32 w-full" />
          </div>
        )}
      </div>

      <SheetFooter className="flex-row items-center justify-between gap-3 px-6 py-4">
        <div>
          {canPublish && current && (
            <Button
              type="button"
              variant="outline"
              onClick={() => {
                onClose();
                onPublish?.(current);
              }}
            >
              <Share2 className="size-3.5" />
              发布与共享
            </Button>
          )}
        </div>
        <div className="flex items-center gap-3">
          <Button type="button" variant="outline" onClick={onClose}>
            取消
          </Button>
          <Button type="submit" form={FORM_ID} loading={pending} disabled={!ready}>
            {current ? '保存' : '创建'}
          </Button>
        </div>
      </SheetFooter>
    </>
  );
}

interface FormProps {
  current?: Agent;
  models: AvailableModel[];
  selectable: Selectable;
  health?: BindingsHealth;
  isPlatformAdmin: boolean;
  pending: boolean;
  onSubmit: (values: AgentValues) => Promise<void>;
}

function AgentForm({
  current,
  models,
  selectable,
  health,
  isPlatformAdmin,
  pending,
  onSubmit,
}: FormProps) {
  const isSystemDefault = Boolean(current?.is_system_default);
  const [tab, setTab] = useState<'basic' | 'capability'>('basic');
  const { values, lostConnectors } = agentValuesOf(current, selectable.connectors);
  const skillIds = values.skill_ids.filter((id) => selectable.skillIds.has(id));
  const lost = values.skill_ids.length - skillIds.length + lostConnectors;

  const form = useForm<AgentValues>({
    resolver: zodResolver(agentSchema),
    defaultValues: {
      name: values.name ?? '',
      description: values.description ?? '',
      system_prompt: values.system_prompt ?? '',
      welcome_message: values.welcome_message ?? '',
      default_model_id: values.default_model_id ?? null,
      thinking_mode: values.thinking_mode ?? 'auto',
      enabled: values.enabled ?? true,
      scope: values.scope ?? 'tenant',
      skill_ids: skillIds,
      mcp_connections: values.mcp_connections ?? [],
    },
  });

  const showError = (errors: FieldErrors<AgentValues>) => {
    const firstKey = Object.keys(errors)[0];
    setTab(firstKey === 'skill_ids' || firstKey === 'mcp_connections' ? 'capability' : 'basic');
    toast.error('请检查填写的内容');
  };

  return (
    <FormProvider {...form}>
      <form
        id={FORM_ID}
        onSubmit={form.handleSubmit(onSubmit, showError)}
        className="flex flex-col gap-4"
      >
        {lost > 0 && (
          <Alert className="border-[var(--nw-warning-border)] bg-[var(--nw-warning-bg)] text-foreground">
            <AlertTriangle className="text-[var(--nw-warning)]" />
            <AlertTitle className="line-clamp-none">
              {lost} 个已关联的技能或连接器已停用或删除，保存后将移除
            </AlertTitle>
          </Alert>
        )}

        {current && health && health.outdated_count > 0 && (
          <UpgradeAlert agent={current} health={health} />
        )}

        <Tabs value={tab} onValueChange={(next) => setTab(next as 'basic' | 'capability')}>
          <TabsList variant="line" className="mb-2">
            <TabsTrigger value="basic">基础信息</TabsTrigger>
            <TabsTrigger value="capability">能力</TabsTrigger>
          </TabsList>
        </Tabs>

        <div className={cn(tab !== 'basic' && 'hidden')}>
          <BasicFields
            models={models}
            editing={Boolean(current)}
            isSystemDefault={isSystemDefault}
            isPlatformAdmin={isPlatformAdmin}
            disabled={pending}
          />
        </div>
        <div className={cn(tab !== 'capability' && 'hidden')}>
          <CapabilityFields selectable={selectable} disabled={pending} />
        </div>
      </form>
    </FormProvider>
  );
}

function UpgradeAlert({ agent, health }: { agent: Agent; health: BindingsHealth }) {
  const [reviewing, setReviewing] = useState(false);
  return (
    <>
      <Alert className="items-center border-[var(--nw-primary-border)] bg-[var(--nw-primary-subtle)] text-foreground">
        <Info className="text-primary" />
        <div className="col-start-2 flex flex-wrap items-center justify-between gap-2">
          <AlertTitle className="col-start-auto">
            {health.outdated_count} 项已锁定版本的关联依赖有新版本
          </AlertTitle>
          <Button type="button" size="xs" onClick={() => setReviewing(true)}>
            查看并更新
          </Button>
        </div>
      </Alert>
      <ToolUpgradeDialog
        open={reviewing}
        agent={agent}
        items={health.items}
        onOpenChange={setReviewing}
      />
    </>
  );
}
