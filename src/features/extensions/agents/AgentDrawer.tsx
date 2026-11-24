import { zodResolver } from '@hookform/resolvers/zod';
import { AlertTriangle, Info } from 'lucide-react';
import { useState } from 'react';
import { FormProvider, useForm, type FieldErrors } from 'react-hook-form';
import { toast } from 'sonner';
import { z } from 'zod';
import {
  MAX_AGENT_SKILLS,
  type Agent,
  type AvailableModel,
  type ToolUpgradePreview,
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
import { useAvailableModels } from '@/features/chat/queries';
import { useAction } from '@/hooks/useAction';
import { cn } from '@/lib/utils';
import { BasicFields, CapabilityFields } from './AgentFields';
import { ToolUpgradeModal } from './ToolUpgradeModal';
import { agentValuesOf, pinnedVersionsOf, saveAgent, type AgentValues } from './agent';
import { useRefreshAgents, useSelectable, useToolUpgrades, type Selectable } from './queries';

interface Props {
  open: boolean;
  /** 不传则为创建。 */
  current?: Agent;
  sessionKey: number;
  onOpenChange: (open: boolean) => void;
}

const agentSchema = z.object({
  name: z.string().trim().min(1, '请输入名称').max(128, '最多 128 个字'),
  description: z.string().max(1024, '最多 1024 个字').optional(),
  system_prompt: z.string().trim().min(1, '请输入岗位职责').max(32768, '最多 32768 个字'),
  welcome_message: z.string().max(2048, '最多 2048 个字').optional(),
  default_model_id: z.number({ error: '请选择默认模型' }).min(1, '请选择默认模型'),
  enabled: z.boolean(),
  skill_ids: z.array(z.number()).max(MAX_AGENT_SKILLS, `最多关联 ${MAX_AGENT_SKILLS} 个技能`),
  connector_ids: z.array(z.number()),
});

const FORM_ID = 'agent-form';

/** 创建或编辑 AI员工：基础信息、能力两页共用一张表单，一次保存。 */
export function AgentDrawer({ open, current, sessionKey, onOpenChange }: Props) {
  return (
    <Sheet open={open} onOpenChange={onOpenChange}>
      <SheetContent side="right" className="w-full gap-0 p-0 sm:max-w-[640px]">
        <AgentDrawerBody
          key={`${sessionKey}-${current?.id ?? 'create'}`}
          current={current}
          onClose={() => onOpenChange(false)}
        />
      </SheetContent>
    </Sheet>
  );
}

function AgentDrawerBody({ current, onClose }: { current?: Agent; onClose: () => void }) {
  const refresh = useRefreshAgents();
  const { run, pending } = useAction(refresh);
  const models = useAvailableModels();
  const selectable = useSelectable();
  // 编辑时需先取得已关联工具的固定版本：保存沿用固定版本，升级另行确认
  const upgrades = useToolUpgrades(current?.id);
  const ready = Boolean(models.data && selectable && (!current || upgrades.data));

  return (
    <>
      <SheetHeader className="border-b border-border px-6 py-4 pr-12">
        <SheetTitle>{current ? current.name : '创建AI员工'}</SheetTitle>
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
            upgrades={upgrades.data}
            pending={pending}
            onSubmit={async (values) => {
              const done = current ? 'AI员工已保存' : 'AI员工已创建';
              const context = {
                connectors: selectable!.connectors,
                pinned: pinnedVersionsOf(upgrades.data),
              };
              if (await run(() => saveAgent(values, context, current), done)) onClose();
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

      <SheetFooter className="flex-row justify-end gap-3 px-6 py-4">
        <Button type="button" variant="outline" onClick={onClose}>
          取消
        </Button>
        <Button type="submit" form={FORM_ID} loading={pending} disabled={!ready}>
          {current ? '保存' : '创建'}
        </Button>
      </SheetFooter>
    </>
  );
}

interface FormProps {
  current?: Agent;
  models: AvailableModel[];
  selectable: Selectable;
  upgrades?: ToolUpgradePreview;
  pending: boolean;
  onSubmit: (values: AgentValues) => Promise<void>;
}

function AgentForm({ current, models, selectable, upgrades, pending, onSubmit }: FormProps) {
  const [tab, setTab] = useState<'basic' | 'capability'>('basic');
  const defaultModel = models.find((m) => m.selectable)?.id;
  const { values, lostTools } = agentValuesOf(current, defaultModel, selectable.connectors);
  // 已关联但现在不可用（停用、删除或不再公开）的技能与工具：后端不允许保存，打开时剔除并提示
  const skillIds = values.skill_ids.filter((id) => selectable.skillIds.has(id));
  const lost = values.skill_ids.length - skillIds.length + lostTools;

  const form = useForm<AgentValues>({
    resolver: zodResolver(agentSchema),
    defaultValues: {
      name: values.name ?? '',
      description: values.description ?? '',
      system_prompt: values.system_prompt ?? '',
      welcome_message: values.welcome_message ?? '',
      default_model_id: values.default_model_id ?? 0,
      enabled: values.enabled ?? true,
      skill_ids: skillIds,
      connector_ids: values.connector_ids ?? [],
    },
  });

  /** 校验未通过时切到第一个出错字段所在的页。 */
  const showError = (errors: FieldErrors<AgentValues>) => {
    const firstKey = Object.keys(errors)[0];
    setTab(firstKey === 'skill_ids' || firstKey === 'connector_ids' ? 'capability' : 'basic');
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
              {lost} 个已关联的技能或工具已停用或删除，保存后将移除
            </AlertTitle>
          </Alert>
        )}

        {current && upgrades && <UpgradeAlert agent={current} preview={upgrades} />}

        <Tabs value={tab} onValueChange={(next) => setTab(next as 'basic' | 'capability')}>
          <TabsList
            variant="line"
            className="mb-2 h-auto w-full justify-start gap-6 border-b border-border p-0"
          >
            <TabsTrigger
              value="basic"
              className="h-auto flex-none rounded-none px-0 pt-1 pb-2.5 text-sm data-[state=active]:text-primary after:bg-primary group-data-[orientation=horizontal]/tabs:after:bottom-0"
            >
              基础信息
            </TabsTrigger>
            <TabsTrigger
              value="capability"
              className="h-auto flex-none rounded-none px-0 pt-1 pb-2.5 text-sm data-[state=active]:text-primary after:bg-primary group-data-[orientation=horizontal]/tabs:after:bottom-0"
            >
              能力
            </TabsTrigger>
          </TabsList>
        </Tabs>

        <div className={cn(tab !== 'basic' && 'hidden')}>
          <BasicFields models={models} editing={Boolean(current)} disabled={pending} />
        </div>
        <div className={cn(tab !== 'capability' && 'hidden')}>
          <CapabilityFields selectable={selectable} disabled={pending} />
        </div>
      </form>
    </FormProvider>
  );
}

/** 已关联工具有新版本时提示，查看变化并勾选后更新（不影响表单中尚未保存的修改）。 */
function UpgradeAlert({ agent, preview }: { agent: Agent; preview: ToolUpgradePreview }) {
  const [reviewing, setReviewing] = useState(false);
  const items = preview.items.filter((i) => i.changed && i.callability.status !== 'blocked');
  if (!items.length) return null;

  return (
    <>
      <Alert className="items-center border-[var(--nw-primary-border)] bg-[var(--nw-primary-subtle)] text-foreground">
        <Info className="text-primary" />
        <div className="col-start-2 flex flex-wrap items-center justify-between gap-2">
          <AlertTitle className="col-start-auto">{items.length} 个工具有新版本</AlertTitle>
          <Button type="button" size="xs" onClick={() => setReviewing(true)}>
            查看并更新
          </Button>
        </div>
      </Alert>
      <ToolUpgradeModal
        open={reviewing}
        agent={agent}
        preview={preview}
        items={items}
        onOpenChange={setReviewing}
      />
    </>
  );
}
