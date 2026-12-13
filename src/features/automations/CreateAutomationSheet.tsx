import { useMutation } from '@tanstack/react-query';
import { toast } from 'sonner';
import { automationApi, type AutomationCreateResult } from '@/api/automations';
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
import { AutomationRuleForm } from './AutomationRuleForm';
import {
  useAutomationAgents,
  useAutomationDefaultAgent,
  useAutomationModels,
  useAutomationProjects,
  useRefreshAutomations,
} from './queries';
import { formValuesToCreateInput } from './schedule';

const CREATE_FORM_ID = 'automation-create-form';

interface Props {
  open: boolean;
  sessionKey: number;
  onOpenChange: (open: boolean) => void;
  onCreated: (created: AutomationCreateResult) => void;
}

export function CreateAutomationSheet({ open, sessionKey, onOpenChange, onCreated }: Props) {
  return (
    <Sheet open={open} onOpenChange={onOpenChange}>
      <SheetContent side="right" className="w-full gap-0 p-0 sm:max-w-[560px]">
        <CreateAutomationBody
          key={sessionKey}
          onClose={() => onOpenChange(false)}
          onCreated={onCreated}
        />
      </SheetContent>
    </Sheet>
  );
}

function CreateAutomationBody({
  onClose,
  onCreated,
}: {
  onClose: () => void;
  onCreated: (created: AutomationCreateResult) => void;
}) {
  const refresh = useRefreshAutomations();
  const agents = useAutomationAgents();
  const defaultAgent = useAutomationDefaultAgent();
  const models = useAutomationModels();
  const projects = useAutomationProjects();
  const ready = Boolean(agents.data && models.data);

  const createMutation = useMutation({
    mutationFn: automationApi.create,
    onSuccess: async (created) => {
      toast.success('自动任务已创建');
      await refresh();
      onCreated(created);
      onClose();
    },
    onError: (err) => {
      toast.error(err.message);
    },
  });

  return (
    <>
      <SheetHeader className="border-b border-border px-6 py-4 pr-12">
        <SheetTitle>新建自动任务</SheetTitle>
        <SheetDescription className="sr-only">
          配置自动任务的名称、执行指令、目标 AI员工、审批策略与触发时间
        </SheetDescription>
      </SheetHeader>

      <div className="flex-1 overflow-y-auto px-6 py-6">
        {ready ? (
          <AutomationRuleForm
            formId={CREATE_FORM_ID}
            agents={agents.data!}
            defaultAgentName={defaultAgent.data?.name}
            models={models.data!}
            projects={projects.data ?? []}
            disabled={createMutation.isPending}
            onSubmit={async (values) => {
              await createMutation.mutateAsync(formValuesToCreateInput(values));
            }}
          />
        ) : (
          <div className="flex flex-col gap-4">
            <Skeleton className="h-9 w-full" />
            <Skeleton className="h-24 w-full" />
            <Skeleton className="h-44 w-full" />
            <Skeleton className="h-36 w-full" />
          </div>
        )}
      </div>

      <SheetFooter className="flex-row justify-end gap-3 border-t border-border px-6 py-4">
        <Button
          type="button"
          variant="outline"
          disabled={createMutation.isPending}
          onClick={onClose}
        >
          取消
        </Button>
        <Button
          type="submit"
          form={CREATE_FORM_ID}
          loading={createMutation.isPending}
          disabled={!ready}
        >
          创建
        </Button>
      </SheetFooter>
    </>
  );
}
