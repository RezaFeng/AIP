import { useMutation } from '@tanstack/react-query';
import { useState } from 'react';
import { toast } from 'sonner';
import { modelApi, type Model, type ModelParams, type ModelUpdateInput } from '@/api/models';
import { Badge } from '@/components/ui/badge';
import { Button } from '@/components/ui/button';
import {
  Sheet,
  SheetContent,
  SheetDescription,
  SheetFooter,
  SheetHeader,
  SheetTitle,
} from '@/components/ui/sheet';
import { buildCapabilityOverridesPatch, capabilityOverridesEqual } from './labels';
import { ModelOwnerScopeBadge } from './ModelBadges';
import { ModelParamsForm } from './ModelParamsForm';
import { useModelAdminCache } from './queries';
import { describeError, testModel, type TestOutcome } from './testing';
import { TestStatus } from './TestStatus';

interface Props {
  open: boolean;
  model?: Model;
  sessionKey: number;
  onOpenChange: (open: boolean) => void;
}

const FORM_ID = 'edit-model-params';

export function ModelEditDrawer({ open, model, sessionKey, onOpenChange }: Props) {
  return (
    <Sheet open={open} onOpenChange={onOpenChange}>
      <SheetContent side="right" className="w-full gap-0 p-0 sm:max-w-[600px]">
        {model && (
          <ModelEditBody
            key={`${sessionKey}-${model.id}`}
            model={model}
            onClose={() => onOpenChange(false)}
          />
        )}
      </SheetContent>
    </Sheet>
  );
}

function ModelEditBody({ model, onClose }: { model: Model; onClose: () => void }) {
  const cache = useModelAdminCache();
  const readOnly = !model.can_edit;
  const currentOverrides = model.capability_overrides ?? {};
  const nativeCapabilities = model.native_capabilities ?? [];
  const [testOutcome, setTestOutcome] = useState<TestOutcome>();

  const save = useMutation({
    mutationFn: (params: ModelParams) => {
      const patch: ModelUpdateInput = {};
      if (params.display_name !== model.display_name) {
        patch.display_name = params.display_name;
      }
      if (params.model_kind !== model.model_kind) {
        patch.model_kind = params.model_kind;
      }
      if (!capabilityOverridesEqual(params.capability_overrides, currentOverrides)) {
        patch.capability_overrides = buildCapabilityOverridesPatch(
          params.capability_overrides,
          currentOverrides,
        );
      }
      if (params.context_window !== (model.context_window ?? null)) {
        patch.context_window = params.context_window;
      }
      if (params.standard_model !== (model.standard_model ?? null)) {
        patch.standard_model = params.standard_model;
      }
      if (params.max_output_tokens !== (model.max_output_tokens ?? null)) {
        patch.max_output_tokens = params.max_output_tokens;
      }
      if (Object.keys(patch).length === 0) {
        return Promise.resolve(model);
      }
      return modelApi.update(model, patch);
    },
    onSuccess: async () => {
      await cache.refreshModels();
      toast.success('模型配置已保存');
      onClose();
    },
    onError: (error) => {
      toast.error(error.message);
    },
  });

  const handleTest = async () => {
    setTestOutcome({ status: 'testing' });
    const outcome = await testModel(model).catch(describeError);
    setTestOutcome(outcome);
    await cache.refreshModels();
  };

  const initialParams: ModelParams = {
    display_name: model.display_name,
    model_kind: model.model_kind,
    capability_overrides: { ...currentOverrides },
    context_window: model.context_window ?? null,
    standard_model: model.standard_model ?? null,
    max_output_tokens: model.max_output_tokens ?? null,
  };

  const testing = testOutcome?.status === 'testing';

  return (
    <>
      <SheetHeader className="shrink-0 border-b border-border px-6 py-4 pr-12">
        <div className="flex flex-wrap items-center gap-2">
          <SheetTitle className="truncate">{model.display_name}</SheetTitle>
          <ModelOwnerScopeBadge scope={model.owner_scope} />
          {readOnly && (
            <Badge
              variant="outline"
              className="border-border bg-muted font-normal text-muted-foreground"
            >
              只读
            </Badge>
          )}
        </div>
        <div className="mt-1 font-mono text-xs text-muted-foreground">{model.external_id}</div>
        <SheetDescription className="sr-only">
          查看或修改模型显示名称、上下文窗口及能力配置
        </SheetDescription>
      </SheetHeader>

      <div className="flex min-h-0 flex-1 flex-col gap-6 overflow-y-auto px-6 py-6">
        <ModelParamsForm
          id={FORM_ID}
          externalId={model.external_id}
          value={initialParams}
          nativeCapabilities={nativeCapabilities}
          effectiveContextWindow={model.effective_context_window ?? null}
          probedContextWindow={model.probed_context_window ?? null}
          ownerScope={model.owner_scope}
          disabled={readOnly}
          onSubmit={(params) => save.mutate(params)}
        />
      </div>

      <SheetFooter className="shrink-0 flex-row flex-wrap items-center justify-between gap-3 border-t border-border px-6 py-4">
        <div className="flex flex-wrap items-center gap-2">
          {!readOnly && (
            <Button
              type="button"
              variant="outline"
              disabled={model.status !== 1 || testing}
              loading={testing}
              onClick={() => void handleTest()}
            >
              连通性测试
            </Button>
          )}
          {testOutcome && testOutcome.status === 'passed' && (
            <TestStatus status="passed">{`连接正常 ${testOutcome.latency} ms`}</TestStatus>
          )}
          {testOutcome && testOutcome.status === 'failed' && (
            <TestStatus status="failed">{testOutcome.reason}</TestStatus>
          )}
        </div>

        <div className="flex items-center gap-3">
          <Button type="button" variant="outline" onClick={onClose}>
            {readOnly ? '关闭' : '取消'}
          </Button>
          {!readOnly && (
            <Button type="submit" form={FORM_ID} loading={save.isPending}>
              保存
            </Button>
          )}
        </div>
      </SheetFooter>
    </>
  );
}
