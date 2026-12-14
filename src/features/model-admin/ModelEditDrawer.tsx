import { useMutation } from '@tanstack/react-query';
import { toast } from 'sonner';
import { modelApi, type Model, type ModelParams } from '@/api/models';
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
import { capabilityLabels, effectiveCapabilitiesOf, toCapabilityOverrides } from './labels';
import { ModelParamsForm } from './ModelParamsForm';
import { useModelAdminCache } from './queries';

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

  const save = useMutation({
    mutationFn: (params: ModelParams) =>
      modelApi.update(model, {
        display_name: params.display_name,
        model_kind: params.model_kind,
        capability_overrides: toCapabilityOverrides(
          params.capabilities,
          model.verified_capabilities,
        ),
        context_window: params.context_window,
        standard_model: params.standard_model,
        max_output_tokens: params.max_output_tokens,
      }),
    onSuccess: async () => {
      await cache.refreshModels();
      toast.success('模型参数已保存');
      onClose();
    },
    onError: (error) => {
      toast.error(error.message);
    },
  });

  const initialParams: ModelParams = {
    display_name: model.display_name,
    model_kind: model.model_kind,
    capabilities: effectiveCapabilitiesOf(model),
    context_window: model.context_window ?? null,
    standard_model: model.standard_model ?? null,
    max_output_tokens: model.max_output_tokens ?? null,
  };

  return (
    <>
      <SheetHeader className="border-b border-border px-6 py-4 pr-12">
        <SheetTitle>编辑参数 · {model.display_name}</SheetTitle>
        <SheetDescription className="sr-only">
          修改模型显示名称、模态、能力与上下文长度
        </SheetDescription>
      </SheetHeader>

      <div className="flex flex-1 flex-col gap-6 overflow-y-auto px-6 py-6">
        <ModelParamsForm
          id={FORM_ID}
          externalId={model.external_id}
          value={initialParams}
          effectiveContextWindow={model.effective_context_window ?? null}
          onSubmit={(params) => save.mutate(params)}
        />

        <div className="flex flex-wrap items-center gap-2 text-sm text-muted-foreground">
          <span>已验证能力</span>
          {model.verified_capabilities.length ? (
            model.verified_capabilities.map((c) => (
              <Badge
                key={c}
                variant="outline"
                className="border-[var(--nw-success-border)] bg-[var(--nw-success-bg)] font-normal text-[var(--nw-success)]"
              >
                {capabilityLabels[c]}
              </Badge>
            ))
          ) : (
            <span className="text-[var(--nw-text-tertiary)]">暂无，请在列表中执行测试</span>
          )}
        </div>
      </div>

      <SheetFooter className="flex-row justify-end gap-3 px-6 py-4">
        <Button type="button" variant="outline" onClick={onClose}>
          取消
        </Button>
        <Button type="submit" form={FORM_ID} loading={save.isPending}>
          保存
        </Button>
      </SheetFooter>
    </>
  );
}
