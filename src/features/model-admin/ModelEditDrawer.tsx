import { useMutation } from '@tanstack/react-query';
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
import { OwnerScopeBadge, PublishStatusBadge } from '@/features/governance/labels';
import {
  buildCapabilityOverridesPatch,
  capabilityLabels,
  capabilityOverridesEqual,
} from './labels';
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
  const readOnly = !model.can_edit;
  const currentOverrides = model.capability_overrides ?? {};
  const nativeCapabilities = model.native_capabilities ?? [];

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
    capability_overrides: { ...currentOverrides },
    context_window: model.context_window ?? null,
    standard_model: model.standard_model ?? null,
    max_output_tokens: model.max_output_tokens ?? null,
  };

  return (
    <>
      <SheetHeader className="border-b border-border px-6 py-4 pr-12">
        <div className="flex flex-wrap items-center gap-2">
          <SheetTitle>
            {readOnly ? '查看参数' : '编辑参数'} · {model.display_name}
          </SheetTitle>
          <OwnerScopeBadge scope={model.owner_scope} />
          <PublishStatusBadge status={model.publish_status} version={model.published_version} />
        </div>
        <SheetDescription className="sr-only">
          查看或修改模型显示名称、模态、原生与覆写能力及上下文长度
        </SheetDescription>
      </SheetHeader>

      <div className="flex flex-1 flex-col gap-6 overflow-y-auto px-6 py-6">
        <ModelParamsForm
          id={FORM_ID}
          externalId={model.external_id}
          value={initialParams}
          nativeCapabilities={nativeCapabilities}
          effectiveContextWindow={model.effective_context_window ?? null}
          disabled={readOnly}
          onSubmit={(params) => save.mutate(params)}
        />

        <div className="flex flex-col gap-2 rounded-lg border border-border bg-[var(--nw-surface-muted)] p-4">
          <span className="text-xs font-medium text-foreground">
            Pydantic AI 原生推导能力（只读底座）
          </span>
          <div className="flex flex-wrap items-center gap-1.5 text-sm text-muted-foreground">
            {nativeCapabilities.length ? (
              nativeCapabilities.map((c) => (
                <Badge
                  key={c}
                  variant="outline"
                  className="border-border bg-card font-normal text-foreground"
                >
                  {capabilityLabels[c]}
                </Badge>
              ))
            ) : (
              <span className="text-xs text-[var(--nw-text-tertiary)]">
                暂无原生推导能力，可通过上方人工覆写显式开启
              </span>
            )}
          </div>
        </div>
      </div>

      <SheetFooter className="flex-row justify-end gap-3 px-6 py-4">
        <Button type="button" variant="outline" onClick={onClose}>
          {readOnly ? '关闭' : '取消'}
        </Button>
        {!readOnly && (
          <Button type="submit" form={FORM_ID} loading={save.isPending}>
            保存
          </Button>
        )}
      </SheetFooter>
    </>
  );
}
