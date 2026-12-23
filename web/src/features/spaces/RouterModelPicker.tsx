import { useMemo } from 'react';
import type { SessionModelOption } from '@/api/chat';
import type { SpaceThinkingMode } from '@/api/spaces';
import { ModelPicker, type ModelOption } from '@/features/agent-runtime/ModelPicker';
import { routerThinkingCapabilities } from '@/utils/thinkingMode';

export const ROUTER_AUTO_MODEL_LABEL = '自动跟随轻量/群默认模型';

interface Props {
  models: SessionModelOption[];
  modelId: number | null;
  thinkingMode: SpaceThinkingMode;
  onModelChange: (id: number | null) => void;
  onThinkingModeChange: (mode: SpaceThinkingMode) => void;
  disabled?: boolean;
  id?: string;
  ariaLabel?: string;
  align?: 'start' | 'end';
  triggerClassName?: string;
}

/** 协作群路由专用模型与推理等级两级选择器（复用 ModelPicker 交互，支持「自动跟随」）。 */
export function RouterModelPicker({
  models,
  modelId,
  thinkingMode,
  onModelChange,
  onThinkingModeChange,
  disabled,
  id,
  ariaLabel,
  align = 'end',
  triggerClassName,
}: Props) {
  const modelOptions = useMemo<ModelOption[]>(
    () =>
      models.map((m) => ({
        id: m.id,
        label: m.display_name,
        provider: m.provider_name || undefined,
        disabled: !m.selectable,
      })),
    [models],
  );

  const thinkingCapabilities = useMemo(
    () => routerThinkingCapabilities(models, modelId),
    [models, modelId],
  );

  return (
    <ModelPicker
      id={id}
      ariaLabel={ariaLabel}
      variant="field"
      side="bottom"
      align={align}
      models={modelOptions}
      modelId={modelId}
      fallbackLabel={modelId != null ? `模型 #${modelId}` : undefined}
      autoOption={{
        label: ROUTER_AUTO_MODEL_LABEL,
        onSelect: () => onModelChange(null),
      }}
      onModelChange={(nextId) => onModelChange(nextId)}
      thinkingMode={thinkingMode}
      onThinkingModeChange={onThinkingModeChange}
      thinkingCapabilities={thinkingCapabilities}
      disabled={disabled}
      triggerClassName={triggerClassName}
    />
  );
}
