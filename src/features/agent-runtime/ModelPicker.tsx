import { ChevronDown, ChevronUp } from 'lucide-react';
import { Fragment, memo, useState } from 'react';
import type { ThinkingMode } from '@/api/agents';
import { Button } from '@/components/ui/button';
import {
  DropdownMenu,
  DropdownMenuContent,
  DropdownMenuGroup,
  DropdownMenuLabel,
  DropdownMenuRadioGroup,
  DropdownMenuRadioItem,
  DropdownMenuSeparator,
  DropdownMenuSub,
  DropdownMenuSubContent,
  DropdownMenuSubTrigger,
  DropdownMenuTrigger,
} from '@/components/ui/dropdown-menu';
import { cn } from '@/lib/utils';
import {
  normalizeThinkingMode,
  reasoningLabels,
  type ModelThinkingCapabilities,
} from '@/utils/thinkingMode';

export interface ModelOption {
  id: number;
  label: string;
  /** 供应商名称，用于分组；缺省时不分组。 */
  provider?: string;
  disabled?: boolean;
}

export interface ModelPickerAutoOption {
  label: string;
  onSelect: () => void;
}

interface Props {
  models: ModelOption[];
  modelId?: number | null;
  onModelChange: (id: number) => void;
  autoOption?: ModelPickerAutoOption;
  /** 当 modelId 非空但未在 models 中找到时的兜底显示名。 */
  fallbackLabel?: string;
  thinkingMode?: ThinkingMode;
  onThinkingModeChange?: (mode: ThinkingMode) => void;
  thinkingCapabilities?: ModelThinkingCapabilities;
  modelDisabled?: boolean;
  thinkingDisabled?: boolean;
  disabled?: boolean;
  /** 'composer'：底部工具栏无边框向上展开；'field'：表单/设置页边框向下展开。 */
  variant?: 'composer' | 'field';
  side?: 'top' | 'bottom';
  align?: 'start' | 'end';
  id?: string;
  ariaLabel?: string;
  triggerClassName?: string;
}

const AUTO_MODEL_VALUE = '__auto__';

const DEFAULT_THINKING_CAPABILITIES: ModelThinkingCapabilities = {
  supportsReasoning: false,
  supportsReasoningEffort: false,
};

const EFFORT_MODES: readonly ThinkingMode[] = ['auto', 'disabled', 'low', 'medium', 'high'];
const BINARY_MODES: readonly ThinkingMode[] = ['auto', 'disabled', 'enabled'];

/** 模型与推理等级两级菜单，按钮显示“模型名 + 推理等级”。 */
export const ModelPicker = memo(function ModelPicker({
  models,
  modelId,
  onModelChange,
  autoOption,
  fallbackLabel,
  thinkingMode = 'auto',
  onThinkingModeChange,
  thinkingCapabilities = DEFAULT_THINKING_CAPABILITIES,
  modelDisabled,
  thinkingDisabled,
  disabled,
  variant = 'composer',
  side,
  align,
  id,
  ariaLabel,
  triggerClassName,
}: Props) {
  const current = modelId != null ? models.find((m) => m.id === modelId) : undefined;
  const displayLabel =
    modelId == null
      ? (autoOption?.label ?? '选择模型')
      : (current?.label ?? fallbackLabel ?? '选择模型');
  const [open, setOpen] = useState(false);

  const providers = [...new Set(models.map((m) => m.provider ?? ''))];
  const { supportsReasoning, supportsReasoningEffort } = thinkingCapabilities;
  const resolvedThinkingMode = normalizeThinkingMode(thinkingMode, thinkingCapabilities);
  const thinkingOptions = supportsReasoningEffort ? EFFORT_MODES : BINARY_MODES;
  const canEditThinking = supportsReasoning && Boolean(onThinkingModeChange) && !thinkingDisabled;
  const isField = variant === 'field';
  const menuSide = side ?? (isField ? 'bottom' : 'top');
  const menuAlign = align ?? 'end';
  const ChevronIcon = isField ? ChevronDown : ChevronUp;

  return (
    <DropdownMenu open={open} onOpenChange={setOpen}>
      <DropdownMenuTrigger
        disabled={disabled}
        render={
          <Button
            id={id}
            type="button"
            variant={isField ? 'outline' : 'ghost'}
            size="sm"
            title={displayLabel}
            aria-label={ariaLabel}
            className={cn(
              isField
                ? 'h-9 max-w-full min-w-0 justify-between gap-2 border-input bg-transparent px-3 text-sm font-normal text-foreground shadow-xs hover:bg-accent hover:text-accent-foreground'
                : 'h-8 max-w-full min-w-0 shrink gap-1.5 px-2 text-xs font-normal text-muted-foreground hover:text-foreground @sm/composer:max-w-[240px] @sm/composer:px-2.5',
              triggerClassName,
            )}
          />
        }
      >
        {isField ? (
          <span className="flex min-w-0 flex-1 items-center gap-1.5 text-left">
            <span className="min-w-0 truncate">{displayLabel}</span>
            {supportsReasoning && (
              <span className="shrink-0 rounded bg-muted px-1.5 py-0.5 text-[11px] leading-none text-muted-foreground">
                {reasoningLabels[resolvedThinkingMode]}
              </span>
            )}
          </span>
        ) : (
          <>
            <span className="min-w-0 truncate font-medium text-foreground">{displayLabel}</span>
            {supportsReasoning && (
              <span className="shrink-0 rounded bg-muted px-1.5 py-0.5 text-[11px] text-muted-foreground">
                {reasoningLabels[resolvedThinkingMode]}
              </span>
            )}
          </>
        )}
        <ChevronIcon
          className={cn(
            'size-3.5 shrink-0 transition-transform duration-200',
            isField && 'text-muted-foreground',
            open && 'rotate-180',
          )}
        />
      </DropdownMenuTrigger>
      <DropdownMenuContent
        side={menuSide}
        align={menuAlign}
        className="w-56 max-w-[calc(100vw-1rem)]"
      >
        <DropdownMenuSub>
          <DropdownMenuSubTrigger disabled={modelDisabled} className="justify-between gap-3">
            <span>模型</span>
            <span className="max-w-28 truncate text-xs text-muted-foreground">{displayLabel}</span>
          </DropdownMenuSubTrigger>
          <DropdownMenuSubContent
            className={cn('max-h-72 max-w-[calc(100vw-1rem)]', autoOption ? 'w-60' : 'w-56')}
          >
            <DropdownMenuRadioGroup
              value={modelId != null ? String(modelId) : autoOption ? AUTO_MODEL_VALUE : ''}
              onValueChange={(value) => {
                if (value === AUTO_MODEL_VALUE) {
                  if (modelId != null) autoOption?.onSelect();
                  return;
                }
                const nextId = Number(value);
                if (Number.isFinite(nextId) && nextId !== modelId) onModelChange(nextId);
              }}
            >
              {autoOption && (
                <>
                  <DropdownMenuRadioItem value={AUTO_MODEL_VALUE} closeOnClick>
                    <span className="truncate">{autoOption.label}</span>
                  </DropdownMenuRadioItem>
                  {models.length > 0 && <DropdownMenuSeparator />}
                </>
              )}
              {providers.map((provider, groupIndex) => {
                const groupModels = models.filter((m) => (m.provider ?? '') === provider);
                if (!groupModels.length) return null;
                return (
                  <DropdownMenuGroup key={provider || `_default_${groupIndex}`}>
                    {groupIndex > 0 && <DropdownMenuSeparator />}
                    {provider && (
                      <DropdownMenuLabel className="text-xs text-muted-foreground">
                        {provider}
                      </DropdownMenuLabel>
                    )}
                    {groupModels.map((m) => (
                      <DropdownMenuRadioItem
                        key={m.id}
                        value={String(m.id)}
                        disabled={m.disabled}
                        closeOnClick
                      >
                        <span className="truncate">{m.label}</span>
                      </DropdownMenuRadioItem>
                    ))}
                  </DropdownMenuGroup>
                );
              })}
            </DropdownMenuRadioGroup>
          </DropdownMenuSubContent>
        </DropdownMenuSub>

        <DropdownMenuSub>
          <DropdownMenuSubTrigger disabled={!canEditThinking} className="justify-between gap-3">
            <span>推理等级</span>
            <span className="text-xs text-muted-foreground">
              {supportsReasoning ? reasoningLabels[resolvedThinkingMode] : '不支持'}
            </span>
          </DropdownMenuSubTrigger>
          <DropdownMenuSubContent className="w-40 max-w-[calc(100vw-1rem)]">
            <DropdownMenuRadioGroup
              value={resolvedThinkingMode}
              onValueChange={(value) => {
                const nextMode = value as ThinkingMode;
                if (nextMode !== resolvedThinkingMode) onThinkingModeChange?.(nextMode);
              }}
            >
              {thinkingOptions.map((mode, index) => (
                <Fragment key={mode}>
                  {supportsReasoningEffort && index === 2 && <DropdownMenuSeparator />}
                  <DropdownMenuRadioItem value={mode} closeOnClick>
                    {reasoningLabels[mode]}
                  </DropdownMenuRadioItem>
                </Fragment>
              ))}
            </DropdownMenuRadioGroup>
          </DropdownMenuSubContent>
        </DropdownMenuSub>
      </DropdownMenuContent>
    </DropdownMenu>
  );
});
