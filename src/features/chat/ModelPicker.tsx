import { ChevronUp } from 'lucide-react';
import { Fragment, useState } from 'react';
import { toast } from 'sonner';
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
import type { AgentSummary } from './queries';
import { reasoningLabels, useReasoning, type ReasoningLevel } from './reasoning';

export interface ModelOption {
  id: number;
  label: string;
  /** 供应商名称，用于分组；缺省时不分组。 */
  provider?: string;
  disabled?: boolean;
}

interface Props {
  agent: AgentSummary;
  models: ModelOption[];
  modelId?: number;
  onModelChange: (id: number) => void;
  disabled?: boolean;
}

const levels: ReasoningLevel[] = ['auto', 'off', 'low', 'medium', 'high'];

/** 输入框右下角：模型与推理等级两级菜单，按钮显示“模型 · 推理等级”。 */
export function ModelPicker({ agent, models, modelId, onModelChange, disabled }: Props) {
  const reasoning = useReasoning(agent);
  const current = models.find((m) => m.id === modelId);
  const [open, setOpen] = useState(false);

  const providers = [...new Set(models.map((m) => m.provider ?? ''))];

  const changeLevel = (level: ReasoningLevel) =>
    reasoning.change(level).catch((error: Error) => toast.error(error.message));

  return (
    <DropdownMenu open={open} onOpenChange={setOpen}>
      <DropdownMenuTrigger
        disabled={disabled}
        render={
          <Button
            type="button"
            variant="ghost"
            size="sm"
            title={current?.label}
            className="h-8 max-w-full min-w-0 shrink gap-1.5 px-2 text-xs font-normal text-muted-foreground hover:text-foreground @sm/composer:max-w-[240px] @sm/composer:px-2.5"
          />
        }
      >
        <span className="min-w-0 truncate font-medium text-foreground">
          {current?.label ?? '选择模型'}
        </span>
        {reasoning.level && (
          <span className="shrink-0 rounded bg-muted px-1.5 py-0.5 text-[11px] text-muted-foreground">
            {reasoningLabels[reasoning.level]}
          </span>
        )}
        <ChevronUp
          className={cn(
            'size-3.5 shrink-0 transition-transform duration-200',
            open && 'rotate-180',
          )}
        />
      </DropdownMenuTrigger>
      <DropdownMenuContent side="top" align="end" className="w-56 max-w-[calc(100vw-1rem)]">
        <DropdownMenuSub>
          <DropdownMenuSubTrigger className="justify-between gap-3">
            <span>模型</span>
            <span className="max-w-28 truncate text-xs text-muted-foreground">
              {current?.label ?? '选择模型'}
            </span>
          </DropdownMenuSubTrigger>
          <DropdownMenuSubContent className="max-h-72 w-56 max-w-[calc(100vw-1rem)]">
            <DropdownMenuRadioGroup
              value={modelId !== undefined ? String(modelId) : ''}
              onValueChange={(value) => onModelChange(Number(value))}
            >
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
                      <DropdownMenuRadioItem key={m.id} value={String(m.id)} disabled={m.disabled}>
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
          <DropdownMenuSubTrigger disabled={!reasoning.editable} className="justify-between gap-3">
            <span>推理等级</span>
            <span className="text-xs text-muted-foreground">
              {reasoning.level ? reasoningLabels[reasoning.level] : '跟随 AI员工'}
            </span>
          </DropdownMenuSubTrigger>
          <DropdownMenuSubContent className="w-40 max-w-[calc(100vw-1rem)]">
            <DropdownMenuRadioGroup
              value={reasoning.level ?? ''}
              onValueChange={(value) => void changeLevel(value as ReasoningLevel)}
            >
              {levels.map((level, index) => (
                <Fragment key={level}>
                  {index === 2 && <DropdownMenuSeparator />}
                  <DropdownMenuRadioItem value={level}>
                    {reasoningLabels[level]}
                  </DropdownMenuRadioItem>
                </Fragment>
              ))}
            </DropdownMenuRadioGroup>
          </DropdownMenuSubContent>
        </DropdownMenuSub>
      </DropdownMenuContent>
    </DropdownMenu>
  );
}
