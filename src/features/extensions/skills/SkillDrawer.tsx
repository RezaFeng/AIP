import { Controller, useForm, useWatch } from 'react-hook-form';
import { toast } from 'sonner';
import type { SkillSettings, SkillSummary } from '@/api/extensions';
import { MultiSelect } from '@/components/MultiSelect';
import { Button } from '@/components/ui/button';
import { Input } from '@/components/ui/input';
import { Label } from '@/components/ui/label';
import { RadioGroup, RadioGroupItem } from '@/components/ui/radio-group';
import {
  Sheet,
  SheetContent,
  SheetDescription,
  SheetFooter,
  SheetHeader,
  SheetTitle,
} from '@/components/ui/sheet';
import { Switch } from '@/components/ui/switch';
import { useAction } from '@/hooks/useAction';
import { FieldHint, PendingLabel, visibilityOptions } from '../ExtensionsLayout';
import { changeSettings } from './publish';
import { useRefreshSkills } from './queries';

interface Props {
  open: boolean;
  skill?: SkillSummary;
  sessionKey: number;
  onOpenChange: (open: boolean) => void;
}

/** 编辑技能：技能标识与描述来自技能包（只读），可修改启用状态与可见范围。 */
export function SkillDrawer({ open, skill, sessionKey, onOpenChange }: Props) {
  return (
    <Sheet open={open} onOpenChange={onOpenChange}>
      <SheetContent side="right" className="w-full gap-0 p-0 sm:max-w-[640px]">
        {skill && (
          <SkillDrawerBody
            key={`${sessionKey}-${skill.id}`}
            skill={skill}
            onClose={() => onOpenChange(false)}
          />
        )}
      </SheetContent>
    </Sheet>
  );
}

const FORM_ID = 'skill-settings-form';

function SkillDrawerBody({ skill, onClose }: { skill: SkillSummary; onClose: () => void }) {
  const refresh = useRefreshSkills();
  const { run, pending } = useAction(refresh);
  const form = useForm<SkillSettings>({
    defaultValues: { enabled: skill.enabled, visibility: skill.visibility },
  });
  const visibility = useWatch({ control: form.control, name: 'visibility' });

  const save = async (values: SkillSettings) => {
    const changes: Partial<SkillSettings> = {};
    if (values.enabled !== skill.enabled) changes.enabled = values.enabled;
    if (values.visibility !== skill.visibility) changes.visibility = values.visibility;
    if (!Object.keys(changes).length) {
      toast.info('没有需要保存的修改');
      return;
    }
    if (await run(() => changeSettings(skill, changes), '技能已保存')) onClose();
  };

  return (
    <>
      <SheetHeader className="border-b border-border px-6 py-4 pr-12">
        <SheetTitle>{skill.name}</SheetTitle>
        <SheetDescription className="sr-only">
          查看技能详情并调整启用状态与可见范围
        </SheetDescription>
      </SheetHeader>

      <div className="flex-1 overflow-y-auto px-6 py-6">
        <form id={FORM_ID} onSubmit={form.handleSubmit(save)} className="flex flex-col gap-5">
          {/* 显示名称默认与技能标识相同；后端暂不能单独保存，先只读占位 */}
          <div className="flex flex-col gap-2">
            <Label htmlFor="skill-display-name">
              <PendingLabel label="显示名称" />
            </Label>
            <Input id="skill-display-name" value={skill.name} disabled />
          </div>

          <div className="flex flex-col gap-1.5">
            <FieldHint label="技能标识" hint="技能包中的名称，AI员工据此调用，不可修改。" />
            <div className="font-mono text-sm text-foreground">{skill.name}</div>
          </div>

          <div className="flex flex-col gap-1.5">
            <Label>描述</Label>
            <p className="text-sm text-muted-foreground">{skill.description || '—'}</p>
          </div>

          <div className="flex flex-col gap-2">
            <FieldHint htmlFor="skill-enabled" label="启用" hint="启用后，AI员工才能选用该技能。" />
            <Controller
              control={form.control}
              name="enabled"
              render={({ field }) => (
                <div>
                  <Switch
                    id="skill-enabled"
                    disabled={pending}
                    checked={field.value}
                    onCheckedChange={field.onChange}
                  />
                </div>
              )}
            />
          </div>

          <div className="flex flex-col gap-2">
            <Label>可见范围</Label>
            <Controller
              control={form.control}
              name="visibility"
              render={({ field }) => (
                <RadioGroup
                  disabled={pending}
                  value={field.value}
                  onValueChange={field.onChange}
                  className="flex flex-wrap gap-4 pt-1"
                >
                  {visibilityOptions.map((option) => {
                    const id = `skill-visibility-${option.value}`;
                    return (
                      <Label key={option.value} htmlFor={id} className="cursor-pointer font-normal">
                        <RadioGroupItem id={id} value={option.value} />
                        <span>{option.label}</span>
                      </Label>
                    );
                  })}
                </RadioGroup>
              )}
            />
          </div>

          {visibility === 'public' && (
            <div className="flex flex-col gap-2">
              <Label>
                <PendingLabel label="单位授权" />
              </Label>
              <MultiSelect
                value={[]}
                onChange={() => {}}
                disabled
                placeholder="留空表示对全部单位公开"
              />
            </div>
          )}
        </form>
      </div>

      <SheetFooter className="flex-row justify-end gap-3 px-6 py-4">
        <Button type="button" variant="outline" onClick={onClose}>
          取消
        </Button>
        <Button type="submit" form={FORM_ID} loading={pending}>
          保存
        </Button>
      </SheetFooter>
    </>
  );
}
