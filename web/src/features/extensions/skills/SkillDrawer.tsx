import { zodResolver } from '@hookform/resolvers/zod';
import { AlertTriangle, Share2 } from 'lucide-react';
import { Controller, useForm } from 'react-hook-form';
import { toast } from 'sonner';
import { z } from 'zod';
import { skillDisplayName, type SkillSettings, type SkillSummary } from '@/api/extensions';
import { FieldLabel } from '@/components/FieldLabel';
import { InfoPanel } from '@/components/InfoPanel';
import { OwnerScopeBadge, PublishStatusBadge, shareScopeLabel } from '@/components/ResourceBadges';
import { Alert, AlertTitle } from '@/components/ui/alert';
import { Button } from '@/components/ui/button';
import { Input } from '@/components/ui/input';
import { Label } from '@/components/ui/label';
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
import { changeSettings } from './publish';
import { useRefreshSkills } from './queries';

interface Props {
  open: boolean;
  skill?: SkillSummary;
  sessionKey: number;
  onOpenChange: (open: boolean) => void;
  onPublish?: (skill: SkillSummary) => void;
}

/** 编辑技能：技能标识与描述来自技能包（只读），可调整启用状态并跳转统一发布与共享抽屉。 */
export function SkillDrawer({ open, skill, sessionKey, onOpenChange, onPublish }: Props) {
  return (
    <Sheet open={open} onOpenChange={onOpenChange}>
      <SheetContent side="right" className="w-full gap-0 p-0 sm:max-w-[640px]">
        {skill && (
          <SkillDrawerBody
            key={`${sessionKey}-${skill.id}`}
            skill={skill}
            onClose={() => onOpenChange(false)}
            onPublish={onPublish}
          />
        )}
      </SheetContent>
    </Sheet>
  );
}

const FORM_ID = 'skill-settings-form';

const skillSettingsSchema = z.object({
  display_name: z.string().max(128, '显示名称最多 128 个字符'),
  enabled: z.boolean(),
});

type SkillFormValues = z.infer<typeof skillSettingsSchema>;

function SkillDrawerBody({
  skill,
  onClose,
  onPublish,
}: {
  skill: SkillSummary;
  onClose: () => void;
  onPublish?: (skill: SkillSummary) => void;
}) {
  const refresh = useRefreshSkills();
  const { run, pending } = useAction(refresh);
  const canPublish = Boolean((skill.can_publish || skill.can_grant) && onPublish);
  const form = useForm<SkillFormValues>({
    resolver: zodResolver(skillSettingsSchema),
    defaultValues: { display_name: skill.display_name ?? '', enabled: skill.enabled },
  });

  const save = async (values: SkillFormValues) => {
    const changes: Partial<SkillSettings> = {};
    const nextDisplayName = values.display_name.trim() || null;
    const currentDisplayName = skill.display_name?.trim() || null;
    if (nextDisplayName !== currentDisplayName) changes.display_name = nextDisplayName;
    if (values.enabled !== skill.enabled) changes.enabled = values.enabled;
    if (!Object.keys(changes).length) {
      toast.info('没有需要保存的修改');
      return;
    }
    if (await run(() => changeSettings(skill, changes), '技能已保存')) onClose();
  };

  return (
    <>
      <SheetHeader className="border-b border-border px-6 py-4 pr-12">
        <div className="flex flex-wrap items-center gap-2">
          <SheetTitle>{skillDisplayName(skill)}</SheetTitle>
          <OwnerScopeBadge scope={skill.owner_scope} />
          <PublishStatusBadge status={skill.publish_status} version={skill.published_version} />
        </div>
        <SheetDescription className="sr-only">
          查看技能详情并调整启用状态与发布共享配置
        </SheetDescription>
      </SheetHeader>

      <div className="flex flex-1 flex-col gap-5 overflow-y-auto px-6 py-6">
        <InfoPanel
          items={[
            { key: 'ver', label: '当前最新版本', value: `v${skill.current_version}` },
            {
              key: 'pub',
              label: '已发布版本',
              value: skill.published_version != null ? `v${skill.published_version}` : '未发布',
            },
            { key: 'scope', label: '共享范围', value: shareScopeLabel(skill.share_scope) },
          ]}
        />

        {skill.has_unpublished_changes && (
          <Alert className="border-[var(--nw-warning-border)] bg-[var(--nw-warning-bg)] text-foreground">
            <AlertTriangle className="text-[var(--nw-warning)]" />
            <AlertTitle className="line-clamp-none">
              当前有未发布的新版本（v{skill.current_version}
              ），私有更新不影响已获授权成员，点击「发布与共享」推送更新
            </AlertTitle>
          </Alert>
        )}

        <form id={FORM_ID} onSubmit={form.handleSubmit(save)} className="flex flex-col gap-4">
          <div className="flex flex-col gap-2">
            <FieldLabel
              htmlFor="skill-display-name"
              label="显示名称"
              hint="支持中英文自定义，留空时回退技能标识，保存后立即生效。"
            />
            <Input
              id="skill-display-name"
              placeholder={skill.name}
              maxLength={128}
              disabled={pending || !skill.can_edit}
              {...form.register('display_name')}
            />
            {form.formState.errors.display_name && (
              <p className="text-xs text-destructive">
                {form.formState.errors.display_name.message}
              </p>
            )}
          </div>

          <div className="flex flex-col gap-2">
            <FieldLabel label="技能标识" hint="技能包中的名称，AI员工据此调用，不可修改。" />
            <div className="font-mono text-sm text-foreground">{skill.name}</div>
          </div>

          <div className="flex flex-col gap-2">
            <Label>描述</Label>
            <p className="text-sm text-muted-foreground">{skill.description || '—'}</p>
          </div>

          <div className="flex flex-col gap-2">
            <FieldLabel
              htmlFor="skill-enabled"
              label="启用"
              hint="启用后，AI员工才能选用该技能；AI员工默认自动跟随最新有效版本。"
            />
            <Controller
              control={form.control}
              name="enabled"
              render={({ field }) => (
                <div>
                  <Switch
                    id="skill-enabled"
                    disabled={pending || !skill.can_edit}
                    checked={field.value}
                    onCheckedChange={field.onChange}
                  />
                </div>
              )}
            />
          </div>
        </form>
      </div>

      <SheetFooter className="flex-row items-center justify-between gap-3 px-6 py-4">
        <div>
          {canPublish && (
            <Button
              type="button"
              variant="outline"
              onClick={() => {
                onClose();
                onPublish?.(skill);
              }}
            >
              <Share2 className="size-3.5" />
              发布与共享
            </Button>
          )}
        </div>
        <div className="flex items-center gap-3">
          <Button type="button" variant="outline" onClick={onClose}>
            {skill.can_edit ? '取消' : '关闭'}
          </Button>
          {skill.can_edit && (
            <Button type="submit" form={FORM_ID} loading={pending}>
              保存
            </Button>
          )}
        </div>
      </SheetFooter>
    </>
  );
}
