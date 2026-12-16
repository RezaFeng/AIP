import { zodResolver } from '@hookform/resolvers/zod';
import { Controller, useForm } from 'react-hook-form';
import { z } from 'zod';
import {
  memoryApi,
  type MemoryItem,
  type MemoryKind,
  type MemoryScopeTarget,
} from '@/api/memories';
import { Badge } from '@/components/ui/badge';
import { Button } from '@/components/ui/button';
import {
  Dialog,
  DialogContent,
  DialogDescription,
  DialogFooter,
  DialogHeader,
  DialogTitle,
} from '@/components/ui/dialog';
import { Input } from '@/components/ui/input';
import { Label } from '@/components/ui/label';
import {
  Select,
  SelectContent,
  SelectItem,
  SelectTrigger,
  SelectValue,
} from '@/components/ui/select';
import { Switch } from '@/components/ui/switch';
import { Textarea } from '@/components/ui/textarea';
import { useAction } from '@/hooks/useAction';
import { useRefreshMemories } from './queries';

export type MemoryFormState =
  | {
      mode: 'create';
      scope: MemoryScopeTarget;
      scopeLabel: string;
      defaultKind?: MemoryKind;
    }
  | {
      mode: 'revise';
      item: MemoryItem;
      scopeLabel: string;
    }
  | {
      mode: 'review';
      item: MemoryItem;
      scopeLabel: string;
    };

interface Props {
  state: MemoryFormState | null;
  onClose: () => void;
}

const MEMORY_KIND_OPTIONS: { value: MemoryKind; label: string }[] = [
  { value: 'preference', label: '偏好习惯' },
  { value: 'fact', label: '背景事实' },
  { value: 'decision', label: '重要决策' },
  { value: 'experience', label: '实战经验' },
];

const TITLES = {
  create: '新增记忆',
  revise: '更正记忆',
  review: '编辑后确认',
} as const;

const DESCRIPTIONS = {
  create: '向当前范围添加一条新的长期记忆',
  revise: '修订当前记忆的主题、内容、适用条件或常驻状态',
  review: '修改待确认记忆的主题和正文后立即生效',
} as const;

const memoryFormSchema = z.object({
  kind: z.enum(['preference', 'fact', 'decision', 'experience']),
  subject: z.string().trim().min(1, '请输入主题').max(255, '主题不能超过 255 个字符'),
  content: z.string().trim().min(1, '请输入记忆内容').max(4000, '内容不能超过 4000 个字符'),
  appliesWhen: z.string().trim().max(512, '适用条件不能超过 512 个字符'),
  pinned: z.boolean(),
  note: z.string().trim().max(255, '审核备注不能超过 255 个字符'),
});

type MemoryFormValues = z.infer<typeof memoryFormSchema>;

export function MemoryFormDialog({ state, onClose }: Props) {
  const formKey =
    state === null
      ? 'closed'
      : state.mode === 'create'
        ? `create:${state.scope.kind}:${state.scope.agent_id ?? ''}:${state.scope.project_id ?? ''}:${state.scope.space_id ?? ''}`
        : `${state.mode}:${state.item.id}:${state.item.revision}`;

  return (
    <Dialog open={state !== null} onOpenChange={(open) => !open && onClose()}>
      <DialogContent className="sm:max-w-lg">
        {state && (
          <>
            <DialogHeader className="pr-8">
              <div className="flex flex-wrap items-center gap-2">
                <DialogTitle>{TITLES[state.mode]}</DialogTitle>
                <Badge
                  variant="outline"
                  className="border-[var(--nw-primary-border)] bg-[var(--nw-primary-subtle)] text-[var(--nw-type-accent)]"
                >
                  {state.scopeLabel}
                </Badge>
              </div>
              <DialogDescription className="sr-only">{DESCRIPTIONS[state.mode]}</DialogDescription>
            </DialogHeader>
            <MemoryFormBody key={formKey} state={state} onClose={onClose} />
          </>
        )}
      </DialogContent>
    </Dialog>
  );
}

function MemoryFormBody({ state, onClose }: { state: MemoryFormState; onClose: () => void }) {
  const refresh = useRefreshMemories();
  const { run, pending } = useAction(refresh);
  const isCreate = state.mode === 'create';
  const isReview = state.mode === 'review';

  const defaultValues: MemoryFormValues = isCreate
    ? {
        kind: state.defaultKind ?? 'preference',
        subject: '',
        content: '',
        appliesWhen: '',
        pinned: false,
        note: '',
      }
    : {
        kind: state.item.kind,
        subject: state.item.subject,
        content: state.item.content,
        appliesWhen: state.item.applies_when ?? '',
        pinned: state.item.pinned,
        note: '',
      };

  const {
    control,
    register,
    handleSubmit,
    formState: { errors },
  } = useForm<MemoryFormValues>({
    resolver: zodResolver(memoryFormSchema),
    defaultValues,
  });

  const submitLabel = isCreate ? '保存记忆' : isReview ? '确认生效' : '保存更正';

  return (
    <form
      className="flex flex-col gap-4"
      noValidate
      onSubmit={handleSubmit(async (values) => {
        const subject = values.subject.trim();
        const content = values.content.trim();
        const appliesWhen = values.appliesWhen.trim();
        const note = values.note.trim();

        let ok: boolean;
        if (state.mode === 'create') {
          ok = await run(
            () =>
              memoryApi.create({
                scope: state.scope,
                kind: values.kind,
                subject,
                content,
                applies_when: appliesWhen || null,
                pinned: values.pinned,
              }),
            '记忆已保存',
          );
        } else if (state.mode === 'revise') {
          ok = await run(
            () =>
              memoryApi.revise(state.item.id, state.item.revision, {
                subject,
                content,
                applies_when: appliesWhen || null,
                pinned: values.pinned,
              }),
            '记忆已更正',
          );
        } else {
          ok = await run(
            () =>
              memoryApi.review(state.item.id, state.item.revision, {
                decision: 'approve',
                subject,
                content,
                note: note || null,
              }),
            '已确认生效',
          );
        }
        if (ok) onClose();
      })}
    >
      <div className="flex flex-col gap-1.5">
        <Label htmlFor="memory-form-kind">记忆类别</Label>
        <Controller
          control={control}
          name="kind"
          render={({ field }) => (
            <Select
              disabled={pending || !isCreate}
              value={field.value}
              items={MEMORY_KIND_OPTIONS}
              onValueChange={(next) => next && field.onChange(next as MemoryKind)}
            >
              <SelectTrigger id="memory-form-kind" className="w-full">
                <SelectValue />
              </SelectTrigger>
              <SelectContent>
                {MEMORY_KIND_OPTIONS.map((option) => (
                  <SelectItem key={option.value} value={option.value}>
                    {option.label}
                  </SelectItem>
                ))}
              </SelectContent>
            </Select>
          )}
        />
      </div>

      <div className="flex flex-col gap-1.5">
        <Label htmlFor="memory-form-subject">主题</Label>
        <Input
          id="memory-form-subject"
          maxLength={255}
          disabled={pending}
          placeholder="如：周报结构偏好、项目验收口径"
          aria-invalid={Boolean(errors.subject)}
          {...register('subject')}
        />
        {errors.subject && <p className="text-xs text-destructive">{errors.subject.message}</p>}
      </div>

      <div className="flex flex-col gap-1.5">
        <Label htmlFor="memory-form-content">内容</Label>
        <Textarea
          id="memory-form-content"
          maxLength={4000}
          disabled={pending}
          placeholder="描述需要长期记住的规则、背景事实或实战结论"
          className="min-h-24"
          aria-invalid={Boolean(errors.content)}
          {...register('content')}
        />
        {errors.content && <p className="text-xs text-destructive">{errors.content.message}</p>}
      </div>

      {!isReview && (
        <div className="flex flex-col gap-1.5">
          <Label htmlFor="memory-form-applies-when">适用条件</Label>
          <Input
            id="memory-form-applies-when"
            maxLength={512}
            disabled={pending}
            placeholder="选填，如：撰写周报或评审技术方案时"
            aria-invalid={Boolean(errors.appliesWhen)}
            {...register('appliesWhen')}
          />
          {errors.appliesWhen && (
            <p className="text-xs text-destructive">{errors.appliesWhen.message}</p>
          )}
        </div>
      )}

      {!isReview ? (
        <div className="flex items-center justify-between gap-3 rounded-lg border border-border bg-[var(--nw-surface-muted)] px-3 py-2.5">
          <Label htmlFor="memory-form-pinned" className="cursor-pointer font-normal">
            置顶为常驻记忆
          </Label>
          <Controller
            control={control}
            name="pinned"
            render={({ field }) => (
              <Switch
                id="memory-form-pinned"
                checked={field.value}
                disabled={pending}
                onCheckedChange={field.onChange}
              />
            )}
          />
        </div>
      ) : (
        <div className="flex flex-col gap-1.5">
          <Label htmlFor="memory-form-note">审核备注</Label>
          <Input
            id="memory-form-note"
            maxLength={255}
            disabled={pending}
            placeholder="选填，记录确认依据或补充说明"
            aria-invalid={Boolean(errors.note)}
            {...register('note')}
          />
          {errors.note && <p className="text-xs text-destructive">{errors.note.message}</p>}
        </div>
      )}

      <DialogFooter>
        <Button type="button" variant="outline" disabled={pending} onClick={onClose}>
          取消
        </Button>
        <Button type="submit" loading={pending}>
          {submitLabel}
        </Button>
      </DialogFooter>
    </form>
  );
}
