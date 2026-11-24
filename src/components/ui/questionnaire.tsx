'use client';

import * as React from 'react';
import { Questionnaire as QuestionnairePrimitive } from '@animate-ui/react/primitives/questionnaire';
import { CheckIcon } from 'lucide-react';
import { cn } from '@/lib/utils';

function Questionnaire({
  className,
  ...props
}: React.ComponentProps<typeof QuestionnairePrimitive.Root>) {
  return (
    <QuestionnairePrimitive.Root
      data-slot="questionnaire"
      className={cn(
        'overflow-hidden rounded-xl border border-border bg-card text-card-foreground shadow-xs',
        className,
      )}
      {...props}
    />
  );
}

function QuestionnaireHeader({ className, ...props }: React.ComponentProps<'div'>) {
  return (
    <div
      data-slot="questionnaire-header"
      className={cn(
        'flex items-center justify-between gap-3 border-b border-border/80 bg-muted/30 px-4 py-3',
        className,
      )}
      {...props}
    />
  );
}

function QuestionnaireProgress({
  className,
  ...props
}: React.ComponentProps<typeof QuestionnairePrimitive.Progress>) {
  return (
    <QuestionnairePrimitive.Progress
      data-slot="questionnaire-progress"
      className={cn('text-xs font-medium text-muted-foreground tabular-nums', className)}
      {...props}
    />
  );
}

function QuestionnaireItem({
  className,
  ...props
}: React.ComponentProps<typeof QuestionnairePrimitive.Item>) {
  return (
    <QuestionnairePrimitive.Item
      data-slot="questionnaire-item"
      className={cn('m-0 flex min-w-0 flex-col gap-3 border-0 p-4', className)}
      {...props}
    />
  );
}

function QuestionnaireTitle({
  className,
  ...props
}: React.ComponentProps<typeof QuestionnairePrimitive.Title>) {
  return (
    <QuestionnairePrimitive.Title
      data-slot="questionnaire-title"
      className={cn('text-sm font-semibold text-foreground', className)}
      {...props}
    />
  );
}

function QuestionnaireDescription({
  className,
  ...props
}: React.ComponentProps<typeof QuestionnairePrimitive.Description>) {
  return (
    <QuestionnairePrimitive.Description
      data-slot="questionnaire-description"
      className={cn('text-xs text-muted-foreground', className)}
      {...props}
    />
  );
}

function QuestionnaireChoices({
  className,
  ...props
}: React.ComponentProps<typeof QuestionnairePrimitive.Choices>) {
  return (
    <QuestionnairePrimitive.Choices
      data-slot="questionnaire-choices"
      className={cn('flex flex-col gap-2', className)}
      {...props}
    />
  );
}

function QuestionnaireChoice({
  className,
  children,
  ...props
}: React.ComponentProps<typeof QuestionnairePrimitive.Choice>) {
  return (
    <QuestionnairePrimitive.Choice
      data-slot="questionnaire-choice"
      className={cn(
        'group/choice relative flex cursor-pointer items-start gap-3 rounded-lg border border-border bg-background px-3.5 py-2.5 text-sm transition-colors hover:border-[var(--nw-primary-border)] hover:bg-[var(--nw-primary-subtle)]/40 has-[:focus-visible]:border-ring has-[:focus-visible]:ring-[3px] has-[:focus-visible]:ring-ring/50 data-[checked]:border-[var(--nw-primary-border)] data-[checked]:bg-[var(--nw-primary-subtle)]/60 data-[disabled]:pointer-events-none data-[disabled]:opacity-50',
        className,
      )}
      {...props}
    >
      <QuestionnairePrimitive.ChoiceInput className="sr-only" />
      {children}
    </QuestionnairePrimitive.Choice>
  );
}

function QuestionnaireChoiceIndicator({
  type = 'checkbox',
  className,
}: {
  type?: 'checkbox' | 'radio';
  className?: string;
}) {
  return (
    <span
      data-slot="questionnaire-choice-indicator"
      aria-hidden="true"
      className={cn(
        'mt-0.5 flex size-4 shrink-0 items-center justify-center border border-input bg-background text-primary-foreground group-data-[checked]/choice:border-primary group-data-[checked]/choice:bg-primary',
        type === 'checkbox' ? 'rounded-[4px]' : 'rounded-full',
        className,
      )}
    >
      {type === 'checkbox' ? (
        <CheckIcon
          data-slot="questionnaire-choice-indicator-check"
          className="size-3 stroke-[2.5] group-data-[unchecked]/choice:hidden"
        />
      ) : (
        <span
          data-slot="questionnaire-choice-indicator-dot"
          className="size-1.5 rounded-full bg-current group-data-[unchecked]/choice:hidden"
        />
      )}
    </span>
  );
}

function QuestionnaireChoiceLabel({
  className,
  ...props
}: React.ComponentProps<typeof QuestionnairePrimitive.ChoiceLabel>) {
  return (
    <QuestionnairePrimitive.ChoiceLabel
      data-slot="questionnaire-choice-label"
      className={cn(
        'flex min-w-0 flex-1 flex-wrap items-center gap-x-2 gap-y-1 text-sm text-foreground',
        className,
      )}
      {...props}
    />
  );
}

function QuestionnaireChoiceShortcut({
  className,
  ...props
}: React.ComponentProps<typeof QuestionnairePrimitive.ChoiceShortcut>) {
  return (
    <QuestionnairePrimitive.ChoiceShortcut
      data-slot="questionnaire-choice-shortcut"
      className={cn(
        'ml-auto rounded border border-border bg-muted px-1.5 py-0.5 font-mono text-[11px] text-muted-foreground',
        className,
      )}
      {...props}
    />
  );
}

function QuestionnaireFooter({ className, ...props }: React.ComponentProps<'div'>) {
  return (
    <div
      data-slot="questionnaire-footer"
      className={cn(
        'flex flex-wrap items-center justify-end gap-2 border-t border-border/80 bg-muted/20 px-4 py-3',
        className,
      )}
      {...props}
    />
  );
}

function QuestionnaireSubmit({
  ...props
}: React.ComponentProps<typeof QuestionnairePrimitive.Submit>) {
  return <QuestionnairePrimitive.Submit data-slot="questionnaire-submit" {...props} />;
}

export {
  Questionnaire,
  QuestionnaireChoice,
  QuestionnaireChoiceIndicator,
  QuestionnaireChoiceLabel,
  QuestionnaireChoiceShortcut,
  QuestionnaireChoices,
  QuestionnaireDescription,
  QuestionnaireFooter,
  QuestionnaireHeader,
  QuestionnaireItem,
  QuestionnaireProgress,
  QuestionnaireSubmit,
  QuestionnaireTitle,
};
