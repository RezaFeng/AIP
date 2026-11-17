import { App, Button, Dropdown, type MenuProps } from 'antd';
import { Check, ChevronUp } from 'lucide-react';
import { useState } from 'react';
import type { AgentSummary } from './queries';
import { reasoningLabels, useReasoning, type ReasoningLevel } from './reasoning';
import styles from './ModelPicker.module.css';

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
  const { message } = App.useApp();
  const reasoning = useReasoning(agent);
  const current = models.find((m) => m.id === modelId);
  const [open, setOpen] = useState(false);

  const checked = (label: string, on: boolean) => (
    <span className={styles.option}>
      {label}
      {on && <Check size={14} className={styles.check} />}
    </span>
  );

  const providers = [...new Set(models.map((m) => m.provider ?? ''))];
  const modelItems = providers.flatMap((provider): NonNullable<MenuProps['items']> => {
    const options = models
      .filter((m) => (m.provider ?? '') === provider)
      .map((m) => ({
        key: `model-${m.id}`,
        label: checked(m.label, m.id === modelId),
        disabled: m.disabled,
        onClick: () => onModelChange(m.id),
      }));
    return provider
      ? [{ type: 'group' as const, key: provider, label: provider, children: options }]
      : options;
  });

  const changeLevel = (level: ReasoningLevel) =>
    reasoning.change(level).catch((error: Error) => message.error(error.message));

  const items: MenuProps['items'] = [
    {
      key: 'model',
      label: <Row title="模型" value={current?.label ?? '选择模型'} />,
      children: modelItems,
      popupClassName: styles.submenu,
    },
    {
      key: 'reasoning',
      label: (
        <Row
          title="推理等级"
          value={reasoning.level ? reasoningLabels[reasoning.level] : '跟随智能体'}
        />
      ),
      disabled: !reasoning.editable,
      children: levels.map((level, index) => ({
        key: `level-${level}`,
        label: checked(reasoningLabels[level], level === reasoning.level),
        onClick: () => changeLevel(level),
        ...(index === 2 && { className: styles.divided }),
      })),
      popupClassName: styles.submenu,
    },
  ];

  return (
    <Dropdown
      menu={{ items }}
      trigger={['click']}
      placement="topRight"
      disabled={disabled}
      open={open}
      onOpenChange={setOpen}
    >
      <Button
        type="text"
        className={styles.trigger}
        data-open={open}
        iconPlacement="end"
        icon={<ChevronUp size={14} className={styles.chevron} />}
      >
        <span className={styles.model}>{current?.label ?? '选择模型'}</span>
        {reasoning.level && (
          <span className={styles.level}>{reasoningLabels[reasoning.level]}</span>
        )}
      </Button>
    </Dropdown>
  );
}

function Row({ title, value }: { title: string; value: string }) {
  return (
    <span className={styles.row}>
      {title}
      <span className={styles.value}>{value}</span>
    </span>
  );
}
