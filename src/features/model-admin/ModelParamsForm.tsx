import { Form, Input, InputNumber, Select, Tag } from 'antd';
import type { Capability, ModelParams } from '@/api/models';
import { capabilityLabels, capabilityOrder } from './labels';
import styles from './ModelParamsForm.module.css';

interface Props {
  /** 供外部按钮通过 form 属性提交。 */
  id: string;
  externalId: string;
  value: ModelParams;
  onSubmit: (value: ModelParams) => void;
}

const currencies = [
  { value: 'CNY', label: '人民币（CNY）' },
  { value: 'USD', label: '美元（USD）' },
];

export function ModelParamsForm({ id, externalId, value, onSubmit }: Props) {
  return (
    <Form<ModelParams>
      id={id}
      key={externalId}
      layout="vertical"
      requiredMark={false}
      initialValues={value}
      onFinish={(values) => onSubmit({ ...value, ...values })}
      className={styles.form}
    >
      <Form.Item label="模型 ID">
        <Input value={externalId} disabled />
      </Form.Item>
      <Form.Item
        label="模型名称"
        name="display_name"
        rules={[{ required: true, whitespace: true, message: '请输入模型名称' }]}
      >
        <Input maxLength={128} />
      </Form.Item>
      <Form.Item
        label="模型能力"
        name="capabilities"
        className={styles.wide}
        rules={[{ required: true, type: 'array', min: 1, message: '至少选择一项能力' }]}
        extra="一键测试会逐项验证所选能力，智能体只能使用验证通过的能力。"
      >
        <CapabilityPicker />
      </Form.Item>
      <Form.Item label="上下文窗口（Token）" name="context_window">
        <InputNumber<number>
          min={1}
          precision={0}
          className={styles.number}
          formatter={withThousands}
        />
      </Form.Item>
      <Form.Item label="价格币种" name="price_currency">
        <Select options={currencies} />
      </Form.Item>
      <Form.Item label="输入价格（每百万 Token）" name="input_price">
        <InputNumber<string> min="0" stringMode className={styles.number} />
      </Form.Item>
      <Form.Item label="输出价格（每百万 Token）" name="output_price">
        <InputNumber<string> min="0" stringMode className={styles.number} />
      </Form.Item>
    </Form>
  );
}

const withThousands = (value?: number) => (value ? value.toLocaleString('en-US') : '');

interface PickerProps {
  value?: Capability[];
  onChange?: (value: Capability[]) => void;
}

function CapabilityPicker({ value = [], onChange }: PickerProps) {
  const toggle = (capability: Capability, checked: boolean) =>
    onChange?.(checked ? [...value, capability] : value.filter((c) => c !== capability));

  return (
    <div className={styles.capabilities}>
      {capabilityOrder.map((capability) => (
        <Tag.CheckableTag
          key={capability}
          checked={value.includes(capability)}
          onChange={(checked) => toggle(capability, checked)}
          className={styles.capability}
        >
          {capabilityLabels[capability]}
        </Tag.CheckableTag>
      ))}
    </div>
  );
}
