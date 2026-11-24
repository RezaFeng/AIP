import { Form, Input, Radio, Select, Switch } from 'antd';
import { MAX_AGENT_SKILLS, type AvailableModel } from '@/api/agents';
import { PendingLabel, visibilityOptions } from '../ExtensionsLayout';
import type { ConnectorOption } from './agent';
import type { Selectable } from './queries';
import styles from './Agents.module.css';

/** 基础信息：名称、介绍、岗位职责、默认模型、启用与可见范围。 */
export function BasicFields({ models, editing }: { models: AvailableModel[]; editing: boolean }) {
  return (
    <>
      <Form.Item label="名称" name="name" rules={[{ required: true, whitespace: true }]}>
        <Input maxLength={128} placeholder="如：线路故障分析员" />
      </Form.Item>
      <Form.Item label="介绍" name="description">
        <Input.TextArea
          maxLength={1024}
          autoSize={{ minRows: 2, maxRows: 4 }}
          placeholder="一句话说明它能帮用户做什么，显示在卡片和对话开场"
        />
      </Form.Item>
      <Form.Item
        label="岗位职责"
        name="system_prompt"
        tooltip="AI员工每次回答都会遵循这里的要求。"
        rules={[{ required: true, whitespace: true }]}
      >
        <Input.TextArea
          maxLength={32768}
          autoSize={{ minRows: 6, maxRows: 16 }}
          placeholder="描述它的岗位、工作方式、回答要求和需要遵守的规程"
        />
      </Form.Item>
      <Form.Item label="欢迎语" name="welcome_message">
        <Input.TextArea
          maxLength={2048}
          autoSize={{ minRows: 2, maxRows: 4 }}
          placeholder="新对话开始时显示，留空则显示介绍"
        />
      </Form.Item>
      <Form.Item label="默认模型" name="default_model_id" rules={[{ required: true }]}>
        <Select
          options={models.map((m) => ({
            value: m.id,
            label: m.display_name,
            disabled: !m.selectable,
            title: m.notice ?? undefined,
          }))}
          placeholder="选择模型"
        />
      </Form.Item>
      {editing && (
        <Form.Item
          label="启用"
          name="enabled"
          valuePropName="checked"
          tooltip="停用后不能再与它对话。"
        >
          <Switch />
        </Form.Item>
      )}
      {/* 与技能、连接器一致的可见范围与单位授权；后端的智能体暂不支持公开，先只读占位 */}
      <Form.Item label={<PendingLabel label="可见范围" />}>
        <Radio.Group options={visibilityOptions} value="private" disabled />
      </Form.Item>
      <Form.Item label={<PendingLabel label="单位授权" />}>
        <Select disabled mode="multiple" placeholder="公开后可限定可使用的单位" />
      </Form.Item>
    </>
  );
}

/** 能力：技能，以及以连接器为单位关联的工具；知识库暂未开放。 */
export function CapabilityFields({ selectable }: { selectable: Selectable }) {
  const { mySkills, sharedSkills, connectors } = selectable;
  const toolCount = (id: unknown) => connectors.find((c) => c.id === id)?.tools.length ?? 0;
  const skillOption = (s: (typeof mySkills)[number]) => ({
    value: s.id,
    label: s.name,
    title: s.description,
  });

  return (
    <>
      <Form.Item
        label="技能"
        name="skill_ids"
        tooltip="保存时使用所选技能的最新版本。"
        rules={[
          {
            validator: (_, value?: number[]) =>
              (value?.length ?? 0) > MAX_AGENT_SKILLS
                ? Promise.reject(new Error(`最多关联 ${MAX_AGENT_SKILLS} 个技能`))
                : Promise.resolve(),
          },
        ]}
      >
        <Select
          mode="multiple"
          allowClear
          showSearch={{ optionFilterProp: 'label' }}
          placeholder={mySkills.length + sharedSkills.length ? '选择技能' : '还没有可用的技能'}
          options={[
            { label: '我的技能', title: '我的技能', options: mySkills.map(skillOption) },
            { label: '共享资源', title: '共享资源', options: sharedSkills.map(skillOption) },
          ].filter((g) => g.options.length > 0)}
        />
      </Form.Item>
      <Form.Item
        label="连接器"
        name="connector_ids"
        tooltip="AI员工可以调用所选连接器中的全部工具；已关联工具的新版本需要在这里确认更新。"
      >
        <Select
          mode="multiple"
          allowClear
          showSearch={{ optionFilterProp: 'label' }}
          placeholder={connectors.length ? '选择连接器' : '还没有可用的连接器'}
          options={[
            {
              label: '我的连接器',
              title: '我的连接器',
              options: connectors.filter((c) => !c.shared).map(connectorOption),
            },
            {
              label: '共享资源',
              title: '共享资源',
              options: connectors.filter((c) => c.shared).map(connectorOption),
            },
          ].filter((g) => g.options.length > 0)}
          optionRender={(option) => (
            <span className={styles.connectorOption}>
              {option.label}
              <span className={styles.toolCount}>{toolCount(option.value)} 个工具</span>
            </span>
          )}
        />
      </Form.Item>
      <Form.Item label={<PendingLabel label="知识库" />}>
        <Select disabled mode="multiple" placeholder="选择知识空间中的知识库" />
      </Form.Item>
    </>
  );
}

const connectorOption = (connector: ConnectorOption) => ({
  value: connector.id,
  label: connector.name,
});
