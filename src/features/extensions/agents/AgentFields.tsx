import { Form, Input, Select, Spin, Switch } from 'antd';
import { useState } from 'react';
import { MAX_AGENT_SKILLS, MAX_AGENT_TOOLS, type AvailableModel } from '@/api/agents';
import { PendingLabel } from '../ExtensionsLayout';
import { toolIdsOf, type ConnectorOption } from './agent';
import { useShareTargets, type Selectable } from './queries';
import styles from './Agents.module.css';

/** 基础信息：名称、介绍、岗位职责、默认模型、启用与共享。 */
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
          options={models.map((m) => ({ value: m.id, label: m.display_name }))}
          placeholder="选择模型"
        />
      </Form.Item>
      <ShareField />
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
    </>
  );
}

/** 共享给指定用户：按用户名搜索；留空则仅自己可用。 */
function ShareField() {
  const [keyword, setKeyword] = useState('');
  const term = keyword.trim();
  const { data = [], isFetching } = useShareTargets(term);
  const notFound =
    term.length < 2 ? (
      '输入至少 2 个字符搜索用户名'
    ) : isFetching ? (
      <Spin size="small" />
    ) : (
      '没有匹配的用户'
    );

  return (
    <Form.Item label="共享给" name="shares">
      <Select
        mode="multiple"
        labelInValue
        showSearch={{ filterOption: false, onSearch: setKeyword }}
        options={term.length < 2 ? [] : data.map((u) => ({ value: u.user_id, label: u.username }))}
        notFoundContent={notFound}
        placeholder="搜索用户名，留空则仅自己可用"
      />
    </Form.Item>
  );
}

/** 能力：技能，以及以连接器为单位关联的工具；知识库暂未开放。 */
export function CapabilityFields({ selectable }: { selectable: Selectable }) {
  const { mySkills, sharedSkills, connectors } = selectable;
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
        tooltip="AI员工可以调用所选连接器中启用的全部工具，保存时使用工具的最新配置。"
        rules={[
          {
            validator: (_, value?: number[]) => {
              const count = toolIdsOf(value ?? [], connectors).length;
              return count > MAX_AGENT_TOOLS
                ? Promise.reject(
                    new Error(`所选连接器共 ${count} 个工具，最多 ${MAX_AGENT_TOOLS} 个`),
                  )
                : Promise.resolve();
            },
          },
        ]}
      >
        <Select
          mode="multiple"
          allowClear
          showSearch={{ optionFilterProp: 'label' }}
          placeholder={connectors.length ? '选择连接器' : '还没有可用的连接器'}
          options={connectors.map(connectorOption)}
          optionRender={(option) => (
            <span className={styles.connectorOption}>
              {option.label}
              <span
                className={styles.toolCount}
                data-over={option.data.toolIds.length > MAX_AGENT_TOOLS}
              >
                {option.data.toolIds.length} 个工具
              </span>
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

/** 没有启用工具的连接器不可选；工具数超过上限的仍可选（以便移除已关联的），保存时校验。 */
const connectorOption = (connector: ConnectorOption) => ({
  value: connector.id,
  label: connector.name,
  toolIds: connector.toolIds,
  disabled: connector.toolIds.length === 0,
});
