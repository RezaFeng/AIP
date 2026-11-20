import { Col, Form, Input, InputNumber, Radio, Row, Select, Spin, Switch, TreeSelect } from 'antd';
import { useState } from 'react';
import {
  MAX_AGENT_SKILLS,
  MAX_AGENT_TOOLS,
  type AvailableModel,
  type RuntimeLimits,
} from '@/api/agents';
import { EffectTag } from '../connectors/EffectTag';
import { PendingLabel } from '../ExtensionsLayout';
import { useShareTargets, type Selectable } from './queries';
import styles from './Agents.module.css';

const atMost = (max: number, noun: string) => ({
  validator: (_: unknown, value?: unknown[]) =>
    (value?.length ?? 0) > max
      ? Promise.reject(new Error(`最多关联 ${max} 个${noun}`))
      : Promise.resolve(),
});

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

/** 能力：技能与连接器中的工具（各最多 16 个）；知识库暂未开放。 */
export function CapabilityFields({ selectable }: { selectable: Selectable }) {
  const form = Form.useFormInstance();
  const skillCount = Form.useWatch<number[] | undefined>('skill_ids', form)?.length ?? 0;
  const toolCount = Form.useWatch<number[] | undefined>('tool_ids', form)?.length ?? 0;
  const { mySkills, sharedSkills, toolGroups } = selectable;
  const skillOption = (s: (typeof mySkills)[number]) => ({
    value: s.id,
    label: s.name,
    title: s.description,
  });

  return (
    <>
      <Form.Item
        label={`技能（${skillCount}/${MAX_AGENT_SKILLS}）`}
        name="skill_ids"
        tooltip="保存时使用所选技能的最新版本。"
        rules={[atMost(MAX_AGENT_SKILLS, '技能')]}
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
        label={`工具（${toolCount}/${MAX_AGENT_TOOLS}）`}
        name="tool_ids"
        tooltip="按连接器选择工具，保存时使用工具的最新配置。"
        rules={[atMost(MAX_AGENT_TOOLS, '工具')]}
      >
        <TreeSelect
          treeCheckable
          showCheckedStrategy={TreeSelect.SHOW_CHILD}
          allowClear
          maxTagCount="responsive"
          showSearch={{ treeNodeFilterProp: 'label' }}
          treeNodeLabelProp="label"
          placeholder={toolGroups.length ? '选择连接器中的工具' : '还没有可用的工具'}
          treeData={toolGroups.map((group) => ({
            value: group.key,
            label: group.title,
            title: group.title,
            children: group.tools.map((tool) => ({
              value: tool.id,
              label: tool.label,
              title: (
                <span className={styles.toolOption} title={tool.description}>
                  {tool.label}
                  {tool.effect && <EffectTag effect={tool.effect} />}
                </span>
              ),
            })),
          }))}
        />
      </Form.Item>
      <Form.Item label={<PendingLabel label="知识库" />}>
        <Select disabled mode="multiple" placeholder="选择知识空间中的知识库" />
      </Form.Item>
    </>
  );
}

const half = { xs: 24, sm: 12 };

/** 高级设置：思考模式、温度、输出与超时、每轮调用上限。 */
export function AdvancedFields({ limits }: { limits: RuntimeLimits }) {
  return (
    <>
      <Form.Item label="思考模式" name="thinking_mode" tooltip="对话中也可以随时切换。">
        <Radio.Group
          options={[
            { value: 'auto', label: '自动' },
            { value: 'enabled', label: '开启' },
            { value: 'disabled', label: '关闭' },
          ]}
        />
      </Form.Item>
      <Row gutter={16}>
        <Col {...half}>
          <Form.Item
            label="温度"
            name="temperature"
            tooltip="越低回答越稳定，越高越有变化。"
            rules={[{ required: true }]}
          >
            <InputNumber className={styles.number} min={0} max={2} step={0.1} precision={2} />
          </Form.Item>
        </Col>
        <Col {...half}>
          <Form.Item label="单次最大输出" name="max_output_tokens">
            <InputNumber
              className={styles.number}
              min={1}
              max={limits.max_output_tokens}
              precision={0}
              suffix="Token"
              placeholder="由模型服务决定"
            />
          </Form.Item>
        </Col>
        <Col {...half}>
          <Form.Item label="单次生成超时" name="model_timeout_seconds">
            <InputNumber
              className={styles.number}
              min={1}
              max={limits.max_model_timeout_seconds}
              precision={0}
              suffix="秒"
              placeholder="不限制"
            />
          </Form.Item>
        </Col>
        <Col {...half}>
          <Form.Item label="单次工具超时" name="tool_timeout_seconds" rules={[{ required: true }]}>
            <InputNumber
              className={styles.number}
              min={1}
              max={limits.max_tool_timeout_seconds}
              precision={0}
              suffix="秒"
            />
          </Form.Item>
        </Col>
        <Col {...half}>
          <Form.Item label="每轮模型调用上限" name="max_model_calls">
            <InputNumber
              className={styles.number}
              min={1}
              max={100}
              precision={0}
              placeholder="不限制"
            />
          </Form.Item>
        </Col>
        <Col {...half}>
          <Form.Item label="每轮工具调用上限" name="max_tool_calls">
            <InputNumber
              className={styles.number}
              min={1}
              max={100}
              precision={0}
              placeholder="不限制"
            />
          </Form.Item>
        </Col>
        <Col {...half}>
          <Form.Item label="每轮 Token 上限" name="max_total_tokens">
            <InputNumber
              className={styles.number}
              min={1}
              max={10_000_000}
              precision={0}
              placeholder="不限制"
            />
          </Form.Item>
        </Col>
      </Row>
    </>
  );
}
