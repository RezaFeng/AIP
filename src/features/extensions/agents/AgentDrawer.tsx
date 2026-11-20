import { Alert, App, Button, Drawer, Form, Skeleton, Tabs } from 'antd';
import { useState } from 'react';
import type { AvailableModel, RuntimeLimits } from '@/api/agents';
import { useAvailableModels } from '@/features/chat/queries';
import { useAction } from '@/hooks/useAction';
import { AdvancedFields, BasicFields, CapabilityFields } from './AgentFields';
import { agentValuesOf, saveAgent, type AgentValues, type MyAgent } from './agent';
import { useRefreshAgents, useRuntimeLimits, useSelectable, type Selectable } from './queries';
import shared from '@/styles/shared.module.css';
import styles from './Agents.module.css';

interface Props {
  /** 不传则为创建。 */
  current?: MyAgent;
  onClosed: () => void;
}

/** 创建或编辑 AI员工：基础信息、能力、高级设置三页共用一张表单，一次保存。 */
export function AgentDrawer({ current, onClosed }: Props) {
  const [open, setOpen] = useState(true);
  const refresh = useRefreshAgents();
  const { run, pending } = useAction(refresh);
  const models = useAvailableModels();
  const limits = useRuntimeLimits();
  const selectable = useSelectable();
  const ready = models.data && limits.data && selectable;

  return (
    <Drawer
      open={open}
      title={current ? current.agent.name : '创建AI员工'}
      size={640}
      onClose={() => setOpen(false)}
      afterOpenChange={(visible) => !visible && onClosed()}
      footer={
        <div className={shared.drawerFooter}>
          <Button onClick={() => setOpen(false)}>取消</Button>
          <Button
            type="primary"
            form="agent-form"
            htmlType="submit"
            loading={pending}
            disabled={!ready}
          >
            {current ? '保存' : '创建'}
          </Button>
        </div>
      }
    >
      {ready ? (
        <AgentForm
          current={current}
          models={models.data}
          limits={limits.data}
          selectable={selectable}
          pending={pending}
          onSubmit={async (values) => {
            const done = current ? 'AI员工已保存' : 'AI员工已创建';
            if (await run(() => saveAgent(values, current), done)) setOpen(false);
          }}
        />
      ) : (
        <Skeleton active />
      )}
    </Drawer>
  );
}

interface FormProps {
  current?: MyAgent;
  models: AvailableModel[];
  limits: RuntimeLimits;
  selectable: Selectable;
  pending: boolean;
  onSubmit: (values: AgentValues) => Promise<void>;
}

function AgentForm({ current, models, limits, selectable, pending, onSubmit }: FormProps) {
  const { message } = App.useApp();
  const [form] = Form.useForm<AgentValues>();
  const [tab, setTab] = useState('basic');
  const values = agentValuesOf(current, { modelId: models[0]?.id, limits });
  // 已关联但现在不可用（停用、删除或不再公开）的技能与工具：后端不允许保存，打开时剔除并提示
  const skillIds = values.skill_ids.filter((id) => selectable.skillIds.has(id));
  const toolIds = values.tool_ids.filter((id) => selectable.toolIds.has(id));
  const lost =
    values.skill_ids.length - skillIds.length + (values.tool_ids.length - toolIds.length);

  /** 校验未通过时切到第一个出错字段所在的页。 */
  const showError = ({ errorFields }: { errorFields: { name: (string | number)[] }[] }) => {
    const field = String(errorFields[0]?.name[0]);
    const target = ['skill_ids', 'tool_ids'].includes(field)
      ? 'capability'
      : ['name', 'system_prompt', 'default_model_id'].includes(field)
        ? 'basic'
        : 'advanced';
    setTab(target);
    message.error('请检查填写的内容');
  };

  return (
    <Form<AgentValues>
      id="agent-form"
      form={form}
      layout="vertical"
      initialValues={{ ...values, skill_ids: skillIds, tool_ids: toolIds }}
      disabled={pending}
      onFinish={onSubmit}
      onFinishFailed={showError}
    >
      {lost > 0 && (
        <Alert
          className={styles.alert}
          type="warning"
          showIcon
          title={`${lost} 个已关联的技能或工具已停用或删除，保存后将移除`}
        />
      )}
      <Tabs
        activeKey={tab}
        onChange={setTab}
        styles={{ header: { marginBottom: 'var(--ant-margin-lg)' } }}
        items={[
          {
            key: 'basic',
            label: '基础信息',
            forceRender: true,
            children: <BasicFields models={models} editing={Boolean(current)} />,
          },
          {
            key: 'capability',
            label: '能力',
            forceRender: true,
            children: <CapabilityFields selectable={selectable} />,
          },
          {
            key: 'advanced',
            label: '高级设置',
            forceRender: true,
            children: <AdvancedFields limits={limits} />,
          },
        ]}
      />
    </Form>
  );
}
