import { Alert, App, Button, Drawer, Form, Skeleton, Tabs } from 'antd';
import { useState } from 'react';
import type { Agent, AvailableModel, ToolUpgradePreview } from '@/api/agents';
import { useAvailableModels } from '@/features/chat/queries';
import { useAction } from '@/hooks/useAction';
import { BasicFields, CapabilityFields } from './AgentFields';
import { ToolUpgradeModal } from './ToolUpgradeModal';
import { agentValuesOf, pinnedVersionsOf, saveAgent, type AgentValues } from './agent';
import { useRefreshAgents, useSelectable, useToolUpgrades, type Selectable } from './queries';
import shared from '@/styles/shared.module.css';
import styles from './Agents.module.css';

interface Props {
  /** 不传则为创建。 */
  current?: Agent;
  onClosed: () => void;
}

/** 创建或编辑 AI员工：基础信息、能力两页共用一张表单，一次保存。 */
export function AgentDrawer({ current, onClosed }: Props) {
  const [open, setOpen] = useState(true);
  const refresh = useRefreshAgents();
  const { run, pending } = useAction(refresh);
  const models = useAvailableModels();
  const selectable = useSelectable();
  // 编辑时需先取得已关联工具的固定版本：保存沿用固定版本，升级另行确认
  const upgrades = useToolUpgrades(current?.id);
  const ready = models.data && selectable && (!current || upgrades.data);

  return (
    <Drawer
      open={open}
      title={current ? current.name : '创建AI员工'}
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
          selectable={selectable}
          upgrades={upgrades.data}
          pending={pending}
          onSubmit={async (values) => {
            const done = current ? 'AI员工已保存' : 'AI员工已创建';
            const context = {
              connectors: selectable.connectors,
              pinned: pinnedVersionsOf(upgrades.data),
            };
            if (await run(() => saveAgent(values, context, current), done)) setOpen(false);
          }}
        />
      ) : (
        <Skeleton active />
      )}
    </Drawer>
  );
}

interface FormProps {
  current?: Agent;
  models: AvailableModel[];
  selectable: Selectable;
  upgrades?: ToolUpgradePreview;
  pending: boolean;
  onSubmit: (values: AgentValues) => Promise<void>;
}

function AgentForm({ current, models, selectable, upgrades, pending, onSubmit }: FormProps) {
  const { message } = App.useApp();
  const [form] = Form.useForm<AgentValues>();
  const [tab, setTab] = useState('basic');
  const defaultModel = models.find((m) => m.selectable)?.id;
  const { values, lostTools } = agentValuesOf(current, defaultModel, selectable.connectors);
  // 已关联但现在不可用（停用、删除或不再公开）的技能与工具：后端不允许保存，打开时剔除并提示
  const skillIds = values.skill_ids.filter((id) => selectable.skillIds.has(id));
  const lost = values.skill_ids.length - skillIds.length + lostTools;

  /** 校验未通过时切到第一个出错字段所在的页。 */
  const showError = ({ errorFields }: { errorFields: { name: (string | number)[] }[] }) => {
    const field = String(errorFields[0]?.name[0]);
    setTab(['skill_ids', 'connector_ids'].includes(field) ? 'capability' : 'basic');
    message.error('请检查填写的内容');
  };

  return (
    <Form<AgentValues>
      id="agent-form"
      form={form}
      layout="vertical"
      initialValues={{ ...values, skill_ids: skillIds }}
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
      {current && upgrades && <UpgradeAlert agent={current} preview={upgrades} />}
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
        ]}
      />
    </Form>
  );
}

/** 已关联工具有新版本时提示，查看变化并勾选后更新（不影响表单中尚未保存的修改）。 */
function UpgradeAlert({ agent, preview }: { agent: Agent; preview: ToolUpgradePreview }) {
  const [reviewing, setReviewing] = useState(false);
  const items = preview.items.filter((i) => i.changed && i.callability.status !== 'blocked');
  if (!items.length) return null;
  return (
    <>
      <Alert
        className={styles.alert}
        type="info"
        showIcon
        title={`${items.length} 个工具有新版本`}
        action={
          <Button size="small" onClick={() => setReviewing(true)}>
            查看并更新
          </Button>
        }
      />
      {reviewing && (
        <ToolUpgradeModal
          agent={agent}
          preview={preview}
          items={items}
          onClose={() => setReviewing(false)}
        />
      )}
    </>
  );
}
