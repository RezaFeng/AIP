import { App, Button, Drawer, Form, Input, Radio, Select, Switch } from 'antd';
import { useState } from 'react';
import type { SkillSettings, SkillSummary } from '@/api/extensions';
import { useAction } from '@/hooks/useAction';
import { PendingLabel } from '../ExtensionsLayout';
import { changeSettings } from './publish';
import { useRefreshSkills } from './queries';
import shared from '@/styles/shared.module.css';

interface Props {
  skill: SkillSummary;
  onClosed: () => void;
}

/** 编辑技能：技能标识与描述来自技能包（只读），可修改启用状态与可见范围。 */
export function SkillDrawer({ skill, onClosed }: Props) {
  const { message } = App.useApp();
  const refresh = useRefreshSkills();
  const { run, pending } = useAction(refresh);
  const [form] = Form.useForm<SkillSettings>();
  const visibility = Form.useWatch('visibility', form);
  const [open, setOpen] = useState(true);

  const save = async () => {
    const values = await form.validateFields();
    const changes: Partial<SkillSettings> = {};
    if (values.enabled !== skill.enabled) changes.enabled = values.enabled;
    if (values.visibility !== skill.visibility) changes.visibility = values.visibility;
    if (!Object.keys(changes).length) {
      message.info('没有需要保存的修改');
      return;
    }
    if (await run(() => changeSettings(skill, changes), '技能已保存')) setOpen(false);
  };

  return (
    <Drawer
      open={open}
      title={skill.name}
      size={640}
      onClose={() => setOpen(false)}
      afterOpenChange={(visible) => !visible && onClosed()}
      footer={
        <div className={shared.drawerFooter}>
          <Button onClick={() => setOpen(false)}>取消</Button>
          <Button type="primary" loading={pending} onClick={save}>
            保存
          </Button>
        </div>
      }
    >
      <Form<SkillSettings>
        form={form}
        layout="vertical"
        initialValues={{ enabled: skill.enabled, visibility: skill.visibility }}
        disabled={pending}
      >
        {/* 显示名称默认与技能标识相同；后端暂不能单独保存，先只读占位 */}
        <Form.Item label={<PendingLabel label="显示名称" />}>
          <Input value={skill.name} disabled />
        </Form.Item>
        <Form.Item label="技能标识" tooltip="技能包中的名称，AI员工据此调用，不可修改。">
          {skill.name}
        </Form.Item>
        <Form.Item label="描述">{skill.description}</Form.Item>
        <Form.Item
          label="启用"
          name="enabled"
          valuePropName="checked"
          tooltip="启用后，AI员工才能选用该技能。"
        >
          <Switch />
        </Form.Item>
        <Form.Item label="可见范围" name="visibility">
          <Radio.Group
            options={[
              { value: 'private', label: '仅自己' },
              { value: 'public', label: '公开' },
            ]}
          />
        </Form.Item>
        {visibility === 'public' && (
          <Form.Item label={<PendingLabel label="单位授权" />}>
            <Select disabled mode="multiple" placeholder="留空表示对全部单位公开" />
          </Form.Item>
        )}
      </Form>
    </Drawer>
  );
}
