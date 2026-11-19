import { App, Form, Modal, Upload, type UploadFile } from 'antd';
import type { UploadChangeParam } from 'antd/es/upload';
import { FileArchive } from 'lucide-react';
import { useState } from 'react';
import type { SkillSummary } from '@/api/extensions';
import { importSkill, uploadVersion } from './publish';
import { useRefreshSkills } from './queries';

interface Props {
  /** 省略时导入新技能，否则为该技能上传新版本。 */
  skill?: SkillSummary;
  onClosed: () => void;
}

interface Values {
  file: UploadFile[];
}

/** 导入技能 / 上传新版本：选择 ZIP 上传；失败时弹窗保留，可换文件重试。 */
export function SkillUploadModal({ skill, onClosed }: Props) {
  const { message, modal } = App.useApp();
  const refresh = useRefreshSkills();
  const [form] = Form.useForm<Values>();
  const [open, setOpen] = useState(true);
  const [pending, setPending] = useState(false);

  const upload = async ({ file: [{ originFileObj: file }] }: Values) => {
    if (!file) return;
    setPending(true);
    try {
      if (skill) await uploadVersion(skill, file);
      else await importSkill(file);
      message.success(skill ? '新版本已上传' : '技能已导入');
      setOpen(false);
    } catch (error) {
      // 原因显示在文件框下方，重新选择文件后自动清除
      form.setFields([{ name: 'file', errors: [(error as Error).message] }]);
    } finally {
      setPending(false);
      void refresh();
    }
  };

  const confirm = (values: Values) => {
    if (!skill) return upload(values);
    modal.confirm({
      title: `覆盖技能“${skill.name}”？`,
      content: '上传后将替换当前内容，使用该技能的 AI员工重新保存后生效。',
      okText: '覆盖',
      onOk: () => upload(values),
    });
  };

  return (
    <Modal
      open={open}
      title={skill ? `上传新版本 · ${skill.name}` : '导入技能'}
      okText={skill ? '上传' : '导入'}
      confirmLoading={pending}
      onOk={form.submit}
      onCancel={() => setOpen(false)}
      afterClose={onClosed}
      destroyOnHidden
    >
      <Form<Values> form={form} layout="vertical" onFinish={confirm}>
        <Form.Item
          name="file"
          valuePropName="fileList"
          getValueFromEvent={({ fileList }: UploadChangeParam) => fileList}
          rules={[{ required: true, message: '请选择技能包' }]}
        >
          <Upload.Dragger accept=".zip" maxCount={1} beforeUpload={() => false}>
            <p className="ant-upload-drag-icon">
              <FileArchive size={36} strokeWidth={1.5} color="var(--ant-color-primary)" />
            </p>
            <p className="ant-upload-text">点击或拖入技能包（.zip，含 SKILL.md）</p>
          </Upload.Dragger>
        </Form.Item>
      </Form>
    </Modal>
  );
}
