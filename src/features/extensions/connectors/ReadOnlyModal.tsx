import { Form, Input, Modal } from 'antd';
import { useState } from 'react';

interface Props {
  name: string;
  onCancel: () => void;
  onConfirm: (reason: string) => Promise<void>;
}

/** 确认工具为只读：须说明理由；只读工具按审批方式决定是否审批，远端定义变化后需重新确认。 */
export function ReadOnlyModal({ name, onCancel, onConfirm }: Props) {
  const [form] = Form.useForm<{ reason: string }>();
  const [pending, setPending] = useState(false);

  const submit = async ({ reason }: { reason: string }) => {
    setPending(true);
    await onConfirm(reason.trim());
    setPending(false);
  };

  return (
    <Modal
      open
      title={`确认“${name}”为只读`}
      okText="确认"
      confirmLoading={pending}
      onOk={form.submit}
      onCancel={onCancel}
    >
      <Form form={form} layout="vertical" onFinish={submit}>
        <Form.Item
          label="理由"
          name="reason"
          rules={[
            { required: true, whitespace: true, message: '请说明为什么它不会修改数据' },
            { max: 512, message: '最多 512 个字' },
          ]}
        >
          <Input.TextArea
            autoSize={{ minRows: 3, maxRows: 6 }}
            placeholder="如：只查询天气信息，不修改任何数据"
          />
        </Form.Item>
      </Form>
    </Modal>
  );
}
