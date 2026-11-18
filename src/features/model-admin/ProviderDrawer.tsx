import { useMutation } from '@tanstack/react-query';
import { App, Button, Drawer, Form, Input, InputNumber, Select } from 'antd';
import { useState } from 'react';
import { providerApi, type ConnectionTest, type Provider, type ProviderInput } from '@/api/models';
import { failureLabel } from './labels';
import { useModelAdminCache, useProviderKinds } from './queries';
import { TestStatus } from './TestStatus';
import shared from '@/styles/shared.module.css';
import styles from './drawer.module.css';

interface Props {
  /** 不传时为新建。 */
  provider?: Provider;
  onClosed: () => void;
}

type FieldName = 'base_url' | 'api_key' | 'api_version' | 'region' | 'timeout_seconds' | 'remark';

const AUTH_ERROR = '当前凭据认证失败，请输入新的 API Key 后重试。';

export function ProviderDrawer({ provider, onClosed }: Props) {
  const { message } = App.useApp();
  const cache = useModelAdminCache();
  const { data: kinds = [] } = useProviderKinds();
  const [form] = Form.useForm<ProviderInput>();
  const [open, setOpen] = useState(true);
  const [saved, setSaved] = useState(provider);
  const [dirty, setDirty] = useState(false);
  const [test, setTest] = useState<ConnectionTest | 'testing'>();

  const kind = Form.useWatch('kind', form) ?? provider?.kind;
  const info = kinds.find((k) => k.kind === kind);
  const shows = (field: FieldName) =>
    Boolean(info?.required_fields.includes(field) || info?.optional_fields.includes(field));
  const requires = (field: FieldName) =>
    Boolean(info?.required_fields.includes(field)) && !(field === 'api_key' && saved?.has_api_key);

  const persist = useMutation({
    mutationFn: (payload: ProviderInput) =>
      saved ? providerApi.update(saved.id, payload) : providerApi.create(payload),
    onSuccess: async (result) => {
      setSaved(result);
      setDirty(false);
      form.setFieldValue('api_key', undefined);
      await cache.refreshProviders();
    },
  });

  const save = async () => {
    const values = await form.validateFields();
    return persist.mutateAsync({ ...values, api_key: values.api_key || undefined });
  };

  const run = async (action: () => Promise<unknown>) => {
    try {
      await action();
    } catch (error) {
      // 表单校验失败时 antd 已在字段下提示，只有请求错误需要弹出
      if (error instanceof Error) message.error(error.message);
    }
  };

  const saveAndTest = () =>
    run(async () => {
      const { id } = await save();
      setTest('testing');
      const result = await providerApi.test(id).finally(() => setTest(undefined));
      cache.putProviderTest(id, result);
      setTest(result);
      if (result.failure === 'authentication') {
        form.setFields([{ name: 'api_key', errors: [AUTH_ERROR] }]);
      }
    });

  const saveAndClose = () =>
    run(async () => {
      await save();
      message.success('供应商已保存');
      setOpen(false);
    });

  const testLabel = !saved ? '保存并测试' : dirty ? '保存并检测' : '重新检测';

  return (
    <Drawer
      open={open}
      title={saved ? '编辑供应商' : '添加供应商'}
      size={600}
      onClose={() => setOpen(false)}
      afterOpenChange={(visible) => !visible && onClosed()}
      footer={
        <div className={shared.drawerFooter}>
          <Button onClick={() => setOpen(false)}>取消</Button>
          <Button type="primary" loading={persist.isPending} onClick={saveAndClose}>
            保存
          </Button>
        </div>
      }
    >
      <Form<ProviderInput>
        form={form}
        layout="vertical"
        onValuesChange={() => setDirty(true)}
        initialValues={provider ?? { kind: 'openai_compatible', timeout_seconds: 120 }}
      >
        <Form.Item
          label="供应商名称"
          name="name"
          rules={[{ required: true, whitespace: true, message: '请输入供应商名称' }]}
        >
          <Input maxLength={128} placeholder="如：硅基流动" />
        </Form.Item>
        <Form.Item label="接口协议" name="kind" rules={[{ required: true }]}>
          <Select
            disabled={Boolean(saved)}
            options={kinds.map((k) => ({ value: k.kind, label: k.display_name }))}
            onChange={(value) =>
              form.setFieldValue(
                'base_url',
                kinds.find((k) => k.kind === value)?.suggested_base_url,
              )
            }
          />
        </Form.Item>
        {shows('base_url') && (
          <Form.Item
            label="Base URL"
            name="base_url"
            rules={[
              { required: requires('base_url'), whitespace: true, message: '请输入接口地址' },
            ]}
          >
            <Input placeholder="https://api.example.com/v1" />
          </Form.Item>
        )}
        {shows('api_key') && (
          <Form.Item
            label="API Key"
            name="api_key"
            rules={[{ required: requires('api_key'), message: '请输入 API Key' }]}
          >
            <Input.Password
              autoComplete="new-password"
              placeholder={saved?.has_api_key ? '已配置，留空则保持不变' : '请输入 API Key'}
            />
          </Form.Item>
        )}
        {shows('api_version') && (
          <Form.Item
            label="API 版本"
            name="api_version"
            rules={[{ required: requires('api_version'), message: '请输入 API 版本' }]}
          >
            <Input placeholder="如：2024-10-21" />
          </Form.Item>
        )}
        {shows('region') && (
          <Form.Item
            label="服务区域"
            name="region"
            rules={[{ required: requires('region'), message: '请输入服务区域' }]}
          >
            <Input placeholder="如：us-east-1" />
          </Form.Item>
        )}
        {shows('timeout_seconds') && (
          <Form.Item label="请求超时时间（秒）" name="timeout_seconds">
            <InputNumber min={1} precision={0} className={styles.number} />
          </Form.Item>
        )}
        {shows('remark') && (
          <Form.Item label="备注" name="remark">
            <Input.TextArea maxLength={512} autoSize={{ minRows: 2, maxRows: 4 }} />
          </Form.Item>
        )}

        <div className={styles.test}>
          <Button loading={test === 'testing' || persist.isPending} onClick={saveAndTest}>
            {testLabel}
          </Button>
          {test && test !== 'testing' && (
            <TestStatus status={test.available ? 'passed' : 'failed'}>
              {test.available ? `连接成功 · ${test.latency_ms} ms` : failureLabel(test.failure)}
            </TestStatus>
          )}
        </div>
      </Form>
    </Drawer>
  );
}
