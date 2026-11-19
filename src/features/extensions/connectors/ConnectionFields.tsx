import { Checkbox, Form, Input, Radio, Select, Switch } from 'antd';
import { PendingLabel } from '../ExtensionsLayout';
import type { ConnectionValues } from './connector';

const authOptions = [
  { value: 'none', label: '无鉴权' },
  { value: 'bearer', label: 'Bearer Token' },
];

interface Props {
  /** 编辑已有连接器时传入：已配置的凭据可留空保持不变，并可整体启停。 */
  editing?: { hasCredentials: boolean };
}

/** 连接器的连接配置字段，添加与编辑共用（须放在 Form 中）。 */
export function ConnectionFields({ editing }: Props) {
  const form = Form.useFormInstance<ConnectionValues>();
  const auth = Form.useWatch('auth', form);
  const visibility = Form.useWatch('visibility', form);
  const enabled = Form.useWatch('enabled', form);
  const keepsCredentials = Boolean(editing?.hasCredentials);

  return (
    <>
      <Form.Item
        label="名称"
        name="name"
        rules={[
          { required: true, whitespace: true, message: '请输入名称' },
          { max: 64, message: '最多 64 个字' },
        ]}
      >
        <Input placeholder="如：PMS 生产管理系统" />
      </Form.Item>
      <Form.Item
        label="MCP URL"
        name="url"
        rules={[
          { required: true, message: '请输入 MCP URL' },
          { type: 'url', message: '地址格式不正确' },
          { pattern: /^https?:\/\//i, message: '仅支持 HTTP 或 HTTPS 地址' },
        ]}
      >
        <Input placeholder="https://example.com/mcp" />
      </Form.Item>
      <Form.Item label="鉴权方式" name="auth">
        <Select options={authOptions} />
      </Form.Item>
      {auth === 'bearer' && (
        <Form.Item
          label="Bearer Token"
          name="token"
          rules={[{ required: !keepsCredentials, message: '请输入 Token' }]}
        >
          <Input.Password
            autoComplete="new-password"
            placeholder={keepsCredentials ? '留空保持不变' : undefined}
          />
        </Form.Item>
      )}
      <Form.Item label={<PendingLabel label="额外 Headers（可选 JSON）" />}>
        <Input.TextArea disabled rows={2} placeholder='{"X-Tenant": "team-a"}' />
      </Form.Item>
      {editing && (
        <Form.Item
          label="启用"
          name="enabled"
          valuePropName="checked"
          tooltip="停用后，其下工具都不能调用，进行中的调用会被取消。"
        >
          <Switch />
        </Form.Item>
      )}
      {/* 停用的连接器不能保存工具设置，重新启用后再调整可见范围 */}
      <Form.Item label="可见范围" name="visibility">
        <Radio.Group
          disabled={enabled === false}
          options={[
            { value: 'private', label: '仅自己' },
            { value: 'public', label: '公开' },
          ]}
        />
      </Form.Item>
      {visibility === 'public' && auth === 'bearer' && (
        <Form.Item
          name="shareCredentials"
          valuePropName="checked"
          rules={[
            {
              validator: (_, checked: boolean) =>
                checked
                  ? Promise.resolve()
                  : Promise.reject(new Error('公开带凭据的连接器，需允许他人使用你的凭据')),
            },
          ]}
        >
          <Checkbox>允许他人使用我的凭据调用这些工具</Checkbox>
        </Form.Item>
      )}
    </>
  );
}
