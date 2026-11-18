import { Checkbox, Form, Input, Radio, Select } from 'antd';
import { isPrivateHost, type ConnectionValues } from './connector';
import styles from './Connectors.module.css';

/** 后端尚未支持的配置项：保留在表单中，标注暂未开放（不可编辑）。 */
const Pending = ({ label }: { label: string }) => (
  <>
    {label}
    <span className={styles.hint}>暂未开放</span>
  </>
);

const transportOptions = [
  { value: 'http', label: 'Streamable HTTP' },
  { value: 'stdio', label: 'stdio（仅管理员）· 暂未开放', disabled: true },
];

const authOptions = [
  { value: 'none', label: '无鉴权' },
  { value: 'bearer', label: 'Bearer Token' },
  { value: 'apiKey', label: 'API Key · 暂未开放', disabled: true },
];

interface Props {
  /** 编辑已有连接器时传入：serverName 不可改，已配置的凭据可留空保持不变。 */
  editing?: { hasCredentials: boolean };
}

/** 连接器的连接配置字段，添加与编辑共用（须放在 Form 中）。 */
export function ConnectionFields({ editing }: Props) {
  const form = Form.useFormInstance<ConnectionValues>();
  const auth = Form.useWatch('auth', form);
  const visibility = Form.useWatch('visibility', form);
  const keepsCredentials = Boolean(editing?.hasCredentials);

  return (
    <>
      <div className={styles.pair}>
        <Form.Item label={<Pending label="名称" />}>
          <Input disabled placeholder="连接显示名" />
        </Form.Item>
        <Form.Item
          label="serverName（工具前缀）"
          name="serverName"
          tooltip="作为工具名前缀（如 deepwiki_ask_question），区分不同连接器的同名工具，也用作连接器名称。"
          rules={[
            { pattern: /^[a-zA-Z][\w-]{0,31}$/, message: '以字母开头，仅含字母、数字、-、_' },
          ]}
        >
          <Input placeholder="my-server" disabled={Boolean(editing)} />
        </Form.Item>
      </div>
      <Form.Item label="传输方式">
        <Select value="http" options={transportOptions} />
      </Form.Item>
      <Form.Item
        label="MCP URL"
        name="url"
        rules={[
          { required: true, message: '请输入 MCP URL' },
          { type: 'url', message: '地址格式不正确' },
          { pattern: /^https:\/\//i, message: '仅支持 HTTPS 地址' },
          {
            validator: (_, value: string) =>
              value && isPrivateHost(value)
                ? Promise.reject(new Error('局域网与本机地址暂未开放，当前仅支持公网 HTTPS'))
                : Promise.resolve(),
          },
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
      <Form.Item label={<Pending label="额外 Headers（可选 JSON）" />}>
        <Input.TextArea disabled rows={2} placeholder='{"X-Tenant": "team-a"}' />
      </Form.Item>
      <Form.Item label="可见范围" name="visibility">
        <Radio.Group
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
