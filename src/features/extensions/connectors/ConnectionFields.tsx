import { Button, Checkbox, Flex, Form, Input, Radio, Select, Switch } from 'antd';
import { Plus, Trash2 } from 'lucide-react';
import type { McpConnection } from '@/api/extensions';
import { PendingLabel, visibilityOptions } from '../ExtensionsLayout';
import { hasCredentials, needsSecret, type ConnectionValues } from './connector';
import styles from './Connectors.module.css';

const authOptions = [
  { value: 'none', label: '无鉴权' },
  { value: 'bearer', label: 'Bearer Token' },
  { value: 'api_key', label: 'API Key' },
];

/**
 * 连接默认审批方式。“无需审批”后端暂不支持写操作（未验收幂等契约的写操作一律审批），
 * 而只读工具在“写操作需审批”下本就无需审批，选它不会有实际变化，先作占位。
 */
const approvalOptions = [
  { value: 'writes', label: '写操作需审批' },
  { value: 'always', label: '全部需审批' },
  { value: 'never', label: <PendingLabel label="无需审批" />, disabled: true },
];

/** 后端合计最多 16 个额外 Header。 */
const MAX_HEADERS = 16;

interface Props {
  /** 编辑已有连接器时传入：已保存的密钥、Header 可留空保持不变，并可整体启停。 */
  connection?: McpConnection;
}

/** 连接器的连接配置字段，添加与编辑共用（须放在 Form 中）。 */
export function ConnectionFields({ connection }: Props) {
  const form = Form.useFormInstance<ConnectionValues>();
  const auth = Form.useWatch('auth', form);
  const headers = Form.useWatch('headers', form) ?? [];
  const visibility = Form.useWatch('visibility', form);
  const enabled = Form.useWatch('enabled', form);
  const secretRequired = needsSecret(auth, connection);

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
      {auth === 'api_key' && (
        <Form.Item
          label="Header 名称"
          name="apiKeyHeader"
          rules={[{ required: true, whitespace: true, message: '请输入 Header 名称' }]}
        >
          <Input placeholder="X-API-Key" />
        </Form.Item>
      )}
      {auth !== 'none' && (
        <Form.Item
          label={auth === 'bearer' ? 'Bearer Token' : 'API Key'}
          name="secret"
          rules={[{ required: secretRequired, whitespace: true, message: '请输入密钥' }]}
        >
          <Input.Password
            autoComplete="new-password"
            placeholder={secretRequired ? undefined : '留空保持不变'}
          />
        </Form.Item>
      )}
      <HeaderFields />
      <Form.Item
        label="调用审批"
        name="approvalMode"
        tooltip="写操作每次调用前都需审批；可在工具页为单个工具单独设置。"
      >
        <Radio.Group options={approvalOptions} />
      </Form.Item>
      {connection && (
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
        <Radio.Group disabled={enabled === false} options={visibilityOptions} />
      </Form.Item>
      {visibility === 'public' && hasCredentials({ auth, headers }) && (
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

/** 额外 Header：按敏感信息保存，值不回显；已保存的项名称不可改，值留空保持不变。 */
function HeaderFields() {
  return (
    <Form.Item label="额外 Headers">
      <Form.List name="headers">
        {(fields, { add, remove }) => (
          <Flex vertical gap="small">
            {fields.map((field) => (
              <HeaderRow key={field.key} name={field.name} onRemove={() => remove(field.name)} />
            ))}
            <Button
              className={styles.addHeader}
              icon={<Plus size={14} />}
              disabled={fields.length >= MAX_HEADERS}
              onClick={() => add({ name: '' })}
            >
              添加 Header
            </Button>
          </Flex>
        )}
      </Form.List>
    </Form.Item>
  );
}

function HeaderRow({ name, onRemove }: { name: number; onRemove: () => void }) {
  const form = Form.useFormInstance<ConnectionValues>();
  const saved = Form.useWatch(['headers', name, 'saved'], form);
  return (
    <div className={styles.headerRow}>
      <Form.Item
        className={styles.headerField}
        name={[name, 'name']}
        rules={[
          { required: true, whitespace: true, message: '请输入名称' },
          { pattern: /^[A-Za-z0-9-]+$/, message: '仅支持字母、数字和连字符' },
        ]}
      >
        <Input placeholder="名称，如 X-Tenant" disabled={saved} />
      </Form.Item>
      <Form.Item
        className={styles.headerField}
        name={[name, 'value']}
        rules={[{ required: !saved, whitespace: true, message: '请输入值' }]}
      >
        <Input.Password autoComplete="new-password" placeholder={saved ? '留空保持不变' : '值'} />
      </Form.Item>
      <Button type="text" icon={<Trash2 size={15} />} aria-label="移除" onClick={onRemove} />
    </div>
  );
}
