import { Button, Checkbox, Flex, Form, Input, Radio, Select, Switch } from 'antd';
import { Plus, Trash2 } from 'lucide-react';
import type { McpConnection } from '@/api/extensions';
import { visibilityOptions } from '../ExtensionsLayout';
import {
  hasCredentials,
  headerNameError,
  needsSecret,
  plainHeadersChanged,
  type ConnectionValues,
} from './connector';
import styles from './Connectors.module.css';

const authOptions = [
  { value: 'none', label: '无鉴权' },
  { value: 'bearer', label: 'Bearer Token' },
  { value: 'api_key', label: 'API Key' },
];

/** 连接默认审批方式；工具可单独覆盖。未验收幂等契约的写操作无论如何都需审批。 */
const approvalOptions = [
  { value: 'writes', label: '写操作需审批' },
  { value: 'always', label: '全部需审批' },
  { value: 'never', label: '无需审批' },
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
          rules={[
            { required: true, whitespace: true, message: '请输入 Header 名称' },
            {
              validator: (_, value: string) => {
                const error = value && headerNameError(value, []);
                return error ? Promise.reject(new Error(error)) : Promise.resolve();
              },
            },
          ]}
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
      <HeaderFields connection={connection} />
      <Form.Item
        label="调用审批"
        name="approvalMode"
        tooltip="选“无需审批”时，写操作仍需审批（已验收幂等契约的除外）；可在工具页为单个工具单独设置。"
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

/**
 * 额外 Header：新增的按敏感信息保存，值不回显；已保存的项名称不可改，值留空保持不变。
 * 普通 Header（由其他客户端保存）只能整体替换：修改其中任一项时须重填全部普通 Header 的值。
 */
function HeaderFields({ connection }: Props) {
  const form = Form.useFormInstance<ConnectionValues>();
  const headers = Form.useWatch('headers', form) ?? [];
  const plainChanged = plainHeadersChanged(headers, connection);
  return (
    <Form.Item label="额外 Headers">
      <Form.List name="headers">
        {(fields, { add, remove }) => (
          <Flex vertical gap="small">
            {fields.map((field) => (
              <HeaderRow
                key={field.key}
                name={field.name}
                plainChanged={plainChanged}
                onRemove={() => remove(field.name)}
              />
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

interface HeaderRowProps {
  name: number;
  /** 普通 Header 有修改：已保存的普通 Header 须重填值。 */
  plainChanged: boolean;
  onRemove: () => void;
}

function HeaderRow({ name, plainChanged, onRemove }: HeaderRowProps) {
  const form = Form.useFormInstance<ConnectionValues>();
  const saved = Form.useWatch(['headers', name, 'saved'], form);
  const keep = saved === 'secret' || (saved === 'plain' && !plainChanged);
  return (
    <div className={styles.headerRow}>
      {/* 登记已保存项的类型，使其参与监听与提交（未登记的字段不会出现在表单值中） */}
      <Form.Item name={[name, 'saved']} hidden />
      <Form.Item
        className={styles.headerField}
        name={[name, 'name']}
        rules={[
          { required: true, whitespace: true, message: '请输入名称' },
          ({ getFieldValue }) => ({
            validator: (_, value: string) => {
              const all: ConnectionValues['headers'] = getFieldValue('headers') ?? [];
              const others = all.filter((_h, i) => i !== name).map((h) => h.name ?? '');
              const apiKey =
                getFieldValue('auth') === 'api_key' ? getFieldValue('apiKeyHeader') : undefined;
              const error = value && headerNameError(value, others, apiKey);
              return error ? Promise.reject(new Error(error)) : Promise.resolve();
            },
          }),
        ]}
      >
        <Input placeholder="名称，如 X-Tenant" disabled={Boolean(saved)} />
      </Form.Item>
      <Form.Item
        className={styles.headerField}
        name={[name, 'value']}
        rules={[
          { required: !keep, whitespace: true, message: '请输入值' },
          { pattern: /^[\x20-\x7E]*$/, message: '仅支持英文字母、数字和符号' },
          { max: 4096, message: '值过长' },
        ]}
      >
        <Input.Password autoComplete="new-password" placeholder={keep ? '留空保持不变' : '值'} />
      </Form.Item>
      <Button type="text" icon={<Trash2 size={15} />} aria-label="移除" onClick={onRemove} />
    </div>
  );
}
