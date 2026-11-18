import { useMutation } from '@tanstack/react-query';
import {
  App,
  Button,
  Checkbox,
  Drawer,
  Empty,
  Form,
  Input,
  Radio,
  Select,
  Switch,
  Tag,
} from 'antd';
import { useState } from 'react';
import { toolApi, type DiscoveredTool, type ToolEffect, type Visibility } from '@/api/extensions';
import { useCurrentUser } from '@/features/auth/useCurrentUser';
import { EffectTag, UncallableTag } from './EffectTag';
import {
  descriptionFor,
  isPrivateHost,
  declaredEffect,
  normalizeServerName,
  toolNameFor,
  type Connector,
} from './connector';
import { useConnectorCache } from './queries';
import styles from './Connectors.module.css';

interface Props {
  /** 传入时为已有连接器补充工具：地址固定，已添加的工具不可再选。 */
  connector?: Connector;
  /** 我已用过的工具名，新建时避免重名。 */
  toolNames: string[];
  onClosed: () => void;
}

type Auth = 'none' | 'bearer' | 'apiKey';

interface ConnectionValues {
  serverName?: string;
  url: string;
  auth: Auth;
  token?: string;
}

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

/** 添加连接器：连接 MCP 地址发现工具，勾选后逐个创建（每个远端工具对应一条 y-point 工具）。 */
export function AddConnectorDrawer({ connector, toolNames, onClosed }: Props) {
  const { message } = App.useApp();
  const cache = useConnectorCache();
  const [form] = Form.useForm<ConnectionValues>();
  const [open, setOpen] = useState(true);
  const auth = Form.useWatch('auth', form);
  const [found, setFound] = useState<{
    url: string;
    serverName?: string;
    token?: string;
    tools: DiscoveredTool[];
  }>();
  const [selected, setSelected] = useState<string[]>([]);
  const [approval, setApproval] = useState<Record<string, boolean>>({});
  const [effects, setEffects] = useState<Record<string, ToolEffect>>({});
  // 远端未声明读写属性的工具，只有管理员可在核对后确认为只读
  const isAdmin = useCurrentUser().data?.role === 'admin';
  const [visibility, setVisibility] = useState<Visibility>(connector?.visibility ?? 'private');
  const [shareCredentials, setShareCredentials] = useState(false);
  const [progress, setProgress] = useState(0);

  const added = new Set(connector?.tools.map((t) => t.mcp_tool_name));
  const selectable = found?.tools.filter((t) => !added.has(t.name)) ?? [];
  // 新建时公开且带凭据须明确同意共享凭据；补充工具时沿用连接器已有的设置
  const needsShareConsent = !connector && visibility === 'public' && Boolean(found?.token);
  const share = connector
    ? connector.tools.some((t) => t.share_credentials)
    : needsShareConsent && shareCredentials;

  const discover = useMutation({
    mutationFn: ({ url, auth, token }: ConnectionValues) =>
      toolApi.discover(url.trim(), auth === 'bearer' ? token : undefined),
    onSuccess: (tools, { url, serverName, auth, token }) => {
      // 补充工具时沿用连接器已有的前缀（表单中该项不可编辑）
      const prefix = connector ? connector.serverName : serverName;
      setFound({
        url: url.trim(),
        serverName: prefix ? normalizeServerName(prefix) : undefined,
        token: auth === 'bearer' && token ? token : undefined,
        tools,
      });
      const fresh = tools.filter((t) => !added.has(t.name));
      setSelected(fresh.map((t) => t.name));
      setEffects(Object.fromEntries(tools.map((t) => [t.name, declaredEffect(t)])));
      setApproval(Object.fromEntries(tools.map((t) => [t.name, declaredEffect(t) === 'write'])));
    },
    onError: (error) => {
      message.error(error.message);
    },
  });

  /** 逐个创建：每次创建后端都会重新连接远端核对工具结构，并发容易触发限流。 */
  const create = useMutation({
    mutationFn: async () => {
      const taken = new Set(toolNames);
      const failures: string[] = [];
      setProgress(0);
      for (const tool of selectable.filter((t) => selected.includes(t.name))) {
        const name = toolNameFor(tool.name, found!.serverName, taken);
        try {
          await toolApi.createMcp({
            name,
            description: descriptionFor(tool),
            mcp_url: found!.url,
            mcp_tool_name: tool.name,
            mcp_bearer_token: found!.token,
            visibility,
            share_credentials: share,
            requires_approval: approval[tool.name],
            effect: effects[tool.name],
          });
          taken.add(name);
        } catch (error) {
          failures.push(`${tool.name}：${(error as Error).message}`);
        }
        setProgress((n) => n + 1);
      }
      return failures;
    },
    onSettled: () => cache.refresh(),
    onSuccess: (failures) => {
      const done = selected.length - failures.length;
      if (failures.length) {
        message.warning(
          `已添加 ${done} 个工具，${failures.length} 个失败：${failures.join('；')}`,
          8,
        );
      } else {
        message.success(connector ? `已添加 ${done} 个工具` : '连接器已添加');
      }
      if (done > 0) setOpen(false);
    },
  });

  const submit = () => {
    if (needsShareConsent && !shareCredentials) {
      message.warning('公开带凭据的连接器，需允许他人使用你的凭据');
      return;
    }
    create.mutate();
  };

  /** 读写属性随之调整审批默认值：只读不审批，写操作需审批。 */
  const changeEffect = (name: string, effect: ToolEffect) => {
    setEffects((prev) => ({ ...prev, [name]: effect }));
    setApproval((prev) => ({ ...prev, [name]: effect === 'write' }));
  };

  const toggle = (name: string, checked: boolean) =>
    setSelected((prev) => (checked ? [...prev, name] : prev.filter((n) => n !== name)));

  return (
    <Drawer
      open={open}
      title={connector ? `添加工具 · ${connector.name}` : '添加连接器'}
      size={640}
      onClose={() => setOpen(false)}
      afterOpenChange={(visible) => !visible && onClosed()}
      footer={
        <div className={styles.footer}>
          <Button onClick={() => setOpen(false)}>取消</Button>
          <Button
            type="primary"
            disabled={!selected.length}
            loading={create.isPending}
            onClick={submit}
          >
            {create.isPending
              ? `正在添加 ${progress}/${selected.length}`
              : selected.length
                ? `添加 ${selected.length} 个工具`
                : '添加工具'}
          </Button>
        </div>
      }
    >
      <Form<ConnectionValues>
        form={form}
        layout="vertical"
        initialValues={{
          url: connector?.url,
          serverName: connector?.serverName,
          auth: connector?.hasCredentials ? 'bearer' : 'none',
        }}
        onFinish={discover.mutate}
      >
        <div className={styles.pair}>
          <Form.Item label={<Pending label="名称" />}>
            <Input disabled placeholder="连接显示名，暂以 serverName 或域名显示" />
          </Form.Item>
          <Form.Item
            label="serverName（工具前缀）"
            name="serverName"
            tooltip="作为工具名前缀（如 deepwiki_ask_question），区分不同连接器的同名工具，也用作连接器名称。"
            rules={[
              { pattern: /^[a-zA-Z][\w-]{0,31}$/, message: '以字母开头，仅含字母、数字、-、_' },
            ]}
          >
            <Input placeholder="my-server" disabled={Boolean(connector)} />
          </Form.Item>
        </div>
        <Form.Item label="传输方式">
          <Select value="http" options={transportOptions} disabled={Boolean(connector)} />
        </Form.Item>
        <Form.Item
          label="MCP URL"
          name="url"
          extra="当前仅支持公网 HTTPS 地址。"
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
          <Input placeholder="https://example.com/mcp" disabled={Boolean(connector)} />
        </Form.Item>
        <Form.Item label="鉴权方式" name="auth">
          <Select options={authOptions} />
        </Form.Item>
        {auth === 'bearer' && (
          <Form.Item
            label="Bearer Token"
            name="token"
            rules={[{ required: true, message: '请输入 Token' }]}
            extra={
              connector?.hasCredentials
                ? '该连接器已配置凭据，出于安全原因无法读取，请重新输入以发现工具。'
                : '仅在连接与创建时提交，加密保存，之后无法查看。'
            }
          >
            <Input.Password autoComplete="new-password" />
          </Form.Item>
        )}
        <Form.Item label={<Pending label="额外 Headers（可选 JSON）" />}>
          <Input.TextArea disabled rows={2} placeholder='{"X-Tenant": "team-a"}' />
        </Form.Item>
        <Button htmlType="submit" loading={discover.isPending}>
          {found ? '重新发现工具' : '连接并发现工具'}
        </Button>
      </Form>

      {found && (
        <section className={styles.discovered}>
          <div className={styles.sectionHead}>
            <h3 className={styles.sectionTitle}>选择工具</h3>
            {selectable.length > 0 && (
              <Checkbox
                checked={selected.length === selectable.length}
                indeterminate={selected.length > 0 && selected.length < selectable.length}
                onChange={(e) => setSelected(e.target.checked ? selectable.map((t) => t.name) : [])}
              >
                全选 · 已选择 {selected.length} / {selectable.length}
              </Checkbox>
            )}
          </div>
          {found.tools.length === 0 ? (
            <Empty image={Empty.PRESENTED_IMAGE_SIMPLE} description="该服务没有可用的工具" />
          ) : (
            <ul className={styles.toolList}>
              {found.tools.map((tool) => {
                const exists = added.has(tool.name);
                return (
                  <li key={tool.name} className={styles.toolRow} data-disabled={exists}>
                    <Checkbox
                      disabled={exists}
                      checked={exists || selected.includes(tool.name)}
                      onChange={(e) => toggle(tool.name, e.target.checked)}
                    />
                    <div className={styles.toolInfo}>
                      <div className={styles.toolName}>
                        {tool.name}
                        {isAdmin && tool.read_only === null && !exists ? (
                          <Select<ToolEffect>
                            size="small"
                            value={effects[tool.name]}
                            onChange={(effect) => changeEffect(tool.name, effect)}
                            options={[
                              { value: 'write', label: '写操作 · 未声明' },
                              { value: 'read', label: '只读（管理员确认）' },
                            ]}
                            popupMatchSelectWidth={false}
                          />
                        ) : (
                          <EffectTag
                            effect={effects[tool.name]}
                            undeclared={tool.read_only === null}
                          />
                        )}
                        {!exists && effects[tool.name] === 'write' && <UncallableTag />}
                      </div>
                      {tool.description && (
                        <p className={styles.toolDescription}>{tool.description}</p>
                      )}
                    </div>
                    {exists ? (
                      <Tag variant="filled">已添加</Tag>
                    ) : (
                      <label className={styles.switchLabel}>
                        需审批
                        <Switch
                          size="small"
                          checked={approval[tool.name]}
                          onChange={(checked) =>
                            setApproval((prev) => ({ ...prev, [tool.name]: checked }))
                          }
                        />
                      </label>
                    )}
                  </li>
                );
              })}
            </ul>
          )}

          {!connector && (
            <Form layout="vertical" className={styles.visibility}>
              <Form.Item label="可见范围" extra="公开后，其他用户可在 AI员工中选用这些工具。">
                <Radio.Group
                  value={visibility}
                  onChange={(e) => setVisibility(e.target.value)}
                  options={[
                    { value: 'private', label: '仅自己' },
                    { value: 'public', label: '公开' },
                  ]}
                />
              </Form.Item>
              {needsShareConsent && (
                <Checkbox
                  checked={shareCredentials}
                  onChange={(e) => setShareCredentials(e.target.checked)}
                >
                  允许他人使用我的凭据调用这些工具
                </Checkbox>
              )}
            </Form>
          )}
        </section>
      )}
    </Drawer>
  );
}
