import { useMutation } from '@tanstack/react-query';
import { App, Button, Checkbox, Drawer, Empty, Form, Input, Radio, Select, Tag } from 'antd';
import { useState } from 'react';
import { toolApi, type DiscoveredTool, type ToolEffect, type Visibility } from '@/api/extensions';
import { useCurrentUser } from '@/features/auth/useCurrentUser';
import {
  declaredEffect,
  descriptionFor,
  isPrivateHost,
  normalizeServerName,
  toolNameFor,
  type Connector,
} from './connector';
import { EffectTag, UncallableTag } from './EffectTag';
import { LabeledSwitch } from './LabeledSwitch';
import { useRefreshConnectors } from './queries';
import shared from '@/styles/shared.module.css';
import styles from './Connectors.module.css';

interface Props {
  /** 传入时为已有连接器补充工具：地址、前缀与鉴权方式固定，已添加的工具不可再选。 */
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

/** 一次发现的结果：连接参数与远端工具。 */
interface Discovery {
  url: string;
  serverName?: string;
  token?: string;
  tools: DiscoveredTool[];
}

/** 对每个发现到的工具的选择。 */
interface ToolPick {
  selected: boolean;
  effect: ToolEffect;
  approval: boolean;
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

/** 写操作默认调用前需审批，只读不需要。 */
const pickFor = (effect: ToolEffect, selected: boolean): ToolPick => ({
  selected,
  effect,
  approval: effect === 'write',
});

/** 添加连接器：连接 MCP 地址发现工具，勾选后逐个创建（每个远端工具对应一条 y-point 工具）。 */
export function AddConnectorDrawer({ connector, toolNames, onClosed }: Props) {
  const { message } = App.useApp();
  const refresh = useRefreshConnectors();
  const [form] = Form.useForm<ConnectionValues>();
  const auth = Form.useWatch('auth', form);
  // 远端未声明读写属性的工具，只有管理员可在核对后确认为只读
  const isAdmin = useCurrentUser().data?.role === 'admin';
  const [open, setOpen] = useState(true);
  const [found, setFound] = useState<Discovery>();
  const [picks, setPicks] = useState<Record<string, ToolPick>>({});
  const [visibility, setVisibility] = useState<Visibility>(connector?.visibility ?? 'private');
  const [shareCredentials, setShareCredentials] = useState(false);
  const [progress, setProgress] = useState(0);

  const added = new Set(connector?.tools.map((t) => t.mcp_tool_name));
  const selectable = found?.tools.filter((t) => !added.has(t.name)) ?? [];
  const chosen = selectable.filter((t) => picks[t.name]?.selected);
  // 新建时公开且带凭据须明确同意共享凭据；补充工具时沿用连接器已有的设置
  const needsShareConsent = !connector && visibility === 'public' && Boolean(found?.token);
  const share = connector
    ? connector.tools.some((t) => t.share_credentials)
    : needsShareConsent && shareCredentials;

  const updatePick = (name: string, change: Partial<ToolPick>) =>
    setPicks((prev) => ({ ...prev, [name]: { ...prev[name], ...change } }));

  const selectAll = (selected: boolean) =>
    setPicks((prev) => ({
      ...prev,
      ...Object.fromEntries(selectable.map((t) => [t.name, { ...prev[t.name], selected }])),
    }));

  const discover = useMutation({
    mutationFn: ({ url, auth, token }: ConnectionValues) =>
      toolApi.discover(url.trim(), auth === 'bearer' ? token : undefined),
    onSuccess: (tools, { url, serverName, auth, token }) => {
      // 补充工具时沿用连接器已有的前缀（表单中该项不可编辑）
      const prefix = connector ? connector.serverName : serverName;
      setFound({
        url: url.trim(),
        serverName: prefix ? normalizeServerName(prefix) : undefined,
        token: auth === 'bearer' ? token : undefined,
        tools,
      });
      setPicks(
        Object.fromEntries(
          tools.map((t) => [t.name, pickFor(declaredEffect(t), !added.has(t.name))]),
        ),
      );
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
      for (const tool of chosen) {
        const name = toolNameFor(tool.name, found!.serverName, taken);
        const { effect, approval } = picks[tool.name];
        try {
          await toolApi.createMcp({
            name,
            description: descriptionFor(tool),
            mcp_url: found!.url,
            mcp_tool_name: tool.name,
            mcp_bearer_token: found!.token,
            visibility,
            share_credentials: share,
            requires_approval: approval,
            effect,
          });
          taken.add(name);
        } catch (error) {
          failures.push(`${tool.name}：${(error as Error).message}`);
        }
        setProgress((n) => n + 1);
      }
      return failures;
    },
    onSettled: refresh,
    onSuccess: (failures) => {
      const done = chosen.length - failures.length;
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

  const submitLabel = create.isPending
    ? `正在添加 ${progress}/${chosen.length}`
    : chosen.length
      ? `添加 ${chosen.length} 个工具`
      : '添加工具';

  return (
    <Drawer
      open={open}
      title={connector ? `添加工具 · ${connector.name}` : '添加连接器'}
      size={640}
      onClose={() => setOpen(false)}
      afterOpenChange={(visible) => !visible && onClosed()}
      footer={
        <div className={shared.drawerFooter}>
          <Button onClick={() => setOpen(false)}>取消</Button>
          <Button
            type="primary"
            disabled={!chosen.length}
            loading={create.isPending}
            onClick={submit}
          >
            {submitLabel}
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
        {/* 补充工具时沿用连接器的鉴权方式，避免同一连接器的工具凭据不一致 */}
        <Form.Item label="鉴权方式" name="auth">
          <Select options={authOptions} disabled={Boolean(connector)} />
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
        <section className={styles.section}>
          <div className={styles.sectionHead}>
            <h3 className={styles.sectionTitle}>选择工具</h3>
            {selectable.length > 0 && (
              <Checkbox
                checked={chosen.length === selectable.length}
                indeterminate={chosen.length > 0 && chosen.length < selectable.length}
                onChange={(e) => selectAll(e.target.checked)}
              >
                全选 · 已选择 {chosen.length} / {selectable.length}
              </Checkbox>
            )}
          </div>
          {found.tools.length === 0 ? (
            <Empty image={Empty.PRESENTED_IMAGE_SIMPLE} description="该服务没有可用的工具" />
          ) : (
            <ul className={styles.toolList}>
              {found.tools.map((tool) => (
                <DiscoveredToolRow
                  key={tool.name}
                  tool={tool}
                  pick={picks[tool.name]}
                  exists={added.has(tool.name)}
                  canConfirmReadOnly={isAdmin}
                  onChange={(change) => updatePick(tool.name, change)}
                />
              ))}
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

interface RowProps {
  tool: DiscoveredTool;
  pick: ToolPick;
  /** 连接器中已有该工具：只展示，不可再选。 */
  exists: boolean;
  /** 管理员可把未声明读写属性的工具确认为只读。 */
  canConfirmReadOnly: boolean;
  onChange: (change: Partial<ToolPick>) => void;
}

/** 发现到的一个远端工具：勾选、读写属性与审批设置。 */
function DiscoveredToolRow({ tool, pick, exists, canConfirmReadOnly, onChange }: RowProps) {
  const undeclared = tool.read_only === null;
  const effect =
    canConfirmReadOnly && undeclared && !exists ? (
      <Select<ToolEffect>
        size="small"
        value={pick.effect}
        // 读写属性随之调整审批默认值
        onChange={(next) => onChange(pickFor(next, pick.selected))}
        options={[
          { value: 'write', label: '写操作 · 未声明' },
          { value: 'read', label: '只读（管理员确认）' },
        ]}
        popupMatchSelectWidth={false}
      />
    ) : (
      <EffectTag effect={pick.effect} undeclared={undeclared} />
    );

  return (
    <li className={styles.toolRow} data-disabled={exists}>
      <Checkbox
        disabled={exists}
        checked={exists || pick.selected}
        onChange={(e) => onChange({ selected: e.target.checked })}
      />
      <div className={styles.toolInfo}>
        <div className={styles.toolName}>
          {tool.name}
          {effect}
          {!exists && pick.effect === 'write' && <UncallableTag />}
        </div>
        {tool.description && <p className={styles.toolDescription}>{tool.description}</p>}
      </div>
      {exists ? (
        <Tag variant="filled">已添加</Tag>
      ) : (
        <LabeledSwitch
          label="需审批"
          checked={pick.approval}
          onChange={(approval) => onChange({ approval })}
        />
      )}
    </li>
  );
}
