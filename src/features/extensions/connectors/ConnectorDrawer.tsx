import { useMutation } from '@tanstack/react-query';
import { App, Button, Drawer, Empty, Form, Input, Pagination, Popconfirm, Tabs, Tag } from 'antd';
import { RefreshCw, Trash2 } from 'lucide-react';
import { useState } from 'react';
import { toolApi, type DiscoveredTool, type ToolChanges, type ToolDetail } from '@/api/extensions';
import { useCurrentUser } from '@/features/auth/useCurrentUser';
import { useAction } from '@/hooks/useAction';
import { usePagination } from '@/hooks/usePagination';
import { ConnectionFields } from './ConnectionFields';
import {
  connectionChanges,
  connectionValuesOf,
  declaredEffect,
  descriptionFor,
  TOOL_PAGE_SIZE,
  toolNameFor,
  type ConnectionValues,
  type Connector,
} from './connector';
import { EffectTag, UncallableTag } from './EffectTag';
import { LabeledSwitch } from './LabeledSwitch';
import { useRefreshConnectors } from './queries';
import shared from '@/styles/shared.module.css';
import styles from './Connectors.module.css';

interface Props {
  connector: Connector;
  /** 我已用过的工具名，启用远端新工具时避免重名。 */
  toolNames: string[];
  onClosed: () => void;
}

type TabKey = 'basic' | 'tools';

/** 正在进行的操作：连接器级，已有工具的某一项，或启用某个远端新工具（对应控件显示加载中）。 */
type Busy =
  'connector' | `${number}:${'approval' | 'enabled' | 'effect' | 'remove'}` | `remote:${string}`;

type Act = (target: Busy, action: () => Promise<unknown>, done: string) => Promise<boolean>;

/** 工具页的一行：已添加的工具，或远端新增、尚未启用的工具。 */
type ToolEntry = { kind: 'added'; tool: ToolDetail } | { kind: 'remote'; tool: DiscoveredTool };

/** 最近一次刷新得到的远端工具，以及刷新时输入的凭据（启用新工具时使用）。 */
interface Remote {
  tools: DiscoveredTool[];
  token?: string;
}

/**
 * 依次更新连接器下的每个工具：每次更新后端都会重新连接远端核对工具结构，远端偶发失败时
 * 继续更新其余工具，最后汇总报错，避免中途停下造成更多工具处于不一致的状态；再次保存即可重试。
 */
async function updateEach(tools: ToolDetail[], changes: ToolChanges) {
  const failures: string[] = [];
  for (const tool of tools) {
    try {
      await toolApi.update(tool, changes);
    } catch (error) {
      failures.push(`${tool.mcp_tool_name}：${(error as Error).message}`);
    }
  }
  if (failures.length) {
    throw new Error(`${failures.length} 个工具保存失败，请重试（${failures.join('；')}）`);
  }
}

/** 编辑连接器：基础信息（连接配置）与工具（审批、启停、删除，刷新同步远端工具）。 */
export function ConnectorDrawer({ connector, toolNames, onClosed }: Props) {
  const { message, modal } = App.useApp();
  const refresh = useRefreshConnectors();
  const { run } = useAction(refresh);
  // 远端未声明读写属性的工具，管理员可在核对后确认为只读
  const isAdmin = useCurrentUser().data?.role === 'admin';
  const [form] = Form.useForm<ConnectionValues>();
  // 保存后按新的连接器数据重建表单（初始值只在挂载时生效）
  const [formKey, setFormKey] = useState(0);
  const [open, setOpen] = useState(true);
  const [tab, setTab] = useState<TabKey>('basic');
  const [busy, setBusy] = useState<Busy>();
  const [remote, setRemote] = useState<Remote>();

  const act: Act = async (target, action, done) => {
    setBusy(target);
    const ok = await run(action, done);
    setBusy(undefined);
    return ok;
  };

  const save = () =>
    form.validateFields().then(
      async (values) => {
        const changes = connectionChanges(connector, values);
        if (!changes) {
          message.info('没有需要保存的修改');
          return;
        }
        const ok = await act(
          'connector',
          () => updateEach(connector.tools, changes),
          '连接器已保存',
        );
        if (ok) setFormKey((k) => k + 1);
      },
      () => undefined,
    );

  const discover = useMutation({
    mutationFn: (token?: string) => toolApi.discover(connector.url, token),
    onSuccess: (tools, token) => setRemote({ tools, token }),
    onError: (error) => {
      message.error(error.message);
    },
  });

  /** 已保存的凭据无法读取，带凭据的连接器刷新时需重新输入。 */
  const refreshTools = () => {
    if (!connector.hasCredentials) {
      discover.mutate(undefined);
      return;
    }
    let token = '';
    modal.confirm({
      title: '输入访问凭据以刷新',
      icon: null,
      content: (
        <Input.Password
          autoFocus
          placeholder="Bearer Token"
          autoComplete="new-password"
          onChange={(e) => (token = e.target.value)}
        />
      ),
      okText: '刷新',
      onOk: () => token.trim() && discover.mutateAsync(token.trim()).catch(() => undefined),
    });
  };

  const changeTab = (key: string) => {
    setTab(key as TabKey);
    // 首次进入工具页时自动同步一次远端工具（带凭据的需用户输入后手动刷新）
    if (key === 'tools' && !remote && !connector.hasCredentials) discover.mutate(undefined);
  };

  const added = new Set(connector.tools.map((t) => t.mcp_tool_name));
  const remoteNames = remote && new Set(remote.tools.map((t) => t.name));
  const remoteOnly = remote?.tools.filter((t) => !added.has(t.name)) ?? [];
  // 已有工具在前，远端新增、尚未启用的在后，合并分页
  const entries: ToolEntry[] = [
    ...connector.tools.map((tool) => ({ kind: 'added' as const, tool })),
    ...remoteOnly.map((tool) => ({ kind: 'remote' as const, tool })),
  ];
  const { pageItems, pagination } = usePagination(entries, TOOL_PAGE_SIZE);

  /** 启用远端新工具：按连接器现有的前缀、可见范围与凭据创建。 */
  const enableRemote = (tool: DiscoveredTool) => {
    const effect = declaredEffect(tool);
    return act(
      `remote:${tool.name}`,
      () =>
        toolApi.createMcp({
          name: toolNameFor(tool.name, connector.serverName, new Set(toolNames)),
          description: descriptionFor(tool),
          mcp_url: connector.url,
          mcp_tool_name: tool.name,
          mcp_bearer_token: remote?.token,
          visibility: connector.visibility,
          share_credentials: connector.tools.some((t) => t.share_credentials),
          requires_approval: effect === 'write',
          effect,
        }),
      '工具已启用',
    );
  };

  const footer =
    tab === 'basic' ? (
      <div className={shared.drawerFooter}>
        <Button onClick={() => setOpen(false)}>取消</Button>
        <Button type="primary" loading={busy === 'connector'} onClick={save}>
          保存
        </Button>
      </div>
    ) : (
      <div className={shared.drawerFooter}>
        <Button onClick={() => setOpen(false)}>关闭</Button>
      </div>
    );

  const basic = (
    <Form<ConnectionValues>
      key={formKey}
      form={form}
      layout="vertical"
      initialValues={connectionValuesOf(connector)}
      disabled={busy === 'connector'}
    >
      <ConnectionFields editing={{ hasCredentials: connector.hasCredentials }} />
    </Form>
  );

  const tools = (
    <section className={styles.toolsPane}>
      <div className={styles.toolsBar}>
        <Button
          size="small"
          icon={<RefreshCw size={14} />}
          loading={discover.isPending}
          onClick={refreshTools}
        >
          刷新
        </Button>
      </div>
      {entries.length === 0 ? (
        <Empty image={Empty.PRESENTED_IMAGE_SIMPLE} description="没有工具" />
      ) : (
        <ul className={styles.toolList}>
          {pageItems.map((entry) =>
            entry.kind === 'added' ? (
              <ToolRow
                key={entry.tool.id}
                tool={entry.tool}
                removedRemotely={Boolean(
                  remoteNames && !remoteNames.has(entry.tool.mcp_tool_name ?? ''),
                )}
                busy={busy}
                canConfirmReadOnly={isAdmin}
                onAct={act}
              />
            ) : (
              <RemoteToolRow
                key={entry.tool.name}
                tool={entry.tool}
                busy={busy}
                onEnable={() => enableRemote(entry.tool)}
              />
            ),
          )}
        </ul>
      )}
      <Pagination size="small" align="end" hideOnSinglePage {...pagination} />
    </section>
  );

  return (
    <Drawer
      open={open}
      title={connector.name}
      size={640}
      onClose={() => setOpen(false)}
      afterOpenChange={(visible) => !visible && onClosed()}
      footer={footer}
    >
      <Tabs
        activeKey={tab}
        onChange={changeTab}
        // 全局去掉了标签栏下方的间距（列表页由容器 gap 控制），抽屉内单独留出分区间距
        styles={{ header: { marginBottom: 'var(--ant-margin-lg)' } }}
        items={[
          { key: 'basic', label: '基础信息', children: basic },
          { key: 'tools', label: `工具（${connector.tools.length}）`, children: tools },
        ]}
      />
    </Drawer>
  );
}

interface ToolRowProps {
  tool: ToolDetail;
  /** 最近一次刷新时远端已没有该工具。 */
  removedRemotely: boolean;
  busy?: Busy;
  /** 管理员可把未验收的写操作工具确认为只读。 */
  canConfirmReadOnly: boolean;
  onAct: Act;
}

/** 连接器中的一个工具：读写属性、审批、启停与删除。任一操作进行中时其余控件不可用。 */
function ToolRow({ tool, removedRemotely, busy, canConfirmReadOnly, onAct }: ToolRowProps) {
  const locked = busy !== undefined;
  const uncallable = tool.effect === 'write' && !tool.write_contract_verified;
  const update = (field: 'approval' | 'enabled' | 'effect', changes: ToolChanges, done: string) =>
    onAct(`${tool.id}:${field}`, () => toolApi.update(tool, changes), done);

  return (
    <li className={styles.toolRow} data-disabled={!tool.enabled}>
      <div className={styles.toolInfo}>
        <div className={styles.toolName}>
          {tool.mcp_tool_name}
          <EffectTag effect={tool.effect} />
          {uncallable && <UncallableTag />}
          {removedRemotely && (
            <Tag color="error" variant="filled">
              远端已移除
            </Tag>
          )}
          {uncallable && canConfirmReadOnly && (
            <Button
              type="link"
              size="small"
              loading={busy === `${tool.id}:effect`}
              disabled={locked}
              // 后端沿用上一版本的恢复策略，改为只读须同时提交 safe
              onClick={() =>
                update(
                  'effect',
                  { effect: 'read', recovery_policy: 'safe' },
                  '已确认为只读，可以调用',
                )
              }
            >
              确认为只读
            </Button>
          )}
        </div>
        <p className={styles.toolDescription}>{tool.description}</p>
      </div>
      <LabeledSwitch
        label="需审批"
        checked={tool.requires_approval}
        loading={busy === `${tool.id}:approval`}
        disabled={locked}
        onChange={(checked) =>
          update(
            'approval',
            { requires_approval: checked },
            checked ? '调用前需审批' : '已取消审批',
          )
        }
      />
      <LabeledSwitch
        label="启用"
        checked={tool.enabled}
        loading={busy === `${tool.id}:enabled`}
        disabled={locked}
        onChange={(checked) =>
          update(
            'enabled',
            { enabled: checked },
            checked ? '工具已启用' : '工具已停用，AI员工不再调用',
          )
        }
      />
      <Popconfirm
        title="删除这个工具？"
        okText="删除"
        okButtonProps={{ danger: true }}
        onConfirm={() => onAct(`${tool.id}:remove`, () => toolApi.remove(tool.id), '工具已删除')}
      >
        <Button
          type="text"
          size="small"
          icon={<Trash2 size={15} />}
          aria-label="删除工具"
          loading={busy === `${tool.id}:remove`}
          disabled={locked}
        />
      </Popconfirm>
    </li>
  );
}

interface RemoteToolRowProps {
  tool: DiscoveredTool;
  busy?: Busy;
  onEnable: () => Promise<boolean>;
}

/** 远端新增、尚未启用的工具：打开“启用”即创建。 */
function RemoteToolRow({ tool, busy, onEnable }: RemoteToolRowProps) {
  return (
    <li className={styles.toolRow} data-disabled>
      <div className={styles.toolInfo}>
        <div className={styles.toolName}>
          {tool.name}
          <EffectTag effect={declaredEffect(tool)} undeclared={tool.read_only === null} />
          <Tag variant="filled">未启用</Tag>
        </div>
        {tool.description && <p className={styles.toolDescription}>{tool.description}</p>}
      </div>
      <LabeledSwitch
        label="启用"
        checked={false}
        loading={busy === `remote:${tool.name}`}
        disabled={busy !== undefined}
        onChange={onEnable}
      />
    </li>
  );
}
