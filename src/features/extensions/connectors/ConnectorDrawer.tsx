import { useMutation } from '@tanstack/react-query';
import { Alert, App, Button, Drawer, Empty, Form, Pagination, Popconfirm, Tabs, Tag } from 'antd';
import { RefreshCw, Trash2 } from 'lucide-react';
import { useState } from 'react';
import {
  connectionApi,
  toolApi,
  type DiscoveredTool,
  type ToolChanges,
  type ToolDetail,
} from '@/api/extensions';
import { useCurrentUser } from '@/features/auth/useCurrentUser';
import { useAction } from '@/hooks/useAction';
import { usePagination } from '@/hooks/usePagination';
import { ConnectionFields } from './ConnectionFields';
import {
  connectionChanged,
  connectionValuesOf,
  declaredEffect,
  descriptionFor,
  TOOL_PAGE_SIZE,
  toolDisplayName,
  type ConnectionValues,
  type Connector,
} from './connector';
import { EffectTag, UncallableTag } from './EffectTag';
import { LabeledSwitch } from './LabeledSwitch';
import { saveConnector, useRefreshConnectors } from './queries';
import shared from '@/styles/shared.module.css';
import styles from './Connectors.module.css';

interface Props {
  connector: Connector;
  onClosed: () => void;
}

type TabKey = 'basic' | 'tools';

/** 正在进行的操作：连接器级，已有工具的某一项，或启用某个远端新工具（对应控件显示加载中）。 */
type Busy =
  'connector' | `${number}:${'approval' | 'enabled' | 'effect' | 'remove'}` | `remote:${string}`;

type Act = (target: Busy, action: () => Promise<unknown>, done: string) => Promise<boolean>;

/** 工具页的一行：已添加的工具，或远端新增、尚未启用的工具。 */
type ToolEntry = { kind: 'added'; tool: ToolDetail } | { kind: 'remote'; tool: DiscoveredTool };

/** 编辑连接器：基础信息（连接配置）与工具（审批、启停、删除，刷新同步远端工具）。 */
export function ConnectorDrawer({ connector, onClosed }: Props) {
  const { message } = App.useApp();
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
  const [remote, setRemote] = useState<DiscoveredTool[]>();
  const { connection } = connector;
  const stopped = !connection.enabled;

  const act: Act = async (target, action, done) => {
    setBusy(target);
    const ok = await run(action, done);
    setBusy(undefined);
    return ok;
  };

  const save = () =>
    form.validateFields().then(
      async (values) => {
        if (!connectionChanged(values, connection) && values.visibility === connector.visibility) {
          message.info('没有需要保存的修改');
          return;
        }
        const ok = await act('connector', () => saveConnector(connector, values), '连接器已保存');
        if (ok) setFormKey((k) => k + 1);
      },
      () => undefined,
    );

  /** 使用已保存的凭据发现远端工具。 */
  const discover = useMutation({
    mutationFn: () => connectionApi.discover(connection.id),
    onSuccess: setRemote,
    onError: (error) => {
      message.error(error.message);
    },
  });

  const changeTab = (key: string) => {
    setTab(key as TabKey);
    // 首次进入工具页时自动同步一次远端工具
    if (key === 'tools' && !remote && !stopped) discover.mutate();
  };

  const added = new Set(connector.tools.map((t) => t.mcp_tool_name));
  const remoteNames = remote && new Set(remote.map((t) => t.name));
  const remoteOnly = remote?.filter((t) => !added.has(t.name)) ?? [];
  // 已有工具在前，远端新增、尚未启用的在后，合并分页
  const entries: ToolEntry[] = [
    ...connector.tools.map((tool) => ({ kind: 'added' as const, tool })),
    ...remoteOnly.map((tool) => ({ kind: 'remote' as const, tool })),
  ];
  const { pageItems, pagination } = usePagination(entries, TOOL_PAGE_SIZE);

  /** 启用远端新工具：绑定该连接，沿用连接器的可见范围。 */
  const enableRemote = (tool: DiscoveredTool) => {
    const effect = declaredEffect(tool);
    return act(
      `remote:${tool.name}`,
      () =>
        toolApi.createMcp({
          display_name: toolDisplayName(connection.name, tool.name),
          description: descriptionFor(tool),
          mcp_connection_id: connection.id,
          mcp_tool_name: tool.name,
          visibility: connector.visibility,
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
      <ConnectionFields editing={{ hasCredentials: connection.has_credentials }} />
    </Form>
  );

  const tools = (
    <section className={styles.toolsPane}>
      {/* 停用的连接器不能调用、修改或发现工具（后端保存工具时须绑定启用的连接） */}
      {stopped ? (
        <Alert type="warning" showIcon title="连接器已停用，在基础信息中启用后才能调用和修改工具" />
      ) : (
        <div className={styles.toolsBar}>
          <Button
            size="small"
            icon={<RefreshCw size={14} />}
            loading={discover.isPending}
            onClick={() => discover.mutate()}
          >
            刷新
          </Button>
        </div>
      )}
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
                stopped={stopped}
                canConfirmReadOnly={isAdmin}
                onAct={act}
              />
            ) : (
              <RemoteToolRow
                key={entry.tool.name}
                tool={entry.tool}
                busy={busy}
                stopped={stopped}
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
      title={connection.name}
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
  /** 连接器已停用：工具不能修改。 */
  stopped: boolean;
  /** 管理员可把未验收的写操作工具确认为只读。 */
  canConfirmReadOnly: boolean;
  onAct: Act;
}

/** 连接器中的一个工具：读写属性、审批、启停与删除。任一操作进行中时其余控件不可用。 */
function ToolRow({
  tool,
  removedRemotely,
  busy,
  stopped,
  canConfirmReadOnly,
  onAct,
}: ToolRowProps) {
  const locked = busy !== undefined || stopped;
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
  stopped: boolean;
  onEnable: () => Promise<boolean>;
}

/** 远端新增、尚未启用的工具：打开“启用”即创建。 */
function RemoteToolRow({ tool, busy, stopped, onEnable }: RemoteToolRowProps) {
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
        disabled={busy !== undefined || stopped}
        onChange={onEnable}
      />
    </li>
  );
}
