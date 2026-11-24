import { useMutation } from '@tanstack/react-query';
import {
  Alert,
  App,
  Button,
  Drawer,
  Dropdown,
  Empty,
  Form,
  Pagination,
  Select,
  Tabs,
  Tag,
  Tooltip,
} from 'antd';
import { Ellipsis, RefreshCw } from 'lucide-react';
import { useState } from 'react';
import {
  toolApi,
  type ApprovalMode,
  type SyncItem,
  type ToolChanges,
  type ToolDetail,
} from '@/api/extensions';
import { useAction } from '@/hooks/useAction';
import { usePagination } from '@/hooks/usePagination';
import { CallabilityTag } from './CallabilityTag';
import { ConnectionFields } from './ConnectionFields';
import {
  connectionChanged,
  connectionValuesOf,
  declaredEffect,
  throwFailures,
  TOOL_PAGE_SIZE,
  type ConnectionValues,
  type Connector,
} from './connector';
import { EffectTag } from './EffectTag';
import { LabeledSwitch } from './LabeledSwitch';
import {
  needsReadReason,
  isOutdated,
  outdated,
  previewRemote,
  publishTools,
  saveConnector,
  useRefreshConnectors,
  type RemotePreview,
} from './queries';
import { ReadOnlyModal } from './ReadOnlyModal';
import shared from '@/styles/shared.module.css';
import styles from './Connectors.module.css';

interface Props {
  connector: Connector;
  onClosed: () => void;
}

type TabKey = 'basic' | 'tools';

/** 正在进行的操作：连接器级，已有工具的某一项，或远端工具（对应控件显示加载中）。 */
type Busy = 'connector' | 'sync-all' | `${number}:${ToolAction}` | `remote:${string}`;
/** 审批方式、启停各自显示加载中；“…”菜单中的操作（更新、读写确认、删除）共用一个状态。 */
type ToolAction = 'approval' | 'enabled' | 'more';

type Act = (target: Busy, action: () => Promise<unknown>, done: string) => Promise<boolean>;

/** 工具页的一行：已添加的工具（附远端对比结果），或远端新增、尚未启用的工具。 */
type ToolEntry =
  { kind: 'added'; tool: ToolDetail; remote?: SyncItem } | { kind: 'remote'; item: SyncItem };

/** 正在确认只读的工具：直接确认，或在发布新版本时重新确认。 */
type Confirming = { tool: ToolDetail; remote?: SyncItem };

const approvalOptions: { value: ApprovalMode; label: string }[] = [
  { value: 'inherit', label: '跟随连接器' },
  { value: 'always', label: '每次审批' },
  { value: 'never', label: '无需审批' },
];

/** 远端声明的读写属性不能更改；其余（未声明、所有者确认、旧数据）可由所有者确认。 */
const ownerDecides = (tool: ToolDetail) => !tool.effect_source.startsWith('remote_');

/** 编辑连接器：基础信息（连接配置）与工具（审批、启停、只读确认、同步远端变化、删除）。 */
export function ConnectorDrawer({ connector, onClosed }: Props) {
  const { message } = App.useApp();
  const refresh = useRefreshConnectors();
  const { run } = useAction(refresh);
  const [form] = Form.useForm<ConnectionValues>();
  // 保存后按新的连接器数据重建表单（初始值只在挂载时生效）
  const [formKey, setFormKey] = useState(0);
  const [open, setOpen] = useState(true);
  const [tab, setTab] = useState<TabKey>('basic');
  const [busy, setBusy] = useState<Busy>();
  const [remote, setRemote] = useState<RemotePreview>();
  const [confirming, setConfirming] = useState<Confirming>();
  const { connection } = connector;
  // 停用的连接器不能调用、修改或发现工具（后端发布工具时须绑定启用的连接）
  const stopped = !connection.enabled;
  const locked = busy !== undefined || stopped;

  /** 对比远端：首次进入工具页、刷新、以及每次工具操作后（版本号随之变化）。 */
  const discover = useMutation({
    mutationFn: () => previewRemote(connection.id),
    onSuccess: setRemote,
    onError: (error) => {
      message.error(error.message);
    },
  });

  const act: Act = async (target, action, done) => {
    setBusy(target);
    const ok = await run(action, done);
    setBusy(undefined);
    if (remote) discover.mutate();
    return ok;
  };

  /** 校验通过后保存（未通过时错误显示在字段下方）；须重新确认只读的工具另行提醒。 */
  const save = async (values: ConnectionValues) => {
    if (!connectionChanged(values, connection) && values.visibility === connector.visibility) {
      message.info('没有需要保存的修改');
      return;
    }
    const ok = await act(
      'connector',
      async () => {
        const pending = await saveConnector(connector, values);
        if (pending.length) {
          message.warning(
            `${pending.length} 个只读工具需在工具页重新确认后才能调用：${pending.join('、')}`,
            8,
          );
        }
      },
      '连接器已保存',
    );
    if (ok) setFormKey((k) => k + 1);
  };

  const changeTab = (key: string) => {
    setTab(key as TabKey);
    // 首次进入工具页时自动对比一次远端工具
    if (key === 'tools' && !remote && !stopped) discover.mutate();
  };

  const byTool = new Map(remote?.items.filter((i) => i.tool_id).map((i) => [i.tool_id!, i]));
  const entries: ToolEntry[] = [
    ...connector.tools.map((tool) => ({
      kind: 'added' as const,
      tool,
      remote: byTool.get(tool.id),
    })),
    ...(remote?.items ?? [])
      .filter((i) => i.state === 'added')
      .map((item) => ({ kind: 'remote' as const, item })),
  ];
  const { pageItems, pagination } = usePagination(entries, TOOL_PAGE_SIZE);
  // 可直接发布新版本的工具；曾确认为只读的需逐个重新确认
  const toolOf = (item: SyncItem) => connector.tools.find((t) => t.id === item.tool_id);
  const updatable = remote
    ? outdated(remote).filter((i) => {
        const tool = toolOf(i);
        return tool && !needsReadReason(tool, i);
      })
    : [];

  const publish = (items: SyncItem[], reason?: string) => () =>
    publishTools(connection, remote!, items, connector.visibility, reason).then((failures) =>
      throwFailures(failures, '发布'),
    );

  const syncTool = (tool: ToolDetail, item: SyncItem) =>
    needsReadReason(tool, item)
      ? setConfirming({ tool, remote: item })
      : act(`${tool.id}:more`, publish([item]), '工具已更新');

  const footer =
    tab === 'basic' ? (
      <div className={shared.drawerFooter}>
        <Button onClick={() => setOpen(false)}>取消</Button>
        <Button type="primary" loading={busy === 'connector'} onClick={form.submit}>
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
      onFinish={save}
    >
      <ConnectionFields connection={connection} />
    </Form>
  );

  const tools = (
    <section className={styles.toolsPane}>
      {stopped ? (
        <Alert type="warning" showIcon title="连接器已停用，在基础信息中启用后才能调用和修改工具" />
      ) : (
        <div className={styles.toolsBar}>
          {updatable.length > 0 && (
            <Button
              size="small"
              type="primary"
              loading={busy === 'sync-all'}
              disabled={locked}
              onClick={() => act('sync-all', publish(updatable), '工具已更新')}
            >
              全部更新（{updatable.length}）
            </Button>
          )}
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
                remote={entry.remote}
                busy={busy}
                locked={locked}
                onAct={act}
                onConfirmReadOnly={() => setConfirming({ tool: entry.tool })}
                onSync={() => entry.remote && syncTool(entry.tool, entry.remote)}
              />
            ) : (
              <RemoteToolRow
                key={entry.item.remote_name}
                item={entry.item}
                description={remote?.descriptions.get(entry.item.remote_name)}
                busy={busy}
                locked={locked}
                onEnable={() =>
                  act(`remote:${entry.item.remote_name}`, publish([entry.item]), '工具已启用')
                }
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
      {confirming && (
        <ReadOnlyModal
          name={confirming.tool.mcp_tool_name ?? confirming.tool.name}
          onCancel={() => setConfirming(undefined)}
          onConfirm={async (reason) => {
            const { tool, remote: item } = confirming;
            const ok = item
              ? await act(`${tool.id}:more`, publish([item], reason), '工具已更新')
              : await act(
                  `${tool.id}:more`,
                  () => toolApi.update(tool, { effect: 'read', read_only_reason: reason }),
                  '已确认为只读',
                );
            if (ok) setConfirming(undefined);
          }}
        />
      )}
    </Drawer>
  );
}

interface ToolRowProps {
  tool: ToolDetail;
  /** 与远端的对比结果（尚未对比时为空）。 */
  remote?: SyncItem;
  busy?: Busy;
  /** 有操作进行中或连接器已停用：控件不可用。 */
  locked: boolean;
  onAct: Act;
  onConfirmReadOnly: () => void;
  onSync: () => void;
}

/** 连接器中的一个工具：读写属性、可调用状态、审批方式、启停，以及更多操作。 */
function ToolRow({ tool, remote, busy, locked, onAct, onConfirmReadOnly, onSync }: ToolRowProps) {
  const { modal } = App.useApp();
  const update = (field: ToolAction, changes: ToolChanges, done: string) =>
    onAct(`${tool.id}:${field}`, () => toolApi.update(tool, changes), done);
  const changed = remote !== undefined && isOutdated(remote);
  const write = tool.effect === 'write';

  const remove = () =>
    modal.confirm({
      title: '删除这个工具？',
      okText: '删除',
      okButtonProps: { danger: true },
      onOk: () => onAct(`${tool.id}:more`, () => toolApi.remove(tool.id), '工具已删除'),
    });

  const menu = [
    ...(changed ? [{ key: 'sync', label: '更新到远端最新定义', onClick: onSync }] : []),
    // 写操作可确认为只读；旧数据中的只读须重新确认（附理由）后才能修改
    ...(ownerDecides(tool) && (write || tool.effect_source === 'legacy')
      ? [{ key: 'read', label: '确认为只读', onClick: onConfirmReadOnly }]
      : []),
    ...(ownerDecides(tool) && !write
      ? [
          {
            key: 'write',
            label: '改为写操作',
            onClick: () => update('more', { effect: 'write' }, '已改为写操作'),
          },
        ]
      : []),
    { key: 'remove', label: '删除', danger: true, onClick: remove },
  ];

  return (
    <li className={styles.toolRow} data-disabled={!tool.enabled}>
      <div className={styles.toolInfo}>
        <div className={styles.toolName}>
          {tool.mcp_tool_name}
          <EffectTag effect={tool.effect} />
          {tool.enabled && <CallabilityTag callability={tool.callability} />}
          {changed && (
            <Tag color="processing" variant="filled">
              有更新
            </Tag>
          )}
          {remote?.state === 'removed' && (
            <Tag color="error" variant="filled">
              远端已移除
            </Tag>
          )}
        </div>
        <p className={styles.toolDescription}>{tool.description}</p>
      </div>
      {/* 写操作每次调用前都需审批，审批方式只对只读工具生效 */}
      <Tooltip
        title={
          write
            ? '写操作每次调用前都需审批，审批方式不生效；只读工具可在“…”中确认为只读'
            : undefined
        }
      >
        <span>
          <Select<ApprovalMode>
            className={styles.approvalSelect}
            size="small"
            aria-label="审批方式"
            value={tool.approval_mode}
            options={approvalOptions}
            loading={busy === `${tool.id}:approval`}
            disabled={locked || write}
            onChange={(mode) => update('approval', { approval_mode: mode }, '审批方式已更新')}
          />
        </span>
      </Tooltip>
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
      <Dropdown trigger={['click']} disabled={locked} menu={{ items: menu }}>
        <Button
          type="text"
          size="small"
          icon={<Ellipsis size={16} />}
          aria-label="更多操作"
          loading={busy === `${tool.id}:more`}
        />
      </Dropdown>
    </li>
  );
}

interface RemoteToolRowProps {
  item: SyncItem;
  description?: string;
  busy?: Busy;
  locked: boolean;
  onEnable: () => Promise<boolean>;
}

/** 远端新增、尚未启用的工具：打开“启用”即发布。 */
function RemoteToolRow({ item, description, busy, locked, onEnable }: RemoteToolRowProps) {
  return (
    <li className={styles.toolRow} data-disabled>
      <div className={styles.toolInfo}>
        <div className={styles.toolName}>
          {item.remote_name}
          <EffectTag effect={declaredEffect(item)} />
          <Tag variant="filled">未启用</Tag>
        </div>
        {description && <p className={styles.toolDescription}>{description}</p>}
      </div>
      <LabeledSwitch
        label="启用"
        checked={false}
        loading={busy === `remote:${item.remote_name}`}
        disabled={locked}
        onChange={onEnable}
      />
    </li>
  );
}
