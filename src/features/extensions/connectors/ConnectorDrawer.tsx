import { App, Button, Descriptions, Drawer, Input, Popconfirm, Radio, Typography } from 'antd';
import { Plus, Trash2 } from 'lucide-react';
import { useState } from 'react';
import { toolApi, type ToolChanges, type ToolDetail, type Visibility } from '@/api/extensions';
import { useCurrentUser } from '@/features/auth/useCurrentUser';
import { useAction } from '@/hooks/useAction';
import type { Connector } from './connector';
import { EffectTag, UncallableTag } from './EffectTag';
import { LabeledSwitch } from './LabeledSwitch';
import { useRefreshConnectors } from './queries';
import shared from '@/styles/shared.module.css';
import styles from './Connectors.module.css';

interface Props {
  connector: Connector;
  onAddTools: () => void;
  onClosed: () => void;
}

/** 正在进行的操作：连接器级，或某个工具的某一项（对应控件显示加载中）。 */
type Busy = 'connector' | `${number}:${'approval' | 'enabled' | 'effect' | 'remove'}`;

/** 依次更新：每次更新后端都会重新连接远端核对工具结构。 */
async function updateEach(tools: ToolDetail[], changes: ToolChanges) {
  for (const tool of tools) await toolApi.update(tool, changes);
}

/** 连接器详情：连接与凭据、可见范围，以及逐个工具的启停、审批与删除。 */
export function ConnectorDrawer({ connector, onAddTools, onClosed }: Props) {
  const { modal } = App.useApp();
  const refresh = useRefreshConnectors();
  const { run } = useAction(refresh);
  // 远端未声明读写属性的工具，管理员可在核对后确认为只读
  const isAdmin = useCurrentUser().data?.role === 'admin';
  const [open, setOpen] = useState(true);
  const [busy, setBusy] = useState<Busy>();
  const isPublic = connector.visibility === 'public';

  const act = async (target: Busy, action: () => Promise<unknown>, done: string) => {
    setBusy(target);
    const ok = await run(action, done);
    setBusy(undefined);
    return ok;
  };

  const changeVisibility = (visibility: Visibility) => {
    const apply = () =>
      act(
        'connector',
        () =>
          updateEach(connector.tools, {
            visibility,
            ...(visibility === 'public' && connector.hasCredentials && { share_credentials: true }),
          }),
        visibility === 'public' ? '已公开' : '已改为仅自己可见',
      );
    if (visibility === 'public' && connector.hasCredentials) {
      modal.confirm({
        title: '公开连接器？',
        content: '其他用户将能在 AI员工中选用这些工具，并使用你配置的凭据调用业务系统。',
        okText: '公开',
        onOk: apply,
      });
    } else {
      void apply();
    }
  };

  /** 公开的连接器配置凭据时，须同时授权他人使用该凭据（后端要求）。 */
  const replaceCredentials = () => {
    let token = '';
    modal.confirm({
      title: connector.hasCredentials ? '更换访问凭据' : '配置访问凭据',
      icon: null,
      content: (
        <>
          <Input.Password
            autoFocus
            placeholder="Bearer Token"
            autoComplete="new-password"
            onChange={(e) => (token = e.target.value)}
          />
          {isPublic && (
            <p className={styles.notice}>连接器已公开，保存后其他用户将使用此凭据调用业务系统。</p>
          )}
        </>
      ),
      okText: '保存',
      onOk: () =>
        token.trim() &&
        act(
          'connector',
          () =>
            updateEach(connector.tools, {
              mcp_bearer_token: token.trim(),
              ...(isPublic && { share_credentials: true }),
            }),
          connector.hasCredentials ? '凭据已更换，旧凭据已撤销' : '凭据已配置',
        ),
    });
  };

  const clearCredentials = () =>
    modal.confirm({
      title: '清除访问凭据？',
      content: '清除后旧凭据立即撤销，需要鉴权的工具将无法调用。',
      okText: '清除',
      okButtonProps: { danger: true },
      onOk: () =>
        act(
          'connector',
          () => updateEach(connector.tools, { clear_mcp_credentials: true }),
          '凭据已清除',
        ),
    });

  const removeConnector = () =>
    modal.confirm({
      title: `删除连接器“${connector.name}”？`,
      content: `将删除其下 ${connector.tools.length} 个工具，使用这些工具的 AI员工将无法再调用。`,
      okText: '删除',
      okButtonProps: { danger: true },
      onOk: async () => {
        const ok = await act(
          'connector',
          async () => {
            for (const tool of connector.tools) await toolApi.remove(tool.id);
          },
          '连接器已删除',
        );
        if (ok) setOpen(false);
      },
    });

  return (
    <Drawer
      open={open}
      title={connector.name}
      size={640}
      onClose={() => setOpen(false)}
      afterOpenChange={(visible) => !visible && onClosed()}
      footer={
        <div className={shared.drawerFooter}>
          <Button danger className={styles.footerStart} onClick={removeConnector}>
            删除连接器
          </Button>
          <Button onClick={() => setOpen(false)}>关闭</Button>
        </div>
      }
    >
      <Descriptions
        column={1}
        colon={false}
        size="small"
        className={shared.infoPanel}
        items={[
          ...(connector.serverName
            ? [{ key: 'serverName', label: 'serverName', children: connector.serverName }]
            : []),
          { key: 'transport', label: '传输方式', children: 'Streamable HTTP' },
          {
            key: 'url',
            label: 'MCP 地址',
            children: <Typography.Text copyable>{connector.url}</Typography.Text>,
          },
          {
            key: 'credentials',
            label: '访问凭据',
            children: (
              <span className={styles.inline}>
                {connector.hasCredentials ? '已配置' : '未配置'}
                <Button
                  type="link"
                  size="small"
                  disabled={busy !== undefined}
                  onClick={replaceCredentials}
                >
                  {connector.hasCredentials ? '更换' : '配置'}
                </Button>
                {connector.hasCredentials && (
                  <Button
                    type="link"
                    size="small"
                    danger
                    disabled={busy !== undefined}
                    onClick={clearCredentials}
                  >
                    清除
                  </Button>
                )}
              </span>
            ),
          },
          {
            key: 'visibility',
            label: '可见范围',
            children: (
              <Radio.Group
                size="small"
                optionType="button"
                value={connector.visibility}
                disabled={busy !== undefined}
                onChange={(e) => changeVisibility(e.target.value)}
                options={[
                  { value: 'private', label: '仅自己' },
                  { value: 'public', label: '公开' },
                ]}
              />
            ),
          },
        ]}
      />

      <section className={styles.section}>
        <div className={styles.sectionHead}>
          <h3 className={styles.sectionTitle}>工具 · {connector.tools.length}</h3>
          <Button size="small" icon={<Plus size={14} />} onClick={onAddTools}>
            添加工具
          </Button>
        </div>
        <ul className={styles.toolList}>
          {connector.tools.map((tool) => (
            <ToolRow
              key={tool.id}
              tool={tool}
              busy={busy}
              canConfirmReadOnly={isAdmin}
              onAct={act}
            />
          ))}
        </ul>
      </section>
    </Drawer>
  );
}

interface RowProps {
  tool: ToolDetail;
  busy?: Busy;
  /** 管理员可把未验收的写操作工具确认为只读。 */
  canConfirmReadOnly: boolean;
  onAct: (target: Busy, action: () => Promise<unknown>, done: string) => Promise<boolean>;
}

/** 连接器中的一个工具：读写属性、审批、启停与删除。任一操作进行中时其余控件不可用。 */
function ToolRow({ tool, busy, canConfirmReadOnly, onAct }: RowProps) {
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
