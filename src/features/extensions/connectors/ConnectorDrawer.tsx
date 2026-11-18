import {
  App,
  Button,
  Descriptions,
  Drawer,
  Input,
  Popconfirm,
  Radio,
  Switch,
  Typography,
} from 'antd';
import { Plus, Trash2 } from 'lucide-react';
import { useState } from 'react';
import { toolApi, type ToolChanges, type ToolDetail, type Visibility } from '@/api/extensions';
import { useCurrentUser } from '@/features/auth/useCurrentUser';
import { useAction } from '@/hooks/useAction';
import { EffectTag, UncallableTag } from './EffectTag';
import type { Connector } from './connector';
import { useConnectorCache } from './queries';
import styles from './Connectors.module.css';

interface Props {
  connector: Connector;
  onAddTools: () => void;
  onClosed: () => void;
}

/** 依次更新：每次更新后端都会重新连接远端核对工具结构。 */
async function updateEach(tools: ToolDetail[], changes: ToolChanges) {
  for (const tool of tools) await toolApi.update(tool, changes);
}

/** 连接器详情：连接与凭据、可见范围，以及逐个工具的启停、审批与删除。 */
export function ConnectorDrawer({ connector, onAddTools, onClosed }: Props) {
  const { modal } = App.useApp();
  const cache = useConnectorCache();
  const { run } = useAction(cache.refresh);
  const [open, setOpen] = useState(true);
  // 正在更新的目标（工具 ID 或连接器级操作），对应控件显示加载中
  const [busy, setBusy] = useState<number | 'connector'>();
  // 远端未声明读写属性的工具，管理员可在核对后确认为只读
  const isAdmin = useCurrentUser().data?.role === 'admin';

  const act = async (
    target: number | 'connector',
    action: () => Promise<unknown>,
    done: string,
  ) => {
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

  const replaceCredentials = () => {
    let token = '';
    modal.confirm({
      title: '更换访问凭据',
      icon: null,
      content: (
        <Input.Password
          autoFocus
          placeholder="新的 Bearer Token"
          autoComplete="new-password"
          onChange={(e) => (token = e.target.value)}
        />
      ),
      okText: '更换',
      onOk: () =>
        token.trim() &&
        act(
          'connector',
          () => updateEach(connector.tools, { mcp_bearer_token: token.trim() }),
          '凭据已更换，旧凭据已撤销',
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
        <div className={styles.footer}>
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
        className={styles.facts}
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

      <section className={styles.tools}>
        <div className={styles.sectionHead}>
          <h3 className={styles.sectionTitle}>工具 · {connector.tools.length}</h3>
          <Button size="small" icon={<Plus size={14} />} onClick={onAddTools}>
            添加工具
          </Button>
        </div>
        <ul className={styles.toolList}>
          {connector.tools.map((tool) => (
            <li key={tool.id} className={styles.toolRow} data-disabled={!tool.enabled}>
              <div className={styles.toolInfo}>
                <div className={styles.toolName}>
                  {tool.mcp_tool_name}
                  <EffectTag effect={tool.effect} />
                  {tool.effect === 'write' && !tool.write_contract_verified && (
                    <>
                      <UncallableTag />
                      {isAdmin && (
                        <Button
                          type="link"
                          size="small"
                          disabled={busy !== undefined}
                          onClick={() =>
                            act(
                              tool.id,
                              () =>
                                toolApi.update(tool, { effect: 'read', recovery_policy: 'safe' }),
                              '已确认为只读，可以调用',
                            )
                          }
                        >
                          确认为只读
                        </Button>
                      )}
                    </>
                  )}
                </div>
                <p className={styles.toolDescription}>{tool.description}</p>
              </div>
              <label className={styles.switchLabel}>
                需审批
                <Switch
                  size="small"
                  checked={tool.requires_approval}
                  loading={busy === tool.id}
                  disabled={busy !== undefined}
                  onChange={(checked) =>
                    act(
                      tool.id,
                      () => toolApi.update(tool, { requires_approval: checked }),
                      checked ? '调用前需审批' : '已取消审批',
                    )
                  }
                />
              </label>
              <label className={styles.switchLabel}>
                启用
                <Switch
                  size="small"
                  checked={tool.enabled}
                  loading={busy === tool.id}
                  disabled={busy !== undefined}
                  onChange={(checked) =>
                    act(
                      tool.id,
                      () => toolApi.update(tool, { enabled: checked }),
                      checked ? '工具已启用' : '工具已停用，AI员工不再调用',
                    )
                  }
                />
              </label>
              <Popconfirm
                title="删除这个工具？"
                okText="删除"
                okButtonProps={{ danger: true }}
                onConfirm={() => act(tool.id, () => toolApi.remove(tool.id), '工具已删除')}
              >
                <Button
                  type="text"
                  size="small"
                  icon={<Trash2 size={15} />}
                  aria-label="删除工具"
                  disabled={busy !== undefined}
                />
              </Popconfirm>
            </li>
          ))}
        </ul>
      </section>
    </Drawer>
  );
}
