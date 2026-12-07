import { useEffect, useState } from "react";
import { App as AntApp, Alert, Button, Drawer, Empty, List, Popconfirm, Segmented, Select, Space, Switch, Tag, Typography } from "antd";
import {
  listMcpConnectionCatalog,
  listMcpConnectionShares,
  revokeMcpConnectionShare,
  saveMcpConnectionShare,
  searchShareTargets,
  type AgentMcpConnection,
  type AgentShare,
  type McpConnection,
  type McpConnectionShare,
  type McpConnectionSummary,
  type McpSelectionMode,
  type ToolApprovalMode,
} from "@/lib/api";
import { useResourceQuery } from "@/hooks/useResourceQuery";
import { callabilityText } from "./ToolCallability";

const errorText = (failure: unknown) => failure instanceof Error ? failure.message : "操作失败";

const selectionModeOptions: { value: McpSelectionMode; label: string }[] = [
  { value: "all", label: "全部工具" },
  { value: "selected", label: "指定白名单" },
];

const approvalModeOptions: { value: ToolApprovalMode; label: string }[] = [
  { value: "inherit", label: "继承连接审批" },
  { value: "writes", label: "写入需审批" },
  { value: "always", label: "每次审批" },
  { value: "never", label: "无需审批" },
];

export function McpConnectionPicker({ value = [], onChange, active }: {
  value?: AgentMcpConnection[];
  onChange?: (value: AgentMcpConnection[]) => void;
  active: boolean;
}) {
  const { data: catalog, error, loading, refresh, loadedAt } = useResourceQuery<McpConnectionSummary[]>(listMcpConnectionCatalog, [], active);
  const uncertain = loading || Boolean(error) || !loadedAt;

  function update(binding: AgentMcpConnection) {
    onChange?.(value.map(item => item.connection_id === binding.connection_id ? binding : item));
  }

  return <Space direction="vertical" size={14} style={{ width: "100%" }}>
    <Space wrap>
      <Button size="small" loading={loading} onClick={() => void refresh()}>刷新连接</Button>
    </Space>
    {error && <Alert type="warning" showIcon message={`连接目录加载失败：${error}`} action={<Button size="small" onClick={() => void refresh()}>重试</Button>} />}
    <Select
      aria-label="选择 MCP 连接"
      mode="multiple"
      style={{ width: "100%" }}
      loading={loading}
      placeholder="选择 MCP 连接"
      value={value.map(item => item.connection_id)}
      optionFilterProp="label"
      onChange={ids => onChange?.(
        ids.map((id: number) => value.find(item => item.connection_id === id) || {
          connection_id: id,
          selection_mode: "all",
          allowed_tool_names: [],
          approval_mode: "inherit",
        }),
      )}
      options={[
        ...catalog.map(item => ({
          value: item.id,
          label: `${item.name} · ${item.tools.length} 个工具${item.enabled ? "" : " · 已停用"}`,
          disabled: (uncertain || !item.enabled) && !value.some(binding => binding.connection_id === item.id),
        })),
        ...value
          .filter(binding => !catalog.some(item => item.id === binding.connection_id))
          .map(binding => ({
            value: binding.connection_id,
            label: `连接 #${binding.connection_id} · ${uncertain ? "待核对" : "不可访问"}`,
          })),
      ]}
    />
    {value.map(binding => {
      const connection = catalog.find(item => item.id === binding.connection_id);
      const tools = connection?.tools || [];
      const isSelected = binding.selection_mode === "selected";
      return <div key={binding.connection_id} className="resource-surface" style={{ width: "100%", overflowWrap: "anywhere" }}>
        <Space wrap style={{ width: "100%", justifyContent: "space-between" }}>
          <Space wrap size="small">
            <Typography.Text strong>{connection?.name || `连接 #${binding.connection_id}`}</Typography.Text>
            <Tag color={isSelected ? "blue" : "green"}>
              {isSelected ? `白名单 ${binding.allowed_tool_names.length} / ${tools.length}` : `全部工具 (${tools.length})`}
            </Tag>
            {connection && !connection.can_edit && <Tag>共享</Tag>}
          </Space>
          <Button size="small" type="text" danger onClick={() => onChange?.(value.filter(item => item.connection_id !== binding.connection_id))}>移除</Button>
        </Space>
        <Space wrap style={{ marginTop: 12 }}>
          <Segmented
            size="small"
            aria-label={`连接 ${binding.connection_id} 工具范围`}
            value={binding.selection_mode}
            options={selectionModeOptions}
            onChange={mode => update({
              ...binding,
              selection_mode: mode as McpSelectionMode,
              allowed_tool_names: mode === "all" ? [] : binding.allowed_tool_names,
            })}
          />
          <Select
            size="small"
            aria-label={`连接 ${binding.connection_id} 审批覆盖`}
            style={{ minWidth: 132 }}
            value={binding.approval_mode || "inherit"}
            options={approvalModeOptions}
            onChange={approval_mode => update({ ...binding, approval_mode })}
          />
        </Space>
        {!connection && !uncertain && <Alert style={{ marginTop: 10 }} type="warning" showIcon message="连接不可访问，请重新授权或移除" />}
        {connection && !uncertain && !tools.length && <Alert style={{ marginTop: 10 }} type="warning" showIcon message="尚未同步工具，请先在 MCP 连接页点击「同步工具」" />}
        {isSelected && <Select
          aria-label={`连接 ${binding.connection_id} 的工具白名单`}
          mode="multiple"
          loading={loading}
          style={{ width: "100%", marginTop: 12 }}
          optionFilterProp="label"
          placeholder="选择允许此 Agent 调用的工具"
          value={binding.allowed_tool_names}
          onChange={allowed_tool_names => update({ ...binding, allowed_tool_names })}
          options={[
            ...tools.map(tool => ({
              value: tool.remote_name,
              label: `${tool.remote_name} · ${tool.effect === "read" ? "只读" : "写入"} · ${callabilityText(tool.callability)}`,
            })),
            ...binding.allowed_tool_names
              .filter(name => !tools.some(tool => tool.remote_name === name))
              .map(name => ({ value: name, label: `${name} · ${uncertain ? "待核对" : "已下线"}` })),
          ]}
        />}
      </div>;
    })}
  </Space>;
}

export function McpConnectionShares({ connection }: { connection: McpConnection }) {
  const { message } = AntApp.useApp();
  const [open, setOpen] = useState(false);
  const [shares, setShares] = useState<McpConnectionShare[]>([]);
  const [catalog, setCatalog] = useState<McpConnectionSummary | null>(null);
  const [targets, setTargets] = useState<AgentShare[]>([]);
  const [draft, setDraft] = useState<{
    userId: number | undefined;
    version: number;
    selectionMode: McpSelectionMode;
    allowedToolNames: string[];
    credentials: boolean;
  }>({
    userId: undefined,
    version: 0,
    selectionMode: "all",
    allowedToolNames: [],
    credentials: false,
  });
  const [error, setError] = useState("");
  const [loading, setLoading] = useState(false);
  const [saving, setSaving] = useState(false);
  const [query, setQuery] = useState("");
  const [revision, setRevision] = useState(0);

  useEffect(() => {
    if (!open) return;
    let live = true;
    setLoading(true);
    setError("");
    Promise.all([listMcpConnectionShares(connection.id), listMcpConnectionCatalog()])
      .then(([rows, groups]) => {
        if (live) {
          setShares(rows);
          setCatalog(groups.find(group => group.id === connection.id) || null);
        }
      })
      .catch(failure => {
        if (live) {
          setCatalog(null);
          setError(errorText(failure));
        }
      })
      .finally(() => { if (live) setLoading(false); });
    return () => { live = false; };
  }, [open, connection.id, revision]);

  useEffect(() => {
    let live = true;
    setTargets([]);
    if (!open || query.trim().length < 2) return;
    const timer = window.setTimeout(() => {
      searchShareTargets(query.trim())
        .then(rows => { if (live) setTargets(rows); })
        .catch(failure => { if (live) setError(errorText(failure)); });
    }, 250);
    return () => { live = false; window.clearTimeout(timer); };
  }, [open, query]);

  function reset() {
    setDraft({ userId: undefined, version: 0, selectionMode: "all", allowedToolNames: [], credentials: false });
    setQuery("");
  }

  async function save() {
    if (draft.userId === undefined) {
      setError("请先选择指定用户");
      return;
    }
    setSaving(true);
    setError("");
    try {
      await saveMcpConnectionShare(connection.id, draft.userId, {
        expected_version: draft.version,
        selection_mode: draft.selectionMode,
        allowed_tool_names: draft.selectionMode === "selected" ? draft.allowedToolNames : [],
        allow_credentials: draft.credentials,
      });
      message.success("连接授权已保存");
      reset();
      setRevision(x => x + 1);
    } catch (failure) {
      setError(errorText(failure));
    } finally {
      setSaving(false);
    }
  }

  return <>
    <Button onClick={() => { reset(); setOpen(true); }}>连接共享</Button>
    <Drawer title={`${connection.name} · 共享授权`} width={560} open={open} onClose={() => { if (!saving) setOpen(false); }} destroyOnClose>
      <Space direction="vertical" size={16} style={{ width: "100%", overflowWrap: "anywhere" }}>
        {error && <Alert type="error" showIcon message={error} action={<Button size="small" disabled={saving} onClick={() => setRevision(x => x + 1)}>刷新</Button>} />}
        <Select
          aria-label="连接共享用户"
          showSearch
          filterOption={false}
          onSearch={setQuery}
          placeholder="搜索用户名"
          style={{ width: "100%" }}
          disabled={saving || draft.version > 0}
          value={draft.userId}
          onChange={userId => {
            const prior = shares.find(share => share.user_id === userId);
            setDraft({
              userId,
              version: prior?.version || 0,
              selectionMode: prior?.selection_mode || "all",
              allowedToolNames: prior?.allowed_tool_names || [],
              credentials: prior?.allow_credentials || false,
            });
          }}
          options={[...targets, ...shares.filter(share => !targets.some(target => target.user_id === share.user_id))]
            .map(user => ({ value: user.user_id, label: user.username }))}
        />
        <Segmented
          aria-label="共享工具范围"
          value={draft.selectionMode}
          disabled={saving}
          options={selectionModeOptions}
          onChange={mode => setDraft({
            ...draft,
            selectionMode: mode as McpSelectionMode,
            allowedToolNames: mode === "all" ? [] : draft.allowedToolNames,
          })}
        />
        {draft.selectionMode === "selected" && <Select
          aria-label="共享连接的工具白名单"
          mode="multiple"
          style={{ width: "100%" }}
          loading={loading}
          disabled={loading || saving || !catalog}
          optionFilterProp="label"
          placeholder="选择授权工具"
          value={draft.allowedToolNames}
          onChange={allowedToolNames => setDraft({ ...draft, allowedToolNames })}
          options={[
            ...(catalog?.tools || []).map(tool => ({ value: tool.remote_name, label: tool.remote_name })),
            ...draft.allowedToolNames
              .filter(name => !catalog?.tools.some(tool => tool.remote_name === name))
              .map(name => ({ value: name, label: `${name} · 已移除` })),
          ]}
        />}
        <Space wrap>
          <Switch aria-label="允许指定用户借用凭据" checked={draft.credentials} disabled={saving} onChange={credentials => setDraft({ ...draft, credentials })} />
          <Typography.Text>允许借用凭据</Typography.Text>
        </Space>
        <Space wrap>
          <Button type="primary" loading={saving} disabled={loading || !catalog} onClick={() => void save()}>保存授权</Button>
          <Button disabled={saving} onClick={reset}>清空</Button>
        </Space>
        <List
          loading={loading}
          dataSource={shares}
          locale={{ emptyText: <Empty description="尚无共享授权" /> }}
          renderItem={share => <List.Item>
            <Space direction="vertical" style={{ width: "100%" }}>
              <Space wrap>
                <Typography.Text strong>{share.username}</Typography.Text>
                <Tag color={share.selection_mode === "all" ? "green" : "blue"}>
                  {share.selection_mode === "all" ? "全部工具" : `${share.allowed_tool_names.length} 个工具`}
                </Tag>
                {share.allow_credentials && <Tag>借用凭据</Tag>}
              </Space>
              <Space wrap>
                <Button size="small" disabled={saving} onClick={() => setDraft({
                  userId: share.user_id,
                  version: share.version,
                  selectionMode: share.selection_mode,
                  allowedToolNames: share.allowed_tool_names,
                  credentials: share.allow_credentials,
                })}>修改</Button>
                <Popconfirm title="撤销连接授权并取消该用户相关运行？" onConfirm={async () => {
                  setSaving(true);
                  setError("");
                  try {
                    await revokeMcpConnectionShare(connection.id, share);
                    reset();
                    setRevision(x => x + 1);
                    message.success("连接授权已撤销");
                  } catch (failure) {
                    setError(errorText(failure));
                  } finally {
                    setSaving(false);
                  }
                }}><Button size="small" danger disabled={saving}>撤销</Button></Popconfirm>
              </Space>
            </Space>
          </List.Item>}
        />
      </Space>
    </Drawer>
  </>;
}
