import { useState } from "react";
import { App as AntApp, Alert, Button, Drawer, Empty, Input, Popconfirm, Select, Space, Switch, Tag, Typography } from "antd";
import { Plug, Plus, RefreshCw } from "lucide-react";
import {
  createMcpConnection,
  deleteMcpConnection,
  listMcpConnections,
  listMcpStdioProfiles,
  syncMcpConnection,
  updateMcpConnection,
  type McpConnection,
  type McpConnectionDraft,
} from "@/lib/api";
import { useResourceQuery } from "@/hooks/useResourceQuery";
import { McpConnectionShares } from "./McpConnectionAccess";
import { EnabledStatus } from "@/components/ResourcePage";
import "@/styles/mcp-connections.css";

type Draft = {
  item: McpConnection | null;
  name: string;
  transport: "streamable_http" | "stdio";
  url: string;
  profile: string;
  args: string;
  env: string;
  token: string;
  shared: boolean;
  enabled: boolean;
  stateful: boolean;
  clear: boolean;
  authType: "none" | "bearer" | "api_key";
  keyHeader: string;
  headers: string;
  secrets: string;
  approvalMode: "writes" | "always" | "never";
};

const blank = (): Draft => ({
  item: null,
  name: "",
  transport: "streamable_http",
  url: "",
  profile: "",
  args: "[]",
  env: "{}",
  token: "",
  shared: false,
  enabled: true,
  stateful: false,
  clear: false,
  authType: "bearer",
  keyHeader: "X-API-Key",
  headers: "",
  secrets: "{}",
  approvalMode: "writes",
});

const errorText = (error: unknown) => error instanceof Error ? error.message : "操作失败";

export default function McpConnections() {
  const { message } = AntApp.useApp();
  const { data: items, loading, error: listError, refresh: reload } = useResourceQuery(listMcpConnections, []);
  const { data: profiles, error: profileError } = useResourceQuery(listMcpStdioProfiles, []);
  const [draft, setDraft] = useState<Draft | null>(null);
  const [saving, setSaving] = useState(false);
  const [error, setError] = useState("");
  const [saveError, setSaveError] = useState("");
  const [syncingId, setSyncingId] = useState<number | null>(null);
  const [expandedId, setExpandedId] = useState<number | null>(null);

  const update = (change: Partial<Draft>) => setDraft(current => current ? { ...current, ...change } : current);

  async function save() {
    if (!draft) return;
    setSaving(true);
    setSaveError("");
    try {
      if (!draft.name.trim()) throw new Error("请填写连接名称");
      const body: McpConnectionDraft = {
        name: draft.name.trim(),
        transport: draft.transport,
        enabled: draft.enabled,
        stateful: draft.stateful,
        share_credentials: draft.shared,
        approval_mode: draft.approvalMode,
      };
      if (draft.transport === "streamable_http") {
        body.url = draft.url.trim();
        body.auth_type = draft.authType;
        if (draft.authType === "api_key") body.api_key_header = draft.keyHeader;
        if (draft.token && draft.authType === "bearer") body.bearer_token = draft.token;
        if (draft.token && draft.authType === "api_key") body.api_key = draft.token;
        if (draft.headers.trim()) body.headers = JSON.parse(draft.headers);
        body.sensitive_headers = JSON.parse(draft.secrets);
        for (const [label, values] of [["普通 Headers", body.headers], ["敏感 Headers", body.sensitive_headers]] as const) {
          if (values != null && (typeof values !== "object" || Array.isArray(values))) throw new Error(`${label} 须为 JSON 对象`);
        }
      } else {
        body.stdio_profile = draft.profile;
        const args: unknown = JSON.parse(draft.args);
        const env: unknown = JSON.parse(draft.env);
        if (!Array.isArray(args) || !args.every(item => typeof item === "string")) throw new Error("启动参数必须是 JSON 字符串数组");
        if (!env || Array.isArray(env) || typeof env !== "object" || !Object.values(env).every(value => typeof value === "string")) {
          throw new Error("环境变量必须是 JSON 字符串对象");
        }
        body.args = args;
        body.env = env as Record<string, string>;
      }
      if (draft.item) {
        await updateMcpConnection(draft.item.id, { ...body, expected_version: draft.item.version, clear_credentials: draft.clear });
      } else {
        await createMcpConnection(body);
      }
      setDraft(null);
      setError("");
      await reload();
      message.success("MCP 连接已保存");
    } catch (failure) {
      setSaveError(failure instanceof SyntaxError ? "参数、环境变量或 Headers 不是有效 JSON" : errorText(failure));
    } finally {
      setSaving(false);
    }
  }

  function edit(item: McpConnection) {
    setSaveError("");
    setDraft({
      item,
      name: item.name,
      transport: item.transport,
      url: item.url || "",
      profile: item.stdio_profile || "",
      args: JSON.stringify(item.args, null, 2),
      env: "{}",
      token: "",
      shared: item.share_credentials,
      enabled: item.enabled,
      stateful: Boolean(item.stateful),
      clear: false,
      authType: item.auth_type || (item.has_credentials ? "bearer" : "none"),
      keyHeader: item.api_key_header || "X-API-Key",
      headers: "",
      secrets: "{}",
      approvalMode: item.approval_mode || "writes",
    });
  }

  async function sync(item: McpConnection) {
    setSyncingId(item.id);
    setError("");
    try {
      const result = await syncMcpConnection(item.id);
      await reload();
      setExpandedId(item.id);
      message.success(`已同步 ${result.total} 个工具（新增 ${result.added} / 更新 ${result.updated} / 停用 ${result.disabled}）`);
    } catch (failure) {
      setError(errorText(failure));
    } finally {
      setSyncingId(null);
    }
  }

  return <section className="resource-surface mcp-directory" aria-label="MCP 连接管理" aria-busy={loading}>
    <Space direction="vertical" size={16} style={{ width: "100%" }}>
      <div className="mcp-directory-toolbar">
        <span className="resource-count">{!listError && (!loading || items.length > 0) ? `${items.length} 条连接` : "连接目录"}</span>
        <Space wrap>
          <Button icon={<RefreshCw size={16} />} loading={loading} onClick={() => { setError(""); void reload(); }}>刷新</Button>
          <Button type="primary" icon={<Plus size={16} />} onClick={() => { setSaveError(""); setDraft(blank()); }}>新建 MCP 连接</Button>
        </Space>
      </div>
      {listError && <Alert type="error" showIcon message={listError} action={<Button size="small" onClick={reload}>重试</Button>} />}
      {error && <Alert type="error" showIcon message={error} />}
      {loading && !items.length && <Typography.Text role="status">正在加载 MCP 连接…</Typography.Text>}
      {!loading && !listError && !items.length && <Empty description="尚未配置 MCP 连接" />}
      {items.map(item => {
        const syncedTools = item.tools || [];
        const expanded = expandedId === item.id;
        return <article className="mcp-connection-row" aria-label={item.name} key={item.id}>
          <header className="mcp-connection-heading">
            <div className="mcp-connection-identity">
              <span className="resource-icon"><Plug size={17} aria-hidden /></span>
              <div><h2>{item.name}</h2><p>{item.url || item.stdio_profile}</p></div>
            </div>
            <Space wrap size="small">
              <Tag>{item.transport === "stdio" ? "stdio" : "Streamable HTTP"}</Tag>
              {item.stateful && <Tag>有状态</Tag>}
              <Tag>{syncedTools.length} 个工具</Tag>
              <EnabledStatus enabled={item.enabled} />
            </Space>
          </header>
          <Space wrap className="mcp-row-actions">
            <Button type="primary" ghost disabled={!item.enabled || syncingId !== null} loading={syncingId === item.id} onClick={() => void sync(item)}>同步工具</Button>
            {syncedTools.length > 0 && (
              <Button onClick={() => setExpandedId(expanded ? null : item.id)}>{expanded ? "收起工具" : `查看工具 (${syncedTools.length})`}</Button>
            )}
            <Button onClick={() => edit(item)}>编辑连接</Button>
            <McpConnectionShares connection={item} />
            <Popconfirm title="删除连接会停止相关运行，确定删除？" onConfirm={async () => {
              try { await deleteMcpConnection(item.id); await reload(); } catch (failure) { setError(errorText(failure)); }
            }}><Button danger>删除</Button></Popconfirm>
          </Space>
          {expanded && syncedTools.length > 0 && <Space direction="vertical" size={8} className="mcp-discovered">
            {syncedTools.map(tool => <div className="mcp-discovered-tool" key={tool.remote_name}>
              <Space wrap>
                <Typography.Text strong style={{ overflowWrap: "anywhere" }}>{tool.remote_name}</Typography.Text>
                <Tag color={tool.effect === "read" ? "green" : "orange"}>{tool.effect === "read" ? "只读" : "写入"}</Tag>
              </Space>
              {tool.description && <Typography.Paragraph type="secondary" style={{ margin: "4px 0 0", overflowWrap: "anywhere" }}>{tool.description}</Typography.Paragraph>}
            </div>)}
          </Space>}
        </article>;
      })}
    </Space>
    <Drawer
      rootClassName="resource-editor"
      title={draft?.item ? "编辑 MCP 连接" : "新建 MCP 连接"}
      open={draft !== null}
      width="min(100vw, 560px)"
      onClose={() => { if (!saving) setDraft(null); }}
      extra={<Button type="primary" loading={saving} onClick={() => void save()}>保存连接</Button>}
    >
      {draft && <Space direction="vertical" size={16} style={{ width: "100%" }}>
        {saveError && <Alert type="error" showIcon message={saveError} />}
        <label>连接名称<Input aria-label="连接名称" value={draft.name} onChange={event => update({ name: event.target.value })} maxLength={64} /></label>
        <label>传输方式<Select aria-label="MCP 传输方式" style={{ width: "100%" }} value={draft.transport}
          onChange={transport => update({ transport, token: "", env: "{}", headers: "", secrets: "{}" })}
          options={[{ value: "streamable_http", label: "Streamable HTTP" }, { value: "stdio", label: "stdio" }]} /></label>
        {draft.transport === "streamable_http" ? <>
          <label>MCP 地址<Input aria-label="连接 MCP 地址" value={draft.url} placeholder="http://example.com:8080/mcp" onChange={event => update({ url: event.target.value })} /></label>
          <label>鉴权方式<Select aria-label="MCP 鉴权方式" style={{ width: "100%" }} value={draft.authType} onChange={authType => update({ authType, token: "" })}
            options={[{ value: "none", label: "无主密钥" }, { value: "bearer", label: "Bearer" }, { value: "api_key", label: "API Key" }]} /></label>
          {draft.authType === "api_key" && <label>API Key Header<Input aria-label="API Key Header 名称" value={draft.keyHeader} onChange={event => update({ keyHeader: event.target.value })} /></label>}
          {draft.authType !== "none" && <label>{draft.authType === "bearer" ? "Bearer 凭据" : "API Key"}<Input.Password
            aria-label={draft.authType === "bearer" ? "连接 Bearer 凭据" : "连接 API Key"}
            autoComplete="new-password"
            value={draft.token}
            placeholder={draft.item?.has_credentials ? "留空保留当前凭据" : "填写密钥"}
            onChange={event => update({ token: event.target.value })} /></label>}
          <label>普通 Headers（JSON）<Input.TextArea aria-label="普通 MCP Headers" value={draft.headers} rows={3} placeholder='{"X-Tenant":"team-a"}' onChange={event => update({ headers: event.target.value })} /></label>
          <label>敏感 Headers（JSON）<Input.TextArea aria-label="敏感 MCP Headers" value={draft.secrets} autoComplete="off" rows={3} onChange={event => update({ secrets: event.target.value })} /></label>
          {draft.item && (draft.item.header_names?.length || draft.item.sensitive_header_names?.length) ? (
            <Typography.Text type="secondary">
              已配置：{draft.item.header_names?.join("、") || "无"} / 敏感：{draft.item.sensitive_header_names?.join("、") || "无"}
            </Typography.Text>
          ) : null}
        </> : <>
          {profileError && <Alert type="error" showIcon message={profileError} />}
          <label>启动配置<Select aria-label="stdio 启动配置" style={{ width: "100%" }} value={draft.profile || undefined} onChange={profile => update({ profile })}
            options={profiles.map(profile => ({ value: profile.name, label: profile.name }))} /></label>
          {!profiles.length && <Alert type="info" showIcon message="尚未配置 stdio 启动模板" />}
          <label>追加参数（JSON 数组）<Input.TextArea aria-label="stdio 追加参数" value={draft.args} rows={3} onChange={event => update({ args: event.target.value })} /></label>
          <label>凭据环境变量（JSON）<Input.TextArea aria-label="stdio 凭据环境变量" autoComplete="off" value={draft.env} rows={4} onChange={event => update({ env: event.target.value })} /></label>
        </>}
        {draft.item && <label className="resource-switch-row">清除凭据<Switch aria-label="清除连接凭据" checked={draft.clear} onChange={clear => update({ clear })} /></label>}
        <label>默认审批策略<Select aria-label="连接默认审批策略" style={{ width: "100%" }} value={draft.approvalMode}
          onChange={approvalMode => update({ approvalMode })}
          options={[
            { value: "writes", label: "写入和未知操作需审批" },
            { value: "always", label: "每次调用均审批" },
            { value: "never", label: "无需审批" },
          ]} /></label>
        <label className="resource-switch-row">会话内保持服务端状态<Switch aria-label="MCP 有状态会话" checked={draft.stateful} onChange={stateful => update({ stateful })} /></label>
        <label className="resource-switch-row">允许共享借用凭据<Switch aria-label="共享 MCP 连接凭据" checked={draft.shared} onChange={shared => update({ shared })} /></label>
        <label className="resource-switch-row">启用连接<Switch aria-label="启用 MCP 连接" checked={draft.enabled} onChange={enabled => update({ enabled })} /></label>
      </Space>}
    </Drawer>
  </section>;
}
