import { useEffect, useRef, useState } from "react";
import { useLocation, useNavigate } from "react-router-dom";
import { App as AntApp, Alert, Button, Drawer, Empty, Input, Modal, Popconfirm, Select, Space, Spin, Switch, Tabs, Tag, Typography } from "antd";
import { Code2, Wrench, FlaskConical, Pencil, Plus, RefreshCw, Search, Trash2 } from "lucide-react";
import {
  createUserTool,
  deleteUserTool,
  getUserTool,
  listToolCatalog,
  retryToolEnvironment,
  testUserTool,
  toolDisplayName,
  updateUserTool,
  type BuiltinTool,
  type ToolCatalog,
  type ToolDraft,
  type UserTool,
} from "@/lib/api";
import { useResourceQuery } from "@/hooks/useResourceQuery";
import { ToolCallabilityNotice, ToolCallabilityTag } from "./ToolCallability";
import McpConnections from "./McpConnections";
import { useDirectoryParams } from "@/hooks/useDirectoryParams";
import { resourceDirectoryHref } from "@/layout/page-location";
import { PageHeader, ResourceCard, ResourceCollection } from "@/components/ResourcePage";

const emptyCatalog: ToolCatalog = { builtin: [], user_tools: [] };
const defaultSchema = JSON.stringify({ type: "object", properties: {}, additionalProperties: false }, null, 2);
const defaultSource = "import json\nimport sys\n\nargs = json.load(sys.stdin)\nprint(json.dumps({\"result\": args}, ensure_ascii=False))\n";
const toolDescriptionColumn = {
  title: "用途",
  dataIndex: "description",
  ellipsis: { showTitle: false },
  render: (description: string) => <span className="tool-description-cell" title={description}>{description}</span>,
};

type Editor = {
  item: UserTool | null;
  displayName: string;
  description: string;
  visibility: "private" | "public";
  enabled: boolean;
  schema: string;
  language: "python" | "bash";
  source: string;
  requirements: string;
  requiresApproval: boolean;
};

function blankEditor(): Editor {
  return {
    item: null,
    displayName: "",
    description: "",
    visibility: "private",
    enabled: true,
    schema: defaultSchema,
    language: "python",
    source: defaultSource,
    requirements: "",
    requiresApproval: false,
  };
}

function errorText(error: unknown): string {
  return error instanceof Error ? error.message : "操作失败";
}

export default function Tools({ userId, section = "tools" }: { userId: number; section?: "tools" | "connections" }) {
  const { message } = AntApp.useApp();
  const navigate = useNavigate();
  const { search, state } = useLocation();
  const { params, page, update: updateDirectory, changePage } = useDirectoryParams();
  const view = params.get("tab") === "builtin" ? "builtin" : "user";
  const query = params.get("q") ?? "";
  const owner = params.get("scope");
  const scope = owner === "mine" || owner === "public" ? owner : "all";

  const [editorError, setEditorError] = useState("");
  const [editor, setEditor] = useState<Editor | null>(null);
  const { data: catalog, error, loading, loadedAt, refresh: reload } = useResourceQuery<ToolCatalog>(listToolCatalog, emptyCatalog);
  const [detailTarget, setDetailTarget] = useState<UserTool | null>(null);
  const [detailLoading, setDetailLoading] = useState(false);
  const [detailError, setDetailError] = useState("");
  const [statusTool, setStatusTool] = useState<UserTool | null>(null);
  const [statusLoading, setStatusLoading] = useState(false);
  const [statusError, setStatusError] = useState("");
  const detailSequence = useRef(0);
  useEffect(() => () => { detailSequence.current += 1; }, []);
  const [saving, setSaving] = useState(false);
  const [testing, setTesting] = useState(false);
  const [retrying, setRetrying] = useState(false);
  const [testArgs, setTestArgs] = useState("{}");
  const [testResult, setTestResult] = useState<string | null>(null);

  const environmentState = editor?.item?.environment?.state;
  const environmentPending = environmentState === "pending" || environmentState === "building";
  useEffect(() => {
    const id = editor?.item?.id;
    const version = editor?.item?.current_version;
    if (!id || !environmentPending) return;
    let active = true;
    const timer = window.setInterval(() => {
      void getUserTool(id).then((full) => {
        if (!active || full.current_version !== version) return;
        setStatusTool(full);
        setEditor((current) => current?.item?.id === id && current.item.current_version === version ? { ...current, item: full } : current);
      }).catch(() => undefined);
    }, 2000);
    return () => { active = false; window.clearInterval(timer); };
  }, [editor?.item?.id, editor?.item?.current_version, environmentPending]);

  function requirementLines(value: string): string[] {
    return value.split(/\r?\n/).map((line) => line.replace(/\s+#.*$/, "").trim()).filter((line) => line && !line.startsWith("#"));
  }

  async function importRequirements(file: File) {
    if (!/\.txt$/i.test(file.name) || file.size > 16 * 1024) {
      message.error("请导入 16 KiB 以内的 requirements.txt 文件");
      return;
    }
    try { update({ requirements: requirementLines(await file.text()).join("\n") }); }
    catch { message.error("依赖清单读取失败"); }
  }

  async function retryEnvironment() {
    if (!editor?.item) return;
    if (JSON.stringify(requirementLines(editor.requirements).sort()) !== JSON.stringify([...(editor.item.requirements || [])].sort())) {
      message.warning("依赖声明已修改，请先保存后再准备环境");
      return;
    }
    setRetrying(true);
    try {
      const full = await retryToolEnvironment(editor.item.id, editor.item.current_version);
      setStatusTool(full);
      update({ item: full, enabled: full.enabled, visibility: full.visibility });
      setTestResult(null);
      await reload();
      message.success(full.environment?.state === "not_required" ? "已创建新版本，请重新试运行" : "已重新排队准备依赖环境");
    } catch (failure) { message.error(errorText(failure)); }
    finally { setRetrying(false); }
  }

  async function openEditor(item?: UserTool) {
    const request = ++detailSequence.current;
    setEditorError("");
    setDetailError("");
    setStatusError("");
    setStatusTool(null);
    setStatusLoading(false);
    setTestResult(null);
    setDetailTarget(item || null);
    setEditor(null);
    setDetailLoading(Boolean(item));
    if (!item) { setEditor(blankEditor()); return; }
    try {
      const full = await getUserTool(item.id);
      if (request !== detailSequence.current) return;
      setStatusTool(full);
      setEditor({
        item: full,
        displayName: toolDisplayName(full),
        description: full.description,
        visibility: full.visibility,
        enabled: full.enabled,
        schema: JSON.stringify(full.input_schema || {}, null, 2),
        language: full.script_language || "python",
        requirements: (full.requirements || []).join("\n"),
        source: full.source_code || "",
        requiresApproval: Boolean(full.requires_approval),
      });
    } catch (failure) { if (request === detailSequence.current) setDetailError(errorText(failure)); }
    finally { if (request === detailSequence.current) setDetailLoading(false); }
  }

  function closeEditor() {
    detailSequence.current += 1;
    setEditor(null);
    setDetailTarget(null);
    setDetailLoading(false);
  }

  async function refreshPublished() {
    if (!editor?.item) return;
    const request = ++detailSequence.current;
    setStatusLoading(true);
    setStatusError("");
    try {
      const full = await getUserTool(editor.item.id);
      if (request === detailSequence.current) setStatusTool(full);
    } catch (failure) { if (request === detailSequence.current) setStatusError(errorText(failure)); }
    finally { if (request === detailSequence.current) setStatusLoading(false); }
  }

  function update(change: Partial<Editor>) {
    setEditor((current) => current ? { ...current, ...change } : current);
  }

  async function importScript(file: File) {
    if (!/\.(py|sh)$/i.test(file.name) || file.size > 64 * 1024) {
      message.error("仅支持 64 KiB 以内的 .py 或 .sh 文件");
      return;
    }
    const language = file.name.toLowerCase().endsWith(".py") ? "python" : "bash";
    if (editor?.item && editor.item.script_language !== language) {
      message.error("已有工具不能更改脚本语言");
      return;
    }
    try { update({ language, source: await file.text() }); }
    catch { message.error("脚本文件读取失败"); }
  }

  async function save() {
    if (!editor) return;
    if (!editor.displayName.trim() || !editor.description.trim()) { setEditorError("请填写名称和用途"); return; }
    setSaving(true);
    setEditorError("");
    try {
      const draft: ToolDraft = {
        display_name: editor.displayName.trim(),
        description: editor.description.trim(),
        kind: "script",
        visibility: !editor.item ? "private" : editor.visibility,
        requires_approval: editor.requiresApproval,
        input_schema: JSON.parse(editor.schema) as Record<string, unknown>,
        script_language: editor.language,
        source_code: editor.source,
        requirements: editor.language === "python" ? requirementLines(editor.requirements) : [],
      };
      let saved: UserTool;
      if (editor.item) {
        const { name: _name, kind: _kind, script_language: _language, ...changes } = draft;
        void _name; void _kind; void _language;
        saved = await updateUserTool(editor.item.id, { ...changes, enabled: editor.enabled, expected_version: editor.item.current_version });
        message.success(!saved.verified ? "已保存，试运行通过后可启用" : "脚本工具已保存");
      } else {
        saved = await createUserTool(draft);
        message.success("脚本工具已保存");
      }
      setStatusTool(saved);
      setEditor({
        ...editor,
        item: saved,
        visibility: saved.visibility,
        enabled: saved.enabled,
        requirements: (saved.requirements || []).join("\n"),
      });
      setTestResult(null);
      await reload();
    } catch (failure) { setEditorError(failure instanceof SyntaxError ? "参数结构不是有效 JSON" : errorText(failure)); }
    finally { setSaving(false); }
  }

  async function test() {
    if (!editor?.item) return;
    if (
      editor.source !== (editor.item.source_code || "")
      || editor.schema !== JSON.stringify(editor.item.input_schema || {}, null, 2)
      || JSON.stringify(requirementLines(editor.requirements).sort()) !== JSON.stringify([...(editor.item.requirements || [])].sort())
    ) {
      message.warning("请先保存脚本修改，再试运行");
      return;
    }
    if (editor.item.environment && !["ready", "not_required"].includes(editor.item.environment.state)) {
      message.warning("请等待依赖环境准备成功后再试运行");
      return;
    }
    setTesting(true);
    try {
      const args = JSON.parse(testArgs) as Record<string, unknown>;
      const result = await testUserTool(editor.item.id, args);
      setTestResult(result.result);
      const full = await getUserTool(editor.item.id);
      setStatusTool(full);
      update({ item: full, enabled: full.enabled, visibility: full.visibility });
      await reload();
    } catch (failure) { message.error(failure instanceof SyntaxError ? "试运行参数不是有效 JSON" : errorText(failure)); }
    finally { setTesting(false); }
  }

  const filtered = catalog.user_tools.filter((item) =>
    `${toolDisplayName(item)} ${item.name} ${item.description}`.toLowerCase().includes(query.trim().toLowerCase())
    && (scope === "all" || (scope === "mine" ? item.owner_id === userId : item.owner_id !== userId)),
  );
  const builtins = catalog.builtin.filter((item) =>
    `${item.display_name || ""} ${item.model_name} ${item.description}`.toLowerCase().includes(query.trim().toLowerCase()),
  );
  const builtinTag = (item: BuiltinTool) => item.tier === "capability" ? <Tag color="blue">可选能力</Tag> : <Tag>系统自动</Tag>;
  const tags = (item: UserTool) => <>
    <Tag>{item.visibility === "public" ? "公开" : "私有"}</Tag>
    <Tag color={item.enabled ? "success" : !item.verified ? "warning" : "default"}>{item.enabled ? "已启用" : !item.verified ? "待试运行" : "已停用"}</Tag>
    <ToolCallabilityTag value={item.callability} checkedAt={item.callability_checked_at} />
  </>;
  const actions = (item: UserTool) => item.owner_id === userId ? <Space wrap size="small">
    <Button type="text" icon={<Pencil size={16} />} aria-label="编辑" onClick={() => void openEditor(item)}>编辑</Button>
    <Popconfirm title="删除脚本工具？" onConfirm={async () => { try { await deleteUserTool(item.id, item.current_version); await reload(); } catch (failure) { message.error(errorText(failure)); } }}>
      <Button type="text" danger icon={<Trash2 size={16} />} aria-label="删除">删除</Button>
    </Popconfirm>
  </Space> : <span className="resource-muted">他人公开</span>;

  const toolList = (
    <section className="resource-surface" aria-label="Tool 列表">
      <Tabs
        activeKey={view}
        onChange={key => updateDirectory({ tab: key === "builtin" ? key : undefined, page: undefined }, false)}
        items={[
          { key: "user", label: `脚本工具 (${catalog.user_tools.length})` },
          { key: "builtin", label: `内置工具 (${catalog.builtin.length})` },
        ]}
      />
      <div className="resource-toolbar">
        <div className="resource-filters">
          <Input
            aria-label="搜索 Tool"
            placeholder="搜索名称或用途"
            prefix={<Search size={16} />}
            allowClear
            value={query}
            onChange={event => updateDirectory({ q: event.target.value, page: undefined })}
          />
          {view === "user" && <Select
            aria-label="Tool 归属"
            value={scope}
            onChange={value => updateDirectory({ scope: value === "all" ? undefined : value, page: undefined })}
            options={[{ value: "all", label: "全部可见" }, { value: "mine", label: "我的工具" }, { value: "public", label: "他人公开" }]}
          />}
        </div>
        <Space wrap>
          <span className="resource-count">{view === "user" ? filtered.length : builtins.length} 个结果</span>
          <Button icon={<RefreshCw size={16} />} loading={loading} aria-label="刷新" onClick={() => void reload()} />
          <Button type="primary" icon={<Plus size={16} />} onClick={() => void openEditor()}>新建脚本工具</Button>
        </Space>
      </div>
      {view === "user" ? <ResourceCollection
        rowKey="id"
        items={filtered}
        loading={loading}
        loadedAt={loadedAt}
        error={error}
        onRetry={reload}
        clientPage={page}
        onClientPageChange={changePage}
        empty={<Empty description={catalog.user_tools.length ? "没有匹配的脚本工具" : "暂无脚本工具"} />}
        columns={[
          { title: "名称", render: (_: unknown, item: UserTool) => <span className="resource-title-cell"><Code2 size={20} /><strong>{toolDisplayName(item)}</strong></span> },
          toolDescriptionColumn,
          { title: "语言", dataIndex: "script_language", render: (value: string) => value === "bash" ? "Bash" : "Python" },
          { title: "状态", render: (_: unknown, item: UserTool) => <div className="resource-tags">{tags(item)}</div> },
          { title: "版本", dataIndex: "current_version", render: (value: number) => `v${value}` },
          { title: "操作", render: (_: unknown, item: UserTool) => actions(item) },
        ]}
        renderCard={(item) => <ResourceCard
          icon={<Code2 size={20} />}
          title={toolDisplayName(item)}
          description={item.description}
          tags={tags(item)}
          meta={`${item.script_language === "bash" ? "Bash" : "Python"} · v${item.current_version}`}
          actions={actions(item)}
        />}
      /> : <ResourceCollection
        rowKey="model_name"
        items={builtins}
        loading={loading}
        loadedAt={loadedAt}
        error={error}
        onRetry={reload}
        clientPage={page}
        onClientPageChange={changePage}
        empty={<Empty description="没有匹配的内置工具" />}
        columns={[
          {
            title: "名称",
            render: (_: unknown, item: BuiltinTool) => (
              <span className="resource-title-cell">
                <Wrench size={16} />
                <strong>{item.display_name || item.model_name}</strong>
                <span className="resource-muted">{item.model_name}</span>
              </span>
            ),
          },
          toolDescriptionColumn,
          { title: "级别", render: (_: unknown, item: BuiltinTool) => builtinTag(item) },
        ]}
        renderCard={(item) => <ResourceCard icon={<Wrench size={20} />} title={item.display_name || item.model_name} description={item.description} meta={item.model_name} tags={builtinTag(item)} />}
      />}
    </section>
  );

  return <div className="tools-page resource-page">
    <PageHeader
      title={section === "connections" ? "MCP 连接" : "工具"}
      description={section === "connections" ? "管理 MCP 服务连接、同步远端工具与共享授权。" : "管理自定义脚本工具与内置工具。"}
    />
    <Tabs
      activeKey={section}
      onChange={key => {
        if (key === "connections") navigate("/mcp-connections", { state: { directorySearch: search } });
        else navigate(resourceDirectoryHref("/tools", state));
      }}
      destroyOnHidden
      items={[
        { key: "tools", label: "脚本与内置工具", children: toolList },
        { key: "connections", label: "MCP 连接", children: <McpConnections /> },
      ]}
    />
    <Drawer
      rootClassName="resource-editor"
      title={editor?.item || detailTarget ? "编辑脚本工具" : "新建脚本工具"}
      open={Boolean(editor || detailTarget)}
      onClose={() => { if (!saving && !testing && !retrying) closeEditor(); }}
      width="min(100vw, var(--yp-editor-width))"
      extra={<Button type="primary" loading={saving} disabled={!editor || detailLoading} onClick={() => void save()}>保存</Button>}
    >
      {detailLoading && <Space><Spin /><Typography.Text>正在加载…</Typography.Text></Space>}
      {detailError && <Alert type="error" showIcon message={detailError} action={<Button onClick={() => void openEditor(detailTarget || undefined)}>重试</Button>} />}
      {editor && <Space direction="vertical" size="middle" className="resource-full-width">
        {editor.item && <>
          <Button size="small" loading={statusLoading} disabled={saving || testing || retrying} onClick={() => void refreshPublished()}>刷新状态</Button>
          {statusError && <Alert type="warning" showIcon message={statusError} />}
          <ToolCallabilityNotice value={(statusTool || editor.item).callability} version={(statusTool || editor.item).current_version} checkedAt={(statusTool || editor.item).callability_checked_at} />
          {statusTool && statusTool.current_version !== editor.item.current_version && <Alert type="warning" showIcon message={`已发布版本变更为 v${statusTool.current_version}`} />}
        </>}
        {editorError && <Alert type="error" showIcon message={editorError} />}
        <section className="tool-editor-section" aria-labelledby="tool-identity-heading">
          <h2 id="tool-identity-heading">基本资料</h2>
          <label htmlFor="tool-name">显示名称<Input id="tool-name" value={editor.displayName} maxLength={128} onChange={(event) => update({ displayName: event.target.value })} /></label>
          {editor.item && <Typography.Text type="secondary">模型标识：<Typography.Text code style={{ wordBreak: "break-all" }}>{editor.item.model_name}</Typography.Text></Typography.Text>}
          <label htmlFor="tool-description">用途<Input.TextArea id="tool-description" aria-label="用途" value={editor.description} maxLength={1024} rows={3} onChange={(event) => update({ description: event.target.value })} /></label>
          <label>可见性<Select aria-label="可见性" style={{ width: "100%" }} value={editor.visibility} disabled={!editor.item} onChange={(visibility) => update({ visibility })}
            options={[{ value: "private", label: "私有" }, { value: "public", label: "公开" }]} /></label>
          {editor.item && <label className="resource-switch-row">启用<Switch aria-label="启用 Tool" checked={editor.enabled} disabled={!editor.item.verified} onChange={(enabled) => update({ enabled })} /></label>}
        </section>
        <section className="tool-editor-section" aria-labelledby="tool-execution-heading">
          <h2 id="tool-execution-heading">脚本与环境</h2>
          <label>语言<Select aria-label="脚本语言" style={{ width: "100%" }} value={editor.language} disabled={Boolean(editor.item)} onChange={(language) => update({ language, requirements: language === "bash" ? "" : editor.requirements })}
            options={[{ value: "python", label: "Python" }, { value: "bash", label: "Bash" }]} /></label>
          <label htmlFor="tool-schema">输入结构（JSON Schema）<Input.TextArea id="tool-schema" aria-label="输入结构（JSON Schema）" value={editor.schema} rows={7} spellCheck={false} className="resource-code" onChange={(event) => update({ schema: event.target.value })} /></label>
          {editor.language === "python" && <>
            <label htmlFor="tool-requirements">Python 依赖<Input.TextArea id="tool-requirements" aria-label="Python 依赖" value={editor.requirements} rows={4} spellCheck={false}
              placeholder={"httpx>=0.27,<1\npandas==2.2.3"} onChange={(event) => update({ requirements: event.target.value })} /></label>
            <label>导入 requirements.txt<Input type="file" accept=".txt" onChange={(event) => {
              const file = event.target.files?.[0]; if (file) void importRequirements(file); event.target.value = "";
            }} /></label>
          </>}
          {editor.item?.environment && <Alert
            showIcon
            type={environmentState === "failed" ? "error" : environmentState === "ready" ? "success" : "info"}
            message={`v${editor.item.current_version}：${environmentState === "pending" ? "等待准备环境" : environmentState === "building" ? "正在准备环境"
              : environmentState === "ready" ? "环境已就绪" : environmentState === "failed" ? "环境准备失败" : "无需额外依赖"}`}
            description={<Space direction="vertical">
              {editor.item.environment.image && <span style={{ overflowWrap: "anywhere" }}>镜像：{editor.item.environment.image}</span>}
              {editor.item.environment.message && <span>{editor.item.environment.message}</span>}
              {editor.item.environment.locked_requirements.length > 0 && <span>已锁定：{editor.item.environment.locked_requirements.map((item) => `${item.name}==${item.version}`).join("、")}</span>}
              {environmentState === "failed" && <Button size="small" loading={retrying} onClick={() => void retryEnvironment()}>重试准备环境</Button>}
              {(environmentState === "ready" || (environmentState === "not_required" && (editor.item.environment.image || editor.item.verified))) && (
                <Popconfirm title="重新准备将创建新版本并需重新试运行。" okText="确认" cancelText="取消" onConfirm={() => void retryEnvironment()}>
                  <Button size="small" loading={retrying}>重新准备环境</Button>
                </Popconfirm>
              )}
            </Space>}
          />}
          <label htmlFor="tool-source">脚本<Input.TextArea id="tool-source" aria-label="脚本" value={editor.source} rows={14} spellCheck={false} className="resource-code" onChange={(event) => update({ source: event.target.value })} /></label>
          <label>导入脚本文件<Input type="file" accept=".py,.sh" onChange={(event) => {
            const file = event.target.files?.[0];
            if (file) void importScript(file);
            event.target.value = "";
          }} /></label>
          {editor.item && <section className="tool-editor-section" aria-labelledby="tool-test-heading">
            <h2 id="tool-test-heading">试运行</h2>
            <label htmlFor="tool-test-args">试运行参数（JSON）<Input.TextArea id="tool-test-args" aria-label="试运行参数（JSON）" value={testArgs} rows={4} spellCheck={false} className="resource-code" onChange={(event) => setTestArgs(event.target.value)} /></label>
            <Button icon={<FlaskConical size={16} />} loading={testing} disabled={Boolean(editor.item.environment && !["ready", "not_required"].includes(editor.item.environment.state))} onClick={() => void test()}>试运行</Button>
          </section>}
        </section>
        <section className="tool-editor-section" aria-labelledby="tool-approval-heading">
          <h2 id="tool-approval-heading">调用审批</h2>
          <label className="resource-switch-row">调用前需要审批<Switch aria-label="调用前需要审批" checked={editor.requiresApproval} onChange={(requiresApproval) => update({ requiresApproval })} /></label>
        </section>
      </Space>}
    </Drawer>
    <Modal title="试运行结果" open={testResult !== null} footer={<Button onClick={() => setTestResult(null)}>关闭</Button>} onCancel={() => setTestResult(null)}>
      <pre className="resource-result">{testResult}</pre>
    </Modal>
  </div>;
}
