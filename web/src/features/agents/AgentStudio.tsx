import { useCallback, useEffect, useLayoutEffect, useRef, useState } from "react";
import { Alert, App as AntApp, Button, Form, Modal, Select, Skeleton } from "antd";
import { ArrowLeft, BookOpen, Bot, Cable, Database, FileText, FlaskConical, Save, SlidersHorizontal, Wrench } from "lucide-react";
import { useLocation, useNavigate, useParams, useSearchParams } from "react-router-dom";
import { ApiError, createAgent, getAgent, updateAgent, type Agent, type AgentDraft } from "@/lib/api";
import { EnabledStatus } from "@/components/ResourcePage";
import { useResourceQuery } from "@/hooks/useResourceQuery";
import { agentDirectoryHref, usePageLocation } from "@/layout/page-location";
import { useRuntimeLimits, type RuntimeLimits } from "@/lib/runtime-limits";
import StudioConflict from "./StudioConflict";
import StudioFields, { modelLabel } from "./StudioFields";
import { changedFields, normalizeDraft, pickChanges, sectionForField, sectionKeys, studioDraft, studioSections, type StudioSection } from "./studio-draft";
import { useStudioDirectories } from "./useStudioDirectories";
import "@/styles/agents.css";
import "@/styles/agent-studio.css";

const icons = { basic: Bot, model: Database, prompt: FileText, tools: Wrench, mcp: Cable,
  skills: BookOpen, runtime: SlidersHorizontal };

function failureText(failure: unknown, fallback: string) {
  return failure instanceof Error ? failure.message : fallback;
}

export default function AgentStudio() {
  const { agentId } = useParams();
  return <StudioLoader key={agentId ?? "new"} routeId={agentId} />;
}

function StudioLoader({ routeId }: { routeId?: string }) {
  const navigate = useNavigate();
  const { state } = useLocation();
  const id = routeId === undefined ? undefined : Number(routeId);
  const validId = id !== undefined && Number.isSafeInteger(id) && id > 0 && /^\d+$/.test(routeId ?? "");
  const lookup = useCallback(() => getAgent(id!), [id]);
  const owner = useResourceQuery<Agent | null>(lookup, null, validId);
  const canConfigure = routeId === undefined || (validId && Boolean(owner.data));
  const runtime = useRuntimeLimits(canConfigure);

  if (canConfigure && runtime.limits) return <StudioEditor initialAgent={owner.data} limits={runtime.limits} />;
  const error = routeId !== undefined && !validId ? "此 Agent 地址无效。" : owner.error;
  return <div className="workspace agent-studio">
    <div className="studio-topbar"><h1>{routeId === undefined ? "新建 Agent" : "Agent Studio"}</h1>
      <Button icon={<ArrowLeft size={16} />} onClick={() => navigate(agentDirectoryHref(state))}>返回目录</Button></div>
    {error ? <Alert showIcon type="error" message="无法打开 Agent Studio" description={error}
      action={validId && <Button onClick={() => void owner.refresh()}>重试</Button>} />
      : runtime.error ? <Alert showIcon type="error" message="运行配置加载失败" description={runtime.error}
        action={<Button onClick={runtime.retry}>重试</Button>} />
      : <section className="studio-editor" role="status" aria-label="正在加载配置"><Skeleton active /></section>}
  </div>;
}

function StudioEditor({ initialAgent, limits }: { initialAgent: Agent | null; limits: RuntimeLimits }) {
  const { message, modal } = AntApp.useApp();
  const navigate = useNavigate();
  const { search, state } = useLocation();
  const [params, setParams] = useSearchParams();
  const sectionParam = params.get("section");
  const section = sectionKeys.find(key => key === sectionParam) ?? "basic";
  const [form] = Form.useForm<AgentDraft>();
  const [agent, setAgent] = useState(initialAgent);
  const [initialDraft] = useState(() => studioDraft(initialAgent, limits));
  const [draft, setDraft] = useState(initialDraft);
  const [invalidSections, setInvalidSections] = useState<StudioSection[]>([]);
  const [saving, setSaving] = useState(false);
  const [error, setError] = useState("");
  const [latest, setLatest] = useState<Agent | null>(null);
  const [conflictOpen, setConflictOpen] = useState(false);
  const [debugOpen, setDebugOpen] = useState(false);
  const busy = useRef(false);
  const mounted = useRef(false);
  const previousSection = useRef(section);
  const fieldToFocus = useRef<(number | string)[] | null>(null);
  const directories = useStudioDirectories();
  const baseline = studioDraft(agent, limits);
  const pending = changedFields(normalizeDraft(draft), normalizeDraft(baseline));
  const dirty = pending.length > 0;
  const models = directories.models.data;

  useEffect(() => {
    mounted.current = true;
    return () => { mounted.current = false; };
  }, []);

  const confirmLeave = useCallback((proceed: () => void) => {
    if (busy.current) return;
    if (!dirty) { proceed(); return; }
    modal.confirm({ title: "放弃未保存的修改？", okText: "放弃修改", cancelText: "继续编辑",
      okButtonProps: { danger: true }, onOk: proceed });
  }, [dirty, modal]);
  usePageLocation({ title: agent?.name, confirmLeave: dirty || saving ? confirmLeave : undefined });

  useEffect(() => {
    if (!dirty && !saving) return;
    function beforeUnload(event: BeforeUnloadEvent) {
      event.preventDefault();
      event.returnValue = "";
    }
    window.addEventListener("beforeunload", beforeUnload);
    return () => window.removeEventListener("beforeunload", beforeUnload);
  }, [dirty, saving]);

  useLayoutEffect(() => {
    if (previousSection.current === section) return;
    previousSection.current = section;
    if (fieldToFocus.current) {
      form.scrollToField(fieldToFocus.current, { focus: true, block: "center" });
      fieldToFocus.current = null;
    } else {
      window.scrollTo(0, 0);
      document.getElementById(`studio-heading-${section}`)?.focus({ preventScroll: true });
    }
  }, [form, section]);

  function setSection(next: StudioSection, replace = false) {
    const updated = new URLSearchParams(params);
    if (next === "basic") updated.delete("section");
    else updated.set("section", next);
    setParams(updated, { state, replace, preventScrollReset: true });
  }

  function showSection(next: StudioSection) {
    if (next === section) window.scrollTo(0, 0);
    else setSection(next);
  }

  function debug(saved: Agent) {
    setDebugOpen(false);
    navigate(saved.is_system_default ? "/chat" : `/chat?mention=${saved.id}`);
  }

  function loadDraft(current: Agent, changes: Partial<AgentDraft> = {}) {
    const next = { ...studioDraft(current, limits), ...changes };
    form.setFieldsValue(next);
    setDraft(next);
    setAgent(current);
    setLatest(null);
    setConflictOpen(false);
    setError("");
    setInvalidSections([]);
  }

  async function save(thenDebug = false) {
    if (busy.current || latest) return;
    busy.current = true;
    setError("");
    try {
      await form.validateFields();
    } catch (failure) {
      busy.current = false;
      const validation = failure as { errorFields?: { name: (number | string)[] }[] };
      const names = validation.errorFields?.map(entry => entry.name) ?? [];
      const invalid = names.flatMap(([field]) => sectionForField(field) ?? []);
      setInvalidSections(invalid);
      if (invalid[0] && names[0]) {
        if (invalid[0] === section) form.scrollToField(names[0], { focus: true, block: "center" });
        else {
          fieldToFocus.current = names[0];
          setSection(invalid[0], true);
        }
      }
      return;
    }
    const values = normalizeDraft(form.getFieldsValue(true));
    const changed = changedFields(values, normalizeDraft(baseline));
    if (agent && !changed.length) {
      busy.current = false;
      if (thenDebug) debug(agent);
      return;
    }
    setSaving(true);
    setInvalidSections([]);
    try {
      const saved = agent
        ? await updateAgent(agent.id, agent.version, pickChanges(values, changed))
        : await createAgent({ ...values, default_model_id: values.default_model_id! });
      if (!mounted.current) return;
      loadDraft(saved);
      message.success(agent ? "Agent 已保存" : "Agent 已创建");
      if (thenDebug && saved.enabled) debug(saved);
      else if (!agent) navigate({ pathname: `/agents/${saved.id}/studio`, search }, { replace: true, state });
      if (thenDebug && !saved.enabled) message.info("启用 Agent 后即可调试");
    } catch (failure) {
      if (!mounted.current) return;
      setError(failureText(failure, "保存失败"));
      if (agent && failure instanceof ApiError && failure.status === 409) {
        try {
          const current = await getAgent(agent.id);
          if (mounted.current && current.version !== agent.version) {
            setLatest(current);
            setError("");
          }
        } catch (lookupFailure) {
          if (mounted.current) setError(`${failure.message}。读取最新版本失败：${failureText(lookupFailure, "请重试")}`);
        }
      }
    } finally {
      busy.current = false;
      if (mounted.current) setSaving(false);
    }
  }

  function openDebug() {
    if (!agent || dirty || latest) {
      setDebugOpen(true);
    } else if (agent.enabled) {
      debug(agent);
    }
  }

  return <div className="workspace agent-studio">
    <div className="studio-topbar">
      <div className="studio-identity">
        <Button type="text" icon={<ArrowLeft size={18} />} aria-label="返回 Agent 目录"
          disabled={saving} onClick={() => confirmLeave(() => navigate(agentDirectoryHref(state)))} />
        <div className="studio-title">
          <h1 title={agent?.name}>{agent?.name || "新建 Agent"}</h1>
          <div className="studio-meta">
            {agent && <><span className="studio-version">v{agent.version}</span><EnabledStatus enabled={agent.enabled} /></>}
            <span role="status">{saving ? "正在保存" : dirty ? "有未保存的修改" : agent ? "已保存" : "新建草稿"}</span>
          </div>
        </div>
      </div>
      <div className="studio-actions">
        <Button icon={<FlaskConical size={16} />} disabled={saving || (!agent?.enabled && !draft.enabled)}
          onClick={openDebug}>前往对话测试</Button>
        <Button type="primary" icon={<Save size={16} />} loading={saving} disabled={Boolean(latest) || (Boolean(agent) && !dirty)}
          onClick={() => void save()}>保存</Button>
      </div>
    </div>

    {agent?.is_system_default && (
      <Alert
        type="info"
        showIcon
        message="正在配置平台默认主控智能体"
        description="所有日常对话均由该主控接待并统筹协作。你在此编辑其人设指令、默认模型与工具；多智能体委派协议由平台自动维护，不会被覆盖。"
      />
    )}
    {error && <Alert type="error" showIcon message={error} />}
    {latest && <Alert type="warning" showIcon message={`已保存配置更新至 v${latest.version}，草稿已保留`}
      action={<Button size="small" onClick={() => setConflictOpen(true)}>核对版本</Button>} />}

    <div className="studio-layout">
      <nav className="studio-nav" aria-label="配置章节">
        {sectionKeys.map(key => {
          const Icon = icons[key];
          return <button key={key} type="button" aria-current={section === key ? "step" : undefined}
            aria-controls={`studio-section-${key}`} onClick={() => showSection(key)}>
            <Icon size={16} aria-hidden /><span>{studioSections[key].label}</span>
            {invalidSections.includes(key) && <span className="studio-section-error" aria-label="包含校验错误" />}
          </button>;
        })}
      </nav>
      <Select className="studio-section-select" aria-label="配置章节" value={section} virtual={false}
        options={sectionKeys.map(key => ({ value: key, label: `${studioSections[key].label}${invalidSections.includes(key) ? " · 待修正" : ""}` }))}
        onChange={showSection} />

      <Form<AgentDraft> className="studio-editor" layout="vertical" form={form} requiredMark={false}
        component="div" initialValues={initialDraft} disabled={saving}
        onValuesChange={(_, values) => setDraft(values)}
        onFieldsChange={(_, fields) => setInvalidSections(fields.filter(field => field.errors?.length)
          .flatMap(field => sectionForField(field.name[0]) ?? []))}>
        <StudioFields agent={agent} draft={draft} form={form} limits={limits} section={section}
          directories={directories} />
      </Form>

      <aside className="studio-preview" aria-label="当前草稿摘要">
        <h2>配置摘要</h2>
        <h3>{draft.name.trim() || "未命名 Agent"}</h3>
        {draft.welcome_message && <p className="studio-welcome">{draft.welcome_message}</p>}
        <dl>
          <dt>模型</dt><dd>{draft.default_model_id == null ? (agent?.is_system_default ? "跟随平台默认模型" : "尚未选择") : modelLabel(draft.default_model_id, models)}</dd>
          <dt>Tools</dt><dd>{draft.tool_ids?.length ?? 0}</dd>
          <dt>MCP 连接</dt><dd>{draft.mcp_connections?.length ?? 0}</dd>
          <dt>Skills</dt><dd>{draft.skill_ids?.length ?? 0}</dd>
        </dl>
        <p className="studio-field-note">此处随草稿更新。前往对话后通过 @ 召唤使用已保存配置。</p>
      </aside>
    </div>

    {latest && <StudioConflict key={latest.version} open={conflictOpen} version={latest.version}
      latest={normalizeDraft(studioDraft(latest, limits))} baseline={normalizeDraft(baseline)} draft={normalizeDraft(draft)}
      onClose={() => setConflictOpen(false)} onApply={keep => loadDraft(latest, pickChanges(draft, keep))} />}
    <Modal open={debugOpen} title="前往对话测试" onCancel={() => setDebugOpen(false)} footer={<>
      <Button onClick={() => setDebugOpen(false)}>继续编辑</Button>
      {agent?.enabled && <Button onClick={() => debug(agent)}>放弃草稿并前往对话</Button>}
      <Button type="primary" disabled={!draft.enabled || Boolean(latest)} onClick={() => { setDebugOpen(false); void save(true); }}>保存并在对话中测试</Button>
    </>}>
      <p>{agent?.is_system_default ? "将直接打开默认主控对话页验证最新配置。" : agent ? "将打开新对话并自动在输入框预填 @该智能体，按真实编排链路测试已保存配置。" : "先创建 Agent，再前往对话页通过 @ 召唤测试。"}</p>
    </Modal>
  </div>;
}
