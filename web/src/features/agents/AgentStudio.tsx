import { useCallback, useEffect, useLayoutEffect, useRef, useState } from "react";
import { Alert, App as AntApp, Button, Form, Input, Modal, Select, Skeleton, Tag } from "antd";
import { ArrowLeft, ArrowUpCircle, BookOpen, Bot, Cable, Database, FileText, FlaskConical, Network, Rocket, Save, SlidersHorizontal, Wrench } from "lucide-react";
import { useLocation, useNavigate, useParams, useSearchParams } from "react-router-dom";
import {
  ApiError,
  createAgent,
  getAgent,
  getAgentBindingsHealth,
  publishAgentRevision,
  updateAgent,
  upgradeAgentBindings,
  type Agent,
  type AgentBindingsHealth,
  type AgentDraft,
} from "@/lib/api";
import type { TrajectoryEvalSample } from "@/lib/observability-api";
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

const icons = {
  basic: Bot,
  model: Database,
  prompt: FileText,
  tools: Wrench,
  mcp: Cable,
  skills: BookOpen,
  delegation: Network,
  runtime: SlidersHorizontal,
};

function delegationModeLabel(mode?: string) {
  if (mode === "explicit_only") return "仅显式 @";
  if (mode === "disabled") return "禁止委派";
  return "自动路由";
}

function failureText(failure: unknown, fallback: string) {
  return failure instanceof Error ? failure.message : fallback;
}

type StudioLocationState = {
  evalSample?: TrajectoryEvalSample;
  [key: string]: unknown;
};

function readEvalSampleFromState(state: unknown): TrajectoryEvalSample | null {
  if (!state || typeof state !== "object") return null;
  const candidate = (state as StudioLocationState).evalSample;
  if (!candidate || typeof candidate !== "object" || typeof candidate.question !== "string") return null;
  return candidate;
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
  const { pathname, search, state } = useLocation();
  const [params, setParams] = useSearchParams();
  const sectionParam = params.get("section");
  const section = sectionKeys.find(key => key === sectionParam) ?? "basic";
  const [pendingEvalSample, setPendingEvalSample] = useState<TrajectoryEvalSample | null>(() =>
    section === "prompt" ? readEvalSampleFromState(state) : null,
  );
  const [form] = Form.useForm<AgentDraft>();
  const [agent, setAgent] = useState(initialAgent);
  const [initialDraft] = useState(() => studioDraft(initialAgent, limits));
  const [draft, setDraft] = useState(initialDraft);
  const [invalidSections, setInvalidSections] = useState<StudioSection[]>([]);
  const [saving, setSaving] = useState(false);
  const [upgradingBindings, setUpgradingBindings] = useState(false);
  const [bindingsHealth, setBindingsHealth] = useState<AgentBindingsHealth | null>(null);
  const [publishModal, setPublishModal] = useState<null | "save_and_publish" | "publish_draft">(null);
  const [changeNote, setChangeNote] = useState("");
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
  const latestRev = agent?.prompt_version ?? 1;
  const publishedRev = agent?.published_revision ?? latestRev;
  const hasUnpublishedDraft = Boolean(agent && latestRev > publishedRev);

  useEffect(() => {
    mounted.current = true;
    return () => { mounted.current = false; };
  }, []);

  useEffect(() => {
    if (section !== "prompt") return;
    const incoming = readEvalSampleFromState(state);
    if (!incoming) return;
    setPendingEvalSample(incoming);
    const { evalSample: _consumed, ...restState } = state as StudioLocationState;
    navigate(
      { pathname, search },
      { replace: true, state: Object.keys(restState).length > 0 ? restState : null },
    );
  }, [navigate, pathname, search, section, state]);

  useEffect(() => {
    if (!agent) {
      setBindingsHealth(null);
      return;
    }
    const controller = new AbortController();
    void getAgentBindingsHealth(agent.id, controller.signal)
      .then(data => { if (!controller.signal.aborted) setBindingsHealth(data); })
      .catch(() => undefined);
    return () => controller.abort();
  }, [agent?.id, agent?.version]);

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

  async function handleConflict(currentAgent: Agent, failure: unknown) {
    setError(failureText(failure, "操作失败"));
    if (failure instanceof ApiError && failure.status === 409) {
      try {
        const current = await getAgent(currentAgent.id);
        if (mounted.current && current.version !== currentAgent.version) {
          setLatest(current);
          setError("");
        }
      } catch (lookupFailure) {
        if (mounted.current) setError(`${failure.message}。读取最新版本失败：${failureText(lookupFailure, "请重试")}`);
      }
    }
  }

  async function save(options: { thenDebug?: boolean; publishImmediately?: boolean; note?: string | null } = {}) {
    const { thenDebug = false, publishImmediately = true, note = null } = options;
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
        ? await updateAgent(agent.id, agent.version, {
            ...pickChanges(values, changed),
            publish_immediately: publishImmediately,
            change_note: note?.trim() || null,
          })
        : await createAgent({
            ...values,
            default_model_id: values.default_model_id!,
            change_note: note?.trim() || null,
          });
      if (!mounted.current) return;
      loadDraft(saved);
      setPublishModal(null);
      setChangeNote("");
      message.success(
        !agent
          ? "Agent 已创建并发布"
          : publishImmediately
            ? `已保存并发布 v${saved.published_revision ?? saved.prompt_version ?? 1}`
            : `草稿已保存（v${saved.prompt_version ?? 1}，未发布）`,
      );
      if (thenDebug && saved.enabled) debug(saved);
      else if (!agent) navigate({ pathname: `/agents/${saved.id}/studio`, search }, { replace: true, state });
      if (thenDebug && !saved.enabled) message.info("启用 Agent 后即可调试");
    } catch (failure) {
      if (!mounted.current) return;
      if (agent) await handleConflict(agent, failure);
      else setError(failureText(failure, "创建失败"));
    } finally {
      busy.current = false;
      if (mounted.current) setSaving(false);
    }
  }

  async function publishCurrentDraft(note?: string | null) {
    if (!agent || busy.current || latest) return;
    busy.current = true;
    setSaving(true);
    setError("");
    try {
      const published = await publishAgentRevision(agent.id, agent.version, note?.trim() || null);
      if (!mounted.current) return;
      loadDraft(published);
      setPublishModal(null);
      setChangeNote("");
      message.success(`草稿已正式发布为 v${published.published_revision ?? published.prompt_version ?? 1}`);
    } catch (failure) {
      if (!mounted.current) return;
      await handleConflict(agent, failure);
    } finally {
      busy.current = false;
      if (mounted.current) setSaving(false);
    }
  }

  async function handleUpgradeBindings() {
    if (!agent || busy.current || latest) return;
    busy.current = true;
    setUpgradingBindings(true);
    setError("");
    try {
      const res = await upgradeAgentBindings(agent.id, {
        expected_version: agent.version,
        upgrade_skills: true,
        upgrade_tools: true,
        publish: true,
      });
      if (!mounted.current) return;
      loadDraft(res.agent);
      setBindingsHealth({ outdated_count: 0, items: [] });
      message.success(`已升级依赖绑定（Skill +${res.upgraded_skills} / Tool +${res.upgraded_tools}）`);
    } catch (failure) {
      if (!mounted.current) return;
      await handleConflict(agent, failure);
    } finally {
      busy.current = false;
      if (mounted.current) setUpgradingBindings(false);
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
            {agent && (
              <>
                <span className="studio-version">v{latestRev}</span>
                {hasUnpublishedDraft ? (
                  <Tag color="orange">草稿待发布 · 线上 v{publishedRev}</Tag>
                ) : (
                  <Tag color="green">已发布 v{publishedRev}</Tag>
                )}
                <EnabledStatus enabled={agent.enabled} />
              </>
            )}
            <span role="status">{saving ? "正在保存" : dirty ? "有未保存的修改" : agent ? "已保存" : "新建草稿"}</span>
          </div>
        </div>
      </div>
      <div className="studio-actions">
        <Button icon={<FlaskConical size={16} />} disabled={saving || (!agent?.enabled && !draft.enabled)}
          onClick={openDebug}>前往对话测试</Button>
        {agent ? (
          <>
            <Button
              icon={<Save size={16} />}
              loading={saving}
              disabled={Boolean(latest) || !dirty}
              onClick={() => void save({ publishImmediately: false })}
            >
              保存草稿
            </Button>
            {hasUnpublishedDraft && !dirty ? (
              <Button
                type="primary"
                icon={<Rocket size={16} />}
                loading={saving}
                disabled={Boolean(latest)}
                onClick={() => { setChangeNote(""); setPublishModal("publish_draft"); }}
              >
                发布当前草稿
              </Button>
            ) : (
              <Button
                type="primary"
                icon={<Rocket size={16} />}
                loading={saving}
                disabled={Boolean(latest) || !dirty}
                onClick={() => { setChangeNote(""); setPublishModal("save_and_publish"); }}
              >
                保存并发布
              </Button>
            )}
          </>
        ) : (
          <Button type="primary" icon={<Rocket size={16} />} loading={saving} disabled={Boolean(latest)}
            onClick={() => void save({ publishImmediately: true })}>创建并发布</Button>
        )}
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
    {bindingsHealth && bindingsHealth.outdated_count > 0 && (
      <Alert
        type="warning"
        showIcon
        message={`发现 ${bindingsHealth.outdated_count} 项已绑定依赖存在新版本`}
        description={bindingsHealth.items
          .map(item => `${item.resource_type === "skill" ? "Skill" : "Tool"}「${item.name}」v${item.pinned_version} → v${item.latest_version}`)
          .join("；")}
        action={
          <Button
            size="small"
            type="primary"
            icon={<ArrowUpCircle size={14} />}
            loading={upgradingBindings}
            disabled={saving || dirty || Boolean(latest)}
            onClick={() => void handleUpgradeBindings()}
          >
            一键升级绑定
          </Button>
        }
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
        <StudioFields
          agent={agent}
          draft={draft}
          form={form}
          limits={limits}
          section={section}
          directories={directories}
          initialEvalSample={pendingEvalSample}
          onRolledBack={updated => loadDraft(updated)}
        />
      </Form>

      <aside className="studio-preview" aria-label="当前草稿摘要">
        <h2>配置摘要</h2>
        <h3>{draft.name.trim() || "未命名 Agent"}</h3>
        {draft.welcome_message && <p className="studio-welcome">{draft.welcome_message}</p>}
        <dl>
          {agent && <><dt>线上版本</dt><dd>v{publishedRev}</dd></>}
          <dt>模型</dt><dd>{draft.default_model_id == null ? (agent?.is_system_default ? "跟随平台默认模型" : "尚未选择") : modelLabel(draft.default_model_id, models)}</dd>
          <dt>委派模式</dt><dd>{delegationModeLabel(draft.delegation_card?.delegation_mode)}</dd>
          <dt>Tools</dt><dd>{draft.tool_ids?.length ?? 0}</dd>
          <dt>MCP 连接</dt><dd>{draft.mcp_connections?.length ?? 0}</dd>
          <dt>Skills</dt><dd>{draft.skill_ids?.length ?? 0}</dd>
        </dl>
        <p className="studio-field-note">此处随草稿更新。前往对话后通过 @ 召唤使用已发布配置。</p>
      </aside>
    </div>

    {latest && <StudioConflict key={latest.version} open={conflictOpen} version={latest.version}
      latest={normalizeDraft(studioDraft(latest, limits))} baseline={normalizeDraft(baseline)} draft={normalizeDraft(draft)}
      onClose={() => setConflictOpen(false)} onApply={keep => loadDraft(latest, pickChanges(draft, keep))} />}

    <Modal
      open={publishModal !== null}
      title={publishModal === "publish_draft" ? "发布当前草稿" : "保存并发布新修订版"}
      okText="确认发布"
      cancelText="取消"
      confirmLoading={saving}
      onCancel={() => setPublishModal(null)}
      onOk={() => {
        if (publishModal === "publish_draft") {
          void publishCurrentDraft(changeNote);
        } else {
          void save({ publishImmediately: true, note: changeNote });
        }
      }}
    >
      <p>
        {publishModal === "publish_draft"
          ? `将当前草稿（v${latestRev}）正式发布为线上不可变修订版。`
          : "保存所有更改并同步冻结发布为新的不可变修订版。"}
      </p>
      <Input.TextArea
        rows={3}
        maxLength={512}
        showCount
        placeholder="填写本次发布说明（可选），例如：优化委派边界与工具绑定"
        value={changeNote}
        onChange={e => setChangeNote(e.target.value)}
      />
    </Modal>

    <Modal open={debugOpen} title="前往对话测试" onCancel={() => setDebugOpen(false)} footer={<>
      <Button onClick={() => setDebugOpen(false)}>继续编辑</Button>
      {agent?.enabled && <Button onClick={() => debug(agent)}>放弃草稿并前往对话</Button>}
      <Button type="primary" disabled={!draft.enabled || Boolean(latest)} onClick={() => { setDebugOpen(false); void save({ thenDebug: true, publishImmediately: true }); }}>保存并在对话中测试</Button>
    </>}>
      <p>{agent?.is_system_default ? "将直接打开默认主控对话页验证最新配置。" : agent ? "将打开新对话并自动在输入框预填 @该智能体，按真实编排链路测试已保存配置。" : "先创建 Agent，再前往对话页通过 @ 召唤测试。"}</p>
    </Modal>
  </div>;
}
