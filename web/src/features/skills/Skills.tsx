import { useCallback, useEffect, useState } from "react";
import { App as AntApp, Alert, Button, Input, Modal, Popconfirm, Select, Space, Switch, Tag, Tooltip, Upload } from "antd";
import { Download, FileArchive, RefreshCw, Search, Trash2, Upload as UploadIcon } from "lucide-react";
import { useLocation, useNavigate } from "react-router-dom";
import { deleteSkill, downloadSkill, importSkillPackage, listSkills, type Skill } from "@/lib/api";
import { EnabledStatus, PageHeader, ResourceCard, ResourceCollection, ResourceEmpty } from "@/components/ResourcePage";
import { useResourceQuery } from "@/hooks/useResourceQuery";
import { useDirectoryParams } from "@/hooks/useDirectoryParams";

export default function Skills({ userId }: { userId: number }) {
  const { message } = AntApp.useApp();
  const navigate = useNavigate();
  const { search } = useLocation();
  const { params, page, update, changePage } = useDirectoryParams();
  const query = params.get("q") ?? "";
  const [debouncedQuery, setDebouncedQuery] = useState(query.trim());
  useEffect(() => {
    const trimmed = query.trim();
    if (!trimmed) {
      setDebouncedQuery("");
      return;
    }
    const timer = window.setTimeout(() => setDebouncedQuery(trimmed), 200);
    return () => window.clearTimeout(timer);
  }, [query]);
  const fetchSkills = useCallback(
    () => listSkills(debouncedQuery ? { q: debouncedQuery } : undefined),
    [debouncedQuery],
  );
  const { data: items, error, loading, loadedAt, refresh: reload } = useResourceQuery<Skill[]>(fetchSkills, []);
  const owner = params.get("scope");
  const scope = owner === "mine" || owner === "public" ? owner : "all";
  const group = params.get("group") ?? "all";
  const [formError, setFormError] = useState("");
  const [uploadOpen, setUploadOpen] = useState(false);
  const [importCategory, setImportCategory] = useState("");
  const [importVisibility, setImportVisibility] = useState<"private" | "public">("private");
  const [importEnabled, setImportEnabled] = useState(true);
  const [busy, setBusy] = useState(false);

  function openImport() {
    setFormError("");
    setImportCategory("");
    setImportVisibility("private");
    setImportEnabled(true);
    setUploadOpen(true);
  }
  function resetFilters() {
    update({ q: undefined, scope: undefined, group: undefined, page: undefined });
  }
  function updateFilter(key: string, value: string) {
    update({ [key]: key === "q" || value !== "all" ? value : undefined, page: undefined });
  }
  function openDetail(id: number) {
    navigate(`/skills/${id}`, { state: { directorySearch: search } });
  }
  async function download(id?: number) {
    try { await downloadSkill(id); } catch (failure) { message.error(failure instanceof Error ? failure.message : "下载失败"); }
  }

  const filtered = items.filter((item) =>
    (scope === "all" || (scope === "mine" ? item.owner_id === userId : item.owner_id !== userId))
    && (group === "all" || item.category === group),
  );
  const groups = [...new Set([
    ...items.map((item) => item.category).filter((value): value is string => Boolean(value)),
    ...(group !== "all" ? [group] : []),
  ])];
  const hasFilters = Boolean(query.trim()) || scope !== "all" || group !== "all";
  const tags = (item: Skill) => (
    <>
      <Tag>{item.visibility === "public" ? "公开" : "私有"}</Tag>
      <Tag color="blue">v{item.current_version}</Tag>
      <EnabledStatus enabled={item.enabled} />
    </>
  );
  const actions = (item: Skill) => (
    <Space size="small" wrap>
      <Button size="small" type="link" onClick={() => openDetail(item.id)}>{item.owner_id === userId ? "详情" : "查看"}</Button>
      <Tooltip title="导出当前发布版本 ZIP">
        <Button size="small" type="text" icon={<Download size={16} />} aria-label="导出" onClick={() => void download(item.id)} />
      </Tooltip>
      {item.owner_id === userId && (
        <Popconfirm
          title="删除 Skill？"
          description="删除后将立即撤销后续运行装载与动态调用权限。"
          onConfirm={async () => {
            try { await deleteSkill(item.id, item.version); await reload(); }
            catch (failure) { message.error(failure instanceof Error ? failure.message : "删除失败"); }
          }}
        >
          <Button size="small" type="text" danger icon={<Trash2 size={16} />} aria-label="删除" />
        </Popconfirm>
      )}
    </Space>
  );

  return (
    <div className="skills-page resource-page">
      <PageHeader
        title="Skill"
        actions={
          <>
            <Button icon={<Download size={16} />} onClick={() => void download()}>下载模板</Button>
            <Button type="primary" icon={<UploadIcon size={16} />} onClick={openImport}>导入 Skill ZIP</Button>
          </>
        }
      />
      <section className="resource-surface" aria-label="Skill 列表">
        <div className="resource-toolbar">
          <div className="resource-filters">
            <Input aria-label="搜索 Skill" placeholder="搜索名称、描述或分组" prefix={<Search size={16} />} allowClear value={query} onChange={(event) => updateFilter("q", event.target.value)} />
            <Select aria-label="Skill 归属" value={scope} onChange={(value) => updateFilter("scope", value)} options={[{ value: "all", label: "全部可见" }, { value: "mine", label: "我的 Skill" }, { value: "public", label: "他人公开" }]} />
            <Select aria-label="Skill 分组" value={group} onChange={(value) => updateFilter("group", value)} options={[{ value: "all", label: "全部分组" }, ...groups.map((value) => ({ value, label: value }))]} />
          </div>
          <Space>
            {loadedAt && <span className="resource-count">{filtered.length} / {items.length} 个 Skill</span>}
            <Button icon={<RefreshCw size={16} />} loading={loading} aria-label="刷新" onClick={() => void reload()} />
          </Space>
        </div>
        <ResourceCollection
          items={filtered}
          rowKey="id"
          loading={loading}
          loadedAt={loadedAt}
          error={error}
          onRetry={reload}
          clientPage={page}
          onClientPageChange={changePage}
          scrollX={900}
          empty={
            items.length || hasFilters
              ? <ResourceEmpty description="没有匹配的 Skill，请调整筛选条件"><Button onClick={resetFilters}>清除筛选</Button></ResourceEmpty>
              : <ResourceEmpty description="还没有 Skill"><Button type="primary" onClick={openImport}>导入第一个 Skill ZIP</Button></ResourceEmpty>
          }
          columns={[
            { title: "名称", dataIndex: "name", width: 220, ellipsis: true, render: (value: string, item: Skill) => <Button size="small" type="link" onClick={() => openDetail(item.id)}><FileArchive size={17} />{value}</Button> },
            { title: "描述", dataIndex: "description", ellipsis: { showTitle: false }, render: (value: string) => <Tooltip title={value} trigger={["hover", "focus"]} styles={{ root: { maxWidth: "min(480px, calc(100vw - 32px))" }, body: { maxHeight: "60vh", overflowY: "auto", whiteSpace: "pre-wrap", overflowWrap: "anywhere" } }}><span tabIndex={0} style={{ display: "block", overflow: "hidden", textOverflow: "ellipsis", whiteSpace: "nowrap" }}>{value}</span></Tooltip> },
            { title: "分组", dataIndex: "category", width: 110, render: (value: string) => value || "—" },
            { title: "归属", width: 95, render: (_, item) => item.owner_id === userId ? "我的" : "他人公开" },
            { title: "状态", width: 210, render: (_: unknown, item: Skill) => tags(item) },
            { title: "操作", width: 160, fixed: "right", render: (_: unknown, item: Skill) => actions(item) },
          ]}
          renderCard={(item) => <ResourceCard icon={<FileArchive size={20} />} title={item.name} meta={`${item.owner_id === userId ? "我的" : "他人公开"} · ${item.category || "未分组"}`} description={item.description} tags={tags(item)} actions={actions(item)} />}
        />
      </section>
      <Modal title="导入 Skill 文件包" open={uploadOpen} onCancel={() => !busy && setUploadOpen(false)} footer={null}>
        <p>上传符合标准 <code>SKILL.md</code> 格式的 ZIP（不超过 32 MiB，可含 <code>references/</code>、<code>scripts/</code> 与 <code>assets/</code>），校验通过后直接发布为不可变 v1。</p>
        {formError && <Alert type="error" showIcon message={formError} style={{ marginBottom: 12 }} />}
        <label className="resource-field">
          <span>分组（可选）</span>
          <Input aria-label="Skill 分组" maxLength={64} placeholder="例如：合同审查" value={importCategory} onChange={(event) => setImportCategory(event.target.value)} disabled={busy} />
        </label>
        <label className="resource-field">
          <span>可见性</span>
          <Select aria-label="Skill 可见性" value={importVisibility} onChange={setImportVisibility} disabled={busy} options={[{ value: "private", label: "私有" }, { value: "public", label: "公开" }]} />
        </label>
        <label className="resource-field">
          <span>发布后启用</span>
          <Switch aria-label="发布后启用" checked={importEnabled} onChange={setImportEnabled} disabled={busy} />
        </label>
        <Upload
          accept=".zip"
          showUploadList={false}
          disabled={busy}
          beforeUpload={(file) => {
            if (file.size > 32 * 1024 * 1024) { setFormError("ZIP 不可超过 32 MiB"); return false; }
            setBusy(true);
            setFormError("");
            void importSkillPackage(file, { category: importCategory, visibility: importVisibility, enabled: importEnabled })
              .then((created) => {
                if (created.warnings?.length) message.warning(`已发布 v1，注意：${created.warnings[0]}`);
                else message.success(`Skill ${created.name} v1 已发布`);
                setUploadOpen(false);
                openDetail(created.id);
              })
              .catch((failure) => setFormError(failure instanceof Error ? failure.message : "导入失败"))
              .finally(() => setBusy(false));
            return false;
          }}
        >
          <Button type="primary" loading={busy} icon={<UploadIcon size={16} />}>选择 ZIP 并发布</Button>
        </Upload>
      </Modal>
    </div>
  );
}
