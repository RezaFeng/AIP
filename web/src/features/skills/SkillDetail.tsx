import { useCallback, useEffect, useMemo, useRef, useState } from "react";
import { App as AntApp, Alert, Button, Empty, Grid, Input, Modal, Popconfirm, Select, Space, Spin, Switch, Tabs, Tag, Tree, Typography } from "antd";
import type { DataNode } from "antd/es/tree";
import { ArrowLeft, Download, File, Folder, RefreshCw, RotateCcw, Save, Upload as UploadIcon } from "lucide-react";
import { useLocation, useNavigate, useParams } from "react-router-dom";
import {
  downloadSkill,
  downloadSkillFile,
  getSkillDetail,
  previewSkillFile,
  readSkillFile,
  updateSkill,
  uploadSkillVersion,
  type ArtifactPreview,
  type SkillDetailData,
  type SkillFile,
} from "@/lib/api";
import { PageHeader } from "@/components/ResourcePage";
import { CopyButton, MessageContent } from "@/components/MessageContent";
import { PreviewContent } from "@/components/ArtifactPreview";
import { resourceDirectoryHref, usePageLocation } from "@/layout/page-location";
import "@/styles/skill-workspace.css";

const errorText = (failure: unknown) => failure instanceof Error ? failure.message : "操作失败，请重试";

function treeOf(files: SkillFile[]): DataNode[] {
  const root: DataNode[] = [];
  for (const file of files) {
    let nodes = root;
    let prefix = "";
    const parts = file.path.split("/");
    parts.forEach((part, index) => {
      prefix += (prefix ? "/" : "") + part;
      let node = nodes.find((item) => item.key === prefix);
      if (!node) {
        const leaf = index === parts.length - 1;
        node = {
          key: prefix,
          title: <span title={prefix}>{part}</span>,
          isLeaf: leaf,
          selectable: leaf,
          icon: leaf ? <File size={15} /> : <Folder size={15} />,
          ...(leaf ? {} : { children: [] }),
        };
        nodes.push(node);
      }
      if (node.children) nodes = node.children;
    });
  }
  return root;
}

export default function SkillDetail() {
  const { skillId } = useParams();
  return <SkillInspector key={skillId} id={Number(skillId)} />;
}

function SkillInspector({ id }: { id: number }) {
  const { message } = AntApp.useApp();
  const screens = Grid.useBreakpoint();
  const navigate = useNavigate();
  const { state } = useLocation();
  const directoryHref = resourceDirectoryHref("/skills", state);

  const [detail, setDetail] = useState<SkillDetailData | null>(null);
  const [loading, setLoading] = useState(true);
  const [busy, setBusy] = useState(false);
  const [error, setError] = useState("");
  const [tab, setTab] = useState("files");
  const [version, setVersion] = useState<number | undefined>();
  const [path, setPath] = useState("SKILL.md");
  const [source, setSource] = useState("");
  const [imageUrl, setImageUrl] = useState("");
  const [fileLoading, setFileLoading] = useState(false);
  const [fileError, setFileError] = useState("");
  const [preview, setPreview] = useState<ArtifactPreview | null>(null);
  const [category, setCategory] = useState("");
  const [visibility, setVisibility] = useState<"private" | "public">("private");
  const [enabled, setEnabled] = useState(true);
  const [compare, setCompare] = useState<{ version: number; left: string; right: string } | null>(null);
  const zipInput = useRef<HTMLInputElement>(null);

  const reload = useCallback(async () => {
    setLoading(true);
    setError("");
    try {
      const data = await getSkillDetail(id);
      setDetail(data);
      setCategory(data.skill.category ?? "");
      setVisibility(data.skill.visibility);
      setEnabled(data.skill.enabled);
      setVersion((current) => (current && data.versions.some((v) => v.version === current) ? current : data.skill.current_version));
    } catch (failure) {
      setError(errorText(failure));
    } finally {
      setLoading(false);
    }
  }, [id]);

  useEffect(() => { void reload(); }, [reload]);
  usePageLocation({ title: detail?.skill.id === id && !error ? detail.skill.name : undefined });

  const activeVersionNum = version ?? detail?.skill.current_version;
  const activeVersion = useMemo(
    () => detail?.versions.find((item) => item.version === activeVersionNum) ?? detail?.versions[0],
    [detail, activeVersionNum],
  );
  const files = useMemo(
    () => [...(activeVersion?.manifest ?? [])].sort((a, b) => a.path.localeCompare(b.path)),
    [activeVersion],
  );
  const selected = files.find((item) => item.path === path) ?? files[0];
  const selectedPath = selected?.path ?? "SKILL.md";
  const isText = Boolean(selected?.is_text);

  useEffect(() => {
    if (selected && selected.path !== path) setPath(selected.path);
  }, [selected, path]);

  useEffect(() => {
    let active = true;
    let image = "";
    setImageUrl("");
    setFileError("");
    setPreview(null);
    setSource("");
    if (!selected || !activeVersionNum) {
      setFileLoading(false);
      return;
    }
    setFileLoading(true);
    const task = /^image\/(png|jpeg)$/.test(selected.media_type || "")
      ? readSkillFile(id, selected.path, activeVersionNum).then((blob) => {
          if (active) {
            image = URL.createObjectURL(blob);
            setImageUrl(image);
          }
        })
      : isText
        ? readSkillFile(id, selected.path, activeVersionNum).then((blob) => blob.text()).then((text) => {
            if (active) setSource(text);
          })
        : previewSkillFile(id, selected.path, activeVersionNum).then((result) => {
            if (active) setPreview(result);
          });
    void task
      .catch((failure) => { if (active) setFileError(errorText(failure)); })
      .finally(() => { if (active) setFileLoading(false); });
    return () => {
      active = false;
      if (image) URL.revokeObjectURL(image);
    };
  }, [id, selected?.path, selected?.sha256, selected?.media_type, activeVersionNum, isText]);

  async function perform(action: () => Promise<void>) {
    if (busy) return;
    setBusy(true);
    setError("");
    try { await action(); } catch (failure) { setError(errorText(failure)); } finally { setBusy(false); }
  }

  if (loading && !detail) return <div className="skill-workspace-loading"><Spin tip="加载 Skill 详情" /></div>;
  if (!detail) return <Alert type="error" showIcon message={error || "Skill 不存在"} action={<Button onClick={() => void reload()}>重试</Button>} />;

  const readonly = detail.readonly;
  const settingsChanged = category !== (detail.skill.category ?? "") || visibility !== detail.skill.visibility || enabled !== detail.skill.enabled;
  const sections = [
    { value: "files", label: "包内文件" },
    { value: "governance", label: "元数据与治理" },
    { value: "versions", label: "版本历史" },
  ];

  return (
    <div className="skill-workspace resource-page">
      <PageHeader
        title={detail.skill.name}
        description={detail.skill.description}
        actions={
          <>
            <Button icon={<ArrowLeft size={16} />} onClick={() => navigate(directoryHref)}>Skill 列表</Button>
            <Button disabled={busy} icon={<RefreshCw size={16} />} onClick={() => void reload()}>刷新</Button>
            <Button disabled={busy} icon={<Download size={16} />} onClick={() => void perform(async () => { await downloadSkill(id, activeVersionNum); })}>导出 ZIP</Button>
            {!readonly && (
              <Button type="primary" disabled={busy} icon={<UploadIcon size={16} />} onClick={() => zipInput.current?.click()}>上传新版 ZIP</Button>
            )}
          </>
        }
      />
      <input
        hidden
        ref={zipInput}
        type="file"
        accept=".zip"
        onChange={(event) => {
          const file = event.target.files?.[0];
          event.target.value = "";
          if (!file) return;
          if (file.size > 32 * 1024 * 1024) { setError("ZIP 不可超过 32 MiB"); return; }
          void perform(async () => {
            const published = await uploadSkillVersion(id, file);
            if (published.warnings?.length) message.warning(`已发布 v${published.current_version}，注意：${published.warnings[0]}`);
            else message.success(`已发布不可变新版本 v${published.current_version}`);
            setVersion(published.current_version);
            setPath("SKILL.md");
            await reload();
          });
        }}
      />
      <div className="skill-workspace-status">
        <Space wrap>
          <Tag color="blue">当前生效 v{detail.skill.current_version}</Tag>
          <Tag>{detail.skill.visibility === "public" ? "公开" : "私有"}</Tag>
          <Tag color={detail.skill.enabled ? "success" : "default"}>{detail.skill.enabled ? "已启用" : "已停用"}</Tag>
          {activeVersion?.has_scripts && <Tag color="purple">含包内脚本</Tag>}
          <span>{files.length} 个文件 · {((activeVersion?.total_bytes ?? 0) / 1024).toFixed(1)} KiB</span>
        </Space>
        <Select
          aria-label="查看版本"
          value={activeVersionNum}
          disabled={busy}
          onChange={(nextVersion) => { setVersion(Number(nextVersion)); setPath("SKILL.md"); }}
          options={detail.versions.map((item) => ({
            value: item.version,
            label: item.version === detail.skill.current_version ? `v${item.version}（当前生效）` : `v${item.version}`,
          }))}
        />
      </div>
      {error && <Alert type="error" message={error} showIcon closable onClose={() => setError("")} />}
      <Tabs
        activeKey={tab}
        onChange={setTab}
        renderTabBar={!screens.md ? () => <div className="skill-mobile-sections"><Select aria-label="Skill 详情栏目" value={tab} options={sections} onChange={setTab} /></div> : undefined}
        items={[
          {
            key: "files",
            label: "包内文件",
            children: (
              <div className="skill-file-workbench">
                <aside className="skill-file-tree" aria-label="Skill 文件树">
                  <h2>文件 <small>{files.length}</small></h2>
                  <div className="skill-tree-scroll">
                    <Tree
                      showIcon
                      blockNode
                      defaultExpandAll
                      key={`${activeVersionNum}-${files.length}`}
                      selectedKeys={[selectedPath]}
                      treeData={treeOf(files)}
                      onSelect={(keys) => { if (keys.length) setPath(String(keys[0])); }}
                    />
                  </div>
                </aside>
                <section className="skill-file-editor" aria-label="文件只读预览">
                  <div className="skill-editor-header">
                    <Typography.Text code ellipsis title={selectedPath}>{selectedPath}</Typography.Text>
                    <Space wrap>
                      {isText && <CopyButton text={source} label="复制文件内容" />}
                      <Button
                        size="small"
                        aria-label="下载当前文件"
                        icon={<Download size={15} />}
                        disabled={!selected || busy}
                        onClick={() => void perform(async () => { await downloadSkillFile(id, selectedPath, activeVersionNum); })}
                      />
                    </Space>
                  </div>
                  {fileLoading
                    ? <div className="skill-workspace-loading"><Spin /></div>
                    : fileError
                      ? <Alert type="info" showIcon message={fileError} description="可使用下载按钮查看原件。" />
                      : imageUrl
                        ? <div className="skill-file-preview"><img className="skill-image-preview" src={imageUrl} alt={selectedPath} /></div>
                        : isText
                          ? <div className="skill-file-preview">{/\.md$/i.test(selectedPath) ? <MessageContent text={source} /> : <pre>{source}</pre>}</div>
                          : preview
                            ? <div className="skill-file-preview">{preview.notice && <Alert type="info" message={preview.notice} />}{preview.truncated && <Tag color="orange">内容已截断</Tag>}<PreviewContent preview={preview} /></div>
                            : <Empty description="选择一个文件以查看内容" />}
                </section>
              </div>
            ),
          },
          {
            key: "governance",
            label: "元数据与治理",
            children: (
              <section className="skill-workspace-panel">
                <h2>元信息与可见性治理</h2>
                <label className="resource-field">
                  <span>分组</span>
                  <Input aria-label="Skill 分组" disabled={readonly || busy} value={category} maxLength={64} onChange={(event) => setCategory(event.target.value)} />
                </label>
                <label className="resource-field">
                  <span>可见性</span>
                  <Select aria-label="Skill 可见性" disabled={readonly || busy} value={visibility} options={[{ value: "private", label: "私有" }, { value: "public", label: "公开" }]} onChange={setVisibility} />
                </label>
                <label className="resource-field">
                  <span>启用状态</span>
                  <Switch aria-label="启用状态" disabled={readonly || busy} checked={enabled} onChange={setEnabled} />
                </label>
                {!readonly && (
                  <Button
                    type="primary"
                    icon={<Save size={15} />}
                    disabled={!settingsChanged || busy}
                    onClick={() => void perform(async () => {
                      await updateSkill(id, { category: category.trim() || null, visibility, enabled }, detail.skill.version);
                      await reload();
                      message.success("元数据设置已更新");
                    })}
                  >
                    保存设置
                  </Button>
                )}
                {activeVersion?.allowed_tools?.length ? (
                  <div className="skill-contracts">
                    <div>{activeVersion.allowed_tools.map((name) => <Tag key={name} color="geekblue">allowed-tools：{name}</Tag>)}</div>
                  </div>
                ) : null}
                <Alert
                  type="info"
                  showIcon
                  message="不可变包仓库模式"
                  description="Skill 包内容在本地编写并经 ZIP 导入发布，每次上传新 ZIP 生成独立不可变版本；已有 Agent 绑定的历史版本不会漂移，停用或转私有立即对所有运行生效。"
                />
              </section>
            ),
          },
          {
            key: "versions",
            label: "版本历史",
            children: (
              <section className="skill-workspace-panel">
                {detail.versions.length ? detail.versions.map((item) => (
                  <div className="skill-version-row" key={item.version}>
                    <div>
                      <strong>v{item.version}</strong>
                      {item.version === detail.skill.current_version && <Tag color="blue">当前生效</Tag>}
                      {item.has_scripts && <Tag color="purple">含脚本</Tag>}
                      <p>{item.create_time || "—"} · {item.file_count} 个文件 · {(item.total_bytes / 1024).toFixed(1)} KiB</p>
                      <Typography.Text code copyable>{item.content_hash}</Typography.Text>
                    </div>
                    <Space wrap>
                      <Button disabled={busy} onClick={() => { setVersion(item.version); setPath("SKILL.md"); setTab("files"); }}>查看文件</Button>
                      <Button disabled={busy} icon={<Download size={15} />} onClick={() => void perform(async () => { await downloadSkill(id, item.version); })}>导出 ZIP</Button>
                      {item.version !== detail.skill.current_version && (
                        <>
                          <Button disabled={busy} onClick={() => void perform(async () => {
                            const [leftBlob, rightBlob] = await Promise.all([
                              readSkillFile(id, "SKILL.md", item.version),
                              readSkillFile(id, "SKILL.md", detail.skill.current_version),
                            ]);
                            setCompare({ version: item.version, left: await leftBlob.text(), right: await rightBlob.text() });
                          })}>对比当前版</Button>
                          {!readonly && (
                            <Popconfirm
                              title={`将 v${item.version} 设为当前生效版本？`}
                              description="仅切换当前生效指针（O(1) 无文件复制），新绑定与动态检索将使用该版本。"
                              onConfirm={() => void perform(async () => {
                                await updateSkill(id, { current_version: item.version }, detail.skill.version);
                                setVersion(item.version);
                                await reload();
                                message.success(`已切换当前生效版本为 v${item.version}`);
                              })}
                            >
                              <Button disabled={busy} icon={<RotateCcw size={15} />}>设为当前版本</Button>
                            </Popconfirm>
                          )}
                        </>
                      )}
                    </Space>
                  </div>
                )) : <Empty description="暂无版本记录" />}
              </section>
            ),
          },
        ]}
      />
      <Modal title={`SKILL.md 对比 · v${compare?.version} vs v${detail.skill.current_version}`} open={!!compare} onCancel={() => setCompare(null)} footer={null} width="min(1100px, calc(100vw - 24px))">
        <div className="skill-version-compare">
          <section><h4>历史版本 v{compare?.version}</h4><pre>{compare?.left}</pre></section>
          <section><h4>当前生效版本 v{detail.skill.current_version}</h4><pre>{compare?.right}</pre></section>
        </div>
      </Modal>
    </div>
  );
}
