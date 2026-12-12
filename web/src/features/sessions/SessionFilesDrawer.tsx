import { lazy, Suspense, useRef, useState } from "react";
import { App as AntApp, Button, Drawer, Empty, Tag, Tooltip } from "antd";
import { Download, Eye, FileText, FolderOpen, X } from "lucide-react";
import { downloadArtifact, type SessionFile } from "@/lib/api";
import { fileSizeLabel, serverTime } from "@/lib/chat-format";

const ArtifactPreview = lazy(() => import("@/components/ArtifactPreview"));

export type SessionFilesDrawerProps = {
  open: boolean;
  files: SessionFile[];
  onClose: () => void;
  onOpenSubagentThread?: (threadId: string) => void;
};

function formatFileTime(value?: string | null): string | null {
  if (!value) return null;
  const ts = serverTime(value);
  if (!Number.isFinite(ts)) return null;
  return new Date(ts).toLocaleString("zh-CN", {
    month: "2-digit",
    day: "2-digit",
    hour: "2-digit",
    minute: "2-digit",
  });
}

function SessionFileRow({
  file,
  onOpenSubagentThread,
}: {
  file: SessionFile;
  onOpenSubagentThread?: (threadId: string) => void;
}) {
  const { message } = AntApp.useApp();
  const [previewOpen, setPreviewOpen] = useState(false);
  const [downloading, setDownloading] = useState(false);
  const inFlight = useRef(false);
  const isGenerated = file.source === "generated";
  const timeLabel = formatFileTime(file.created_at);

  async function handleDownload() {
    if (inFlight.current || !file.available) return;
    inFlight.current = true;
    setDownloading(true);
    try {
      await downloadArtifact(file.artifact_id, file.filename);
    } catch (failure) {
      message.error(failure instanceof Error ? failure.message : "下载失败，请重试");
    } finally {
      inFlight.current = false;
      setDownloading(false);
    }
  }

  return (
    <div className="session-file-drawer-row">
      <FileText size={18} className="session-file-drawer-icon" aria-hidden="true" />
      <div className="session-file-drawer-info">
        <div className="session-file-drawer-name-line">
          <span className="session-file-drawer-name" title={file.filename}>
            {file.filename}
          </span>
          {file.version_count > 1 && (
            <Tag color="blue" style={{ marginInlineEnd: 0 }}>
              共 {file.version_count} 版 · 最新
            </Tag>
          )}
        </div>
        <div className="session-file-drawer-meta">
          <span>{fileSizeLabel(file.byte_size)}</span>
          {file.producer_name && <span>· {file.producer_name}</span>}
          {timeLabel && <span>· {timeLabel}</span>}
          {file.producer_thread_id && onOpenSubagentThread && (
            <button
              type="button"
              className="session-file-drawer-link"
              onClick={() => onOpenSubagentThread(file.producer_thread_id!)}
            >
              查看来源对话
            </button>
          )}
        </div>
      </div>
      <div className="session-file-actions">
        {isGenerated && (
          <Tooltip title="预览">
            <Button
              type="text"
              size="small"
              icon={<Eye size={15} />}
              aria-label={`预览 ${file.filename}`}
              disabled={!file.available}
              onClick={() => setPreviewOpen(true)}
            />
          </Tooltip>
        )}
        <Tooltip title={`下载 ${file.filename}`}>
          <Button
            type="text"
            size="small"
            icon={<Download size={15} />}
            aria-label={`下载 ${file.filename}`}
            disabled={!file.available}
            loading={downloading}
            onClick={() => void handleDownload()}
          />
        </Tooltip>
      </div>
      {previewOpen && (
        <Suspense fallback={null}>
          <ArtifactPreview
            file={{
              artifact_id: file.artifact_id,
              filename: file.filename,
              byte_size: file.byte_size,
              available: file.available,
            }}
            onClose={() => setPreviewOpen(false)}
            onDownload={() => void handleDownload()}
            downloading={downloading}
          />
        </Suspense>
      )}
    </div>
  );
}

export default function SessionFilesDrawer({
  open,
  files,
  onClose,
  onOpenSubagentThread,
}: SessionFilesDrawerProps) {
  const deliverables = files.filter((item) => item.source === "generated");
  const uploads = files.filter((item) => item.source === "upload");

  return (
    <Drawer
      open={open}
      onClose={onClose}
      placement="right"
      width="min(520px, 92vw)"
      closable={false}
      styles={{ body: { padding: 0, display: "flex", flexDirection: "column", height: "100%" } }}
    >
      <div className="session-files-drawer" aria-label="本会话文件总览">
        <header className="session-files-drawer-header">
          <div className="session-files-drawer-title">
            <FolderOpen size={16} aria-hidden="true" />
            <strong>会话文件</strong>
            <Tag style={{ marginInlineEnd: 0 }}>{files.length}</Tag>
          </div>
          <Button
            type="text"
            size="small"
            icon={<X size={16} />}
            aria-label="关闭会话文件面板"
            onClick={onClose}
          />
        </header>

        <div className="session-files-drawer-body">
          {files.length === 0 ? (
            <Empty image={Empty.PRESENTED_IMAGE_SIMPLE} description="本会话暂无交付产物或上传附件" />
          ) : (
            <>
              {deliverables.length > 0 && (
                <section className="session-files-drawer-section">
                  <h3>正式交付物（{deliverables.length}）</h3>
                  <div className="session-files-drawer-list">
                    {deliverables.map((file) => (
                      <SessionFileRow
                        key={file.artifact_id}
                        file={file}
                        onOpenSubagentThread={(threadId) => {
                          onClose();
                          onOpenSubagentThread?.(threadId);
                        }}
                      />
                    ))}
                  </div>
                </section>
              )}

              {uploads.length > 0 && (
                <section className="session-files-drawer-section">
                  <h3>上传附件（{uploads.length}）</h3>
                  <div className="session-files-drawer-list">
                    {uploads.map((file) => (
                      <SessionFileRow key={file.artifact_id} file={file} />
                    ))}
                  </div>
                </section>
              )}
            </>
          )}
        </div>
      </div>
    </Drawer>
  );
}
