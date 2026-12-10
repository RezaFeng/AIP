import { memo, useRef } from "react";
import { App as AntApp, Button, Checkbox, Tag, Tooltip } from "antd";
import { Paperclip, SendHorizontal, Square, X } from "lucide-react";
import type { UploadedArtifact } from "@/lib/api";
import { formatMiB, useRuntimeLimits } from "@/lib/runtime-limits";
import ConversationInput from "@/components/ConversationInput";
import SkillMountPicker from "@/components/SkillMountPicker";

export type ComposerAttachment = UploadedArtifact & {
  includedInContext: boolean;
  supportsContext: boolean;
};

export type ChatComposerProps = {
  value: string;
  disabled: boolean;
  sending: boolean;
  running: boolean;
  cancelling: boolean;
  uploading: boolean;
  attachments: ComposerAttachment[];
  selectedSkillIds: number[];
  requireMcpApproval: boolean;
  showMcpApprovalOption: boolean;
  placeholder?: string;
  onChange: (value: string) => void;
  onSend: () => void;
  onCancel: () => void;
  onUploadFile: (file: File) => void;
  onRemoveAttachment: (id: string) => void;
  onToggleAttachmentContext: (id: string, checked: boolean) => void;
  onSelectedSkillsChange: (ids: number[]) => void;
  onRequireMcpApprovalChange: (checked: boolean) => void;
};

const ChatComposer = memo(function ChatComposer({
  value,
  disabled,
  sending,
  running,
  cancelling,
  uploading,
  attachments,
  selectedSkillIds,
  requireMcpApproval,
  showMcpApprovalOption,
  placeholder,
  onChange,
  onSend,
  onCancel,
  onUploadFile,
  onRemoveAttachment,
  onToggleAttachmentContext,
  onSelectedSkillsChange,
  onRequireMcpApprovalChange,
}: ChatComposerProps) {
  const { message } = AntApp.useApp();
  const { limits } = useRuntimeLimits();
  const fileInputRef = useRef<HTMLInputElement | null>(null);
  const maxFiles = limits?.max_files ?? 5;
  const maxBytes = limits?.upload_max_bytes;
  const canSend = !disabled && !sending && !running && !uploading && value.trim().length > 0;

  return (
    <div className="sessions-composer">
      <div className="sessions-composer-inner">
        <div className="sessions-composer-box">
          {attachments.length > 0 && (
            <div className="sessions-attachments" aria-label="待发送附件">
              {attachments.map((item) => (
                <Tag
                  key={item.id}
                  closable
                  closeIcon={<X size={12} />}
                  onClose={(event) => {
                    event.preventDefault();
                    onRemoveAttachment(item.id);
                  }}
                >
                  <span>{item.filename}</span>
                  {item.supportsContext && (
                    <Checkbox
                      checked={item.includedInContext}
                      disabled={disabled}
                      onChange={(event) => onToggleAttachmentContext(item.id, event.target.checked)}
                    >
                      供模型读取
                    </Checkbox>
                  )}
                </Tag>
              ))}
            </div>
          )}

          <ConversationInput
            aria-label="消息内容"
            variant="borderless"
            autoSize={{ minRows: 2, maxRows: 6 }}
            value={value}
            disabled={disabled}
            canSubmit={canSend}
            placeholder={placeholder ?? "输入消息，Enter 发送，Shift + Enter 换行…"}
            onChange={(event) => onChange(event.target.value)}
            onSubmit={onSend}
          />

          <div className="sessions-composer-bar">
            <div className="sessions-composer-tools">
              <input
                ref={fileInputRef}
                type="file"
                accept=".txt,.md,.pdf,.docx,.xlsx,.pptx,.png,.jpg,.jpeg"
                hidden
                onChange={(event) => {
                  const file = event.target.files?.[0];
                  event.target.value = "";
                  if (!file) return;
                  if (attachments.length >= maxFiles) {
                    message.warning(`本轮最多附加 ${maxFiles} 个文件`);
                    return;
                  }
                  if (maxBytes && file.size > maxBytes) {
                    message.error(`每个文件最多 ${formatMiB(maxBytes)}`);
                    return;
                  }
                  onUploadFile(file);
                }}
              />
              <Tooltip
                title={
                  maxBytes
                    ? `上传附件 · 最多 ${maxFiles} 个 · 每个 ${formatMiB(maxBytes)}`
                    : `上传附件（最多 ${maxFiles} 个）`
                }
              >
                <Button
                  size="small"
                  icon={<Paperclip size={14} />}
                  loading={uploading}
                  disabled={disabled || attachments.length >= maxFiles}
                  onClick={() => fileInputRef.current?.click()}
                >
                  附件
                </Button>
              </Tooltip>
              <SkillMountPicker
                value={selectedSkillIds}
                onChange={onSelectedSkillsChange}
                disabled={disabled}
              />
              {showMcpApprovalOption && (
                <Checkbox
                  checked={requireMcpApproval}
                  disabled={disabled}
                  onChange={(event) => onRequireMcpApprovalChange(event.target.checked)}
                >
                  本轮 MCP 需审批
                </Checkbox>
              )}
            </div>

            <div className="sessions-composer-actions">
              <span className="sessions-composer-hint">Enter 发送 · Shift + Enter 换行</span>
              {running ? (
                <Button danger size="middle" icon={<Square size={14} />} loading={cancelling} onClick={onCancel}>
                  停止
                </Button>
              ) : (
                <Button
                  type="primary"
                  size="middle"
                  icon={<SendHorizontal size={15} />}
                  loading={sending}
                  disabled={!canSend}
                  onClick={onSend}
                >
                  发送
                </Button>
              )}
            </div>
          </div>
        </div>
      </div>
    </div>
  );
});

export default ChatComposer;
