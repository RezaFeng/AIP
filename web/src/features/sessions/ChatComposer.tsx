import { memo, useRef } from "react";
import { Button, Checkbox, Select, Space, Tag, Tooltip } from "antd";
import { BookOpen, Paperclip, Send, Square, X } from "lucide-react";
import type { Skill, UploadedArtifact } from "@/lib/api";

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
  skills: Skill[];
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
  skills,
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
  const fileInputRef = useRef<HTMLInputElement | null>(null);
  const canSend = !disabled && !sending && !running && value.trim().length > 0;

  return (
    <div className="sessions-composer">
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
                  onChange={(event) => onToggleAttachmentContext(item.id, event.target.checked)}
                  style={{ marginInlineStart: 6 }}
                >
                  上下文
                </Checkbox>
              )}
            </Tag>
          ))}
        </div>
      )}
      <textarea
        className="sessions-textarea"
        rows={3}
        value={value}
        disabled={disabled}
        placeholder={placeholder ?? "输入消息，Enter 发送，Shift + Enter 换行…"}
        onChange={(event) => onChange(event.target.value)}
        onKeyDown={(event) => {
          if (event.key === "Enter" && !event.shiftKey && !event.nativeEvent.isComposing) {
            event.preventDefault();
            if (canSend) onSend();
          }
        }}
      />
      <div className="sessions-composer-bar">
        <Space wrap size={8}>
          <input
            ref={fileInputRef}
            type="file"
            hidden
            onChange={(event) => {
              const file = event.target.files?.[0];
              if (file) onUploadFile(file);
              event.target.value = "";
            }}
          />
          <Tooltip title="上传附件（最多 5 个）">
            <Button
              size="small"
              icon={<Paperclip size={14} />}
              loading={uploading}
              disabled={disabled || attachments.length >= 5}
              onClick={() => fileInputRef.current?.click()}
            >
              附件
            </Button>
          </Tooltip>
          {skills.length > 0 && (
            <Select
              size="small"
              mode="multiple"
              maxTagCount="responsive"
              placeholder="挂载临时 Skill"
              suffixIcon={<BookOpen size={13} />}
              value={selectedSkillIds}
              disabled={disabled}
              style={{ minWidth: 150, maxWidth: 260 }}
              options={skills
                .filter((item) => item.enabled && item.current_version > 0)
                .map((item) => ({ value: item.id, label: item.name }))}
              onChange={onSelectedSkillsChange}
            />
          )}
          {showMcpApprovalOption && (
            <Checkbox
              checked={requireMcpApproval}
              disabled={disabled}
              onChange={(event) => onRequireMcpApprovalChange(event.target.checked)}
            >
              本轮所有 MCP 调用需审批
            </Checkbox>
          )}
        </Space>
        <div className="sessions-composer-actions">
          {running ? (
            <Button danger icon={<Square size={14} />} loading={cancelling} onClick={onCancel}>
              停止
            </Button>
          ) : (
            <Button type="primary" icon={<Send size={14} />} loading={sending} disabled={!canSend} onClick={onSend}>
              发送
            </Button>
          )}
        </div>
      </div>
    </div>
  );
});

export default ChatComposer;
