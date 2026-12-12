import { memo, useMemo, useRef, useState, type KeyboardEvent } from "react";
import { App as AntApp, Button, Checkbox, Tag, Tooltip } from "antd";
import type { TextAreaRef } from "antd/es/input/TextArea";
import { AtSign, Bot, Paperclip, SendHorizontal, Square, X } from "lucide-react";
import type { ChatAgentOption, UploadedArtifact } from "@/lib/api";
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
  canSendWhileRunning?: boolean;
  cancelling: boolean;
  uploading: boolean;
  attachments: ComposerAttachment[];
  agents: ChatAgentOption[];
  mentionedAgents: ChatAgentOption[];
  selectedSkillIds: number[];
  requireMcpApproval: boolean;
  placeholder?: string;
  onChange: (value: string) => void;
  onAddMention: (agent: ChatAgentOption) => void;
  onRemoveMention: (agentId: number) => void;
  onSend: () => void;
  onCancel: () => void;
  onUploadFile: (file: File) => void;
  onRemoveAttachment: (id: string) => void;
  onToggleAttachmentContext: (id: string, checked: boolean) => void;
  onSelectedSkillsChange: (ids: number[]) => void;
  onRequireMcpApprovalChange: (checked: boolean) => void;
};

type MentionTrigger = {
  start: number;
  end: number;
  query: string;
};

function detectMentionTrigger(text: string, cursor: number): MentionTrigger | null {
  const before = text.slice(0, cursor);
  const match = /(?:^|\s)@([^\s@]*)$/.exec(before);
  if (!match) return null;
  const query = match[1] ?? "";
  const atIndex = cursor - query.length - 1;
  if (atIndex < 0 || text[atIndex] !== "@") return null;
  return { start: atIndex, end: cursor, query };
}

const ChatComposer = memo(function ChatComposer({
  value,
  disabled,
  sending,
  running,
  canSendWhileRunning = false,
  cancelling,
  uploading,
  attachments,
  agents,
  mentionedAgents,
  selectedSkillIds,
  requireMcpApproval,
  placeholder,
  onChange,
  onAddMention,
  onRemoveMention,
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
  const inputRef = useRef<TextAreaRef | null>(null);

  const [trigger, setTrigger] = useState<MentionTrigger | null>(null);
  const [manualOpen, setManualOpen] = useState(false);
  const [highlightIndex, setHighlightIndex] = useState(0);

  const maxFiles = limits?.max_files ?? 5;
  const maxBytes = limits?.upload_max_bytes;
  const canSend = !disabled && !sending && (!running || canSendWhileRunning) && !uploading && value.trim().length > 0;

  const popoverOpen = !disabled && (trigger !== null || manualOpen);
  const mentionQuery = (trigger?.query ?? "").trim().toLowerCase();

  const filteredAgents = useMemo(() => {
    const enabled = agents.filter((item) => item.enabled);
    if (!mentionQuery) return enabled;
    return enabled.filter(
      (item) =>
        item.name.toLowerCase().includes(mentionQuery)
        || (item.description ?? "").toLowerCase().includes(mentionQuery),
    );
  }, [agents, mentionQuery]);

  const safeHighlight = filteredAgents.length > 0 ? Math.min(highlightIndex, filteredAgents.length - 1) : 0;

  function selectMention(agent: ChatAgentOption) {
    if (!agent.selectable) return;
    if (mentionedAgents.length >= 8 && !mentionedAgents.some((item) => item.id === agent.id)) {
      message.warning("单轮最多 @ 指定 8 个专职智能体");
      return;
    }
    const token = `@${agent.name} `;
    let nextValue: string;
    let nextCaret: number;
    if (trigger) {
      nextValue = `${value.slice(0, trigger.start)}${token}${value.slice(trigger.end)}`;
      nextCaret = trigger.start + token.length;
    } else if (value.includes(`@${agent.name}`)) {
      nextValue = value;
      nextCaret = value.length;
    } else {
      const prefix = value && !/\s$/.test(value) ? `${value} ` : value;
      nextValue = `${prefix}${token}`;
      nextCaret = nextValue.length;
    }
    onAddMention(agent);
    onChange(nextValue);
    setTrigger(null);
    setManualOpen(false);
    setHighlightIndex(0);
    window.requestAnimationFrame(() => {
      const textarea = inputRef.current?.resizableTextArea?.textArea;
      if (textarea) {
        textarea.focus();
        textarea.setSelectionRange(nextCaret, nextCaret);
      }
    });
  }

  function handleBeforeKeyDown(event: KeyboardEvent<HTMLTextAreaElement>): boolean | void {
    if (!popoverOpen) return false;
    if (event.key === "Escape") {
      event.preventDefault();
      setTrigger(null);
      setManualOpen(false);
      return true;
    }
    if (filteredAgents.length === 0) return false;
    if (event.key === "ArrowDown") {
      event.preventDefault();
      setHighlightIndex((prev) => (prev + 1) % filteredAgents.length);
      return true;
    }
    if (event.key === "ArrowUp") {
      event.preventDefault();
      setHighlightIndex((prev) => (prev - 1 + filteredAgents.length) % filteredAgents.length);
      return true;
    }
    if ((event.key === "Enter" || event.key === "Tab") && !event.shiftKey && !event.nativeEvent.isComposing) {
      const chosen = filteredAgents[safeHighlight];
      if (chosen?.selectable) {
        event.preventDefault();
        selectMention(chosen);
        return true;
      }
    }
    return false;
  }

  return (
    <div className="sessions-composer">
      <div className="sessions-composer-inner">
        {popoverOpen && (
          <div className="sessions-mention-popover" role="listbox" aria-label="选择要 @ 指定的专职智能体">
            <div className="sessions-mention-header">
              <span>指定专职智能体执行（可多选）</span>
              <button
                type="button"
                className="sessions-mention-close"
                aria-label="关闭智能体选择列表"
                onClick={() => {
                  setTrigger(null);
                  setManualOpen(false);
                }}
              >
                <X size={14} />
              </button>
            </div>
            {filteredAgents.length === 0 ? (
              <div className="sessions-mention-empty">
                {agents.length === 0 ? "暂无可指定的专职智能体，可在「Agent」页创建" : "未找到匹配的专职智能体"}
              </div>
            ) : (
              <ul className="sessions-mention-list">
                {filteredAgents.map((agent, idx) => {
                  const isSelected = mentionedAgents.some((item) => item.id === agent.id);
                  const isActive = idx === safeHighlight;
                  return (
                    <li key={agent.id}>
                      <button
                        type="button"
                        role="option"
                        aria-selected={isSelected}
                        disabled={!agent.selectable}
                        className={`sessions-mention-item${isActive ? " is-highlighted" : ""}${isSelected ? " is-chosen" : ""}`}
                        onMouseDown={(event) => {
                          event.preventDefault();
                          selectMention(agent);
                        }}
                        onMouseEnter={() => setHighlightIndex(idx)}
                      >
                        <Bot size={15} className="sessions-mention-icon" aria-hidden />
                        <span className="sessions-mention-info">
                          <strong>{agent.name}</strong>
                          <small>{agent.selectable ? (agent.description || "专职智能体") : (agent.notice || "默认模型当前不可用")}</small>
                        </span>
                        {isSelected && <Tag color="blue">已指定</Tag>}
                      </button>
                    </li>
                  );
                })}
              </ul>
            )}
          </div>
        )}

        <div className="sessions-composer-box">
          {mentionedAgents.length > 0 && (
            <div className="sessions-mentions" aria-label="本轮 @ 指定的专职智能体">
              {mentionedAgents.map((agent) => (
                <Tag
                  key={agent.id}
                  color="blue"
                  closable={!disabled}
                  icon={<Bot size={12} />}
                  closeIcon={<X size={11} />}
                  onClose={(event) => {
                    event.preventDefault();
                    onRemoveMention(agent.id);
                  }}
                >
                  @{agent.name}
                </Tag>
              ))}
            </div>
          )}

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
            ref={inputRef}
            aria-label="消息内容"
            variant="borderless"
            autoSize={{ minRows: 2, maxRows: 6 }}
            value={value}
            disabled={disabled}
            canSubmit={canSend}
            placeholder={placeholder ?? "输入消息，键入 @ 可指定专职智能体协作，Enter 发送…"}
            onBeforeKeyDown={handleBeforeKeyDown}
            onChange={(event) => {
              const next = event.target.value;
              const cursor = event.target.selectionStart ?? next.length;
              onChange(next);
              const detected = detectMentionTrigger(next, cursor);
              setTrigger(detected);
              if (detected) {
                setManualOpen(false);
                setHighlightIndex(0);
              }
            }}
            onClick={(event) => {
              const target = event.currentTarget;
              setTrigger(detectMentionTrigger(target.value, target.selectionStart ?? target.value.length));
            }}
            onSubmit={onSend}
          />

          <div className="sessions-composer-bar">
            <div className="sessions-composer-tools">
              <Tooltip title="输入 @ 或点击此处指定专职智能体协作">
                <Button
                  size="small"
                  icon={<AtSign size={14} />}
                  disabled={disabled}
                  onClick={() => {
                    setManualOpen((prev) => !prev);
                    setHighlightIndex(0);
                  }}
                >
                  @ 专家
                </Button>
              </Tooltip>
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
              <Checkbox
                checked={requireMcpApproval}
                disabled={disabled}
                onChange={(event) => onRequireMcpApprovalChange(event.target.checked)}
              >
                本轮 MCP 需审批
              </Checkbox>
            </div>

            <div className="sessions-composer-actions">
              <span className="sessions-composer-hint">Enter 发送 · Shift + Enter 换行</span>
              {running && (
                <Button danger size="middle" icon={<Square size={14} />} loading={cancelling} onClick={onCancel}>
                  停止
                </Button>
              )}
              {(!running || canSendWhileRunning) && (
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
