import { Attachments, Sender, type AttachmentsProps } from '@ant-design/x';
import { App, Button, Dropdown, Select, type MenuProps } from 'antd';
import {
  Blocks,
  Bot,
  ChevronDown,
  Folder,
  PanelsTopLeft,
  Paperclip,
  Plug,
  Plus,
  SlidersHorizontal,
} from 'lucide-react';
import { useRef, useState, type ComponentRef } from 'react';
import { useNavigate } from 'react-router';
import { artifactApi, type Artifact, type RunInput } from '@/api/chat';
import { isAssistant } from './assistant';
import { useAgentCapabilities, useChatAgents, type AgentSummary } from './queries';
import styles from './Composer.module.css';

export interface ModelOption {
  id: number;
  label: string;
  disabled?: boolean;
}

interface Props {
  agent: AgentSummary;
  models: ModelOption[];
  modelId?: number;
  onModelChange: (id: number) => void;
  onSend: (input: RunInput) => Promise<void>;
  running?: boolean;
  onCancel?: () => void;
  placeholder: string;
  /** 新建对话时显示“默认工作区”（占位）。 */
  showWorkspace?: boolean;
}

type Attachment = NonNullable<AttachmentsProps['items']>[number];

const ACCEPT = '.txt,.md,.pdf,.docx,.xlsx,.png,.jpg,.jpeg';
const MAX_FILES = 5;
const isImage = (artifact: Artifact) => artifact.media_type.startsWith('image/');

export function Composer(props: Props) {
  const {
    agent,
    models,
    modelId,
    onModelChange,
    onSend,
    running,
    onCancel,
    placeholder,
    showWorkspace,
  } = props;
  const { message } = App.useApp();
  const attachments = useRef<ComponentRef<typeof Attachments>>(null);
  const [text, setText] = useState('');
  const [files, setFiles] = useState<Attachment[]>([]);
  const menu = useComposerMenu(agent, () =>
    attachments.current?.select({ accept: ACCEPT, multiple: true }),
  );

  const submit = async (value: string) => {
    if (files.some((f) => f.status === 'uploading')) return message.warning('请等待附件上传完成');
    const uploaded = files.flatMap((f) => (f.status === 'done' ? [f.response as Artifact] : []));
    const draft = { text, files };
    setText('');
    setFiles([]);
    try {
      await onSend({
        input_text: value.trim(),
        model_id: modelId,
        artifact_ids: uploaded.map((a) => a.id),
        context_artifact_ids: uploaded.filter((a) => !isImage(a)).map((a) => a.id),
      });
    } catch (error) {
      setText(draft.text);
      setFiles(draft.files);
      message.error((error as Error).message);
    }
  };

  const upload: AttachmentsProps['customRequest'] = ({ file, onSuccess, onError }) => {
    artifactApi
      .upload([file as File])
      .then(([artifact]) => onSuccess?.(artifact))
      .catch((error: Error) => {
        message.error(`${(file as File).name}：${error.message}`);
        onError?.(error);
      });
  };

  return (
    <Sender
      className={styles.sender}
      value={text}
      onChange={setText}
      onSubmit={submit}
      loading={running}
      onCancel={onCancel}
      placeholder={placeholder}
      autoSize={{ minRows: 2, maxRows: 8 }}
      onPasteFile={(list) => Array.from(list).forEach((file) => attachments.current?.upload(file))}
      header={
        <Sender.Header open={files.length > 0} forceRender closable={false} title="附件">
          <Attachments
            ref={attachments}
            accept={ACCEPT}
            items={files}
            customRequest={upload}
            beforeUpload={() =>
              files.length < MAX_FILES || (message.warning(`最多添加 ${MAX_FILES} 个附件`), false)
            }
            onChange={({ fileList }) => setFiles(fileList)}
          />
        </Sender.Header>
      }
      suffix={false}
      footer={(_, { components: { SendButton, LoadingButton } }) => (
        <div className={styles.footer}>
          <Dropdown menu={menu} trigger={['click']} placement="topLeft">
            <Button
              type="text"
              icon={<Plus size={18} />}
              aria-label="更多能力"
              className={styles.plus}
            />
          </Dropdown>
          {showWorkspace && (
            <Button
              size="small"
              className={styles.workspace}
              icon={<Folder size={14} />}
              onClick={() => message.info('工作区暂未开放')}
            >
              默认工作区 <ChevronDown size={14} />
            </Button>
          )}
          <span className={styles.spacer} />
          <Select
            variant="borderless"
            className={styles.model}
            popupMatchSelectWidth={false}
            placeholder="选择模型"
            value={modelId}
            onChange={onModelChange}
            options={models.map((m) => ({ value: m.id, label: m.label, disabled: m.disabled }))}
          />
          {running ? <LoadingButton /> : <SendButton disabled={!text.trim()} />}
        </div>
      )}
    />
  );
}

/** “+”菜单：附件与 AI员工可用；技能/连接器只读展示当前 AI员工的配置；其余为占位。 */
function useComposerMenu(agent: AgentSummary, pickFiles: () => void): MenuProps {
  const { message } = App.useApp();
  const navigate = useNavigate();
  const { data: agents } = useChatAgents();
  const { data: capabilities } = useAgentCapabilities(
    agent.id,
    !agent.shared && !isAssistant(agent),
  );
  const pending = () => message.info('暂未开放');

  const readonlyList = (names: string[] | undefined, empty: string): MenuProps['items'] =>
    names?.length
      ? names.map((name) => ({ key: name, label: name, disabled: true }))
      : [{ key: 'empty', label: empty, disabled: true }];

  return {
    items: [
      { key: 'files', icon: <Paperclip size={16} />, label: '附件', onClick: pickFiles },
      { type: 'divider' },
      { key: 'workbench', icon: <PanelsTopLeft size={16} />, label: '工作台', onClick: pending },
      { key: 'mode', icon: <SlidersHorizontal size={16} />, label: '模式', onClick: pending },
      {
        key: 'employee',
        icon: <Bot size={16} />,
        label: 'AI员工',
        children: [
          { key: `agent-${agents?.assistant.id}`, label: '南枢助手（通用）' },
          ...(agents?.employees ?? []).map((e) => ({ key: `agent-${e.id}`, label: e.name })),
        ].map((item) => ({
          ...item,
          disabled: item.key === `agent-${agent.id}`,
          onClick: () => navigate(`/chat?agent=${item.key.slice('agent-'.length)}`),
        })),
      },
      {
        key: 'skills',
        icon: <Blocks size={16} />,
        label: '技能',
        children: readonlyList(capabilities?.skills, '当前 AI员工未配置技能'),
      },
      {
        key: 'connectors',
        icon: <Plug size={16} />,
        label: '连接器',
        children: readonlyList(capabilities?.connectors, '当前 AI员工未配置连接器'),
      },
    ],
  };
}
