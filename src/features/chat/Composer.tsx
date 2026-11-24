import { Sender, type SenderProps } from '@ant-design/x';
import { App, Button, Dropdown, Tooltip, type MenuProps } from 'antd';
import {
  Blocks,
  Bot,
  Check,
  ChevronDown,
  Folder,
  LoaderCircle,
  PanelsTopLeft,
  Paperclip,
  Plug,
  Plus,
  SlidersHorizontal,
} from 'lucide-react';
import {
  createContext,
  useContext,
  useRef,
  useState,
  type ChangeEvent,
  type ComponentRef,
} from 'react';
import { useNavigate } from 'react-router';
import { artifactApi, type Artifact } from '@/api/chat';
import { FileTypeIcon } from '@/components/fileType';
import { useUiStore } from '@/layouts/uiStore';
import { isAssistant } from './assistant';
import { ModelPicker, type ModelOption } from './ModelPicker';
import { useAgentCapabilities, useChatAgents, type AgentSummary } from './queries';
import shared from '@/styles/shared.module.css';
import type { ChatInput } from './submit';
import styles from './Composer.module.css';

interface Props {
  agent: AgentSummary;
  models: ModelOption[];
  modelId?: number;
  onModelChange: (id: number) => void;
  onSend: (input: ChatInput) => Promise<void>;
  running?: boolean;
  onCancel?: () => void;
  placeholder: string;
  /** 新建对话时显示“默认工作区”（占位）。 */
  showWorkspace?: boolean;
}

/** 输入框中的一个附件：以内联文件标记呈现，退格即可删除。 */
interface Attachment {
  name: string;
  status: 'uploading' | 'done' | 'error';
  artifact?: Artifact;
}

type SlotConfig = NonNullable<SenderProps['slotConfig']>;

/** 内联标记通过 portal 渲染，经 context 读取最新的上传状态。 */
const AttachmentsContext = createContext<Record<string, Attachment>>({});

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
  const sender = useRef<ComponentRef<typeof Sender>>(null);
  const picker = useRef<HTMLInputElement>(null);
  const [text, setText] = useState('');
  const [files, setFiles] = useState<Record<string, Attachment>>({});
  // 本次提交完成前不再提交（会话页另由 liveRuns 登记“提交中”，新对话尚无会话只能靠这里）
  const [submitting, setSubmitting] = useState(false);
  const busy = running || submitting;
  const menu = useComposerMenu(agent, () => picker.current?.click());

  const update = (id: string, change: Partial<Attachment>) =>
    setFiles((all) => (all[id] ? { ...all, [id]: { ...all[id], ...change } } : all));

  const addFiles = (list: File[]) => {
    const room = MAX_FILES - Object.keys(files).length;
    if (list.length > room) message.warning(`最多添加 ${MAX_FILES} 个附件`);
    const accepted = list.slice(0, Math.max(room, 0));
    if (!accepted.length) return;
    const ids = accepted.map(() => crypto.randomUUID());
    setFiles((all) => ({
      ...all,
      ...Object.fromEntries(
        accepted.map((f, i) => [ids[i], { name: f.name, status: 'uploading' }]),
      ),
    }));
    sender.current?.insert(
      ids.map((id) => ({
        type: 'custom' as const,
        key: id,
        // 文件标记不计入发送的文本
        formatResult: () => '',
        customRender: () => <FileToken id={id} />,
      })),
      'cursor',
    );
    accepted.forEach((file, i) =>
      artifactApi
        .upload([file])
        .then(([artifact]) => update(ids[i], { status: 'done', artifact }))
        .catch((error: Error) => {
          message.error(`${file.name}：${error.message}`);
          update(ids[i], { status: 'error' });
        }),
    );
  };

  const pick = (event: ChangeEvent<HTMLInputElement>) => {
    addFiles(Array.from(event.target.files ?? []));
    event.target.value = '';
  };

  /** 退格删除标记后，同步移除对应附件。 */
  const change = (value: string, _event: unknown, slots: SlotConfig = []) => {
    setText(value);
    const present = new Set(slots.flatMap((slot) => (slot.type === 'custom' ? [slot.key] : [])));
    setFiles((all) => {
      const kept = Object.entries(all).filter(([id]) => present.has(id));
      return kept.length === Object.keys(all).length ? all : Object.fromEntries(kept);
    });
  };

  const submit = async (value: string) => {
    if (busy) return;
    const attached = Object.values(files);
    if (attached.some((f) => f.status === 'uploading'))
      return message.warning('请等待附件上传完成');
    const uploaded = attached.flatMap((f) => (f.artifact ? [f.artifact] : []));
    setSubmitting(true);
    try {
      await onSend({
        text: value.trim(),
        modelId,
        files: uploaded.map((a) => ({ id: a.id, inContext: !isImage(a) })),
        confirmTools: useUiStore.getState().confirmTools,
      });
      // 插槽模式下输入框不受控，发送成功后通过实例清空（含文件标记）
      sender.current?.clear();
      setText('');
      setFiles({});
    } catch (error) {
      message.error((error as Error).message);
    } finally {
      setSubmitting(false);
    }
  };

  return (
    <AttachmentsContext.Provider value={files}>
      <input ref={picker} type="file" accept={ACCEPT} multiple hidden onChange={pick} />
      <Sender
        ref={sender}
        className={styles.sender}
        slotConfig={[]}
        onChange={change}
        onSubmit={submit}
        loading={busy}
        onCancel={onCancel}
        placeholder={placeholder}
        autoSize={{ minRows: 2, maxRows: 8 }}
        onPasteFile={(list) => addFiles(Array.from(list))}
        suffix={false}
        footer={(_, { components: { SendButton, LoadingButton } }) => (
          <div className={styles.footer}>
            <Dropdown menu={menu} trigger={['click']} placement="topLeft">
              <Button
                color="default"
                variant="filled"
                icon={<Plus size={18} />}
                aria-label="更多能力"
              />
            </Dropdown>
            {showWorkspace && (
              <Button
                size="small"
                color="default"
                variant="filled"
                icon={<Folder size={14} />}
                aria-label="默认工作区"
                onClick={() => message.info('工作区暂未开放')}
              >
                <span className={styles.workspaceLabel}>默认工作区</span>
                <ChevronDown size={14} />
              </Button>
            )}
            <span className={styles.spacer} />
            <ModelPicker
              agent={agent}
              models={models}
              modelId={modelId}
              onModelChange={onModelChange}
              disabled={busy}
            />
            {busy ? <LoadingButton /> : <SendButton disabled={!text.trim()} />}
          </div>
        )}
      />
    </AttachmentsContext.Provider>
  );
}

/** 输入框内的文件标记：上传中显示转圈，失败标红并提示可退格删除。 */
function FileToken({ id }: { id: string }) {
  const file = useContext(AttachmentsContext)[id];
  if (!file) return null;
  const token = (
    <span className={styles.token} data-status={file.status}>
      {file.status === 'uploading' ? (
        <LoaderCircle size={14} className={shared.spin} />
      ) : (
        <FileTypeIcon name={file.name} size={14} />
      )}
      {file.name}
    </span>
  );
  return file.status === 'error' ? <Tooltip title="上传失败，按退格删除">{token}</Tooltip> : token;
}

/** “+”菜单：附件与 AI员工可用；技能/连接器只读展示当前 AI员工的配置；其余为占位。 */
function useComposerMenu(agent: AgentSummary, pickFiles: () => void): MenuProps {
  const { message } = App.useApp();
  const navigate = useNavigate();
  const { data: agents } = useChatAgents();
  const capabilities = useAgentCapabilities(agent.id, !agent.shared && !isAssistant(agent));
  const confirmTools = useUiStore((s) => s.confirmTools);
  const toggleConfirmTools = useUiStore((s) => s.toggleConfirmTools);
  const pending = () => message.info('暂未开放');

  const readonlyList = (
    group: string,
    names: string[] | undefined,
    empty: string,
  ): NonNullable<MenuProps['items']> =>
    names?.length
      ? names.map((name) => ({ key: `${group}-${name}`, label: name, disabled: true }))
      : [{ key: `${group}-empty`, label: empty, disabled: true }];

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
        children: readonlyList('skill', capabilities?.skills, '当前 AI员工未配置技能'),
      },
      {
        key: 'connectors',
        icon: <Plug size={16} />,
        label: '连接器',
        children: [
          ...readonlyList('connector', capabilities?.connectors, '当前 AI员工未配置连接器'),
          { type: 'divider' },
          {
            key: 'confirm-tools',
            label: '调用工具前都确认',
            extra: confirmTools && <Check size={14} />,
            onClick: toggleConfirmTools,
          },
        ],
      },
    ],
  };
}
