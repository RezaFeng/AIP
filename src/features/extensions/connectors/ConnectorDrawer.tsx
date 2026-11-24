import { zodResolver } from '@hookform/resolvers/zod';
import { useMutation } from '@tanstack/react-query';
import { AlertTriangle, Ellipsis, RefreshCw } from 'lucide-react';
import { useState } from 'react';
import { FormProvider, useForm } from 'react-hook-form';
import { toast } from 'sonner';
import {
  toolApi,
  type ApprovalMode,
  type SyncItem,
  type ToolChanges,
  type ToolDetail,
} from '@/api/extensions';
import { confirmDialog } from '@/components/ConfirmDialog';
import { EmptyState } from '@/components/EmptyState';
import { PaginationBar } from '@/components/PaginationBar';
import { Alert, AlertTitle } from '@/components/ui/alert';
import { Badge } from '@/components/ui/badge';
import { Button } from '@/components/ui/button';
import {
  DropdownMenu,
  DropdownMenuContent,
  DropdownMenuItem,
  DropdownMenuSeparator,
  DropdownMenuTrigger,
} from '@/components/ui/dropdown-menu';
import {
  Select,
  SelectContent,
  SelectItem,
  SelectTrigger,
  SelectValue,
} from '@/components/ui/select';
import {
  Sheet,
  SheetContent,
  SheetDescription,
  SheetFooter,
  SheetHeader,
  SheetTitle,
} from '@/components/ui/sheet';
import { Tabs, TabsList, TabsTrigger } from '@/components/ui/tabs';
import { Tooltip, TooltipContent, TooltipTrigger } from '@/components/ui/tooltip';
import { useAction } from '@/hooks/useAction';
import { usePagination } from '@/hooks/usePagination';
import { cn } from '@/lib/utils';
import { CallabilityTag } from './CallabilityTag';
import { buildConnectionSchema, ConnectionFields } from './ConnectionFields';
import {
  connectionChanged,
  connectionValuesOf,
  declaredEffect,
  throwFailures,
  TOOL_PAGE_SIZE,
  type ConnectionValues,
  type Connector,
} from './connector';
import { EffectTag } from './EffectTag';
import { LabeledSwitch } from './LabeledSwitch';
import {
  isOutdated,
  needsReadReason,
  outdated,
  previewRemote,
  publishTools,
  saveConnector,
  useRefreshConnectors,
  type RemotePreview,
} from './queries';
import { ReadOnlyModal } from './ReadOnlyModal';

interface Props {
  open: boolean;
  connector?: Connector;
  sessionKey: number;
  onOpenChange: (open: boolean) => void;
}

type TabKey = 'basic' | 'tools';

/** 正在进行的操作：连接器级，已有工具的某一项，或远端工具（对应控件显示加载中）。 */
type Busy = 'connector' | 'sync-all' | `${number}:${ToolAction}` | `remote:${string}`;
/** 审批方式、启停各自显示加载中；“…”菜单中的操作（更新、读写确认、删除）共用一个状态。 */
type ToolAction = 'approval' | 'enabled' | 'more';

type Act = (target: Busy, action: () => Promise<unknown>, done: string) => Promise<boolean>;

/** 工具页的一行：已添加的工具（附远端对比结果），或远端新增、尚未启用的工具。 */
type ToolEntry =
  { kind: 'added'; tool: ToolDetail; remote?: SyncItem } | { kind: 'remote'; item: SyncItem };

/** 正在确认只读的工具：直接确认，或在发布新版本时重新确认。 */
type Confirming = { tool: ToolDetail; remote?: SyncItem };

const approvalOptions: { value: ApprovalMode; label: string }[] = [
  { value: 'inherit', label: '跟随连接器' },
  { value: 'always', label: '每次审批' },
  { value: 'never', label: '无需审批' },
];

/** 远端声明的读写属性不能更改；其余（未声明、所有者确认、旧数据）可由所有者确认。 */
const ownerDecides = (tool: ToolDetail) => !tool.effect_source.startsWith('remote_');

const BASIC_FORM_ID = 'connector-basic-form';

/** 编辑连接器：基础信息（连接配置）与工具（审批、启停、只读确认、同步远端变化、删除）。 */
export function ConnectorDrawer({ open, connector, sessionKey, onOpenChange }: Props) {
  return (
    <Sheet open={open} onOpenChange={onOpenChange}>
      <SheetContent side="right" className="w-full gap-0 p-0 sm:max-w-[640px]">
        {connector && (
          <ConnectorDrawerBody
            key={`${sessionKey}-${connector.connection.id}`}
            connector={connector}
            onClose={() => onOpenChange(false)}
          />
        )}
      </SheetContent>
    </Sheet>
  );
}

function ConnectorDrawerBody({
  connector,
  onClose,
}: {
  connector: Connector;
  onClose: () => void;
}) {
  const refresh = useRefreshConnectors();
  const { run } = useAction(refresh);
  const { connection } = connector;
  const form = useForm<ConnectionValues>({
    defaultValues: connectionValuesOf(connector),
    resolver: (values, context, options) =>
      zodResolver(buildConnectionSchema(connection))(values, context, options),
  });
  const [tab, setTab] = useState<TabKey>('basic');
  const [busy, setBusy] = useState<Busy>();
  const [remote, setRemote] = useState<RemotePreview>();
  const [confirming, setConfirming] = useState<Confirming>();

  // 停用的连接器不能调用、修改或发现工具（后端发布工具时须绑定启用的连接）
  const stopped = !connection.enabled;
  const locked = busy !== undefined || stopped;

  /** 对比远端：首次进入工具页、刷新、以及每次工具操作后（版本号随之变化）。 */
  const discover = useMutation({
    mutationFn: () => previewRemote(connection.id),
    onSuccess: setRemote,
    onError: (error) => {
      toast.error(error.message);
    },
  });

  const act: Act = async (target, action, done) => {
    setBusy(target);
    const ok = await run(action, done);
    setBusy(undefined);
    if (remote) discover.mutate();
    return ok;
  };

  /** 校验通过后保存；须重新确认只读的工具另行提醒。 */
  const save = async (values: ConnectionValues) => {
    if (!connectionChanged(values, connection) && values.visibility === connector.visibility) {
      toast.info('没有需要保存的修改');
      return;
    }
    const ok = await act(
      'connector',
      async () => {
        const pending = await saveConnector(connector, values);
        if (pending.length) {
          toast.warning(
            `${pending.length} 个只读工具需在工具页重新确认后才能调用：${pending.join('、')}`,
            { duration: 8000 },
          );
        }
      },
      '连接器已保存',
    );
    if (ok) {
      form.reset({
        ...values,
        secret: '',
        headers: values.headers.map((h) => ({ name: h.name, saved: h.saved ?? 'secret' })),
      });
    }
  };

  const changeTab = (key: string) => {
    setTab(key as TabKey);
    // 首次进入工具页时自动对比一次远端工具
    if (key === 'tools' && !remote && !stopped) discover.mutate();
  };

  const byTool = new Map(remote?.items.filter((i) => i.tool_id).map((i) => [i.tool_id!, i]));
  const entries: ToolEntry[] = [
    ...connector.tools.map((tool) => ({
      kind: 'added' as const,
      tool,
      remote: byTool.get(tool.id),
    })),
    ...(remote?.items ?? [])
      .filter((i) => i.state === 'added')
      .map((item) => ({ kind: 'remote' as const, item })),
  ];
  const { pageItems, pagination } = usePagination(entries, TOOL_PAGE_SIZE);

  // 可直接发布新版本的工具；曾确认为只读的需逐个重新确认
  const toolOf = (item: SyncItem) => connector.tools.find((t) => t.id === item.tool_id);
  const updatable = remote
    ? outdated(remote).filter((i) => {
        const tool = toolOf(i);
        return tool && !needsReadReason(tool, i);
      })
    : [];

  const publish = (items: SyncItem[], reason?: string) => () =>
    publishTools(connection, remote!, items, connector.visibility, reason).then((failures) =>
      throwFailures(failures, '发布'),
    );

  const syncTool = (tool: ToolDetail, item: SyncItem) =>
    needsReadReason(tool, item)
      ? setConfirming({ tool, remote: item })
      : act(`${tool.id}:more`, publish([item]), '工具已更新');

  return (
    <>
      <SheetHeader className="border-b border-border px-6 py-4 pr-12">
        <SheetTitle>{connection.name}</SheetTitle>
        <SheetDescription className="sr-only">编辑连接器配置并管理其下工具</SheetDescription>
      </SheetHeader>

      <div className="flex-1 overflow-y-auto px-6 py-6">
        <Tabs value={tab} onValueChange={changeTab}>
          <TabsList
            variant="line"
            className="mb-6 h-auto w-full justify-start gap-6 border-b border-border p-0"
          >
            <TabsTrigger
              value="basic"
              className="h-auto flex-none rounded-none px-0 pt-1 pb-2.5 text-sm data-[state=active]:text-primary after:bg-primary group-data-[orientation=horizontal]/tabs:after:bottom-0"
            >
              基础信息
            </TabsTrigger>
            <TabsTrigger
              value="tools"
              className="h-auto flex-none rounded-none px-0 pt-1 pb-2.5 text-sm data-[state=active]:text-primary after:bg-primary group-data-[orientation=horizontal]/tabs:after:bottom-0"
            >
              工具（{connector.tools.length}）
            </TabsTrigger>
          </TabsList>
        </Tabs>

        <div className={cn(tab !== 'basic' && 'hidden')}>
          <FormProvider {...form}>
            <form id={BASIC_FORM_ID} onSubmit={form.handleSubmit(save)}>
              <ConnectionFields connection={connection} disabled={busy === 'connector'} />
            </form>
          </FormProvider>
        </div>

        <section className={cn('flex flex-col gap-3', tab !== 'tools' && 'hidden')}>
          {stopped ? (
            <Alert className="border-[var(--nw-warning-border)] bg-[var(--nw-warning-bg)] text-foreground">
              <AlertTriangle className="text-[var(--nw-warning)]" />
              <AlertTitle className="line-clamp-none">
                连接器已停用，在基础信息中启用后才能调用和修改工具
              </AlertTitle>
            </Alert>
          ) : (
            <div className="flex items-center justify-end gap-2">
              {updatable.length > 0 && (
                <Button
                  type="button"
                  size="sm"
                  loading={busy === 'sync-all'}
                  disabled={locked}
                  onClick={() => void act('sync-all', publish(updatable), '工具已更新')}
                >
                  全部更新（{updatable.length}）
                </Button>
              )}
              <Button
                type="button"
                variant="outline"
                size="sm"
                loading={discover.isPending}
                onClick={() => discover.mutate()}
              >
                {!discover.isPending && <RefreshCw className="size-3.5" />}
                刷新
              </Button>
            </div>
          )}

          {entries.length === 0 ? (
            <EmptyState compact description="没有工具" />
          ) : (
            <ul className="divide-y divide-border rounded-lg border border-border bg-card">
              {pageItems.map((entry) =>
                entry.kind === 'added' ? (
                  <ToolRow
                    key={entry.tool.id}
                    tool={entry.tool}
                    remote={entry.remote}
                    busy={busy}
                    locked={locked}
                    onAct={act}
                    onConfirmReadOnly={() => setConfirming({ tool: entry.tool })}
                    onSync={() => entry.remote && void syncTool(entry.tool, entry.remote)}
                  />
                ) : (
                  <RemoteToolRow
                    key={entry.item.remote_name}
                    item={entry.item}
                    description={remote?.descriptions.get(entry.item.remote_name)}
                    busy={busy}
                    locked={locked}
                    onEnable={() =>
                      act(`remote:${entry.item.remote_name}`, publish([entry.item]), '工具已启用')
                    }
                  />
                ),
              )}
            </ul>
          )}
          <PaginationBar size="sm" align="end" hideOnSinglePage {...pagination} />
        </section>
      </div>

      <SheetFooter className="flex-row justify-end gap-3 px-6 py-4">
        {tab === 'basic' ? (
          <>
            <Button type="button" variant="outline" onClick={onClose}>
              取消
            </Button>
            <Button type="submit" form={BASIC_FORM_ID} loading={busy === 'connector'}>
              保存
            </Button>
          </>
        ) : (
          <Button type="button" variant="outline" onClick={onClose}>
            关闭
          </Button>
        )}
      </SheetFooter>

      <ReadOnlyModal
        open={Boolean(confirming)}
        name={confirming ? (confirming.tool.mcp_tool_name ?? confirming.tool.name) : ''}
        onCancel={() => setConfirming(undefined)}
        onConfirm={async (reason) => {
          if (!confirming) return;
          const { tool, remote: item } = confirming;
          const ok = item
            ? await act(`${tool.id}:more`, publish([item], reason), '工具已更新')
            : await act(
                `${tool.id}:more`,
                () => toolApi.update(tool, { effect: 'read', read_only_reason: reason }),
                '已确认为只读',
              );
          if (ok) setConfirming(undefined);
        }}
      />
    </>
  );
}

interface ToolRowProps {
  tool: ToolDetail;
  /** 与远端的对比结果（尚未对比时为空）。 */
  remote?: SyncItem;
  busy?: Busy;
  /** 有操作进行中或连接器已停用：控件不可用。 */
  locked: boolean;
  onAct: Act;
  onConfirmReadOnly: () => void;
  onSync: () => void;
}

/** 连接器中的一个工具：读写属性、可调用状态、审批方式、启停，以及更多操作。 */
function ToolRow({ tool, remote, busy, locked, onAct, onConfirmReadOnly, onSync }: ToolRowProps) {
  const update = (field: ToolAction, changes: ToolChanges, done: string) =>
    onAct(`${tool.id}:${field}`, () => toolApi.update(tool, changes), done);
  const changed = remote !== undefined && isOutdated(remote);
  const write = tool.effect === 'write';
  const canConfirmRead = ownerDecides(tool) && (write || tool.effect_source === 'legacy');
  const canSwitchWrite = ownerDecides(tool) && !write;

  const remove = () =>
    confirmDialog({
      title: '删除这个工具？',
      confirmText: '删除',
      destructive: true,
      onConfirm: () => onAct(`${tool.id}:more`, () => toolApi.remove(tool.id), '工具已删除'),
    });

  const approvalControl = (
    <Select
      value={tool.approval_mode}
      disabled={locked || write || busy === `${tool.id}:approval`}
      onValueChange={(mode) =>
        void update('approval', { approval_mode: mode as ApprovalMode }, '审批方式已更新')
      }
    >
      <SelectTrigger size="sm" aria-label="审批方式" className="w-[112px]">
        <SelectValue />
      </SelectTrigger>
      <SelectContent position="popper">
        {approvalOptions.map((option) => (
          <SelectItem key={option.value} value={option.value}>
            {option.label}
          </SelectItem>
        ))}
      </SelectContent>
    </Select>
  );

  return (
    <li className="flex flex-wrap items-center gap-3 px-4 py-3 sm:flex-nowrap">
      <div className={cn('min-w-0 flex-1', !tool.enabled && 'opacity-55')}>
        <div className="flex flex-wrap items-center gap-1.5 font-mono text-xs font-medium text-foreground">
          <span>{tool.mcp_tool_name}</span>
          <EffectTag effect={tool.effect} />
          {tool.enabled && <CallabilityTag callability={tool.callability} />}
          {changed && (
            <Badge
              variant="outline"
              className="border-[var(--nw-primary-border)] bg-[var(--nw-primary-subtle)] font-normal text-[var(--nw-type-accent)]"
            >
              有更新
            </Badge>
          )}
          {remote?.state === 'removed' && (
            <Badge
              variant="outline"
              className="border-[var(--nw-error-border)] bg-[var(--nw-error-bg)] font-normal text-[var(--nw-error)]"
            >
              远端已移除
            </Badge>
          )}
        </div>
        <p className="mt-1 line-clamp-2 text-xs text-muted-foreground">{tool.description}</p>
      </div>

      {/* 写操作每次调用前都需审批，审批方式只对只读工具生效 */}
      {write ? (
        <Tooltip>
          <TooltipTrigger asChild>
            <span tabIndex={0} className="inline-flex">
              {approvalControl}
            </span>
          </TooltipTrigger>
          <TooltipContent className="max-w-xs">
            写操作每次调用前都需审批，审批方式不生效；只读工具可在“…”中确认为只读
          </TooltipContent>
        </Tooltip>
      ) : (
        approvalControl
      )}

      <LabeledSwitch
        label="启用"
        checked={tool.enabled}
        loading={busy === `${tool.id}:enabled`}
        disabled={locked}
        onChange={(checked) =>
          void update(
            'enabled',
            { enabled: checked },
            checked ? '工具已启用' : '工具已停用，AI员工不再调用',
          )
        }
      />

      <DropdownMenu>
        <DropdownMenuTrigger asChild>
          <Button
            type="button"
            variant="ghost"
            size="icon-xs"
            disabled={locked}
            loading={busy === `${tool.id}:more`}
            aria-label="更多操作"
          >
            {busy !== `${tool.id}:more` && <Ellipsis className="size-4" />}
          </Button>
        </DropdownMenuTrigger>
        <DropdownMenuContent align="end">
          {changed && <DropdownMenuItem onClick={onSync}>更新到远端最新定义</DropdownMenuItem>}
          {canConfirmRead && (
            <DropdownMenuItem onClick={onConfirmReadOnly}>确认为只读</DropdownMenuItem>
          )}
          {canSwitchWrite && (
            <DropdownMenuItem
              onClick={() => void update('more', { effect: 'write' }, '已改为写操作')}
            >
              改为写操作
            </DropdownMenuItem>
          )}
          {(changed || canConfirmRead || canSwitchWrite) && <DropdownMenuSeparator />}
          <DropdownMenuItem variant="destructive" onClick={() => void remove()}>
            删除
          </DropdownMenuItem>
        </DropdownMenuContent>
      </DropdownMenu>
    </li>
  );
}

interface RemoteToolRowProps {
  item: SyncItem;
  description?: string;
  busy?: Busy;
  locked: boolean;
  onEnable: () => Promise<boolean>;
}

/** 远端新增、尚未启用的工具：打开“启用”即发布。 */
function RemoteToolRow({ item, description, busy, locked, onEnable }: RemoteToolRowProps) {
  return (
    <li className="flex items-center gap-3 px-4 py-3">
      <div className="min-w-0 flex-1 opacity-55">
        <div className="flex flex-wrap items-center gap-1.5 font-mono text-xs font-medium text-foreground">
          <span>{item.remote_name}</span>
          <EffectTag effect={declaredEffect(item)} />
          <Badge
            variant="outline"
            className="border-border bg-muted font-normal text-muted-foreground"
          >
            未启用
          </Badge>
        </div>
        {description && (
          <p className="mt-1 line-clamp-2 text-xs text-muted-foreground">{description}</p>
        )}
      </div>
      <LabeledSwitch
        label="启用"
        checked={false}
        loading={busy === `remote:${item.remote_name}`}
        disabled={locked}
        onChange={() => void onEnable()}
      />
    </li>
  );
}
