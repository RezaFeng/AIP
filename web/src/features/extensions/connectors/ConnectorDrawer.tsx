import { zodResolver } from '@hookform/resolvers/zod';
import { AlertTriangle, Check, Pencil, RefreshCw, Share2, X } from 'lucide-react';
import { useState } from 'react';
import { FormProvider, useForm } from 'react-hook-form';
import { toast } from 'sonner';
import {
  connectionApi,
  mcpToolDisplayName,
  type McpConnection,
  type McpConnectionTool,
} from '@/api/extensions';
import { EmptyState } from '@/components/EmptyState';
import { InfoPanel, type InfoItem } from '@/components/InfoPanel';
import { PaginationBar } from '@/components/PaginationBar';
import { OwnerScopeBadge, PublishStatusBadge, shareScopeLabel } from '@/components/ResourceBadges';
import { Alert, AlertTitle } from '@/components/ui/alert';
import { Badge } from '@/components/ui/badge';
import { Button } from '@/components/ui/button';
import { Input } from '@/components/ui/input';
import {
  Sheet,
  SheetContent,
  SheetDescription,
  SheetFooter,
  SheetHeader,
  SheetTitle,
} from '@/components/ui/sheet';
import { Tabs, TabsList, TabsTrigger } from '@/components/ui/tabs';
import { usePermissions } from '@/features/auth/permissions';
import { useAction } from '@/hooks/useAction';
import { usePagination } from '@/hooks/usePagination';
import { cn } from '@/lib/utils';
import { CallabilityTag } from './CallabilityTag';
import { buildConnectionSchema, ConnectionFields } from './ConnectionFields';
import {
  APPROVAL_MODE_LABELS,
  callabilityOf,
  connectionApprovalModeOf,
  connectionChanged,
  connectionValuesOf,
  hasPersonalBinding,
  TOOL_PAGE_SIZE,
  toolEffectOf,
  type ConnectionValues,
  type ConnectorPrivilegeFlags,
} from './connector';
import { ConnectorBindingSection } from './ConnectorBindingSection';
import { EffectTag } from './EffectTag';
import { saveConnection, useRefreshConnectors } from './queries';

export type ConnectorDrawerTab = 'basic' | 'binding' | 'tools';

interface Props {
  open: boolean;
  connection?: McpConnection;
  initialTab?: ConnectorDrawerTab;
  sessionKey: number;
  onOpenChange: (open: boolean) => void;
  onPublish?: (connection: McpConnection) => void;
}

const BASIC_FORM_ID = 'connector-basic-form';

/** 连接器详情与编辑抽屉：所有者可编辑配置与同步工具；所有可见用户均可查看工具并在需要时完成个人绑定。 */
export function ConnectorDrawer({
  open,
  connection,
  initialTab,
  sessionKey,
  onOpenChange,
  onPublish,
}: Props) {
  return (
    <Sheet open={open} onOpenChange={onOpenChange}>
      <SheetContent side="right" className="w-full gap-0 p-0 sm:max-w-[640px]">
        {connection && (
          <ConnectorDrawerBody
            key={`${sessionKey}-${connection.id}`}
            connection={connection}
            initialTab={initialTab}
            onClose={() => onOpenChange(false)}
            onPublish={onPublish}
          />
        )}
      </SheetContent>
    </Sheet>
  );
}

function resolveDefaultTab(
  initialTab: ConnectorDrawerTab | undefined,
  canEdit: boolean,
  bindable: boolean,
): ConnectorDrawerTab {
  if (initialTab === 'basic' && canEdit) return 'basic';
  if (initialTab === 'binding' && bindable) return 'binding';
  if (initialTab === 'tools') return 'tools';
  if (canEdit) return 'basic';
  if (bindable) return 'binding';
  return 'tools';
}

function ConnectorDrawerBody({
  connection,
  initialTab,
  onClose,
  onPublish,
}: {
  connection: McpConnection;
  initialTab?: ConnectorDrawerTab;
  onClose: () => void;
  onPublish?: (connection: McpConnection) => void;
}) {
  const { isPlatformAdmin, canConfigureMcpIdentityPassthrough, canConfigureMcp4aPassthrough } =
    usePermissions();
  const privileges: ConnectorPrivilegeFlags = {
    isPlatformAdmin,
    canIdentityPassthrough: canConfigureMcpIdentityPassthrough,
    can4aPassthrough: canConfigureMcp4aPassthrough,
  };
  const canEdit = connection.can_edit !== false;
  const canPublish = Boolean((connection.can_publish || connection.can_grant) && onPublish);
  const bindable = hasPersonalBinding(connection);

  const refresh = useRefreshConnectors();
  const { run, pending } = useAction(refresh);
  const [tab, setTab] = useState<ConnectorDrawerTab>(() =>
    resolveDefaultTab(initialTab, canEdit, bindable),
  );

  const activeTab: ConnectorDrawerTab =
    tab === 'binding' && !bindable
      ? canEdit
        ? 'basic'
        : 'tools'
      : tab === 'basic' && !canEdit
        ? bindable
          ? 'binding'
          : 'tools'
        : tab;

  const stopped = !connection.enabled;
  const tools = connection.tools ?? [];
  const { pageItems, pagination } = usePagination(tools, TOOL_PAGE_SIZE);
  const visibleTabs: { value: ConnectorDrawerTab; label: string }[] = [
    ...(canEdit ? [{ value: 'basic' as const, label: '基础信息' }] : []),
    ...(bindable ? [{ value: 'binding' as const, label: '个人绑定' }] : []),
    { value: 'tools', label: `工具（${tools.length}）` },
  ];
  const showTabs = visibleTabs.length > 1;

  const syncRemote = () =>
    void run(() => connectionApi.sync(connection.id, false), '已同步远端工具目录');

  const approvalLabel = APPROVAL_MODE_LABELS[connectionApprovalModeOf(connection.approval_mode)];

  const summaryItems: InfoItem[] = [
    { key: 'owner', label: '归属层级', value: <OwnerScopeBadge scope={connection.owner_scope} /> },
    { key: 'scope', label: '共享范围', value: shareScopeLabel(connection.share_scope) },
    { key: 'approval', label: '权限上限', value: `${approvalLabel}（最高可用上限）` },
    { key: 'status', label: '状态', value: stopped ? '已停用' : '已启用' },
  ];

  return (
    <>
      <SheetHeader className="border-b border-border px-6 py-4 pr-12">
        <div className="flex flex-wrap items-center gap-2">
          <SheetTitle>{connection.name}</SheetTitle>
          <OwnerScopeBadge scope={connection.owner_scope} />
          <PublishStatusBadge
            status={connection.publish_status}
            version={connection.published_version}
          />
        </div>
        <SheetDescription className="sr-only">
          查看连接器详情、管理个人绑定或编辑连接器配置与工具目录
        </SheetDescription>
      </SheetHeader>

      <div className="flex-1 overflow-y-auto px-6 py-6">
        {showTabs ? (
          <Tabs value={activeTab} onValueChange={(next) => setTab(next as ConnectorDrawerTab)}>
            <TabsList variant="line" className="mb-6">
              {visibleTabs.map((item) => (
                <TabsTrigger key={item.value} value={item.value}>
                  {item.label}
                </TabsTrigger>
              ))}
            </TabsList>
          </Tabs>
        ) : (
          <InfoPanel items={summaryItems} className="mb-6" />
        )}

        {canEdit && (
          <div className={cn(activeTab !== 'basic' && 'hidden')}>
            <ConnectorBasicForm
              connection={connection}
              privileges={privileges}
              pending={pending}
              run={run}
            />
          </div>
        )}

        {bindable && (
          <div className={cn(activeTab !== 'binding' && 'hidden')}>
            <ConnectorBindingSection connection={connection} active={activeTab === 'binding'} />
          </div>
        )}

        <section className={cn('flex flex-col gap-3', activeTab !== 'tools' && 'hidden')}>
          {!showTabs && (
            <h3 className="text-base font-semibold text-foreground">工具（{tools.length}）</h3>
          )}

          {stopped ? (
            <Alert className="border-[var(--nw-warning-border)] bg-[var(--nw-warning-bg)] text-foreground">
              <AlertTriangle className="text-[var(--nw-warning)]" />
              <AlertTitle className="line-clamp-none">
                {canEdit
                  ? '连接器已停用，在基础信息中启用后才能调用与同步工具'
                  : '连接器已停用，暂不可调用工具'}
              </AlertTitle>
            </Alert>
          ) : (
            canEdit && (
              <div className="flex items-center justify-end">
                <Button
                  type="button"
                  variant="outline"
                  size="sm"
                  loading={pending}
                  onClick={syncRemote}
                >
                  {!pending && <RefreshCw className="size-3.5" />}
                  同步远端工具
                </Button>
              </div>
            )
          )}

          {tools.length === 0 ? (
            <EmptyState
              compact
              description={canEdit ? '暂无已同步工具，请点击右上角同步远端工具' : '暂无可用工具'}
            />
          ) : (
            <ul className="divide-y divide-border rounded-lg border border-border bg-card">
              {pageItems.map((tool) => (
                <ToolRow
                  key={tool.id ?? tool.remote_name}
                  connectionId={connection.id}
                  tool={tool}
                  canEdit={canEdit}
                  onSaved={refresh}
                />
              ))}
            </ul>
          )}
          <PaginationBar size="sm" align="end" hideOnSinglePage {...pagination} />
        </section>
      </div>

      <SheetFooter className="flex-row items-center justify-between gap-3 px-6 py-4">
        <div>
          {canPublish && (
            <Button
              type="button"
              variant="outline"
              onClick={() => {
                onClose();
                onPublish?.(connection);
              }}
            >
              <Share2 className="size-3.5" />
              发布与共享
            </Button>
          )}
        </div>
        <div className="flex items-center gap-3">
          {canEdit && activeTab === 'basic' ? (
            <>
              <Button type="button" variant="outline" onClick={onClose}>
                取消
              </Button>
              <Button type="submit" form={BASIC_FORM_ID} loading={pending}>
                保存
              </Button>
            </>
          ) : (
            <Button type="button" variant="outline" onClick={onClose}>
              关闭
            </Button>
          )}
        </div>
      </SheetFooter>
    </>
  );
}

function ConnectorBasicForm({
  connection,
  privileges,
  pending,
  run,
}: {
  connection: McpConnection;
  privileges: ConnectorPrivilegeFlags;
  pending: boolean;
  run: ReturnType<typeof useAction>['run'];
}) {
  const form = useForm<ConnectionValues>({
    defaultValues: connectionValuesOf(connection),
    resolver: (values, context, options) =>
      zodResolver(buildConnectionSchema(connection, privileges))(values, context, options),
  });

  const save = async (values: ConnectionValues) => {
    if (!connectionChanged(values, connection, privileges)) {
      toast.info('没有需要保存的修改');
      return;
    }
    let updated: McpConnection | undefined;
    const ok = await run(async () => {
      updated = await saveConnection(values, connection, privileges);
    }, '连接器已保存');
    if (ok) {
      form.reset(
        updated
          ? connectionValuesOf(updated)
          : {
              ...values,
              secret: '',
              headers: values.headers.map((h) => ({ name: h.name, saved: h.saved ?? 'secret' })),
            },
      );
    }
  };

  return (
    <FormProvider {...form}>
      <form id={BASIC_FORM_ID} onSubmit={form.handleSubmit(save)}>
        <ConnectionFields connection={connection} privileges={privileges} disabled={pending} />
      </form>
    </FormProvider>
  );
}

function ToolRow({
  connectionId,
  tool,
  canEdit,
  onSaved,
}: {
  connectionId: number;
  tool: McpConnectionTool;
  canEdit: boolean;
  onSaved: () => Promise<unknown>;
}) {
  const callability = callabilityOf(tool);
  const label = mcpToolDisplayName(tool);
  const showRemoteId = label !== tool.remote_name;
  const fallbackLabel =
    tool.annotations && typeof tool.annotations.title === 'string' && tool.annotations.title.trim()
      ? tool.annotations.title.trim()
      : tool.remote_name;
  const [editing, setEditing] = useState(false);
  const [draft, setDraft] = useState(tool.display_name ?? '');
  const [saving, setSaving] = useState(false);

  const startEdit = () => {
    setDraft(tool.display_name ?? '');
    setEditing(true);
  };

  const cancelEdit = () => {
    setDraft(tool.display_name ?? '');
    setEditing(false);
  };

  const saveEdit = async () => {
    if (tool.id == null) return;
    const nextValue = draft.trim() || null;
    const currentValue = tool.display_name?.trim() || null;
    if (nextValue === currentValue) {
      setEditing(false);
      return;
    }
    setSaving(true);
    try {
      await connectionApi.updateTool(connectionId, tool.id, { display_name: nextValue });
      toast.success('工具显示名称已保存');
      setEditing(false);
      await onSaved();
    } catch (err) {
      toast.error(err instanceof Error ? err.message : '保存失败');
    } finally {
      setSaving(false);
    }
  };

  return (
    <li className={cn('px-4 py-3', tool.enabled === false && 'opacity-55')}>
      {editing ? (
        <form
          className="flex flex-wrap items-center gap-2"
          onSubmit={(e) => {
            e.preventDefault();
            void saveEdit();
          }}
        >
          <Input
            value={draft}
            onChange={(e) => setDraft(e.target.value)}
            placeholder={fallbackLabel}
            maxLength={128}
            disabled={saving}
            autoFocus
            aria-label="工具显示名称"
            className="h-8 min-w-0 flex-1 text-xs"
            onKeyDown={(e) => {
              if (e.key === 'Escape') {
                e.preventDefault();
                cancelEdit();
              }
            }}
          />
          <Button type="submit" size="icon-xs" loading={saving} aria-label="保存工具显示名称">
            {!saving && <Check className="size-3.5" />}
          </Button>
          <Button
            type="button"
            variant="ghost"
            size="icon-xs"
            disabled={saving}
            onClick={cancelEdit}
            aria-label="取消编辑"
          >
            <X className="size-3.5" />
          </Button>
        </form>
      ) : (
        <div className="flex items-start justify-between gap-2">
          <div className="flex min-w-0 flex-wrap items-center gap-1.5 text-xs font-medium text-foreground">
            <span className={cn(!showRemoteId && 'font-mono')}>{label}</span>
            {showRemoteId && (
              <span className="font-mono text-[11px] font-normal text-muted-foreground">
                {tool.remote_name}
              </span>
            )}
            <EffectTag effect={toolEffectOf(tool)} />
            {tool.enabled !== false && callability && <CallabilityTag callability={callability} />}
            {tool.enabled === false && (
              <Badge
                variant="outline"
                className="border-border bg-muted font-normal text-muted-foreground"
              >
                已停用
              </Badge>
            )}
          </div>
          {canEdit && tool.id != null && (
            <Button
              type="button"
              variant="ghost"
              size="icon-xs"
              className="shrink-0 text-muted-foreground hover:text-foreground"
              onClick={startEdit}
              aria-label="编辑工具显示名称"
            >
              <Pencil className="size-3.5" />
            </Button>
          )}
        </div>
      )}
      {tool.description && (
        <p className="mt-1 line-clamp-2 text-xs text-muted-foreground">{tool.description}</p>
      )}
    </li>
  );
}
