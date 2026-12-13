import { zodResolver } from '@hookform/resolvers/zod';
import { AlertTriangle, RefreshCw } from 'lucide-react';
import { useState } from 'react';
import { FormProvider, useForm } from 'react-hook-form';
import { toast } from 'sonner';
import {
  connectionApi,
  type ConnectionApprovalMode,
  type McpConnection,
  type McpConnectionTool,
} from '@/api/extensions';
import { EmptyState } from '@/components/EmptyState';
import { InfoPanel, type InfoItem } from '@/components/InfoPanel';
import { PaginationBar } from '@/components/PaginationBar';
import { Alert, AlertTitle } from '@/components/ui/alert';
import { Badge } from '@/components/ui/badge';
import { Button } from '@/components/ui/button';
import {
  Sheet,
  SheetContent,
  SheetDescription,
  SheetFooter,
  SheetHeader,
  SheetTitle,
} from '@/components/ui/sheet';
import { Tabs, TabsList, TabsTrigger } from '@/components/ui/tabs';
import { useCurrentUser } from '@/features/auth/useCurrentUser';
import { useAction } from '@/hooks/useAction';
import { usePagination } from '@/hooks/usePagination';
import { cn } from '@/lib/utils';
import { VisibilityTag } from '../ExtensionsLayout';
import { CallabilityTag } from './CallabilityTag';
import { buildConnectionSchema, ConnectionFields } from './ConnectionFields';
import { ConnectorBindingSection } from './ConnectorBindingSection';
import {
  APPROVAL_MODE_LABELS,
  callabilityOf,
  connectionChanged,
  connectionValuesOf,
  hasPersonalBinding,
  TOOL_PAGE_SIZE,
  toolEffectOf,
  visibilityOf,
  type ConnectionValues,
} from './connector';
import { EffectTag } from './EffectTag';
import { saveConnection, useRefreshConnectors } from './queries';

export type ConnectorDrawerTab = 'basic' | 'binding' | 'tools';

interface Props {
  open: boolean;
  connection?: McpConnection;
  initialTab?: ConnectorDrawerTab;
  sessionKey: number;
  onOpenChange: (open: boolean) => void;
}

const BASIC_FORM_ID = 'connector-basic-form';

/** 连接器详情与编辑抽屉：所有者可编辑配置与同步工具；所有可见用户均可查看工具并在需要时完成个人绑定。 */
export function ConnectorDrawer({ open, connection, initialTab, sessionKey, onOpenChange }: Props) {
  return (
    <Sheet open={open} onOpenChange={onOpenChange}>
      <SheetContent side="right" className="w-full gap-0 p-0 sm:max-w-[640px]">
        {connection && (
          <ConnectorDrawerBody
            key={`${sessionKey}-${connection.id}`}
            connection={connection}
            initialTab={initialTab}
            onClose={() => onOpenChange(false)}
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
}: {
  connection: McpConnection;
  initialTab?: ConnectorDrawerTab;
  onClose: () => void;
}) {
  const { data: me } = useCurrentUser();
  const isAdmin = me?.role === 'admin';
  const canEdit = connection.can_edit !== false;
  const bindable = hasPersonalBinding(connection);
  const visibility = visibilityOf(connection);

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

  const approvalLabel =
    APPROVAL_MODE_LABELS[connection.approval_mode as ConnectionApprovalMode] ??
    connection.approval_mode;

  const summaryItems: InfoItem[] = [
    {
      key: 'visibility',
      label: '可见范围',
      value:
        visibility === 'public' ? (
          <VisibilityTag visibility="public" />
        ) : (
          <Badge
            variant="outline"
            className="border-[var(--nw-primary-border)] bg-[var(--nw-primary-subtle)] font-normal text-[var(--nw-type-accent)]"
          >
            共享授权
          </Badge>
        ),
    },
    { key: 'approval', label: '调用审批', value: approvalLabel },
    { key: 'status', label: '状态', value: stopped ? '已停用' : '已启用' },
  ];

  return (
    <>
      <SheetHeader className="border-b border-border px-6 py-4 pr-12">
        <div className="flex flex-wrap items-center gap-2">
          <SheetTitle>{connection.name}</SheetTitle>
          {visibility === 'public' || canEdit ? (
            <VisibilityTag visibility={visibility} />
          ) : (
            <Badge
              variant="outline"
              className="border-[var(--nw-primary-border)] bg-[var(--nw-primary-subtle)] font-normal text-[var(--nw-type-accent)]"
            >
              共享授权
            </Badge>
          )}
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
              isAdmin={isAdmin}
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
                <ToolRow key={tool.id ?? tool.remote_name} tool={tool} />
              ))}
            </ul>
          )}
          <PaginationBar size="sm" align="end" hideOnSinglePage {...pagination} />
        </section>
      </div>

      <SheetFooter className="flex-row justify-end gap-3 px-6 py-4">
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
      </SheetFooter>
    </>
  );
}

function ConnectorBasicForm({
  connection,
  isAdmin,
  pending,
  run,
}: {
  connection: McpConnection;
  isAdmin: boolean;
  pending: boolean;
  run: ReturnType<typeof useAction>['run'];
}) {
  const form = useForm<ConnectionValues>({
    defaultValues: connectionValuesOf(connection),
    resolver: (values, context, options) =>
      zodResolver(buildConnectionSchema(connection, isAdmin))(values, context, options),
  });

  const save = async (values: ConnectionValues) => {
    if (!connectionChanged(values, connection, isAdmin)) {
      toast.info('没有需要保存的修改');
      return;
    }
    let updated: McpConnection | undefined;
    const ok = await run(async () => {
      updated = await saveConnection(values, connection, isAdmin);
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
        <ConnectionFields connection={connection} isAdmin={isAdmin} disabled={pending} />
      </form>
    </FormProvider>
  );
}

function ToolRow({ tool }: { tool: McpConnectionTool }) {
  const callability = callabilityOf(tool);
  return (
    <li className={cn('px-4 py-3', tool.enabled === false && 'opacity-55')}>
      <div className="flex flex-wrap items-center gap-1.5 font-mono text-xs font-medium text-foreground">
        <span>{tool.remote_name}</span>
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
      {tool.description && (
        <p className="mt-1 line-clamp-2 text-xs text-muted-foreground">{tool.description}</p>
      )}
    </li>
  );
}
