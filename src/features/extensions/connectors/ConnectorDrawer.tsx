import { zodResolver } from '@hookform/resolvers/zod';
import { AlertTriangle, RefreshCw } from 'lucide-react';
import { useState } from 'react';
import { FormProvider, useForm } from 'react-hook-form';
import { toast } from 'sonner';
import { connectionApi, type McpConnection, type McpConnectionTool } from '@/api/extensions';
import { EmptyState } from '@/components/EmptyState';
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
import { useAction } from '@/hooks/useAction';
import { usePagination } from '@/hooks/usePagination';
import { cn } from '@/lib/utils';
import { CallabilityTag } from './CallabilityTag';
import { buildConnectionSchema, ConnectionFields } from './ConnectionFields';
import {
  callabilityOf,
  connectionChanged,
  connectionValuesOf,
  TOOL_PAGE_SIZE,
  toolEffectOf,
  type ConnectionValues,
} from './connector';
import { EffectTag } from './EffectTag';
import { saveConnection, useRefreshConnectors } from './queries';

interface Props {
  open: boolean;
  connection?: McpConnection;
  sessionKey: number;
  onOpenChange: (open: boolean) => void;
}

type TabKey = 'basic' | 'tools';

const BASIC_FORM_ID = 'connector-basic-form';

/** 编辑连接器：基础信息配置 + 只读工具目录与一键同步。 */
export function ConnectorDrawer({ open, connection, sessionKey, onOpenChange }: Props) {
  return (
    <Sheet open={open} onOpenChange={onOpenChange}>
      <SheetContent side="right" className="w-full gap-0 p-0 sm:max-w-[640px]">
        {connection && (
          <ConnectorDrawerBody
            key={`${sessionKey}-${connection.id}`}
            connection={connection}
            onClose={() => onOpenChange(false)}
          />
        )}
      </SheetContent>
    </Sheet>
  );
}

function ConnectorDrawerBody({
  connection,
  onClose,
}: {
  connection: McpConnection;
  onClose: () => void;
}) {
  const refresh = useRefreshConnectors();
  const { run, pending } = useAction(refresh);
  const form = useForm<ConnectionValues>({
    defaultValues: connectionValuesOf(connection),
    resolver: (values, context, options) =>
      zodResolver(buildConnectionSchema(connection))(values, context, options),
  });
  const [tab, setTab] = useState<TabKey>('basic');

  const stopped = !connection.enabled;
  const tools = connection.tools ?? [];
  const { pageItems, pagination } = usePagination(tools, TOOL_PAGE_SIZE);

  const save = async (values: ConnectionValues) => {
    if (!connectionChanged(values, connection)) {
      toast.info('没有需要保存的修改');
      return;
    }
    const ok = await run(() => saveConnection(values, connection), '连接器已保存');
    if (ok) {
      form.reset({
        ...values,
        secret: '',
        headers: values.headers.map((h) => ({ name: h.name, saved: h.saved ?? 'secret' })),
      });
    }
  };

  const syncRemote = () =>
    void run(() => connectionApi.sync(connection.id, false), '已同步远端工具目录');

  return (
    <>
      <SheetHeader className="border-b border-border px-6 py-4 pr-12">
        <SheetTitle>{connection.name}</SheetTitle>
        <SheetDescription className="sr-only">
          编辑连接器配置并查看已同步的工具目录
        </SheetDescription>
      </SheetHeader>

      <div className="flex-1 overflow-y-auto px-6 py-6">
        <Tabs value={tab} onValueChange={(next) => setTab(next as TabKey)}>
          <TabsList variant="line" className="mb-6">
            <TabsTrigger value="basic">基础信息</TabsTrigger>
            <TabsTrigger value="tools">工具（{tools.length}）</TabsTrigger>
          </TabsList>
        </Tabs>

        <div className={cn(tab !== 'basic' && 'hidden')}>
          <FormProvider {...form}>
            <form id={BASIC_FORM_ID} onSubmit={form.handleSubmit(save)}>
              <ConnectionFields connection={connection} disabled={pending} />
            </form>
          </FormProvider>
        </div>

        <section className={cn('flex flex-col gap-3', tab !== 'tools' && 'hidden')}>
          {stopped ? (
            <Alert className="border-[var(--nw-warning-border)] bg-[var(--nw-warning-bg)] text-foreground">
              <AlertTriangle className="text-[var(--nw-warning)]" />
              <AlertTitle className="line-clamp-none">
                连接器已停用，在基础信息中启用后才能调用与同步工具
              </AlertTitle>
            </Alert>
          ) : (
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
          )}

          {tools.length === 0 ? (
            <EmptyState compact description="暂无已同步工具，请点击右上角同步远端工具" />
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
        {tab === 'basic' ? (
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
