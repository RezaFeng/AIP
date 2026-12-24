import { zodResolver } from '@hookform/resolvers/zod';
import { useMutation } from '@tanstack/react-query';
import { useEffect, useRef, useState } from 'react';
import { FormProvider, useForm } from 'react-hook-form';
import { toast } from 'sonner';
import {
  connectionApi,
  mcpToolDisplayName,
  type McpConnection,
  type McpConnectionTool,
  type McpSyncResult,
} from '@/api/extensions';
import { EmptyState } from '@/components/EmptyState';
import { PaginationBar } from '@/components/PaginationBar';
import { Button } from '@/components/ui/button';
import {
  Sheet,
  SheetContent,
  SheetDescription,
  SheetFooter,
  SheetHeader,
  SheetTitle,
} from '@/components/ui/sheet';
import { usePermissions } from '@/features/auth/permissions';
import { usePagination } from '@/hooks/usePagination';
import { buildConnectionSchema, ConnectionFields } from './ConnectionFields';
import {
  connectionValuesOf,
  TOOL_PAGE_SIZE,
  toolEffectOf,
  type ConnectionValues,
  type ConnectorPrivilegeFlags,
} from './connector';
import { EffectTag } from './EffectTag';
import { saveConnection, useRefreshConnectors } from './queries';

interface Props {
  open: boolean;
  sessionKey: number;
  onOpenChange: (open: boolean) => void;
}

/**
 * 添加连接器：保存连接后探测远端工具（dry_run），确认后一键同步入库。
 * 若未完成同步即关闭，自动清理临时创建的连接。
 */
export function AddConnectorDrawer({ open, sessionKey, onOpenChange }: Props) {
  return (
    <Sheet open={open} onOpenChange={onOpenChange}>
      <SheetContent side="right" className="w-full gap-0 p-0 sm:max-w-[640px]">
        <AddConnectorBody key={sessionKey} onClose={() => onOpenChange(false)} />
      </SheetContent>
    </Sheet>
  );
}

function AddConnectorBody({ onClose }: { onClose: () => void }) {
  const { isPlatformAdmin, canConfigureMcpIdentityPassthrough, canConfigureMcp4aPassthrough } =
    usePermissions();
  const privileges: ConnectorPrivilegeFlags = {
    isPlatformAdmin,
    canIdentityPassthrough: canConfigureMcpIdentityPassthrough,
    can4aPassthrough: canConfigureMcp4aPassthrough,
  };
  const refresh = useRefreshConnectors();
  const form = useForm<ConnectionValues>({
    resolver: (values, context, options) =>
      zodResolver(buildConnectionSchema(undefined, privileges))(values, context, options),
    defaultValues: connectionValuesOf(),
  });
  const [preview, setPreview] = useState<McpSyncResult>();
  const connection = useRef<McpConnection>(undefined);
  const savedValues = useRef('');
  const committed = useRef(false);
  const cleaned = useRef(false);

  const cleanupOrphan = () => {
    const orphan = connection.current;
    if (orphan && !committed.current && !cleaned.current) {
      cleaned.current = true;
      void connectionApi.remove(orphan).catch(() => undefined);
    }
  };

  useEffect(() => () => cleanupOrphan(), []);

  const handleClose = () => {
    cleanupOrphan();
    onClose();
  };

  const tools = preview?.tools ?? [];
  const { pageItems, pagination } = usePagination(tools, TOOL_PAGE_SIZE);

  const save = async (values: ConnectionValues) => {
    const snapshot = JSON.stringify({ values, privileges });
    if (connection.current && snapshot === savedValues.current) return connection.current;
    connection.current = await saveConnection(values, connection.current, privileges);
    savedValues.current = snapshot;
    return connection.current;
  };

  const probe = useMutation({
    mutationFn: async (values: ConnectionValues) =>
      connectionApi.sync((await save(values)).id, true),
    onSuccess: (next) => setPreview(next),
    onError: (error) => toast.error(error.message),
  });

  const commit = useMutation({
    mutationFn: async (values: ConnectionValues) => {
      const target = await save(values);
      return connectionApi.sync(target.id, false);
    },
    onSettled: refresh,
    onSuccess: (result) => {
      committed.current = true;
      toast.success(`连接器已添加，共同步 ${result.total} 个工具`);
      onClose();
    },
    onError: (error) => toast.error(error.message),
  });

  return (
    <>
      <SheetHeader className="border-b border-border px-6 py-4 pr-12">
        <SheetTitle>添加连接器</SheetTitle>
        <SheetDescription className="sr-only">
          配置远端服务连接、探测并同步工具目录
        </SheetDescription>
      </SheetHeader>

      <div className="flex-1 overflow-y-auto px-6 py-6">
        <FormProvider {...form}>
          <form
            onSubmit={form.handleSubmit((values) => probe.mutate(values))}
            className="flex flex-col gap-4"
          >
            <ConnectionFields
              privileges={privileges}
              disabled={probe.isPending || commit.isPending}
            />
            <div>
              <Button type="submit" variant="outline" loading={probe.isPending}>
                {preview ? '重新探测工具' : '连接并探测工具'}
              </Button>
            </div>
          </form>
        </FormProvider>

        {preview && (
          <section className="mt-6 flex flex-col gap-3">
            <h3 className="text-base font-semibold text-foreground">
              已发现工具（{tools.length}）
            </h3>
            {tools.length === 0 ? (
              <EmptyState compact description="该服务没有可用的工具" />
            ) : (
              <ul className="divide-y divide-border rounded-lg border border-border bg-card">
                {pageItems.map((tool) => (
                  <DiscoveredToolRow key={tool.remote_name} tool={tool} />
                ))}
              </ul>
            )}
            <PaginationBar size="sm" align="end" hideOnSinglePage {...pagination} />
          </section>
        )}
      </div>

      <SheetFooter className="flex-row justify-end gap-3 px-6 py-4">
        <Button type="button" variant="outline" onClick={handleClose}>
          取消
        </Button>
        <Button
          type="button"
          disabled={!preview || tools.length === 0}
          loading={commit.isPending}
          onClick={() => void form.handleSubmit((values) => commit.mutate(values))()}
        >
          {tools.length > 0 ? `同步 ${tools.length} 个工具并保存` : '同步并保存'}
        </Button>
      </SheetFooter>
    </>
  );
}

function DiscoveredToolRow({ tool }: { tool: McpConnectionTool }) {
  const label = mcpToolDisplayName(tool);
  const showRemoteId = label !== tool.remote_name;
  return (
    <li className="px-4 py-3">
      <div className="flex flex-wrap items-center gap-2 text-xs font-medium text-foreground">
        <span className={showRemoteId ? undefined : 'font-mono'}>{label}</span>
        {showRemoteId && (
          <span className="font-mono text-[11px] font-normal text-muted-foreground">
            {tool.remote_name}
          </span>
        )}
        <EffectTag effect={toolEffectOf(tool)} />
      </div>
      {tool.description && (
        <p className="mt-1 line-clamp-2 text-xs text-muted-foreground">{tool.description}</p>
      )}
    </li>
  );
}
