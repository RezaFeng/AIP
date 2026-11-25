import { zodResolver } from '@hookform/resolvers/zod';
import { useMutation } from '@tanstack/react-query';
import { useEffect, useRef, useState } from 'react';
import { FormProvider, useForm } from 'react-hook-form';
import { toast } from 'sonner';
import { connectionApi, type McpConnection, type SyncItem } from '@/api/extensions';
import { EmptyState } from '@/components/EmptyState';
import { PaginationBar } from '@/components/PaginationBar';
import { Button } from '@/components/ui/button';
import { Checkbox } from '@/components/ui/checkbox';
import { Label } from '@/components/ui/label';
import {
  Sheet,
  SheetContent,
  SheetDescription,
  SheetFooter,
  SheetHeader,
  SheetTitle,
} from '@/components/ui/sheet';
import { usePagination } from '@/hooks/usePagination';
import { toggled } from '@/utils/set';
import { buildConnectionSchema, ConnectionFields } from './ConnectionFields';
import {
  connectionValuesOf,
  declaredEffect,
  TOOL_PAGE_SIZE,
  type ConnectionValues,
} from './connector';
import { EffectTag } from './EffectTag';
import {
  previewRemote,
  publishTools,
  saveConnection,
  useRefreshConnectors,
  type RemotePreview,
} from './queries';

interface Props {
  open: boolean;
  sessionKey: number;
  onOpenChange: (open: boolean) => void;
}

/**
 * 添加连接器：保存 MCP 连接后对比远端工具，勾选后批量发布。
 * 后端只能对已保存的连接发现工具；没有添加任何工具就关闭时，删除这里自动保存的连接。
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
  const refresh = useRefreshConnectors();
  const form = useForm<ConnectionValues>({
    resolver: zodResolver(buildConnectionSchema()),
    defaultValues: connectionValuesOf(),
  });
  const [preview, setPreview] = useState<RemotePreview>();
  const [selected, setSelected] = useState<Set<string>>(new Set());
  // 异步流程中读取最新的连接，不经过渲染
  const connection = useRef<McpConnection>(undefined);
  // 已保存到连接的表单值：未再修改时添加工具不必重新保存（密钥、Header 值只写，无法与连接比对）
  const savedValues = useRef('');
  const added = useRef(false);
  const cleaned = useRef(false);

  const cleanupOrphan = () => {
    const orphan = connection.current;
    if (orphan && !added.current && !cleaned.current) {
      cleaned.current = true;
      void connectionApi.remove(orphan.id).catch(() => undefined);
    }
  };

  useEffect(() => () => cleanupOrphan(), []);

  const handleClose = () => {
    cleanupOrphan();
    onClose();
  };

  const found = preview?.items.filter((i) => i.state === 'added') ?? [];
  const chosen = found.filter((t) => selected.has(t.remote_name));
  const { pageItems, pagination } = usePagination(found, TOOL_PAGE_SIZE);

  /** 按表单保存连接：首次新建，之后表单有修改时更新。 */
  const save = async (values: ConnectionValues) => {
    const snapshot = JSON.stringify(values);
    if (connection.current && snapshot === savedValues.current) return connection.current;
    connection.current = await saveConnection(values, connection.current);
    savedValues.current = snapshot;
    return connection.current;
  };

  const discover = useMutation({
    mutationFn: async (values: ConnectionValues) => previewRemote((await save(values)).id),
    onSuccess: (next) => {
      setPreview(next);
      // 默认选中全部远端新增的工具
      setSelected(new Set(next.items.filter((i) => i.state === 'added').map((i) => i.remote_name)));
    },
    onError: (error) => {
      toast.error(error.message);
    },
  });

  const create = useMutation({
    mutationFn: async (values: ConnectionValues) => {
      // 发现后可能又改了配置：连接版本变化时须重新对比再发布
      const target = await save(values);
      const current =
        preview?.connection_version === target.version
          ? preview
          : await connectionApi.syncPreview(target.id);
      const items = current.items.filter((i) =>
        chosen.some((c) => c.remote_name === i.remote_name),
      );
      const failures = await publishTools(target, current, items, values.visibility);
      return { failures, done: items.length - failures.length };
    },
    onSettled: refresh,
    onSuccess: ({ failures, done }) => {
      if (failures.length) {
        toast.warning(`已添加 ${done} 个工具，${failures.length} 个失败：${failures.join('；')}`, {
          duration: 8000,
        });
      } else {
        toast.success('连接器已添加');
      }
      // 至少添加了一个工具才保留连接并关闭
      if (done > 0) {
        added.current = true;
        onClose();
      }
    },
    onError: (error) => {
      toast.error(error.message);
    },
  });

  const selectAllState: boolean | 'indeterminate' =
    found.length > 0 && chosen.length === found.length
      ? true
      : chosen.length > 0
        ? 'indeterminate'
        : false;

  return (
    <>
      <SheetHeader className="border-b border-border px-6 py-4 pr-12">
        <SheetTitle>添加连接器</SheetTitle>
        <SheetDescription className="sr-only">
          配置 MCP 服务连接、发现工具并选择发布
        </SheetDescription>
      </SheetHeader>

      <div className="flex-1 overflow-y-auto px-6 py-6">
        <FormProvider {...form}>
          <form
            onSubmit={form.handleSubmit((values) => discover.mutate(values))}
            className="flex flex-col gap-4"
          >
            <ConnectionFields disabled={discover.isPending || create.isPending} />
            <div>
              <Button type="submit" variant="outline" loading={discover.isPending}>
                {preview ? '重新发现工具' : '连接并发现工具'}
              </Button>
            </div>
          </form>
        </FormProvider>

        {preview && (
          <section className="mt-6 flex flex-col gap-3">
            <div className="flex flex-wrap items-center justify-between gap-3">
              <h3 className="text-base font-semibold text-foreground">选择工具</h3>
              {found.length > 0 && (
                <Label className="cursor-pointer gap-2 font-normal text-foreground">
                  <Checkbox
                    checked={selectAllState === true}
                    indeterminate={selectAllState === 'indeterminate'}
                    onCheckedChange={(checked) =>
                      setSelected(new Set(checked === true ? found.map((t) => t.remote_name) : []))
                    }
                  />
                  <span>
                    全选 · 已选择 {chosen.length} / {found.length}
                  </span>
                </Label>
              )}
            </div>
            {found.length === 0 ? (
              <EmptyState compact description="该服务没有可用的工具" />
            ) : (
              <ul className="divide-y divide-border rounded-lg border border-border bg-card">
                {pageItems.map((tool) => (
                  <DiscoveredToolRow
                    key={tool.remote_name}
                    tool={tool}
                    description={preview.descriptions.get(tool.remote_name)}
                    checked={selected.has(tool.remote_name)}
                    onChange={(on) => setSelected((prev) => toggled(prev, tool.remote_name, on))}
                  />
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
          disabled={!chosen.length}
          loading={create.isPending}
          onClick={() => void form.handleSubmit((values) => create.mutate(values))()}
        >
          {chosen.length ? `添加 ${chosen.length} 个工具` : '添加工具'}
        </Button>
      </SheetFooter>
    </>
  );
}

interface RowProps {
  tool: SyncItem;
  description?: string;
  checked: boolean;
  onChange: (checked: boolean) => void;
}

/** 发现到的一个远端工具：勾选与读写属性（审批按连接器设置）。 */
function DiscoveredToolRow({ tool, description, checked, onChange }: RowProps) {
  return (
    <li className="flex items-center gap-3 px-4 py-3">
      <Checkbox
        checked={checked}
        onCheckedChange={(value) => onChange(value === true)}
        aria-label={`选择 ${tool.remote_name}`}
      />
      <div className="min-w-0 flex-1">
        <div className="flex flex-wrap items-center gap-2 font-mono text-xs font-medium text-foreground">
          <span>{tool.remote_name}</span>
          <EffectTag effect={declaredEffect(tool)} />
        </div>
        {description && (
          <p className="mt-1 line-clamp-2 text-xs text-muted-foreground">{description}</p>
        )}
      </div>
    </li>
  );
}
