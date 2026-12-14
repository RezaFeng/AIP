import { LoaderCircle } from 'lucide-react';
import { useCallback, useEffect, useMemo, useRef, useState } from 'react';
import type { StandardModel } from '@/api/models';
import {
  Combobox,
  ComboboxContent,
  ComboboxEmpty,
  ComboboxInput,
  ComboboxItem,
  ComboboxList,
  useComboboxAnchor,
} from '@/components/ui/combobox';
import { formatContextLength } from './labels';
import { useStandardModelDetail, useStandardModels } from './queries';

interface Props {
  id?: string;
  value: string | null;
  onChange: (canonicalId: string | null, selected: StandardModel | null) => void;
  onResolvedSpec?: (spec: StandardModel | null) => void;
  disabled?: boolean;
  invalid?: boolean;
}

function fallbackSpec(canonicalId: string): StandardModel {
  const sep = canonicalId.indexOf(':');
  return {
    canonical_id: canonicalId,
    provider_id: sep > 0 ? canonicalId.slice(0, sep) : '',
    model_id: sep > 0 ? canonicalId.slice(sep + 1) : canonicalId,
    display_name: canonicalId,
    context_window: null,
  };
}

/** 标准模型目录远程搜索单选下拉（服务端 q 检索 + 200ms 防抖）。 */
export function StandardModelCombobox({
  id,
  value,
  onChange,
  onResolvedSpec,
  disabled = false,
  invalid = false,
}: Props) {
  const containerRef = useRef<HTMLDivElement>(null);
  const anchorRef = useComboboxAnchor();
  const [open, setOpen] = useState(false);
  const [searchText, setSearchText] = useState('');
  const [debouncedQuery, setDebouncedQuery] = useState('');
  const [pickedSpec, setPickedSpec] = useState<StandardModel | null>(null);

  useEffect(() => {
    const trimmed = searchText.trim();
    if (!trimmed) return;
    const timer = window.setTimeout(() => setDebouncedQuery(trimmed), 200);
    return () => window.clearTimeout(timer);
  }, [searchText]);

  const effectiveQuery = searchText.trim() ? debouncedQuery : '';
  const needDetail = Boolean(value && pickedSpec?.canonical_id !== value);
  const detailQuery = useStandardModelDetail(needDetail ? value : null);
  const listQuery = useStandardModels(effectiveQuery, open);

  const resolvedSpec: StandardModel | null = useMemo(() => {
    if (!value) return null;
    if (pickedSpec?.canonical_id === value) return pickedSpec;
    if (detailQuery.data?.canonical_id === value) return detailQuery.data;
    return null;
  }, [value, pickedSpec, detailQuery.data]);

  useEffect(() => {
    onResolvedSpec?.(resolvedSpec);
  }, [resolvedSpec, onResolvedSpec]);

  const selectedItem = useMemo<StandardModel | null>(() => {
    if (!value) return null;
    return resolvedSpec ?? fallbackSpec(value);
  }, [value, resolvedSpec]);

  const items = useMemo<StandardModel[]>(() => {
    const list = listQuery.data ?? [];
    if (!effectiveQuery && selectedItem) {
      const exists = list.some((item) => item.canonical_id === selectedItem.canonical_id);
      return exists ? list : [selectedItem, ...list];
    }
    return list;
  }, [listQuery.data, effectiveQuery, selectedItem]);

  const itemToStringLabel = useCallback((item: StandardModel) => item.canonical_id, []);
  const isItemEqualToValue = useCallback(
    (a: StandardModel, b: StandardModel) => a.canonical_id === b.canonical_id,
    [],
  );

  return (
    <div ref={containerRef} className="relative w-full">
      <Combobox
        disabled={disabled}
        open={open}
        onOpenChange={(nextOpen) => {
          setOpen(nextOpen);
          if (!nextOpen) {
            setSearchText('');
            setDebouncedQuery('');
          }
        }}
        items={items}
        value={selectedItem}
        onValueChange={(next) => {
          setPickedSpec(next ?? null);
          onChange(next?.canonical_id ?? null, next ?? null);
        }}
        onInputValueChange={(next, details) => {
          if (details.reason === 'input-change') {
            setSearchText(next);
          } else if (details.reason === 'input-clear' || details.reason === 'clear-press') {
            setSearchText('');
            setDebouncedQuery('');
          }
        }}
        itemToStringLabel={itemToStringLabel}
        isItemEqualToValue={isItemEqualToValue}
        filter={null}
      >
        <ComboboxInput
          id={id}
          groupRef={anchorRef}
          disabled={disabled}
          showClear
          aria-invalid={invalid}
          placeholder="检索标准模型（如 openai:gpt-5）"
        >
          {open && listQuery.isFetching && (
            <LoaderCircle
              aria-hidden="true"
              className="size-3.5 shrink-0 animate-spin text-muted-foreground motion-reduce:animate-none"
            />
          )}
        </ComboboxInput>

        <ComboboxContent
          anchor={anchorRef}
          container={containerRef}
          className="w-[min(360px,calc(100vw-2rem))]"
        >
          <ComboboxEmpty>
            {listQuery.isFetching ? '正在检索标准模型…' : '未找到匹配的标准模型'}
          </ComboboxEmpty>
          <ComboboxList>
            {(item: StandardModel) => (
              <ComboboxItem key={item.canonical_id} value={item}>
                <div className="min-w-0 flex-1">
                  <div className="flex items-center justify-between gap-2">
                    <span className="truncate font-medium text-foreground">
                      {item.display_name}
                    </span>
                    <span className="shrink-0 font-mono text-xs text-muted-foreground tabular-nums">
                      {formatContextLength(item.context_window)}
                    </span>
                  </div>
                  <div className="truncate font-mono text-xs text-muted-foreground">
                    {item.canonical_id}
                  </div>
                </div>
              </ComboboxItem>
            )}
          </ComboboxList>
        </ComboboxContent>
      </Combobox>
    </div>
  );
}
