import { useMutation } from '@tanstack/react-query';
import { CheckCircle2, CircleAlert, FileArchive, X } from 'lucide-react';
import { useRef, useState, type DragEvent } from 'react';
import { toast } from 'sonner';
import {
  SKILL_MAX_IMPORT_FILES,
  skillDisplayName,
  type SkillBatchImportResult,
  type SkillSummary,
} from '@/api/extensions';
import type { AssetOwnerScope } from '@/api/governance';
import { confirmDialog } from '@/components/ConfirmDialog';
import { Button } from '@/components/ui/button';
import {
  Dialog,
  DialogContent,
  DialogDescription,
  DialogFooter,
  DialogHeader,
  DialogTitle,
} from '@/components/ui/dialog';
import { Label } from '@/components/ui/label';
import { RadioGroup, RadioGroupItem } from '@/components/ui/radio-group';
import { usePermissions } from '@/features/auth/permissions';
import { cn } from '@/lib/utils';
import { formatBytes } from '@/utils/format';
import { formatImportFailureDetail, importSkills, uploadVersion } from './publish';
import { useRefreshSkills } from './queries';

interface Props {
  open: boolean;
  /** 省略时支持多文件批量导入新技能，否则为该技能上传单个新版本。 */
  skill?: SkillSummary;
  sessionKey: number;
  onOpenChange: (open: boolean) => void;
}

function fileKey(file: File): string {
  return `${file.name}:${file.size}:${file.lastModified}`;
}

function isZipFile(file: File): boolean {
  return file.name.toLowerCase().endsWith('.zip');
}

/** 导入技能（多文件批量）/ 上传新版本（单文件）：失败或部分失败时保留弹窗展示明细。 */
export function SkillUploadDialog({ open, skill, sessionKey, onOpenChange }: Props) {
  return (
    <Dialog open={open} onOpenChange={onOpenChange}>
      <DialogContent className="sm:max-w-lg">
        <SkillUploadBody
          key={`${sessionKey}-${skill?.id ?? 'new'}`}
          skill={skill}
          onClose={() => onOpenChange(false)}
        />
      </DialogContent>
    </Dialog>
  );
}

function SkillUploadBody({ skill, onClose }: { skill?: SkillSummary; onClose: () => void }) {
  const isVersionUpload = Boolean(skill);
  const { isPlatformAdmin } = usePermissions();
  const refresh = useRefreshSkills();
  const inputRef = useRef<HTMLInputElement>(null);
  const [files, setFiles] = useState<File[]>([]);
  const [scope, setScope] = useState<AssetOwnerScope>('tenant');
  const [error, setError] = useState<string>();
  const [batchResult, setBatchResult] = useState<SkillBatchImportResult>();
  const [dragging, setDragging] = useState(false);

  const upload = useMutation({
    mutationFn: async (targetFiles: File[]): Promise<SkillBatchImportResult | null> => {
      if (skill) {
        await uploadVersion(skill, targetFiles[0]);
        return null;
      }
      return importSkills(targetFiles, isPlatformAdmin ? scope : 'tenant');
    },
    onSuccess: (result) => {
      if (isVersionUpload || !result) {
        toast.success('新版本已上传');
        onClose();
        void refresh();
        return;
      }

      const { items, failed } = result;
      if (items.length > 0) {
        void refresh();
      }

      if (failed.length === 0 && items.length > 0) {
        toast.success(items.length === 1 ? '技能已导入' : `已成功导入 ${items.length} 个技能`);
        onClose();
        return;
      }

      if (items.length > 0 && failed.length > 0) {
        toast.warning(`已导入 ${items.length} 个技能，${failed.length} 个失败`);
      }
      setFiles([]);
      setBatchResult(result);
    },
    onError: (err) => setError(err.message),
  });

  const pickFiles = (pickedList: FileList | File[] | null | undefined) => {
    if (!pickedList || pickedList.length === 0) return;
    const incoming = Array.from(pickedList);

    if (isVersionUpload) {
      const target = incoming[0];
      if (!isZipFile(target)) {
        setError('仅支持 .zip 格式的技能包');
        return;
      }
      setFiles([target]);
      setError(undefined);
      return;
    }

    const validZips = incoming.filter(isZipFile);
    const hasInvalid = validZips.length < incoming.length;
    if (validZips.length === 0) {
      setError('仅支持 .zip 格式的技能包');
      return;
    }

    setBatchResult(undefined);
    setFiles((prev) => {
      const seen = new Set(prev.map(fileKey));
      const merged = [...prev];
      for (const file of validZips) {
        const key = fileKey(file);
        if (!seen.has(key)) {
          seen.add(key);
          merged.push(file);
        }
      }
      if (merged.length > SKILL_MAX_IMPORT_FILES) {
        setError(`单次最多导入 ${SKILL_MAX_IMPORT_FILES} 个技能包`);
        return merged.slice(0, SKILL_MAX_IMPORT_FILES);
      }
      setError(hasInvalid ? '已忽略非 .zip 格式的文件' : undefined);
      return merged;
    });
  };

  const removeFile = (target: File) => {
    const key = fileKey(target);
    setFiles((prev) => prev.filter((f) => fileKey(f) !== key));
    setError(undefined);
  };

  const clearFiles = () => {
    setFiles([]);
    setError(undefined);
    if (inputRef.current) inputRef.current.value = '';
  };

  const onDrop = (e: DragEvent<HTMLButtonElement>) => {
    e.preventDefault();
    setDragging(false);
    pickFiles(e.dataTransfer.files);
  };

  const submit = () => {
    if (files.length === 0) {
      setError('请选择技能包');
      return;
    }
    if (!skill) {
      upload.mutate(files);
      return;
    }
    void confirmDialog({
      title: `为技能“${skillDisplayName(skill)}”上传新版本？`,
      description:
        '上传后将生成新版本：您本人关联的 AI员工会自动跟随最新有效版本；如已共享给他人，可在「发布与共享」中发布更新同步生效。',
      confirmText: '确认上传',
      onConfirm: () => {
        upload.mutate(files);
      },
    });
  };

  const showingResultOnly = !isVersionUpload && Boolean(batchResult) && files.length === 0;

  return (
    <>
      <DialogHeader>
        <DialogTitle>{skill ? `上传新版本 · ${skillDisplayName(skill)}` : '导入技能'}</DialogTitle>
        <DialogDescription className="sr-only">
          {isVersionUpload
            ? '选择包含 SKILL.md 的 ZIP 压缩包上传新版本'
            : `选择 1 至 ${SKILL_MAX_IMPORT_FILES} 个包含 SKILL.md 的 ZIP 压缩包批量导入`}
        </DialogDescription>
      </DialogHeader>

      <div className="flex min-w-0 flex-col gap-3">
        {!isVersionUpload && isPlatformAdmin && (
          <div className="flex flex-col gap-2">
            <Label>归属层级</Label>
            <RadioGroup
              value={scope}
              onValueChange={(v) => setScope(v as AssetOwnerScope)}
              className="flex flex-wrap gap-4"
            >
              <Label htmlFor="skill-import-scope-tenant" className="cursor-pointer font-normal">
                <RadioGroupItem id="skill-import-scope-tenant" value="tenant" />
                <span>当前单位</span>
              </Label>
              <Label htmlFor="skill-import-scope-platform" className="cursor-pointer font-normal">
                <RadioGroupItem id="skill-import-scope-platform" value="platform" />
                <span>平台级共享</span>
              </Label>
            </RadioGroup>
          </div>
        )}
        <input
          ref={inputRef}
          type="file"
          accept=".zip"
          multiple={!isVersionUpload}
          className="sr-only"
          onChange={(e) => {
            pickFiles(e.target.files);
            e.target.value = '';
          }}
        />
        <button
          type="button"
          disabled={upload.isPending}
          onClick={() => inputRef.current?.click()}
          onDragOver={(e) => {
            e.preventDefault();
            setDragging(true);
          }}
          onDragLeave={() => setDragging(false)}
          onDrop={onDrop}
          className={cn(
            'flex w-full min-w-0 cursor-pointer flex-col items-center justify-center gap-2 rounded-lg border border-dashed border-border bg-muted/40 px-4 py-7 text-center transition-colors hover:border-primary/60 hover:bg-[var(--nw-primary-subtle)]/50 focus-visible:border-ring focus-visible:ring-[3px] focus-visible:ring-ring/50 focus-visible:outline-none',
            dragging && 'border-primary bg-[var(--nw-primary-subtle)]',
            error && 'border-destructive',
          )}
        >
          <FileArchive className="size-9 stroke-[1.5] text-primary" aria-hidden="true" />
          <span className="text-sm text-foreground">
            {isVersionUpload
              ? '点击或拖入技能包（.zip，含 SKILL.md）'
              : `点击或拖入技能包（支持多选，最多 ${SKILL_MAX_IMPORT_FILES} 个 .zip）`}
          </span>
        </button>

        {files.length > 0 && (
          <div className="flex min-w-0 flex-col gap-1.5">
            {!isVersionUpload && (
              <div className="flex items-center justify-between text-xs text-muted-foreground">
                <span className="tabular-nums">
                  已选 {files.length} / {SKILL_MAX_IMPORT_FILES} 个
                </span>
                {files.length > 1 && (
                  <button
                    type="button"
                    disabled={upload.isPending}
                    onClick={clearFiles}
                    className="cursor-pointer text-muted-foreground hover:text-foreground"
                  >
                    清空
                  </button>
                )}
              </div>
            )}
            <div className="flex max-h-52 min-w-0 flex-col gap-1.5 overflow-y-auto">
              {files.map((file) => (
                <div
                  key={fileKey(file)}
                  data-skill-file={file.name}
                  className="flex min-w-0 items-center justify-between gap-2 rounded-md border border-border bg-muted px-3 py-2 text-sm"
                >
                  <span
                    title={file.name}
                    className="min-w-0 flex-1 truncate font-medium text-foreground"
                  >
                    {file.name}
                  </span>
                  <div className="flex shrink-0 items-center gap-2">
                    <span className="text-xs text-muted-foreground tabular-nums">
                      {formatBytes(file.size)}
                    </span>
                    <button
                      type="button"
                      disabled={upload.isPending}
                      onClick={() => removeFile(file)}
                      aria-label={`移除 ${file.name}`}
                      className="cursor-pointer rounded p-0.5 text-muted-foreground hover:bg-accent hover:text-foreground"
                    >
                      <X className="size-3.5" />
                    </button>
                  </div>
                </div>
              ))}
            </div>
          </div>
        )}

        {batchResult && <BatchImportResultPanel result={batchResult} />}

        {error && <p className="text-xs break-words text-destructive">{error}</p>}
      </div>

      <DialogFooter>
        {showingResultOnly ? (
          <Button type="button" onClick={onClose}>
            {batchResult && batchResult.items.length > 0 ? '完成' : '关闭'}
          </Button>
        ) : (
          <>
            <Button type="button" variant="outline" disabled={upload.isPending} onClick={onClose}>
              取消
            </Button>
            <Button type="button" loading={upload.isPending} onClick={submit}>
              {isVersionUpload ? '上传' : files.length > 1 ? `导入（${files.length}）` : '导入'}
            </Button>
          </>
        )}
      </DialogFooter>
    </>
  );
}

function BatchImportResultPanel({ result }: { result: SkillBatchImportResult }) {
  return (
    <div className="flex min-w-0 flex-col gap-2" data-batch-import-result>
      {result.items.length > 0 && (
        <div className="flex min-w-0 items-start gap-2 rounded-md border border-[var(--nw-success-border)] bg-[var(--nw-success-bg)] px-3 py-2 text-xs text-[var(--nw-success)]">
          <CheckCircle2 className="mt-0.5 size-3.5 shrink-0" />
          <div className="min-w-0 leading-relaxed break-words">
            已成功导入 {result.items.length} 个技能：{result.items.map((s) => s.name).join('、')}
          </div>
        </div>
      )}

      {result.failed.length > 0 && (
        <div className="flex max-h-44 min-w-0 flex-col gap-1.5 overflow-y-auto rounded-md border border-[var(--nw-error-border)] bg-[var(--nw-error-bg)] px-3 py-2">
          <div className="flex items-center gap-1.5 text-xs font-medium text-[var(--nw-error)]">
            <CircleAlert className="size-3.5 shrink-0" />
            <span>{result.failed.length} 个文件导入失败</span>
          </div>
          <ul className="flex min-w-0 flex-col gap-1 text-xs">
            {result.failed.map((item, idx) => (
              <li
                key={`${item.filename}-${idx}`}
                data-import-failed-item={item.filename}
                className="flex min-w-0 flex-col gap-0.5 text-foreground"
              >
                <span title={item.filename} className="truncate font-medium">
                  {item.filename}
                </span>
                <span className="break-words text-[var(--nw-error)]">
                  {formatImportFailureDetail(item)}
                </span>
              </li>
            ))}
          </ul>
        </div>
      )}
    </div>
  );
}
