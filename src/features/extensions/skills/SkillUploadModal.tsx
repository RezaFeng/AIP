import { useMutation } from '@tanstack/react-query';
import { FileArchive, X } from 'lucide-react';
import { useRef, useState, type DragEvent } from 'react';
import { toast } from 'sonner';
import type { SkillSummary } from '@/api/extensions';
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
import { cn } from '@/lib/utils';
import { formatBytes } from '@/utils/format';
import { importSkill, uploadVersion } from './publish';
import { useRefreshSkills } from './queries';

interface Props {
  open: boolean;
  /** 省略时导入新技能，否则为该技能上传新版本。 */
  skill?: SkillSummary;
  sessionKey: number;
  onOpenChange: (open: boolean) => void;
}

/** 导入技能 / 上传新版本：选择 ZIP 上传；失败时弹窗保留，可换文件重试。 */
export function SkillUploadModal({ open, skill, sessionKey, onOpenChange }: Props) {
  return (
    <Dialog open={open} onOpenChange={onOpenChange}>
      <DialogContent>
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
  const refresh = useRefreshSkills();
  const inputRef = useRef<HTMLInputElement>(null);
  const [file, setFile] = useState<File>();
  const [error, setError] = useState<string>();
  const [dragging, setDragging] = useState(false);

  const upload = useMutation({
    mutationFn: (targetFile: File) =>
      skill ? uploadVersion(skill, targetFile) : importSkill(targetFile),
    onSuccess: () => {
      toast.success(skill ? '新版本已上传' : '技能已导入');
      onClose();
      void refresh();
    },
    // 原因显示在文件框下方，重新选择文件后自动清除
    onError: (err) => setError(err.message),
  });

  const pickFile = (picked?: File | null) => {
    if (!picked) return;
    setFile(picked);
    setError(undefined);
  };

  const clearFile = () => {
    setFile(undefined);
    setError(undefined);
    if (inputRef.current) inputRef.current.value = '';
  };

  const onDrop = (e: DragEvent<HTMLButtonElement>) => {
    e.preventDefault();
    setDragging(false);
    pickFile(e.dataTransfer.files[0]);
  };

  const submit = () => {
    if (!file) {
      setError('请选择技能包');
      return;
    }
    if (!skill) {
      upload.mutate(file);
      return;
    }
    void confirmDialog({
      title: `覆盖技能“${skill.name}”？`,
      description: '上传后将替换当前内容，使用该技能的 AI员工重新保存后生效。',
      confirmText: '覆盖',
      onConfirm: () => {
        upload.mutate(file);
      },
    });
  };

  return (
    <>
      <DialogHeader>
        <DialogTitle>{skill ? `上传新版本 · ${skill.name}` : '导入技能'}</DialogTitle>
        <DialogDescription className="sr-only">
          选择包含 SKILL.md 的 ZIP 压缩包上传
        </DialogDescription>
      </DialogHeader>

      <div className="flex flex-col gap-3">
        <input
          ref={inputRef}
          type="file"
          accept=".zip"
          className="sr-only"
          onChange={(e) => pickFile(e.target.files?.[0])}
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
            'flex cursor-pointer flex-col items-center justify-center gap-2 rounded-lg border border-dashed border-border bg-muted/40 px-4 py-8 text-center transition-colors hover:border-primary/60 hover:bg-[var(--nw-primary-subtle)]/50 focus-visible:border-ring focus-visible:ring-[3px] focus-visible:ring-ring/50 focus-visible:outline-none',
            dragging && 'border-primary bg-[var(--nw-primary-subtle)]',
            error && 'border-destructive',
          )}
        >
          <FileArchive className="size-9 stroke-[1.5] text-primary" aria-hidden="true" />
          <span className="text-sm text-foreground">点击或拖入技能包（.zip，含 SKILL.md）</span>
        </button>

        {file && (
          <div className="flex items-center justify-between gap-2 rounded-md border border-border bg-muted px-3 py-2 text-sm">
            <span className="min-w-0 truncate font-medium text-foreground">{file.name}</span>
            <div className="flex shrink-0 items-center gap-2">
              <span className="text-xs text-muted-foreground">{formatBytes(file.size)}</span>
              <button
                type="button"
                disabled={upload.isPending}
                onClick={clearFile}
                aria-label="清除文件"
                className="cursor-pointer rounded p-0.5 text-muted-foreground hover:bg-accent hover:text-foreground"
              >
                <X className="size-3.5" />
              </button>
            </div>
          </div>
        )}

        {error && <p className="text-xs text-destructive">{error}</p>}
      </div>

      <DialogFooter>
        <Button type="button" variant="outline" disabled={upload.isPending} onClick={onClose}>
          取消
        </Button>
        <Button type="button" loading={upload.isPending} onClick={submit}>
          {skill ? '上传' : '导入'}
        </Button>
      </DialogFooter>
    </>
  );
}
