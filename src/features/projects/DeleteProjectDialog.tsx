import { useState } from 'react';
import { projectApi, type Project } from '@/api/projects';
import { InfoPanel } from '@/components/InfoPanel';
import { Button } from '@/components/ui/button';
import { Checkbox } from '@/components/ui/checkbox';
import {
  Dialog,
  DialogContent,
  DialogDescription,
  DialogFooter,
  DialogHeader,
  DialogTitle,
} from '@/components/ui/dialog';
import { Label } from '@/components/ui/label';
import { useAction } from '@/hooks/useAction';
import { useProjectCache } from './queries';

interface Props {
  project: Project | null;
  onClose: () => void;
  onDeleted?: (project: Project, deletedSessions: boolean) => void;
}

export function DeleteProjectDialog({ project, onClose, onDeleted }: Props) {
  return (
    <Dialog open={Boolean(project)} onOpenChange={(open) => !open && onClose()}>
      <DialogContent className="sm:max-w-[440px]">
        {project && (
          <DeleteProjectBody
            key={`${project.id}-${project.version}`}
            project={project}
            onClose={onClose}
            onDeleted={onDeleted}
          />
        )}
      </DialogContent>
    </Dialog>
  );
}

function DeleteProjectBody({
  project,
  onClose,
  onDeleted,
}: {
  project: Project;
  onClose: () => void;
  onDeleted?: (project: Project, deletedSessions: boolean) => void;
}) {
  const [deleteSessions, setDeleteSessions] = useState(false);
  const cache = useProjectCache();
  const { run, pending } = useAction(cache.refreshAll);

  const handleConfirm = async () => {
    const ok = await run(
      () => projectApi.remove(project, deleteSessions),
      deleteSessions ? '项目及关联对话已删除' : '项目已删除，原有对话已移回默认工作区',
    );
    if (ok) {
      onDeleted?.(project, deleteSessions);
      onClose();
    }
  };

  return (
    <>
      <DialogHeader>
        <DialogTitle>删除项目「{project.name}」？</DialogTitle>
        <DialogDescription className="sr-only">
          确认删除该项目工作区及选择是否同时删除工作区内的对话
        </DialogDescription>
      </DialogHeader>

      <div className="flex flex-col gap-4">
        <InfoPanel
          items={[
            { label: '项目名称', value: project.name },
            { label: '包含对话', value: `${project.session_count ?? 0} 个` },
            { label: '共享文件', value: `${project.file_count ?? 0} 个` },
            { label: '活跃自动任务', value: `${project.active_automation_count ?? 0} 个` },
          ]}
        />

        {(project.session_count ?? 0) > 0 && (
          <div className="flex items-center gap-2.5 rounded-md border border-border px-3 py-2.5">
            <Checkbox
              id="delete-project-sessions"
              checked={deleteSessions}
              disabled={pending}
              onCheckedChange={(checked) => setDeleteSessions(checked === true)}
            />
            <Label
              htmlFor="delete-project-sessions"
              className="cursor-pointer text-sm font-normal text-foreground"
            >
              同时删除工作区内的 {project.session_count} 个对话（不勾选则移回默认工作区）
            </Label>
          </div>
        )}
      </div>

      <DialogFooter>
        <Button type="button" variant="outline" disabled={pending} onClick={onClose}>
          取消
        </Button>
        <Button
          type="button"
          variant="destructive"
          loading={pending}
          onClick={() => void handleConfirm()}
        >
          删除
        </Button>
      </DialogFooter>
    </>
  );
}
