# -*- coding: utf-8 -*-
"""项目工作区跨域插件注册：向 agents / artifacts / runs / tools 注入零反向依赖扩展钩子。"""

from __future__ import annotations

from datetime import datetime
from typing import Any, Protocol

from loguru import logger
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.context_budget import estimate_tokens
from app.core.enums.artifact import ArtifactVisibility, WorkspaceFileSource
from app.core.enums.common import MessageRole
from app.core.enums.run import RunExecutionMode, RunState
from app.core.enums.tool import ToolAuthReason
from app.core.registry import PluginSlot
from app.core.settings import ArtifactStorageSettings, CodeSandboxSettings
from app.models.base import shanghai_now
from app.models.project import Project, ProjectFile
from app.models.provider import ModelCatalog
from app.models.run import AgentRun, AgentRunMessage
from app.schemas.blackboard import BlackboardSharedFileOut, build_topic_digest_payload, format_blackboard_file_line, format_blackboard_prompt_run_state
from app.schemas.project import ProjectFileOut
from app.services.agents.service import register_agent_deleted_listener
from app.services.artifacts.access import load_run_mandatory_mount_state, register_scoped_artifact_ids_provider
from app.services.artifacts.store import (
    compute_effective_latest_bytes,
    list_ready_deliverables_by_runs,
    pin_artifacts_retention,
    register_artifact_retention_provider,
)
from app.services.auth.approvals import register_approval_preview_provider
from app.services.auth.authorization import DomainExecutionFact, register_run_execution_fact_provider
from app.services.auth.identity import audit
from app.services.projects.files import (
    archive_artifact_to_project,
    find_owned_project,
    find_project_retained_artifact_ids,
    load_active_project_file_items,
    load_project_active_artifact_ids,
    partition_project_files_by_mount_budget,
)
from app.services.projects.service import clear_deleted_agent_from_projects
from app.services.projects.tool_source import (
    PIN_PROJECT_FILE_ENTRY,
    UPDATE_PROJECT_INSTRUCTIONS_ENTRY,
    ProjectToolSource,
    make_project_approval_preview_provider,
)
from app.services.runtime.contracts import (
    ContextDocumentItem,
    RunContextContribution,
    register_run_completion_hook,
    register_run_context_provider,
    register_run_execution_policy,
)
from app.services.runtime.lifecycle import TERMINAL_STATES, queue_blackboard_revision
from app.services.runtime.supervision import list_child_runs
from app.services.tools.bindings import register_tool_source

PROJECT_PLUGIN_NAME = "projects"


class ProjectSessionDigestUpdater(Protocol):
    async def __call__(
        self, db: AsyncSession, session_id: str, *, reply_seq: int | None = None, reply_preview: str | None = None, topic_digest: dict[str, Any] | None = None
    ) -> None: ...


_PROJECT_SESSION_DIGEST_UPDATER: PluginSlot[ProjectSessionDigestUpdater] = PluginSlot("projects.hooks.session_digest_updater")
_PROJECT_MAX_INPUT_BYTES_SLOT: PluginSlot[int] = PluginSlot("projects.hooks.max_input_bytes", default=CodeSandboxSettings().max_input_bytes)


def set_project_max_input_bytes(max_input_bytes: int) -> None:
    _PROJECT_MAX_INPUT_BYTES_SLOT.set(max(0, int(max_input_bytes)))


def get_project_max_input_bytes() -> int:
    val = _PROJECT_MAX_INPUT_BYTES_SLOT.get()
    return CodeSandboxSettings().max_input_bytes if val is None else int(val)


def register_project_session_digest_updater(updater: ProjectSessionDigestUpdater) -> None:
    _PROJECT_SESSION_DIGEST_UPDATER.set(updater)


def unregister_project_session_digest_updater() -> None:
    _PROJECT_SESSION_DIGEST_UPDATER.clear()


def _format_project_file_entry(i: ProjectFileOut) -> str:
    return format_blackboard_file_line(
        BlackboardSharedFileOut(
            artifact_id=i.artifact_id,
            filename=i.filename,
            sandbox_path=i.sandbox_path,
            version_no=i.version_no,
            producer_name=i.producer_name,
            producer_thread_id=None,
            media_type=i.media_type,
            byte_size=i.byte_size,
            change_summary=i.change_summary,
            note=i.note,
            updated_at=i.created_at,
        )
    )


def _unmounted_line(i: ProjectFileOut, reason: str) -> str:
    return f"- {i.filename}（file_id={i.artifact_id}，{i.byte_size} B，{reason}）"


def _add_doc(docs: list[ContextDocumentItem], pid: str, source: str, title: str, lines: list[str], suffix: str, ver: str) -> None:
    if lines:
        content = "\n".join(lines)
        docs.append(
            ContextDocumentItem(
                source=source,
                title=title,
                content=content,
                fragment_id=f"project:{pid}:{suffix}",
                source_version=ver,
                visibility_scope=f"project:{pid}",
                layer="L4",
                estimated_tokens=estimate_tokens(content),
            )
        )


async def _load_project_scoped_artifact_ids(db: AsyncSession, run: AgentRun) -> list[str] | None:
    return None if run.project_id is None else await load_project_active_artifact_ids(db, run.project_id, run.owner_id)


async def _project_run_context_provider(db: AsyncSession, run: AgentRun, *, catalog_model: ModelCatalog | None, resume: bool) -> list[RunContextContribution]:
    del catalog_model
    if run.project_id is None or (project := await find_owned_project(db, run.project_id, run.owner_id)) is None:
        return []
    file_items = await load_active_project_file_items(db, run.project_id, run.owner_id)
    if not resume and not file_items:
        return []
    max_bytes = get_project_max_input_bytes()
    mandatory_bytes, mandatory_ids = await load_run_mandatory_mount_state(db, run, max_input_bytes=max_bytes)
    mounted, unmounted = partition_project_files_by_mount_budget(file_items, max_bytes, reserved_bytes=mandatory_bytes, already_mounted_ids=mandatory_ids)
    docs: list[ContextDocumentItem] = []

    if not resume:
        ver = ",".join(f"{i.id}:v{getattr(i, 'version', 1)}" for i in file_items[:16]) or "v1"
        _add_doc(
            docs,
            project.id,
            "project_files",
            "项目工作区共享参考文件（已自动挂载至只读 /input 目录，按需使用 read_file 或代码沙箱读取）",
            [_format_project_file_entry(i) for i in mounted],
            "files",
            ver,
        )
        _add_doc(
            docs,
            project.id,
            "project_files_unmounted",
            "项目工作区中因超出沙箱挂载预算而未挂载至 /input 的文件（请勿假定它们存在于 /input 目录）",
            [_unmounted_line(i, "未挂载至 /input：项目共享文件总大小超出沙箱挂载上限") for i in unmounted],
            "files_unmounted",
            ver,
        )
        header = f"项目工作区共享文件（{project.name}）"
        guidance = "以上为当前项目工作区实际挂载至 /input 的共享参考文件索引（及超额未挂载说明），请仅对已挂载文件访问 /input 路径。"
    else:
        updated_ids: set[str] = set()
        if run.create_time is not None:
            rows = (
                await db.execute(
                    select(ProjectFile.id, ProjectFile.create_time, ProjectFile.update_time).where(
                        ProjectFile.project_id == run.project_id,
                        ProjectFile.owner_id == run.owner_id,
                        ProjectFile.is_latest.is_(True),
                        ProjectFile.removed_at.is_(None),
                        ProjectFile.is_deleted == 0,
                    )
                )
            ).all()
            updated_ids = {str(fid) for fid, ct, ut in rows if (ct and ct > run.create_time) or (ut and ut > run.create_time)}
        m_delta = [i for i in mounted if i.id in updated_ids]
        evicted, u_new = [i for i in unmounted if i.id not in updated_ids], [i for i in unmounted if i.id in updated_ids]
        ver = f"delta:{len(m_delta)}:{len(evicted)}:{len(u_new)}"
        _add_doc(
            docs,
            project.id,
            "project_files_delta",
            "挂起/恢复期间项目工作区新增或更新的共享参考文件（已挂载至 /input）",
            [_format_project_file_entry(i) for i in m_delta],
            "files_delta",
            ver,
        )
        ev_msg = (
            f"已从 /input 卸载/未挂载：受本轮必选附件或新增文件占用沙箱挂载预算（上限 {max_bytes} B）影响，当前不在 /input 目录中，请勿假定 /input/{{f}} 仍可读"
        )
        new_msg = f"未挂载至 /input：超出沙箱挂载体积上限（上限 {max_bytes} B），请勿假定 /input/{{f}} 存在"
        u_lines = [_unmounted_line(i, ev_msg.format(f=i.filename)) for i in evicted] + [_unmounted_line(i, new_msg.format(f=i.filename)) for i in u_new]
        _add_doc(
            docs,
            project.id,
            "project_files_unmounted_delta",
            "恢复时刻因超出沙箱挂载预算而已从 /input 卸载或未挂载的项目文件（请勿假定其仍在 /input 目录）",
            u_lines,
            "files_unmounted_delta",
            ver,
        )
        peer_runs = (
            await db.scalars(
                select(AgentRun)
                .where(
                    AgentRun.project_id == run.project_id,
                    AgentRun.owner_id == run.owner_id,
                    AgentRun.parent_run_id.is_(None),
                    AgentRun.id != run.id,
                    AgentRun.state.not_in(TERMINAL_STATES),
                    AgentRun.is_deleted == 0,
                )
                .order_by(AgentRun.create_time.desc(), AgentRun.id.desc())
            )
        ).all()
        p_lines = [
            f"- run_id={r.id} | session_id={r.session_id} | 状态={format_blackboard_prompt_run_state(r.state, r.active_interrupt_kind)[1]}"
            + (f" | 名称={r.display_name}" if r.display_name else "")
            for r in peer_runs
        ]
        _add_doc(
            docs, project.id, "project_active_tasks_delta", "项目工作区恢复时刻其他在途与排队任务动态", p_lines, "active_tasks_delta", f"tasks:{len(p_lines)}"
        )
        header, guidance = f"项目工作区恢复增量动态（{project.name}）", "以上为挂起/恢复期间项目工作区的新增共享文件与在途任务变化，请结合最新状态继续执行。"

    if not docs:
        return []
    scope = f"project:{project.id}"
    return [RunContextContribution(header=header, documents=tuple(docs), guidance=guidance, layer="L4", visibility_scope=scope, source_version=ver)]


async def _archive_runs_deliverables(
    db: AsyncSession,
    *,
    project: Project,
    owner_id: int,
    fallback_agent_id: int | None,
    source_type: WorkspaceFileSource,
    ordered_runs: list[AgentRun],
    max_input_bytes: int | None = None,
) -> list[str]:
    if not (deliverables_map := await list_ready_deliverables_by_runs(db, [r.id for r in ordered_runs])):
        return []
    budget = get_project_max_input_bytes() if max_input_bytes is None else max(0, int(max_input_bytes))
    active_rows = (
        await db.scalars(
            select(ProjectFile).where(
                ProjectFile.project_id == project.id,
                ProjectFile.owner_id == owner_id,
                ProjectFile.is_latest.is_(True),
                ProjectFile.removed_at.is_(None),
                ProjectFile.is_deleted == 0,
            )
        )
    ).all()
    eff_sizes = {r.filename: int(r.byte_size) for r in active_rows}
    archived_names, archived_ids = [], []
    for src_run in ordered_runs:
        for item in deliverables_map.get(src_run.id, ()):
            if item.get("visibility") != ArtifactVisibility.DELIVERABLE.value or not (aid := str(item.get("artifact_id") or "")):
                continue
            fname, bsize = str(item["filename"]), max(0, int(item.get("byte_size") or 0))
            if (next_total := compute_effective_latest_bytes(eff_sizes, {fname: bsize})) > budget:
                logger.warning(
                    "跳过超预算交付物自动归档 project_id={} run_id={} filename={} byte_size={} projected_total={} limit={}",
                    project.id,
                    src_run.id,
                    fname,
                    bsize,
                    next_total,
                    budget,
                )
                audit(db, "project.deliverable_archive_skipped_budget", actor_id=owner_id, target_id=None, subject=project.id)
                continue
            await archive_artifact_to_project(
                db,
                project_id=project.id,
                owner_id=owner_id,
                artifact_id=aid,
                filename=fname,
                media_type=str(item.get("media_type") or "application/octet-stream"),
                byte_size=bsize,
                source_type=source_type,
                producer_agent_id=src_run.agent_id if src_run.agent_id is not None else fallback_agent_id,
                run_id=src_run.id,
                pin_retention=False,
                project_locked=True,
            )
            eff_sizes[fname] = bsize
            archived_names.append(fname)
            archived_ids.append(aid)
    if archived_ids:
        await pin_artifacts_retention(db, owner_id, archived_ids)
    if archived_names:
        project.last_activity_at = shanghai_now(naive=True)
        await db.flush()
        queue_blackboard_revision(db, project_id=project.id)
    return archived_names


async def _project_run_completion_hook(
    db: AsyncSession, run: AgentRun, completed_at: datetime, *, artifact_settings: ArtifactStorageSettings | None = None
) -> None:
    del artifact_settings
    is_child = run.parent_run_id is not None
    anchor = await db.get(AgentRun, run.parent_run_id) if is_child else run
    if anchor is None or anchor.project_id is None or (is_child and anchor.state not in TERMINAL_STATES):
        return
    if (project := await find_owned_project(db, anchor.project_id, anchor.owner_id, for_update=True)) is None:
        return
    src_type = WorkspaceFileSource.AUTOMATION_GENERATED if anchor.automation_id is not None else WorkspaceFileSource.AGENT_GENERATED
    if is_child:
        ordered = [run]
    else:
        sync_children = [c for c in await list_child_runs(db, run.id) if c.execution_mode == RunExecutionMode.SYNC.value and c.state == RunState.COMPLETED]
        ordered = [*sync_children, run]
    archived_names = await _archive_runs_deliverables(
        db, project=project, owner_id=anchor.owner_id, fallback_agent_id=anchor.agent_id, source_type=src_type, ordered_runs=ordered
    )
    if is_child:
        return
    if run.session_id and (updater := _PROJECT_SESSION_DIGEST_UPDATER.get()) is not None:
        msg_rows = (
            await db.execute(select(AgentRunMessage.role, AgentRunMessage.content).where(AgentRunMessage.run_id == run.id, AgentRunMessage.is_deleted == 0))
        ).all()
        user_goal = next((str(c or "") for r, c in msg_rows if r == MessageRole.USER.value), "")
        answer = next((str(c or "") for r, c in msg_rows if r == MessageRole.ASSISTANT.value), "")
        if answer.strip() or archived_names:
            digest = build_topic_digest_payload(
                goal=user_goal or run.display_name or project.name, latest_conclusion=answer, key_artifacts=archived_names, updated_at=completed_at
            )
            await updater(db, run.session_id, reply_seq=None, reply_preview=" ".join(answer.strip().split())[:200] or None, topic_digest=digest)
            await db.flush()
    queue_blackboard_revision(db, session_id=run.session_id, project_id=run.project_id)


async def _project_run_execution_fact_provider(db: AsyncSession, run: AgentRun) -> DomainExecutionFact | None:
    if run.project_id is None:
        return None
    p = await find_owned_project(db, run.project_id, run.owner_id)
    if p is None or p.is_deleted != 0 or p.archived or int(p.tenant_id) != int(run.tenant_id):
        return DomainExecutionFact(allowed=False, denial_reason=ToolAuthReason.PROJECT_UNAVAILABLE, denial_message="所属项目工作区已归档、删除或无权访问")
    return DomainExecutionFact(allowed=True)


async def _project_run_execution_policy(db: AsyncSession, run: AgentRun) -> bool | None:
    fact = await _project_run_execution_fact_provider(db, run)
    return None if fact is None else fact.allowed


def register_project_plugins(*, max_input_bytes: int | None = None) -> None:
    if max_input_bytes is not None:
        set_project_max_input_bytes(max_input_bytes)
    register_agent_deleted_listener(PROJECT_PLUGIN_NAME, clear_deleted_agent_from_projects)
    register_scoped_artifact_ids_provider(PROJECT_PLUGIN_NAME, _load_project_scoped_artifact_ids)
    register_artifact_retention_provider(PROJECT_PLUGIN_NAME, find_project_retained_artifact_ids)
    register_run_context_provider(PROJECT_PLUGIN_NAME, _project_run_context_provider)
    register_run_completion_hook(PROJECT_PLUGIN_NAME, _project_run_completion_hook)
    register_run_execution_policy(PROJECT_PLUGIN_NAME, _project_run_execution_policy)
    register_run_execution_fact_provider(PROJECT_PLUGIN_NAME, _project_run_execution_fact_provider)
    register_tool_source(PROJECT_PLUGIN_NAME, ProjectToolSource())
    for entry in (UPDATE_PROJECT_INSTRUCTIONS_ENTRY, PIN_PROJECT_FILE_ENTRY):
        register_approval_preview_provider(entry.model_name, make_project_approval_preview_provider(entry.model_name))
