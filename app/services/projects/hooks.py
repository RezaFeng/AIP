# -*- coding: utf-8 -*-
"""项目工作区跨域插件注册：向 agents / artifacts / runs / tools 注入零反向依赖扩展钩子。"""

from __future__ import annotations

from datetime import datetime
from typing import Any, Protocol

from loguru import logger
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from app.services.auth.identity import audit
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
from app.schemas.blackboard import (
    BlackboardSharedFileOut,
    build_topic_digest_payload,
    format_blackboard_file_line,
    format_blackboard_prompt_run_state,
)
from app.schemas.project import ProjectFileOut
from app.services.agents.service import register_agent_deleted_listener
from app.services.artifacts.access import (
    load_run_mandatory_mount_state,
    register_scoped_artifact_ids_provider,
)
from app.services.artifacts.store import (
    compute_effective_latest_bytes,
    list_ready_deliverables_by_runs,
    pin_artifacts_retention,
    register_artifact_retention_provider,
)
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
from app.services.auth.approvals import register_approval_preview_provider
from app.services.auth.authorization import DomainExecutionFact, register_run_execution_fact_provider
from app.services.tools.bindings import register_tool_source

PROJECT_PLUGIN_NAME = "projects"


class ProjectSessionDigestUpdater(Protocol):
    """项目会话滚动摘要持久化回调协议（零反向依赖 sessions 域）。"""

    async def __call__(
        self,
        db: AsyncSession,
        session_id: str,
        *,
        reply_seq: int | None = None,
        reply_preview: str | None = None,
        topic_digest: dict[str, Any] | None = None,
    ) -> None: ...


_PROJECT_SESSION_DIGEST_UPDATER: PluginSlot[ProjectSessionDigestUpdater] = PluginSlot(
    "projects.hooks.session_digest_updater"
)
_PROJECT_MAX_INPUT_BYTES_SLOT: PluginSlot[int] = PluginSlot(
    "projects.hooks.max_input_bytes",
    default=CodeSandboxSettings().max_input_bytes,
)


def set_project_max_input_bytes(max_input_bytes: int) -> None:
    """配置项目工作区自动归档与 /input 挂载提示共享的总字节上限（单一真相源，受全局注册表冻结保护）。"""
    _PROJECT_MAX_INPUT_BYTES_SLOT.set(max(0, int(max_input_bytes)))


def get_project_max_input_bytes() -> int:
    val = _PROJECT_MAX_INPUT_BYTES_SLOT.get()
    return CodeSandboxSettings().max_input_bytes if val is None else int(val)


def register_project_session_digest_updater(updater: ProjectSessionDigestUpdater) -> None:
    """注册项目会话滚动摘要持久化回调（由会话域或启动装配层挂载 `update_session_reply_digest`）。"""
    _PROJECT_SESSION_DIGEST_UPDATER.set(updater)


def unregister_project_session_digest_updater() -> None:
    """注销项目会话滚动摘要持久化回调。"""
    _PROJECT_SESSION_DIGEST_UPDATER.clear()


async def _load_project_peer_active_lines(
    db: AsyncSession,
    *,
    project_id: str,
    owner_id: int,
    exclude_run_id: str,
) -> list[str]:
    active_runs = list(
        (
            await db.scalars(
                select(AgentRun)
                .where(
                    AgentRun.project_id == project_id,
                    AgentRun.owner_id == owner_id,
                    AgentRun.parent_run_id.is_(None),
                    AgentRun.id != exclude_run_id,
                    AgentRun.state.not_in(TERMINAL_STATES),
                    AgentRun.is_deleted == 0,
                )
                .order_by(AgentRun.create_time.desc(), AgentRun.id.desc())
            )
        ).all()
    )
    if not active_runs:
        return []
    return [
        f"- run_id={r.id} | session_id={r.session_id} | 状态={format_blackboard_prompt_run_state(r.state, r.active_interrupt_kind)[1]}"
        + (f" | 名称={r.display_name}" if r.display_name else "")
        for r in active_runs
    ]


def _format_project_file_entry(item: ProjectFileOut) -> str:
    return format_blackboard_file_line(
        BlackboardSharedFileOut(
            artifact_id=item.artifact_id,
            filename=item.filename,
            sandbox_path=item.sandbox_path,
            version_no=item.version_no,
            producer_name=item.producer_name,
            producer_thread_id=None,
            media_type=item.media_type,
            byte_size=item.byte_size,
            change_summary=item.change_summary,
            note=item.note,
            updated_at=item.created_at,
        )
    )


async def _load_project_scoped_artifact_ids(db: AsyncSession, run: AgentRun) -> list[str] | None:
    """为项目工作区运行提供共享参考文件作用域（非项目运行返回 None 交由其他提供方处理）。"""
    if run.project_id is None:
        return None
    return await load_project_active_artifact_ids(db, run.project_id, run.owner_id)


async def _project_run_context_provider(
    db: AsyncSession,
    run: AgentRun,
    *,
    catalog_model: ModelCatalog | None,
    resume: bool,
) -> list[RunContextContribution]:
    """向项目工作区运行输出带层级与估算成本元数据的共享文件索引片段，交由 L0-L5 单遍预算器统一裁剪。"""
    del catalog_model
    if run.project_id is None:
        return []
    project = await find_owned_project(db, run.project_id, run.owner_id)
    if project is None:
        return []

    if resume:
        delta_docs: list[ContextDocumentItem] = []
        since_ts = run.create_time
        updated_file_ids: set[str] = set()
        if since_ts is not None:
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
            updated_file_ids = {
                str(fid)
                for fid, ctime, utime in rows
                if (ctime is not None and ctime > since_ts) or (utime is not None and utime > since_ts)
            }
        file_items = await load_active_project_file_items(db, run.project_id, run.owner_id)
        max_input_bytes = get_project_max_input_bytes()
        mandatory_bytes, mandatory_ids = await load_run_mandatory_mount_state(
            db,
            run,
            max_input_bytes=max_input_bytes,
        )
        mounted_items, unmounted_items = partition_project_files_by_mount_budget(
            file_items,
            max_input_bytes,
            reserved_bytes=mandatory_bytes,
            already_mounted_ids=mandatory_ids,
        )
        mounted_delta = [item for item in mounted_items if item.id in updated_file_ids]
        evicted_existing = [item for item in unmounted_items if item.id not in updated_file_ids]
        unmounted_new = [item for item in unmounted_items if item.id in updated_file_ids]
        delta_ver = f"delta:{len(mounted_delta)}:{len(evicted_existing)}:{len(unmounted_new)}"
        if mounted_delta:
            delta_content = "\n".join(_format_project_file_entry(item) for item in mounted_delta)
            delta_docs.append(
                ContextDocumentItem(
                    source="project_files_delta",
                    title="挂起/恢复期间项目工作区新增或更新的共享参考文件（已挂载至 /input）",
                    content=delta_content,
                    fragment_id=f"project:{project.id}:files_delta",
                    source_version=delta_ver,
                    visibility_scope=f"project:{project.id}",
                    layer="L4",
                    estimated_tokens=estimate_tokens(delta_content),
                )
            )
        if unmounted_items:
            unmounted_lines: list[str] = []
            for item in evicted_existing:
                unmounted_lines.append(
                    f"- {item.filename}（file_id={item.artifact_id}，{item.byte_size} B，已从 /input 卸载/未挂载："
                    f"受本轮必选附件或新增文件占用沙箱挂载预算（上限 {max_input_bytes} B）影响，"
                    f"当前不在 /input 目录中，请勿假定 /input/{item.filename} 仍可读）"
                )
            for item in unmounted_new:
                unmounted_lines.append(
                    f"- {item.filename}（file_id={item.artifact_id}，{item.byte_size} B，未挂载至 /input："
                    f"超出沙箱挂载体积上限（上限 {max_input_bytes} B），请勿假定 /input/{item.filename} 存在）"
                )
            unmounted_content = "\n".join(unmounted_lines)
            delta_docs.append(
                ContextDocumentItem(
                    source="project_files_unmounted_delta",
                    title="恢复时刻因超出沙箱挂载预算而已从 /input 卸载或未挂载的项目文件（请勿假定其仍在 /input 目录）",
                    content=unmounted_content,
                    fragment_id=f"project:{project.id}:files_unmounted_delta",
                    source_version=delta_ver,
                    visibility_scope=f"project:{project.id}",
                    layer="L4",
                    estimated_tokens=estimate_tokens(unmounted_content),
                )
            )
        peer_lines = await _load_project_peer_active_lines(
            db,
            project_id=run.project_id,
            owner_id=run.owner_id,
            exclude_run_id=run.id,
        )
        if peer_lines:
            peer_content = "\n".join(peer_lines)
            delta_docs.append(
                ContextDocumentItem(
                    source="project_active_tasks_delta",
                    title="项目工作区恢复时刻其他在途与排队任务动态",
                    content=peer_content,
                    fragment_id=f"project:{project.id}:active_tasks_delta",
                    source_version=f"tasks:{len(peer_lines)}",
                    visibility_scope=f"project:{project.id}",
                    layer="L4",
                    estimated_tokens=estimate_tokens(peer_content),
                )
            )
        if not delta_docs:
            return []
        return [
            RunContextContribution(
                header=f"项目工作区恢复增量动态（{project.name}）",
                documents=tuple(delta_docs),
                guidance="以上为挂起/恢复期间项目工作区的新增共享文件与在途任务变化，请结合最新状态继续执行。",
                layer="L4",
                visibility_scope=f"project:{project.id}",
                source_version=delta_ver,
            )
        ]

    file_items = await load_active_project_file_items(db, run.project_id, run.owner_id)
    if not file_items:
        return []
    max_input_bytes = get_project_max_input_bytes()
    mandatory_bytes, mandatory_ids = await load_run_mandatory_mount_state(
        db,
        run,
        max_input_bytes=max_input_bytes,
    )
    mounted_items, unmounted_items = partition_project_files_by_mount_budget(
        file_items,
        max_input_bytes,
        reserved_bytes=mandatory_bytes,
        already_mounted_ids=mandatory_ids,
    )
    docs: list[ContextDocumentItem] = []
    version_sig = ",".join(f"{item.id}:v{getattr(item, 'version', 1)}" for item in file_items[:16])
    if mounted_items:
        mounted_content = "\n".join(_format_project_file_entry(item) for item in mounted_items)
        docs.append(
            ContextDocumentItem(
                source="project_files",
                title="项目工作区共享参考文件（已自动挂载至只读 /input 目录，按需使用 read_file 或代码沙箱读取）",
                content=mounted_content,
                fragment_id=f"project:{project.id}:files",
                source_version=version_sig or "v1",
                visibility_scope=f"project:{project.id}",
                layer="L4",
                estimated_tokens=estimate_tokens(mounted_content),
            )
        )
    if unmounted_items:
        unmounted_lines = [
            f"- {item.filename}（file_id={item.artifact_id}，{item.byte_size} B，未挂载至 /input：项目共享文件总大小超出沙箱挂载上限）"
            for item in unmounted_items
        ]
        unmounted_content = "\n".join(unmounted_lines)
        docs.append(
            ContextDocumentItem(
                source="project_files_unmounted",
                title="项目工作区中因超出沙箱挂载预算而未挂载至 /input 的文件（请勿假定它们存在于 /input 目录）",
                content=unmounted_content,
                fragment_id=f"project:{project.id}:files_unmounted",
                source_version=version_sig or "v1",
                visibility_scope=f"project:{project.id}",
                layer="L4",
                estimated_tokens=estimate_tokens(unmounted_content),
            )
        )
    if not docs:
        return []
    return [
        RunContextContribution(
            header=f"项目工作区共享文件（{project.name}）",
            documents=tuple(docs),
            guidance="以上为当前项目工作区实际挂载至 /input 的共享参考文件索引（及超额未挂载说明），请仅对已挂载文件访问 /input 路径。",
            layer="L4",
            visibility_scope=f"project:{project.id}",
            source_version=version_sig or "v1",
        )
    ]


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
    deliverables_map = await list_ready_deliverables_by_runs(db, [item.id for item in ordered_runs])
    if not deliverables_map:
        return []

    budget_limit = get_project_max_input_bytes() if max_input_bytes is None else max(0, int(max_input_bytes))
    active_latest_rows = list(
        (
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
    )
    effective_by_filename: dict[str, int] = {row.filename: int(row.byte_size) for row in active_latest_rows}

    archived_filenames: list[str] = []
    archived_artifact_ids: list[str] = []
    for source_run in ordered_runs:
        for item in deliverables_map.get(source_run.id, ()):
            if item.get("visibility") != ArtifactVisibility.DELIVERABLE.value:
                continue
            artifact_id = str(item.get("artifact_id") or "")
            if not artifact_id:
                continue
            filename = str(item["filename"])
            byte_size = max(0, int(item.get("byte_size") or 0))
            next_effective_bytes = compute_effective_latest_bytes(effective_by_filename, {filename: byte_size})
            if next_effective_bytes > budget_limit:
                logger.warning(
                    "跳过超预算交付物自动归档 project_id={} run_id={} filename={} byte_size={} projected_total={} limit={}",
                    project.id,
                    source_run.id,
                    filename,
                    byte_size,
                    next_effective_bytes,
                    budget_limit,
                )
                audit(
                    db,
                    "project.deliverable_archive_skipped_budget",
                    actor_id=owner_id,
                    target_id=None,
                    subject=project.id,
                )
                continue
            await archive_artifact_to_project(
                db,
                project_id=project.id,
                owner_id=owner_id,
                artifact_id=artifact_id,
                filename=filename,
                media_type=str(item.get("media_type") or "application/octet-stream"),
                byte_size=byte_size,
                source_type=source_type,
                producer_agent_id=source_run.agent_id if source_run.agent_id is not None else fallback_agent_id,
                run_id=source_run.id,
                pin_retention=False,
                project_locked=True,
            )
            effective_by_filename[filename] = byte_size
            archived_filenames.append(filename)
            archived_artifact_ids.append(artifact_id)

    if archived_artifact_ids:
        await pin_artifacts_retention(db, owner_id, archived_artifact_ids)
    if archived_filenames:
        project.last_activity_at = shanghai_now(naive=True)
        await db.flush()
        queue_blackboard_revision(db, project_id=project.id)
    return archived_filenames


async def _project_run_completion_hook(
    db: AsyncSession,
    run: AgentRun,
    completed_at: datetime,
    *,
    artifact_settings: ArtifactStorageSettings | None = None,
) -> None:
    """项目工作区主运行或晚于父运行完成的子运行结束时，按 AgentRun -> Project -> ProjectFile -> Artifact 锁序归档 READY 交付物。"""
    del artifact_settings
    if run.parent_run_id is not None:
        parent = await db.get(AgentRun, run.parent_run_id)
        if parent is None or parent.project_id is None or parent.state not in TERMINAL_STATES:
            return
        project = await find_owned_project(db, parent.project_id, parent.owner_id, for_update=True)
        if project is None:
            return
        source_type = (
            WorkspaceFileSource.AUTOMATION_GENERATED
            if parent.automation_id is not None
            else WorkspaceFileSource.AGENT_GENERATED
        )
        await _archive_runs_deliverables(
            db,
            project=project,
            owner_id=parent.owner_id,
            fallback_agent_id=parent.agent_id,
            source_type=source_type,
            ordered_runs=[run],
        )
        return

    if run.project_id is None:
        return
    project = await find_owned_project(db, run.project_id, run.owner_id, for_update=True)
    if project is None:
        return

    child_runs = await list_child_runs(db, run.id)
    sync_children = [
        child
        for child in child_runs
        if child.execution_mode == RunExecutionMode.SYNC.value and child.state == RunState.COMPLETED
    ]
    source_type = (
        WorkspaceFileSource.AUTOMATION_GENERATED
        if run.automation_id is not None
        else WorkspaceFileSource.AGENT_GENERATED
    )
    archived_filenames = await _archive_runs_deliverables(
        db,
        project=project,
        owner_id=run.owner_id,
        fallback_agent_id=run.agent_id,
        source_type=source_type,
        ordered_runs=[*sync_children, run],
    )
    project_digest_updater = _PROJECT_SESSION_DIGEST_UPDATER.get()
    if run.session_id and project_digest_updater is not None:
        msg_rows = (
            await db.execute(
                select(AgentRunMessage.role, AgentRunMessage.content).where(
                    AgentRunMessage.run_id == run.id,
                    AgentRunMessage.is_deleted == 0,
                )
            )
        ).all()
        user_goal = ""
        assistant_answer = ""
        for role, content in msg_rows:
            if role == MessageRole.USER.value and not user_goal:
                user_goal = str(content or "")
            elif role == MessageRole.ASSISTANT.value and not assistant_answer:
                assistant_answer = str(content or "")
        if assistant_answer.strip() or archived_filenames:
            topic_digest = build_topic_digest_payload(
                goal=user_goal or run.display_name or project.name,
                latest_conclusion=assistant_answer,
                key_artifacts=archived_filenames,
                updated_at=completed_at,
            )
            reply_preview = " ".join(assistant_answer.strip().split())[:200] or None
            await project_digest_updater(
                db,
                run.session_id,
                reply_seq=None,
                reply_preview=reply_preview,
                topic_digest=topic_digest,
            )
            await db.flush()
    queue_blackboard_revision(db, session_id=run.session_id, project_id=run.project_id)


async def _project_run_execution_fact_provider(db: AsyncSession, run: AgentRun) -> DomainExecutionFact | None:
    if run.project_id is None:
        return None
    project = await find_owned_project(db, run.project_id, run.owner_id)
    if project is None or project.is_deleted != 0 or project.archived or int(project.tenant_id) != int(run.tenant_id):
        return DomainExecutionFact(
            allowed=False,
            denial_reason=ToolAuthReason.PROJECT_UNAVAILABLE,
            denial_message="所属项目工作区已归档、删除或无权访问",
        )
    return DomainExecutionFact(allowed=True)


async def _project_run_execution_policy(db: AsyncSession, run: AgentRun) -> bool | None:
    fact = await _project_run_execution_fact_provider(db, run)
    return None if fact is None else fact.allowed


def register_project_plugins(*, max_input_bytes: int | None = None) -> None:
    """幂等注册项目工作区域全部解耦扩展钩子（API 与 Worker 对称调用）。"""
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
