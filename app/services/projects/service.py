# -*- coding: utf-8 -*-
"""单人项目工作区领域服务：生命周期 CRUD、并发版本控制、零 N+1 批量聚合与跨域解耦注册表。"""

from __future__ import annotations

from collections.abc import Awaitable, Callable, Sequence
from contextlib import suppress
from dataclasses import dataclass
from typing import Any, Literal
from uuid import uuid4

from sqlalchemy import func, or_, select, update
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from app.core.custom_exception import CustomException
from app.core.settings import AppSettings, ArtifactStorageSettings, RunRuntimeSettings
from app.models.agent import AgentConfig
from app.models.base import shanghai_now
from app.models.project import Project, ProjectFile
from app.models.provider import ModelCatalog, ProviderConnection
from app.models.run import AgentRun
from app.schemas.project import ProjectCreateIn, ProjectOut, ProjectPageOut, ProjectUpdateIn
from app.services.agents.service import agent_requires_tools, load_invokable_agent
from app.services.auth.identity import audit
from app.services.projects.files import release_all_project_files_on_delete, require_owned_project
from app.services.providers.availability import check_model_eligibility
from app.services.runs.lifecycle import TERMINAL_STATES
from app.services.sandbox.sessions import destroy_scope_sandbox

MAX_PROJECT_INSTRUCTIONS_CHARS = 16384


@dataclass(frozen=True, slots=True)
class ProjectSummary:
    id: str
    name: str
    instructions: str
    default_agent_id: int | None
    default_model_id: int | None
    archived: bool


ProjectArchiveListener = Callable[[AsyncSession, str, int], Awaitable[None]]
ProjectDeleteListener = Callable[[AsyncSession, str, int, bool], Awaitable[list[str]]]
ProjectCountsProvider = Callable[[AsyncSession, int, Sequence[str]], Awaitable[dict[str, int]]]
ProjectCountKind = Literal["sessions", "automations"]

_PROJECT_COUNT_KINDS: frozenset[str] = frozenset({"sessions", "automations"})
_PROJECT_ARCHIVE_LISTENERS: dict[str, ProjectArchiveListener] = {}
_PROJECT_DELETE_LISTENERS: dict[str, ProjectDeleteListener] = {}
_PROJECT_COUNTS_PROVIDERS: dict[ProjectCountKind, ProjectCountsProvider] = {}
_PROJECT_REGISTRIES_FROZEN: bool = False


def _require_project_registries_mutable() -> None:
    if _PROJECT_REGISTRIES_FROZEN:
        raise RuntimeError("项目域扩展注册表已冻结，禁止在装配完成后动态修改")


def freeze_project_registries() -> None:
    """冻结项目域生命周期监听器与计数提供方注册表。"""
    global _PROJECT_REGISTRIES_FROZEN
    _PROJECT_REGISTRIES_FROZEN = True


def unfreeze_project_registries() -> None:
    """解冻项目域扩展注册表（仅供受控测试重置使用）。"""
    global _PROJECT_REGISTRIES_FROZEN
    _PROJECT_REGISTRIES_FROZEN = False


def is_project_registries_frozen() -> bool:
    """返回项目域扩展注册表是否已冻结。"""
    return _PROJECT_REGISTRIES_FROZEN


def register_project_archive_listener(name: str, listener: ProjectArchiveListener) -> None:
    _require_project_registries_mutable()
    _PROJECT_ARCHIVE_LISTENERS[name] = listener


def register_project_delete_listener(name: str, listener: ProjectDeleteListener) -> None:
    _require_project_registries_mutable()
    _PROJECT_DELETE_LISTENERS[name] = listener


def register_project_counts_provider(name: ProjectCountKind, provider: ProjectCountsProvider) -> None:
    _require_project_registries_mutable()
    if name not in _PROJECT_COUNT_KINDS:
        raise ValueError(f"未知的项目计数提供方类型：{name!r}")
    _PROJECT_COUNTS_PROVIDERS[name] = provider


async def get_owned_project_summary(
    db: AsyncSession,
    project_id: str,
    owner_id: int,
    *,
    require_unarchived: bool = False,
) -> ProjectSummary:
    """供会话域与自动化域查询归属项目摘要，避免直接耦合 ORM 内部结构。"""
    project = await require_owned_project(
        db,
        project_id,
        owner_id,
        require_unarchived=require_unarchived,
    )
    return ProjectSummary(
        id=project.id,
        name=project.name,
        instructions=project.instructions,
        default_agent_id=project.default_agent_id,
        default_model_id=project.default_model_id,
        archived=project.archived,
    )


async def get_project_names_map(
    db: AsyncSession,
    owner_id: int,
    project_ids: Sequence[str],
) -> dict[str, str]:
    """零 N+1 批量解析用户项目工作区名称映射。"""
    unique_ids = sorted({str(pid) for pid in project_ids if pid})
    if not unique_ids:
        return {}
    rows = (
        await db.execute(
            select(Project.id, Project.name).where(
                Project.owner_id == owner_id,
                Project.id.in_(unique_ids),
                Project.is_deleted == 0,
            )
        )
    ).all()
    return {str(pid): str(name) for pid, name in rows}


async def list_owned_project_summaries(
    db: AsyncSession,
    owner_id: int,
) -> list[tuple[str, str, bool]]:
    """窄查询辅助：列出当前用户未删除项目工作区的 (id, name, archived) 元组列表。"""
    rows = (
        await db.execute(
            select(Project.id, Project.name, Project.archived)
            .where(
                Project.owner_id == owner_id,
                Project.is_deleted == 0,
            )
            .order_by(Project.pinned.desc(), Project.last_activity_at.desc(), Project.id.desc())
        )
    ).all()
    return [(str(pid), str(name), bool(archived)) for pid, name, archived in rows]


async def touch_project_activity(
    db: AsyncSession,
    project_id: str | None,
    owner_id: int,
) -> None:
    """刷新项目工作区最近活跃时间（用于侧栏置顶与最近活跃排序）。"""
    if not project_id:
        return
    await db.execute(
        update(Project)
        .where(
            Project.id == project_id,
            Project.owner_id == owner_id,
            Project.is_deleted == 0,
        )
        .values(last_activity_at=shanghai_now(naive=True))
        .execution_options(synchronize_session=False)
    )


async def clear_deleted_agent_from_projects(db: AsyncSession, agent_id: int) -> None:
    """智能体软删除时清空各项目工作区对该智能体的默认绑定。"""
    await db.execute(
        update(Project)
        .where(Project.default_agent_id == agent_id, Project.is_deleted == 0)
        .values(default_agent_id=None)
        .execution_options(synchronize_session=False)
    )


async def _validate_project_defaults(
    db: AsyncSession,
    *,
    agent_id: int | None,
    model_id: int | None,
    owner_id: int,
    run_settings: RunRuntimeSettings | None = None,
) -> None:
    agent: AgentConfig | None = None
    if agent_id is not None:
        agent = await load_invokable_agent(
            db,
            agent_id,
            owner_id,
            not_found_detail="默认智能体不存在",
            unavailable_detail="默认智能体不可调用",
        )
    if model_id is not None:
        model = await db.get(ModelCatalog, model_id)
        provider = await db.get(ProviderConnection, model.provider_id) if model is not None else None
        active_run = run_settings or RunRuntimeSettings()
        issue = check_model_eligibility(
            model,
            provider,
            max_output_tokens=(
                agent.max_output_tokens if agent is not None else active_run.agent_default_max_output_tokens
            ),
            thinking_mode=agent.thinking_mode if agent is not None else None,
            requires_tools=(await agent_requires_tools(db, agent.id)) if agent is not None else False,
        )
        if issue is not None:
            reason, detail = issue
            raise CustomException(status_code=409, custom_code=10005, detail=detail, data={"reason": reason})


async def _ensure_project_idle(db: AsyncSession, project_id: str) -> None:
    active = await db.scalar(
        select(AgentRun.id)
        .where(
            AgentRun.project_id == project_id,
            AgentRun.is_deleted == 0,
            AgentRun.state.not_in(TERMINAL_STATES),
        )
        .limit(1)
    )
    if active is not None:
        raise CustomException(
            status_code=409,
            custom_code=10005,
            detail="项目工作区仍有未结束的运行，请等待运行结束后再操作",
        )


async def _serialize_projects_batch(
    db: AsyncSession,
    owner_id: int,
    projects: Sequence[Project],
) -> list[ProjectOut]:
    project_list = list(projects)
    if not project_list:
        return []
    project_ids = [item.id for item in project_list]

    file_counts = {
        str(pid): int(cnt)
        for pid, cnt in (
            await db.execute(
                select(ProjectFile.project_id, func.count(ProjectFile.id))
                .where(
                    ProjectFile.project_id.in_(project_ids),
                    ProjectFile.owner_id == owner_id,
                    ProjectFile.is_latest.is_(True),
                    ProjectFile.removed_at.is_(None),
                    ProjectFile.is_deleted == 0,
                )
                .group_by(ProjectFile.project_id)
            )
        ).all()
    }

    sessions_provider = _PROJECT_COUNTS_PROVIDERS.get("sessions")
    session_counts = await sessions_provider(db, owner_id, project_ids) if sessions_provider is not None else {}

    automations_provider = _PROJECT_COUNTS_PROVIDERS.get("automations")
    automation_counts = (
        await automations_provider(db, owner_id, project_ids) if automations_provider is not None else {}
    )

    agent_ids = sorted({item.default_agent_id for item in project_list if item.default_agent_id is not None})
    agent_names = (
        {
            int(aid): str(name)
            for aid, name in (
                await db.execute(
                    select(AgentConfig.id, AgentConfig.name).where(
                        AgentConfig.id.in_(agent_ids),
                        AgentConfig.is_deleted == 0,
                    )
                )
            ).all()
        }
        if agent_ids
        else {}
    )

    model_ids = sorted({item.default_model_id for item in project_list if item.default_model_id is not None})
    model_names = (
        {
            int(mid): str(display_name)
            for mid, display_name in (
                await db.execute(
                    select(ModelCatalog.id, ModelCatalog.display_name).where(
                        ModelCatalog.id.in_(model_ids),
                        ModelCatalog.is_deleted == 0,
                    )
                )
            ).all()
        }
        if model_ids
        else {}
    )

    return [
        ProjectOut.model_validate(
            {
                "id": item.id,
                "name": item.name,
                "description": item.description,
                "icon": item.icon,
                "instructions": item.instructions,
                "default_agent_id": item.default_agent_id,
                "default_agent_name": (
                    agent_names.get(item.default_agent_id) if item.default_agent_id is not None else None
                ),
                "default_model_id": item.default_model_id,
                "default_model_name": (
                    model_names.get(item.default_model_id) if item.default_model_id is not None else None
                ),
                "pinned": item.pinned,
                "archived": item.archived,
                "session_count": int(session_counts.get(item.id, 0)),
                "file_count": int(file_counts.get(item.id, 0)),
                "active_automation_count": int(automation_counts.get(item.id, 0)),
                "version": item.version,
                "last_activity_at": item.last_activity_at,
                "create_time": item.create_time,
                "update_time": item.update_time,
            }
        )
        for item in project_list
    ]


async def create_project(
    db: AsyncSession,
    body: ProjectCreateIn,
    owner_id: int,
    *,
    run_settings: RunRuntimeSettings | None = None,
) -> ProjectOut:
    """创建单人项目工作区。"""
    await _validate_project_defaults(
        db,
        agent_id=body.default_agent_id,
        model_id=body.default_model_id,
        owner_id=owner_id,
        run_settings=run_settings,
    )
    now = shanghai_now(naive=True)
    project = Project(
        id=str(uuid4()),
        owner_id=owner_id,
        name=body.name,
        description=body.description,
        icon=body.icon,
        instructions=body.instructions,
        default_agent_id=body.default_agent_id,
        default_model_id=body.default_model_id,
        pinned=body.pinned,
        archived=False,
        last_activity_at=now,
        version=1,
        is_deleted=0,
        status=1,
    )
    db.add(project)
    await db.flush()
    audit(db, "project.created", actor_id=owner_id, target_id=None, subject=project.id)
    await db.commit()
    await db.refresh(project)
    return (await _serialize_projects_batch(db, owner_id, [project]))[0]


async def get_project_detail(
    db: AsyncSession,
    project_id: str,
    owner_id: int,
) -> ProjectOut:
    """获取单个项目工作区详情与聚合统计。"""
    project = await require_owned_project(db, project_id, owner_id)
    return (await _serialize_projects_batch(db, owner_id, [project]))[0]


async def list_projects(
    db: AsyncSession,
    owner_id: int,
    *,
    archived: bool | None = None,
    pinned: bool | None = None,
    search: str | None = None,
    page: int = 1,
    page_size: int = 50,
) -> ProjectPageOut:
    """分页查询当前用户的项目工作区（置顶优先、按最近活跃时间倒序、零 N+1 聚合）。"""
    conditions = [
        Project.owner_id == owner_id,
        Project.is_deleted == 0,
    ]
    if archived is not None:
        conditions.append(Project.archived.is_(archived))
    if pinned is not None:
        conditions.append(Project.pinned.is_(pinned))
    if search and search.strip():
        needle = f"%{search.strip().lower()}%"
        conditions.append(
            or_(
                func.lower(Project.name).like(needle),
                func.lower(func.coalesce(Project.description, "")).like(needle),
            )
        )

    total = int(await db.scalar(select(func.count(Project.id)).where(*conditions)) or 0)
    rows = list(
        (
            await db.scalars(
                select(Project)
                .where(*conditions)
                .order_by(Project.pinned.desc(), Project.last_activity_at.desc(), Project.id.desc())
                .offset((page - 1) * page_size)
                .limit(page_size)
            )
        ).all()
    )
    items = await _serialize_projects_batch(db, owner_id, rows)
    return ProjectPageOut(items=items, total=total, page=page, page_size=page_size)


async def update_project(
    db: AsyncSession,
    project_id: str,
    body: ProjectUpdateIn,
    owner_id: int,
    *,
    expected_version: int,
    run_settings: RunRuntimeSettings | None = None,
) -> ProjectOut:
    """局部更新项目工作区配置（支持 If-Match 乐观锁与归档级联通知）。"""
    project = await require_owned_project(db, project_id, owner_id)
    if project.version != expected_version:
        raise CustomException(
            status_code=412,
            error_code="ETAG_MISMATCH",
            detail="项目工作区版本已变化，请刷新后重试",
        )

    fields = body.model_fields_set
    for required_field in ("name", "instructions", "pinned", "archived"):
        if required_field in fields and getattr(body, required_field) is None:
            raise CustomException(
                status_code=422,
                custom_code=10004,
                detail=f"字段 {required_field} 不允许置空",
            )

    changes: dict[str, Any] = {}
    if "name" in fields and body.name is not None:
        changes["name"] = body.name
    if "description" in fields:
        changes["description"] = body.description
    if "icon" in fields:
        changes["icon"] = body.icon
    if "instructions" in fields and body.instructions is not None:
        changes["instructions"] = body.instructions
    if "default_agent_id" in fields or ("default_model_id" in fields and body.default_model_id is not None):
        effective_agent_id = body.default_agent_id if "default_agent_id" in fields else project.default_agent_id
        effective_model_id = body.default_model_id if "default_model_id" in fields else project.default_model_id
        await _validate_project_defaults(
            db,
            agent_id=effective_agent_id,
            model_id=effective_model_id,
            owner_id=owner_id,
            run_settings=run_settings,
        )
    if "default_agent_id" in fields:
        changes["default_agent_id"] = body.default_agent_id
    if "default_model_id" in fields:
        changes["default_model_id"] = body.default_model_id
    if "pinned" in fields and body.pinned is not None:
        changes["pinned"] = body.pinned
    if "archived" in fields and body.archived is not None:
        changes["archived"] = body.archived

    if changes:
        archiving = (not project.archived) and (changes.get("archived") is True)
        if archiving:
            await _ensure_project_idle(db, project_id)
        result = await db.execute(
            update(Project)
            .where(
                Project.id == project_id,
                Project.owner_id == owner_id,
                Project.is_deleted == 0,
                Project.version == expected_version,
            )
            .values(**changes, version=Project.version + 1)
            .execution_options(synchronize_session=False)
        )
        if result.rowcount != 1:
            await db.rollback()
            raise CustomException(
                status_code=412,
                error_code="ETAG_MISMATCH",
                detail="项目工作区版本已变化，请刷新后重试",
            )
        if archiving:
            for listener in tuple(_PROJECT_ARCHIVE_LISTENERS.values()):
                await listener(db, project_id, owner_id)
        audit(db, "project.updated", actor_id=owner_id, target_id=None, subject=project_id)
        await db.commit()
        await db.refresh(project)
    return (await _serialize_projects_batch(db, owner_id, [project]))[0]


async def delete_project(
    db: AsyncSession,
    project_id: str,
    owner_id: int,
    *,
    expected_version: int,
    delete_sessions: bool = False,
    artifact_settings: ArtifactStorageSettings | None = None,
    sandbox_sessions: async_sessionmaker[AsyncSession] | None = None,
    app_settings: AppSettings | None = None,
) -> None:
    """软删除项目工作区，按 Project -> ProjectFile -> Artifact 统一锁序释放共享文件保留期、联动清理关联域并尽力销毁被删会话的沙箱。"""
    project = await require_owned_project(db, project_id, owner_id, for_update=True)
    if project.version != expected_version:
        raise CustomException(
            status_code=412,
            error_code="ETAG_MISMATCH",
            detail="项目工作区版本已变化，请刷新后重试",
        )
    await _ensure_project_idle(db, project_id)

    result = await db.execute(
        update(Project)
        .where(
            Project.id == project_id,
            Project.owner_id == owner_id,
            Project.is_deleted == 0,
            Project.version == expected_version,
        )
        .values(is_deleted=1, archived=True, version=Project.version + 1)
        .execution_options(synchronize_session=False)
    )
    if result.rowcount != 1:
        await db.rollback()
        raise CustomException(
            status_code=412,
            error_code="ETAG_MISMATCH",
            detail="项目工作区版本已变化，请刷新后重试",
        )

    await release_all_project_files_on_delete(
        db,
        project_id,
        owner_id,
        artifact_settings=artifact_settings,
    )

    deleted_session_ids: list[str] = []
    for listener in tuple(_PROJECT_DELETE_LISTENERS.values()):
        sids = await listener(db, project_id, owner_id, delete_sessions)
        if sids:
            deleted_session_ids.extend(sids)

    audit(db, "project.deleted", actor_id=owner_id, target_id=None, subject=project_id)
    await db.commit()

    if sandbox_sessions is not None:
        for sid in dict.fromkeys(deleted_session_ids):
            with suppress(Exception):
                await destroy_scope_sandbox(
                    sandbox_sessions,
                    owner_id=owner_id,
                    session_id=sid,
                    settings=app_settings,
                )
