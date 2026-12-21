# -*- coding: utf-8 -*-
"""单人项目工作区领域服务：生命周期 CRUD、并发版本控制、零 N+1 批量聚合与跨域解耦注册表。"""

from __future__ import annotations

from collections.abc import Awaitable, Callable, Mapping, Sequence
from contextlib import suppress
from dataclasses import dataclass
from typing import Any, Literal
from uuid import uuid4

from sqlalchemy import func, or_, select, update
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from app.core.custom_exception import CustomException
from app.core.registry import PluginRegistry, assert_plugin_registries_mutable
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
from app.services.runtime.lifecycle import TERMINAL_STATES
from app.services.sandbox.lifecycle import destroy_scope_sandbox

MAX_PROJECT_INSTRUCTIONS_CHARS = 16384
_ETAG_DETAIL = "项目工作区版本已变化，请刷新后重试"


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
_PROJECT_ARCHIVE_LISTENERS: PluginRegistry[str, ProjectArchiveListener] = PluginRegistry("projects.service.archive_listeners")
_PROJECT_DELETE_LISTENERS: PluginRegistry[str, ProjectDeleteListener] = PluginRegistry("projects.service.delete_listeners")
_PROJECT_COUNTS_PROVIDERS: PluginRegistry[ProjectCountKind, ProjectCountsProvider] = PluginRegistry("projects.service.counts_providers")


def register_project_archive_listener(name: str, listener: ProjectArchiveListener) -> None:
    _PROJECT_ARCHIVE_LISTENERS.register(name, listener)


def register_project_delete_listener(name: str, listener: ProjectDeleteListener) -> None:
    _PROJECT_DELETE_LISTENERS.register(name, listener)


def register_project_counts_provider(name: ProjectCountKind, provider: ProjectCountsProvider) -> None:
    assert_plugin_registries_mutable()
    if name not in _PROJECT_COUNT_KINDS:
        raise ValueError(f"未知的项目计数提供方类型：{name!r}")
    _PROJECT_COUNTS_PROVIDERS.register(name, provider)


async def get_owned_project_summary(db: AsyncSession, project_id: str, owner_id: int, *, require_unarchived: bool = False) -> ProjectSummary:
    p = await require_owned_project(db, project_id, owner_id, require_unarchived=require_unarchived)
    return ProjectSummary(p.id, p.name, p.instructions, p.default_agent_id, p.default_model_id, p.archived)


async def get_project_names_map(db: AsyncSession, owner_id: int, project_ids: Sequence[str]) -> dict[str, str]:
    if not (unique_ids := sorted({str(pid) for pid in project_ids if pid})):
        return {}
    stmt = select(Project.id, Project.name).where(Project.owner_id == owner_id, Project.id.in_(unique_ids), Project.is_deleted == 0)
    return {str(pid): str(name) for pid, name in (await db.execute(stmt)).all()}


async def list_owned_project_summaries(db: AsyncSession, owner_id: int) -> list[tuple[str, str, bool]]:
    stmt = (
        select(Project.id, Project.name, Project.archived)
        .where(Project.owner_id == owner_id, Project.is_deleted == 0)
        .order_by(Project.pinned.desc(), Project.last_activity_at.desc(), Project.id.desc())
    )
    return [(str(pid), str(name), bool(archived)) for pid, name, archived in (await db.execute(stmt)).all()]


async def touch_project_activity(db: AsyncSession, project_id: str | None, owner_id: int) -> None:
    if project_id:
        stmt = update(Project).where(Project.id == project_id, Project.owner_id == owner_id, Project.is_deleted == 0)
        await db.execute(stmt.values(last_activity_at=shanghai_now(naive=True)).execution_options(synchronize_session=False))


async def clear_deleted_agent_from_projects(db: AsyncSession, agent_id: int) -> None:
    stmt = update(Project).where(Project.default_agent_id == agent_id, Project.is_deleted == 0)
    await db.execute(stmt.values(default_agent_id=None).execution_options(synchronize_session=False))


async def _validate_project_defaults(
    db: AsyncSession, *, agent_id: int | None, model_id: int | None, owner_id: int, run_settings: RunRuntimeSettings | None = None
) -> None:
    agent = (
        await load_invokable_agent(db, agent_id, owner_id, not_found_detail="默认智能体不存在", unavailable_detail="默认智能体不可调用")
        if agent_id is not None
        else None
    )
    if model_id is not None:
        model = await db.get(ModelCatalog, model_id)
        provider = await db.get(ProviderConnection, model.provider_id) if model is not None else None
        max_tok = agent.max_output_tokens if agent is not None else (run_settings or RunRuntimeSettings()).agent_default_max_output_tokens
        issue = check_model_eligibility(
            model,
            provider,
            max_output_tokens=max_tok,
            thinking_mode=agent.thinking_mode if agent else None,
            requires_tools=(await agent_requires_tools(db, agent.id)) if agent is not None else False,
        )
        if issue is not None:
            raise CustomException(status_code=409, custom_code=10005, detail=issue[1], data={"reason": issue[0]})


async def _ensure_project_idle(db: AsyncSession, project_id: str) -> None:
    stmt = select(AgentRun.id).where(AgentRun.project_id == project_id, AgentRun.is_deleted == 0, AgentRun.state.not_in(TERMINAL_STATES)).limit(1)
    if await db.scalar(stmt) is not None:
        raise CustomException(status_code=409, custom_code=10005, detail="项目工作区仍有未结束的运行，请等待运行结束后再操作")


async def _bump_project_version(db: AsyncSession, project_id: str, owner_id: int, expected_version: int, values: Mapping[str, Any]) -> None:
    res = await db.execute(
        update(Project)
        .where(Project.id == project_id, Project.owner_id == owner_id, Project.is_deleted == 0, Project.version == expected_version)
        .values(**values, version=Project.version + 1)
        .execution_options(synchronize_session=False)
    )
    if res.rowcount != 1:
        await db.rollback()
        raise CustomException(status_code=412, error_code="ETAG_MISMATCH", detail=_ETAG_DETAIL)


async def _id_name_map(db: AsyncSession, model: Any, name_col: Any, ids: Sequence[int]) -> dict[int, str]:
    if not ids:
        return {}
    return {int(i): str(n) for i, n in (await db.execute(select(model.id, name_col).where(model.id.in_(ids), model.is_deleted == 0))).all()}


async def _serialize_projects_batch(db: AsyncSession, owner_id: int, projects: Sequence[Project]) -> list[ProjectOut]:
    if not (items := list(projects)):
        return []
    pids = [p.id for p in items]
    f_stmt = (
        select(ProjectFile.project_id, func.count(ProjectFile.id))
        .where(
            ProjectFile.project_id.in_(pids),
            ProjectFile.owner_id == owner_id,
            ProjectFile.is_latest.is_(True),
            ProjectFile.removed_at.is_(None),
            ProjectFile.is_deleted == 0,
        )
        .group_by(ProjectFile.project_id)
    )
    file_counts = {str(pid): int(cnt) for pid, cnt in (await db.execute(f_stmt)).all()}
    s_prov, a_prov = _PROJECT_COUNTS_PROVIDERS.get("sessions"), _PROJECT_COUNTS_PROVIDERS.get("automations")
    s_counts = await s_prov(db, owner_id, pids) if s_prov is not None else {}
    a_counts = await a_prov(db, owner_id, pids) if a_prov is not None else {}
    a_names = await _id_name_map(db, AgentConfig, AgentConfig.name, sorted({p.default_agent_id for p in items if p.default_agent_id is not None}))
    m_names = await _id_name_map(db, ModelCatalog, ModelCatalog.display_name, sorted({p.default_model_id for p in items if p.default_model_id is not None}))
    return [
        ProjectOut.model_validate(
            {
                "id": p.id,
                "name": p.name,
                "description": p.description,
                "icon": p.icon,
                "instructions": p.instructions,
                "default_agent_id": p.default_agent_id,
                "default_agent_name": a_names.get(p.default_agent_id) if p.default_agent_id is not None else None,
                "default_model_id": p.default_model_id,
                "default_model_name": m_names.get(p.default_model_id) if p.default_model_id is not None else None,
                "pinned": p.pinned,
                "archived": p.archived,
                "session_count": int(s_counts.get(p.id, 0)),
                "file_count": int(file_counts.get(p.id, 0)),
                "active_automation_count": int(a_counts.get(p.id, 0)),
                "version": p.version,
                "last_activity_at": p.last_activity_at,
                "create_time": p.create_time,
                "update_time": p.update_time,
            }
        )
        for p in items
    ]


async def create_project(db: AsyncSession, body: ProjectCreateIn, owner_id: int, *, run_settings: RunRuntimeSettings | None = None) -> ProjectOut:
    await _validate_project_defaults(db, agent_id=body.default_agent_id, model_id=body.default_model_id, owner_id=owner_id, run_settings=run_settings)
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
        last_activity_at=shanghai_now(naive=True),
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


async def get_project_detail(db: AsyncSession, project_id: str, owner_id: int) -> ProjectOut:
    return (await _serialize_projects_batch(db, owner_id, [await require_owned_project(db, project_id, owner_id)]))[0]


async def list_projects(
    db: AsyncSession, owner_id: int, *, archived: bool | None = None, pinned: bool | None = None, search: str | None = None, page: int = 1, page_size: int = 50
) -> ProjectPageOut:
    conds: list[Any] = [Project.owner_id == owner_id, Project.is_deleted == 0]
    if archived is not None:
        conds.append(Project.archived.is_(archived))
    if pinned is not None:
        conds.append(Project.pinned.is_(pinned))
    if search and search.strip():
        needle = f"%{search.strip().lower()}%"
        conds.append(or_(func.lower(Project.name).like(needle), func.lower(func.coalesce(Project.description, "")).like(needle)))
    total = int(await db.scalar(select(func.count(Project.id)).where(*conds)) or 0)
    stmt = select(Project).where(*conds).order_by(Project.pinned.desc(), Project.last_activity_at.desc(), Project.id.desc())
    rows = list((await db.scalars(stmt.offset((page - 1) * page_size).limit(page_size))).all())
    return ProjectPageOut(items=await _serialize_projects_batch(db, owner_id, rows), total=total, page=page, page_size=page_size)


async def update_project(
    db: AsyncSession, project_id: str, body: ProjectUpdateIn, owner_id: int, *, expected_version: int, run_settings: RunRuntimeSettings | None = None
) -> ProjectOut:
    project = await require_owned_project(db, project_id, owner_id)
    if project.version != expected_version:
        raise CustomException(status_code=412, error_code="ETAG_MISMATCH", detail=_ETAG_DETAIL)
    changes = body.model_dump(exclude_unset=True)
    for req in ("name", "instructions", "pinned", "archived"):
        if req in changes and changes[req] is None:
            raise CustomException(status_code=422, custom_code=10004, detail=f"字段 {req} 不允许置空")
    if "default_agent_id" in changes or ("default_model_id" in changes and changes["default_model_id"] is not None):
        await _validate_project_defaults(
            db,
            agent_id=changes["default_agent_id"] if "default_agent_id" in changes else project.default_agent_id,
            model_id=changes["default_model_id"] if "default_model_id" in changes else project.default_model_id,
            owner_id=owner_id,
            run_settings=run_settings,
        )
    if changes:
        archiving = (not project.archived) and (changes.get("archived") is True)
        if archiving:
            await _ensure_project_idle(db, project_id)
        await _bump_project_version(db, project_id, owner_id, expected_version, changes)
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
    project = await require_owned_project(db, project_id, owner_id, for_update=True)
    if project.version != expected_version:
        raise CustomException(status_code=412, error_code="ETAG_MISMATCH", detail=_ETAG_DETAIL)
    await _ensure_project_idle(db, project_id)
    await _bump_project_version(db, project_id, owner_id, expected_version, {"is_deleted": 1, "archived": True})
    await release_all_project_files_on_delete(db, project_id, owner_id, artifact_settings=artifact_settings)
    deleted_sids: list[str] = []
    for listener in tuple(_PROJECT_DELETE_LISTENERS.values()):
        if sids := await listener(db, project_id, owner_id, delete_sessions):
            deleted_sids.extend(sids)
    audit(db, "project.deleted", actor_id=owner_id, target_id=None, subject=project_id)
    await db.commit()
    if sandbox_sessions is not None:
        for sid in dict.fromkeys(deleted_sids):
            with suppress(Exception):
                await destroy_scope_sandbox(sandbox_sessions, owner_id=owner_id, session_id=sid, settings=app_settings)
