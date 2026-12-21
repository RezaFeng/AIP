# -*- coding: utf-8 -*-
"""单人项目工作区薄路由（v2，纯 GET/POST 强类型契约）。"""

from typing import Annotated

from fastapi import APIRouter, Body, Depends, Query, Response
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from app.core.config import get_config
from app.core.http import require_if_match, set_etag
from app.core.security import get_current_user
from app.db.session import get_db_session
from app.models.auth import Admin
from app.schemas.project import ProjectCreateIn, ProjectDeleteIn, ProjectFileBindIn, ProjectFileOut, ProjectOut, ProjectPageOut, ProjectUpdateIn
import app.services.projects.files as pf
import app.services.projects.service as ps

router = APIRouter(prefix="/projects", tags=["projects"])
_Actor = Annotated[Admin, Depends(get_current_user)]
_Db = Annotated[AsyncSession, Depends(get_db_session)]
_Ver = Annotated[int, Depends(require_if_match)]


def _etag(response: Response, out: ProjectOut) -> ProjectOut:
    set_etag(response, out.version)
    return out


@router.post("", response_model=ProjectOut, status_code=201, summary="创建单人项目工作区")
async def create_project_route(body: ProjectCreateIn, response: Response, actor: _Actor, db: _Db) -> ProjectOut:
    return _etag(response, await ps.create_project(db, body, actor.id, run_settings=get_config().to_run_runtime_settings()))


@router.get("", response_model=ProjectPageOut, summary="分页查询当前用户的项目工作区")
async def list_projects_route(
    actor: _Actor,
    db: _Db,
    archived: bool | None = Query(default=None, description="按归档状态筛选；留空返回全部"),
    pinned: bool | None = Query(default=None, description="按置顶状态筛选；留空返回全部"),
    q: str | None = Query(default=None, max_length=128, description="按工作区名称或描述检索"),
    page: int = Query(default=1, ge=1, description="页码"),
    page_size: int = Query(default=50, ge=1, le=100, description="每页数量"),
) -> ProjectPageOut:
    return await ps.list_projects(db, actor.id, archived=archived, pinned=pinned, search=q, page=page, page_size=page_size)


@router.get("/{project_id}", response_model=ProjectOut, summary="查看项目工作区详情")
async def get_project_route(project_id: str, response: Response, actor: _Actor, db: _Db) -> ProjectOut:
    return _etag(response, await ps.get_project_detail(db, project_id, actor.id))


@router.post("/{project_id}/update", response_model=ProjectOut, summary="局部更新项目工作区配置")
async def update_project_route(project_id: str, body: ProjectUpdateIn, response: Response, ver: _Ver, actor: _Actor, db: _Db) -> ProjectOut:
    return _etag(response, await ps.update_project(db, project_id, body, actor.id, expected_version=ver, run_settings=get_config().to_run_runtime_settings()))


@router.post("/{project_id}/delete", status_code=204, response_class=Response, summary="软删除项目工作区")
async def delete_project_route(project_id: str, ver: _Ver, actor: _Actor, db: _Db, body: ProjectDeleteIn = Body(default_factory=ProjectDeleteIn)) -> Response:
    cfg = get_config()
    await ps.delete_project(
        db,
        project_id,
        actor.id,
        expected_version=ver,
        delete_sessions=body.delete_sessions,
        artifact_settings=cfg.to_artifact_settings(),
        sandbox_sessions=async_sessionmaker(db.bind, expire_on_commit=False),
        app_settings=cfg.to_app_settings(),
    )
    return Response(status_code=204)


@router.get("/{project_id}/files", response_model=list[ProjectFileOut], summary="查看项目工作区共享参考文件列表")
async def list_project_files_route(project_id: str, actor: _Actor, db: _Db) -> list[ProjectFileOut]:
    return await pf.list_project_files(db, project_id, actor.id)


@router.post("/{project_id}/files", response_model=list[ProjectFileOut], summary="绑定已有文件到项目工作区")
async def bind_project_files_route(project_id: str, body: ProjectFileBindIn, actor: _Actor, db: _Db) -> list[ProjectFileOut]:
    return await pf.bind_project_files(
        db, project_id, actor.id, artifact_ids=body.artifact_ids, note=body.note, max_input_bytes=get_config().to_code_sandbox_settings().max_input_bytes
    )


@router.get("/{project_id}/files/{file_id}/versions", response_model=list[ProjectFileOut], summary="查看项目工作区同名文件历史版本链")
async def list_project_file_versions_route(project_id: str, file_id: str, actor: _Actor, db: _Db) -> list[ProjectFileOut]:
    return await pf.list_project_file_versions(db, project_id, file_id, actor.id)


@router.post("/{project_id}/files/{file_id}/delete", status_code=204, response_class=Response, summary="从项目工作区移除共享参考文件")
async def delete_project_file_route(project_id: str, file_id: str, actor: _Actor, db: _Db) -> Response:
    await pf.remove_project_file(db, project_id, file_id, actor.id, artifact_settings=get_config().to_artifact_settings())
    return Response(status_code=204)
