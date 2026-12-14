# -*- coding: utf-8 -*-
"""单人项目工作区薄路由（v2，纯 GET/POST 强类型契约）。"""

from fastapi import APIRouter, Body, Depends, File, Form, Query, Request, Response, UploadFile
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from app.core.config import get_config
from app.core.http import require_if_match, set_etag
from app.core.security import get_current_user
from app.db.session import get_db_session
from app.models.auth import Admin
from app.schemas.project import (
    OptionalProjectNote,
    ProjectCreateIn,
    ProjectDeleteIn,
    ProjectFileBindIn,
    ProjectFileOut,
    ProjectOut,
    ProjectPageOut,
    ProjectUpdateIn,
)
from app.services.projects.files import (
    bind_project_files,
    list_project_file_versions,
    list_project_files,
    remove_project_file,
    upload_project_files,
)
from app.services.projects.service import (
    create_project,
    delete_project,
    get_project_detail,
    list_projects,
    update_project,
)

router = APIRouter(prefix="/projects", tags=["projects"])


@router.post("", response_model=ProjectOut, status_code=201, summary="创建单人项目工作区")
async def create_project_route(
    body: ProjectCreateIn,
    response: Response,
    actor: Admin = Depends(get_current_user),
    db: AsyncSession = Depends(get_db_session),
) -> ProjectOut:
    out = await create_project(
        db,
        body,
        actor.id,
        run_settings=get_config().to_run_runtime_settings(),
    )
    set_etag(response, out.version)
    return out


@router.get("", response_model=ProjectPageOut, summary="分页查询当前用户的项目工作区")
async def list_projects_route(
    archived: bool | None = Query(default=None, description="按归档状态筛选；留空返回全部"),
    pinned: bool | None = Query(default=None, description="按置顶状态筛选；留空返回全部"),
    q: str | None = Query(default=None, max_length=128, description="按工作区名称或描述检索"),
    page: int = Query(default=1, ge=1, description="页码"),
    page_size: int = Query(default=50, ge=1, le=100, description="每页数量"),
    actor: Admin = Depends(get_current_user),
    db: AsyncSession = Depends(get_db_session),
) -> ProjectPageOut:
    return await list_projects(
        db,
        actor.id,
        archived=archived,
        pinned=pinned,
        search=q,
        page=page,
        page_size=page_size,
    )


@router.get("/{project_id}", response_model=ProjectOut, summary="查看项目工作区详情")
async def get_project_route(
    project_id: str,
    response: Response,
    actor: Admin = Depends(get_current_user),
    db: AsyncSession = Depends(get_db_session),
) -> ProjectOut:
    out = await get_project_detail(db, project_id, actor.id)
    set_etag(response, out.version)
    return out


@router.post("/{project_id}/update", response_model=ProjectOut, summary="局部更新项目工作区配置")
async def update_project_route(
    project_id: str,
    body: ProjectUpdateIn,
    response: Response,
    expected_version: int = Depends(require_if_match),
    actor: Admin = Depends(get_current_user),
    db: AsyncSession = Depends(get_db_session),
) -> ProjectOut:
    out = await update_project(
        db,
        project_id,
        body,
        actor.id,
        expected_version=expected_version,
        run_settings=get_config().to_run_runtime_settings(),
    )
    set_etag(response, out.version)
    return out


@router.post("/{project_id}/delete", status_code=204, response_class=Response, summary="软删除项目工作区")
async def delete_project_route(
    project_id: str,
    expected_version: int = Depends(require_if_match),
    body: ProjectDeleteIn = Body(default_factory=ProjectDeleteIn),
    actor: Admin = Depends(get_current_user),
    db: AsyncSession = Depends(get_db_session),
) -> Response:
    cfg = get_config()
    sandbox_sessions = async_sessionmaker(db.bind, expire_on_commit=False)
    await delete_project(
        db,
        project_id,
        actor.id,
        expected_version=expected_version,
        delete_sessions=body.delete_sessions,
        artifact_settings=cfg.to_artifact_settings(),
        sandbox_sessions=sandbox_sessions,
        app_settings=cfg.to_app_settings(),
    )
    return Response(status_code=204)


@router.get("/{project_id}/files", response_model=list[ProjectFileOut], summary="查看项目工作区共享参考文件列表")
async def list_project_files_route(
    project_id: str,
    actor: Admin = Depends(get_current_user),
    db: AsyncSession = Depends(get_db_session),
) -> list[ProjectFileOut]:
    return await list_project_files(db, project_id, actor.id)


@router.post("/{project_id}/files", response_model=list[ProjectFileOut], summary="绑定已有文件到项目工作区")
async def bind_project_files_route(
    project_id: str,
    body: ProjectFileBindIn,
    actor: Admin = Depends(get_current_user),
    db: AsyncSession = Depends(get_db_session),
) -> list[ProjectFileOut]:
    return await bind_project_files(
        db,
        project_id,
        actor.id,
        artifact_ids=body.artifact_ids,
        note=body.note,
        max_input_bytes=get_config().to_code_sandbox_settings().max_input_bytes,
    )


@router.post(
    "/{project_id}/files/upload",
    response_model=list[ProjectFileOut],
    status_code=201,
    summary="直传文件并绑定为项目工作区共享参考文件",
)
async def upload_project_files_route(
    project_id: str,
    request: Request,
    files: list[UploadFile] = File(..., description="待上传文件，最多 5 个"),
    note: OptionalProjectNote = Form(default=None, description="可选文件用途简注"),
    actor: Admin = Depends(get_current_user),
    db: AsyncSession = Depends(get_db_session),
) -> list[ProjectFileOut]:
    cfg = get_config()
    return await upload_project_files(
        db,
        project_id,
        actor,
        files,
        note=note,
        content_length=request.headers.get("content-length"),
        artifact_settings=cfg.to_artifact_settings(),
        max_input_bytes=cfg.to_code_sandbox_settings().max_input_bytes,
    )


@router.get(
    "/{project_id}/files/{file_id}/versions",
    response_model=list[ProjectFileOut],
    summary="查看项目工作区同名文件历史版本链",
)
async def list_project_file_versions_route(
    project_id: str,
    file_id: str,
    actor: Admin = Depends(get_current_user),
    db: AsyncSession = Depends(get_db_session),
) -> list[ProjectFileOut]:
    return await list_project_file_versions(db, project_id, file_id, actor.id)


@router.post(
    "/{project_id}/files/{file_id}/delete",
    status_code=204,
    response_class=Response,
    summary="从项目工作区移除共享参考文件",
)
async def delete_project_file_route(
    project_id: str,
    file_id: str,
    actor: Admin = Depends(get_current_user),
    db: AsyncSession = Depends(get_db_session),
) -> Response:
    await remove_project_file(
        db,
        project_id,
        file_id,
        actor.id,
        artifact_settings=get_config().to_artifact_settings(),
    )
    return Response(status_code=204)


@router.post(
    "/{project_id}/files/{artifact_id}/remove",
    status_code=204,
    response_class=Response,
    summary="从项目工作区解绑共享参考文件",
)
async def remove_project_file_route(
    project_id: str,
    artifact_id: str,
    actor: Admin = Depends(get_current_user),
    db: AsyncSession = Depends(get_db_session),
) -> Response:
    await remove_project_file(
        db,
        project_id,
        artifact_id,
        actor.id,
        artifact_settings=get_config().to_artifact_settings(),
    )
    return Response(status_code=204)
