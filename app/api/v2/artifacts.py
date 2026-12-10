# -*- coding: utf-8 -*-
"""私有文件上传、查询、下载、预览、通用文本切片与删除路由（v2）。"""

from urllib.parse import quote

from fastapi import APIRouter, Depends, File, Query, Request, Response, UploadFile
from fastapi.responses import FileResponse
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.config import get_config
from app.core.enums.artifact import ArtifactOrigin
from app.core.security import get_current_user
from app.db.session import get_db_session
from app.models.auth import Admin
from app.schemas.artifact import ArtifactOut, ArtifactPageOut, ArtifactPreviewOut, ArtifactSliceOut
from app.services.artifacts.store import (
    delete_owned_artifact,
    list_user_artifacts,
    preview_owned_artifact,
    read_artifact_detail,
    read_artifact_slice,
    read_owned_artifact_content,
    upload_user_artifacts,
)

router = APIRouter(prefix="/artifacts", tags=["artifacts"])


@router.post("", response_model=list[ArtifactOut], status_code=201, summary="批量上传私有文件")
async def upload_artifacts_route(
    request: Request,
    files: list[UploadFile] = File(description="本批上传文件，最多 5 个"),
    actor: Admin = Depends(get_current_user),
    db: AsyncSession = Depends(get_db_session),
) -> list[ArtifactOut]:
    items = await upload_user_artifacts(
        db,
        files,
        actor.id,
        content_length=request.headers.get("content-length"),
        settings=get_config().to_artifact_settings(),
    )
    return [ArtifactOut.model_validate(item) for item in items]


@router.get("", response_model=ArtifactPageOut, summary="分页查询当前用户的私有文件")
async def list_artifacts_route(
    source: ArtifactOrigin | None = Query(default=None, description="按来源筛选（upload 或 generated）"),
    run_id: str | None = Query(default=None, max_length=36, description="按关联运行 ID 筛选"),
    page: int = Query(default=1, ge=1, description="页码"),
    page_size: int = Query(default=20, ge=1, le=100, description="每页数量"),
    actor: Admin = Depends(get_current_user),
    db: AsyncSession = Depends(get_db_session),
) -> ArtifactPageOut:
    raw = await list_user_artifacts(db, actor.id, source=source, run_id=run_id, page=page, page_size=page_size)
    return ArtifactPageOut.model_validate(raw)


@router.get("/{artifact_id}", response_model=ArtifactOut, summary="查询私有文件元数据")
async def get_artifact_route(
    artifact_id: str,
    actor: Admin = Depends(get_current_user),
    db: AsyncSession = Depends(get_db_session),
) -> ArtifactOut:
    raw = await read_artifact_detail(db, artifact_id, actor.id)
    return ArtifactOut.model_validate(raw)


@router.get("/{artifact_id}/content", response_class=Response, summary="下载或读取私有文件原始字节流")
async def download_artifact_route(
    artifact_id: str,
    disposition: str = Query(default="attachment", pattern="^(attachment|inline)$", description="响应处置方式（attachment 或 inline）"),
    actor: Admin = Depends(get_current_user),
    db: AsyncSession = Depends(get_db_session),
) -> Response:
    item, content, path = await read_owned_artifact_content(
        db,
        artifact_id,
        actor.id,
        settings=get_config().to_artifact_settings(),
    )
    headers = {
        "Content-Disposition": f"{disposition}; filename*=utf-8''{quote(item.filename)}",
        "X-Content-Type-Options": "nosniff",
        "Cache-Control": "private, no-store",
    }
    if content is not None:
        return Response(content, media_type=item.media_type, headers=headers)
    assert path is not None
    return FileResponse(path, media_type=item.media_type, headers=headers)


@router.get("/{artifact_id}/preview", response_model=ArtifactPreviewOut, summary="安全只读预览私有文档内容")
async def preview_artifact_route(
    artifact_id: str,
    response: Response,
    actor: Admin = Depends(get_current_user),
    db: AsyncSession = Depends(get_db_session),
) -> ArtifactPreviewOut:
    preview = await preview_owned_artifact(db, artifact_id, actor.id, settings=get_config().to_artifact_settings())
    response.headers["Cache-Control"] = "no-store"
    response.headers["X-Content-Type-Options"] = "nosniff"
    return preview


@router.get("/{artifact_id}/slices", response_model=ArtifactSliceOut, summary="通用分段切片读取 UTF-8 文本或 JSON 文件")
async def read_artifact_slice_route(
    artifact_id: str,
    response: Response,
    offset: int = Query(default=0, ge=0, description="Unicode 字符起始偏移"),
    limit: int = Query(default=16384, ge=1, le=65536, description="单次返回最大字符数"),
    expected_sha256: str | None = Query(default=None, min_length=64, max_length=64, description="可选的文件 SHA-256 校验值"),
    actor: Admin = Depends(get_current_user),
    db: AsyncSession = Depends(get_db_session),
) -> ArtifactSliceOut:
    raw = await read_artifact_slice(
        db,
        artifact_id,
        actor.id,
        offset=offset,
        limit=limit,
        expected_sha256=expected_sha256,
        settings=get_config().to_artifact_settings(),
    )
    response.headers["Cache-Control"] = "private, no-store"
    return ArtifactSliceOut.model_validate(raw)


@router.post("/{artifact_id}/delete", status_code=204, response_class=Response, summary="删除私有文件")
async def delete_artifact_route(
    artifact_id: str,
    actor: Admin = Depends(get_current_user),
    db: AsyncSession = Depends(get_db_session),
) -> Response:
    await delete_owned_artifact(db, artifact_id, actor.id, settings=get_config().to_artifact_settings())
    return Response(status_code=204)
