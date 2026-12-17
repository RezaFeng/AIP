# -*- coding: utf-8 -*-
"""私有文件上传、查询、下载、通用文本切片与删除路由（v2）。"""

from urllib.parse import quote

from fastapi import APIRouter, Depends, Query, Request, Response
from fastapi.responses import StreamingResponse
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.config import get_config
from app.core.enums.artifact import ArtifactOrigin
from app.core.security import get_current_user
from app.db.session import get_db_session
from app.models.auth import Admin
from app.schemas.artifact import ArtifactOut, ArtifactPageOut, ArtifactSliceOut, ArtifactUploadInitIn, ArtifactUploadInitOut
from app.services.artifacts.codecs import SAFE_INLINE_MEDIA_TYPES
from app.services.artifacts.store import (
    complete_artifact_upload,
    delete_user_artifact,
    init_artifact_upload,
    list_user_artifacts,
    open_owned_artifact_download,
    read_artifact_detail,
    read_artifact_slice,
)

router = APIRouter(prefix="/artifacts", tags=["artifacts"])


@router.post("/uploads/init", response_model=ArtifactUploadInitOut, status_code=201, summary="初始化 S3 预签名直传会话")
async def init_artifact_upload_route(
    body: ArtifactUploadInitIn,
    request: Request,
    actor: Admin = Depends(get_current_user),
    db: AsyncSession = Depends(get_db_session),
) -> ArtifactUploadInitOut:
    raw = await init_artifact_upload(
        db,
        actor.id,
        filename=body.filename,
        byte_size=body.byte_size,
        content_type=body.content_type,
        public_origin=str(request.base_url).rstrip("/"),
        settings=get_config().to_artifact_settings(),
    )
    return ArtifactUploadInitOut.model_validate(raw)


@router.post("/uploads/{artifact_id}/complete", response_model=ArtifactOut, status_code=200, summary="确认 S3 直传完成并校验入库")
async def complete_artifact_upload_route(
    artifact_id: str,
    actor: Admin = Depends(get_current_user),
    db: AsyncSession = Depends(get_db_session),
) -> ArtifactOut:
    raw = await complete_artifact_upload(
        db,
        artifact_id,
        actor.id,
        settings=get_config().to_artifact_settings(),
    )
    return ArtifactOut.model_validate(raw)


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
    request: Request,
    disposition: str = Query(default="attachment", pattern="^(attachment|inline)$", description="响应处置方式（attachment 或 inline）"),
    actor: Admin = Depends(get_current_user),
    db: AsyncSession = Depends(get_db_session),
) -> Response:
    result = await open_owned_artifact_download(
        db,
        artifact_id,
        actor.id,
        range_header=request.headers.get("range"),
        if_none_match=request.headers.get("if-none-match"),
        settings=get_config().to_artifact_settings(),
    )
    effective_disposition = (
        "inline" if (disposition == "inline" and result.artifact.media_type in SAFE_INLINE_MEDIA_TYPES) else "attachment"
    )
    headers = {
        "Content-Disposition": f"{effective_disposition}; filename*=utf-8''{quote(result.artifact.filename)}",
        "X-Content-Type-Options": "nosniff",
        "Cache-Control": "private, no-cache",
        "ETag": result.etag,
        "Accept-Ranges": "bytes",
    }
    if result.not_modified:
        return Response(status_code=304, headers=headers)
    stream = result.stream
    assert stream is not None
    content_length = (stream.range_end - stream.range_start + 1) if stream.total_size > 0 else 0
    headers["Content-Length"] = str(content_length)
    status_code = 200
    if stream.is_partial:
        headers["Content-Range"] = f"bytes {stream.range_start}-{stream.range_end}/{stream.total_size}"
        status_code = 206
    return StreamingResponse(stream.chunks, status_code=status_code, media_type=result.artifact.media_type, headers=headers)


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
    await delete_user_artifact(db, artifact_id, actor.id, settings=get_config().to_artifact_settings())
    return Response(status_code=204)
