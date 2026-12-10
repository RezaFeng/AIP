# -*- coding: utf-8 -*-
"""逻辑模型目录、多槽位默认绑定、接入点路由与能力探活路由（v2）。"""

from fastapi import APIRouter, Depends, Query, Response
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.enums.common import UserRole
from app.core.enums.model import ModelCapability
from app.core.http import require_if_match, set_etag
from app.core.security import get_current_user, require_admin_user
from app.db.session import get_db_session
from app.models.auth import Admin
from app.schemas.provider import (
    ModelCreateIn,
    ModelDefaultsOut,
    ModelDefaultsUpdateIn,
    ModelEndpointIn,
    ModelEndpointOut,
    ModelEndpointUpdateIn,
    ModelGatewayCallPageOut,
    ModelImportIn,
    ModelImportOut,
    ModelOut,
    ModelPageOut,
    ModelProbeIn,
    ModelProbeOut,
    ModelUpdateIn,
)
from app.services.providers.catalog import (
    add_model_endpoint,
    create_model,
    delete_model,
    delete_model_endpoint,
    get_model_defaults,
    get_model_detail,
    import_models,
    list_model_endpoints,
    list_model_gateway_calls,
    list_models,
    run_model_probes,
    update_model,
    update_model_defaults,
    update_model_endpoint,
)

router = APIRouter(prefix="/models", tags=["models"])


@router.post("", response_model=ModelOut, status_code=201, summary="创建逻辑模型并绑定主接入点")
async def create_model_route(
    body: ModelCreateIn,
    response: Response,
    actor: Admin = Depends(require_admin_user),
    db: AsyncSession = Depends(get_db_session),
) -> ModelOut:
    out = await create_model(db, actor.id, body)
    set_etag(response, out.version)
    return out


@router.post("/batch-import", response_model=ModelImportOut, status_code=201, summary="从供应商批量导入模型")
async def batch_import_models_route(
    body: ModelImportIn,
    actor: Admin = Depends(require_admin_user),
    db: AsyncSession = Depends(get_db_session),
) -> ModelImportOut:
    return await import_models(db, actor.id, body)


@router.get("/defaults", response_model=ModelDefaultsOut, summary="查看系统多槽位默认模型配置")
async def get_model_defaults_route(
    _: Admin = Depends(get_current_user),
    db: AsyncSession = Depends(get_db_session),
) -> ModelDefaultsOut:
    return await get_model_defaults(db)


@router.post("/defaults/update", response_model=ModelDefaultsOut, summary="批量更新系统默认模型槽位绑定")
async def update_model_defaults_route(
    body: ModelDefaultsUpdateIn,
    actor: Admin = Depends(require_admin_user),
    db: AsyncSession = Depends(get_db_session),
) -> ModelDefaultsOut:
    return await update_model_defaults(db, actor.id, body)


@router.get("", response_model=ModelPageOut, summary="统一分页查询逻辑模型目录")
async def list_models_route(
    available_only: bool = Query(default=False, description="仅返回已启用且通过探活校验的可用模型"),
    capability: ModelCapability | None = Query(default=None, description="按模型能力筛选"),
    provider_id: int | None = Query(default=None, ge=1, description="按接入点所属供应商 ID 筛选"),
    enabled: bool | None = Query(default=None, description="按启用状态筛选"),
    q: str | None = Query(default=None, max_length=64, description="按名称、别名或远端模型标识检索"),
    page: int = Query(default=1, ge=1, description="页码"),
    page_size: int = Query(default=20, ge=1, le=100, description="每页数量"),
    actor: Admin = Depends(get_current_user),
    db: AsyncSession = Depends(get_db_session),
) -> ModelPageOut:
    return await list_models(
        db,
        is_admin=actor.role == UserRole.ADMIN,
        usable=available_only,
        provider_id=provider_id,
        status=1 if enabled is True else 0 if enabled is False else None,
        page=page,
        page_size=page_size,
    )


@router.get("/{model_id}", response_model=ModelOut, summary="查看逻辑模型详情")
async def get_model_route(
    model_id: int,
    response: Response,
    _: Admin = Depends(require_admin_user),
    db: AsyncSession = Depends(get_db_session),
) -> ModelOut:
    out = await get_model_detail(db, model_id)
    set_etag(response, out.version)
    return out


@router.post("/{model_id}/update", response_model=ModelOut, summary="局部更新逻辑模型配置")
async def update_model_route(
    model_id: int,
    body: ModelUpdateIn,
    response: Response,
    expected_version: int = Depends(require_if_match),
    actor: Admin = Depends(require_admin_user),
    db: AsyncSession = Depends(get_db_session),
) -> ModelOut:
    out = await update_model(db, model_id, actor.id, body, expected_version=expected_version)
    set_etag(response, out.version)
    return out


@router.post("/{model_id}/delete", status_code=204, response_class=Response, summary="删除逻辑模型")
async def delete_model_route(
    model_id: int,
    expected_version: int = Depends(require_if_match),
    actor: Admin = Depends(require_admin_user),
    db: AsyncSession = Depends(get_db_session),
) -> Response:
    await delete_model(db, model_id, actor.id, expected_version=expected_version)
    return Response(status_code=204)


@router.get("/{model_id}/endpoints", response_model=list[ModelEndpointOut], summary="查看逻辑模型的接入点列表")
async def list_model_endpoints_route(
    model_id: int,
    _: Admin = Depends(require_admin_user),
    db: AsyncSession = Depends(get_db_session),
) -> list[ModelEndpointOut]:
    return await list_model_endpoints(db, model_id)


@router.post("/{model_id}/endpoints", response_model=ModelEndpointOut, status_code=201, summary="为逻辑模型新增接入点")
async def add_model_endpoint_route(
    model_id: int,
    body: ModelEndpointIn,
    response: Response,
    actor: Admin = Depends(require_admin_user),
    db: AsyncSession = Depends(get_db_session),
) -> ModelEndpointOut:
    out = await add_model_endpoint(db, model_id, actor.id, body)
    set_etag(response, out.version)
    return out


@router.post("/{model_id}/endpoints/{endpoint_id}/update", response_model=ModelEndpointOut, summary="局部更新模型接入点")
async def update_model_endpoint_route(
    model_id: int,
    endpoint_id: int,
    body: ModelEndpointUpdateIn,
    response: Response,
    expected_version: int = Depends(require_if_match),
    actor: Admin = Depends(require_admin_user),
    db: AsyncSession = Depends(get_db_session),
) -> ModelEndpointOut:
    out = await update_model_endpoint(db, model_id, endpoint_id, actor.id, body, expected_version=expected_version)
    set_etag(response, out.version)
    return out


@router.post("/{model_id}/endpoints/{endpoint_id}/delete", status_code=204, response_class=Response, summary="删除模型接入点")
async def delete_model_endpoint_route(
    model_id: int,
    endpoint_id: int,
    expected_version: int = Depends(require_if_match),
    actor: Admin = Depends(require_admin_user),
    db: AsyncSession = Depends(get_db_session),
) -> Response:
    await delete_model_endpoint(db, model_id, endpoint_id, actor.id, expected_version=expected_version)
    return Response(status_code=204)


@router.post("/{model_id}/probes", response_model=ModelProbeOut, summary="执行统一模型能力探活")
async def run_model_probes_route(
    model_id: int,
    body: ModelProbeIn,
    actor: Admin = Depends(require_admin_user),
    db: AsyncSession = Depends(get_db_session),
) -> ModelProbeOut:
    return await run_model_probes(db, model_id, actor.id, body.capabilities)


@router.get("/{model_id}/gateway-calls", response_model=ModelGatewayCallPageOut, summary="分页查看模型网关调用记录")
async def list_model_gateway_calls_route(
    model_id: int,
    page: int = Query(default=1, ge=1, description="页码"),
    page_size: int = Query(default=20, ge=1, le=100, description="每页数量"),
    _: Admin = Depends(require_admin_user),
    db: AsyncSession = Depends(get_db_session),
) -> ModelGatewayCallPageOut:
    return await list_model_gateway_calls(db, model_id, page=page, page_size=page_size)
