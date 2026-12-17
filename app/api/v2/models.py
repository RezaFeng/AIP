# -*- coding: utf-8 -*-
"""逻辑模型目录、多槽位默认绑定、引用盘点迁移与连通性探测路由（v2）。"""

from fastapi import APIRouter, Body, Depends, Query, Response
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.custom_exception import CustomException
from app.core.enums.governance import PermissionCode
from app.core.enums.model import ModelCapability, ModelKind
from app.core.http import require_if_match, set_etag
from app.core.security import RequestActorContext, get_current_actor, require_permission
from app.db.session import get_db_session
from app.schemas.provider import (
    ModelCreateIn,
    ModelDeactivateOut,
    ModelDefaultsOut,
    ModelDefaultsUpdateIn,
    ModelImportIn,
    ModelImportOut,
    ModelMigrationIn,
    ModelOut,
    ModelPageOut,
    ModelReferencesOut,
    ModelTestOut,
    ModelUpdateIn,
)
from app.services.providers.catalog import (
    create_model,
    deactivate_model,
    delete_model,
    get_model_defaults,
    get_model_detail,
    get_model_references,
    import_models,
    list_models,
    run_model_probe,
    update_model,
    update_model_defaults,
)

router = APIRouter(prefix="/models", tags=["models"])


async def _require_model_catalog_read(
    actor: RequestActorContext = Depends(get_current_actor),
) -> RequestActorContext:
    if not (
        actor.is_platform_admin
        or actor.has_permission(PermissionCode.PROVIDER_MANAGE)
        or actor.has_permission(PermissionCode.MODEL_GRANT)
    ):
        raise CustomException(
            status_code=403,
            error_code="PERMISSION_DENIED",
            detail="缺少模型管理或授权查看权限",
        )
    return actor


@router.post("", response_model=ModelOut, status_code=201, summary="创建逻辑模型")
async def create_model_route(
    body: ModelCreateIn,
    response: Response,
    actor: RequestActorContext = Depends(require_permission(PermissionCode.PROVIDER_MANAGE)),
    db: AsyncSession = Depends(get_db_session),
) -> ModelOut:
    out = await create_model(db, actor.user_id, body, actor=actor)
    set_etag(response, out.version)
    return out


@router.post("/batch-import", response_model=ModelImportOut, status_code=201, summary="从供应商批量导入模型")
async def batch_import_models_route(
    body: ModelImportIn,
    actor: RequestActorContext = Depends(require_permission(PermissionCode.PROVIDER_MANAGE)),
    db: AsyncSession = Depends(get_db_session),
) -> ModelImportOut:
    return await import_models(db, actor.user_id, body, actor=actor)


@router.get("/defaults", response_model=ModelDefaultsOut, summary="查看系统多槽位默认模型配置")
async def get_model_defaults_route(
    actor: RequestActorContext = Depends(get_current_actor),
    db: AsyncSession = Depends(get_db_session),
) -> ModelDefaultsOut:
    return await get_model_defaults(db, tenant_id=actor.tenant_id)


@router.post("/defaults/update", response_model=ModelDefaultsOut, summary="批量更新系统默认模型槽位绑定")
async def update_model_defaults_route(
    body: ModelDefaultsUpdateIn,
    actor: RequestActorContext = Depends(require_permission(PermissionCode.PROVIDER_MANAGE)),
    db: AsyncSession = Depends(get_db_session),
) -> ModelDefaultsOut:
    return await update_model_defaults(db, actor.user_id, body, actor=actor)


@router.get("", response_model=ModelPageOut, summary="统一分页查询逻辑模型目录")
async def list_models_route(
    available_only: bool = Query(default=False, description="仅返回已发布、已启用且当前主体有权限消费的可用模型"),
    model_kind: ModelKind | None = Query(default=None, description="按模型模态类别筛选"),
    capability: ModelCapability | None = Query(default=None, description="按模型生效能力筛选"),
    provider_id: int | None = Query(default=None, ge=1, description="按所属供应商 ID 筛选"),
    enabled: bool | None = Query(default=None, description="按启用状态筛选"),
    q: str | None = Query(default=None, max_length=64, description="按名称或上游模型标识检索"),
    page: int = Query(default=1, ge=1, description="页码"),
    page_size: int = Query(default=20, ge=1, le=100, description="每页数量"),
    actor: RequestActorContext = Depends(get_current_actor),
    db: AsyncSession = Depends(get_db_session),
) -> ModelPageOut:
    return await list_models(
        db,
        usable=available_only,
        provider_id=provider_id,
        model_kind=model_kind,
        capability=capability,
        status=1 if enabled is True else 0 if enabled is False else None,
        q=q,
        page=page,
        page_size=page_size,
        actor=actor,
    )


@router.get("/{model_id}", response_model=ModelOut, summary="查看逻辑模型详情")
async def get_model_route(
    model_id: int,
    response: Response,
    actor: RequestActorContext = Depends(_require_model_catalog_read),
    db: AsyncSession = Depends(get_db_session),
) -> ModelOut:
    out = await get_model_detail(db, model_id, actor=actor)
    set_etag(response, out.version)
    return out


@router.get("/{model_id}/references", response_model=ModelReferencesOut, summary="盘点逻辑模型的全量业务引用")
async def get_model_references_route(
    model_id: int,
    actor: RequestActorContext = Depends(_require_model_catalog_read),
    db: AsyncSession = Depends(get_db_session),
) -> ModelReferencesOut:
    return await get_model_references(db, model_id, actor=actor)


@router.post("/{model_id}/update", response_model=ModelOut, summary="局部更新逻辑模型配置")
async def update_model_route(
    model_id: int,
    body: ModelUpdateIn,
    response: Response,
    expected_version: int = Depends(require_if_match),
    actor: RequestActorContext = Depends(require_permission(PermissionCode.PROVIDER_MANAGE)),
    db: AsyncSession = Depends(get_db_session),
) -> ModelOut:
    out = await update_model(db, model_id, actor.user_id, body, expected_version=expected_version, actor=actor)
    set_etag(response, out.version)
    return out


@router.post("/{model_id}/deactivate", response_model=ModelDeactivateOut, summary="原子迁移引用并停用逻辑模型")
async def deactivate_model_route(
    model_id: int,
    body: ModelMigrationIn | None = Body(default=None),
    expected_version: int = Depends(require_if_match),
    actor: RequestActorContext = Depends(require_permission(PermissionCode.PROVIDER_MANAGE)),
    db: AsyncSession = Depends(get_db_session),
) -> ModelDeactivateOut:
    return await deactivate_model(db, model_id, actor.user_id, body, expected_version=expected_version, actor=actor)


@router.post("/{model_id}/delete", status_code=204, response_class=Response, summary="原子迁移引用并删除逻辑模型")
async def delete_model_route(
    model_id: int,
    body: ModelMigrationIn | None = Body(default=None),
    expected_version: int = Depends(require_if_match),
    actor: RequestActorContext = Depends(require_permission(PermissionCode.PROVIDER_MANAGE)),
    db: AsyncSession = Depends(get_db_session),
) -> Response:
    await delete_model(db, model_id, actor.user_id, expected_version=expected_version, migration=body, actor=actor)
    return Response(status_code=204)


@router.post("/{model_id}/probes", response_model=ModelTestOut, summary="测试逻辑模型连通性")
async def run_model_probes_route(
    model_id: int,
    actor: RequestActorContext = Depends(require_permission(PermissionCode.PROVIDER_MANAGE)),
    db: AsyncSession = Depends(get_db_session),
) -> ModelTestOut:
    return await run_model_probe(db, model_id, actor.user_id, actor=actor)
