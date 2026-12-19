# -*- coding: utf-8 -*-
"""供应商连接管理、引用盘点与原子停用迁移路由（纯 GET/POST + If-Match 乐观锁 + RBAC）。"""

from fastapi import APIRouter, Body, Depends, Query, Response
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.config import get_config
from app.core.enums.governance import PermissionCode
from app.core.http import require_if_match, set_etag
from app.core.security import RequestActorContext, require_permission
from app.db.session import get_db_session
from app.schemas.provider import (
    ConnectionTestOut,
    ModelDiscoveryOut,
    ProviderCreateIn,
    ProviderDeactivateIn,
    ProviderDeactivateOut,
    ProviderKindOut,
    ProviderOut,
    ProviderPageOut,
    ProviderReferencesOut,
    ProviderUpdateIn,
    StandardModelOut,
)
from app.services.providers.catalog import (
    create_provider,
    deactivate_provider,
    delete_provider,
    discover_provider_models,
    get_provider_detail,
    get_provider_references,
    list_provider_kinds,
    list_providers,
    search_standard_models,
    test_provider_connection,
    update_provider,
)

router = APIRouter(prefix="/providers", tags=["providers"])


@router.get("/kinds", response_model=list[ProviderKindOut], summary="查询支持的模型供应商协议类型")
async def get_provider_kinds(
    _: RequestActorContext = Depends(require_permission(PermissionCode.PROVIDER_MANAGE)),
) -> list[ProviderKindOut]:
    return list_provider_kinds()


@router.get("/standard-models", response_model=list[StandardModelOut], summary="检索标准模型目录（用于手动映射上下文窗口等标准元信息）")
async def get_standard_models(
    q: str | None = Query(default=None, max_length=128, description="按标准模型标识、名称或厂商检索"),
    provider_id: str | None = Query(default=None, max_length=64, description="按标准厂商 ID 筛选（如 openai / anthropic / deepseek）"),
    limit: int = Query(default=50, ge=1, le=200, description="最多返回条数"),
    _: RequestActorContext = Depends(require_permission(PermissionCode.PROVIDER_MANAGE)),
) -> list[StandardModelOut]:
    return search_standard_models(q=q, provider_id=provider_id, limit=limit)


@router.post("", response_model=ProviderOut, status_code=201, summary="创建模型供应商连接")
async def create_provider_route(
    body: ProviderCreateIn,
    response: Response,
    actor: RequestActorContext = Depends(require_permission(PermissionCode.PROVIDER_MANAGE)),
    db: AsyncSession = Depends(get_db_session),
) -> ProviderOut:
    out = await create_provider(db, actor.user_id, body, actor=actor)
    set_etag(response, out.version)
    return out


@router.get("", response_model=ProviderPageOut, summary="分页查询模型供应商连接")
async def list_providers_route(
    page: int = Query(default=1, ge=1, description="页码"),
    page_size: int = Query(default=20, ge=1, le=100, description="每页数量"),
    actor: RequestActorContext = Depends(require_permission(PermissionCode.PROVIDER_MANAGE)),
    db: AsyncSession = Depends(get_db_session),
) -> ProviderPageOut:
    return await list_providers(db, page=page, page_size=page_size, actor=actor)


@router.get("/{provider_id}", response_model=ProviderOut, summary="查看模型供应商连接详情")
async def get_provider_route(
    provider_id: int,
    response: Response,
    actor: RequestActorContext = Depends(require_permission(PermissionCode.PROVIDER_MANAGE)),
    db: AsyncSession = Depends(get_db_session),
) -> ProviderOut:
    out = await get_provider_detail(db, provider_id, actor=actor)
    set_etag(response, out.version)
    return out


@router.get("/{provider_id}/references", response_model=ProviderReferencesOut, summary="盘点供应商连接下全部模型的业务引用")
async def get_provider_references_route(
    provider_id: int,
    actor: RequestActorContext = Depends(require_permission(PermissionCode.PROVIDER_MANAGE)),
    db: AsyncSession = Depends(get_db_session),
) -> ProviderReferencesOut:
    return await get_provider_references(db, provider_id, actor=actor)


@router.post("/{provider_id}/update", response_model=ProviderOut, summary="局部更新模型供应商连接")
async def update_provider_route(
    provider_id: int,
    body: ProviderUpdateIn,
    response: Response,
    expected_version: int = Depends(require_if_match),
    actor: RequestActorContext = Depends(require_permission(PermissionCode.PROVIDER_MANAGE)),
    db: AsyncSession = Depends(get_db_session),
) -> ProviderOut:
    out = await update_provider(
        db,
        provider_id,
        actor.user_id,
        body,
        expected_version=expected_version,
        actor=actor,
        redis_enabled=get_config().REDIS_ENABLED,
    )
    set_etag(response, out.version)
    return out


@router.post("/{provider_id}/deactivate", response_model=ProviderDeactivateOut, summary="原子迁移引用并停用模型供应商连接")
async def deactivate_provider_route(
    provider_id: int,
    body: ProviderDeactivateIn | None = Body(default=None),
    expected_version: int = Depends(require_if_match),
    actor: RequestActorContext = Depends(require_permission(PermissionCode.PROVIDER_MANAGE)),
    db: AsyncSession = Depends(get_db_session),
) -> ProviderDeactivateOut:
    return await deactivate_provider(
        db,
        provider_id,
        actor.user_id,
        body,
        expected_version=expected_version,
        actor=actor,
        redis_enabled=get_config().REDIS_ENABLED,
    )


@router.post("/{provider_id}/delete", status_code=204, response_class=Response, summary="删除模型供应商连接")
async def delete_provider_route(
    provider_id: int,
    expected_version: int = Depends(require_if_match),
    actor: RequestActorContext = Depends(require_permission(PermissionCode.PROVIDER_MANAGE)),
    db: AsyncSession = Depends(get_db_session),
) -> Response:
    await delete_provider(
        db,
        provider_id,
        actor.user_id,
        expected_version=expected_version,
        actor=actor,
        redis_enabled=get_config().REDIS_ENABLED,
    )
    return Response(status_code=204)


@router.post("/{provider_id}/test", response_model=ConnectionTestOut, summary="测试供应商连接连通性")
async def test_provider_route(
    provider_id: int,
    actor: RequestActorContext = Depends(require_permission(PermissionCode.PROVIDER_MANAGE)),
    db: AsyncSession = Depends(get_db_session),
) -> ConnectionTestOut:
    return await test_provider_connection(db, provider_id, actor.user_id, actor=actor)


@router.post("/{provider_id}/discover-models", response_model=ModelDiscoveryOut, summary="从供应商远端发现可用模型")
async def discover_provider_models_route(
    provider_id: int,
    actor: RequestActorContext = Depends(require_permission(PermissionCode.PROVIDER_MANAGE)),
    db: AsyncSession = Depends(get_db_session),
) -> ModelDiscoveryOut:
    return await discover_provider_models(db, provider_id, actor=actor)
