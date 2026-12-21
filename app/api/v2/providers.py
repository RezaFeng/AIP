# -*- coding: utf-8 -*-
"""供应商连接管理、引用盘点与原子停用迁移路由（纯 GET/POST + If-Match 乐观锁 + RBAC）。"""

from typing import Annotated

from fastapi import APIRouter, Body, Depends, Query, Response
from sqlalchemy.ext.asyncio import AsyncSession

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
import app.services.providers.catalog as cat

router = APIRouter(prefix="/providers", tags=["providers"])
_Manage = Annotated[RequestActorContext, Depends(require_permission(PermissionCode.PROVIDER_MANAGE))]
_Db = Annotated[AsyncSession, Depends(get_db_session)]
_Ver = Annotated[int, Depends(require_if_match)]


@router.get("/kinds", response_model=list[ProviderKindOut], summary="查询支持的模型供应商协议类型")
async def get_provider_kinds(_: _Manage) -> list[ProviderKindOut]:
    return cat.list_provider_kinds()


@router.get("/standard-models", response_model=list[StandardModelOut], summary="检索标准模型目录（用于手动映射上下文窗口等标准元信息）")
async def get_standard_models(
    _: _Manage,
    q: str | None = Query(default=None, max_length=128, description="按标准模型标识、名称或厂商检索"),
    provider_id: str | None = Query(default=None, max_length=64, description="按标准厂商 ID 筛选（如 openai / anthropic / deepseek）"),
    limit: int = Query(default=50, ge=1, le=200, description="最多返回条数"),
) -> list[StandardModelOut]:
    return cat.search_standard_models(q=q, provider_id=provider_id, limit=limit)


@router.post("", response_model=ProviderOut, status_code=201, summary="创建模型供应商连接")
async def create_provider_route(body: ProviderCreateIn, response: Response, actor: _Manage, db: _Db) -> ProviderOut:
    out = await cat.create_provider(db, actor.user_id, body, actor=actor)
    set_etag(response, out.version)
    return out


@router.get("", response_model=ProviderPageOut, summary="分页查询模型供应商连接")
async def list_providers_route(
    actor: _Manage, db: _Db, page: int = Query(default=1, ge=1, description="页码"), page_size: int = Query(default=20, ge=1, le=100, description="每页数量")
) -> ProviderPageOut:
    return await cat.list_providers(db, page=page, page_size=page_size, actor=actor)


@router.get("/{provider_id}", response_model=ProviderOut, summary="查看模型供应商连接详情")
async def get_provider_route(provider_id: int, response: Response, actor: _Manage, db: _Db) -> ProviderOut:
    out = await cat.get_provider_detail(db, provider_id, actor=actor)
    set_etag(response, out.version)
    return out


@router.get("/{provider_id}/references", response_model=ProviderReferencesOut, summary="盘点供应商连接下全部模型的业务引用")
async def get_provider_references_route(provider_id: int, actor: _Manage, db: _Db) -> ProviderReferencesOut:
    return await cat.get_provider_references(db, provider_id, actor=actor)


@router.post("/{provider_id}/update", response_model=ProviderOut, summary="局部更新模型供应商连接")
async def update_provider_route(provider_id: int, body: ProviderUpdateIn, response: Response, ver: _Ver, actor: _Manage, db: _Db) -> ProviderOut:
    out = await cat.update_provider(db, provider_id, actor.user_id, body, expected_version=ver, actor=actor)
    set_etag(response, out.version)
    return out


@router.post("/{provider_id}/deactivate", response_model=ProviderDeactivateOut, summary="原子迁移引用并停用模型供应商连接")
async def deactivate_provider_route(
    provider_id: int, ver: _Ver, actor: _Manage, db: _Db, body: ProviderDeactivateIn | None = Body(default=None)
) -> ProviderDeactivateOut:
    return await cat.deactivate_provider(db, provider_id, actor.user_id, body, expected_version=ver, actor=actor)


@router.post("/{provider_id}/delete", status_code=204, response_class=Response, summary="删除模型供应商连接")
async def delete_provider_route(provider_id: int, ver: _Ver, actor: _Manage, db: _Db) -> Response:
    await cat.delete_provider(db, provider_id, actor.user_id, expected_version=ver, actor=actor)
    return Response(status_code=204)


@router.post("/{provider_id}/test", response_model=ConnectionTestOut, summary="测试供应商连接连通性")
async def test_provider_route(provider_id: int, actor: _Manage, db: _Db) -> ConnectionTestOut:
    return await cat.test_provider_connection(db, provider_id, actor.user_id, actor=actor)


@router.post("/{provider_id}/discover-models", response_model=ModelDiscoveryOut, summary="从供应商远端发现可用模型")
async def discover_provider_models_route(provider_id: int, actor: _Manage, db: _Db) -> ModelDiscoveryOut:
    return await cat.discover_provider_models(db, provider_id, actor=actor)
