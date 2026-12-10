# -*- coding: utf-8 -*-
"""内网模型推理通道与供应商连接薄路由。"""

from fastapi import APIRouter, Depends
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.response import api_response
from app.core.security import require_admin
from app.db.session import get_db_session
from app.models.auth import Admin
from app.schemas.provider import ProviderCreateIn, ProviderUpdateIn
from app.services.providers.catalog import (
    create_provider,
    delete_provider,
    discover_provider_models,
    get_provider_detail,
    list_provider_kinds,
    list_providers,
    test_provider_connection,
    update_provider,
)

router = APIRouter(prefix="/providers", tags=["providers"])


@router.get("/kinds", summary="查询支持的内网推理引擎与协议类型")
async def get_provider_kinds(_actor: Admin = Depends(require_admin)):
    return api_response(data=list_provider_kinds(), is_pop=False)


@router.post("", summary="创建内网模型推理通道")
async def create_provider_route(body: ProviderCreateIn, actor: Admin = Depends(require_admin), db: AsyncSession = Depends(get_db_session)):
    return api_response(http_code=201, code=201, data=await create_provider(db, actor.id, body), datetime_format=False)


@router.get("", summary="查询模型推理通道列表")
async def list_providers_route(_actor: Admin = Depends(require_admin), db: AsyncSession = Depends(get_db_session)):
    return api_response(data=await list_providers(db), is_pop=False)


@router.get("/{provider_id}", summary="查询模型推理通道详情")
async def get_provider_route(provider_id: int, _actor: Admin = Depends(require_admin), db: AsyncSession = Depends(get_db_session)):
    return api_response(data=await get_provider_detail(db, provider_id), datetime_format=False)


@router.put("/{provider_id}", summary="修改模型推理通道（支持凭据与超时在线热更新）")
async def update_provider_route(
    provider_id: int,
    body: ProviderUpdateIn,
    actor: Admin = Depends(require_admin),
    db: AsyncSession = Depends(get_db_session),
):
    return api_response(data=await update_provider(db, provider_id, actor.id, body), datetime_format=False)


@router.delete("/{provider_id}", summary="删除模型推理通道")
async def delete_provider_route(provider_id: int, actor: Admin = Depends(require_admin), db: AsyncSession = Depends(get_db_session)):
    await delete_provider(db, provider_id, actor.id)
    return api_response(message="删除成功")


@router.post("/{provider_id}/test", summary="测试模型推理通道连通性")
async def test_provider_route(provider_id: int, actor: Admin = Depends(require_admin), db: AsyncSession = Depends(get_db_session)):
    return api_response(data=await test_provider_connection(db, provider_id, actor.id))


@router.get("/{provider_id}/available-models", summary="发现推理通道可用模型")
async def discover_provider_models_route(provider_id: int, _actor: Admin = Depends(require_admin), db: AsyncSession = Depends(get_db_session)):
    return api_response(data=await discover_provider_models(db, provider_id))
