# -*- coding: utf-8 -*-
"""内网多模态模型目录、节点副本池与能力验证薄路由。"""

from fastapi import APIRouter, Body, Depends, Query
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.config import get_config
from app.core.enums.model import ModelDefaultSlot, ModelKind
from app.core.response import api_response
from app.core.security import get_current_admin, require_admin
from app.db.session import get_db_session
from app.models.auth import Admin
from app.schemas.provider import (
    CapabilityBatchTestIn,
    CapabilityTestIn,
    ModelCreateIn,
    ModelDefaultIn,
    ModelEndpointIn,
    ModelEndpointUpdateIn,
    ModelImportIn,
    ModelUpdateIn,
)
from app.services.providers.catalog import (
    add_model_endpoint,
    create_model,
    delete_model,
    delete_model_endpoint,
    get_model_detail,
    import_models,
    list_available_models,
    list_model_calls,
    list_model_endpoints,
    list_models,
    set_default_model,
    test_model_capabilities_batch,
    test_model_capability,
    test_model_connectivity,
    update_model,
    update_model_endpoint,
)

router = APIRouter(prefix="/models", tags=["models"])


@router.post("", summary="创建逻辑模型")
async def create_model_route(body: ModelCreateIn, actor: Admin = Depends(require_admin), db: AsyncSession = Depends(get_db_session)):
    return api_response(http_code=201, code=201, data=await create_model(db, actor.id, body), datetime_format=False)


@router.post("/import", summary="批量导入推理通道模型")
async def import_models_route(body: ModelImportIn, actor: Admin = Depends(require_admin), db: AsyncSession = Depends(get_db_session)):
    data, http_code = await import_models(db, actor.id, body)
    return api_response(http_code=http_code, code=http_code, data=data, datetime_format=False)


@router.get("", summary="查询模型目录列表")
async def list_models_route(
    provider_id: int | None = Query(default=None, gt=0),
    model_kind: ModelKind | None = Query(default=None),
    _actor: Admin = Depends(require_admin),
    db: AsyncSession = Depends(get_db_session),
):
    return api_response(data=await list_models(db, provider_id=provider_id, model_kind=model_kind), is_pop=False)


@router.get("/available", summary="查询可用于创建 Agent 的对话模型")
async def list_available_models_route(_actor: Admin = Depends(get_current_admin), db: AsyncSession = Depends(get_db_session)):
    default_output = get_config().AGENT_DEFAULT_MAX_OUTPUT_TOKENS
    return api_response(data=await list_available_models(db, default_max_output_tokens=default_output), is_pop=False)


@router.get("/{model_id}", summary="查询模型详情")
async def get_model_route(model_id: int, _actor: Admin = Depends(require_admin), db: AsyncSession = Depends(get_db_session)):
    return api_response(data=await get_model_detail(db, model_id), datetime_format=False)


@router.put("/{model_id}", summary="修改模型配置")
async def update_model_route(
    model_id: int,
    body: ModelUpdateIn,
    actor: Admin = Depends(require_admin),
    db: AsyncSession = Depends(get_db_session),
):
    return api_response(data=await update_model(db, model_id, actor.id, body), datetime_format=False)


@router.delete("/{model_id}", summary="删除模型")
async def delete_model_route(model_id: int, actor: Admin = Depends(require_admin), db: AsyncSession = Depends(get_db_session)):
    await delete_model(db, model_id, actor.id)
    return api_response(message="删除成功")


@router.post("/{model_id}/default", summary="设置平台角色默认模型")
async def set_default_model_route(
    model_id: int,
    body: ModelDefaultIn | None = Body(default=None),
    actor: Admin = Depends(require_admin),
    db: AsyncSession = Depends(get_db_session),
):
    slot = body.slot if body is not None else ModelDefaultSlot.CHAT
    return api_response(data=await set_default_model(db, model_id, actor.id, slot=slot), datetime_format=False)


@router.get("/{model_id}/endpoints", summary="查询模型绑定的物理推理节点列表")
async def list_model_endpoints_route(model_id: int, _actor: Admin = Depends(require_admin), db: AsyncSession = Depends(get_db_session)):
    return api_response(data=await list_model_endpoints(db, model_id), is_pop=False)


@router.post("/{model_id}/endpoints", summary="为逻辑模型添加物理推理节点副本")
async def add_model_endpoint_route(
    model_id: int,
    body: ModelEndpointIn,
    actor: Admin = Depends(require_admin),
    db: AsyncSession = Depends(get_db_session),
):
    return api_response(http_code=201, code=201, data=await add_model_endpoint(db, model_id, actor.id, body), datetime_format=False)


@router.put("/{model_id}/endpoints/{endpoint_id}", summary="修改物理推理节点副本")
async def update_model_endpoint_route(
    model_id: int,
    endpoint_id: int,
    body: ModelEndpointUpdateIn,
    actor: Admin = Depends(require_admin),
    db: AsyncSession = Depends(get_db_session),
):
    return api_response(data=await update_model_endpoint(db, model_id, endpoint_id, actor.id, body), datetime_format=False)


@router.delete("/{model_id}/endpoints/{endpoint_id}", summary="删除物理推理节点副本")
async def delete_model_endpoint_route(
    model_id: int,
    endpoint_id: int,
    actor: Admin = Depends(require_admin),
    db: AsyncSession = Depends(get_db_session),
):
    await delete_model_endpoint(db, model_id, endpoint_id, actor.id)
    return api_response(message="节点已删除")


@router.post("/{model_id}/test", summary="测试模型基础推理连通性")
async def test_model_route(model_id: int, actor: Admin = Depends(require_admin), db: AsyncSession = Depends(get_db_session)):
    return api_response(data=await test_model_connectivity(db, model_id, actor.id))


@router.post("/{model_id}/capabilities/test", summary="验证模型的单项能力")
async def test_model_capability_route(
    model_id: int,
    body: CapabilityTestIn,
    actor: Admin = Depends(require_admin),
    db: AsyncSession = Depends(get_db_session),
):
    return api_response(data=await test_model_capability(db, model_id, actor.id, body.capability))


@router.post("/{model_id}/capabilities/test-batch", summary="并发一键验证多项模型能力")
async def test_model_capabilities_batch_route(
    model_id: int,
    body: CapabilityBatchTestIn | None = Body(default=None),
    actor: Admin = Depends(require_admin),
    db: AsyncSession = Depends(get_db_session),
):
    caps = body.capabilities if body is not None else None
    return api_response(data=await test_model_capabilities_batch(db, model_id, actor.id, caps))


@router.get("/{model_id}/calls", summary="查询模型调用诊断记录")
async def list_model_calls_route(
    model_id: int,
    page: int = Query(default=1, ge=1, description="页码"),
    size: int = Query(default=20, ge=1, le=200, description="每页数量"),
    _actor: Admin = Depends(require_admin),
    db: AsyncSession = Depends(get_db_session),
):
    return api_response(data=await list_model_calls(db, model_id, page, size), datetime_format=False)
