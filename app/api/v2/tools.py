# -*- coding: utf-8 -*-
"""平台内置能力目录路由（v2）。"""

from fastapi import APIRouter, Depends

from app.core.security import get_current_user
from app.models.auth import Admin
from app.schemas.tool import BuiltinCapabilityOut
from app.services.tools.registry import list_builtin_capabilities

router = APIRouter(tags=["tools"])


@router.get("/builtin-capabilities", response_model=list[BuiltinCapabilityOut], summary="查看平台内置能力目录")
async def get_builtin_capabilities_route(_: Admin = Depends(get_current_user)) -> list[BuiltinCapabilityOut]:
    return [BuiltinCapabilityOut.model_validate(item) for item in list_builtin_capabilities()]
