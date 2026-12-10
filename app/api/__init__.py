# -*- coding: utf-8 -*-
"""顶层 /api 路由聚合。"""

from fastapi import APIRouter

from app.api.v2 import api_router as api_v2_router

api = APIRouter(
    prefix="/api",
    responses={
        404: {
            "description": "Not found",
        },
    },
)

api.include_router(api_v2_router)
