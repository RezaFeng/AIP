# -*- coding: utf-8 -*-
# @Time    : 2026-10-20 14:55:26
# @Author  : yangyuexiong
# @File    : exception_handlers.py

from typing import Optional

from fastapi import FastAPI, HTTPException, Request
from fastapi.exceptions import RequestValidationError
from loguru import logger

from app.core.custom_exception import CustomException
from app.core.http import problem_response

_HTTP_STATUS_CODES: dict[int, str] = {
    400: "BAD_REQUEST",
    401: "UNAUTHORIZED",
    403: "FORBIDDEN",
    404: "NOT_FOUND",
    405: "METHOD_NOT_ALLOWED",
    409: "CONFLICT",
    412: "ETAG_MISMATCH",
    413: "PAYLOAD_TOO_LARGE",
    415: "UNSUPPORTED_MEDIA_TYPE",
    422: "VALIDATION_ERROR",
    428: "ETAG_REQUIRED",
    429: "RATE_LIMITED",
    500: "INTERNAL_SERVER_ERROR",
    503: "SERVICE_UNAVAILABLE",
}


def register_exception_handlers(app: FastAPI, debug: bool):
    """注册全局 RFC 9457 Problem Details 异常处理器。"""

    def _get_request_id(request: Request) -> Optional[str]:
        """从请求状态或请求头提取关联请求标识。"""
        return getattr(request.state, "request_id", None) or request.headers.get("x-request-id")

    @app.exception_handler(CustomException)
    async def custom_exception_handler(request: Request, exc: CustomException):
        """将业务异常转换为 RFC 9457 Problem Details 响应。"""
        request_id = _get_request_id(request)
        logger.bind(request_id=request_id).warning(f"CustomException({exc.error_code}): {exc.detail}")
        return problem_response(
            status_code=exc.status_code,
            code=exc.error_code,
            detail=str(exc.detail),
            request_id=request_id,
            errors=exc.errors,
            data=exc.data,
        )

    @app.exception_handler(HTTPException)
    async def http_exception_handler(request: Request, exc: HTTPException):
        """将 FastAPI/Starlette HTTP 异常转换为 RFC 9457 响应。"""
        request_id = _get_request_id(request)
        logger.bind(request_id=request_id).info(f"HTTPException({exc.status_code}): {exc.detail}")
        return problem_response(
            status_code=exc.status_code,
            code=_HTTP_STATUS_CODES.get(exc.status_code, f"HTTP_{exc.status_code}"),
            detail=str(exc.detail),
            request_id=request_id,
        )

    @app.exception_handler(Exception)
    async def base_exception_handler(request: Request, exc: Exception):
        """记录未处理异常，并按调试配置决定是否返回详情。"""
        request_id = _get_request_id(request)
        logger.bind(request_id=request_id).exception("Unhandled exception")
        detail = str(exc) if debug else "Internal server error"
        return problem_response(
            status_code=500,
            code="INTERNAL_SERVER_ERROR",
            detail=detail,
            request_id=request_id,
        )

    @app.exception_handler(RequestValidationError)
    async def validation_exception_handler(request: Request, exc: RequestValidationError):
        """将请求参数校验失败转换为 422 RFC 9457 响应（生产环境亦安全返回字段路径，不回显敏感输入）。"""
        request_id = _get_request_id(request)
        issues = [
            {
                "loc": list(error.get("loc", ())),
                "code": str(error.get("type", "validation_error")),
                "message": str(error.get("msg", "参数校验失败")),
            }
            for error in exc.errors()
        ]
        return problem_response(
            status_code=422,
            code="VALIDATION_ERROR",
            detail="请求参数校验失败",
            request_id=request_id,
            errors=issues,
        )
