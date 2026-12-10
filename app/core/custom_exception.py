# -*- coding: utf-8 -*-
# @Time    : 2026-10-20 14:55:26
# @Author  : yangyuexiong
# @File    : custom_exception.py

from typing import Any

from fastapi import HTTPException

_STATUS_DEFAULT_CODES: dict[int, str] = {
    400: "BAD_REQUEST",
    401: "UNAUTHORIZED",
    403: "FORBIDDEN",
    404: "NOT_FOUND",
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


class CustomException(HTTPException):
    def __init__(
        self,
        status_code: int = 400,
        detail: str = "出现异常",
        custom_code: int | None = None,
        data: Any = None,
        *,
        error_code: str | None = None,
        errors: list[dict[str, Any]] | None = None,
    ) -> None:
        """保存 HTTP 状态、机器错误码、可读说明与可选扩展数据。"""
        super().__init__(status_code=status_code, detail=detail)
        self.custom_code = custom_code if custom_code is not None else status_code
        self.error_code = error_code or _STATUS_DEFAULT_CODES.get(status_code, f"HTTP_{status_code}")
        self.data = data
        self.errors = errors
