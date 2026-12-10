# -*- coding: utf-8 -*-
"""API v2 横切 HTTP 契约原语：RFC 9457 错误响应、ETag/If-Match、Idempotency-Key、UTC 时间与分页模型。"""

from datetime import datetime, timezone
from http import HTTPStatus
from typing import Annotated, Any, Generic, TypeVar
from zoneinfo import ZoneInfo

from fastapi import Header, Response
from fastapi.responses import JSONResponse
from pydantic import BaseModel, Field, PlainSerializer

from app.core.custom_exception import CustomException

SHANGHAI_TZ = ZoneInfo("Asia/Shanghai")
T = TypeVar("T")


def utc_rfc3339(value: datetime | None) -> str | None:
    """将数据库本地时间或带时区时间统一序列化为带 Z 后缀的 RFC 3339 UTC 字符串。"""
    if value is None:
        return None
    if value.tzinfo is None:
        aware = value.replace(tzinfo=SHANGHAI_TZ)
    else:
        aware = value
    return aware.astimezone(timezone.utc).isoformat().replace("+00:00", "Z")


UtcDatetime = Annotated[
    datetime,
    PlainSerializer(lambda v: utc_rfc3339(v), return_type=str, when_used="json"),
]


class ValidationIssue(BaseModel):
    """字段级请求校验错误条目（不含敏感原始输入值）。"""

    loc: list[str | int] = Field(description="错误字段路径", examples=[["body", "temperature"]])
    code: str = Field(description="校验错误类型码", examples=["less_than_equal"])
    message: str = Field(description="可读错误描述", examples=["Input should be less than or equal to 2"])


class ProblemDetail(BaseModel):
    """RFC 9457 Problem Details 统一错误响应模型。"""

    code: str = Field(description="稳定的 UPPER_SNAKE_CASE 机器错误码", examples=["VERSION_CONFLICT"])
    title: str = Field(description="HTTP 状态对应的标准英文短标题", examples=["Precondition Failed"])
    status: int = Field(description="HTTP 状态码", examples=[412])
    detail: str = Field(description="面向用户或调用方的错误说明", examples=["资源版本已变化，请刷新后重试"])
    request_id: str | None = Field(default=None, description="请求追踪 ID", examples=["req_01JXYZ"])
    errors: list[ValidationIssue] | None = Field(default=None, description="字段级校验错误列表", examples=[None])
    data: Any = Field(default=None, description="可选的机器可读扩展上下文", examples=[None])


class PageOut(BaseModel, Generic[T]):
    """管理台偏移分页统一响应结构。"""

    items: list[T] = Field(description="当前页数据列表", examples=[[]])
    total: int = Field(ge=0, description="符合条件的总记录数", examples=[42])
    page: int = Field(ge=1, description="当前页码，从 1 开始", examples=[1])
    page_size: int = Field(ge=1, description="每页记录数", examples=[20])


class CursorPageOut(BaseModel, Generic[T]):
    """时间线与事件流游标分页统一响应结构。"""

    items: list[T] = Field(description="当前页数据列表", examples=[[]])
    next_cursor: str | None = Field(default=None, description="下一页游标，无更多数据时为空", examples=["100", None])
    has_more: bool = Field(default=False, description="是否存在更多记录", examples=[False])


def http_status_title(status_code: int) -> str:
    """获取 HTTP 状态码的标准英文短标题。"""
    try:
        return HTTPStatus(status_code).phrase
    except ValueError:
        return "Error"


def problem_response(
    *,
    status_code: int,
    code: str,
    detail: str,
    title: str | None = None,
    request_id: str | None = None,
    errors: list[dict[str, Any]] | None = None,
    data: Any = None,
) -> JSONResponse:
    """构建 RFC 9457 application/problem+json 响应。"""
    payload: dict[str, Any] = {
        "code": code,
        "title": title or http_status_title(status_code),
        "status": status_code,
        "detail": detail,
    }
    if request_id:
        payload["request_id"] = request_id
    if errors is not None:
        payload["errors"] = errors
    if data is not None:
        payload["data"] = data
    return JSONResponse(status_code=status_code, content=payload, media_type="application/problem+json")


def format_etag(version: int) -> str:
    """生成标准资源版本号 ETag。"""
    return f'"v{version}"'


def set_etag(response: Response, version: int) -> None:
    """向 HTTP 响应写入 ETag 版本头。"""
    response.headers["ETag"] = format_etag(version)


def parse_if_match(
    if_match: str | None,
    *,
    required: bool = True,
    allow_zero: bool = False,
) -> int | None:
    """解析并校验 If-Match 乐观锁请求头，返回整数版本号。"""
    if if_match is None or not if_match.strip():
        if required:
            raise CustomException(
                status_code=428,
                error_code="ETAG_REQUIRED",
                detail="缺少 If-Match 版本并发控制头",
            )
        return None
    raw = if_match.strip()
    if raw == "*":
        raise CustomException(
            status_code=412,
            error_code="ETAG_MISMATCH",
            detail="不允许使用通配符 If-Match，请提供精确版本号",
        )
    if raw.startswith("W/"):
        raw = raw[2:].strip()
    if len(raw) >= 2 and raw[0] == '"' and raw[-1] == '"':
        raw = raw[1:-1].strip()
    if raw.startswith(("v", "V")):
        raw = raw[1:]
    if not raw.isdecimal():
        raise CustomException(
            status_code=412,
            error_code="ETAG_MISMATCH",
            detail="If-Match 版本头格式无效，期望类似 \"v1\"",
        )
    version = int(raw)
    min_version = 0 if allow_zero else 1
    if version < min_version:
        raise CustomException(
            status_code=412,
            error_code="ETAG_MISMATCH",
            detail="If-Match 版本号无效",
        )
    return version


def require_if_match(if_match: str | None = Header(default=None, alias="If-Match")) -> int:
    """FastAPI 依赖：强制要求有效的 If-Match 版本号（>= 1）。"""
    version = parse_if_match(if_match, required=True, allow_zero=False)
    assert version is not None
    return version


def require_if_match_allow_zero(if_match: str | None = Header(default=None, alias="If-Match")) -> int:
    """FastAPI 依赖：强制要求有效的 If-Match 版本号（允许 0 表示首次创建）。"""
    version = parse_if_match(if_match, required=True, allow_zero=True)
    assert version is not None
    return version


def optional_if_match(if_match: str | None = Header(default=None, alias="If-Match")) -> int | None:
    """FastAPI 依赖：可选解析 If-Match 版本号。"""
    return parse_if_match(if_match, required=False, allow_zero=False)


def parse_idempotency_key(key: str | None, *, required: bool = True) -> str | None:
    """校验 Idempotency-Key 请求头。"""
    if key is None or not key.strip():
        if required:
            raise CustomException(
                status_code=400,
                error_code="IDEMPOTENCY_KEY_REQUIRED",
                detail="缺少 Idempotency-Key 请求头",
            )
        return None
    cleaned = key.strip()
    if not (1 <= len(cleaned) <= 128) or any(ch.isspace() or ord(ch) < 32 or ord(ch) == 127 for ch in cleaned):
        raise CustomException(
            status_code=400,
            error_code="IDEMPOTENCY_KEY_INVALID",
            detail="Idempotency-Key 必须为 1 到 128 个非空白可见字符",
        )
    return cleaned


def require_idempotency_key(key: str | None = Header(default=None, alias="Idempotency-Key")) -> str:
    """FastAPI 依赖：强制要求有效的 Idempotency-Key。"""
    resolved = parse_idempotency_key(key, required=True)
    assert resolved is not None
    return resolved


def optional_idempotency_key(key: str | None = Header(default=None, alias="Idempotency-Key")) -> str | None:
    """FastAPI 依赖：可选校验 Idempotency-Key。"""
    return parse_idempotency_key(key, required=False)
