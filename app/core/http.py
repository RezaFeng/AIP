"""API v2 横切 HTTP 契约原语：RFC 9457 错误响应、ETag/If-Match、Idempotency-Key、UTC 时间与分页模型。"""

from datetime import datetime, timezone
from http import HTTPStatus
from typing import Annotated, Any, Generic, TypeVar
from zoneinfo import ZoneInfo

from fastapi import Header, Response
from fastapi.responses import JSONResponse
from pydantic import BaseModel, Field, PlainSerializer

from app.core.custom_exception import CustomException as CustomException

SHANGHAI_TZ = ZoneInfo("Asia/Shanghai")
T = TypeVar("T")


def utc_rfc3339(value: datetime | None) -> str | None:
    if value is None:
        return None
    aware = value.replace(tzinfo=SHANGHAI_TZ) if value.tzinfo is None else value
    return aware.astimezone(timezone.utc).isoformat().replace("+00:00", "Z")


UtcDatetime = Annotated[datetime, PlainSerializer(lambda v: utc_rfc3339(v), return_type=str, when_used="json")]


class ValidationIssue(BaseModel):
    loc: list[str | int] = Field(description="错误字段路径", examples=[["body", "temperature"]])
    code: str = Field(description="校验错误类型码", examples=["less_than_equal"])
    message: str = Field(description="可读错误描述", examples=["Input should be less than or equal to 2"])


class ProblemDetail(BaseModel):
    code: str = Field(description="稳定的 UPPER_SNAKE_CASE 机器错误码", examples=["VERSION_CONFLICT"])
    title: str = Field(description="HTTP 状态对应的标准英文短标题", examples=["Precondition Failed"])
    status: int = Field(description="HTTP 状态码", examples=[412])
    detail: str = Field(description="面向用户或调用方的错误说明", examples=["资源版本已变化，请刷新后重试"])
    request_id: str | None = Field(default=None, description="请求追踪 ID", examples=["req_01JXYZ"])
    errors: list[ValidationIssue] | None = Field(default=None, description="字段级校验错误列表", examples=[None])
    data: Any = Field(default=None, description="可选的机器可读扩展上下文", examples=[None])


class PageOut(BaseModel, Generic[T]):
    items: list[T] = Field(description="当前页数据列表", examples=[[]])
    total: int = Field(ge=0, description="符合条件的总记录数", examples=[42])
    page: int = Field(ge=1, description="当前页码，从 1 开始", examples=[1])
    page_size: int = Field(ge=1, description="每页记录数", examples=[20])


class CursorPageOut(BaseModel, Generic[T]):
    items: list[T] = Field(description="当前页数据列表", examples=[[]])
    next_cursor: str | None = Field(default=None, description="下一页游标，无更多数据时为空", examples=["100", None])
    has_more: bool = Field(default=False, description="是否存在更多记录", examples=[False])


def http_status_title(status_code: int) -> str:
    try:
        return HTTPStatus(status_code).phrase
    except ValueError:
        return "Error"


def problem_response(
    *, status_code: int, code: str, detail: str, title: str | None = None,
    request_id: str | None = None, errors: list[dict[str, Any]] | None = None, data: Any = None,
) -> JSONResponse:
    payload: dict[str, Any] = {"code": code, "title": title or http_status_title(status_code), "status": status_code, "detail": detail}
    if request_id:
        payload["request_id"] = request_id
    if errors is not None:
        payload["errors"] = errors
    if data is not None:
        payload["data"] = data
    return JSONResponse(status_code=status_code, content=payload, media_type="application/problem+json")


def format_etag(version: int) -> str:
    return f'"v{version}"'


def set_etag(response: Response, version: int) -> None:
    response.headers["ETag"] = format_etag(version)


def parse_if_match(if_match: str | None, *, required: bool = True, allow_zero: bool = False) -> int | None:
    if if_match is None or not if_match.strip():
        if required:
            raise CustomException(status_code=428, error_code="ETAG_REQUIRED", detail="缺少 If-Match 版本并发控制头")
        return None
    raw = if_match.strip()
    if raw == "*":
        raise CustomException(status_code=412, error_code="ETAG_MISMATCH", detail="不允许使用通配符 If-Match，请提供精确版本号")
    if raw.startswith("W/"):
        raw = raw[2:].strip()
    if len(raw) >= 2 and raw[0] == '"' and raw[-1] == '"':
        raw = raw[1:-1].strip()
    if raw.startswith(("v", "V")):
        raw = raw[1:]
    if not raw.isdecimal():
        raise CustomException(status_code=412, error_code="ETAG_MISMATCH", detail='If-Match 版本头格式无效，期望类似 "v1"')
    version = int(raw)
    if version < (0 if allow_zero else 1):
        raise CustomException(status_code=412, error_code="ETAG_MISMATCH", detail="If-Match 版本号无效")
    return version


def require_if_match(if_match: str | None = Header(default=None, alias="If-Match")) -> int:
    version = parse_if_match(if_match, required=True, allow_zero=False)
    assert version is not None
    return version


def require_if_match_allow_zero(if_match: str | None = Header(default=None, alias="If-Match")) -> int:
    version = parse_if_match(if_match, required=True, allow_zero=True)
    assert version is not None
    return version


def optional_if_match(if_match: str | None = Header(default=None, alias="If-Match")) -> int | None:
    return parse_if_match(if_match, required=False, allow_zero=False)


def parse_idempotency_key(key: str | None, *, required: bool = True) -> str | None:
    if key is None or not key.strip():
        if required:
            raise CustomException(status_code=400, error_code="IDEMPOTENCY_KEY_REQUIRED", detail="缺少 Idempotency-Key 请求头")
        return None
    cleaned = key.strip()
    if not (1 <= len(cleaned) <= 128) or any(ch.isspace() or ord(ch) < 32 or ord(ch) == 127 for ch in cleaned):
        raise CustomException(status_code=400, error_code="IDEMPOTENCY_KEY_INVALID", detail="Idempotency-Key 必须为 1 到 128 个非空白可见字符")
    return cleaned


def require_idempotency_key(key: str | None = Header(default=None, alias="Idempotency-Key")) -> str:
    resolved = parse_idempotency_key(key, required=True)
    assert resolved is not None
    return resolved


def optional_idempotency_key(key: str | None = Header(default=None, alias="Idempotency-Key")) -> str | None:
    return parse_idempotency_key(key, required=False)
