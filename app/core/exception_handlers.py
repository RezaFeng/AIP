from fastapi import FastAPI, HTTPException, Request
from fastapi.exceptions import RequestValidationError
from loguru import logger

from app.core.custom_exception import CustomException
from app.core.execution import RunConflictError, RunNotFoundError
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


def register_exception_handlers(app: FastAPI, debug: bool) -> None:
    """注册全局 RFC 9457 Problem Details 与标准领域异常处理器。"""

    def _rid(request: Request) -> str | None:
        return getattr(request.state, "request_id", None) or request.headers.get("x-request-id")

    @app.exception_handler(CustomException)
    async def custom_exception_handler(request: Request, exc: CustomException):
        rid = _rid(request)
        logger.bind(request_id=rid).warning(f"CustomException({exc.error_code}): {exc.detail}")
        return problem_response(status_code=exc.status_code, code=exc.error_code, detail=str(exc.detail), request_id=rid, errors=exc.errors, data=exc.data)

    @app.exception_handler(PermissionError)
    async def permission_error_handler(request: Request, exc: PermissionError):
        return problem_response(status_code=403, code="FORBIDDEN", detail=str(exc) or "无权访问该资源", request_id=_rid(request))

    @app.exception_handler(RunNotFoundError)
    async def run_not_found_handler(request: Request, exc: RunNotFoundError):
        return problem_response(status_code=404, code="NOT_FOUND", detail=str(exc) or "运行不存在", request_id=_rid(request))

    @app.exception_handler(RunConflictError)
    async def run_conflict_handler(request: Request, exc: RunConflictError):
        return problem_response(status_code=409, code="CONFLICT", detail=str(exc) or "运行状态冲突", request_id=_rid(request))

    @app.exception_handler(HTTPException)
    async def http_exception_handler(request: Request, exc: HTTPException):
        rid = _rid(request)
        logger.bind(request_id=rid).info(f"HTTPException({exc.status_code}): {exc.detail}")
        code = _HTTP_STATUS_CODES.get(exc.status_code, f"HTTP_{exc.status_code}")
        return problem_response(status_code=exc.status_code, code=code, detail=str(exc.detail), request_id=rid)

    @app.exception_handler(RequestValidationError)
    async def validation_exception_handler(request: Request, exc: RequestValidationError):
        issues = [
            {"loc": list(e.get("loc", ())), "code": str(e.get("type", "validation_error")), "message": str(e.get("msg", "参数校验失败"))} for e in exc.errors()
        ]
        return problem_response(status_code=422, code="VALIDATION_ERROR", detail="请求参数校验失败", request_id=_rid(request), errors=issues)

    @app.exception_handler(Exception)
    async def base_exception_handler(request: Request, exc: Exception):
        rid = _rid(request)
        logger.bind(request_id=rid).exception("Unhandled exception")
        return problem_response(status_code=500, code="INTERNAL_SERVER_ERROR", detail=str(exc) if debug else "Internal server error", request_id=rid)
