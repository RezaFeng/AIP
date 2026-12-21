from collections.abc import Callable, Iterable, MutableMapping
import time
from typing import Any
from urllib.parse import parse_qsl, urlencode
from uuid import uuid4

from loguru import logger
from starlette.types import ASGIApp, Receive, Scope, Send

from app.core.http import problem_response
from app.core.tenant import unset_tenant_scope

SENSITIVE_FIELDS = frozenset(
    {
        "env",
        "bearertoken",
        "password",
        "passwd",
        "pwd",
        "secret",
        "secretkey",
        "clientsecret",
        "token",
        "accesstoken",
        "refreshtoken",
        "apikey",
        "authorization",
        "cookie",
        "sessionid",
        "credential",
        "customheaders",
        "sensitiveheaders",
        "headers",
        "mcpbearertoken",
        "sourcecode",
        "currentpassword",
        "newpassword",
        "oldpassword",
        "passwordconfirmation",
        "files",
        "query",
        "extractedtext",
        "samples",
    }
)
_PRIVATE_PREFIXES = ("/api/v2/protocols/ag-ui", "/api/v2/sessions", "/api/v2/spaces", "/api/v2/runs", "/api/v2/automations", "/api/v2/projects")


class UploadTooLargeError(Exception):
    """上传请求在接收过程中超过总字节上限。"""


def _decode_headers(raw_headers: Any) -> dict[str, str]:
    return {k.decode().lower(): v.decode() for k, v in raw_headers}


def _parse_header_list(value: str | Iterable[str] | None) -> set[str]:
    if not value:
        return set()
    items = value.split(",") if isinstance(value, str) else value
    return {str(h).strip().lower() for h in items if str(h).strip()}


def _is_sensitive_field(key: str, sensitive_headers: set[str]) -> bool:
    norm = "".join(c for c in key.lower() if c.isalnum())
    return norm in SENSITIVE_FIELDS or norm in {"".join(c for c in h if c.isalnum()) for h in sensitive_headers}


def _get_client_ip(headers: dict[str, str], client: Any) -> str:
    if xff := headers.get("x-forwarded-for"):
        return xff.split(",")[0].strip()
    return client[0] if client else "0.0.0.0"


class ArtifactUploadLimitMiddleware:
    """在 multipart 解析前限制文件上传请求的实际接收字节数。"""

    def __init__(self, app: ASGIApp, limit_resolver: Callable[[str, str], int | None], max_bytes: int | None = None):
        self.app, self.limit_resolver, self.max_bytes = app, limit_resolver, max_bytes

    async def __call__(self, scope: Scope, receive: Receive, send: Send) -> None:
        if scope["type"] != "http":
            await self.app(scope, receive, send)
            return
        limit = self.limit_resolver(scope.get("method", ""), scope.get("path", ""))
        if limit is None:
            await self.app(scope, receive, send)
            return
        if self.max_bytes is not None:
            limit = min(self.max_bytes, limit)
        cl = _decode_headers(scope.get("headers", [])).get("content-length")
        if cl and cl.isdecimal() and int(cl) > limit:
            await problem_response(status_code=413, code="PAYLOAD_TOO_LARGE", detail="上传请求超过大小限制")(scope, receive, send)
            return
        received, limit_sent = 0, False

        async def limited_receive() -> MutableMapping[str, Any]:
            nonlocal received
            message = await receive()
            if message.get("type") == "http.request":
                received += len(message.get("body", b""))
                if received > limit:
                    raise UploadTooLargeError()
            return message

        async def limited_send(message: MutableMapping[str, Any]) -> None:
            nonlocal limit_sent
            if received > limit:
                if not limit_sent:
                    limit_sent = True
                    await problem_response(status_code=413, code="PAYLOAD_TOO_LARGE", detail="上传请求超过大小限制")(scope, receive, send)
                return
            await send(message)

        try:
            await self.app(scope, limited_receive, limited_send)
        except UploadTooLargeError:
            if not limit_sent:
                await problem_response(status_code=413, code="PAYLOAD_TOO_LARGE", detail="上传请求超过大小限制")(scope, receive, send)


class RequestLoggingMiddleware:
    """请求级 UNSET 租户重置、请求 ID 透传、耗时头与脱敏访问日志中间件。"""

    def __init__(
        self,
        app: ASGIApp,
        *,
        log_headers: bool = False,
        log_body: bool = False,
        max_body_size: int = 1024 * 1024,
        exclude_paths: Iterable[str] | None = None,
        sensitive_headers: str | Iterable[str] | None = None,
        mask_sensitive_headers: bool = True,
    ):
        del log_body, max_body_size
        self.app = app
        self.log_headers = log_headers
        self.exclude_paths = set(exclude_paths or [])
        self.sensitive_headers = _parse_header_list(sensitive_headers)
        self.mask_sensitive_headers = mask_sensitive_headers

    def _is_excluded(self, path: str) -> bool:
        return any((p.endswith("*") and path.startswith(p[:-1])) or path == p for p in self.exclude_paths)

    async def __call__(self, scope: Scope, receive: Receive, send: Send) -> None:
        if scope["type"] != "http":
            await self.app(scope, receive, send)
            return
        with unset_tenant_scope():
            path = scope.get("path", "")
            if self._is_excluded(path):
                await self.app(scope, receive, send)
                return
            start = time.perf_counter()
            headers = _decode_headers(scope.get("headers", []))
            method = scope.get("method", "")
            query_string = scope.get("query_string", b"").decode(errors="replace")
            request_id = headers.get("x-request-id") or headers.get("x-log-uuid") or uuid4().hex[:12]
            scope.setdefault("state", {})["request_id"] = request_id
            status_code = None

            async def send_wrapper(message: MutableMapping[str, Any]) -> None:
                nonlocal status_code
                if message["type"] == "http.response.start":
                    status_code = message.get("status")
                    resp_headers = list(message.get("headers", []))
                    resp_headers.append((b"x-process-time", f"{time.perf_counter() - start:.6f}".encode()))
                    if not any(k.lower() == b"x-request-id" for k, _ in resp_headers):
                        resp_headers.append((b"x-request-id", request_id.encode()))
                    message["headers"] = resp_headers
                await send(message)

            try:
                await self.app(scope, receive, send_wrapper)
            except Exception:
                logger.exception("请求处理异常")
                raise
            finally:
                elapsed_ms = (time.perf_counter() - start) * 1000
                masked_q = urlencode(
                    [(k, "***" if _is_sensitive_field(k, self.sensitive_headers) else v) for k, v in parse_qsl(query_string, keep_blank_values=True)]
                )
                full_path = f"{path}?{masked_q}" if query_string else path
                logger.info(f"{method} {full_path} {status_code} {elapsed_ms:.2f}ms ip={_get_client_ip(headers, scope.get('client'))} rid={request_id}")
                if self.log_headers and not path.rstrip("/").startswith(_PRIVATE_PREFIXES):
                    logged = {k: ("***" if self.mask_sensitive_headers and k in self.sensitive_headers else v) for k, v in headers.items()}
                    logger.info("headers: {}", logged)


MyMiddleware = RequestLoggingMiddleware
