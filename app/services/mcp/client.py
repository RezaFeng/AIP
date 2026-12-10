import asyncio
from collections.abc import Awaitable, Callable, Mapping, Sequence
from contextlib import asynccontextmanager
from dataclasses import dataclass, field
from datetime import timedelta
import hashlib
import json
import re
import ssl
import time
from typing import Any

import anyio
import httpx
from jsonschema import Draft202012Validator
from jsonschema.exceptions import SchemaError
from mcp import ClientSession as SDKClientSession, McpError
from mcp.client.streamable_http import streamable_http_client
from mcp.types import CancelledNotification, CancelledNotificationParams, ClientNotification

from app.core.credentials import decrypt_credentials
from app.core.enums.mcp import McpAuthType, McpTransport
from app.core.enums.run import RunCallFailure
from app.core.settings import McpSettings
from app.services.tools.execution import ToolNotSentError, ToolNotSentTimeoutError, mark_request_not_sent

_SHARED_SSL_CONTEXT = ssl.create_default_context()
_HEADER_NAME_RE = re.compile(r"[!#$%&'*+.^_`|~0-9A-Za-z-]{1,64}")
_RESERVED_HEADERS = frozenset(
    {
        "authorization",
        "proxy-authorization",
        "host",
        "connection",
        "content-length",
        "content-type",
        "accept",
        "accept-encoding",
        "transfer-encoding",
        "upgrade",
        "te",
        "trailer",
        "keep-alive",
        "cookie",
        "set-cookie",
        "origin",
        "referer",
        "user-agent",
    }
)


class McpSessionLostError(ToolNotSentError):
    def __init__(self, message: str = "MCP 会话已失效", *, failure_code: RunCallFailure = RunCallFailure.CONNECTION_FAILED) -> None:
        super().__init__(message, failure_code=failure_code)


def validate_header_name(value: str) -> str:
    if not _HEADER_NAME_RE.fullmatch(value):
        raise ValueError("MCP Header 名称无效")
    name = value.lower()
    if name in _RESERVED_HEADERS or name.startswith(("mcp-", "sec-", "proxy-", "x-forwarded-", "forwarded")):
        raise ValueError("MCP Header 名称属于保留字段")
    return name


def normalize_headers(values: Mapping[str, Any], *, removal: bool = False) -> dict[str, str | None]:
    normalized: dict[str, str | None] = {}
    if len(values) > 16:
        raise ValueError("MCP 自定义 Header 最多 16 项")
    for key, value in values.items():
        name = validate_header_name(key)
        if name in normalized:
            raise ValueError("MCP Header 名称不允许大小写重复")
        if value is None and removal:
            normalized[name] = None
        elif not isinstance(value, str) or not value or any(ord(c) < 32 or ord(c) > 126 for c in value) or len(value.encode()) > 4096:
            raise ValueError("MCP Header 值须为非空可打印 ASCII，且不超过 4096 字节")
        else:
            normalized[name] = value
    return normalized


@dataclass(frozen=True, slots=True)
class McpAuthMaterial:
    url: str
    stateful: bool
    request_headers: dict[str, str]
    redact_secrets: tuple[str, ...]
    fingerprint: str


def resolve_auth_material(
    config: Mapping[str, Any],
    encrypted_credentials: str | None,
    *,
    config_version: int | None = None,
    require_key: bool = True,
) -> McpAuthMaterial:
    if not isinstance(config, Mapping):
        raise TypeError("MCP 配置必须为结构化映射")
    if config.get("transport") != McpTransport.STREAMABLE_HTTP:
        raise ValueError("仅支持 Streamable HTTP MCP 连接")
    url = config.get("url")
    if not isinstance(url, str) or not url:
        raise ValueError("HTTP 连接必须提供有效的 MCP URL")
    key, raw_secrets = decrypt_credentials(encrypted_credentials)
    mode = config.get("auth_type", McpAuthType.BEARER if key else McpAuthType.NONE)
    plain_headers = {k: v for k, v in normalize_headers(config.get("headers") or {}).items() if v is not None}
    secret_headers = {k: v for k, v in normalize_headers(raw_secrets).items() if v is not None}
    if set(plain_headers) & set(secret_headers):
        raise ValueError("普通和敏感 MCP Header 名称冲突")
    merged_headers: dict[str, str] = {**plain_headers, **secret_headers}
    if len(merged_headers) > 16:
        raise ValueError("MCP 自定义 Header 合计最多 16 项")
    if require_key and mode != McpAuthType.NONE and not key:
        raise ValueError("MCP 鉴权密钥尚未配置，请补充后重新发现和同步工具")
    if mode == McpAuthType.BEARER:
        if key:
            merged_headers["authorization"] = f"Bearer {key}"
    elif mode == McpAuthType.API_KEY:
        api_key_header = validate_header_name(config.get("api_key_header") or "X-API-Key")
        if api_key_header in merged_headers:
            raise ValueError("MCP API Key Header 与自定义 Header 冲突")
        if key:
            merged_headers[api_key_header] = key
    elif mode != McpAuthType.NONE:
        raise ValueError("MCP 鉴权方式无效")
    if len(merged_headers) > 17 or sum(len(k.encode()) + len(v.encode()) + 4 for k, v in merged_headers.items()) > 16384:
        raise ValueError("MCP 请求头总量超过 16 KiB 或数量上限")
    stateful = bool(config.get("stateful", False))
    redact_secrets = tuple(sorted({s for s in (key, *secret_headers.values()) if isinstance(s, str) and s}, key=len, reverse=True))
    digest_payload = json.dumps([url, stateful, sorted(merged_headers.items()), config_version], ensure_ascii=False, separators=(",", ":"))
    fingerprint = hashlib.sha256(digest_payload.encode()).hexdigest()
    return McpAuthMaterial(
        url=url,
        stateful=stateful,
        request_headers=merged_headers,
        redact_secrets=redact_secrets,
        fingerprint=fingerprint,
    )


def is_mcp_timeout(exc: BaseException) -> bool:
    if isinstance(exc, BaseExceptionGroup):
        return bool(exc.exceptions) and all(is_mcp_timeout(item) for item in exc.exceptions)
    return isinstance(exc, (TimeoutError, httpx.TimeoutException)) or (isinstance(exc, McpError) and exc.error.code == 408)


def is_session_terminated(exc: BaseException) -> bool:
    if isinstance(exc, BaseExceptionGroup):
        return bool(exc.exceptions) and all(is_session_terminated(item) for item in exc.exceptions)
    return isinstance(exc, McpError) and exc.error.code == 32600 and exc.error.message == "Session terminated"


def is_transport_closed(exc: BaseException) -> bool:
    if isinstance(exc, BaseExceptionGroup):
        return bool(exc.exceptions) and any(is_transport_closed(item) for item in exc.exceptions)
    if isinstance(exc, (anyio.ClosedResourceError, anyio.BrokenResourceError, anyio.EndOfStream)):
        return True
    cause = exc.__cause__
    if cause is not None and cause is not exc:
        return is_transport_closed(cause)
    return False


def _unwrap_error(exc: BaseException) -> BaseException:
    if isinstance(exc, BaseExceptionGroup) and len(exc.exceptions) == 1:
        return _unwrap_error(exc.exceptions[0])
    return exc


def _classify_unsent_failure(exc: BaseException) -> RunCallFailure:
    unwrapped = _unwrap_error(exc)
    explicit = getattr(unwrapped, "failure_code", None)
    if isinstance(explicit, RunCallFailure):
        return explicit
    if isinstance(unwrapped, httpx.HTTPStatusError):
        status = unwrapped.response.status_code
        if status in (401, 403):
            return RunCallFailure.AUTHENTICATION_FAILED
        return RunCallFailure.RATE_LIMITED if status == 429 else RunCallFailure.REMOTE_ERROR
    if is_mcp_timeout(unwrapped):
        return RunCallFailure.TIMEOUT
    if (
        isinstance(unwrapped, (httpx.TransportError, ConnectionError, McpSessionLostError))
        or is_transport_closed(unwrapped)
        or is_session_terminated(unwrapped)
    ):
        return RunCallFailure.CONNECTION_FAILED
    return RunCallFailure.EXECUTION_ERROR


@dataclass(slots=True)
class _TransportControl:
    cancel_remote: Callable[[Any, str | None], Awaitable[None]] | None = None
    get_session_id: Callable[[], str | None] | None = None
    protocol_version: str | None = None


class _McpClientSession(SDKClientSession):
    def __init__(self, *args, control: _TransportControl | None = None, **kwargs) -> None:
        super().__init__(*args, **kwargs)
        self._transport_control = control

    async def _validate_tool_result(self, name: str, result: Any) -> None:
        return None

    async def send_request(self, request, result_type, **kwargs):
        request_id = self._request_id
        try:
            return await super().send_request(request, result_type, **kwargs)
        except BaseException as exc:
            should_cancel = request.root.method != "initialize" and (
                isinstance(exc, (asyncio.CancelledError, TimeoutError, httpx.TimeoutException))
                or (isinstance(exc, McpError) and exc.error.code == 408)
            )
            if not should_cancel:
                raise

            async def notify_cancel() -> None:
                with anyio.CancelScope(shield=True):
                    with anyio.move_on_after(1):
                        try:
                            control = self._transport_control
                            if control is not None and control.cancel_remote is not None:
                                await control.cancel_remote(request_id, control.protocol_version)
                            else:
                                await self.send_notification(
                                    ClientNotification(
                                        CancelledNotification(
                                            method="notifications/cancelled",
                                            params=CancelledNotificationParams(
                                                requestId=request_id,
                                                reason="Client cancelled or timed out",
                                            ),
                                        )
                                    )
                                )
                        except Exception:
                            pass

            control_task = asyncio.create_task(notify_cancel())
            while not control_task.done():
                try:
                    await asyncio.shield(control_task)
                except asyncio.CancelledError:
                    continue
            raise


class McpSessionHandle:
    def __init__(self, session: Any, control: _TransportControl | None = None, *, protocol_version: str | None = None) -> None:
        self.session = session
        self.control = control
        self._protocol_version = protocol_version
        if control is not None and protocol_version is not None:
            control.protocol_version = protocol_version

    @property
    def session_id(self) -> str | None:
        getter = self.control.get_session_id if self.control is not None else None
        return getter() if callable(getter) else None

    @property
    def protocol_version(self) -> str | None:
        return self._protocol_version

    async def list_tools(self, *, cursor: str | None = None):
        return await self.session.list_tools(cursor=cursor)

    async def call_tool(
        self,
        name: str,
        *,
        arguments: dict,
        read_timeout_seconds: timedelta | None = None,
        progress_callback=None,
    ):
        kwargs: dict[str, Any] = {
            "arguments": arguments,
            "read_timeout_seconds": read_timeout_seconds,
        }
        if progress_callback is not None:
            kwargs["progress_callback"] = progress_callback
        return await self.session.call_tool(name, **kwargs)


@asynccontextmanager
async def open_mcp_session(
    auth: McpAuthMaterial,
    timeout_seconds: int,
    *,
    pooled: bool = False,
    settings: McpSettings | None = None,
):
    active = settings or McpSettings()
    read_timeout = None if pooled else timeout_seconds
    async with httpx.AsyncClient(
        headers=auth.request_headers,
        timeout=httpx.Timeout(active.connect_timeout_seconds, read=read_timeout),
        verify=_SHARED_SSL_CONTEXT,
        trust_env=False,
    ) as client:
        async with streamable_http_client(auth.url, http_client=client, terminate_on_close=False) as streams:
            async def cancel_remote(request_id: Any, protocol_version: str | None) -> None:
                headers = {"Content-Type": "application/json", "Accept": "application/json, text/event-stream"}
                session_id = streams[2]()
                if session_id:
                    headers["Mcp-Session-Id"] = session_id
                if protocol_version:
                    headers["Mcp-Protocol-Version"] = protocol_version
                await client.post(
                    auth.url,
                    headers=headers,
                    timeout=1,
                    json={
                        "jsonrpc": "2.0",
                        "method": "notifications/cancelled",
                        "params": {"requestId": request_id, "reason": "Client cancelled or timed out"},
                    },
                )

            control = _TransportControl(cancel_remote=cancel_remote, get_session_id=streams[2])
            try:
                async with _McpClientSession(
                    streams[0],
                    streams[1],
                    read_timeout_seconds=timedelta(seconds=timeout_seconds),
                    control=control,
                ) as session:
                    initialized = await session.initialize()
                    yield McpSessionHandle(session, control, protocol_version=getattr(initialized, "protocolVersion", None))
            finally:
                session_id = streams[2]()
                if session_id:
                    with anyio.CancelScope(shield=True):
                        with anyio.move_on_after(3):
                            try:
                                await client.delete(
                                    auth.url,
                                    timeout=3,
                                    headers={
                                        "Mcp-Session-Id": session_id,
                                        **({"Mcp-Protocol-Version": control.protocol_version} if control.protocol_version else {}),
                                    },
                                )
                            except Exception:
                                pass


async def _await_shielded_tasks(tasks: Sequence[asyncio.Task]) -> None:
    if not tasks:
        return
    closing = asyncio.gather(*tasks, return_exceptions=True)
    while not closing.done():
        try:
            await asyncio.shield(closing)
        except asyncio.CancelledError:
            continue


@dataclass
class _PoolEntry:
    run_id: str
    connection_id: int | str
    key: tuple
    stateful: bool = False
    created: float = field(default_factory=time.monotonic)
    touched: float = field(default_factory=time.monotonic)
    session: Any = None
    task: asyncio.Task | None = None
    stop_event: asyncio.Event | None = None
    done_event: asyncio.Event | None = None
    fatal_error: BaseException | None = None
    init_task: asyncio.Task | None = None
    serial_lock: asyncio.Lock = field(default_factory=asyncio.Lock)
    in_flight: int = 0


class McpSessionPool:
    def __init__(self, *, settings: McpSettings | None = None) -> None:
        self.settings = settings or McpSettings()
        self._entries: dict[tuple, _PoolEntry] = {}
        self._by_run: dict[str, set[tuple]] = {}
        self._lost_runs: set[str] = set()
        self._closed = False

    def _is_entry_expired(self, entry: _PoolEntry, now: float) -> bool:
        if entry.task is None or entry.task.done() or entry.session is None:
            return True
        if now - entry.created >= self.settings.session_max_seconds:
            return True
        if entry.in_flight == 0 and now - entry.touched >= self.settings.session_idle_seconds:
            return True
        return False

    def _register_entry(self, entry: _PoolEntry) -> None:
        self._entries[entry.key] = entry
        self._by_run.setdefault(entry.run_id, set()).add(entry.key)

    def _detach_entry(self, entry: _PoolEntry) -> None:
        if self._entries.get(entry.key) is entry:
            self._entries.pop(entry.key, None)
        keys = self._by_run.get(entry.run_id)
        if keys is not None:
            keys.discard(entry.key)
            if not keys:
                self._by_run.pop(entry.run_id, None)

    async def _stop_entry_task(self, entry: _PoolEntry) -> None:
        task = entry.task
        stop_event = entry.stop_event
        done_event = entry.done_event
        entry.task = None
        entry.stop_event = None
        entry.done_event = None
        entry.session = None
        if stop_event is not None:
            stop_event.set()
        if done_event is not None:
            done_event.set()
        if task is not None:
            await _await_shielded_tasks((task,))

    async def _close_entry(self, entry: _PoolEntry) -> None:
        self._detach_entry(entry)
        await self._stop_entry_task(entry)

    async def _close_entry_if_same(self, entry: _PoolEntry, session: Any) -> None:
        if entry.session is not session:
            return
        await self._close_entry(entry)

    async def _start_entry(self, entry: _PoolEntry, factory) -> None:
        await self._stop_entry_task(entry)
        if self._closed or entry.run_id in self._lost_runs or self._entries.get(entry.key) is not entry:
            raise McpSessionLostError("MCP 会话已被清理，业务调用尚未发送")
        ready = asyncio.Event()
        stop_event = asyncio.Event()
        done_event = asyncio.Event()
        start_error: list[BaseException] = []
        entry.fatal_error = None

        async def lifecycle() -> None:
            try:
                async with factory() as session:
                    entry.session = session
                    if getattr(session, "session_id", None):
                        entry.stateful = True
                    now = time.monotonic()
                    entry.created = now
                    entry.touched = now
                    ready.set()
                    await stop_event.wait()
            except BaseException as exc:
                unwrapped = _unwrap_error(exc)
                entry.fatal_error = unwrapped
                if not ready.is_set():
                    start_error.append(unwrapped)
                    ready.set()
            finally:
                entry.session = None
                done_event.set()

        entry.stop_event = stop_event
        entry.done_event = done_event
        entry.task = asyncio.create_task(lifecycle())
        await ready.wait()
        if start_error:
            await self._close_entry(entry)
            raise start_error[0]

    async def _ensure_session(self, entry: _PoolEntry, factory) -> tuple[Any, asyncio.Event | None]:
        now = time.monotonic()
        if not self._is_entry_expired(entry, now):
            return entry.session, entry.done_event
        if entry.init_task is None or entry.init_task.done():
            async def initialize() -> None:
                current_now = time.monotonic()
                if not self._is_entry_expired(entry, current_now):
                    return
                if entry.task is not None and entry.stateful:
                    await self.close_run(entry.run_id, lost=True)
                    raise McpSessionLostError("MCP 有状态会话已失效，请核实已执行结果后发起新任务")
                await self._start_entry(entry, factory)

            init_task = asyncio.create_task(initialize())
            init_task.add_done_callback(lambda finished: finished.exception() if not finished.cancelled() else None)
            entry.init_task = init_task
        task = entry.init_task
        try:
            await asyncio.shield(task)
        finally:
            if entry.init_task is task and task.done():
                entry.init_task = None
        if entry.session is None:
            raise McpSessionLostError("MCP 会话已被清理，业务调用尚未发送")
        return entry.session, entry.done_event

    async def invoke(
        self,
        *,
        run_id: str,
        owner_id: int,
        connection_id: int | str,
        fingerprint: str,
        stateful: bool,
        factory,
        operation,
        call_timeout: float | None = None,
        can_retry: Callable[[], bool] | None = None,
    ):
        if self._closed or run_id in self._lost_runs:
            raise McpSessionLostError("MCP 会话已关闭或过期，请核实已执行结果后发起新任务")
        key = (owner_id, run_id, connection_id, fingerprint)
        stale_siblings: list[_PoolEntry] = []
        for existing_key in list(self._by_run.get(run_id, ())):
            if existing_key[:3] == key[:3] and existing_key != key:
                existing_entry = self._entries.get(existing_key)
                if existing_entry is None:
                    continue
                if existing_entry.stateful:
                    self._lost_runs.add(run_id)
                    raise McpSessionLostError("同一有状态连接的配置或凭据已变化，不能复用原会话")
                self._detach_entry(existing_entry)
                stale_siblings.append(existing_entry)
        entry = self._entries.get(key)
        if entry is None:
            if (
                len(self._entries) >= self.settings.session_max_per_worker
                or len(self._by_run.get(run_id, ())) >= self.settings.session_max_per_run
            ):
                raise ToolNotSentError("MCP 会话资源已达上限，请结束其他任务后重试", failure_code=RunCallFailure.RATE_LIMITED)
            entry = _PoolEntry(run_id=run_id, connection_id=connection_id, key=key, stateful=stateful)
            self._register_entry(entry)
        for sibling in stale_siblings:
            await self._stop_entry_task(sibling)

        async def execute_once(session: Any, done_event: asyncio.Event | None):
            entry.in_flight += 1
            entry.touched = time.monotonic()
            op_task = asyncio.create_task(operation(session))
            watch_task = asyncio.create_task(done_event.wait()) if done_event is not None else None
            try:
                waiters = {op_task} | ({watch_task} if watch_task is not None else set())
                done, pending = await asyncio.wait(waiters, timeout=call_timeout, return_when=asyncio.FIRST_COMPLETED)
                if not done:
                    for task in pending:
                        task.cancel()
                    await asyncio.gather(*pending, return_exceptions=True)
                    raise TimeoutError("MCP 单次操作超时")
                if op_task in done:
                    if watch_task is not None and not watch_task.done():
                        watch_task.cancel()
                        await asyncio.gather(watch_task, return_exceptions=True)
                    return op_task.result()
                op_task.cancel()
                await asyncio.gather(op_task, return_exceptions=True)
                if entry.fatal_error is not None:
                    raise entry.fatal_error
                raise McpSessionLostError("MCP 会话已关闭")
            except TimeoutError:
                raise TimeoutError("MCP 单次操作超时") from None
            except Exception as exc:
                if is_mcp_timeout(exc):
                    raise TimeoutError("MCP 单次操作超时") from None
                raise
            finally:
                if not op_task.done():
                    op_task.cancel()
                    await asyncio.gather(op_task, return_exceptions=True)
                if watch_task is not None and not watch_task.done():
                    watch_task.cancel()
                    await asyncio.gather(watch_task, return_exceptions=True)
                entry.in_flight = max(0, entry.in_flight - 1)
                entry.touched = time.monotonic()

        async def run_with_mode(session: Any, done_event: asyncio.Event | None):
            if entry.stateful:
                async with entry.serial_lock:
                    return await execute_once(session, done_event)
            return await execute_once(session, done_event)

        def can_retry_stateless(exc: Exception) -> bool:
            if entry.stateful:
                return False
            if is_session_terminated(exc):
                return True
            if can_retry is not None and not can_retry():
                return False
            return is_transport_closed(exc) or isinstance(exc, (McpSessionLostError, httpx.HTTPError))

        session, session_done = await self._ensure_session(entry, factory)
        try:
            return await run_with_mode(session, session_done)
        except TimeoutError:
            raise
        except Exception as exc:
            if can_retry_stateless(exc):
                if self._closed or run_id in self._lost_runs:
                    raise McpSessionLostError("MCP 会话已被清理，业务调用尚未发送") from exc
                active_entry = self._entries.get(key)
                if active_entry is None:
                    active_entry = entry
                    self._register_entry(entry)
                if active_entry.session is session or self._is_entry_expired(active_entry, time.monotonic()):
                    await self._start_entry(active_entry, factory)
                restarted, restarted_done = active_entry.session, active_entry.done_event
                try:
                    return await run_with_mode(restarted, restarted_done)
                except TimeoutError:
                    raise
                except BaseException:
                    await self._close_entry_if_same(active_entry, restarted)
                    raise
            if entry.stateful and is_session_terminated(exc):
                await self.close_run(run_id, lost=True)
                raise McpSessionLostError("MCP 远端会话已终止，业务调用尚未发送") from exc
            if isinstance(exc, ValueError):
                raise
            if entry.stateful:
                await self.close_run(run_id, lost=True)
            else:
                await self._close_entry_if_same(entry, session)
            raise
        except BaseException:
            if entry.stateful:
                await self.close_run(run_id, lost=True)
            else:
                await self._close_entry_if_same(entry, session)
            raise

    async def close_connection_entry(self, run_id: str, connection_id: int | str) -> None:
        targets: list[_PoolEntry] = []
        for key in list(self._by_run.get(run_id, ())):
            entry = self._entries.get(key)
            if entry is not None and entry.connection_id == connection_id:
                self._detach_entry(entry)
                targets.append(entry)
        for entry in targets:
            await self._stop_entry_task(entry)

    async def close_run(self, run_id: str, *, lost: bool = False) -> None:
        if lost:
            self._lost_runs.add(run_id)
        else:
            self._lost_runs.discard(run_id)
        keys = self._by_run.pop(run_id, set())
        entries = [entry for key in keys if (entry := self._entries.pop(key, None)) is not None]
        for entry in entries:
            await self._stop_entry_task(entry)

    async def sweep(self) -> None:
        now = time.monotonic()
        expired: list[_PoolEntry] = []
        for entry in list(self._entries.values()):
            if self._is_entry_expired(entry, now):
                self._detach_entry(entry)
                expired.append(entry)
        for entry in expired:
            await self._stop_entry_task(entry)

    async def aclose(self) -> None:
        self._closed = True
        entries = list(self._entries.values())
        self._entries.clear()
        self._by_run.clear()
        self._lost_runs.clear()
        for entry in entries:
            await self._stop_entry_task(entry)


async def discover_mcp_tools(
    config: Mapping[str, Any],
    encrypted_credentials: str | None = None,
    *,
    settings: McpSettings | None = None,
) -> list[dict]:
    active = settings or McpSettings()
    auth = resolve_auth_material(config, encrypted_credentials)
    timeout = active.discovery_timeout_seconds
    try:
        async with asyncio.timeout(timeout):
            async with open_mcp_session(auth, timeout, pooled=False, settings=active) as session:
                tools: list[dict] = []
                names: set[str] = set()
                cursors: set[str] = set()
                cursor: str | None = None
                total_bytes = 2
                for _ in range(active.discovery_max_tools + 1):
                    response = await session.list_tools(cursor=cursor)
                    for item in response.tools:
                        description = item.description or ""
                        schema_size = len(json.dumps(item.inputSchema, ensure_ascii=False).encode())
                        if len(item.name.encode()) > 128 or len(description.encode()) > 4096 or schema_size > 16 * 1024:
                            raise ValueError("MCP 工具名称、描述或参数结构超限")
                        if item.name in names:
                            raise ValueError("MCP 发现包含重复工具名")
                        names.add(item.name)
                        annotations = {
                            key: getattr(item.annotations, key)
                            for key in ("readOnlyHint", "idempotentHint", "destructiveHint", "openWorldHint")
                            if item.annotations is not None
                            and key in item.annotations.model_fields_set
                            and getattr(item.annotations, key) is not None
                        }
                        tool = {
                            "name": item.name,
                            "description": description,
                            "input_schema": item.inputSchema,
                            "read_only": item.annotations.readOnlyHint
                            if item.annotations is not None and "readOnlyHint" in item.annotations.model_fields_set
                            else None,
                            "annotations": annotations,
                        }
                        output_schema = getattr(item, "outputSchema", None)
                        if output_schema is not None:
                            if (
                                not isinstance(output_schema, dict)
                                or output_schema.get("type") != "object"
                                or len(json.dumps(output_schema, ensure_ascii=False).encode()) > 16 * 1024
                            ):
                                raise ValueError("MCP 工具输出结构无效或超限")
                            try:
                                Draft202012Validator.check_schema(output_schema)
                            except SchemaError as exc:
                                raise ValueError("MCP 工具输出 JSON Schema 无效") from exc
                            tool["output_schema"] = output_schema
                        total_bytes += len(json.dumps(tool, ensure_ascii=False).encode()) + 2
                        if len(tools) >= active.discovery_max_tools or total_bytes > active.discovery_max_bytes:
                            raise ValueError("MCP 发现工具数量或总字节超限")
                        tools.append(tool)
                    cursor = response.nextCursor
                    if cursor is None:
                        return tools
                    if cursor in cursors:
                        raise ValueError("MCP 发现分页游标重复")
                    cursors.add(cursor)
                raise ValueError("MCP 发现分页超限")
    except Exception as exc:
        if is_mcp_timeout(exc):
            raise TimeoutError("MCP 单次操作超时") from None
        raise


async def call_mcp_tool(
    auth: McpAuthMaterial,
    tool_name: str,
    arguments: dict,
    timeout_seconds: int,
    *,
    expected_read_only: bool = False,
    progress_callback=None,
    session_pool: McpSessionPool | None = None,
    run_id: str | None = None,
    owner_id: int | None = None,
    connection_id: int | str | None = None,
    settings: McpSettings | None = None,
):
    active = settings or McpSettings()
    timeout = min(timeout_seconds, active.call_timeout_seconds)
    sent = False

    async def operation(session: McpSessionHandle):
        nonlocal sent
        sent = True
        return await session.call_tool(
            tool_name,
            arguments=arguments,
            read_timeout_seconds=timedelta(seconds=timeout),
            progress_callback=progress_callback,
        )

    try:
        if session_pool is not None and run_id is not None and owner_id is not None and connection_id is not None:
            return await session_pool.invoke(
                run_id=run_id,
                owner_id=owner_id,
                connection_id=connection_id,
                fingerprint=auth.fingerprint,
                stateful=auth.stateful,
                factory=lambda: open_mcp_session(auth, active.session_max_seconds, pooled=True, settings=active),
                operation=operation,
                call_timeout=timeout,
                can_retry=lambda: (not sent) or expected_read_only,
            )
        async with asyncio.timeout(timeout):
            async with open_mcp_session(auth, timeout, pooled=False, settings=active) as session:
                return await operation(session)
    except BaseException as exc:
        if not sent or is_session_terminated(exc):
            if isinstance(exc, asyncio.CancelledError):
                mark_request_not_sent(exc)
                raise
            if isinstance(exc, ToolNotSentError):
                raise
            if is_mcp_timeout(exc):
                raise ToolNotSentTimeoutError("MCP 业务调用发送前超时") from None
            if isinstance(exc, Exception):
                raise ToolNotSentError(
                    "MCP 业务调用尚未发送，请检查连接或重新同步工具",
                    failure_code=_classify_unsent_failure(exc),
                ) from exc
        if is_mcp_timeout(exc):
            raise TimeoutError("MCP 单次操作超时") from None
        raise
