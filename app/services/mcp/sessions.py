import asyncio
from collections.abc import Callable, Sequence
from dataclasses import dataclass, field
import hashlib
import hmac
import json
import time
from typing import Any

import httpx

from app.core.enums.mcp import McpTransport
from app.core.settings import McpSettings
from app.services.mcp.tools import is_mcp_timeout, is_session_terminated, is_transport_closed
from app.services.tools.execution import ToolNotSentError


class McpSessionLostError(ToolNotSentError):
    pass


async def _stop_tasks(tasks: Sequence[asyncio.Task]) -> None:
    if not tasks:
        return
    closing = asyncio.gather(*tasks, return_exceptions=True)
    while not closing.done():
        try:
            await asyncio.shield(closing)
        except asyncio.CancelledError:
            continue


@dataclass
class _Entry:
    run_id: str
    key: tuple
    stateful: bool = False
    created: float = field(default_factory=time.monotonic)
    touched: float = field(default_factory=time.monotonic)
    session: Any = None
    task: asyncio.Task | None = None
    stop_event: asyncio.Event | None = None
    done_event: asyncio.Event | None = None
    fatal_error: BaseException | None = None
    init_lock: asyncio.Lock = field(default_factory=asyncio.Lock)
    serial_lock: asyncio.Lock = field(default_factory=asyncio.Lock)
    in_flight: int = 0


def _unwrap_transport_error(exc: BaseException) -> BaseException:
    if isinstance(exc, BaseExceptionGroup) and len(exc.exceptions) == 1:
        return _unwrap_transport_error(exc.exceptions[0])
    return exc


class RunMcpSessions:
    def __init__(self, *, settings: McpSettings | None = None) -> None:
        self.settings = settings or McpSettings()
        self.entries: dict[tuple, _Entry] = {}
        self.lost: set[str] = set()
        self.lock = asyncio.Lock()
        self.closed = False

    def _is_entry_expired(self, entry: _Entry, now: float) -> bool:
        if entry.task is None or entry.task.done() or entry.session is None:
            return True
        if now - entry.created >= self.settings.session_max_seconds:
            return True
        if entry.in_flight == 0 and now - entry.touched >= self.settings.session_idle_seconds:
            return True
        return False

    async def _stop_entry_task(self, entry: _Entry) -> None:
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
            await _stop_tasks((task,))

    async def _close_entry(self, entry: _Entry) -> None:
        async with self.lock:
            if self.entries.get(entry.key) is entry:
                self.entries.pop(entry.key, None)
        await self._stop_entry_task(entry)

    async def _close_entry_if_same(self, entry: _Entry, session: Any) -> None:
        async with entry.init_lock:
            if entry.session is not session:
                return
            await self._close_entry(entry)

    async def _start_entry(self, entry: _Entry, factory) -> None:
        await self._stop_entry_task(entry)
        async with self.lock:
            if self.closed or entry.run_id in self.lost or self.entries.get(entry.key) is not entry:
                raise McpSessionLostError("MCP 会话已被清理，业务调用尚未发送")
        ready = asyncio.Event()
        stop_event = asyncio.Event()
        done_event = asyncio.Event()
        start_error: list[BaseException] = []
        entry.fatal_error = None

        async def _lifecycle() -> None:
            try:
                async with factory() as session:
                    entry.session = session
                    if session.session_id:
                        entry.stateful = True
                    now = time.monotonic()
                    entry.created = now
                    entry.touched = now
                    ready.set()
                    await stop_event.wait()
            except BaseException as exc:
                unwrapped = _unwrap_transport_error(exc)
                entry.fatal_error = unwrapped
                if not ready.is_set():
                    start_error.append(unwrapped)
                    ready.set()
            finally:
                entry.session = None
                done_event.set()

        entry.stop_event = stop_event
        entry.done_event = done_event
        entry.task = asyncio.create_task(_lifecycle())
        await ready.wait()
        if start_error:
            await self._close_entry(entry)
            exc = start_error[0]
            if isinstance(exc, BaseException):
                raise exc

    async def _ensure_session(self, entry: _Entry, factory) -> tuple[Any, asyncio.Event | None]:
        now = time.monotonic()
        if not self._is_entry_expired(entry, now):
            return entry.session, entry.done_event
        async with entry.init_lock:
            now = time.monotonic()
            if not self._is_entry_expired(entry, now):
                return entry.session, entry.done_event
            if entry.task is not None and entry.stateful:
                await self.close_run(entry.run_id, lost=True)
                raise McpSessionLostError("MCP 有状态会话已失效，请核实已执行结果后发起新任务")
            await self._start_entry(entry, factory)
            return entry.session, entry.done_event

    async def invoke(
        self,
        *,
        run_id: str,
        owner_id: int,
        lease_token: str,
        connection_id: int | str,
        config,
        credentials,
        factory,
        operation,
        config_version=None,
        tool_id: int | None = None,
        stateful: bool | None = None,
        call_timeout: float | None = None,
        can_retry: Callable[[], bool] | None = None,
    ):
        if self.closed or run_id in self.lost:
            raise McpSessionLostError("MCP 会话已关闭或过期，请核实已执行结果后发起新任务")
        is_stdio = isinstance(config, dict) and config.get("transport") == McpTransport.STDIO
        entry_stateful = bool(stateful) if stateful is not None else bool(is_stdio or (isinstance(config, dict) and config.get("stateful", False)))
        fingerprint = hmac.new(
            self.settings.secret_key.encode(),
            json.dumps([config, credentials, config_version], sort_keys=True).encode(),
            hashlib.sha256,
        ).hexdigest()
        key = (owner_id, run_id, connection_id, fingerprint)
        stale_siblings: list[_Entry] = []
        async with self.lock:
            if self.closed or run_id in self.lost:
                raise McpSessionLostError("MCP 会话已被清理，业务调用尚未发送")
            for existing_key, existing_entry in list(self.entries.items()):
                if existing_key[:3] == key[:3] and existing_key != key:
                    if existing_entry.stateful:
                        self.lost.add(run_id)
                        raise McpSessionLostError("同一有状态连接的配置或凭据已变化，不能复用原会话")
                    stale_siblings.append(self.entries.pop(existing_key))
            entry = self.entries.get(key)
            if entry is None:
                if (
                    len(self.entries) >= self.settings.session_max_per_worker
                    or sum(item.run_id == run_id for item in self.entries.values()) >= self.settings.session_max_per_run
                ):
                    raise ToolNotSentError("MCP 会话资源已达上限，请结束其他任务后重试")
                entry = _Entry(run_id=run_id, key=key, stateful=entry_stateful)
                self.entries[key] = entry
        for sibling in stale_siblings:
            await self._stop_entry_task(sibling)

        async def _execute_once(session: Any, done_event: asyncio.Event | None):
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

        async def _run_with_mode(session: Any, done_event: asyncio.Event | None):
            if entry.stateful:
                async with entry.serial_lock:
                    return await _execute_once(session, done_event)
            return await _execute_once(session, done_event)

        def _can_retry_stateless(exc: Exception) -> bool:
            if entry.stateful:
                return False
            if is_session_terminated(exc):
                return True
            if can_retry is not None and not can_retry():
                return False
            return is_transport_closed(exc) or isinstance(exc, (McpSessionLostError, httpx.HTTPError))

        session, session_done = await self._ensure_session(entry, factory)
        try:
            return await _run_with_mode(session, session_done)
        except TimeoutError:
            raise
        except Exception as exc:
            if _can_retry_stateless(exc):
                async with self.lock:
                    if self.closed or run_id in self.lost:
                        raise McpSessionLostError("MCP 会话已被清理，业务调用尚未发送") from exc
                    active_entry = self.entries.get(key)
                    if active_entry is None:
                        active_entry = entry
                        self.entries[key] = entry
                async with active_entry.init_lock:
                    if active_entry.session is session or self._is_entry_expired(active_entry, time.monotonic()):
                        await self._start_entry(active_entry, factory)
                    restarted, restarted_done = active_entry.session, active_entry.done_event
                try:
                    return await _run_with_mode(restarted, restarted_done)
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

    async def close_run(self, run_id: str, *, lost: bool = False) -> None:
        if lost:
            self.lost.add(run_id)
        async with self.lock:
            entries = [entry for entry in self.entries.values() if entry.run_id == run_id]
            for entry in entries:
                self.entries.pop(entry.key, None)
        for entry in entries:
            await self._stop_entry_task(entry)

    async def sweep(self) -> None:
        now = time.monotonic()
        expired: list[_Entry] = []
        async with self.lock:
            for key, entry in list(self.entries.items()):
                if self._is_entry_expired(entry, now):
                    expired.append(self.entries.pop(key))
        for entry in expired:
            await self._stop_entry_task(entry)

    async def aclose(self) -> None:
        self.closed = True
        async with self.lock:
            entries = list(self.entries.values())
            self.entries.clear()
        for entry in entries:
            await self._stop_entry_task(entry)
