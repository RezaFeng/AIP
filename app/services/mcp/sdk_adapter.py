import asyncio
from collections.abc import Awaitable, Callable
from dataclasses import dataclass
from datetime import timedelta
from typing import Any

import anyio
from mcp import ClientSession as SDKClientSession
from mcp.types import (
    CancelledNotification,
    CancelledNotificationParams,
    ClientNotification,
    ServerNotification,
    ToolListChangedNotification,
)


@dataclass(slots=True)
class McpTransportControl:
    cancel_remote: Callable[[Any, str | None], Awaitable[None]] | None = None
    get_session_id: Callable[[], str | None] | None = None
    protocol_version: str | None = None


class CancellableClientSession(SDKClientSession):
    def __init__(self, *args, **kwargs) -> None:
        super().__init__(*args, **kwargs)
        self._transport_control: McpTransportControl | None = None
        self._on_tool_list_changed: Callable[[], None] | None = None

    def attach_control(self, control: McpTransportControl | None) -> None:
        self._transport_control = control

    def on_tool_list_changed(self, callback: Callable[[], None]) -> None:
        self._on_tool_list_changed = callback

    async def send_request(self, request, result_type, **kwargs):
        request_id = self._request_id
        try:
            return await super().send_request(request, result_type, **kwargs)
        except BaseException:
            if request.root.method == "initialize":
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

    async def _received_notification(self, notification: ServerNotification) -> None:
        if isinstance(notification.root, ToolListChangedNotification) and self._on_tool_list_changed is not None:
            self._on_tool_list_changed()
        await super()._received_notification(notification)


def bind_transport_control(session: Any, control: Any) -> None:
    if isinstance(session, CancellableClientSession) and isinstance(control, McpTransportControl):
        session.attach_control(control)


class ManagedMcpSession:
    def __init__(self, session: Any, control: Any = None, *, protocol_version: str | None = None) -> None:
        self.session = session
        self.control = control
        self._protocol_version = protocol_version
        self.tool_cache: dict[str, dict] | None = None
        self._discover_task: asyncio.Task[dict[str, dict]] | None = None
        if isinstance(control, McpTransportControl) and protocol_version is not None:
            control.protocol_version = protocol_version
        if isinstance(session, CancellableClientSession):
            session.on_tool_list_changed(self.invalidate_tool_cache)

    def invalidate_tool_cache(self) -> None:
        self.tool_cache = None
        self._discover_task = None

    async def get_tool_cache(self, loader) -> dict[str, dict]:
        if self.tool_cache is not None:
            return self.tool_cache
        task = self._discover_task
        if task is None or task.done():
            async def _load() -> dict[str, dict]:
                result = await loader()
                self.tool_cache = result
                return result

            task = asyncio.create_task(_load())
            task.add_done_callback(lambda finished: finished.exception() if not finished.cancelled() else None)
            self._discover_task = task
        try:
            return await asyncio.shield(task)
        finally:
            if self._discover_task is task and task.done():
                self._discover_task = None

    @property
    def session_id(self) -> str | None:
        getter = getattr(self.control, "get_session_id", None)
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
