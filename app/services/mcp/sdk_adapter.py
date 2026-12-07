# -*- coding: utf-8 -*-

"""封装 MCP SDK 会话生命周期、请求取消控制与工具目录缓存，隔离第三方库私有实现。"""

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
    """保存底层传输提供的远端取消与会话状态查询回调。"""

    cancel_remote: Callable[[Any, str | None], Awaitable[None]] | None = None
    get_session_id: Callable[[], str | None] | None = None
    protocol_version: str | None = None
    terminated: bool = False


class CancellableClientSession(SDKClientSession):
    """适配锁定的 SDK 1.30.0：超时或取消时尽力发送准确请求 ID 的取消通知。"""

    def __init__(self, *args, **kwargs) -> None:
        super().__init__(*args, **kwargs)
        self._transport_control: McpTransportControl | None = None
        self._on_tool_list_changed: Callable[[], None] | None = None

    def attach_control(self, control: McpTransportControl | None) -> None:
        """绑定底层传输控制对象。"""
        self._transport_control = control

    def on_tool_list_changed(self, callback: Callable[[], None]) -> None:
        """注册远端工具目录变更回调。"""
        self._on_tool_list_changed = callback

    async def send_request(self, request, result_type, **kwargs):
        """同连接由池串行执行，SDK 请求编号在调用前绑定；通知失败不覆盖原异常。"""
        request_id = self._request_id
        try:
            return await super().send_request(request, result_type, **kwargs)
        except BaseException:
            if request.root.method == "initialize":
                raise

            async def notify_cancel() -> None:
                """独立限时控制任务不被内外两层业务超时的重复 cancel 截断。"""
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
        """收到工具目录变更通知时触发缓存失效回调。"""
        if isinstance(notification.root, ToolListChangedNotification) and self._on_tool_list_changed is not None:
            self._on_tool_list_changed()
        await super()._received_notification(notification)


def bind_transport_control(session: Any, control: Any) -> None:
    """将传输控制句柄绑定到支持取消通知的客户端会话上。"""
    if isinstance(session, CancellableClientSession) and isinstance(control, McpTransportControl):
        session.attach_control(control)


class ManagedMcpSession:
    """为上层调用与会话池提供统一、公开的 MCP 会话句柄。"""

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
        """返回协商得到的远端 MCP 会话标识。"""
        getter = getattr(self.control, "get_session_id", None)
        return getter() if callable(getter) else None

    @property
    def protocol_version(self) -> str | None:
        """返回握手协商的协议版本。"""
        return self._protocol_version

    @property
    def terminated(self) -> bool:
        """返回传输层是否已显式终止远端会话。"""
        return bool(getattr(self.control, "terminated", False))

    async def list_tools(self, *, cursor: str | None = None):
        """分页读取远端工具目录。"""
        return await self.session.list_tools(cursor=cursor)

    async def call_tool(
        self,
        name: str,
        *,
        arguments: dict,
        read_timeout_seconds: timedelta | None = None,
        progress_callback=None,
    ):
        """执行远端 MCP 工具调用，并在提供进度回调时透传。"""
        kwargs: dict[str, Any] = {
            "arguments": arguments,
            "read_timeout_seconds": read_timeout_seconds,
        }
        if progress_callback is not None:
            kwargs["progress_callback"] = progress_callback
        return await self.session.call_tool(name, **kwargs)
