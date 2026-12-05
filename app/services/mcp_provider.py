# -*- coding: utf-8 -*-

"""Worker 侧 MCP 工具执行与会话生命周期供应门面。"""

from app.core.settings import McpSettings
from app.services.mcp_sessions import RunMcpSessions
from app.services.mcp_tools import invoke_mcp_tool


class McpToolProvider:
    """隔离 worker_tools、run_executor 与底层 MCP 连接/会话池细节。"""

    def __init__(self, sessions: RunMcpSessions | None = None, *, settings: McpSettings | None = None) -> None:
        self._sessions = sessions
        self._settings = settings if settings is not None else (sessions.settings if sessions is not None else McpSettings())

    async def call(
        self,
        *,
        config: dict,
        tool_name: str,
        arguments: dict,
        encrypted_credentials: str | None,
        timeout_seconds: int,
        expected_schema: dict,
        expected_read_only: bool,
        expected_annotations: dict | None,
        expected_output_schema: dict | None = None,
        progress_callback=None,
        session_identity: dict,
        result_handler,
    ) -> str:
        """执行单次 MCP 工具调用，按需复用受 Run 隔离的协议会话池。"""
        return await invoke_mcp_tool(
            config,
            tool_name,
            arguments,
            encrypted_credentials,
            timeout_seconds,
            expected_schema,
            expected_read_only=expected_read_only,
            expected_annotations=expected_annotations,
            expected_output_schema=expected_output_schema,
            progress_callback=progress_callback,
            session_pool=self._sessions,
            session_identity=session_identity,
            result_handler=result_handler,
            settings=self._settings,
        )

    async def close_run(self, run_id: str, *, lost: bool = False) -> None:
        """关闭指定 Run 持有的全部 MCP 会话。"""
        if self._sessions is not None:
            await self._sessions.close_run(run_id, lost=lost)

    def pause_for_interrupt(self, run_id: str) -> None:
        """在等待人工中断期间暂停会话空闲与存活计时。"""
        if self._sessions is not None:
            self._sessions.pause_for_interrupt(run_id)

    async def aclose(self) -> None:
        """释放全部托管会话。"""
        if self._sessions is not None:
            await self._sessions.aclose()
