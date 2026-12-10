from app.services.agents.service import register_agent_plugins
from app.services.artifacts.store import register_artifact_plugins
from app.services.mcp.tool_source import register_mcp_tool_source
from app.services.sandbox.sessions import register_sandbox_plugins
from app.services.sessions.delegation import register_delegation_plugins
from app.services.sessions.service import register_session_plugins
from app.services.skills.tool_source import register_skill_tool_sources
from app.services.tools.approval import register_tool_approval_interrupt_handler
from app.services.tools.assembly import register_builtin_tool_sources

register_builtin_tool_sources()
register_agent_plugins()
register_artifact_plugins()
register_sandbox_plugins()
register_session_plugins()
register_delegation_plugins()
register_skill_tool_sources()
register_mcp_tool_source()
register_tool_approval_interrupt_handler()
