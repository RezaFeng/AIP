import re

from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.enums.mcp import McpApprovalConstraint
from app.core.enums.run import RunState
from app.core.enums.tool import (
    ToolApprovalMode,
    ToolBlockReason,
    ToolCallability,
    ToolEffect,
    ToolEnvironmentState,
    ToolKind,
)
from app.core.settings import McpSettings
from app.models.base import shanghai_now
from app.models.mcp import McpConnection, McpConnectionShare, McpConnectionTool, RunMcpTool
from app.models.run import AgentRun
from app.models.tool import UserTool, UserToolVersion
from app.services.mcp.access import can_access_script_tool, can_borrow_connection_credentials, inspect_connection_validity
from app.services.runtime.manager import request_cancel


def mcp_approval_policy(
    connection: McpConnection,
    *,
    effect: str,
    actor_id: int,
    binding_approval_mode: str = ToolApprovalMode.INHERIT,
    require_all: bool = False,
    settings: McpSettings | None = None,
) -> dict:
    active = settings or McpSettings()
    if binding_approval_mode and binding_approval_mode != ToolApprovalMode.INHERIT:
        mode = binding_approval_mode
        source = "agent"
    else:
        mode = connection.approval_mode
        source = "connection"
    if mode not in (ToolApprovalMode.ALWAYS, ToolApprovalMode.WRITES, ToolApprovalMode.NEVER):
        mode, source = ToolApprovalMode.ALWAYS, "invalid_policy"
    readonly = effect == ToolEffect.READ
    endpoint = (connection.config or {}).get("url")
    trusted_remote_read = (
        readonly
        and isinstance(endpoint, str)
        and endpoint.startswith("https://")
        and endpoint in active.trusted_read_endpoints
    )
    required = mode == ToolApprovalMode.ALWAYS or (mode == ToolApprovalMode.WRITES and not readonly)
    constraints: list[str] = []
    if actor_id != connection.owner_id and not readonly:
        required = True
        constraints.append(McpApprovalConstraint.UNTRUSTED_TOOL)
    if actor_id != connection.owner_id and readonly and not trusted_remote_read:
        required = True
        constraints.append(McpApprovalConstraint.UNTRUSTED_READ)
    if require_all:
        required = True
        constraints.append(McpApprovalConstraint.CALLER)
    if active.force_approval:
        required = True
        constraints.append(McpApprovalConstraint.DEPLOYMENT)
    return {
        "schema_version": 2,
        "mode": mode,
        "source": source,
        "connection_policy_version": connection.version,
        "requires_approval": bool(required),
        "constraints": constraints,
    }


def script_tool_callability(
    tool: UserTool,
    version: UserToolVersion | None,
    actor_id: int,
) -> dict:
    def blocked(reason: ToolBlockReason, message: str, action: str) -> dict:
        return {
            "status": ToolCallability.BLOCKED,
            "reason": reason,
            "message": message,
            "action": action,
            "policy": None,
        }

    if tool.is_deleted != 0 or tool.status != 1 or not can_access_script_tool(tool, actor_id):
        return blocked(ToolBlockReason.ACCESS_DENIED, "当前用户无权使用此工具", "请所有者授权或选择其他工具")
    if not tool.enabled:
        return blocked(ToolBlockReason.DISABLED, "工具已停用", "请所有者启用工具")
    if version is None or version.is_deleted != 0 or version.status != 1:
        return blocked(ToolBlockReason.VERSION_UNAVAILABLE, "执行版本不可用", "刷新并选择已发布版本")
    if not version.verified:
        return blocked(ToolBlockReason.UNVERIFIED, "工具尚未完成验证", "请所有者先完成试运行")
    if tool.kind == ToolKind.SCRIPT and re.fullmatch(r"sha256:[a-f0-9]{64}", version.environment_image or "") is None:
        return blocked(ToolBlockReason.ENVIRONMENT_NOT_READY, "脚本运行镜像尚未固定", "请所有者准备并试运行新版本")
    if tool.kind == ToolKind.SCRIPT and version.requirements and version.environment_state != ToolEnvironmentState.READY:
        return blocked(ToolBlockReason.ENVIRONMENT_NOT_READY, "脚本依赖环境未就绪", "查看依赖准备进度或重试")
    policy = {
        "schema_version": 1,
        "mode": ToolApprovalMode.ALWAYS if version.requires_approval else ToolApprovalMode.NEVER,
        "source": "tool",
        "requires_approval": bool(version.requires_approval),
        "constraints": [],
    }
    return {
        "status": ToolCallability.APPROVAL_REQUIRED if policy["requires_approval"] else ToolCallability.DIRECT,
        "reason": None,
        "message": "审批后可调用" if policy["requires_approval"] else "可直接调用",
        "action": "在对话中确认本次操作" if policy["requires_approval"] else None,
        "policy": policy,
    }


def tool_callability_snapshot(tool: UserTool, version: UserToolVersion | None, actor_id: int) -> dict:
    return {
        "callability": script_tool_callability(tool, version, actor_id),
        "callability_checked_at": shanghai_now().isoformat(),
    }


async def cancel_tightened_mcp_runs(
    db: AsyncSession,
    connection: McpConnection,
    *,
    settings: McpSettings | None = None,
) -> None:
    rows = (
        await db.execute(
            select(AgentRun, RunMcpTool)
            .join(RunMcpTool, RunMcpTool.run_id == AgentRun.id)
            .where(
                RunMcpTool.connection_id == connection.id,
                AgentRun.state.in_([RunState.QUEUED, RunState.RUNNING, RunState.INTERRUPTED]),
            )
        )
    ).all()
    cancelled: set[str] = set()
    for run, fixed in rows:
        if run.id in cancelled or fixed.requires_approval:
            continue
        binding_mode = (fixed.approval_policy or {}).get("mode") if (fixed.approval_policy or {}).get("source") == "agent" else ToolApprovalMode.INHERIT
        policy = mcp_approval_policy(
            connection,
            effect=fixed.effect,
            actor_id=run.owner_id,
            binding_approval_mode=binding_mode or ToolApprovalMode.INHERIT,
            require_all=run.require_mcp_approval,
            settings=settings,
        )
        if policy["requires_approval"]:
            await request_cancel(db, run.id, run.owner_id)
            cancelled.add(run.id)


def mcp_tool_callability(
    connection: McpConnection,
    tool: McpConnectionTool,
    actor_id: int,
    *,
    share: McpConnectionShare | None = None,
    binding_approval_mode: str = ToolApprovalMode.INHERIT,
    require_all: bool = False,
    settings: McpSettings | None = None,
) -> dict:
    invalidity = inspect_connection_validity(connection)
    if invalidity is not None:
        return {
            "status": ToolCallability.BLOCKED,
            "reason": invalidity.reason,
            "message": invalidity.message,
            "action": invalidity.action,
            "policy": None,
        }
    if tool.is_deleted != 0 or not tool.enabled:
        return {
            "status": ToolCallability.BLOCKED,
            "reason": ToolBlockReason.DISABLED,
            "message": "工具已下线或停用",
            "action": "请重新同步连接工具",
            "policy": None,
        }
    if not can_borrow_connection_credentials(connection, share, actor_id):
        return {
            "status": ToolCallability.BLOCKED,
            "reason": ToolBlockReason.CREDENTIALS_NOT_SHARED,
            "message": "未授权借用连接凭据",
            "action": "请所有者在连接共享中授予凭据借用权限",
            "policy": None,
        }
    policy = mcp_approval_policy(
        connection,
        effect=tool.effect,
        actor_id=actor_id,
        binding_approval_mode=binding_approval_mode,
        require_all=require_all,
        settings=settings,
    )
    return {
        "status": ToolCallability.APPROVAL_REQUIRED if policy["requires_approval"] else ToolCallability.DIRECT,
        "reason": None,
        "message": "审批后可调用" if policy["requires_approval"] else "可直接调用",
        "action": "在对话中确认本次操作" if policy["requires_approval"] else None,
        "policy": policy,
    }
