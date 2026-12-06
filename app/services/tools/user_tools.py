# -*- coding: utf-8 -*-
# @Time    : 2026-11-02 14:52:58
# @Author  : yangyuexiong
# @File    : user_tools.py

"""用户 Tool 版本校验、可见性及运行快照。"""

from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.enums.run import RunState
from app.core.enums.tool import ToolCallability, ToolKind
from app.core.settings import McpSettings
from app.core.custom_exception import CustomException
from app.models.run import AgentRun
from app.models.tool import RunTool, UserTool, UserToolVersion
from app.services.mcp.agent_binding import agent_tool_rows, connection_bindings
from app.services.mcp.access import can_access_tool, can_borrow_credentials, require_group_access
from app.services.mcp.policy import tool_callability
from app.services.runtime.manager import request_cancel
from app.services.skills.package_runtime import managed_script_resources


async def selected_tools(db: AsyncSession, tool_ids: list[int], actor_id: int) -> list[UserTool]:
    """确认 Agent 可直接关联的工具，明确共享与公开授权均按实际使用者检查。"""
    if len(tool_ids) != len(set(tool_ids)):
        raise CustomException(status_code=400, custom_code=10005, detail="关联的 Tool 不能重复")
    items = list(await db.scalars(select(UserTool).where(UserTool.id.in_(tool_ids)).with_for_update())) if tool_ids else []
    if len(items) != len(tool_ids):
        raise CustomException(status_code=404, custom_code=10002, detail="Tool 不存在或不可用")
    for item in items:
        version = await db.scalar(select(UserToolVersion).where(UserToolVersion.tool_id == item.id, UserToolVersion.version == item.current_version))
        if (
            item.is_deleted != 0
            or item.skill_id is not None
            or not item.enabled
            or version is None
            or not version.verified
            or not await can_access_tool(db, item, version, actor_id)
        ):
            raise CustomException(status_code=404, custom_code=10002, detail="Tool 不存在或不可用")
        if not await can_borrow_credentials(db, item, version, actor_id):
            raise CustomException(status_code=409, custom_code=10005, detail=f"工具 #{item.id} 未获凭据借用权限，请所有者授权后再关联")
    return items


async def snapshot_run_tools(db: AsyncSession, run_id: str, agent_id: int, actor_id: int, *, settings: McpSettings | None = None) -> None:
    """固定明确选择的工具版本；连接选择缺权时返回修复提示，不静默丢弃。"""
    rows = await agent_tool_rows(db, agent_id)
    grouped_rows = await connection_bindings(db, agent_id)
    grouped_ids = {row.tool_id for row in grouped_rows}
    for grouped in grouped_rows:
        await require_group_access(db, grouped.connection_id, grouped.tool_id, actor_id)
    if not rows:
        return
    items = (
        await db.scalars(
            select(UserTool).where(
                UserTool.id.in_([row.tool_id for row in rows]),
                UserTool.is_deleted == 0,
                UserTool.skill_id.is_(None),
                UserTool.enabled.is_(True),
            ),
        )
    ).all()
    by_id = {item.id: item for item in items}
    for row in rows:
        if row.tool_id not in by_id:
            if row.tool_id in grouped_ids:
                raise CustomException(status_code=409, custom_code=10005, detail=f"连接工具 #{row.tool_id} 已停用或移除，请修复关联后重试")
            continue
        version = await db.scalar(select(UserToolVersion).where(UserToolVersion.tool_id == row.tool_id, UserToolVersion.version == row.tool_version))
        if version is None or not version.verified or not await can_access_tool(db, by_id[row.tool_id], version, actor_id):
            if row.tool_id in grouped_ids:
                raise CustomException(status_code=409, custom_code=10005, detail=f"连接工具 #{row.tool_id} 的授权或固定版本已失效，请修复关联后重试")
            continue
        current_number = by_id[row.tool_id].current_version
        policy = (
            version
            if version.version == current_number
            else await db.scalar(
                select(UserToolVersion).where(UserToolVersion.tool_id == row.tool_id, UserToolVersion.version == current_number),
            )
        )
        if policy is None:
            raise CustomException(status_code=409, custom_code=10005, detail="Tool 当前审批配置不可用")
        run = await db.get(AgentRun, run_id)
        decision = await tool_callability(
            db,
            by_id[row.tool_id],
            version,
            actor_id,
            policy_version=policy,
            require_all=run.require_mcp_approval,
            settings=settings,
        )
        if decision["status"] == ToolCallability.BLOCKED:
            raise CustomException(status_code=409, custom_code=10005, detail=decision["message"])
        db.add(
            RunTool(
                run_id=run_id,
                tool_id=row.tool_id,
                tool_version=row.tool_version,
                mcp_connection_id=getattr(row, "connection_id", None),
                content_hash=version.content_hash,
                requires_approval=decision["policy"]["requires_approval"],
                approval_policy=decision["policy"],
                is_deleted=0,
                status=1,
            ),
        )


async def _validate_run_tool_row(
    db: AsyncSession,
    run_id: str,
    actor_id: int,
    row: RunTool,
    *,
    tool: UserTool | None = None,
    version: UserToolVersion | None = None,
    run=None,
    settings: McpSettings | None = None,
) -> tuple[UserTool, UserToolVersion]:
    """按固定快照行复核单条用户 Tool 的授权、凭据、策略与托管脚本资源。"""
    if row.mcp_connection_id is not None:
        await require_group_access(db, row.mcp_connection_id, row.tool_id, actor_id)
    tool = tool if tool is not None else await db.get(UserTool, row.tool_id)
    if version is None:
        version = await db.scalar(select(UserToolVersion).where(UserToolVersion.tool_id == row.tool_id, UserToolVersion.version == row.tool_version))
    if (
        tool is None
        or tool.is_deleted != 0
        or not tool.enabled
        or not await can_access_tool(db, tool, version, actor_id)
        or version is None
        or not version.verified
        or version.encrypted_credentials is not None
        and version.version <= (tool.credentials_revoked_through or 0)
        or not await can_borrow_credentials(db, tool, version, actor_id)
        or version.content_hash != row.content_hash
    ):
        raise CustomException(status_code=409, custom_code=10005, detail="Tool 授权或版本已失效")
    run = run if run is not None else await db.get(AgentRun, run_id)
    decision = await tool_callability(db, tool, version, actor_id, require_all=bool(run and run.require_mcp_approval), settings=settings)
    if decision["status"] == ToolCallability.BLOCKED:
        raise CustomException(status_code=409, custom_code=10005, detail=decision["message"])
    if tool.kind == ToolKind.MCP and row.requires_approval is False and decision["policy"]["requires_approval"]:
        raise CustomException(status_code=409, custom_code=10005, detail="Tool 审批策略已收紧，请重新提交运行")
    if tool.skill_id is not None:
        await managed_script_resources(db, run_id, actor_id, tool, version, read_files=False)
    return tool, version


async def load_run_tool(
    db: AsyncSession,
    run_id: str,
    actor_id: int,
    tool_id: int,
    *,
    run=None,
    settings: McpSettings | None = None,
) -> tuple[UserTool, UserToolVersion]:
    """按 tool_id 单次关联查询并复核已固定工具的授权与版本快照。"""
    row_tuple = (
        await db.execute(
            select(RunTool, UserTool, UserToolVersion)
            .outerjoin(UserTool, UserTool.id == RunTool.tool_id)
            .outerjoin(
                UserToolVersion,
                (UserToolVersion.tool_id == RunTool.tool_id) & (UserToolVersion.version == RunTool.tool_version),
            )
            .where(RunTool.run_id == run_id, RunTool.tool_id == tool_id),
        )
    ).first()
    if row_tuple is None:
        raise CustomException(status_code=409, custom_code=10005, detail="Tool 授权或版本已失效")
    row, tool, version = row_tuple
    return await _validate_run_tool_row(db, run_id, actor_id, row, tool=tool, version=version, run=run, settings=settings)


async def load_run_tools(
    db: AsyncSession,
    run_id: str,
    actor_id: int,
    *,
    run=None,
    settings: McpSettings | None = None,
) -> list[tuple[UserTool, UserToolVersion]]:
    """一次关联加载并核对全部已绑定工具的版本摘要、状态与当前用户权限。"""
    rows = (
        await db.execute(
            select(RunTool, UserTool, UserToolVersion)
            .outerjoin(UserTool, UserTool.id == RunTool.tool_id)
            .outerjoin(
                UserToolVersion,
                (UserToolVersion.tool_id == RunTool.tool_id) & (UserToolVersion.version == RunTool.tool_version),
            )
            .where(RunTool.run_id == run_id)
            .order_by(RunTool.id),
        )
    ).all()
    if not rows:
        return []
    if run is None:
        run = await db.get(AgentRun, run_id)
    return [await _validate_run_tool_row(db, run_id, actor_id, row, tool=tool, version=version, run=run, settings=settings) for row, tool, version in rows]


async def _credentials_shared(db: AsyncSession, tool: UserTool) -> bool:
    """凭据共享以当前发布规则为准，历史快照不能绕过撤销。"""
    current = await db.scalar(select(UserToolVersion).where(UserToolVersion.tool_id == tool.id, UserToolVersion.version == tool.current_version))
    return current is not None and current.share_credentials


async def cancel_tool_runs(db: AsyncSession, tool: UserTool, *, credentials_only: bool = False, others_only: bool = False) -> int:
    """取消受禁用、撤权或密钥轮换影响的运行，等待审批的运行同步关闭。"""
    query = select(AgentRun).join(RunTool, RunTool.run_id == AgentRun.id).where(RunTool.tool_id == tool.id)
    if credentials_only:
        query = query.join(
            UserToolVersion,
            (UserToolVersion.tool_id == RunTool.tool_id) & (UserToolVersion.version == RunTool.tool_version),
        ).where(UserToolVersion.encrypted_credentials.is_not(None), RunTool.tool_version <= tool.credentials_revoked_through)
    if others_only:
        query = query.where(AgentRun.owner_id != tool.owner_id)
    count = 0
    for run in (await db.scalars(query)).all():
        if run.state not in (RunState.COMPLETED, RunState.FAILED, RunState.CANCELLED, RunState.TIMED_OUT):
            await request_cancel(db, run.id, run.owner_id)
            count += 1
    return count
