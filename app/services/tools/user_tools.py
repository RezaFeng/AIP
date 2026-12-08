from sqlalchemy import select, tuple_
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.custom_exception import CustomException
from app.core.enums.run import RunState
from app.core.enums.tool import ToolCallability, ToolKind
from app.core.settings import McpSettings
from app.models.run import AgentRun
from app.models.tool import AgentTool, RunTool, UserTool, UserToolVersion
from app.services.mcp.access import can_access_script_tool
from app.services.mcp.agent_binding import snapshot_run_mcp_tools
from app.services.mcp.policy import script_tool_callability
from app.services.runs.lifecycle import request_cancel
from app.services.skills.package_runtime import managed_script_resources


async def agent_tool_rows(db: AsyncSession, agent_id: int) -> list[AgentTool]:
    return list((await db.scalars(select(AgentTool).where(AgentTool.agent_id == agent_id).order_by(AgentTool.id))).all())


async def selected_tools(db: AsyncSession, tool_ids: list[int], actor_id: int) -> list[UserTool]:
    if len(tool_ids) != len(set(tool_ids)):
        raise CustomException(status_code=400, custom_code=10005, detail="关联的 Tool 不能重复")
    if not tool_ids:
        return []
    items = list(await db.scalars(select(UserTool).where(UserTool.id.in_(tool_ids)).with_for_update()))
    if len(items) != len(tool_ids):
        raise CustomException(status_code=404, custom_code=10002, detail="Tool 不存在或不可用")
    pairs = [(item.id, item.current_version) for item in items]
    versions = (
        await db.scalars(select(UserToolVersion).where(tuple_(UserToolVersion.tool_id, UserToolVersion.version).in_(pairs)))
    ).all()
    versions_by_pair = {(version.tool_id, version.version): version for version in versions}
    for item in items:
        version = versions_by_pair.get((item.id, item.current_version))
        if (
            item.is_deleted != 0
            or item.skill_id is not None
            or item.kind != ToolKind.SCRIPT
            or not item.enabled
            or version is None
            or not version.verified
            or not can_access_script_tool(item, actor_id)
        ):
            raise CustomException(status_code=404, custom_code=10002, detail="Tool 不存在或不可用")
    return items


async def snapshot_run_tools(db: AsyncSession, run_id: str, agent_id: int, actor_id: int, *, settings: McpSettings | None = None) -> None:
    await snapshot_run_mcp_tools(db, run_id, agent_id, actor_id, settings=settings)
    rows = await agent_tool_rows(db, agent_id)
    if not rows:
        return
    items = (
        await db.scalars(
            select(UserTool).where(
                UserTool.id.in_([row.tool_id for row in rows]),
                UserTool.is_deleted == 0,
                UserTool.skill_id.is_(None),
                UserTool.kind == ToolKind.SCRIPT,
                UserTool.enabled.is_(True),
            ),
        )
    ).all()
    by_id = {item.id: item for item in items}
    active_rows = [row for row in rows if row.tool_id in by_id]
    if not active_rows:
        return
    pairs = list({(row.tool_id, row.tool_version) for row in active_rows})
    versions = (
        await db.scalars(select(UserToolVersion).where(tuple_(UserToolVersion.tool_id, UserToolVersion.version).in_(pairs)))
    ).all()
    versions_by_pair = {(version.tool_id, version.version): version for version in versions}
    for row in active_rows:
        version = versions_by_pair.get((row.tool_id, row.tool_version))
        if version is None or not version.verified or not can_access_script_tool(by_id[row.tool_id], actor_id):
            continue
        decision = script_tool_callability(by_id[row.tool_id], version, actor_id)
        if decision["status"] == ToolCallability.BLOCKED:
            raise CustomException(status_code=409, custom_code=10005, detail=decision["message"])
        db.add(
            RunTool(
                run_id=run_id,
                tool_id=row.tool_id,
                tool_version=row.tool_version,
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
) -> tuple[UserTool, UserToolVersion]:
    tool = tool if tool is not None else await db.get(UserTool, row.tool_id)
    if version is None:
        version = await db.scalar(select(UserToolVersion).where(UserToolVersion.tool_id == row.tool_id, UserToolVersion.version == row.tool_version))
    if (
        tool is None
        or tool.is_deleted != 0
        or not tool.enabled
        or not can_access_script_tool(tool, actor_id)
        or version is None
        or not version.verified
        or version.content_hash != row.content_hash
    ):
        raise CustomException(status_code=409, custom_code=10005, detail="Tool 授权或版本已失效")
    decision = script_tool_callability(tool, version, actor_id)
    if decision["status"] == ToolCallability.BLOCKED:
        raise CustomException(status_code=409, custom_code=10005, detail=decision["message"])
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
    return await _validate_run_tool_row(db, run_id, actor_id, row, tool=tool, version=version)


async def load_run_tools(
    db: AsyncSession,
    run_id: str,
    actor_id: int,
    *,
    run=None,
    settings: McpSettings | None = None,
) -> list[tuple[UserTool, UserToolVersion]]:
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
    return [await _validate_run_tool_row(db, run_id, actor_id, row, tool=tool, version=version) for row, tool, version in rows]


async def cancel_tool_runs(db: AsyncSession, tool: UserTool, *, others_only: bool = False) -> int:
    query = select(AgentRun).join(RunTool, RunTool.run_id == AgentRun.id).where(RunTool.tool_id == tool.id)
    if others_only:
        query = query.where(AgentRun.owner_id != tool.owner_id)
    count = 0
    for run in (await db.scalars(query)).all():
        if run.state not in (RunState.COMPLETED, RunState.FAILED, RunState.CANCELLED, RunState.TIMED_OUT):
            await request_cancel(db, run.id, run.owner_id)
            count += 1
    return count
