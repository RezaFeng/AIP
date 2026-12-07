from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.enums.tool import ToolEffect
from app.models.base import shanghai_datetime, shanghai_now
from app.models.mcp import McpConnection, McpConnectionTool


def serialize_connection_tool(item: McpConnectionTool) -> dict:
    synced_at = shanghai_datetime(item.synced_at)
    return {
        "id": item.id,
        "connection_id": item.connection_id,
        "remote_name": item.remote_name,
        "description": item.description,
        "input_schema": item.input_schema,
        "output_schema": item.output_schema,
        "annotations": item.annotations or {},
        "effect": item.effect,
        "enabled": item.enabled,
        "synced_at": synced_at.isoformat() if synced_at is not None else None,
    }


async def sync_connection_tools(
    db: AsyncSession,
    connection: McpConnection,
    discovered: list[dict],
) -> dict:
    existing_rows = list(
        (
            await db.scalars(
                select(McpConnectionTool)
                .where(McpConnectionTool.connection_id == connection.id, McpConnectionTool.is_deleted == 0)
                .order_by(McpConnectionTool.id)
            )
        ).all()
    )
    by_name = {row.remote_name: row for row in existing_rows}
    now = shanghai_now(naive=True)
    seen: set[str] = set()
    added = 0
    updated = 0
    for remote in discovered:
        remote_name = remote["name"]
        seen.add(remote_name)
        annotations = dict(remote.get("annotations") or {})
        read_only = remote.get("read_only")
        if read_only is not None:
            annotations["readOnlyHint"] = read_only
        effect = ToolEffect.READ if read_only is True else ToolEffect.WRITE
        description = (remote.get("description") or "")[:1024]
        input_schema = remote["input_schema"]
        output_schema = remote.get("output_schema")
        row = by_name.get(remote_name)
        if row is None:
            row = McpConnectionTool(
                connection_id=connection.id,
                remote_name=remote_name,
                description=description,
                input_schema=input_schema,
                output_schema=output_schema,
                annotations=annotations,
                effect=effect,
                enabled=True,
                synced_at=now,
                is_deleted=0,
                status=1,
            )
            db.add(row)
            by_name[remote_name] = row
            added += 1
        else:
            changed = (
                row.description != description
                or row.input_schema != input_schema
                or row.output_schema != output_schema
                or (row.annotations or {}) != annotations
                or row.effect != effect
                or not row.enabled
            )
            row.description = description
            row.input_schema = input_schema
            row.output_schema = output_schema
            row.annotations = annotations
            row.effect = effect
            row.enabled = True
            row.synced_at = now
            if changed:
                updated += 1
    disabled = 0
    for row in existing_rows:
        if row.remote_name not in seen and row.enabled:
            row.enabled = False
            row.synced_at = now
            disabled += 1
    await db.flush()
    active_tools = [serialize_connection_tool(row) for row in sorted(by_name.values(), key=lambda item: item.remote_name) if row.enabled]
    return {
        "connection_id": connection.id,
        "total": len(active_tools),
        "added": added,
        "updated": updated,
        "disabled": disabled,
        "tools": active_tools,
    }
