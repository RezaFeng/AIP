import hashlib
import hmac
import json
import re
from urllib.parse import urlsplit

from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.enums.run import InterruptKind, InterruptState
from app.models.mcp import RunMcpTool
from app.models.run import RunInterrupt
from app.models.tool import RunTool, UserTool, UserToolVersion
from app.services.mcp.agent_binding import mcp_model_tool_name
from app.services.tools.definitions import model_tool_name


def approval_preview(arguments: dict) -> dict:
    preview = {}
    for key, value in arguments.items():
        if key in {"count", "limit", "quantity", "offset", "page"} and type(value) is int and 0 <= value <= 1_000_000:
            preview[key] = value
        elif key in {"id", "order_id", "project_id", "record_id", "ticket_id", "artifact_id"} and isinstance(value, (str, int)):
            text = str(value)
            if re.fullmatch(r"[a-zA-Z0-9_-]{1,64}", text):
                preview[key] = text
        elif key in {"ids", "order_ids", "record_ids"} and isinstance(value, list):
            preview[f"{key}_count"] = len(value)
        elif key == "url" and isinstance(value, str):
            try:
                parts = urlsplit(value)
                if parts.scheme in {"http", "https"} and parts.hostname:
                    preview["target_host"] = parts.hostname[:128]
            except ValueError:
                pass
    return preview


async def bind_actions(
    db: AsyncSession,
    run_id: str,
    checkpoint_id: str,
    actions: list[dict],
    *,
    secret_key: str = "change-me",
) -> list[dict]:
    script_rows = (
        await db.execute(
            select(UserTool, UserToolVersion)
            .join(RunTool, RunTool.tool_id == UserTool.id)
            .join(UserToolVersion, (UserToolVersion.tool_id == UserTool.id) & (UserToolVersion.version == RunTool.tool_version))
            .where(RunTool.run_id == run_id)
        )
    ).all()
    script_tools = {model_tool_name(tool): (tool, version) for tool, version in script_rows}
    mcp_rows = list((await db.scalars(select(RunMcpTool).where(RunMcpTool.run_id == run_id))).all())
    mcp_tools = {mcp_model_tool_name(row.connection_id, row.remote_name): row for row in mcp_rows}
    bound = []
    for index, action in enumerate(actions):
        item = dict(action)
        script_match = script_tools.get(action["name"])
        mcp_match = mcp_tools.get(action["name"])
        if script_match:
            tool, version = script_match
            item["tool_id"] = tool.id
            item["tool_version"] = version.version
            item["content_hash"] = version.content_hash
        elif mcp_match:
            item["connection_id"] = mcp_match.connection_id
            item["remote_name"] = mcp_match.remote_name
        identity = json.dumps(
            [run_id, checkpoint_id, index, {key: value for key, value in item.items() if key not in {"preview", "action_id"}}], sort_keys=True
        )
        item["action_id"] = hmac.new(secret_key.encode(), identity.encode(), hashlib.sha256).hexdigest()
        bound.append(item)
    return bound


async def _denial_context(db: AsyncSession, run_id: str):
    interrupts = (
        await db.scalars(
            select(RunInterrupt).where(
                RunInterrupt.run_id == run_id,
                RunInterrupt.kind == InterruptKind.TOOL_APPROVAL,
                RunInterrupt.state == InterruptState.RESOLVED,
            ),
        )
    ).all()
    denied = [
        action
        for item in interrupts
        for action, decision in zip((item.payload or {}).get("actions") or [], (item.resolution or {}).get("decisions") or [], strict=True)
        if decision == "reject"
    ]
    mcp_map: dict[str, RunMcpTool] = {}
    if denied:
        mcp_rows = list((await db.scalars(select(RunMcpTool).where(RunMcpTool.run_id == run_id))).all())
        mcp_map = {mcp_model_tool_name(row.connection_id, row.remote_name): row for row in mcp_rows}
    return interrupts, denied, mcp_map


def _is_denied(name: str, denied: list[dict], mcp_map: dict[str, RunMcpTool]) -> bool:
    if any(action["name"] == name for action in denied):
        return True
    candidate = mcp_map.get(name)
    if not denied or candidate is None:
        return False
    if candidate.effect == "write":
        return True
    return any(
        action.get("remote_name") == candidate.remote_name and action.get("connection_id") == candidate.connection_id
        for action in denied
    )


async def denied_tool_names(db: AsyncSession, run_id: str, names) -> set[str]:
    _, denied, mcp_map = await _denial_context(db, run_id)
    return {name for name in names if _is_denied(name, denied, mcp_map)}


async def denied_in_run(
    db: AsyncSession,
    run_id: str,
    name: str,
    call_id: str,
    arguments: dict,
    *,
    secret_key: str = "change-me",
) -> bool:
    _, denied, mcp_map = await _denial_context(db, run_id)
    if _is_denied(name, denied, mcp_map):
        return True
    digest = hmac.new(
        secret_key.encode(),
        json.dumps(arguments, sort_keys=True, ensure_ascii=False, separators=(",", ":"), default=str).encode(),
        hashlib.sha256,
    ).hexdigest()
    return any(
        action.get("call_id") == call_id or (action.get("name") == name and action.get("arguments_hash") == digest)
        for action in denied
    )
