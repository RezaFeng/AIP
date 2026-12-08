from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.credentials import decrypt_credentials
from app.core.custom_exception import CustomException
from app.core.enums.mcp import McpTransport
from app.core.enums.run import RunState
from app.core.settings import McpSettings
from app.models.mcp import McpConnection, RunMcpTool
from app.models.run import AgentRun
from app.services.mcp.auth import auth_config, http_credentials
import app.services.mcp.outbound_policy as outbound_policy
from app.services.runs.lifecycle import request_cancel


def connection_config(
    data: dict,
    previous: McpConnection | None = None,
    *,
    validate_url: bool = True,
    settings: McpSettings | None = None,
) -> dict:
    if data.get("transport", McpTransport.STREAMABLE_HTTP) != McpTransport.STREAMABLE_HTTP:
        raise ValueError("仅支持 Streamable HTTP MCP 连接")
    if not data.get("url"):
        raise ValueError("HTTP 连接必须提供有效的 MCP URL")
    stateful = bool(data["stateful"]) if "stateful" in data else bool(previous.config.get("stateful", False) if previous else False)
    if validate_url:
        outbound_policy.resolve_mcp_endpoint(data["url"], settings=settings)
    if (
        previous
        and previous.config.get("transport") == McpTransport.STREAMABLE_HTTP
        and "auth_type" not in previous.config
        and not any(key in data for key in ("auth_type", "api_key", "api_key_header", "headers", "sensitive_headers"))
    ):
        return {
            "transport": McpTransport.STREAMABLE_HTTP,
            "url": data["url"],
            "stateful": stateful,
        }
    old_config = dict(previous.config) if previous and previous.config.get("transport") == McpTransport.STREAMABLE_HTTP else {}
    if old_config and "auth_type" not in old_config:
        old_key, _ = decrypt_credentials(previous.encrypted_credentials)
        old_config["auth_type"] = "bearer" if old_key else "none"
    return {
        "transport": McpTransport.STREAMABLE_HTTP,
        "url": data["url"],
        "stateful": stateful,
        **auth_config(data, old_config),
    }


def credentials_for(
    data: dict,
    previous: McpConnection | None = None,
    *,
    config: dict | None = None,
    settings: McpSettings | None = None,
) -> str | None:
    resolved_config = config if config is not None else connection_config(data, previous, settings=settings)
    same_transport = previous is not None and previous.config.get("transport") == McpTransport.STREAMABLE_HTTP
    return http_credentials(
        data,
        resolved_config,
        previous.encrypted_credentials if same_transport else None,
        previous.config if same_transport else None,
    )


async def prepare_connection_payload(
    data: dict,
    previous: McpConnection | None = None,
    *,
    settings: McpSettings | None = None,
) -> tuple[dict, str | None]:
    config = connection_config(data, previous, validate_url=False, settings=settings)
    await outbound_policy.async_resolve_mcp_endpoint(data["url"], settings=settings)
    secret = credentials_for(data, previous, config=config, settings=settings)
    _, env = decrypt_credentials(secret)
    if env:
        config["sensitive_header_names"] = sorted(env)
    return config, secret


def connection_output(item: McpConnection, *, tools: list[dict] | None = None) -> dict:
    token, secret_headers = decrypt_credentials(item.encrypted_credentials)
    http = item.config.get("transport") == McpTransport.STREAMABLE_HTTP
    payload = {
        "id": item.id,
        "name": item.name,
        "version": item.version,
        "enabled": item.enabled,
        "stateful": bool(item.config.get("stateful", False)),
        "approval_mode": item.approval_mode,
        "transport": item.config.get("transport"),
        "auth_type": item.config.get("auth_type", "bearer" if http and token else "none"),
        "api_key_header": item.config.get("api_key_header"),
        "header_names": sorted((item.config.get("headers") or {}).keys()),
        "sensitive_header_names": sorted(secret_headers) if http else [],
        "has_auth_key": bool(token) if http else False,
        "url": item.config.get("url"),
        "has_credentials": bool(item.encrypted_credentials),
        "share_credentials": item.share_credentials,
    }
    if tools is not None:
        payload["tools"] = tools
    return payload


async def owned_connection(db: AsyncSession, connection_id: int, owner_id: int, *, lock: bool = False) -> McpConnection:
    query = select(McpConnection).where(McpConnection.id == connection_id, McpConnection.owner_id == owner_id, McpConnection.is_deleted == 0)
    item = await db.scalar(query.with_for_update() if lock else query)
    if item is None:
        raise CustomException(status_code=404, custom_code=10002, detail="MCP 连接不存在")
    return item


async def cancel_connection_runs(db: AsyncSession, item: McpConnection, *, others_only: bool = False) -> None:
    matching_runs = select(RunMcpTool.run_id).where(RunMcpTool.connection_id == item.id)
    query = select(AgentRun).where(AgentRun.id.in_(matching_runs))
    if others_only:
        query = query.where(AgentRun.owner_id != item.owner_id)
    for run in (await db.scalars(query)).all():
        if run.state not in (RunState.COMPLETED, RunState.FAILED, RunState.CANCELLED, RunState.TIMED_OUT):
            await request_cancel(db, run.id, run.owner_id)
