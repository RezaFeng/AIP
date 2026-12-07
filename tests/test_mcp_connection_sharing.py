import asyncio
from contextlib import asynccontextmanager
from pathlib import Path

from fastapi import FastAPI
from httpx import ASGITransport, AsyncClient
from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine

from app.api.v1 import agents as agents_api, mcp_connections as mcp_api
from app.core.config import get_config
from app.core.enums.mcp import McpSelectionMode
from app.core.enums.tool import ToolApprovalMode, ToolEffect
from app.core.exception_handlers import register_exception_handlers
from app.core.security import get_current_admin
from app.db.session import get_db_session
from app.models.auth import Admin
from app.models.base import Base
from app.models.mcp import McpConnection, McpConnectionTool, RunMcpTool
from app.models.provider import ModelCatalog, ProviderConnection
from app.models.run import AgentRun
from app.services.mcp.agent_binding import load_run_mcp_tools, snapshot_run_mcp_tools
from app.services.runtime.manager import create_run


@asynccontextmanager
async def _db(path: Path):
    engine = create_async_engine(f"sqlite+aiosqlite:///{path}")
    try:
        async with engine.begin() as conn:
            await conn.run_sync(Base.metadata.create_all)
        yield async_sessionmaker(engine, expire_on_commit=False)
    finally:
        await engine.dispose()


def _api(sessions, actor_box: dict[str, Admin]) -> FastAPI:
    api = FastAPI()
    register_exception_handlers(api, debug=True)
    api.include_router(mcp_api.router, prefix="/api/v1")
    api.include_router(agents_api.router, prefix="/api/v1")

    async def override_db():
        async with sessions() as db:
            yield db

    api.dependency_overrides[get_db_session] = override_db
    api.dependency_overrides[get_current_admin] = lambda: actor_box["actor"]
    return api


def test_mcp_connection_sharing_intersection_and_revocation_cancels_runs(tmp_path: Path, monkeypatch) -> None:
    async def exercise() -> None:
        cfg = get_config()
        monkeypatch.setattr(cfg, "MCP_ALLOW_PRIVATE_NETWORKS", True)

        async with _db(tmp_path / "share.db") as sessions:
            async with sessions.begin() as db:
                owner = Admin(id=1, username="owner", password="x", role="user")
                teammate = Admin(id=2, username="teammate", password="x", role="user")
                outsider = Admin(id=3, username="outsider", password="x", role="user")
                provider = ProviderConnection(
                    id=1,
                    name="p1",
                    name_key="p1",
                    kind="openai_compatible",
                    base_url="http://127.0.0.1",
                    creator_id=1,
                )
                model = ModelCatalog(
                    id=1,
                    provider_id=1,
                    external_id="m1",
                    display_name="M1",
                    capabilities=["text", "tools"],
                    verified_capabilities=["text", "tools"],
                    capabilities_verified=True,
                    is_default=True,
                    creator_id=1,
                )
                conn = McpConnection(
                    id=10,
                    owner_id=1,
                    name="crm",
                    version=1,
                    config={"transport": "streamable_http", "url": "http://127.0.0.1:9000/mcp", "auth_type": "none", "headers": {}},
                    encrypted_credentials=None,
                    enabled=True,
                    approval_mode=ToolApprovalMode.WRITES,
                    share_credentials=False,
                )
                tools = [
                    McpConnectionTool(
                        connection_id=10,
                        remote_name="read_account",
                        description="read",
                        input_schema={"type": "object", "properties": {}},
                        annotations={"readOnlyHint": True},
                        effect=ToolEffect.READ,
                        enabled=True,
                    ),
                    McpConnectionTool(
                        connection_id=10,
                        remote_name="update_account",
                        description="write",
                        input_schema={"type": "object", "properties": {}},
                        annotations={},
                        effect=ToolEffect.WRITE,
                        enabled=True,
                    ),
                ]
                db.add_all([owner, teammate, outsider, provider, model, conn, *tools])

            actor_box = {"actor": owner}
            api = _api(sessions, actor_box)
            async with AsyncClient(transport=ASGITransport(app=api), base_url="http://test") as client:
                grant_all = await client.put(
                    "/api/v1/mcp-connections/10/shares/2",
                    json={
                        "expected_version": 0,
                        "selection_mode": McpSelectionMode.ALL,
                        "allowed_tool_names": [],
                        "allow_credentials": False,
                    },
                )
                assert grant_all.status_code == 200, grant_all.text
                assert grant_all.json()["data"]["version"] == 1

                actor_box["actor"] = outsider
                outsider_catalog = await client.get("/api/v1/mcp-connections/catalog")
                assert outsider_catalog.status_code == 200
                assert outsider_catalog.json()["data"] == []

                actor_box["actor"] = teammate
                catalog = await client.get("/api/v1/mcp-connections/catalog")
                assert catalog.status_code == 200
                summary = catalog.json()["data"][0]
                assert summary["can_edit"] is False
                assert "url" not in summary
                assert sorted(t["remote_name"] for t in summary["tools"]) == ["read_account", "update_account"]

                agent_resp = await client.post(
                    "/api/v1/agents",
                    json={
                        "name": "CRM Helper",
                        "system_prompt": "Help",
                        "default_model_id": 1,
                        "mcp_connections": [{"connection_id": 10, "selection_mode": "all", "allowed_tool_names": []}],
                    },
                )
                assert agent_resp.status_code == 201, agent_resp.text
                agent_id = agent_resp.json()["data"]["id"]

                async with sessions.begin() as db:
                    run = await create_run(db, 2, agent_id=agent_id, input_text="sync crm")
                    await snapshot_run_mcp_tools(db, run.id, agent_id, 2, settings=cfg.to_mcp_settings())
                    snapped = await load_run_mcp_tools(db, run.id, 2)
                    assert sorted(item[0].remote_name for item in snapped) == ["read_account", "update_account"]
                    run_id = run.id

                actor_box["actor"] = owner
                tighten = await client.put(
                    "/api/v1/mcp-connections/10/shares/2",
                    json={
                        "expected_version": 1,
                        "selection_mode": McpSelectionMode.SELECTED,
                        "allowed_tool_names": ["read_account"],
                        "allow_credentials": False,
                    },
                )
                assert tighten.status_code == 200, tighten.text
                assert tighten.json()["data"]["version"] == 2

                async with sessions() as db:
                    run_row = await db.get(AgentRun, run_id)
                    assert run_row is not None and run_row.state == "cancelled"

                async with sessions.begin() as db:
                    run2 = await create_run(db, 2, agent_id=agent_id, input_text="read only now")
                    await snapshot_run_mcp_tools(db, run2.id, agent_id, 2, settings=cfg.to_mcp_settings())
                    snapped2 = await load_run_mcp_tools(db, run2.id, 2)
                    assert [item[0].remote_name for item in snapped2] == ["read_account"]
                    run2_id = run2.id

                stale_revoke = await client.delete("/api/v1/mcp-connections/10/shares/2?expected_version=1")
                assert stale_revoke.status_code == 409

                revoke = await client.delete("/api/v1/mcp-connections/10/shares/2?expected_version=2")
                assert revoke.status_code == 200

                async with sessions() as db:
                    run2_row = await db.get(AgentRun, run2_id)
                    assert run2_row is not None and run2_row.state == "cancelled"
                    remaining = await db.get(RunMcpTool, snapped2[0][0].id)
                    assert remaining is not None

    asyncio.run(exercise())
