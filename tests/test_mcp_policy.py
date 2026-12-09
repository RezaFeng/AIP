import asyncio
from contextlib import asynccontextmanager
from pathlib import Path

from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine

from app.core.enums.mcp import McpSelectionMode
from app.core.enums.tool import ToolApprovalMode, ToolBlockReason, ToolCallability, ToolEffect, ToolKind
from app.core.settings import McpSettings
from app.models.auth import Admin
from app.models.base import Base
from app.models.mcp import McpConnection, McpConnectionShare, McpConnectionTool, RunMcpTool
from app.models.run import AgentRun
from app.models.tool import UserTool, UserToolVersion
from app.services.mcp.policy import cancel_affected_mcp_runs, mcp_approval_policy, mcp_tool_callability
from app.services.tools.user_tools import script_tool_callability
from app.services.runs.lifecycle import create_run


@asynccontextmanager
async def _db(path: Path):
    engine = create_async_engine(f"sqlite+aiosqlite:///{path}")
    try:
        async with engine.begin() as conn:
            await conn.run_sync(Base.metadata.create_all)
        yield async_sessionmaker(engine, expire_on_commit=False)
    finally:
        await engine.dispose()


def _conn(
    *,
    owner_id: int = 1,
    approval_mode: str = ToolApprovalMode.WRITES,
    enabled: bool = True,
    encrypted_credentials: str | None = None,
    is_deleted: int = 0,
    status: int = 1,
) -> McpConnection:
    return McpConnection(
        id=1,
        owner_id=owner_id,
        name="browser",
        version=1,
        config={"transport": "streamable_http", "url": "http://127.0.0.1:8000/mcp", "auth_type": "none", "headers": {}},
        encrypted_credentials=encrypted_credentials,
        enabled=enabled,
        approval_mode=approval_mode,
        share_credentials=False,
        is_deleted=is_deleted,
        status=status,
    )


def _tool(*, effect: str = ToolEffect.WRITE, enabled: bool = True, is_deleted: int = 0, status: int = 1) -> McpConnectionTool:
    return McpConnectionTool(
        id=1,
        connection_id=1,
        remote_name="act",
        description="act",
        input_schema={"type": "object", "properties": {}},
        annotations={"readOnlyHint": effect == ToolEffect.READ},
        effect=effect,
        enabled=enabled,
        is_deleted=is_deleted,
        status=status,
    )


def test_mcp_approval_policy_matrix_and_overrides() -> None:
    settings = McpSettings(secret_key="k", force_approval=False)
    conn = _conn(approval_mode=ToolApprovalMode.WRITES)

    assert mcp_approval_policy(conn, effect=ToolEffect.READ, actor_id=1, settings=settings)["requires_approval"] is False
    assert mcp_approval_policy(conn, effect=ToolEffect.WRITE, actor_id=1, settings=settings)["requires_approval"] is True

    overridden = mcp_approval_policy(
        conn,
        effect=ToolEffect.WRITE,
        actor_id=1,
        binding_approval_mode=ToolApprovalMode.NEVER,
        settings=settings,
    )
    assert overridden["requires_approval"] is False
    assert overridden["source"] == "agent"

    shared_write = mcp_approval_policy(
        conn,
        effect=ToolEffect.WRITE,
        actor_id=2,
        binding_approval_mode=ToolApprovalMode.NEVER,
        settings=settings,
    )
    assert shared_write["requires_approval"] is True
    assert "untrusted_shared_tool" in shared_write["constraints"]

    caller_forced = mcp_approval_policy(conn, effect=ToolEffect.READ, actor_id=1, require_all=True, settings=settings)
    assert caller_forced["requires_approval"] is True
    assert "caller_requires_approval" in caller_forced["constraints"]

    deploy_forced = mcp_approval_policy(conn, effect=ToolEffect.READ, actor_id=1, settings=McpSettings(secret_key="k", force_approval=True))
    assert deploy_forced["requires_approval"] is True
    assert "deployment_requires_approval" in deploy_forced["constraints"]


def test_mcp_and_script_callability_checks() -> None:
    settings = McpSettings(secret_key="k", force_approval=False)
    disabled_conn = _conn(enabled=False)
    blocked = mcp_tool_callability(disabled_conn, _tool(effect=ToolEffect.READ), 1, settings=settings)
    assert blocked["status"] == ToolCallability.BLOCKED
    assert blocked["reason"] == ToolBlockReason.CONNECTION_DISABLED

    deleted_conn = _conn(is_deleted=1)
    unavailable = mcp_tool_callability(deleted_conn, _tool(effect=ToolEffect.READ), 1, settings=settings)
    assert unavailable["status"] == ToolCallability.BLOCKED
    assert unavailable["reason"] == ToolBlockReason.CONNECTION_UNAVAILABLE

    disabled_tool = mcp_tool_callability(_conn(), _tool(effect=ToolEffect.READ, enabled=False), 1, settings=settings)
    assert disabled_tool["status"] == ToolCallability.BLOCKED
    assert disabled_tool["reason"] == ToolBlockReason.DISABLED

    cred_conn = _conn(encrypted_credentials="enc-secret", approval_mode=ToolApprovalMode.WRITES)
    unshared_creds = mcp_tool_callability(cred_conn, _tool(effect=ToolEffect.READ), 2, settings=settings)
    assert unshared_creds["status"] == ToolCallability.BLOCKED
    assert unshared_creds["reason"] == ToolBlockReason.CREDENTIALS_NOT_SHARED

    share_with_creds = McpConnectionShare(
        connection_id=1,
        user_id=2,
        version=1,
        selection_mode=McpSelectionMode.ALL,
        allowed_tool_names=[],
        allow_credentials=True,
        is_deleted=0,
        status=1,
    )
    shared_allowed = mcp_tool_callability(cred_conn, _tool(effect=ToolEffect.READ), 2, share=share_with_creds, settings=settings)
    assert shared_allowed["status"] == ToolCallability.DIRECT
    assert shared_allowed["reason"] is None

    shared_write = mcp_tool_callability(cred_conn, _tool(effect=ToolEffect.WRITE), 2, share=share_with_creds, settings=settings)
    assert shared_write["status"] == ToolCallability.APPROVAL_REQUIRED
    assert shared_write["reason"] is None

    active_conn = _conn(approval_mode=ToolApprovalMode.NEVER)
    direct = mcp_tool_callability(active_conn, _tool(effect=ToolEffect.WRITE), 1, settings=settings)
    assert direct["status"] == ToolCallability.DIRECT

    script = UserTool(
        id=1,
        owner_id=1,
        name="s1",
        display_name="s1",
        description="d",
        kind=ToolKind.SCRIPT,
        visibility="private",
        enabled=False,
        current_version=1,
        is_deleted=0,
        status=1,
    )
    unverified = UserToolVersion(
        tool_id=1,
        version=1,
        content_hash="h",
        input_schema={"type": "object"},
        verified=False,
        requires_approval=False,
        is_deleted=0,
        status=1,
    )
    assert script_tool_callability(script, unverified, 1)["status"] == ToolCallability.BLOCKED

    script.enabled = True
    verified = UserToolVersion(
        tool_id=1,
        version=1,
        content_hash="h",
        input_schema={"type": "object"},
        verified=True,
        requires_approval=True,
        environment_image=f"sha256:{'a' * 64}",
        is_deleted=0,
        status=1,
    )
    assert script_tool_callability(script, verified, 1)["status"] == ToolCallability.APPROVAL_REQUIRED


def test_cancel_tightened_mcp_runs_cancels_previously_unapproved_run(tmp_path: Path) -> None:
    async def exercise() -> None:
        settings = McpSettings(secret_key="k", force_approval=False)
        async with _db(tmp_path / "tighten.db") as sessions:
            async with sessions.begin() as db:
                db.add(Admin(id=1, username="u1", password="x", role="user"))
                conn = _conn(approval_mode=ToolApprovalMode.ALWAYS)
                db.add(conn)
                run = await create_run(db, 1, input_text="run")
                db.add(
                    RunMcpTool(
                        run_id=run.id,
                        connection_id=1,
                        remote_name="act",
                        display_name="browser · act",
                        description="act",
                        input_schema={"type": "object"},
                        annotations={},
                        effect=ToolEffect.WRITE,
                        requires_approval=False,
                        approval_policy={"mode": ToolApprovalMode.NEVER, "requires_approval": False},
                    )
                )
                await cancel_affected_mcp_runs(db, conn, only_newly_requiring_approval=True, settings=settings)
                run_id = run.id

            async with sessions() as db:
                updated = await db.get(AgentRun, run_id)
                assert updated is not None and updated.state == "cancelled"

    asyncio.run(exercise())
