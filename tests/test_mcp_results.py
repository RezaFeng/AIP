import asyncio
import base64
from contextlib import asynccontextmanager
from datetime import timedelta
import hashlib
import json
import socket

from cryptography.fernet import Fernet
import httpx
from langchain_core.messages import AIMessage
from mcp.server.fastmcp import FastMCP
from mcp.server.transport_security import TransportSecuritySettings
from mcp.types import CallToolResult, ImageContent, TextContent, ToolAnnotations
import pytest
from sqlalchemy import select
import uvicorn

from app.core.config import get_config
from app.core.security import get_current_admin
from app.db.session import get_db_session
from app.main import app
from app.models.artifact import Artifact
from app.models.auth import Admin
from app.models.base import shanghai_now
from app.models.mcp import McpConnection, McpConnectionTool, RunMcpTool
from app.models.tool import ToolInvocation
from app.services.mcp.bindings import mcp_model_tool_name
from app.services.mcp.client import discover_mcp_tools
from app.services.mcp.tool_source import deliver_mcp_call_result
from app.services.runs.interrupts import resolve_interrupt
from app.services.runs.lifecycle import create_run, request_cancel
from app.services.tools.assembly import make_worker_tool_resolver
from app.services.tools.builtin.tool_results import read_result_page, result_reader_tool
from app.services.tools.execution import redact_sensitive_value
from app.services.tools.registry import ToolContext
from app.services.worker.dispatcher import dispatch_next_run
from tests.test_mcp_approval_continue import Model
from tests.test_mcp_run_sessions import database, running


def response() -> CallToolResult:
    return CallToolResult(
        isError=False,
        content=[],
        structuredContent={
            "rows": [
                {
                    "id": i,
                    "name": "中文记录😀",
                }
                for i in range(10000)
            ],
            "nextCursor": "remote-page-2",
            "password": "private-password",
        },
    )


@pytest.mark.parametrize("failure", [None, "quota", "decoded", "count", "storage"])
def test_result_snapshot_preview_and_storage_failure_keep_success(tmp_path, monkeypatch, failure):
    async def exercise():
        monkeypatch.setattr(get_config(), "ARTIFACT_STORAGE_DIR", str(tmp_path / "private"))
        if failure == "quota":
            monkeypatch.setattr(get_config(), "ARTIFACT_OWNER_MAX_BYTES", 100)
        if failure == "decoded":
            monkeypatch.setattr(get_config(), "MCP_RESULT_MAX_BYTES", 1024)
        if failure == "count":
            monkeypatch.setattr(get_config(), "MCP_RESULT_MAX_PER_RUN", 0)
        if failure == "storage":

            async def broken(*args, **kwargs):
                raise OSError("private-storage-error")

            monkeypatch.setattr("app.services.tools.builtin.tool_results.stage_generated_artifact", broken)
        async with database(tmp_path / "results.db") as sessions:
            run = await running(sessions)
            app_settings = get_config().to_app_settings()
            context = ToolContext(sessions, run.id, 1, run.lease_token, settings=app_settings)
            result = json.loads(
                await deliver_mcp_call_result(
                    response(),
                    context,
                    tool_name="query",
                    secrets=(),
                    expected_read_only=True,
                    call_id="confirmed-large-call",
                )
            )
            assert result["operation_succeeded"] is True
            assert result["preview_complete"] is False
            assert len(json.dumps(result["preview"], ensure_ascii=False).encode()) <= get_config().MCP_RESULT_PREVIEW_BYTES
            assert "private-" not in json.dumps(result)
            async with sessions() as db:
                items = (await db.scalars(select(Artifact))).all()
            if failure:
                assert result["delivery"] == "unavailable" and not items
                assert "artifact_id" not in result
                return
            assert result["delivery"] == "stored" and len(items) == 1
            assert items[0].state == "ready" and items[0].tool_result["remote_dataset_complete"] is None
            full = []
            offset = 0
            async with sessions() as db:
                while True:
                    page = await read_result_page(
                        db, result["artifact_id"], 1, offset=offset, expected_sha256=result["sha256"], run_id=run.id, settings=app_settings
                    )
                    full.append(page["text_fragment"])
                    if page["next_offset"] is None:
                        break
                    offset = page["next_offset"]
                reconstructed = "".join(full)
                assert hashlib.sha256(reconstructed.encode()).hexdigest() == result["sha256"]
                data = json.loads(reconstructed)
                assert len(data["rows"]) == 10000
                assert data["password"] == "[已脱敏]"
                assert data["nextCursor"] == "remote-page-2"
                with pytest.raises(ValueError):
                    await read_result_page(db, result["artifact_id"], 2, settings=app_settings)
                with pytest.raises(ValueError):
                    await read_result_page(db, result["artifact_id"], 1, run_id="other-run", settings=app_settings)
                with pytest.raises(ValueError):
                    await read_result_page(db, result["artifact_id"], 1, expected_sha256="0" * 64, settings=app_settings)
                with pytest.raises(ValueError):
                    await read_result_page(db, result["artifact_id"], 1, offset=len(reconstructed) + 1, settings=app_settings)

    asyncio.run(exercise())


def test_oversized_plain_text_spills_to_valid_json_artifact_and_vision_image_delivery(tmp_path, monkeypatch):
    async def exercise():
        monkeypatch.setattr(get_config(), "ARTIFACT_STORAGE_DIR", str(tmp_path / "private"))
        async with database(tmp_path / "text-img.db") as sessions:
            run = await running(sessions)
            app_settings = get_config().to_app_settings()
            context = ToolContext(sessions, run.id, 1, run.lease_token, settings=app_settings, supports_vision=False)

            huge_text = "line-" + ("a" * 40000)
            spilled = json.loads(
                await deliver_mcp_call_result(
                    CallToolResult(isError=False, content=[TextContent(type="text", text=huge_text)]),
                    context,
                    tool_name="dump_log",
                    secrets=(),
                    expected_read_only=True,
                    call_id="call-huge-text",
                )
            )
            assert spilled["delivery"] == "stored"
            assert spilled["operation_succeeded"] is True
            async with sessions() as db:
                chunks = []
                offset = 0
                while True:
                    page = await read_result_page(
                        db, spilled["artifact_id"], 1, offset=offset, expected_sha256=spilled["sha256"], run_id=run.id, settings=app_settings
                    )
                    chunks.append(page["text_fragment"])
                    if page["next_offset"] is None:
                        break
                    offset = page["next_offset"]
                assert json.loads("".join(chunks))["text"] == huge_text

            png_b64 = base64.b64encode(b"\x89PNG\r\n\x1a\nfake-image").decode("ascii")
            img_result = CallToolResult(
                isError=False,
                content=[
                    TextContent(type="text", text="screenshot ready"),
                    ImageContent(type="image", data=png_b64, mimeType="image/png"),
                ],
            )
            text_only = await deliver_mcp_call_result(
                img_result,
                context,
                tool_name="screenshot",
                secrets=(),
                expected_read_only=True,
                call_id="call-img-novision",
            )
            assert isinstance(text_only, str)
            assert "screenshot ready" in text_only
            assert "image/png" in text_only

            vision_context = ToolContext(sessions, run.id, 1, run.lease_token, settings=app_settings, supports_vision=True)
            multimodal = await deliver_mcp_call_result(
                img_result,
                vision_context,
                tool_name="screenshot",
                secrets=(),
                expected_read_only=True,
                call_id="call-img-vision",
            )
            assert isinstance(multimodal, list)
            assert multimodal[0] == {"type": "text", "text": "screenshot ready"}
            assert multimodal[1] == {"type": "image_url", "image_url": {"url": f"data:image/png;base64,{png_b64}"}}

    asyncio.run(exercise())


def test_result_redacts_nested_json_and_credentials():
    value = {
        "content": [
            {
                "text": json.dumps(
                    {
                        "X-API-Key": "another-secret",
                        "value": "actual-connection-secret",
                        "headers": {
                            "x": "secret",
                        },
                    }
                ),
            }
        ],
        "note": "password=another-secret",
        "actual-connection-secret": "secret-key-name",
    }
    text = json.dumps(redact_sensitive_value(value, secrets=("actual-connection-secret",)))
    assert "another-secret" not in text and "actual-connection-secret" not in text
    assert "[" in text


def test_result_api_expiry_integrity_cancellation_and_owner(tmp_path, monkeypatch):
    async def exercise():
        monkeypatch.setattr(get_config(), "CREDENTIAL_ENCRYPTION_KEY", Fernet.generate_key().decode())
        monkeypatch.setattr(get_config(), "ARTIFACT_STORAGE_DIR", str(tmp_path / "private"))
        async with database(tmp_path / "api.db") as sessions:
            run = await running(sessions)
            context = ToolContext(sessions, run.id, 1, run.lease_token, settings=get_config().to_app_settings())
            result = json.loads(
                await deliver_mcp_call_result(
                    response(),
                    context,
                    tool_name="query",
                    secrets=("credential",),
                    expected_read_only=True,
                    call_id="api-call",
                )
            )

            async with sessions.begin() as db:
                item = await db.get(Artifact, result["artifact_id"])
                item.tool_result = {key: value for key, value in item.tool_result.items() if key != "tool_kind"}

            async def db_override():
                async with sessions() as db:
                    yield db

            actor = Admin(id=1, username="owner")
            app.dependency_overrides[get_db_session] = db_override
            app.dependency_overrides[get_current_admin] = lambda: actor
            try:
                async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://test") as client:
                    url = f"/api/v1/artifacts/{result['artifact_id']}/result-page"
                    page = await client.get(
                        url,
                        params={
                            "expected_sha256": result["sha256"],
                        },
                    )
                    assert page.status_code == 200 and page.json()["data"]["next_offset"] > 0
                    assert "storage_key" not in page.text and "private-password" not in page.text
                    actor.id = 2
                    assert (
                        await client.get(
                            url,
                            params={
                                "expected_sha256": result["sha256"],
                            },
                        )
                    ).status_code == 404
                    actor.id = 1
                    assert (
                        await client.get(
                            url,
                            params={
                                "expected_sha256": "0" * 64,
                            },
                        )
                    ).status_code == 409
                    async with sessions.begin() as db:
                        await request_cancel(db, run.id, 1)
                    with pytest.raises(ValueError):
                        await result_reader_tool(context).ainvoke(
                            {
                                "artifact_id": result["artifact_id"],
                            }
                        )
                    assert (
                        await client.get(
                            url,
                            params={
                                "expected_sha256": result["sha256"],
                            },
                        )
                    ).status_code == 200
                    async with sessions.begin() as db:
                        item = await db.get(Artifact, result["artifact_id"])
                        item.status = 0
                    assert (await client.get(f"/api/v1/artifacts/{result['artifact_id']}/download")).status_code == 404
                    assert (await client.get("/api/v1/artifacts", params={"run_id": run.id})).json()["data"] == []
                    async with sessions.begin() as db:
                        item = await db.get(Artifact, result["artifact_id"])
                        item.status = 1
                        item.expires_at = shanghai_now(naive=True) - timedelta(seconds=1)
                    assert (
                        await client.get(
                            url,
                            params={
                                "expected_sha256": result["sha256"],
                            },
                        )
                    ).status_code == 404
            finally:
                app.dependency_overrides.clear()

    asyncio.run(exercise())


@asynccontextmanager
async def remote_server(monkeypatch=None, *, error=False):
    remote = FastMCP("large-results", json_response=True, transport_security=TransportSecuritySettings(enable_dns_rebinding_protection=False))
    calls = []

    @remote.tool(annotations=ToolAnnotations(readOnlyHint=False))
    async def create_orders() -> dict:
        calls.append(1)
        if error:
            raise ValueError("private-remote-error")
        return response().structuredContent

    sock = socket.socket()
    sock.bind(("127.0.0.1", 0))
    server = uvicorn.Server(uvicorn.Config(remote.streamable_http_app(), log_level="critical", lifespan="on", timeout_graceful_shutdown=0.5))
    task = asyncio.create_task(server.serve(sockets=[sock]))
    async with asyncio.timeout(5):
        while not server.started:
            if task.done():
                await task
            await asyncio.sleep(0.01)
    try:
        yield f"http://127.0.0.1:{sock.getsockname()[1]}/mcp", calls
    finally:
        server.should_exit = True
        await asyncio.wait_for(task, 5)
        sock.close()


@pytest.mark.parametrize("mode", ["stored", "save_failed", "remote_error", "delivery_timeout"])
def test_formal_worker_large_write_success_or_unknown_without_replay(tmp_path, monkeypatch, mode):
    async def exercise():
        monkeypatch.setattr(get_config(), "ARTIFACT_STORAGE_DIR", str(tmp_path / "private"))
        if mode == "save_failed":
            monkeypatch.setattr(get_config(), "ARTIFACT_OWNER_MAX_BYTES", 100)
        if mode == "delivery_timeout":

            async def slow_storage(*args, **kwargs):
                await asyncio.sleep(5)

            monkeypatch.setattr("app.services.tools.builtin.tool_results.stage_generated_artifact", slow_storage)
        async with database(tmp_path / "worker.db") as sessions, remote_server(error=mode == "remote_error") as (url, calls):
            remote = (await discover_mcp_tools({"transport": "streamable_http", "url": url}))[0]
            async with sessions.begin() as db:
                db.add(
                    McpConnection(
                        id=1,
                        owner_id=1,
                        name="orders",
                        version=1,
                        config={"transport": "streamable_http", "url": url, "auth_type": "none", "headers": {}},
                        enabled=True,
                        approval_mode="writes",
                        share_credentials=False,
                    )
                )
                db.add(
                    McpConnectionTool(
                        id=9,
                        connection_id=1,
                        remote_name="create_orders",
                        description="创建订单",
                        input_schema=remote["input_schema"],
                        annotations={},
                        effect="write",
                        enabled=True,
                    )
                )
                run = await create_run(db, 1, input_text="创建一次订单并说明结果", tool_timeout_seconds=1 if mode == "delivery_timeout" else 120)
                db.add(
                    RunMcpTool(
                        run_id=run.id,
                        connection_id=1,
                        connection_tool_id=9,
                        remote_name="create_orders",
                        display_name="orders · create_orders",
                        description="创建订单",
                        input_schema=remote["input_schema"],
                        annotations={},
                        effect="write",
                        requires_approval=True,
                        approval_policy={"mode": "writes", "requires_approval": True},
                    )
                )
            model = Model(
                responses=[
                    AIMessage(
                        content="",
                        tool_calls=[
                            {
                                "name": mcp_model_tool_name(1, "create_orders"),
                                "args": {},
                                "id": "once",
                            }
                        ],
                    ),
                    AIMessage(content="已经处理，不重做操作"),
                ]
            )

            async def resolve_model(db, run):
                return model

            resolver = make_worker_tool_resolver(sessions, settings=get_config().to_app_settings())
            app_settings = get_config().to_app_settings()
            paused = await dispatch_next_run(sessions, tmp_path / "checkpoint.db", resolve_model=resolve_model, resolve_tools=resolver, settings=app_settings)
            assert paused.state == "interrupted"
            async with sessions.begin() as db:
                await resolve_interrupt(db, run.id, 1, "approve")
            result = await dispatch_next_run(sessions, tmp_path / "checkpoint.db", resolve_model=resolve_model, resolve_tools=resolver, settings=app_settings)
            assert calls == [1]
            async with sessions() as db:
                invocation = await db.scalar(select(ToolInvocation).where(ToolInvocation.run_id == run.id))
                items = (await db.scalars(select(Artifact).where(Artifact.run_id == run.id))).all()
            if mode == "remote_error":
                assert result.state == "completed" and invocation.state == "failed" and invocation.failure_code == "remote_error"
                assert not items
            elif mode == "delivery_timeout":
                assert result.state == "timed_out" and invocation.state == "completed" and invocation.failure_code is None
                from app.services.runs.queries import load_run_calls

                async with sessions() as db:
                    public_calls = (await load_run_calls(db, 1, [run.id]))[run.id]
                assert public_calls[0].status == "succeeded" and public_calls[0].failure_code is None
                assert not items
            else:
                assert result.state == "completed" and invocation.state == "completed"
                assert len(items) == (1 if mode == "stored" else 0)

    asyncio.run(exercise())


@pytest.mark.parametrize("backend", ["local", "s3"])
def test_result_quota_concurrency_and_expired_blob_cleanup(tmp_path, monkeypatch, backend):
    async def exercise():
        from app.services.artifacts.store import artifact_root, prune_artifacts

        monkeypatch.setattr(get_config(), "ARTIFACT_STORAGE_DIR", str(tmp_path / "private"))
        monkeypatch.setattr(get_config(), "MCP_RESULT_MAX_PER_RUN", 1)
        s3 = None
        if backend == "s3":
            from tests.test_private_blob_store import MemoryS3
            import app.services.artifacts.private_blob_store as private_blob_store

            s3 = MemoryS3()
            monkeypatch.setattr(get_config(), "ARTIFACT_STORAGE_BACKEND", "s3")
            monkeypatch.setattr(get_config(), "ARTIFACT_S3_BUCKET", "private-test")
            monkeypatch.setattr(private_blob_store.boto3, "client", lambda *args, **kwargs: s3)
        async with database(tmp_path / "quota.db") as sessions:
            run = await running(sessions)
            app_settings = get_config().to_app_settings()
            context = ToolContext(sessions, run.id, 1, run.lease_token, settings=app_settings)

            async def deliver(call_id):
                return json.loads(
                    await deliver_mcp_call_result(
                        response(),
                        context,
                        tool_name="query",
                        secrets=(),
                        expected_read_only=True,
                        call_id=call_id,
                    )
                )

            results = await asyncio.gather(deliver("one"), deliver("two"))
            assert all(item["operation_succeeded"] for item in results)
            assert sum(item["delivery"] == "stored" for item in results) == 1
            async with sessions.begin() as db:
                artifacts = (await db.scalars(select(Artifact))).all()
                assert len(artifacts) == 1
                artifact = artifacts[0]
                key = artifact.storage_key
                artifact.expires_at = shanghai_now(naive=True) - timedelta(seconds=1)
            expired, _ = await prune_artifacts(sessions, artifact_root(settings=app_settings.artifact), settings=app_settings.artifact)
            assert expired == 1
            assert not (artifact_root(settings=app_settings.artifact) / key).exists()
            if s3 is not None:
                assert not s3.objects and s3.encryption and set(s3.encryption) == {"AES256"}
            async with sessions() as db:
                with pytest.raises(ValueError):
                    await read_result_page(db, artifact.id, 1)

    asyncio.run(exercise())
