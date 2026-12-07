import asyncio
import io
import json
import os
import subprocess
import time
from decimal import Decimal
from pathlib import Path

from PIL import Image
import pytest
from langchain_core.messages import AIMessage, HumanMessage, ToolMessage
from langchain_core.tools import ToolException, tool
from sqlalchemy import func, select
from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine

from app.core.config import get_config
from app.core.enums.artifact import ArtifactOrigin
from app.core.enums.tool import BuiltinCapability, RecoveryPolicy, ToolEffect
from app.core.settings import AppSettings, ArtifactStorageSettings, CodeSandboxSettings, McpSettings, RunRuntimeSettings
from app.models.agent import AgentConfig
from app.models.artifact import Artifact
from app.models.auth import Admin
from app.models.base import CustomBaseModel
from app.models.session import AgentSession
from app.services.artifacts.store import MAX_FILES
from app.services.runtime.context_engine import (
    DEFAULT_COMPACTION_INPUT_BUDGET,
    RuntimeRunConfig,
    mask_old_tool_observations,
    prepare_step_context,
)
from app.services.runtime.execution_context import RunAuthorizationSnapshot, RunBudgets, RunContext
from app.services.runtime.manager import claim_run, create_run
from app.services.runtime.tool_pipeline import HarnessToolPipeline
from app.services.sessions.files import delete_session_file_tool, write_session_file_tool
from app.services.sessions.workspace_fs import (
    list_workspace_files_tool,
    read_workspace_file_tool,
    resolve_run_workspace_dir,
    write_workspace_file_tool,
)
from app.services.tools.code_execution import code_execution_tool
from app.services.tools.code_sandbox import (
    CodeExecutionResult,
    DockerCodeSandbox,
    StatefulWorkspaceSandbox,
    sandbox_user_spec,
)
from app.services.tools.registry import ToolContext, ToolSpec


async def _setup_active_run(tmp_path: Path):
    db_path = tmp_path / "workspace_harness.db"
    artifact_dir = tmp_path / "artifacts"
    sandbox_dir = tmp_path / "sandbox"
    dep_dir = tmp_path / "deps"
    artifact_dir.mkdir(parents=True, exist_ok=True)
    sandbox_dir.mkdir(parents=True, exist_ok=True)
    dep_dir.mkdir(parents=True, exist_ok=True)
    os.chmod(artifact_dir, 0o700)
    os.chmod(dep_dir, 0o700)
    engine = create_async_engine(f"sqlite+aiosqlite:///{db_path}")
    sessions = async_sessionmaker(engine, expire_on_commit=False)
    async with engine.begin() as conn:
        await conn.run_sync(CustomBaseModel.metadata.create_all)
    async with sessions.begin() as db:
        db.add(Admin(id=1, username="tester", password="x", role="admin"))
        db.add(AgentConfig(id=1, owner_id=1, name="agent", default_model_id=1))
        db.add(AgentSession(id="ws-s-1", owner_id=1, agent_id=1, thread_id="ws-t-1", title="workspace demo"))
        run = await create_run(
            db,
            1,
            input_text="build docx",
            agent_id=1,
            session_id="ws-s-1",
            thread_id="ws-t-1",
            agent_config_version=1,
            agent_system_prompt="",
            agent_temperature=Decimal("1"),
            agent_max_output_tokens=None,
            agent_builtin_capabilities=[BuiltinCapability.CODE_EXECUTION.value],
        )
        claimed = await claim_run(db, run.id)
    settings = AppSettings(
        artifact=ArtifactStorageSettings(storage_dir=str(artifact_dir)),
        code_sandbox=CodeSandboxSettings(
            storage_dir=str(sandbox_dir),
            dependency_storage_dir=str(dep_dir),
        ),
    )
    ctx = ToolContext(
        sessions=sessions,
        run_id=claimed.id,
        owner_id=1,
        lease_token=claimed.lease_token,
        settings=settings,
    )
    return engine, sessions, claimed, ctx, settings


def test_workspace_fs_tools_nested_append_and_zero_artifact_quota(tmp_path: Path) -> None:
    async def scenario() -> None:
        engine, sessions, claimed, ctx, _settings = await _setup_active_run(tmp_path)
        try:
            writer = write_workspace_file_tool(ctx)
            reader = read_workspace_file_tool(ctx)
            lister = list_workspace_files_tool(ctx)

            for bad_path in ("", "../escape.md", "/etc/passwd", ".yp-inputs.json", "inputs/injected.txt", "a\\b.md"):
                with pytest.raises(ToolException):
                    await writer.coroutine(path=bad_path, content="x")

            first = json.loads(await writer.ainvoke({"path": "drafts/outline.md", "content": "# 第一章\n背景\n"}))
            assert first["path"] == "drafts/outline.md"
            assert first["workspace_path"] == "/workspace/drafts/outline.md"
            assert first["mode"] == "overwrite"

            second = json.loads(
                await writer.ainvoke({"path": "drafts/outline.md", "content": "## 第二章\n制度\n", "append": True})
            )
            assert second["mode"] == "append"

            for idx in range(9):
                await writer.ainvoke({"path": f"notes/part_{idx}.txt", "content": f"note-{idx}"})

            read_back = json.loads(await reader.ainvoke({"path": "drafts/outline.md", "offset": 0, "max_chars": 8000}))
            assert read_back["content"] == "# 第一章\n背景\n## 第二章\n制度\n"
            assert read_back["has_more"] is False

            listed = json.loads(await lister.ainvoke({}))
            paths = {item["path"] for item in listed}
            assert "drafts/outline.md" in paths
            assert "notes/part_8.txt" in paths

            async with sessions() as db:
                artifact_count = await db.scalar(
                    select(func.count(Artifact.id)).where(
                        Artifact.run_id == claimed.id,
                        Artifact.source == ArtifactOrigin.GENERATED,
                    )
                )
                assert artifact_count == 0
        finally:
            await engine.dispose()

    asyncio.run(scenario())


def test_no_per_run_deliverable_cap_upload_limit_preserved_and_delete_pending(tmp_path: Path) -> None:
    assert MAX_FILES == 5
    assert McpSettings().result_preview_bytes == 32768
    assert RunRuntimeSettings().script_result_preview_bytes == 32768

    async def scenario() -> None:
        engine, sessions, claimed, ctx, settings = await _setup_active_run(tmp_path)
        try:
            writer = write_session_file_tool(ctx)
            deleter = delete_session_file_tool(ctx)

            for idx in range(25):
                batch_item = json.loads(await writer.ainvoke({"filename": f"chapter_{idx}.md", "content": f"# 第 {idx} 章\n正文"}))
                assert batch_item["filename"] == f"chapter_{idx}.md"

            created = json.loads(await writer.ainvoke({"filename": "summary.md", "content": "# 交付\n正文"}))
            artifact_id = created["artifact_id"]

            async with sessions() as db:
                ws_dir = await resolve_run_workspace_dir(db, claimed, settings)
            assert (ws_dir / "summary.md").read_text(encoding="utf-8") == "# 交付\n正文"

            deleted = json.loads(await deleter.ainvoke({"artifact_id": artifact_id}))
            assert deleted["deleted"] is True
            assert deleted["artifact_id"] == artifact_id

            async with sessions() as db:
                remaining = await db.get(Artifact, artifact_id)
                assert remaining is None

            recreated = json.loads(await writer.ainvoke({"filename": "summary.md", "content": "# 重写"}))
            assert recreated["artifact_id"] != artifact_id
        finally:
            await engine.dispose()

    asyncio.run(scenario())


def test_code_execution_publish_files_and_workspace_changed_files(tmp_path: Path) -> None:
    async def scenario() -> None:
        engine, sessions, claimed, ctx, settings = await _setup_active_run(tmp_path)
        try:
            class FakeStatefulSandbox:
                def __init__(self) -> None:
                    self.calls: list[tuple[str, Path]] = []
                    self.closed: list[str] = []

                async def execute_in_workspace(
                    self,
                    code: str,
                    *,
                    run_id: str,
                    workspace_dir: Path,
                    timeout_seconds: int,
                ) -> CodeExecutionResult:
                    self.calls.append((run_id, workspace_dir))
                    figs = workspace_dir / "figs"
                    figs.mkdir(parents=True, exist_ok=True)
                    buf = io.BytesIO()
                    Image.new("RGB", (4, 4), color=(30, 80, 140)).save(buf, format="PNG")
                    (figs / "chart.png").write_bytes(buf.getvalue())
                    return CodeExecutionResult(
                        exit_code=0,
                        stdout="generated chart",
                        stderr="",
                        stdout_truncated=False,
                        stderr_truncated=False,
                        duration_ms=25,
                        output_files=[],
                    )

                async def close_run(self, run_id: str) -> None:
                    self.closed.append(run_id)

            backend = FakeStatefulSandbox()
            assert isinstance(backend, StatefulWorkspaceSandbox)

            tool_fn = code_execution_tool(ctx, backend=backend)
            res = json.loads(await tool_fn.ainvoke({"code": "make_chart()"}))
            assert res["exit_code"] == 0
            assert "figs/chart.png" in res["workspace_changed_files"]
            assert res["artifacts"] == []

            res2 = json.loads(await tool_fn.ainvoke({"code": "pass", "publish_files": ["figs/chart.png"]}))
            assert res2["exit_code"] == 0
            assert len(res2["artifacts"]) == 1
            assert res2["artifacts"][0]["filename"] == "chart.png"
        finally:
            await engine.dispose()

    asyncio.run(scenario())


def test_real_docker_warm_stateful_kernel_and_uid_parity(tmp_path: Path) -> None:
    image = get_config().CODE_SANDBOX_IMAGE
    inspect = subprocess.run(["docker", "image", "inspect", image], capture_output=True)
    if inspect.returncode != 0:
        pytest.skip(f"沙箱镜像 {image} 尚未构建")

    expected_user = f"{os.getuid()}:{os.getgid()}" if os.getuid() != 0 else "65534:65534"
    assert sandbox_user_spec() == expected_user

    sandbox_dir = tmp_path / "code-sandbox"
    sandbox_dir.mkdir(mode=0o755)
    dep_dir = tmp_path / "deps"
    dep_dir.mkdir(mode=0o700)
    workspace_dir = sandbox_dir / "workspaces" / "u1-session-live"
    workspace_dir.mkdir(parents=True, mode=0o755)
    (workspace_dir / "inputs").mkdir(parents=True, mode=0o755)

    async def scenario() -> None:
        backend = DockerCodeSandbox(
            CodeSandboxSettings(
                image=image,
                storage_dir=str(sandbox_dir),
                dependency_storage_dir=str(dep_dir),
            )
        )
        run_id = "run-warm-test-1"
        try:
            call1 = await backend.execute_in_workspace(
                (
                    "import os\n"
                    "import matplotlib.pyplot as plt\n"
                    "from docx import Document\n"
                    "os.makedirs('figs/sub', exist_ok=True)\n"
                    "fig, ax = plt.subplots()\n"
                    "ax.plot([1, 2, 3], [2, 4, 6])\n"
                    "fig.savefig('figs/sub/chart.png')\n"
                    "plt.close(fig)\n"
                    "shared_doc_meta = {'title': '持久内核测试', 'sections': 3}\n"
                    "print('CELL1_OK')\n"
                ),
                run_id=run_id,
                workspace_dir=workspace_dir,
                timeout_seconds=30,
            )
            assert call1.exit_code == 0, call1.stderr
            assert "CELL1_OK" in call1.stdout
            assert call1.output_files == []
            assert (workspace_dir / "figs" / "sub" / "chart.png").is_file()

            t0 = time.perf_counter()
            call2 = await backend.execute_in_workspace(
                (
                    "doc = Document()\n"
                    "doc.add_heading(shared_doc_meta['title'], level=1)\n"
                    "doc.add_paragraph(f\"章节数：{shared_doc_meta['sections']}\")\n"
                    "doc.add_picture('figs/sub/chart.png')\n"
                    "doc.save('/output/final_report.docx')\n"
                    "print('CELL2_OK')\n"
                ),
                run_id=run_id,
                workspace_dir=workspace_dir,
                timeout_seconds=30,
            )
            warm_ms = (time.perf_counter() - t0) * 1000
            assert call2.exit_code == 0, call2.stderr
            assert "CELL2_OK" in call2.stdout
            assert warm_ms < 2000
            assert [item.filename for item in call2.output_files] == ["final_report.docx"]
            assert len(call2.output_files[0].content) > 5000
        finally:
            await backend.close_run(run_id)
        assert (workspace_dir / "figs" / "sub" / "chart.png").is_file()

    asyncio.run(scenario())


def test_context_compaction_active_when_context_window_none_and_folds_old_tool_call_args(tmp_path: Path) -> None:
    cfg = RuntimeRunConfig(
        run_id="r-1",
        owner_id=1,
        thread_id="t-1",
        model_id=1,
        tool_names=("execute_python",),
        context_window=None,
    )
    assert cfg.input_budget() is None
    assert cfg.request_input_budget() is None
    assert cfg.compaction_input_budget() == DEFAULT_COMPACTION_INPUT_BUDGET
    assert cfg.compaction_summarization_limits() == (int(DEFAULT_COMPACTION_INPUT_BUDGET * 0.85), int(DEFAULT_COMPACTION_INPUT_BUDGET * 0.3))

    messages: list = [HumanMessage(content="build report")]
    for idx in range(8):
        call_id = f"call-{idx}"
        messages.append(
            AIMessage(
                content="",
                tool_calls=[{"id": call_id, "name": "execute_python", "args": {"code": f"# step {idx}\n" + ("x = 1\n" * 600)}}],
            )
        )
        messages.append(
            ToolMessage(
                content=("O" * 3000) + f"-out-{idx}",
                tool_call_id=call_id,
                name="execute_python",
            )
        )

    masked = mask_old_tool_observations(messages, input_budget=2000)
    ai_msgs = [m for m in masked if isinstance(m, AIMessage)]
    tool_msgs = [m for m in masked if isinstance(m, ToolMessage)]
    assert len(ai_msgs[0].tool_calls[0]["args"]["code"]) < 400
    assert len(ai_msgs[1].tool_calls[0]["args"]["code"]) < 400
    assert len(ai_msgs[7].tool_calls[0]["args"]["code"]) > 3000
    assert len(tool_msgs[0].content) < 400
    assert len(tool_msgs[7].content) > 3000

    async def scenario() -> None:
        engine, sessions, claimed, _ctx, settings = await _setup_active_run(tmp_path)
        try:
            observed: list[dict] = []

            async def observer(budget: dict) -> None:
                observed.append(budget)

            huge_messages: list = [HumanMessage(content="start")]
            for idx in range(9):
                cid = f"big-{idx}"
                huge_messages.append(
                    AIMessage(
                        content="",
                        tool_calls=[{"id": cid, "name": "execute_python", "args": {"code": "z" * 16000}}],
                    )
                )
                huge_messages.append(ToolMessage(content="r" * 12000, tool_call_id=cid, name="execute_python"))

            state = {
                "messages": huge_messages,
                "mcp_tool_selection": {},
                "active_skill_state": {},
                "summary": "",
            }
            run_cfg = RuntimeRunConfig(
                run_id=claimed.id,
                owner_id=1,
                thread_id=claimed.thread_id,
                model_id=1,
                tool_names=(),
                context_window=None,
            )
            prepared, _removals, _summary = await prepare_step_context(
                state,
                config=run_cfg,
                sessions=sessions,
                run_id=claimed.id,
                all_tools=(),
                deferred_tools={},
                tool_specs={},
                allowed_names=frozenset(),
                skill_files={},
                session_allowed_names=set(),
                mcp_settings=settings.mcp,
                memory_context=None,
                summarizer=None,
                budget_observer=observer,
            )
            assert observed and observed[0]["fits"] is None
            first_ai = next(m for m in prepared.messages if isinstance(m, AIMessage))
            assert len(first_ai.tool_calls[0]["args"]["code"]) < 400
        finally:
            await engine.dispose()

    asyncio.run(scenario())


def test_noop_execute_python_circuit_hint_in_tool_pipeline(tmp_path: Path) -> None:
    async def scenario() -> None:
        engine, sessions, claimed, _ctx, settings = await _setup_active_run(tmp_path)
        try:
            call_counter = 0

            @tool("execute_python", description="fake python runner")
            async def fake_execute_python(code: str) -> str:
                nonlocal call_counter
                call_counter += 1
                if call_counter <= 2:
                    return json.dumps(
                        {
                            "exit_code": 0,
                            "stdout": "ok",
                            "stderr": "",
                            "workspace_changed_files": [],
                            "artifacts": [],
                        },
                        ensure_ascii=False,
                    )
                return json.dumps(
                    {
                        "exit_code": 0,
                        "stdout": "saved",
                        "stderr": "",
                        "workspace_changed_files": ["drafts/out.md"],
                        "artifacts": [],
                    },
                    ensure_ascii=False,
                )

            spec = ToolSpec(
                name="execute_python",
                factory=lambda _c: fake_execute_python,
                enabled=lambda _r: True,
                requires_approval=False,
                effect=ToolEffect.READ,
                recovery=RecoveryPolicy.IDEMPOTENT,
            )
            run_context = RunContext(
                run_id=claimed.id,
                owner_id=1,
                lease_token=claimed.lease_token,
                thread_id=claimed.thread_id,
                budgets=RunBudgets(
                    model_timeout_seconds=None,
                    tool_timeout_seconds=30,
                    max_total_tokens=None,
                    tool_call_concurrency=2,
                ),
                authorization=RunAuthorizationSnapshot(
                    allowed_names=frozenset({"execute_python"}),
                    deferred_tools={},
                    tool_specs={"execute_python": spec},
                    skill_paths=frozenset(),
                    skill_allowed_tools={},
                ),
                settings=settings,
            )
            pipeline = HarnessToolPipeline(
                run_context,
                sessions=sessions,
                tools=[fake_execute_python],
                interrupt_on={},
                skill_files={},
                session_allowed_names=set(),
                resuming_call_ids=set(),
            )

            def state_with_call(cid: str) -> dict:
                return {
                    "messages": [
                        HumanMessage(content="go"),
                        AIMessage(content="", tool_calls=[{"id": cid, "name": "execute_python", "args": {"code": "print(1)"}}]),
                    ],
                    "mcp_tool_selection": {},
                    "active_skill_state": {},
                    "summary": "",
                }

            out1 = await pipeline.execute_action_calls(state_with_call("c1"), {})
            body1 = json.loads(str(out1["messages"][0].content))
            assert "harness_notice" not in body1

            out2 = await pipeline.execute_action_calls(state_with_call("c2"), {})
            body2 = json.loads(str(out2["messages"][0].content))
            assert "harness_notice" in body2

            out3 = await pipeline.execute_action_calls(state_with_call("c3"), {})
            body3 = json.loads(str(out3["messages"][0].content))
            assert "harness_notice" not in body3
        finally:
            await engine.dispose()

    asyncio.run(scenario())
