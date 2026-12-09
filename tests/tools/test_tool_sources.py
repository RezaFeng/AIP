# -*- coding: utf-8 -*-
"""验证统一 ToolSource 接口、展示名格式化与只读工具复用探针。"""

import app.services.tools.assembly as assembly_module
import asyncio
import hashlib
import httpx
import json
import pytest
import re
from langchain_core.language_models.fake_chat_models import FakeMessagesListChatModel
from langchain_core.messages import AIMessage, HumanMessage, SystemMessage, ToolMessage
from langchain_core.outputs import ChatGeneration, ChatResult
from langchain_core.tools import BaseTool, StructuredTool
from langchain_core.utils.function_calling import convert_to_openai_tool
from loguru import logger
from pathlib import Path
from pydantic import ValidationError
from sqlalchemy import select
from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine
from uuid import NAMESPACE_URL, uuid5
from app.core.config import get_config
from app.core.custom_exception import CustomException
from app.core.enums.run import RunCallKind, RunEventType, RunState
from app.core.enums.tool import RecoveryPolicy, ToolEffect, ToolInvocationState, ToolKind
from app.core.security import get_current_admin
from app.core.settings import AppSettings
from app.db.session import get_db_session
from app.main import app
from app.models.agent import AgentConfig
from app.models.auth import Admin
from app.models.base import Base, shanghai_now
from app.models.mcp import McpConnection, McpConnectionTool
from app.models.run import AgentRunEvent
from app.models.tool import RunTool, ToolInvocation, UserTool, UserToolVersion
from app.schemas.tool import ToolCreateIn, ToolUpdateIn
from app.services.harness.engine import execute_text_run
from app.services.harness.graph import RuntimeRunConfig
from app.services.runs.lifecycle import claim_run, create_run
from app.services.tools.assembly import make_worker_tool_resolver
from app.services.tools.call_runner import execute_governed_tool_call
from app.services.tools.registry import (
    InvocationAuditTarget,
    ToolCallAuthResult,
    ToolContext,
    ToolRegistry,
    ToolSourceContext,
    ToolSpec,
    get_tool_spec,
    register_tool_source,
    unregister_tool_source,
)
from app.services.tools.user_tools import load_run_tool
from tests.support.ag_ui import environment, submit_agent_run
from tests.support.paths import REPO_ROOT


# ── test_tool_sources ──

"""验证统一 ToolSource 接口、ToolSpec 元数据分派及单记录复核逻辑。"""





def test_tool_registry_enforces_write_policy_and_uniqueness() -> None:
    """即使声明已验收，写工具仍不得使用 SAFE 策略且工具名不得重复。"""
    registry = ToolRegistry()

    def build_stub(_ctx: ToolContext) -> BaseTool:
        async def noop() -> str:
            return "ok"

        return StructuredTool.from_function(coroutine=noop, name="custom_action", description="stub")

    with pytest.raises(ValueError, match="写工具必须经过审批"):
        registry.register(
            ToolSpec(
                name="custom_action",
                factory=build_stub,
                enabled=lambda _run: True,
                requires_approval=False,
                effect=ToolEffect.WRITE,
                recovery=RecoveryPolicy.SAFE,
                policy_verified=True,
            ),
        )

    registry.register(
        ToolSpec(
            name="custom_action",
            factory=build_stub,
            enabled=lambda _run: True,
            requires_approval=False,
            effect=ToolEffect.WRITE,
            recovery=RecoveryPolicy.IDEMPOTENT,
            staged=True,
            policy_verified=True,
        ),
    )

    with pytest.raises(ValueError, match="工具名重复"):
        registry.register(
            ToolSpec(
                name="custom_action",
                factory=build_stub,
                enabled=lambda _run: True,
                requires_approval=False,
                effect=ToolEffect.READ,
                recovery=RecoveryPolicy.SAFE,
                policy_verified=True,
            ),
        )


def test_load_run_tool_validates_single_bound_tool(tmp_path: Path) -> None:
    """load_run_tool 按 tool_id 精准返回已固定版本并在缺失时拒绝。"""

    async def exercise() -> None:
        async with environment(tmp_path) as (sessions, client, headers):
            submitted = await submit_agent_run(
                client,
                "/api/v1/agents/1/sessions/session/runs",
                headers=headers,
                json={"input_text": "核对单工具查询"},
            )
            assert submitted.status_code == 201, submitted.text
            run_id = submitted.json()["data"]["id"]

            source_code = "def main(x: int) -> dict:\n    return {'x': x}\n"
            content_hash = hashlib.sha256(source_code.encode("utf-8")).hexdigest()
            async with sessions.begin() as db:
                tool = UserTool(
                    owner_id=1,
                    name="single_lookup_tool",
                    display_name="单记录复核工具",
                    description="用于验证按 tool_id 单条读取",
                    kind=ToolKind.SCRIPT,
                    visibility="private",
                    enabled=True,
                    current_version=1,
                    status=1,
                    is_deleted=0,
                )
                db.add(tool)
                await db.flush()
                version = UserToolVersion(
                    tool_id=tool.id,
                    version=1,
                    content_hash=content_hash,
                    input_schema={
                        "type": "object",
                        "properties": {"x": {"type": "integer"}},
                        "required": ["x"],
                        "additionalProperties": False,
                    },
                    effect=ToolEffect.READ,
                    recovery_policy=RecoveryPolicy.SAFE,
                    requires_approval=False,
                    verified=True,
                    environment_image=f"sha256:{'a' * 64}",
                    script_language="python",
                    source_code=source_code,
                    status=1,
                    is_deleted=0,
                )
                db.add(version)
                db.add(
                    RunTool(
                        run_id=run_id,
                        tool_id=tool.id,
                        tool_version=1,
                        content_hash=content_hash,
                        requires_approval=False,
                        status=1,
                        is_deleted=0,
                    ),
                )
                tool_id = tool.id

            async with sessions() as db:
                loaded_tool, loaded_version = await load_run_tool(db, run_id, 1, tool_id)
                assert loaded_tool.id == tool_id
                assert loaded_version.version == 1
                with pytest.raises(CustomException, match="Tool 授权或版本已失效"):
                    await load_run_tool(db, run_id, 1, tool_id + 999)

    asyncio.run(exercise())


def test_custom_tool_source_plugin_dispatches_prompt_availability_and_hooks(tmp_path: Path) -> None:
    """外部注册的 ToolSource 自动注入提示片段、模型可用性过滤与调用钩子。"""

    async def exercise() -> None:
        state = {
            "available": True,
            "authorized": 0,
            "hook_calls": [],
        }

        class ProbeToolSource:
            """注入自定义插件工具以验证运行时无名称硬编码分派。"""

            async def specs(self, _db, _run, *, context: ToolSourceContext) -> tuple[ToolSpec, ...]:
                async def is_available(_db, _run) -> bool:
                    return state["available"]

                async def authorize_call(
                    _db,
                    _run,
                    _tool_call_id: str,
                    _request_call_id: str,
                    _lease_token: str,
                    _session_allowed: frozenset[str] | set[str],
                    _approved_ids: frozenset[str] | set[str],
                ) -> ToolCallAuthResult:
                    state["authorized"] += 1
                    return ToolCallAuthResult(
                        call_kind=RunCallKind.TOOL,
                        display_name="自定义探测工具",
                        invocation_effect=ToolEffect.READ,
                    )

                async def on_result(_db, _tool_context, tool_call_id: str, result) -> None:
                    state["hook_calls"].append((tool_call_id, str(result)))
                    state["available"] = False

                def build_tool(_ctx: ToolContext) -> BaseTool:
                    async def run_probe(query: str) -> str:
                        return f"probe:{query}"

                    return StructuredTool.from_function(
                        coroutine=run_probe,
                        name="custom_probe_tool",
                        description="自定义探测工具",
                    )

                return (
                    ToolSpec(
                        name="custom_probe_tool",
                        factory=build_tool,
                        enabled=lambda current: current.state == RunState.RUNNING,
                        requires_approval=False,
                        effect=ToolEffect.READ,
                        recovery=RecoveryPolicy.SAFE,
                        call_kind=RunCallKind.TOOL,
                        display_name="自定义探测工具",
                        prompt_fragment="请在回答前优先调用自定义探测工具。",
                        is_available=is_available,
                        authorize_call=authorize_call,
                        on_result=on_result,
                    ),
                )

        class ProbeModel(FakeMessagesListChatModel):
            """记录每轮绑定的工具集合和系统提示正文。"""

            bound_batches: list[set[str]] = []
            system_texts: list[str] = []

            def bind_tools(self, tools, **kwargs):
                self.bound_batches.append({item.name for item in tools})
                return self

            def _generate(self, messages, stop=None, run_manager=None, **kwargs):
                return ChatResult(generations=[ChatGeneration(message=AIMessage(content="ok"))])

            async def _agenerate(self, messages, stop=None, run_manager=None, **kwargs):
                self.system_texts.append(" ".join(str(msg.content) for msg in messages if isinstance(msg, SystemMessage)))
                last = messages[-1]
                if isinstance(last, HumanMessage):
                    reply = AIMessage(
                        content="",
                        tool_calls=[
                            {
                                "id": "call-probe-1",
                                "name": "custom_probe_tool",
                                "args": {"query": "ping"},
                            },
                        ],
                    )
                else:
                    reply = AIMessage(content=f"done:{last.content}")
                return ChatResult(generations=[ChatGeneration(message=reply)])

        async with environment(tmp_path) as (sessions, client, headers):
            submitted = await submit_agent_run(
                client,
                "/api/v1/agents/1/sessions/session/runs",
                headers=headers,
                json={"input_text": "运行自定义工具来源"},
            )
            assert submitted.status_code == 201, submitted.text
            run_id = submitted.json()["data"]["id"]

            register_tool_source("custom_probe", ProbeToolSource())
            try:
                resolver = make_worker_tool_resolver(sessions)
                captured_runs: list[tuple[list[BaseTool], object]] = []

                async def observing_resolver(db, run):
                    resolved = await resolver(db, run)
                    captured_runs.append((resolved.tools, run))
                    return resolved

                async with sessions() as db:
                    from app.models.run import AgentRun

                    queued = await db.get(AgentRun, run_id)
                    queued_specs = await ProbeToolSource().specs(db, queued, context=ToolSourceContext(sessions=sessions))
                    assert len(queued_specs) == 1 and queued_specs[0].enabled(queued) is False

                model = ProbeModel(responses=[])
                checkpoint = tmp_path / "checkpoint.db"
                async with asyncio.timeout(10):
                    result = await execute_text_run(sessions, run_id, model, checkpoint, resolve_tools=observing_resolver)
                assert result.state == RunState.COMPLETED, result.failure_code
                assert len(captured_runs) == 1
                running_tools, resolved_run = captured_runs[0]
                custom_tool = next(item for item in running_tools if item.name == "custom_probe_tool")
                spec = get_tool_spec(custom_tool)
                assert spec is not None and spec.display_name == "自定义探测工具"
                runtime_config = RuntimeRunConfig.from_run(resolved_run, running_tools)
                assert "请在回答前优先调用自定义探测工具。" in runtime_config.tool_prompt_fragments
                assert state["authorized"] == 1
                assert len(state["hook_calls"]) == 1
                assert state["hook_calls"][0][0] == str(uuid5(NAMESPACE_URL, f"{run_id}:call-probe-1"))
                assert "probe:ping" in state["hook_calls"][0][1]
                assert "custom_probe_tool" in model.bound_batches[0]
                assert "custom_probe_tool" not in model.bound_batches[-1]
                assert any("请在回答前优先调用自定义探测工具。" in text for text in model.system_texts)
            finally:
                unregister_tool_source("custom_probe")

    asyncio.run(exercise())


def test_all_builtin_tools_have_rich_ssot_schemas_and_zero_builtin_prompt_fragments(tmp_path: Path) -> None:
    import app.services.tools.tool_search as tool_search_mod
    import app.services.tools.builtin.ask_user as ask_user_mod
    import app.services.tools.builtin.code_execution as code_execution_mod
    import app.services.tools.builtin.session_files as session_files_mod
    import app.services.tools.builtin.task_list as task_list_mod
    import app.services.tools.builtin.tool_results as tool_results_mod
    from app.core.enums.tool import BuiltinCapability
    from app.models.provider import ModelCatalog
    from app.models.run import AgentRun
    from app.models.skill import RunSkill, Skill, SkillVersion
    from app.services.skills.tool_source import SkillScriptRunnerToolSource, SkillToolSource
    from app.services.tools.builtin.ask_user import AskUserToolSource
    from app.services.tools.builtin.code_execution import CodeExecutionToolSource
    from app.services.tools.builtin.session_files import SessionFileToolSource
    from app.services.tools.builtin.task_list import TaskListToolSource
    from app.services.tools.builtin.workspace import WorkspaceToolSource
    from app.services.orchestration.lineage import read_delivery_tool
    from app.services.orchestration.supervisor import delegation_tool

    assert not hasattr(ask_user_mod, "ASK_USER_PROMPT_FRAGMENT")
    assert not hasattr(task_list_mod, "TASK_LIST_PROMPT_FRAGMENT")
    assert not hasattr(code_execution_mod, "CODE_EXECUTION_PROMPT_FRAGMENT")
    assert not hasattr(session_files_mod, "session_files_prompt_fragment")
    assert not hasattr(tool_search_mod, "TOOL_SEARCH_PROMPT_FRAGMENT")
    assert tool_search_mod.TOOL_SEARCH_SPEC.prompt_fragment is None

    async def exercise() -> None:
        async with environment(tmp_path) as (sessions, _, _):
            async with sessions.begin() as db:
                skill_mounted = Skill(
                    id=101,
                    owner_id=1,
                    name="demo-skill-mounted",
                    description="已挂载测试技能",
                    visibility="private",
                    enabled=True,
                    current_version=1,
                    status=1,
                    is_deleted=0,
                )
                skill_extra = Skill(
                    id=102,
                    owner_id=1,
                    name="demo-skill-extra",
                    description="未挂载测试技能",
                    visibility="private",
                    enabled=True,
                    current_version=1,
                    status=1,
                    is_deleted=0,
                )
                db.add_all([skill_mounted, skill_extra])
                await db.flush()
                db.add_all(
                    [
                        SkillVersion(
                            skill_id=101,
                            version=1,
                            content_hash="a" * 64,
                            package_artifact_id="art-101",
                            manifest=[{"path": "SKILL.md", "is_text": True}, {"path": "scripts/run.py", "is_text": True}],
                            has_scripts=True,
                            file_count=2,
                            total_bytes=64,
                            status=1,
                            is_deleted=0,
                        ),
                        SkillVersion(
                            skill_id=102,
                            version=1,
                            content_hash="b" * 64,
                            package_artifact_id="art-102",
                            manifest=[{"path": "SKILL.md", "is_text": True}],
                            has_scripts=False,
                            file_count=1,
                            total_bytes=48,
                            status=1,
                            is_deleted=0,
                        ),
                    ]
                )
                run = AgentRun(
                    id="ssot-check-run",
                    owner_id=1,
                    session_id="session",
                    agent_id=1,
                    agent_config_version=1,
                    thread_id="checkpoint-thread",
                    model_id=1,
                    agent_builtin_capabilities=[BuiltinCapability.CODE_EXECUTION.value],
                    state=RunState.RUNNING,
                    lease_token="lease-ssot",
                )
                db.add(run)
                await db.flush()
                db.add(RunSkill(run_id=run.id, skill_id=101, skill_version=1))

            async with sessions() as db:
                model = await db.get(ModelCatalog, 1)
                run_obj = await db.get(AgentRun, "ssot-check-run")
                src_ctx = ToolSourceContext(sessions=sessions, model=model)
                specs: list[ToolSpec] = []
                for source in (
                    SessionFileToolSource(),
                    WorkspaceToolSource(),
                    CodeExecutionToolSource(),
                    SkillToolSource(),
                    SkillScriptRunnerToolSource(),
                    TaskListToolSource(),
                    AskUserToolSource(),
                ):
                    specs.extend(await source.specs(db, run_obj, context=src_ctx))

            from app.services.sandbox.sessions import SandboxSessionManager

            assert all(spec.prompt_fragment is None for spec in specs if spec.name != "load_skill")
            load_skill_spec = next(spec for spec in specs if spec.name == "load_skill")
            assert load_skill_spec.prompt_fragment and "<available_skills>" in load_skill_spec.prompt_fragment
            sandbox_manager = SandboxSessionManager()
            tool_ctx = ToolContext(sessions, "ssot-check-run", 1, "lease-ssot", sandbox_manager=sandbox_manager)
            built_tools: list[BaseTool] = [spec.factory(tool_ctx) for spec in specs]
            built_tools.extend(
                [
                    tool_results_mod.result_reader_tool(tool_ctx),
                    tool_search_mod.make_tool_search(tool_ctx, {}),
                    delegation_tool(tool_ctx, thread_id="ws-thread", turn=1, allowed_agent_ids=frozenset({1}), allow_ad_hoc=True),
                    read_delivery_tool(tool_ctx),
                ]
            )
            by_name = {item.name: item for item in built_tools}
            expected_names = {
                "list_session_files",
                "read_session_file",
                "publish_workspace_file",
                "delete_session_file",
                "write_workspace_file",
                "edit_workspace_file",
                "read_workspace_file",
                "glob_workspace_files",
                "grep_workspace_files",
                "delete_workspace_file",
                "move_workspace_file",
                "execute_python",
                "execute_bash",
                "update_task_list",
                "ask_user",
                "read_tool_result",
                "tool_search",
                "search_skills",
                "load_skill",
                "run_skill_script",
                "delegate_to_agent",
                "read_delivery",
            }
            assert set(by_name) == expected_names
            for name, item in sorted(by_name.items()):
                assert len((item.description or "").strip()) >= 60, f"{name} description too short: {item.description!r}"
                schema = convert_to_openai_tool(item)["function"]["parameters"]
                for prop_name, prop_schema in (schema.get("properties") or {}).items():
                    desc = str(prop_schema.get("description") or "").strip()
                    assert desc, f"{name}.{prop_name} missing parameter description"

    asyncio.run(exercise())


def test_dynamic_catalog_and_reserved_names_derive_from_registered_sources() -> None:
    import app.services.tools.registry as registry_mod
    from app.services.tools.registry import (
        LEGACY_RESERVED_TOOL_NAMES,
        ToolCatalogEntry,
        list_builtin_tools,
        reserved_tool_names,
    )

    root = REPO_ROOT
    assert not hasattr(registry_mod, "BUILTIN_TOOL_CATALOG")
    assert not (root / "app/services/tools/definitions.py").exists()
    assert not (root / "app/services/tools/failures.py").exists()
    base_names = {item["model_name"] for item in list_builtin_tools()}
    assert {
        "list_session_files",
        "read_session_file",
        "publish_workspace_file",
        "delete_session_file",
        "write_workspace_file",
        "edit_workspace_file",
        "read_workspace_file",
        "glob_workspace_files",
        "grep_workspace_files",
        "delete_workspace_file",
        "move_workspace_file",
        "read_tool_result",
        "tool_search",
        "update_task_list",
        "ask_user",
        "search_skills",
        "load_skill",
        "run_skill_script",
        "read_delivery",
        "delegate_to_agent",
        "execute_python",
        "execute_bash",
    } <= base_names
    assert len(base_names) == 22
    assert LEGACY_RESERVED_TOOL_NAMES <= reserved_tool_names()
    assert base_names <= reserved_tool_names()

    class PluginCatalogSource:
        catalog_entries = (
            ToolCatalogEntry(
                model_name="dynamic_plugin_tool",
                display_name="动态插件工具",
                description="动态注册的插件工具",
                tier="capability",
                capability_key="plugin_cap",
                prompt_group="sandbox",
            ),
        )

        async def specs(self, _db, _run, *, context: ToolSourceContext) -> tuple[ToolSpec, ...]:
            return ()

    register_tool_source("dynamic_plugin_catalog_test", PluginCatalogSource())
    try:
        updated_catalog = {item["model_name"]: item for item in list_builtin_tools()}
        assert "dynamic_plugin_tool" in updated_catalog
        assert updated_catalog["dynamic_plugin_tool"]["display_name"] == "动态插件工具"
        assert updated_catalog["dynamic_plugin_tool"]["tier"] == "capability"
        assert updated_catalog["dynamic_plugin_tool"]["capability_key"] == "plugin_cap"
        assert "dynamic_plugin_tool" in reserved_tool_names()
    finally:
        unregister_tool_source("dynamic_plugin_catalog_test")

    after_unregister = {item["model_name"] for item in list_builtin_tools()}
    assert "dynamic_plugin_tool" not in after_unregister
    assert "dynamic_plugin_tool" not in reserved_tool_names()


def test_zero_display_name_drift_and_slot_policy_across_all_sources(tmp_path: Path) -> None:
    from app.core.enums.tool import BuiltinCapability
    from app.core.enums.orchestration import OrchestrationCoordination
    from app.models.orchestration import OrchestrationThread, OrchestrationTurn
    from app.models.provider import ModelCatalog
    from app.models.run import AgentRun
    from app.models.skill import RunSkill, Skill, SkillVersion
    from app.services.orchestration.supervisor import OrchestrationDelegationToolSource, OrchestrationDeliveryToolSource
    from app.services.skills.tool_source import SkillScriptRunnerToolSource, SkillToolSource
    from app.services.tools.builtin.ask_user import AskUserToolSource
    from app.services.tools.builtin.code_execution import CodeExecutionToolSource
    from app.services.tools.builtin.session_files import SessionFileToolSource
    from app.services.tools.builtin.task_list import TaskListToolSource
    from app.services.tools.builtin.workspace import WorkspaceToolSource
    from app.services.tools.builtin.tool_results import ToolResultReaderSource
    from app.services.tools.registry import list_builtin_tools
    from app.services.tools.tool_search import TOOL_SEARCH_SPEC

    async def exercise() -> None:
        async with environment(tmp_path) as (sessions, _, _):
            async with sessions.begin() as db:
                db.add_all(
                    [
                        Skill(
                            id=201,
                            owner_id=1,
                            name="drift-skill",
                            description="d",
                            visibility="private",
                            enabled=True,
                            current_version=1,
                            status=1,
                            is_deleted=0,
                        ),
                        Skill(
                            id=202,
                            owner_id=1,
                            name="drift-extra",
                            description="e",
                            visibility="private",
                            enabled=True,
                            current_version=1,
                            status=1,
                            is_deleted=0,
                        ),
                    ]
                )
                await db.flush()
                db.add_all(
                    [
                        SkillVersion(
                            skill_id=201,
                            version=1,
                            content_hash="c" * 64,
                            package_artifact_id="art-201",
                            manifest=[{"path": "SKILL.md", "is_text": True}, {"path": "scripts/check.py", "is_text": True}],
                            has_scripts=True,
                            file_count=2,
                            total_bytes=64,
                            status=1,
                            is_deleted=0,
                        ),
                        SkillVersion(
                            skill_id=202,
                            version=1,
                            content_hash="d" * 64,
                            package_artifact_id="art-202",
                            manifest=[{"path": "SKILL.md", "is_text": True}],
                            has_scripts=False,
                            file_count=1,
                            total_bytes=48,
                            status=1,
                            is_deleted=0,
                        ),
                    ]
                )
                run = AgentRun(
                    id="drift-run",
                    owner_id=1,
                    session_id="session",
                    agent_id=1,
                    agent_config_version=1,
                    thread_id="checkpoint-thread",
                    model_id=1,
                    agent_builtin_capabilities=[BuiltinCapability.CODE_EXECUTION.value],
                    predecessor_run_id="prev-run",
                    state=RunState.RUNNING,
                    lease_token="lease-drift",
                )
                lead_run = AgentRun(
                    id="lead-run",
                    owner_id=1,
                    session_id=None,
                    orchestration_thread_id="ws-thread",
                    turn_seq=1,
                    agent_id=None,
                    agent_config_version=1,
                    thread_id="ws-thread",
                    model_id=1,
                    state=RunState.RUNNING,
                    lease_token="lease-lead",
                )
                db.add_all([OrchestrationThread(id="ws-thread", owner_id=1, title="drift"), run, lead_run])
                await db.flush()
                db.add(RunSkill(run_id=run.id, skill_id=201, skill_version=1))
                db.add(
                    OrchestrationTurn(
                        thread_id="ws-thread",
                        turn=1,
                        request_id="req-drift-1",
                        fingerprint="f" * 64,
                        mode="orchestrate",
                        message="drift check",
                        coordination=OrchestrationCoordination.PENDING,
                        lead_run_id=lead_run.id,
                        routing={"allowed_agent_ids": [1]},
                    )
                )

            async with sessions() as db:
                model = await db.get(ModelCatalog, 1)
                run_obj = await db.get(AgentRun, "drift-run")
                lead_obj = await db.get(AgentRun, "lead-run")
                src_ctx = ToolSourceContext(sessions=sessions, model=model)
                specs: list[ToolSpec] = [TOOL_SEARCH_SPEC]
                for source in (
                    SessionFileToolSource(),
                    WorkspaceToolSource(),
                    OrchestrationDeliveryToolSource(),
                    CodeExecutionToolSource(),
                    SkillToolSource(),
                    SkillScriptRunnerToolSource(),
                    TaskListToolSource(),
                    AskUserToolSource(),
                    ToolResultReaderSource(),
                ):
                    specs.extend(await source.specs(db, run_obj, context=src_ctx))
                specs.extend(await OrchestrationDelegationToolSource().specs(db, lead_obj, context=src_ctx))

            catalog_by_name = {item["model_name"]: item for item in list_builtin_tools()}
            spec_by_name = {spec.name: spec for spec in specs}
            assert set(catalog_by_name) == set(spec_by_name)
            for name, entry in catalog_by_name.items():
                assert spec_by_name[name].display_name == entry["display_name"], f"display_name drift on {name}"

            lightweight = {
                "list_session_files",
                "read_session_file",
                "publish_workspace_file",
                "delete_session_file",
                "write_workspace_file",
                "edit_workspace_file",
                "read_workspace_file",
                "glob_workspace_files",
                "grep_workspace_files",
                "delete_workspace_file",
                "move_workspace_file",
                "read_tool_result",
                "read_delivery",
                "delegate_to_agent",
                "update_task_list",
                "ask_user",
                "tool_search",
                "search_skills",
                "load_skill",
            }
            heavy = {"execute_python", "execute_bash", "run_skill_script"}
            for name in lightweight:
                assert spec_by_name[name].uses_execution_slot is False, f"{name} must not acquire execution slot"
            for name in heavy:
                assert spec_by_name[name].uses_execution_slot is True, f"{name} must acquire execution slot"

            from app.core.settings import AppSettings, CodeSandboxSettings

            custom_settings = AppSettings(code_sandbox=CodeSandboxSettings(timeout_seconds=37))
            for code_tool in ("execute_python", "execute_bash"):
                assert spec_by_name[code_tool].timeout_cap is not None
                assert spec_by_name[code_tool].timeout_cap(custom_settings) == 37

    asyncio.run(exercise())


def test_lightweight_tools_skip_execution_gate_lock_and_support_multimodal_list(tmp_path: Path) -> None:
    from langchain_core.messages import ToolMessage
    from sqlalchemy import event
    from app.core.enums.model import ModelCapability
    from app.core.settings import AppSettings
    from app.models.provider import ModelCatalog
    from app.services.runs.lifecycle import claim_run, create_run
    from app.services.tools.call_runner import execute_governed_tool_call

    async def exercise() -> None:
        async with environment(tmp_path) as (sessions, _, _):
            async with sessions.begin() as db:
                model = await db.get(ModelCatalog, 1)
                model.verified_capabilities = [ModelCapability.TEXT.value, ModelCapability.TOOLS.value, ModelCapability.VISION.value]
                run = await create_run(
                    db,
                    1,
                    input_text="测试锁与多模态",
                    session_id="session",
                    agent_id=1,
                    agent_config_version=1,
                    agent_system_prompt="",
                    agent_temperature=0.1,
                    agent_max_output_tokens=None,
                    thread_id="checkpoint-thread",
                    model_id=1,
                )
                claimed = await claim_run(db, run.id)

            seen_contexts: list[ToolContext] = []

            def build_light_tool(ctx: ToolContext) -> BaseTool:
                seen_contexts.append(ctx)

                class _MultiModalTool:
                    name = "light_vision_probe"
                    metadata = {}

                    async def ainvoke(self, payload, config=None):
                        del payload, config
                        return [
                            {"type": "text", "text": '{"vision": true}'},
                            {"type": "image_url", "image_url": {"url": "data:image/png;base64,AA=="}},
                        ]

                return _MultiModalTool()

            def build_heavy_tool(_ctx: ToolContext) -> BaseTool:
                async def run_heavy() -> str:
                    return "heavy-ok"

                return StructuredTool.from_function(coroutine=run_heavy, name="heavy_compute_probe", description="heavy")

            light_spec = ToolSpec(
                name="light_vision_probe",
                factory=build_light_tool,
                enabled=lambda current: current.id == claimed.id,
                requires_approval=False,
                effect=ToolEffect.READ,
                recovery=RecoveryPolicy.SAFE,
                uses_execution_slot=False,
            )
            heavy_spec = ToolSpec(
                name="heavy_compute_probe",
                factory=build_heavy_tool,
                enabled=lambda current: current.id == claimed.id,
                requires_approval=False,
                effect=ToolEffect.READ,
                recovery=RecoveryPolicy.SAFE,
                uses_execution_slot=True,
            )

            registry = ToolRegistry()
            registry.register(light_spec)
            registry.register(heavy_spec)
            async with sessions() as db:
                resolved_tools, _ = await registry.resolve(db, claimed, sessions)
            assert len(seen_contexts) == 1 and seen_contexts[0].supports_vision is True

            tools_by_name = {item.name: item for item in resolved_tools}
            tool_specs = {"light_vision_probe": light_spec, "heavy_compute_probe": heavy_spec}
            allowed_names = frozenset(tool_specs)
            semaphore = asyncio.Semaphore(2)
            settings = AppSettings()

            sql_log: list[str] = []

            def _capture(_conn, _cursor, statement, _parameters, _context, _executemany):
                sql_log.append(statement)

            sync_engine = sessions.kw["bind"].sync_engine
            event.listen(sync_engine, "before_cursor_execute", _capture)
            try:
                msg_light = await execute_governed_tool_call(
                    sessions=sessions,
                    run_id=claimed.id,
                    owner_id=claimed.owner_id,
                    lease_token=claimed.lease_token,
                    settings=settings,
                    state={},
                    call={"name": "light_vision_probe", "id": "c-light", "args": {}},
                    tools_by_name=tools_by_name,
                    tool_specs=tool_specs,
                    allowed_names=allowed_names,
                    deferred_tools={},
                    managed_tool_names=frozenset(),
                    active_skill_allowed=None,
                    session_allowed_names=frozenset(),
                    approved_call_ids=set(),
                    tool_call_semaphore=semaphore,
                    tool_timeout_seconds=10,
                    batch_size=1,
                    action_batch_size=1,
                    control_plane=False,
                )
                assert isinstance(msg_light, ToolMessage)
                assert isinstance(msg_light.content, list)
                assert msg_light.content[1]["type"] == "image_url"
                assert not any("yp_tool_execution_gate" in sql or "yp_tool_execution_lease" in sql for sql in sql_log)

                sql_log.clear()
                msg_heavy = await execute_governed_tool_call(
                    sessions=sessions,
                    run_id=claimed.id,
                    owner_id=claimed.owner_id,
                    lease_token=claimed.lease_token,
                    settings=settings,
                    state={},
                    call={"name": "heavy_compute_probe", "id": "c-heavy", "args": {}},
                    tools_by_name=tools_by_name,
                    tool_specs=tool_specs,
                    allowed_names=allowed_names,
                    deferred_tools={},
                    managed_tool_names=frozenset(),
                    active_skill_allowed=None,
                    session_allowed_names=frozenset(),
                    approved_call_ids=set(),
                    tool_call_semaphore=semaphore,
                    tool_timeout_seconds=10,
                    batch_size=1,
                    action_batch_size=1,
                    control_plane=False,
                )
                assert isinstance(msg_heavy, ToolMessage) and msg_heavy.content == "heavy-ok"
                assert any("yp_tool_execution_gate" in sql for sql in sql_log)
            finally:
                event.remove(sync_engine, "before_cursor_execute", _capture)

    asyncio.run(exercise())


# ── test_tool_display_names ──

def test_tool_display_name_accepts_human_readable_names() -> None:
    body = ToolCreateIn.model_validate(
        {
            "display_name": "  天气查询 Weather Tool  ",
            "description": "获取天气",
            "kind": "script",
            "input_schema": {"type": "object"},
            "script_language": "python",
            "source_code": "print('{}')",
        }
    )
    assert body.display_name == "天气查询 Weather Tool"
    assert body.name is None
    update = ToolUpdateIn.model_validate(
        {
            "display_name": "新的显示名称",
            "expected_version": 1,
        }
    )
    assert update.display_name == "新的显示名称"


@pytest.mark.parametrize("name", ["   ", "a\nb", "a\tb", "a" * 129])
def test_tool_display_name_rejects_empty_control_and_oversized_names(name: str) -> None:
    with pytest.raises(ValidationError):
        ToolCreateIn(display_name=name, kind="script", description="测试")
    with pytest.raises(ValidationError):
        ToolUpdateIn(display_name=name, expected_version=1)


def test_tool_display_name_api_and_stable_model_identity(tmp_path) -> None:
    async def exercise() -> None:
        engine = create_async_engine(f"sqlite+aiosqlite:///{tmp_path / 'names.db'}")
        sessions = async_sessionmaker(engine, expire_on_commit=False)
        actor = Admin(id=1, username="name-owner", password="unused", role="user")

        async def session_override():
            async with sessions() as db:
                yield db

        app.dependency_overrides[get_current_admin] = lambda: actor
        app.dependency_overrides[get_db_session] = session_override
        try:
            async with engine.begin() as connection:
                await connection.run_sync(Base.metadata.create_all)
            async with sessions.begin() as db:
                db.add(actor)
            async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://test") as client:
                draft = {
                    "display_name": "  天气查询 Weather Tool  ",
                    "description": "获取天气",
                    "kind": "script",
                    "input_schema": {"type": "object"},
                    "script_language": "python",
                    "source_code": "print('{}')",
                }
                response = await client.post("/api/v1/tools", json=draft)
                assert response.status_code == 201, response.text
                created = response.json()["data"]
                assert created["display_name"] == "天气查询 Weather Tool"
                assert re.fullmatch(r"[a-z][a-z0-9_]*", created["name"])
                assert re.fullmatch(r"[a-zA-Z0-9_-]{1,64}", created["model_name"])
                assert created["name"] != created["display_name"]
                assert (await client.post("/api/v1/tools", json=draft)).status_code == 409

                duplicate = await client.post(
                    "/api/v1/tools",
                    json={**draft, "display_name": "另一个显示名称"},
                )
                assert duplicate.status_code == 201
                assert duplicate.json()["data"]["model_name"] != created["model_name"]

                updated = await client.put(
                    f"/api/v1/tools/{created['id']}",
                    json={"expected_version": 1, "display_name": "天气查询 新版 V2"},
                )
                assert updated.status_code == 200, updated.text
                data = updated.json()["data"]
                assert data["display_name"] == "天气查询 新版 V2"
                for key in ("name", "model_name", "content_hash"):
                    assert data[key] == created[key]
                assert data["current_version"] == 2

                conflict_id = duplicate.json()["data"]["id"]
                conflict = await client.put(
                    f"/api/v1/tools/{conflict_id}",
                    json={"expected_version": 1, "display_name": data["display_name"]},
                )
                assert conflict.status_code == 409, conflict.text
                preserved = (await client.get(f"/api/v1/tools/{conflict_id}")).json()["data"]
                assert preserved["current_version"] == 1
                assert preserved["display_name"] == "另一个显示名称"

                legacy = await client.post(
                    "/api/v1/tools",
                    json={
                        "name": "legacy_script",
                        "kind": "script",
                        "description": "旧客户端脚本",
                        "input_schema": {"type": "object"},
                        "script_language": "python",
                        "source_code": "print('{}')",
                    },
                )
                assert legacy.status_code == 201, legacy.text
                assert legacy.json()["data"]["display_name"] == "legacy_script"
                assert legacy.json()["data"]["model_name"].endswith("_legacy_script")

                assert (await client.delete(f"/api/v1/tools/{conflict_id}")).status_code == 200
                recreated = await client.post(
                    "/api/v1/tools",
                    json={**draft, "display_name": "另一个显示名称"},
                )
                assert recreated.status_code == 201, recreated.text
                assert recreated.json()["data"]["id"] != conflict_id

            async with sessions() as db:
                tool = await db.get(UserTool, created["id"])
                versions = (await db.scalars(select(UserToolVersion).where(UserToolVersion.tool_id == tool.id))).all()
                assert len(versions) == 2
                assert {version.content_hash for version in versions} == {created["content_hash"]}
        finally:
            app.dependency_overrides.clear()
            await engine.dispose()

    asyncio.run(exercise())


# ── test_tool_reuse_probe ──

def test_pilot_probe_and_result_cache_removed() -> None:
    root = REPO_ROOT
    assert not (root / "app/services/script_result_cache.py").exists()
    assert not (root / "app/services/tool_reuse_probe.py").exists()
    assert not (root / "app/services/tools/result_cache.py").exists()
    assert not (root / "scripts/report_tool_reuse.py").exists()
    config = get_config()
    assert not hasattr(config, "TOOL_RESULT_CACHE_ENABLED")
    assert not hasattr(config, "TOOL_RESULT_CACHE_KEY")
    assert not hasattr(config, "TOOL_RESULT_CACHE_TTL_SECONDS")
    assert not hasattr(config, "TOOL_REUSE_PROBE_TARGET")
    assert not hasattr(config, "TOOL_REUSE_PROBE_HMAC_KEY")
    assert not hasattr(config, "TOOL_RESULT_CACHE_TARGET")
    assert "cache_policy" not in ToolSpec.__dataclass_fields__
    assert "__all__" not in vars(assembly_module)


def test_middleware_executes_single_auth_and_emits_unified_metrics(tmp_path: Path) -> None:
    async def exercise() -> None:
        mw_settings = AppSettings()
        engine = create_async_engine(f"sqlite+aiosqlite:///{tmp_path / 'mw.db'}")
        sessions = async_sessionmaker(engine, expire_on_commit=False)
        metric_logs: list[str] = []
        sink = logger.add(
            metric_logs.append,
            filter=lambda record: record["name"] == "app.services.tools.execution" and "tool_execution_metric" in record["message"],
        )
        auth_calls = 0
        handler_calls = 0
        try:
            async with engine.begin() as connection:
                await connection.run_sync(Base.metadata.create_all)
            async with sessions.begin() as db:
                db.add_all(
                    [
                        Admin(id=1, username="owner", password="x", role="user", update_time=shanghai_now()),
                        AgentConfig(id=1, owner_id=1, name="A1", default_model_id=1, version=1),
                        McpConnection(
                            id=1,
                            owner_id=1,
                            name="srv",
                            version=1,
                            config={"transport": "streamable_http", "url": "https://example.com/mcp", "auth_type": "none", "headers": {}},
                            enabled=True,
                            approval_mode="writes",
                            share_credentials=False,
                        ),
                        McpConnectionTool(
                            id=7,
                            connection_id=1,
                            remote_name="lookup",
                            description="read",
                            input_schema={"type": "object"},
                            annotations={"readOnlyHint": True},
                            effect=ToolEffect.READ,
                            enabled=True,
                        ),
                    ]
                )
                run = await create_run(db, 1, agent_id=1, input_text="run", max_tool_calls=10)
                claimed = await claim_run(db, run.id)

            async def authorize_call(*_args, **_kwargs) -> ToolCallAuthResult:
                nonlocal auth_calls
                auth_calls += 1
                return ToolCallAuthResult(
                    call_kind=RunCallKind.MCP,
                    display_name="lookup_snapshot",
                    record_invocation=True,
                    audit_target=InvocationAuditTarget(tool_id=7, tool_version=1),
                    invocation_effect=ToolEffect.READ,
                )

            def build_tool(_ctx: ToolContext):
                return StructuredTool.from_function(func=lambda query="": query, name="user_tool_7_lookup_snapshot", description="d")

            spec = ToolSpec(
                name="user_tool_7_lookup_snapshot",
                factory=build_tool,
                enabled=lambda current: current.id == claimed.id,
                requires_approval=False,
                effect=ToolEffect.READ,
                recovery=RecoveryPolicy.SAFE,
                call_kind=RunCallKind.MCP,
                display_name="lookup_snapshot",
                tool_id=7,
                tool_kind=ToolKind.MCP,
                record_invocation=True,
                policy_verified=True,
                require_active_on_resolve=False,
                authorize_call=authorize_call,
            )

            class _FakeLookupTool:
                name = spec.name

                async def ainvoke(self, payload, config=None):
                    del config
                    nonlocal handler_calls
                    handler_calls += 1
                    return ToolMessage(
                        content=json.dumps({"answer": f"secret-body:{payload['args']['query']}"}),
                        tool_call_id=payload["id"],
                        name=spec.name,
                    )

            tools_by_name = {spec.name: _FakeLookupTool()}
            semaphore = asyncio.Semaphore(2)

            async def invoke_lookup(call_id: str, query: str) -> ToolMessage:
                return await execute_governed_tool_call(
                    sessions=sessions,
                    run_id=claimed.id,
                    owner_id=claimed.owner_id,
                    lease_token=claimed.lease_token,
                    settings=mw_settings,
                    state={"messages": []},
                    call={"name": spec.name, "id": call_id, "args": {"query": query}},
                    tools_by_name=tools_by_name,
                    tool_specs={spec.name: spec},
                    allowed_names=frozenset({spec.name}),
                    deferred_tools={},
                    managed_tool_names=frozenset(),
                    active_skill_allowed=None,
                    session_allowed_names=frozenset(),
                    approved_call_ids=set(),
                    tool_call_semaphore=semaphore,
                    tool_timeout_seconds=10,
                    batch_size=1,
                    action_batch_size=1,
                    control_plane=False,
                )

            first = await invoke_lookup("call-1", "SECRET-QUERY")
            second = await invoke_lookup("call-2", "SECRET-QUERY")

            assert auth_calls == 2
            assert handler_calls == 2
            assert json.loads(first.content) == {"answer": "secret-body:SECRET-QUERY"}
            assert json.loads(second.content) == {"answer": "secret-body:SECRET-QUERY"}

            async with sessions() as db:
                invocations = (await db.scalars(select(ToolInvocation).where(ToolInvocation.run_id == claimed.id))).all()
                assert len(invocations) == 2
                assert all(item.state == ToolInvocationState.COMPLETED for item in invocations)
                completed_events = (
                    await db.scalars(
                        select(AgentRunEvent).where(
                            AgentRunEvent.run_id == claimed.id,
                            AgentRunEvent.event_type == RunEventType.TOOL_COMPLETED,
                        )
                    )
                ).all()
                assert len(completed_events) == 2

            assert len(metric_logs) == 2
            assert all("cache_outcome=" not in line for line in metric_logs)
            assert all("call_kind=mcp" in line and "succeeded=True" in line for line in metric_logs)
            assert all("SECRET-QUERY" not in line and "secret-body" not in line for line in metric_logs)
        finally:
            logger.remove(sink)
            await engine.dispose()

    asyncio.run(exercise())
