# -*- coding: utf-8 -*-
"""验证统一 ToolSource 接口、ToolSpec 元数据分派及单记录复核逻辑。"""

import asyncio
import hashlib
from pathlib import Path
from uuid import NAMESPACE_URL, uuid5

import pytest
from langchain_core.language_models.fake_chat_models import FakeMessagesListChatModel
from langchain_core.messages import AIMessage, HumanMessage, SystemMessage
from langchain_core.outputs import ChatGeneration, ChatResult
from langchain_core.tools import BaseTool, StructuredTool

from app.core.custom_exception import CustomException
from app.core.enums.run import RunCallKind, RunState
from app.core.enums.tool import RecoveryPolicy, ToolEffect, ToolKind
from app.models.tool import RunTool, UserTool, UserToolVersion
from app.services.runtime.executor import execute_text_run
from app.services.runtime.adapter import RuntimeRunConfig
from app.services.tools.registry import (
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
from app.services.runtime.worker_tools import make_worker_tool_resolver
from tests.ag_ui_helpers import submit_agent_run
from tests.test_ag_ui import environment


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
                    tools, interrupt_on = await resolver(db, run)
                    captured_runs.append((tools, run))
                    return tools, interrupt_on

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
