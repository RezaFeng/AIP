from collections.abc import AsyncIterator, Awaitable, Callable, Mapping, Sequence
from typing import Any, Protocol

from langchain_core.language_models.chat_models import BaseChatModel
from langchain_core.messages import AIMessage, BaseMessage
from langchain_core.runnables import RunnableConfig
from langchain_core.tools import BaseTool
from langgraph.graph import END, START, StateGraph
from langgraph.types import Command
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from app.services.runtime.context_budget import PreparedModelInput
from app.services.runtime.context_engine import (
    CONTEXT_OVERHEAD_TOKENS,
    CONVERSATION_SUMMARY_PROMPT,
    MIN_CONTEXT_INPUT_TOKENS,
    HarnessState,
    RuntimeRunConfig,
    build_system_prompt,
    prepare_step_context,
)
from app.services.runtime.tool_pipeline import CONTROL_PLANE_TOOLS, HarnessToolPipeline, latest_tool_calling_message
from app.services.tools.registry import ToolContext, ToolSpec

__all__ = [
    "CONTEXT_OVERHEAD_TOKENS",
    "CONVERSATION_SUMMARY_PROMPT",
    "MIN_CONTEXT_INPUT_TOKENS",
    "HarnessRuntimeAdapter",
    "RuntimeAdapter",
    "RuntimeRunConfig",
    "build_readonly_checkpoint_graph",
    "build_system_prompt",
]


class RuntimeAdapter(Protocol):
    async def state(self) -> Any: ...

    def events(self, invocation: dict | Command) -> AsyncIterator[tuple[str, Any]]: ...


def build_readonly_checkpoint_graph(checkpointer: Any) -> Any:
    def noop_node(_state: HarnessState) -> dict[str, Any]:
        return {}

    graph = StateGraph(HarnessState)
    graph.add_node("model", noop_node)
    graph.add_edge(START, "model")
    graph.add_edge("model", END)
    return graph.compile(checkpointer=checkpointer)


class HarnessRuntimeAdapter:
    def __init__(
        self,
        config: RuntimeRunConfig,
        *,
        model: BaseChatModel,
        tools: Sequence[BaseTool],
        checkpointer: Any,
        sessions: async_sessionmaker[AsyncSession],
        tool_pipeline: HarnessToolPipeline,
        model_caller: Callable[[PreparedModelInput, RunnableConfig], Awaitable[AIMessage]],
        deferred_tools: Mapping[str, BaseTool],
        tool_specs: Mapping[str, ToolSpec],
        allowed_names: frozenset[str],
        skill_files: Mapping[str, str],
        session_allowed_names: set[str],
        mcp_settings: Any,
        memory_context: ToolContext | None = None,
        summarizer: Callable[[list[BaseMessage]], Awaitable[str]] | None = None,
        budget_observer: Callable[[dict], Awaitable[None]] | None = None,
    ) -> None:
        run_config = config
        self.config = run_config.graph_config()
        if run_config.context_window is not None:
            model.profile = {**(model.profile or {}), "max_input_tokens": run_config.context_window}
        all_tools = list(tools)

        async def model_node(state: HarnessState, config: RunnableConfig) -> dict[str, Any]:
            prepared, removals, updated_summary = await prepare_step_context(
                state,
                config=run_config,
                sessions=sessions,
                run_id=run_config.run_id,
                all_tools=all_tools,
                deferred_tools=deferred_tools,
                tool_specs=tool_specs,
                allowed_names=allowed_names,
                skill_files=skill_files,
                session_allowed_names=session_allowed_names,
                mcp_settings=mcp_settings,
                memory_context=memory_context,
                summarizer=summarizer,
                budget_observer=budget_observer,
            )
            ai_message = await model_caller(prepared, config)
            updates: dict[str, Any] = {"messages": [*removals, ai_message]}
            if updated_summary is not None:
                updates["summary"] = updated_summary
            return updates

        def route_after_model(state: HarnessState) -> str:
            messages = state.get("messages", [])
            if not messages:
                return END
            last = messages[-1]
            if not isinstance(last, AIMessage) or not last.tool_calls:
                return END
            if any(call["name"] in CONTROL_PLANE_TOOLS for call in last.tool_calls):
                return "control"
            return "action"

        def route_after_control(state: HarnessState) -> str:
            ai_msg = latest_tool_calling_message(state.get("messages", []))
            if ai_msg is None:
                return "model"
            if any(call["name"] not in CONTROL_PLANE_TOOLS for call in ai_msg.tool_calls):
                return "action"
            return "model"

        graph = StateGraph(HarnessState)
        graph.add_node("model", model_node)
        graph.add_node("control", tool_pipeline.execute_control_calls)
        graph.add_node("action", tool_pipeline.execute_action_calls)
        graph.add_edge(START, "model")
        graph.add_conditional_edges("model", route_after_model, {"control": "control", "action": "action", END: END})
        graph.add_conditional_edges("control", route_after_control, {"action": "action", "model": "model"})
        graph.add_edge("action", "model")
        self.agent = graph.compile(checkpointer=checkpointer)

    async def state(self) -> Any:
        return await self.agent.aget_state(self.config)

    async def update_messages(
        self,
        messages: Sequence[BaseMessage],
        *,
        as_node: str = "model",
        heal_tag: str | None = None,
    ) -> str | None:
        base_meta = dict(self.config.get("metadata") or {})
        current_rid = str(base_meta.get("run_id") or "")
        base_meta["run_id"] = heal_tag or f"heal:{current_rid}"
        heal_config: RunnableConfig = {**self.config, "metadata": base_meta}
        updated_cfg = await self.agent.aupdate_state(heal_config, {"messages": list(messages)}, as_node=as_node)
        return updated_cfg.get("configurable", {}).get("checkpoint_id")

    async def rewind_to_empty_start(self) -> bool:
        history = self.agent.aget_state_history(self.config, filter={"source": "input"})
        async for snapshot in history:
            if snapshot.parent_config is not None or snapshot.values.get("messages"):
                continue
            self.config["configurable"]["checkpoint_id"] = snapshot.config["configurable"]["checkpoint_id"]
            return True
        return False

    async def events(self, invocation: dict | Command) -> AsyncIterator[tuple[str, Any]]:
        async for event in self.agent.astream(invocation, self.config, stream_mode=["messages", "updates"]):
            yield event
