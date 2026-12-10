# -*- coding: utf-8 -*-
"""跨测试复用的脚本化假模型与单轮会话辅助函数。"""

from typing import Any, ClassVar

from langchain_core.language_models.fake_chat_models import FakeMessagesListChatModel
from langchain_core.messages import AIMessage

from app.models.provider import ModelCatalog, ModelEndpoint, ProviderConnection
from app.services.harness.engine import execute_text_run
from tests.support.ag_ui import submit_agent_run


def seed_model_with_endpoint(
    db,
    *,
    model_id: int = 1,
    provider_id: int = 1,
    provider_name: str = "test-provider",
    external_id: str = "test-model",
    display_name: str = "测试模型",
    capabilities: list[str] | tuple[str, ...] = ("text", "tools"),
    verified_capabilities: list[str] | tuple[str, ...] = ("text", "tools"),
    context_window: int | None = 32768,
    creator_id: int = 1,
    add_provider: bool = True,
) -> tuple[ModelCatalog, ModelEndpoint]:
    """在测试库中快速写入 ProviderConnection + ModelCatalog + ModelEndpoint 三元组。"""
    if add_provider:
        db.add(
            ProviderConnection(
                id=provider_id,
                name=provider_name,
                name_key=provider_name.lower(),
                kind="ollama",
                base_url="http://127.0.0.1:11434/v1",
                creator_id=creator_id,
                status=1,
                is_deleted=0,
            )
        )
    model = ModelCatalog(
        id=model_id,
        display_name=display_name,
        capabilities=list(capabilities),
        verified_capabilities=list(verified_capabilities),
        context_window=context_window,
        creator_id=creator_id,
        status=1,
        is_deleted=0,
    )
    endpoint = ModelEndpoint(
        model_id=model_id,
        provider_id=provider_id,
        external_id=external_id,
        weight=100,
        priority=0,
        enabled=True,
        status=1,
        is_deleted=0,
    )
    db.add(model)
    db.add(endpoint)
    return model, endpoint


class ScriptedChatModel(FakeMessagesListChatModel):
    """允许 Harness 运行时绑定工具的轻量脚本化模型。"""

    def bind_tools(self, tools, *, tool_choice=None, **kwargs):
        return self


class ResilientScriptedChatModel(FakeMessagesListChatModel):
    """记录输入消息并可按调用序号注入故障的脚本化模型。"""

    seen_messages: list[list[Any]] = []
    fail_on_call: int | None = None

    def bind_tools(self, tools, *, tool_choice=None, **kwargs):
        return self

    def _generate(self, messages, stop=None, run_manager=None, **kwargs):
        self.seen_messages.append(list(messages))
        if self.fail_on_call is not None and len(self.seen_messages) == self.fail_on_call:
            raise RuntimeError("upstream stream dropped")
        return super()._generate(messages, stop=stop, run_manager=run_manager, **kwargs)


class SessionModel(FakeMessagesListChatModel):
    """支持 Agent 工具绑定接口并记录消息输入的会话假模型。"""

    seen_inputs: ClassVar[list[str]] = []
    seen_tool_results: ClassVar[list[str]] = []

    def bind_tools(self, tools, *, tool_choice=None, **kwargs):
        return self

    async def _agenerate(self, messages, stop=None, run_manager=None, **kwargs):
        self.seen_inputs.extend(str(message.content) for message in messages if message.type == "human")
        self.seen_tool_results.extend(str(message.content) for message in messages if message.type == "tool")
        return await super()._agenerate(messages, stop=stop, run_manager=run_manager, **kwargs)


class FailingSessionModel(SessionModel):
    """模拟模型在写入输入检查点后抛出上游不可用异常。"""

    async def _agenerate(self, messages, stop=None, run_manager=None, **kwargs):
        raise RuntimeError("model unavailable")


async def complete_turn(client, headers, sessions, checkpoint, path, text, model=None, **options) -> str:
    response = await submit_agent_run(client, path, headers=headers, json=dict(input_text=text))
    assert response.status_code == 201
    run_id = response.json()["id"]
    run = await execute_text_run(
        sessions,
        run_id,
        model or ScriptedChatModel(responses=[AIMessage(content="收到。")]),
        checkpoint,
        **options,
    )
    assert run.state == "completed", run.failure_code
    return run_id
