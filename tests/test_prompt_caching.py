# -*- coding: utf-8 -*-

"""静态系统提示前缀稳定性、动态知识目录隔离与缓存断点预算统计回归测试。"""

import asyncio
from pathlib import Path

from langchain_core.language_models.fake_chat_models import FakeMessagesListChatModel
from langchain_core.messages import AIMessage, HumanMessage, SystemMessage
from langchain_core.outputs import ChatGeneration, ChatResult
from langchain_core.tools import tool
from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine

from app.core.enums.run import RunCallKind, RunState
from app.core.enums.tool import RecoveryPolicy, ToolEffect
from app.core.enums.knowledge import KnowledgeAnswerMode
from app.models.auth import Admin
from app.models.base import Base
from app.services.runtime.context_budget import estimate_context_budget
from app.services.runtime.executor import execute_text_run
from app.services.runtime.manager import create_run
from app.services.runtime.adapter import RuntimeRunConfig, build_system_prompt
from app.services.tools.registry import ToolSpec, attach_tool_spec


class _RecordingModel(FakeMessagesListChatModel):
    """记录每次请求模型时收到的完整消息列表。"""

    def __init__(self, sink: list) -> None:
        super().__init__(responses=[])
        self._sink = sink

    def bind_tools(self, tools, **kwargs):
        return self

    def _generate(self, messages, stop=None, run_manager=None, **kwargs):
        self._sink.append(list(messages))
        return ChatResult(generations=[ChatGeneration(message=AIMessage(content="ok"))])


def test_build_system_prompt_keeps_static_prefix_invariant_across_knowledge_and_tool_order() -> None:
    """knowledge_scope 变化和工具注册顺序差异不得破坏系统提示的静态前缀字节一致性。"""
    base = RuntimeRunConfig(
        run_id="r1",
        owner_id=1,
        thread_id="t1",
        model_id=1,
        tool_names=("a", "b"),
        system_prompt="你是企业财务助手。",
        model_name="Model A",
        model_external_id="claude-sonnet",
        knowledge_mode=KnowledgeAnswerMode.AUTO,
        knowledge_scope='[{"name":"财务手册","examples":["v1.pdf"]}]',
        tool_prompt_fragments=("规则B。", "规则A。"),
        has_knowledge_tool=True,
    )
    changed_scope_and_order = RuntimeRunConfig(
        run_id="r2",
        owner_id=1,
        thread_id="t1",
        model_id=1,
        tool_names=("b", "a"),
        system_prompt="你是企业财务助手。",
        model_name="Model A",
        model_external_id="claude-sonnet",
        knowledge_mode=KnowledgeAnswerMode.AUTO,
        knowledge_scope='[{"name":"新增合同库","examples":["合同v2.docx"]}]',
        tool_prompt_fragments=("规则A。", "规则B。"),
        has_knowledge_tool=True,
    )
    prompt_a = build_system_prompt(base)
    prompt_b = build_system_prompt(changed_scope_and_order)
    assert prompt_a == prompt_b
    assert "财务手册" not in prompt_a
    assert "新增合同库" not in prompt_a
    assert prompt_a.find("知识回答规则") < prompt_a.find("当前模型接入配置")
    assert prompt_a.find("规则A。规则B。") < prompt_a.find("当前模型接入配置")


def test_dynamic_knowledge_scope_enters_untrusted_context_message_not_system_prompt(tmp_path: Path, monkeypatch) -> None:
    """授权知识库目录仅在首轮上下文作为不可信文档传入，保持系统提示与静态规则分离。"""
    sample_scope = '[{"knowledge_base_id":1,"name":"财务制度库","searchable":true,"document_name_examples":["报销规范.pdf"]}]'
    monkeypatch.setattr("app.services.runtime.run_preparation.load_knowledge_scope", lambda *_a, **_k: asyncio.sleep(0, result=sample_scope))

    async def exercise() -> None:
        engine = create_async_engine(f"sqlite+aiosqlite:///{tmp_path / 'caching.db'}")
        sessions = async_sessionmaker(engine, expire_on_commit=False)
        try:
            async with engine.begin() as conn:
                await conn.run_sync(Base.metadata.create_all)
            async with sessions.begin() as db:
                db.add(Admin(id=1, username="u", password="unused"))
                run = await create_run(db, 1, input_text="报销流程怎么走")

            @tool
            async def search_knowledge_base(query: str) -> str:
                """检索知识库内容。"""
                return query

            async def resolve_tools(_db, _run):
                spec = ToolSpec(
                    name="search_knowledge_base",
                    factory=lambda _ctx: search_knowledge_base,
                    enabled=lambda _r: True,
                    requires_approval=False,
                    effect=ToolEffect.READ,
                    recovery=RecoveryPolicy.SAFE,
                    call_kind=RunCallKind.KNOWLEDGE,
                )
                return [attach_tool_spec(search_knowledge_base, spec)], {}

            recorded: list = []
            done = await execute_text_run(
                sessions,
                run.id,
                _RecordingModel(recorded),
                tmp_path / "cp.db",
                resolve_tools=resolve_tools,
            )
            assert done.state == RunState.COMPLETED
            messages = recorded[0]
            system_text = "\n".join(str(m.content) for m in messages if isinstance(m, SystemMessage))
            assert "知识回答规则" in system_text
            assert "报销规范.pdf" not in system_text
            assert "财务制度库" not in system_text

            human_messages = [m for m in messages if isinstance(m, HumanMessage)]
            assert len(human_messages) == 2
            assert '"source_type": "knowledge_catalog"' in human_messages[0].content
            assert "报销规范.pdf" in human_messages[0].content
            assert human_messages[1].content == "报销流程怎么走"
        finally:
            await engine.dispose()

    asyncio.run(exercise())


def test_context_budget_ignores_cache_control_metadata_on_system_blocks() -> None:
    """结构化 SystemMessage 携带 cache_control 断点时仅统计真实文本长度。"""
    plain = SystemMessage(content="静态系统提示，hello world")
    cached = SystemMessage(content=[{"type": "text", "text": "静态系统提示，hello world", "cache_control": {"type": "ephemeral"}}])
    plain_budget = estimate_context_budget([HumanMessage(content="hi")], plain, [], context_window=8192, output_reserve=1024, input_limit=6000)
    cached_budget = estimate_context_budget([HumanMessage(content="hi")], cached, [], context_window=8192, output_reserve=1024, input_limit=6000)
    assert plain_budget["components"]["system"] == cached_budget["components"]["system"]
