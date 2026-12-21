# -*- coding: utf-8 -*-
"""记忆域根因修复回归测试：子 Agent 隔离、L5 自动注入指引、元指令写门禁与近重复/规范化去重合并。"""

from __future__ import annotations

from pathlib import Path

from pydantic_ai.messages import ModelRequest, UserPromptPart
import pytest
from sqlalchemy import select

from app.core.custom_exception import CustomException
from app.core.enums.memory import MemoryItemOrigin, MemoryItemState, MemorySourceType
from app.core.tenant import tenant_scope
from app.models.memory import MemoryItem
from app.models.provider import ModelCatalog
from app.models.run import AgentRun
from app.services.memory.hooks import MEMORY_REFERENCE_GUIDANCE, MemoryWireRequestEnricher
from app.services.memory.policy import is_tool_workflow_meta_instruction, write_memory
from app.services.memory.protocols import ScopeKey
from app.services.memory.store_pg import EvidenceRef, MemoryWriteCommand, get_or_create_scope
from app.services.memory.tool_source import MEMORY_PROMPT_FRAGMENT, MemoryToolSource
from app.services.tools.bindings import ToolSourceContext
from tests.memory.support import OWNER, memory_test_env


@pytest.mark.anyio
async def test_subagent_memory_isolation_and_root_guidance(tmp_path: Path) -> None:
    async with memory_test_env(tmp_path) as m:
        await m.seed_item(ScopeKey.personal(OWNER), "周报先列风险", subject="周报", kind="preference")
        root_id = await m.make_run(agent_id=None)
        child_id = await m.make_run(agent_id=None, parent_run_id=root_id)
        model_row = ModelCatalog(id=99, display_name="dummy", external_id="dummy", model_kind="chat", capability_overrides={"tool_calling": True})
        enricher = MemoryWireRequestEnricher()
        source = MemoryToolSource()
        msgs = [ModelRequest(parts=[UserPromptPart(content="周报怎么写")])]

        with tenant_scope(1):
            async with m.sessions() as db:
                root_run = await db.get(AgentRun, root_id)
                child_run = await db.get(AgentRun, child_id)
                assert root_run is not None and child_run is not None
                root_specs = await source.specs(db, root_run, context=ToolSourceContext(sessions=m.sessions, model=model_row))
                child_specs = await source.specs(db, child_run, context=ToolSourceContext(sessions=m.sessions, model=model_row))

        root_frags = await enricher.provide_fragments(root_run, msgs, context_window=32_768)
        child_frags = await enricher.provide_fragments(child_run, msgs, context_window=32_768)

        assert {s.definition.name for s in root_specs} == {"search_memory", "save_memory"}
        assert len(root_frags) == 1
        assert child_specs == ()
        assert child_frags == []
        assert "search_memory" in MEMORY_REFERENCE_GUIDANCE and "自动召回" in MEMORY_REFERENCE_GUIDANCE
        assert "search_memory" in MEMORY_PROMPT_FRAGMENT and "已自动召回" in MEMORY_PROMPT_FRAGMENT


@pytest.mark.parametrize(
    ("text", "expected"),
    [
        (
            "凡产出文档（含 Word 等文件），动手排版前必须先检索长期记忆确认用户的写作规范与格式偏好，按既定规范执行。",
            True,
        ),
        ("每次回答问题前必须先调用 search_memory 确认用户偏好。", True),
        ("收到需求后应先查询长期记忆再开始处理。", True),
        ("Always call search_memory before drafting documents.", True),
        ("用户撰写文档时一般严格对标国家公文规范要求。", False),
        ("撰写技术类书籍时要求中文正式出版风格、术语统一、由浅入深。", False),
    ],
)
def test_is_tool_workflow_meta_instruction(text: str, expected: bool) -> None:
    assert is_tool_workflow_meta_instruction(text) is expected


@pytest.mark.anyio
async def test_write_memory_blocks_meta_instruction_by_origin(tmp_path: Path) -> None:
    async with memory_test_env(tmp_path) as m:
        meta_cmd = MemoryWriteCommand(
            kind="preference",
            subject="文档产出执行流程",
            content="凡产出文档，动手排版前必须先检索长期记忆确认用户的写作规范与格式偏好。",
        )
        with tenant_scope(1):
            async with m.sessions.begin() as db:
                scope = await get_or_create_scope(db, 1, ScopeKey.personal(OWNER), owner_user_id=OWNER)
                ext_res = await write_memory(
                    db,
                    scope,
                    meta_cmd,
                    origin=MemoryItemOrigin.EXTRACTOR,
                    long_term=True,
                    actor_user_id=OWNER,
                    agent_id=None,
                    evidence=(EvidenceRef(MemorySourceType.RUN_MESSAGE.value, "101"),),
                    generation=m.deps.settings.index_generation,
                )
                assert ext_res.item is None and ext_res.outcome == "skipped"

                with pytest.raises(CustomException) as exc_info:
                    await write_memory(
                        db,
                        scope,
                        meta_cmd,
                        origin=MemoryItemOrigin.TOOL,
                        long_term=True,
                        actor_user_id=OWNER,
                        agent_id=None,
                        evidence=(EvidenceRef(MemorySourceType.RUN_MESSAGE.value, "102"),),
                        generation=m.deps.settings.index_generation,
                    )
                assert exc_info.value.status_code == 422
                assert exc_info.value.error_code == "MEMORY_META_INSTRUCTION_FORBIDDEN"


@pytest.mark.anyio
async def test_write_memory_merges_near_and_normalized_duplicates_without_merging_conflicts(tmp_path: Path) -> None:
    async with memory_test_env(tmp_path) as m:
        gen = m.deps.settings.index_generation
        with tenant_scope(1):
            async with m.sessions.begin() as db:
                scope = await get_or_create_scope(db, 1, ScopeKey.personal(OWNER), owner_user_id=OWNER)
                first = await write_memory(
                    db,
                    scope,
                    MemoryWriteCommand(
                        kind="preference",
                        subject="文档写作规范",
                        content="用户撰写文档时一般严格对标国家公文规范要求。",
                        applies_when="撰写文档时",
                        pref_key="writing.official_document.standards",
                    ),
                    origin=MemoryItemOrigin.EXTRACTOR,
                    long_term=True,
                    actor_user_id=OWNER,
                    agent_id=None,
                    evidence=(EvidenceRef(MemorySourceType.RUN_MESSAGE.value, "1"),),
                    generation=gen,
                )
                assert first.item is not None and first.outcome == "active"

                near_dup = await write_memory(
                    db,
                    scope,
                    MemoryWriteCommand(
                        kind="preference",
                        subject="文档写作规范",
                        content="用户的文档写作通常严格对标国家公文规范要求。",
                        applies_when="进行文档写作时",
                        pref_key="writing.document.official_style",
                    ),
                    origin=MemoryItemOrigin.EXTRACTOR,
                    long_term=True,
                    actor_user_id=OWNER,
                    agent_id=None,
                    evidence=(EvidenceRef(MemorySourceType.RUN_MESSAGE.value, "2"),),
                    generation=gen,
                )
                assert near_dup.outcome == "merged"
                assert near_dup.item is not None and int(near_dup.item.id) == int(first.item.id)

                tech_first = await write_memory(
                    db,
                    scope,
                    MemoryWriteCommand(
                        kind="preference",
                        subject="技术书籍写作风格",
                        content="撰写技术类书籍/长篇技术文档时，用户要求：中文正式出版风格、术语统一。",
                        pref_key="writing.style.tech_book",
                    ),
                    origin=MemoryItemOrigin.EXTRACTOR,
                    long_term=True,
                    actor_user_id=OWNER,
                    agent_id=None,
                    evidence=(EvidenceRef(MemorySourceType.RUN_MESSAGE.value, "3"),),
                    generation=gen,
                )
                assert tech_first.item is not None and tech_first.outcome == "active"

                exact_diff_subject = await write_memory(
                    db,
                    scope,
                    MemoryWriteCommand(
                        kind="preference",
                        subject="长篇技术文档风格",
                        content="撰写技术类书籍 长篇技术文档时 用户要求 中文正式出版风格 术语统一",
                        pref_key="tech.writing.style",
                    ),
                    origin=MemoryItemOrigin.EXTRACTOR,
                    long_term=True,
                    actor_user_id=OWNER,
                    agent_id=None,
                    evidence=(EvidenceRef(MemorySourceType.RUN_MESSAGE.value, "4"),),
                    generation=gen,
                )
                assert exact_diff_subject.outcome == "merged"
                assert exact_diff_subject.item is not None and int(exact_diff_subject.item.id) == int(tech_first.item.id)

                # 数字或否定极性变化不得被误判为近重复合并
                num_base = await write_memory(
                    db,
                    scope,
                    MemoryWriteCommand(kind="preference", subject="总结长度", content="用户希望每次总结控制在300字以内。"),
                    origin=MemoryItemOrigin.TOOL,
                    long_term=True,
                    actor_user_id=OWNER,
                    agent_id=None,
                    evidence=(EvidenceRef(MemorySourceType.RUN_MESSAGE.value, "5"),),
                    generation=gen,
                )
                num_changed = await write_memory(
                    db,
                    scope,
                    MemoryWriteCommand(kind="preference", subject="总结长度", content="用户希望每次总结控制在800字以内。"),
                    origin=MemoryItemOrigin.TOOL,
                    long_term=True,
                    actor_user_id=OWNER,
                    agent_id=None,
                    evidence=(EvidenceRef(MemorySourceType.RUN_MESSAGE.value, "6"),),
                    generation=gen,
                )
                assert num_base.outcome == "active"
                assert num_changed.outcome == MemoryItemState.PENDING_REVIEW.value

                active_rows = (await db.scalars(select(MemoryItem).where(MemoryItem.tenant_id == 1, MemoryItem.state == MemoryItemState.ACTIVE.value))).all()
                assert len(active_rows) == 3
