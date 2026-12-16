# -*- coding: utf-8 -*-
"""验证前缀稳定性：记忆出站确定性边界、Tier-0 工具定义冻结与排序、以及天级日期注入。"""

from __future__ import annotations

from decimal import Decimal
from pathlib import Path
import re
from typing import Any

from pydantic_ai import RunContext, ToolDenied
from pydantic_ai.messages import ModelRequest, ToolCallPart, UserPromptPart
from pydantic_ai.tools import ToolDefinition
from pydantic_ai.usage import RunUsage
import pytest
from sqlalchemy.ext.asyncio import async_sessionmaker

from app.core.enums.common import UserRole
from app.core.enums.memory import MemoryItemState
from app.core.enums.run import RunState
from app.core.password import hash_password
from app.core.settings import AppSettings
from app.core.tenant import tenant_scope
from app.models.agent import AgentConfig
from app.models.auth import Admin
from app.models.base import Base
from app.models.memory import MemoryItem
from app.models.run import AgentRun
from app.services.harness.context import HarnessState, RuntimeRunConfig
from app.services.harness.engine import execute_text_run
from app.services.harness.loop import ContextAndSteeringCapability, HarnessDeps, ToolGovernanceCapability
from app.services.memory.hooks import MemoryWireRequestEnricher
from app.services.memory.protocols import ScopeKey
from app.services.memory.service import drain_memory_jobs
from app.services.runs.lifecycle import create_run
from app.services.tools.assembly import finalize_resolved_toolset
from tests.memory.support import OWNER, memory_test_env
from tests.support.models import ScriptedChatModel, ai_text, make_test_tool, resolved_toolset
from tests.support.v2 import create_test_sqlite_engine


@pytest.mark.anyio
async def test_memory_wire_enricher_emits_byte_identical_prefix_across_steps_until_forgotten(tmp_path: Path) -> None:
    """同一运行内记忆未变化时，每步出站注入的记忆边界与正文必须字节级一致（不破坏 Prefix Cache），遗忘后立即生效。"""
    async with memory_test_env(tmp_path) as m:
        item = await m.seed_item(ScopeKey.personal(OWNER), "交付报告统一附汇总表", subject="交付格式", kind="preference")
        await drain_memory_jobs(m.deps)
        run_id = await m.make_run(agent_id=None)
        with tenant_scope(1):
            async with m.sessions() as db:
                run = await db.get(AgentRun, run_id)
        assert run is not None

        original = [ModelRequest(parts=[UserPromptPart(content="生成报告")])]
        enricher = MemoryWireRequestEnricher()
        step1 = await enricher(run, original, context_window=32_768)
        step2 = await enricher(run, original, context_window=32_768)
        assert len(step1) == 2 and len(step2) == 2
        p1, p2 = step1[0].parts[0], step2[0].parts[0]
        assert isinstance(p1, UserPromptPart) and isinstance(p2, UserPromptPart)
        assert p1.content == p2.content

        with tenant_scope(1):
            async with m.sessions.begin() as db:
                row = await db.get(MemoryItem, item)
                assert row is not None
                row.state = MemoryItemState.FORGOTTEN.value
        step3 = await enricher(run, original, context_window=32_768)
        assert step3 == original


@pytest.mark.anyio
async def test_prepare_tools_keeps_tier0_tool_defs_stable_and_denies_unavailable_at_execution(tmp_path: Path) -> None:
    """运行中途工具不可用或技能白名单变化时，prepare_tools 不删减 Tier-0 工具定义，改为执行期受控拒绝。"""
    engine = create_test_sqlite_engine(tmp_path / "prefix-tools.db")
    sessions = async_sessionmaker(engine, expire_on_commit=False)
    try:
        async with engine.begin() as conn:
            await conn.run_sync(Base.metadata.create_all)
        async with sessions.begin() as db:
            db.add(Admin(id=1, username="u1", password=hash_password("P@ss123456"), role=UserRole.USER, status=1))
            run = await create_run(db, 1, input_text="测试工具稳定")

        async def _noop(**_kwargs: Any) -> str:
            return "ok"

        t_z = make_test_tool("zeta_tool", _noop)
        t_a = make_test_tool("alpha_tool", _noop)
        finalized = finalize_resolved_toolset(
            sessions=sessions,
            run=run,
            lease_token="lease-1",
            tools=[t_z, t_a],
            interrupt_on={},
            settings=AppSettings(),
        )
        assert not isinstance(finalized, str)
        assert [t.name for t in finalized.tools] == ["alpha_tool", "zeta_tool"]

        # 构造一个含 unavailable 工具与 active_skill_allowed 的 HarnessDeps
        cfg = RuntimeRunConfig.from_run(run, finalized.tools, tool_specs=finalized.tool_specs)
        state = HarnessState(active_skill_state={"run_id": run.id, "allowed_tools": ["alpha_tool"]})
        deps = HarnessDeps(
            run_config=cfg,
            sessions=sessions,
            lease_token="lease-1",
            resolved_toolset=finalized,
            session_allowed_names=frozenset({"alpha_tool", "zeta_tool"}),
            state=state,
            settings=AppSettings(),
            tool_timeout_seconds=30,
        )
        # 标记 zeta_tool 为不可用
        spec_z = deps.resolved_toolset.tool_specs["zeta_tool"]
        async def _always_unavailable(_db: Any, _run: Any) -> bool:
            return False
        deps.resolved_toolset.tool_specs["zeta_tool"] = type(spec_z)(
            **{**spec_z.__dict__, "is_available": _always_unavailable}
        )

        ctx = RunContext(deps=deps, model=ScriptedChatModel(responses=[ai_text("ok")]), usage=RunUsage(), messages=[])
        cap = ContextAndSteeringCapability()
        defs = [ToolDefinition(name="zeta_tool", description="z"), ToolDefinition(name="alpha_tool", description="a")]
        prepared = await cap.prepare_tools(ctx, defs)
        # Tier-0 工具定义保持全量且稳定排序，不中途删除
        assert [d.name for d in prepared] == ["alpha_tool", "zeta_tool"]
        assert "zeta_tool" in deps.unavailable_tools

        # 执行期拦截不可用工具，返回受控 ToolDenied
        gov = ToolGovernanceCapability()
        denied = await gov.wrap_tool_execute(
            ctx,
            call=ToolCallPart(tool_name="zeta_tool", args={}, tool_call_id="c-1"),
            tool_def=ToolDefinition(name="zeta_tool", description="z"),
            args={},
            handler=lambda *_a, **_kw: _noop(),
        )
        assert isinstance(denied, ToolDenied)
        assert "暂不可用" in denied.message
    finally:
        await engine.dispose()


@pytest.mark.anyio
async def test_static_system_prompt_includes_day_granularity_date_without_hms(tmp_path: Path) -> None:
    """静态系统提示词包含天级日期（Asia/Shanghai），不含时分秒，避免破坏同日 Prefix Cache 并消除无谓 date 工具调用。"""
    engine = create_test_sqlite_engine(tmp_path / "date-prefix.db")
    sessions = async_sessionmaker(engine, expire_on_commit=False)
    try:
        async with engine.begin() as conn:
            await conn.run_sync(Base.metadata.create_all)
        async with sessions.begin() as db:
            db.add(Admin(id=1, username="u1", password=hash_password("P@ss123456"), role=UserRole.USER, status=1))
            db.add(AgentConfig(id=1, owner_id=1, name="Leader", system_prompt="你是助手", enabled=True))
            run = await create_run(
                db,
                1,
                input_text="今天几号",
                agent_id=1,
                agent_config_version=1,
                agent_system_prompt="你是助手",
                agent_temperature=Decimal("1"),
                agent_max_output_tokens=1024,
            )

        model = ScriptedChatModel(responses=[ai_text("好的")])
        res = await execute_text_run(sessions, run.id, model, resolve_tools=lambda _db, _r: _empty_toolset(), settings=AppSettings())
        assert res.state == RunState.COMPLETED
        first_req = model.seen_messages[0][0]
        assert isinstance(first_req, ModelRequest)
        instr = first_req.instructions or ""
        assert re.search(r"当前日期：\d{4}-\d{2}-\d{2}（Asia/Shanghai）", instr)
        assert not re.search(r"当前日期：\d{4}-\d{2}-\d{2}\s+\d{2}:\d{2}", instr)
    finally:
        await engine.dispose()


async def _empty_toolset():
    return resolved_toolset([])
