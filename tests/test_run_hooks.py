# -*- coding: utf-8 -*-
"""验证 Run 生命周期扩展钩子、工作区业务装配与 session_runs 下沉行为。"""

import asyncio
from pathlib import Path
from uuid import uuid4

import pytest
from sqlalchemy import select
from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine

from app.core.enums.run import ApprovalDecision, RunRuntimeFailureReason, RunState
from app.core.enums.workspace import WorkspaceCoordination
from app.models.admin import Admin
from app.models.agent_config import AgentConfig
from app.models.agent_run import AgentRun
from app.models.agent_session import AgentSession
from app.models.base import Base
from app.models.model_catalog import ModelCatalog
from app.models.provider_connection import ProviderConnection
from app.models.workspace_thread import WorkspaceDispatch, WorkspaceThread, WorkspaceTurnBudget
from app.services.run_dispatcher import find_next_run
from app.services.run_hooks import (
    register_model_call_guard,
    register_run_claim_guard,
    register_run_dispatch_filter,
    register_run_state_listener,
    unregister_model_call_guard,
    unregister_run_claim_guard,
    unregister_run_dispatch_filter,
    unregister_run_state_listener,
)
from app.services.run_manager import (
    ModelCallBudgetExceeded,
    RunConflictError,
    claim_run,
    create_approval_request,
    create_run,
    fail_run,
    reserve_model_call,
    resume_approved_run,
)
from app.services.session_approval import decide_approval
from app.services.session_runs import create_session_run
from app.services.workspace_hooks import register_workspace_run_hooks


async def _setup_db(tmp_path: Path, name: str):
    """创建包含测试用户、供应商、模型和 Agent 的隔离 SQLite 会话工厂。"""
    engine = create_async_engine(f"sqlite+aiosqlite:///{tmp_path / name}")
    sessions = async_sessionmaker(engine, expire_on_commit=False)
    async with engine.begin() as conn:
        await conn.run_sync(Base.metadata.create_all)
    async with sessions.begin() as db:
        db.add(Admin(id=1, username="hook-user", password="x", role="user", status=1, is_deleted=0))
        db.add(
            ProviderConnection(
                id=1,
                name="p",
                name_key="p",
                kind="ollama",
                base_url="http://127.0.0.1:11434/v1",
                creator_id=1,
                status=1,
                is_deleted=0,
            ),
        )
        db.add(
            ModelCatalog(
                id=1,
                provider_id=1,
                external_id="m",
                display_name="m",
                capabilities=["text", "tools"],
                verified_capabilities=["text", "tools"],
                context_window=8192,
                creator_id=1,
                status=1,
                is_deleted=0,
            ),
        )
        db.add(AgentConfig(id=1, owner_id=1, name="助手", default_model_id=1, system_prompt=""))
    return engine, sessions


def test_custom_run_hooks_intercept_lifecycle_and_dispatch(tmp_path: Path) -> None:
    """自定义钩子可以独立挂载到模型预算、领取、状态变更和调度过滤扩展点。"""

    async def exercise() -> None:
        engine, sessions = await _setup_db(tmp_path, "custom_hooks.db")
        seen_states: list[tuple[str, str]] = []
        block_claim = False
        block_model = False

        async def test_model_guard(_db, _run: AgentRun, *, estimated_input_tokens: int | None = None) -> None:
            if block_model:
                raise ModelCallBudgetExceeded("自定义模型预算限制")

        async def test_claim_guard(_db, _run: AgentRun) -> None:
            if block_claim:
                raise RunConflictError("自定义领取槽位拒绝")

        async def test_state_listener(_db, run: AgentRun, state: str, _now) -> None:
            seen_states.append((run.id, state))

        def exclude_flagged():
            return AgentRun.request_key == "skip-me"

        register_model_call_guard("test_custom", test_model_guard)
        register_run_claim_guard("test_custom", test_claim_guard)
        register_run_state_listener("test_custom", test_state_listener)
        register_run_dispatch_filter("test_custom", exclude_flagged)
        try:
            async with sessions.begin() as db:
                skipped = await create_run(db, 1, model_id=1, agent_id=1, input_text="skip", request_key="skip-me")
                kept = await create_run(db, 1, model_id=1, agent_id=1, input_text="keep", request_key="keep-me")

            candidate = await find_next_run(sessions, include_approved=False)
            assert candidate == (kept.id, RunState.QUEUED)

            block_claim = True
            with pytest.raises(RunConflictError, match="自定义领取槽位拒绝"):
                async with sessions.begin() as db:
                    await claim_run(db, kept.id)

            block_claim = False
            async with sessions.begin() as db:
                claimed = await claim_run(db, kept.id)
                block_model = True
                with pytest.raises(ModelCallBudgetExceeded, match="自定义模型预算限制"):
                    await reserve_model_call(db, claimed.id, claimed.lease_token)

            async with sessions.begin() as db:
                await create_approval_request(db, claimed.id, claimed.lease_token, "cp-1", [{"name": "t", "arguments_hash": "a" * 64}])
                await decide_approval(db, claimed.id, 1, ApprovalDecision.APPROVE)

            block_claim = True
            with pytest.raises(RunConflictError, match="自定义领取槽位拒绝"):
                async with sessions.begin() as db:
                    await resume_approved_run(db, claimed.id)

            assert (kept.id, RunState.RUNNING) in seen_states
            assert (kept.id, RunState.WAITING_FOR_APPROVAL) in seen_states
            assert skipped.id != kept.id
        finally:
            unregister_model_call_guard("test_custom")
            unregister_run_claim_guard("test_custom")
            unregister_run_state_listener("test_custom")
            unregister_run_dispatch_filter("test_custom")
            await engine.dispose()

    asyncio.run(exercise())


def test_workspace_hooks_handle_budget_slots_dispatch_and_cascade(tmp_path: Path) -> None:
    """注册工作区钩子后，整轮预算、并发上限、调度筛选和串行失败级联行为保持完整。"""
    register_workspace_run_hooks()
    register_workspace_run_hooks()

    async def exercise() -> None:
        engine, sessions = await _setup_db(tmp_path, "workspace_hooks.db")
        try:
            thread_id = str(uuid4())
            s1, s2, s3 = str(uuid4()), str(uuid4()), str(uuid4())
            t1, t2, t3 = str(uuid4()), str(uuid4()), str(uuid4())
            async with sessions.begin() as db:
                db.add(WorkspaceThread(id=thread_id, owner_id=1, title="主对话", version=1))
                db.add(
                    WorkspaceDispatch(
                        thread_id=thread_id,
                        turn=1,
                        request_id=str(uuid4()),
                        fingerprint="fp",
                        mode="collaborate",
                        message="问题",
                        coordination=WorkspaceCoordination.PENDING,
                    ),
                )
                db.add(WorkspaceTurnBudget(thread_id=thread_id, turn=1, max_calls=1, calls=0, currency="USD"))
                for sid, ckpt_thread in ((s1, t1), (s2, t2), (s3, t3)):
                    db.add(
                        AgentSession(
                            id=sid,
                            workspace_thread_id=thread_id,
                            workspace_turn=1,
                            owner_id=1,
                            agent_id=1,
                            thread_id=ckpt_thread,
                            title="成员",
                            model_id=1,
                        ),
                    )
                await db.flush()
                common = dict(
                    model_id=1,
                    agent_id=1,
                    agent_config_version=1,
                    agent_system_prompt="",
                    agent_temperature=0.1,
                    agent_max_output_tokens=None,
                )
                r1 = await create_run(db, 1, session_id=s1, input_text="t1", thread_id=t1, **common)
                r2 = await create_run(db, 1, session_id=s2, input_text="t2", thread_id=t2, **common)
                r3 = await create_run(db, 1, session_id=s3, input_text="t3", thread_id=t3, **common)
                r1.workspace_step = 1
                r2.workspace_step = 2
                r3.workspace_step = 3
                r2.workspace_predecessor_id = r1.id
                r3.workspace_predecessor_id = r2.id

            async with sessions.begin() as db:
                claimed_1 = await claim_run(db, r1.id)
                await reserve_model_call(db, claimed_1.id, claimed_1.lease_token)
                with pytest.raises(ModelCallBudgetExceeded):
                    await reserve_model_call(db, claimed_1.id, claimed_1.lease_token)

            with pytest.raises(RunConflictError, match="前置任务尚未完成"):
                async with sessions.begin() as db:
                    await claim_run(db, r2.id)

            async with sessions.begin() as db:
                await fail_run(db, r1.id, claimed_1.lease_token, failure_code="model_error")

            async with sessions() as db:
                rows = (await db.scalars(select(AgentRun).where(AgentRun.id.in_((r1.id, r2.id, r3.id))))).all()
                by_id = {item.id: item for item in rows}
                assert by_id[r1.id].state == RunState.FAILED
                assert by_id[r2.id].state == RunState.CANCELLED
                assert by_id[r2.id].failure_code == RunRuntimeFailureReason.WORKSPACE_DEPENDENCY_FAILED
                assert by_id[r3.id].state == RunState.CANCELLED
                assert by_id[r3.id].failure_code == RunRuntimeFailureReason.WORKSPACE_DEPENDENCY_FAILED

            assert await find_next_run(sessions, include_approved=False) is None

            thread_b = str(uuid4())
            p_sessions = [(str(uuid4()), str(uuid4())) for _ in range(3)]
            async with sessions.begin() as db:
                db.add(WorkspaceThread(id=thread_b, owner_id=1, title="并发轮次", version=1))
                db.add(
                    WorkspaceDispatch(
                        thread_id=thread_b,
                        turn=1,
                        request_id=str(uuid4()),
                        fingerprint="fp-b",
                        mode="collaborate",
                        message="并发问题",
                        coordination=WorkspaceCoordination.PENDING,
                    ),
                )
                for sid, ckpt_thread in p_sessions:
                    db.add(
                        AgentSession(
                            id=sid,
                            workspace_thread_id=thread_b,
                            workspace_turn=1,
                            owner_id=1,
                            agent_id=1,
                            thread_id=ckpt_thread,
                            title="并发成员",
                            model_id=1,
                        ),
                    )
                await db.flush()
                p_runs = [
                    await create_run(db, 1, session_id=sid, input_text="task", thread_id=ckpt_thread, **common)
                    for sid, ckpt_thread in p_sessions
                ]
            async with sessions.begin() as db:
                await claim_run(db, p_runs[0].id)
                await claim_run(db, p_runs[1].id)
                with pytest.raises(RunConflictError, match="工作区协作执行槽已满"):
                    await claim_run(db, p_runs[2].id)
            assert await find_next_run(sessions, include_approved=False) is None
        finally:
            await engine.dispose()

    asyncio.run(exercise())


def test_session_runs_is_reusable_without_api_layer() -> None:
    """服务层模块可直接导入 create_session_run 而不加载 FastAPI 接口模块。"""
    assert callable(create_session_run)
