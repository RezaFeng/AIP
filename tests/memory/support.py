# -*- coding: utf-8 -*-
"""记忆域测试公共夹具：复用 tests/support/v2.py 隔离库，预置项目、群、运行与可替换插件桩。"""

from __future__ import annotations

from collections.abc import AsyncGenerator, Sequence
from contextlib import asynccontextmanager
from dataclasses import dataclass, field
from pathlib import Path
from uuid import uuid4

import httpx
from fastapi import FastAPI

import app.models.memory  # noqa: F401 - 注册记忆表以纳入模板库
from app.api.v2.memories import router as memories_router
from app.core.enums.memory import MemoryItemOrigin, MemoryItemState, MemorySourceType
from app.core.enums.space import SpaceMemberRole
from app.core.exception_handlers import register_exception_handlers
from app.core.middleware import MyMiddleware
from app.core.tenant import tenant_scope
from app.db.session import get_db_session
from app.models.base import shanghai_now
from app.models.memory import MemoryItem, MemoryScope
from app.models.project import Project
from app.models.run import AgentRun, AgentRunMessage
from app.models.space import CollabSpace, CollabSpaceMember
from app.services.memory.hooks import (
    load_ask_user_answer_sources,
    load_run_message_sources,
    load_run_steering_sources,
)
from app.services.memory.index_pg import MemoryIndexDeps, build_same_database_memory_index
from app.services.memory.jobs import register_memory_source_loader
from app.services.memory.policy import write_memory
from app.services.memory.protocols import (
    EmbeddingBatch,
    ExtractionSourceBatch,
    MemoryEmbedder,
    MemoryExtractorBackend,
    MemoryProposalDraft,
    MemoryRuntimeSettings,
    NoopReranker,
    ResolvedMemoryModels,
)
from app.services.memory.service import configure_memory_runtime
from app.services.memory.store_pg import (
    EvidenceRef,
    MemoryDeps,
    MemoryWriteCommand,
    MemoryWriteResult,
    ScopeKey,
    get_or_create_scope,
)
from tests.support.v2 import TestUserSpec, V2TestEnv, v2_test_env

OWNER = 2
PEER = 3
MEMBER = 4
PROJECT_1 = "11111111-1111-4111-8111-111111111111"
PROJECT_2 = "22222222-2222-4222-8222-222222222222"
SPACE_1 = "33333333-3333-4333-8333-333333333333"

USERS = (
    TestUserSpec(id=1, username="admin"),
    TestUserSpec(id=OWNER, username="owner"),
    TestUserSpec(id=PEER, username="peer"),
    TestUserSpec(id=MEMBER, username="member"),
)


@dataclass
class StubExtractor:
    """可编程提炼插件桩：按批次返回预设候选。"""

    drafts: list[MemoryProposalDraft] = field(default_factory=list)
    name: str = "stub"
    version: str = "v1"
    calls: list[ExtractionSourceBatch] = field(default_factory=list)

    async def extract(self, batch: ExtractionSourceBatch) -> list[MemoryProposalDraft]:
        self.calls.append(batch)
        return list(self.drafts)


@dataclass
class StubEmbedder:
    """确定性向量化桩：按关键词投影到固定维度。"""

    vocabulary: tuple[str, ...] = ("验收", "周报", "风险", "含税", "华东", "华南")
    calls: int = 0

    async def embed(self, texts: Sequence[str], *, input_type: str) -> EmbeddingBatch:
        del input_type
        self.calls += 1
        vectors = tuple(tuple(1.0 if word in text else 0.0 for word in self.vocabulary) + (0.1,) for text in texts)
        return EmbeddingBatch(vectors=vectors, embedding_key=f"stub:d{len(self.vocabulary) + 1}")


@dataclass
class StubResolver:
    """可编程模型解析器桩。"""

    extractor: MemoryExtractorBackend | None = None
    embedder: MemoryEmbedder | None = None
    background_calls: list[bool] = field(default_factory=list)

    async def resolve(self, tenant_id: int, *, background: bool) -> ResolvedMemoryModels:
        del tenant_id
        self.background_calls.append(background)
        return ResolvedMemoryModels(embedder=self.embedder, extractor=self.extractor, reranker=NoopReranker())


@dataclass
class MemoryTestEnv:
    """记忆域测试句柄。"""

    env: V2TestEnv
    deps: MemoryDeps
    resolver: StubResolver

    @property
    def sessions(self):
        return self.env.sessions

    async def make_run(
        self,
        *,
        owner_id: int = OWNER,
        agent_id: int | None = 1,
        project_id: str | None = None,
        space_id: str | None = None,
        session_id: str | None = "session-1",
        parent_run_id: str | None = None,
        automation_id: str | None = None,
        user_text: str | None = None,
        triggered_by_user_id: int | None = None,
    ) -> str:
        run_id = str(uuid4())
        with tenant_scope(1):
            async with self.sessions.begin() as db:
                db.add(
                    AgentRun(
                        id=run_id,
                        tenant_id=1,
                        owner_id=owner_id,
                        agent_id=agent_id,
                        session_id=session_id,
                        parent_run_id=parent_run_id,
                        project_id=project_id,
                        space_id=space_id,
                        automation_id=automation_id,
                        triggered_by_user_id=triggered_by_user_id,
                        thread_id=str(uuid4()),
                        state="completed",
                    )
                )
                if user_text is not None:
                    db.add(AgentRunMessage(tenant_id=1, run_id=run_id, owner_id=owner_id, role="user", content=user_text))
        return run_id

    async def seed_item(
        self,
        key: ScopeKey,
        content: str,
        *,
        subject: str = "主题",
        kind: str = "fact",
        owner_user_id: int | None = OWNER,
        state: MemoryItemState = MemoryItemState.ACTIVE,
        pinned: bool = False,
        tenant_id: int = 1,
    ) -> int:
        with tenant_scope(tenant_id):
            async with self.sessions.begin() as db:
                scope = await get_or_create_scope(db, tenant_id, key, owner_user_id=owner_user_id)
                result = await write_memory(
                    db,
                    scope,
                    MemoryWriteCommand(kind=kind, subject=subject, content=content, pinned=pinned),
                    origin=MemoryItemOrigin.MANUAL,
                    long_term=True,
                    actor_user_id=owner_user_id,
                    agent_id=None,
                    evidence=(EvidenceRef(MemorySourceType.MANUAL.value, f"user:{owner_user_id}"),),
                    generation=self.deps.settings.index_generation,
                    forced_state=state,
                )
                assert result.item is not None
                return int(result.item.id)

    async def scope_of(self, key: ScopeKey) -> MemoryScope:
        with tenant_scope(1):
            async with self.sessions.begin() as db:
                return await get_or_create_scope(db, 1, key, owner_user_id=OWNER)


async def _seed(db) -> None:
    now = shanghai_now(naive=True)
    for pid in (PROJECT_1, PROJECT_2):
        db.add(Project(id=pid, tenant_id=1, owner_id=OWNER, name=f"项目-{pid[:4]}", instructions="", last_activity_at=now))
    db.add(CollabSpace(id=SPACE_1, tenant_id=1, owner_id=OWNER, title="交付群"))
    for uid, role in ((OWNER, SpaceMemberRole.OWNER), (PEER, SpaceMemberRole.ADMIN), (MEMBER, SpaceMemberRole.MEMBER)):
        db.add(CollabSpaceMember(tenant_id=1, space_id=SPACE_1, user_id=uid, role=role.value))


@asynccontextmanager
async def memory_test_env(
    tmp_path: Path,
    *,
    extractor: MemoryExtractorBackend | None = None,
    embedder: StubEmbedder | None = None,
    settings: MemoryRuntimeSettings | None = None,
) -> AsyncGenerator[MemoryTestEnv, None]:
    async with v2_test_env(tmp_path, users=USERS, seed=_seed) as env:
        resolver = StubResolver(extractor=extractor, embedder=embedder)
        deps = MemoryDeps(
            sessions=env.sessions,
            index=build_same_database_memory_index(MemoryIndexDeps(sessions=env.sessions), dialect_name="sqlite"),
            model_resolver=resolver,
            settings=settings or MemoryRuntimeSettings(query_timeout_seconds=5.0),
        )
        configure_memory_runtime(deps)
        register_memory_source_loader(MemorySourceType.RUN_MESSAGE.value, load_run_message_sources)
        register_memory_source_loader(MemorySourceType.RUN_STEERING.value, load_run_steering_sources)
        register_memory_source_loader(MemorySourceType.ASK_USER_ANSWER.value, load_ask_user_answer_sources)
        yield MemoryTestEnv(env=env, deps=deps, resolver=resolver)


@asynccontextmanager
async def memory_api_client(env: MemoryTestEnv) -> AsyncGenerator[httpx.AsyncClient, None]:
    """仅挂载记忆路由的隔离 ASGI 应用（复用 v2 夹具签发的令牌与数据库覆盖）。"""
    app = FastAPI()
    app.add_middleware(MyMiddleware)
    register_exception_handlers(app, False)
    app.include_router(memories_router, prefix="/api/v2")

    async def override_db():
        async with env.sessions() as db:
            yield db

    app.dependency_overrides[get_db_session] = override_db
    async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://testserver") as client:
        yield client


def item_of(result: MemoryWriteResult) -> MemoryItem:
    """断言写入结果已落库并返回条目。"""
    assert result.item is not None
    return result.item
