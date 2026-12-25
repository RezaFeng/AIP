# -*- coding: utf-8 -*-
"""数据库 Session 钩子单元测试：验证只读缓存失效、PG RLS 作用域切换/SAVEPOINT 回滚重置及跨租户写入强校验。"""

from types import SimpleNamespace
from typing import Any, cast

import pytest
from sqlalchemy import text
from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine

from app.core.tenant import TenantScopeRequiredError, system_cross_tenant_scope, tenant_scope
from app.db.session import (
    _enforce_tenant_scope_on_execute,
    _enforce_tenant_scope_on_flush,
    _reset_pg_rls_on_soft_rollback,
    session_read_cache,
)
from app.models.run import AgentRunMessage


@pytest.mark.anyio
async def test_session_read_cache_clears_on_flush_commit_and_rollback() -> None:
    """会话级只读复用字典在同一事务内复用，在写语句/commit/rollback 后自动失效以保证强一致。"""
    eng = create_async_engine("sqlite+aiosqlite:///:memory:")
    sessions = async_sessionmaker(eng, expire_on_commit=False)
    try:
        async with sessions() as db:
            await db.execute(text("CREATE TABLE tmp_cache_test (id INTEGER PRIMARY KEY)"))
            await db.commit()

            session_read_cache(db)["k"] = "v1"
            assert session_read_cache(db)["k"] == "v1"
            await db.execute(text("INSERT INTO tmp_cache_test (id) VALUES (1)"))
            assert "k" not in session_read_cache(db)

            session_read_cache(db)["k"] = "v2"
            await db.commit()
            assert "k" not in session_read_cache(db)

            await db.execute(text("SELECT 1"))
            session_read_cache(db)["k"] = "v3"
            await db.rollback()
            assert "k" not in session_read_cache(db)
    finally:
        await eng.dispose()


def test_pg_rls_sync_resets_after_cross_tenant_raw_sql_and_soft_rollback() -> None:
    """跨租户查询后切换到 tenant_scope 执行裸 SQL 时必须重置 bypass_rls='off'，且 SAVEPOINT 回滚后失效缓存。"""

    class _FakePgConn:
        def __init__(self) -> None:
            self.dialect = SimpleNamespace(name="postgresql")
            self.info: dict[str, Any] = {}
            self.executed: list[tuple[str, dict[str, Any] | None]] = []

        def execute(self, stmt: Any, params: dict[str, Any] | None = None) -> None:
            self.executed.append((str(stmt), params))

    conn = _FakePgConn()
    fake_session = SimpleNamespace(connection=lambda: conn, in_transaction=lambda: True, info={})

    def _make_orm_state(stmt: Any) -> Any:
        return SimpleNamespace(
            session=fake_session,
            statement=stmt,
            is_select=True,
            is_update=False,
            is_delete=False,
            is_dml=False,
            execution_options={},
            all_mappers=[],
        )

    # 1. 跨租户作用域写入 bypass_rls='on'
    with system_cross_tenant_scope("test"):
        _enforce_tenant_scope_on_execute(_make_orm_state(text("SELECT 1")))
    assert conn.info["_rls_synced_scope"] == ("", "on")
    assert any(params == {"tid": "", "bypass": "on"} for _, params in conn.executed)

    # 2. 切回 tenant_scope(42) 执行无 ORM target 的裸 SQL，仍必须重置为 bypass_rls='off' + tenant_id=42
    conn.executed.clear()
    with tenant_scope(42):
        _enforce_tenant_scope_on_execute(_make_orm_state(text("SELECT 1")))
    assert conn.info["_rls_synced_scope"] == ("42", "off")
    assert any(params == {"tid": "42", "bypass": "off"} for _, params in conn.executed)

    # 3. 同一事务内无作用域变化不重复下发 SET LOCAL
    conn.executed.clear()
    with tenant_scope(42):
        _enforce_tenant_scope_on_execute(_make_orm_state(text("SELECT 1")))
    assert conn.executed == []

    # 4. SAVEPOINT / soft rollback 后必须清除 _rls_synced_scope，后续查询重新同步 SET LOCAL
    fake_tx = SimpleNamespace(_connections={None: (conn, None, None)})
    _reset_pg_rls_on_soft_rollback(cast(Any, fake_session), cast(Any, fake_tx))
    assert "_rls_synced_scope" not in conn.info

    with tenant_scope(42):
        _enforce_tenant_scope_on_execute(_make_orm_state(text("SELECT 1")))
    assert len(conn.executed) == 1
    assert conn.info["_rls_synced_scope"] == ("42", "off")


def test_cross_tenant_flush_rejects_strict_model_without_tenant_id() -> None:
    """SYSTEM_CROSS_TENANT 写入 strict 租户模型时必须显式提供 tenant_id，禁止静默空值。"""
    msg = AgentRunMessage(
        id="msg-1",
        run_id="run-1",
        role="assistant",
        content="hi",
        tenant_id=None,
    )
    fake_session = SimpleNamespace(
        new={msg},
        dirty=set(),
        deleted=set(),
        in_transaction=lambda: False,
        info={},
    )
    with system_cross_tenant_scope("test"):
        with pytest.raises(TenantScopeRequiredError):
            _enforce_tenant_scope_on_flush(cast(Any, fake_session), None, None)

    msg.tenant_id = 7
    with system_cross_tenant_scope("test"):
        _enforce_tenant_scope_on_flush(cast(Any, fake_session), None, None)
