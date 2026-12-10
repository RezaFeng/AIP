# -*- coding: utf-8 -*-
"""验证历史缓存与无限审批期限专题数据库迁移往返。"""

import asyncio
import os
import sqlite3
import subprocess
import sys
from datetime import timedelta
from pathlib import Path
from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine
from app.core.enums.run import InterruptDecision, InterruptKind
from app.models.base import shanghai_now
from app.services.runs.interrupts import persist_interrupt, resolve_interrupt
from app.services.runs.lifecycle import claim_run, create_run, expire_interrupts
from tests.support.paths import REPO_ROOT


# ── test_ag_ui_history_migration ──

"""067 仅新增可重建缓存，升级与降级都保留原会话数据。"""



def test_public_history_migration_roundtrip(tmp_path):
    """验证缓存迁移可往返执行，且始终保留原会话数据。"""
    database = tmp_path / "067.db"
    environment = {
        **os.environ,
        "DB_BACKEND": "sqlite",
        "SQLITE_DATABASE": str(database),
    }

    def migrate(*args):
        """在临时数据库执行 Alembic 命令，并验证退出状态。"""
        result = subprocess.run(
            [sys.executable, "-m", "alembic", *args],
            cwd=REPO_ROOT,
            env=environment,
            capture_output=True,
            text=True,
            timeout=60,
        )
        assert result.returncode == 0, result.stdout + result.stderr

    migrate("upgrade", "066")
    with sqlite3.connect(database) as db:
        db.execute(
            "INSERT INTO yp_agent_session (id,owner_id,agent_id,thread_id,title,archived,version,create_time,update_time,create_timestamp,update_timestamp) "
            "VALUES ('historical',1,1,'thread','原有会话',0,12,'2026-11-24','2026-11-24',1,1)"
        )
        columns = ",".join(f'"{row[1]}"' for row in db.execute("PRAGMA table_info(yp_agent_session)"))
        before = db.execute(f"SELECT {columns} FROM yp_agent_session").fetchall()
    migrate("upgrade", "head")
    migrate("check")
    with sqlite3.connect(database) as db:
        assert db.execute(f"SELECT {columns} FROM yp_agent_session").fetchall() == before
        assert db.execute("SELECT COUNT(*) FROM yp_agent_run_public_history").fetchone() == (0,)
        db.execute("INSERT INTO yp_agent_run_public_history VALUES ('derived',4,1,'[]')")
    migrate("downgrade", "066")
    with sqlite3.connect(database) as db:
        assert db.execute(f"SELECT {columns} FROM yp_agent_session").fetchall() == before
        assert not db.execute("SELECT name FROM sqlite_master WHERE name='yp_agent_run_public_history'").fetchall()
    migrate("upgrade", "head")
    migrate("check")


# ── test_approval_deadline_migration ──

"""验证无限等待审批的结构升级、历史状态保护及回退约束。"""





def test_approval_deadline_migration_preserves_history(tmp_path: Path) -> None:
    """068 升级清除活动审批期限，保留历史终态，且无期限审批必须处理后才能回退。"""
    database = tmp_path / "approval-deadline.db"
    environment = {
        **os.environ,
        "DB_BACKEND": "sqlite",
        "SQLITE_DATABASE": str(database),
    }

    def migrate(*arguments: str, succeeds: bool = True) -> None:
        """仅在临时数据库运行真实 Alembic 命令，核对预期成功或保护性拒绝。"""
        result = subprocess.run(
            [sys.executable, "-m", "alembic", *arguments],
            cwd=REPO_ROOT,
            env=environment,
            capture_output=True,
            text=True,
            timeout=60,
        )
        if succeeds:
            assert result.returncode == 0, result.stdout + result.stderr
        else:
            assert result.returncode != 0 and "仍有无截止时间的待审批请求" in result.stdout + result.stderr

    async def seed() -> None:
        """用真实状态服务生成待审批、已批准与已过期的旧版本记录。"""
        engine = create_async_engine(f"sqlite+aiosqlite:///{database}")
        sessions = async_sessionmaker(engine, expire_on_commit=False)
        try:
            for label in ("pending", "approved", "expired"):
                async with sessions.begin() as db:
                    run = await create_run(db, 1, input_text=label)
                    token = (await claim_run(db, run.id)).lease_token
                    interrupt = await persist_interrupt(
                        db,
                        run.id,
                        token,
                        label,
                        InterruptKind.TOOL_APPROVAL,
                        {
                            "actions": [
                                {
                                    "name": "inspect",
                                    "arguments_hash": "a" * 64,
                                },
                            ],
                        },
                        ttl_seconds=60,
                    )
                    if label == "approved":
                        await resolve_interrupt(db, run.id, 1, InterruptDecision.APPROVE)
                    elif label == "expired":
                        interrupt.expires_at = shanghai_now(naive=True) - timedelta(seconds=1)
                        await db.flush()
                        assert await expire_interrupts(db) == 1
        finally:
            await engine.dispose()

    migrate("upgrade", "head")
    asyncio.run(seed())
    migrate("downgrade", "068")
    with sqlite3.connect(database) as db:
        history = db.execute("SELECT id, state, expires_at, decision FROM yp_run_approval WHERE state != 'pending' ORDER BY id").fetchall()
        runs = db.execute("SELECT id, state, failure_code, version, event_seq FROM yp_agent_run ORDER BY id").fetchall()
        event_count = db.execute("SELECT count(*) FROM yp_agent_run_event").fetchone()
    migrate("upgrade", "095")
    with sqlite3.connect(database) as db:
        assert db.execute("SELECT expires_at FROM yp_run_approval WHERE state = 'pending'").fetchone() == (None,)
        assert db.execute("SELECT id, state, expires_at, decision FROM yp_run_approval WHERE state != 'pending' ORDER BY id").fetchall() == history
        assert (
            db.execute(
                "SELECT r.id, r.state, r.failure_code, r.version, s.latest_seq "
                "FROM yp_agent_run r JOIN yp_agent_run_event_seq s ON s.run_id = r.id ORDER BY r.id",
            ).fetchall()
            == runs
        )
        assert db.execute("SELECT count(*) FROM yp_agent_run_event").fetchone() == event_count
    migrate("upgrade", "head")
    migrate("check")
    migrate("downgrade", "068", succeeds=False)
    with sqlite3.connect(database) as db:
        db.execute("UPDATE yp_run_approval SET state = 'cancelled' WHERE state = 'pending'")
        db.execute("UPDATE yp_agent_run SET state = 'cancelled' WHERE state = 'waiting_for_approval'")
    migrate("downgrade", "068")
    with sqlite3.connect(database) as db:
        assert db.execute("SELECT count(*) FROM yp_run_approval WHERE expires_at IS NULL").fetchone() == (0,)
        restored = db.execute("SELECT id, state, expires_at, decision FROM yp_run_approval WHERE state IN ('approved', 'expired') ORDER BY id").fetchall()
        assert restored == history
    migrate("upgrade", "head")
    migrate("check")
