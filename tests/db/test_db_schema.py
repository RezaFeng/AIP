# -*- coding: utf-8 -*-
"""数据库迁移与模型结构一致性测试：验证全量升级、Alembic check 及 112/113/114 迁移往返。"""

import json
import os
from pathlib import Path
import sqlite3
import subprocess
import sys

import sqlalchemy as sa


def _run_alembic(db_path: Path, *args: str) -> None:
    repo_root = Path(__file__).resolve().parents[2]
    env = {
        **os.environ,
        "DB_BACKEND": "sqlite",
        "SQLITE_DATABASE": str(db_path),
    }
    res = subprocess.run(
        [sys.executable, "-m", "alembic", *args],
        cwd=repo_root,
        env=env,
        capture_output=True,
        text=True,
        check=False,
    )
    assert res.returncode == 0, f"alembic {' '.join(args)} failed:\n{res.stdout}\n{res.stderr}"


def test_alembic_upgrade_head_check_and_112_roundtrip(tmp_path: Path) -> None:
    """隔离 SQLite 上验证 001 -> 111 -> head 升级、check 零漂移及 112 -> 111 -> head 往返。"""
    db_path = tmp_path / "schema-check.db"

    _run_alembic(db_path, "upgrade", "111")
    _run_alembic(db_path, "upgrade", "head")
    _run_alembic(db_path, "check")

    engine = sa.create_engine(f"sqlite:///{db_path}")
    try:
        inspector = sa.inspect(engine)
        tables = set(inspector.get_table_names())
        assert "yp_model_default_slot" in tables
        model_cols = {col["name"] for col in inspector.get_columns("yp_model_catalog")}
        assert "version" in model_cols
        assert "provider_id" not in model_cols
        assert "external_id" not in model_cols
        assert "is_default" not in model_cols
        assert "default_slot" not in model_cols
    finally:
        engine.dispose()

    _run_alembic(db_path, "downgrade", "111")
    _run_alembic(db_path, "upgrade", "head")
    _run_alembic(db_path, "check")


def test_artifacts_migration_113_roundtrip(tmp_path: Path) -> None:
    """验证 113 迁移补齐产物复合索引与独立配额锁表、去重读取审计、清理废弃 source_artifact_id 并支持可逆降级。"""
    db_path = tmp_path / "artifacts-113.db"

    _run_alembic(db_path, "upgrade", "112")
    with sqlite3.connect(db_path) as conn:
        conn.execute(
            "INSERT INTO yp_run_artifact_read (run_id, owner_id, source_artifact_id, create_time, update_time, create_timestamp, update_timestamp, is_deleted, status) "
            "VALUES ('r1', 1, 'a1', '2026-12-10 00:00:00', '2026-12-10 00:00:00', 1, 1, 0, 1)"
        )
        conn.execute(
            "INSERT INTO yp_run_artifact_read (run_id, owner_id, source_artifact_id, create_time, update_time, create_timestamp, update_timestamp, is_deleted, status) "
            "VALUES ('r1', 1, 'a1', '2026-12-10 00:00:01', '2026-12-10 00:00:01', 2, 2, 0, 1)"
        )
        conn.commit()

    _run_alembic(db_path, "upgrade", "113")
    with sqlite3.connect(db_path) as conn:
        tables = {row[0] for row in conn.execute("SELECT name FROM sqlite_master WHERE type='table'")}
        assert "yp_artifact_owner_lock" in tables
        art_cols = {row[1] for row in conn.execute("PRAGMA table_info(yp_artifact)")}
        assert "source_artifact_id" not in art_cols
        art_indexes = {row[1] for row in conn.execute("PRAGMA index_list(yp_artifact)")}
        assert {
            "ix_yp_artifact_state_expires",
            "ix_yp_artifact_owner_quota",
            "ix_yp_artifact_owner_sha256",
            "ix_yp_artifact_owner_filename",
        } <= art_indexes
        assert conn.execute("SELECT COUNT(*) FROM yp_run_artifact_read WHERE run_id='r1' AND source_artifact_id='a1'").fetchone()[0] == 1

    _run_alembic(db_path, "downgrade", "112")
    with sqlite3.connect(db_path) as conn:
        tables = {row[0] for row in conn.execute("SELECT name FROM sqlite_master WHERE type='table'")}
        assert "yp_artifact_owner_lock" not in tables
        art_cols = {row[1] for row in conn.execute("PRAGMA table_info(yp_artifact)")}
        assert "source_artifact_id" in art_cols

    _run_alembic(db_path, "upgrade", "head")
    _run_alembic(db_path, "check")


def test_multi_agent_orchestration_migration_114_roundtrip(tmp_path: Path) -> None:
    """验证 114 迁移在 yp_agent_run 上添加 workspace_mode 与 pending_steering_messages 及可逆降级重升。"""
    db_path = tmp_path / "orchestration-114.db"

    _run_alembic(db_path, "upgrade", "113")
    with sqlite3.connect(db_path) as conn:
        ts = "2026-12-10 12:00:00"
        conn.execute(
            "INSERT INTO yp_agent_run (id, owner_id, thread_id, agent_builtin_capabilities, state, version, "
            "tool_timeout_seconds, require_mcp_approval, create_time, update_time, create_timestamp, update_timestamp, is_deleted, status) "
            "VALUES ('r-113', 1, 't-113', '[]', 'queued', 0, 60, 0, ?, ?, 1, 1, 0, 1)",
            (ts, ts),
        )
        conn.commit()

    _run_alembic(db_path, "upgrade", "114")
    with sqlite3.connect(db_path) as conn:
        cols = {row[1] for row in conn.execute("PRAGMA table_info(yp_agent_run)")}
        assert {"workspace_mode", "pending_steering_messages"} <= cols
        row = conn.execute("SELECT workspace_mode, pending_steering_messages FROM yp_agent_run WHERE id = 'r-113'").fetchone()
        assert row is not None and row[0] == "shared" and json.loads(row[1]) == []

    _run_alembic(db_path, "downgrade", "113")
    with sqlite3.connect(db_path) as conn:
        cols = {row[1] for row in conn.execute("PRAGMA table_info(yp_agent_run)")}
        assert not ({"workspace_mode", "pending_steering_messages"} & cols)
        assert conn.execute("SELECT state FROM yp_agent_run WHERE id = 'r-113'").fetchone() == ("queued",)

    _run_alembic(db_path, "upgrade", "head")
    _run_alembic(db_path, "check")
