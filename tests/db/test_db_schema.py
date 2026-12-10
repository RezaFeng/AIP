# -*- coding: utf-8 -*-
"""数据库迁移与模型结构一致性测试：验证全量升级、Alembic check 及 111 <-> 112 迁移往返。"""

import os
from pathlib import Path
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


def test_alembic_upgrade_head_check_and_112_roundtrip(tmp_path: Path):
    """隔离 SQLite 上验证 001 -> 111 -> 112 升级、check 零漂移及 112 -> 111 -> 112 往返。"""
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
