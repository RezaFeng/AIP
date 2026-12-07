import os
from pathlib import Path
import sqlite3
import subprocess
import sys


def test_drop_mcp_session_leases_migration_roundtrip(tmp_path):
    database = tmp_path / "098.db"
    environment = {
        **os.environ,
        "DB_BACKEND": "sqlite",
        "SQLITE_DATABASE": str(database),
    }

    def migrate(*arguments, success=True):
        result = subprocess.run(
            [sys.executable, "-m", "alembic", *arguments],
            cwd=Path(__file__).resolve().parents[1],
            env=environment,
            capture_output=True,
            text=True,
            timeout=60,
        )
        assert (result.returncode == 0) == success, result.stdout + result.stderr
        return result

    migrate("upgrade", "097")
    with sqlite3.connect(database) as db:
        tables = {row[0] for row in db.execute("SELECT name FROM sqlite_master WHERE type='table'").fetchall()}
        assert "yp_run_mcp_session_lease" in tables
        cols = {row[1] for row in db.execute("PRAGMA table_info(yp_agent_run)").fetchall()}
        assert {"mcp_worker_id", "mcp_owner_expires_at"} <= cols

    migrate("upgrade", "head")
    migrate("check")
    with sqlite3.connect(database) as db:
        tables = {row[0] for row in db.execute("SELECT name FROM sqlite_master WHERE type='table'").fetchall()}
        assert "yp_run_mcp_session_lease" not in tables
        cols = {row[1] for row in db.execute("PRAGMA table_info(yp_agent_run)").fetchall()}
        assert "mcp_worker_id" not in cols
        assert "mcp_owner_expires_at" not in cols

    migrate("downgrade", "097")
    with sqlite3.connect(database) as db:
        tables = {row[0] for row in db.execute("SELECT name FROM sqlite_master WHERE type='table'").fetchall()}
        assert "yp_run_mcp_session_lease" in tables

    migrate("upgrade", "head")
    migrate("check")
