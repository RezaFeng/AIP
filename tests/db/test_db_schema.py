# -*- coding: utf-8 -*-
"""数据库迁移与模型结构一致性测试：验证单一 001_initial.py 全量升级、降级往返与零漂移。"""

import os
from pathlib import Path
import sqlite3
import subprocess
import sys

import pytest
import sqlalchemy as sa

pytestmark = pytest.mark.slow

REPO_ROOT = Path(__file__).resolve().parents[2]


def _run_alembic(db_path: Path, *args: str) -> None:
    env = {
        **os.environ,
        "DB_BACKEND": "sqlite",
        "SQLITE_DATABASE": str(db_path),
    }
    res = subprocess.run(
        [sys.executable, "-m", "alembic", *args],
        cwd=REPO_ROOT,
        env=env,
        capture_output=True,
        text=True,
        check=False,
    )
    assert res.returncode == 0, f"alembic {' '.join(args)} failed:\n{res.stdout}\n{res.stderr}"


def test_single_initial_migration_roundtrip_and_zero_drift(tmp_path: Path) -> None:
    """验证单一 001_initial.py 在隔离 SQLite 上满足 upgrade head -> check -> downgrade base -> upgrade head -> check 零漂移。"""
    version_files = sorted(p.name for p in (REPO_ROOT / "migrations" / "versions").glob("*.py"))
    assert version_files == ["001_initial.py"], f"迁移已合并为单一 001_initial.py: {version_files}"

    db_path = tmp_path / "schema-001-roundtrip.db"

    _run_alembic(db_path, "upgrade", "head")
    _run_alembic(db_path, "check")

    engine = sa.create_engine(f"sqlite:///{db_path}")
    try:
        inspector = sa.inspect(engine)
        tables = set(inspector.get_table_names())
        assert {
            "yp_admin",
            "yp_provider_connection",
            "yp_model_catalog",
            "yp_model_default_slot",
            "yp_agent_config",
            "yp_agent_session",
            "yp_agent_run",
            "yp_agent_run_event",
            "yp_agent_run_message",
            "yp_run_interrupt",
            "yp_run_step_snapshot",
            "yp_sandbox_lease",
            "yp_artifact",
            "yp_skill",
            "yp_mcp_connection",
            "yp_automation",
            "yp_distributed_lease",
        } <= tables

        # 已彻底删除的过渡/过度设计表不得存在
        dropped_tables = {
            "yp_tool_execution_gate",
            "yp_tool_execution_lease",
            "yp_tool_invocation",
            "yp_agent_run_public_history",
            "yp_agent_run_span",
            "yp_user_tool",
            "yp_user_tool_version",
            "yp_agent_tool",
            "yp_run_tool",
            "yp_agent_revision",
            "yp_prompt_evaluation",
            "yp_model_endpoint",
            "yp_aps_tasks",
            "yp_model_call_record",
        }
        assert not (dropped_tables & tables), f"不应存在已删除表: {dropped_tables & tables}"

        # 单库事务步骤快照表关键列与索引
        snapshot_cols = {col["name"] for col in inspector.get_columns("yp_run_step_snapshot")}
        assert {
            "id",
            "thread_id",
            "run_id",
            "owner_id",
            "parent_checkpoint_id",
            "node_name",
            "step_index",
            "messages_json",
            "state_json",
            "pending_interrupt_json",
            "metadata_json",
        } <= snapshot_cols
        snapshot_idxs = {idx["name"] for idx in inspector.get_indexes("yp_run_step_snapshot")}
        assert {
            "ix_yp_run_step_snapshot_thread_created_id",
            "ix_yp_run_step_snapshot_run_step",
        } <= snapshot_idxs

        # 已删除列不得存在，只读统计计数列必须保留
        interrupt_cols = {col["name"] for col in inspector.get_columns("yp_run_interrupt")}
        assert "graph_interrupt_id" not in interrupt_cols

        agent_cols = {col["name"] for col in inspector.get_columns("yp_agent_config")}
        assert not ({"max_model_calls", "max_tool_calls", "max_total_tokens"} & agent_cols)

        run_cols = {col["name"] for col in inspector.get_columns("yp_agent_run")}
        assert not ({"max_model_calls", "max_tool_calls", "max_total_tokens"} & run_cols)
        assert {"model_call_count", "tool_call_count", "reported_total_tokens"} <= run_cols
    finally:
        engine.dispose()

    _run_alembic(db_path, "downgrade", "base")
    with sqlite3.connect(db_path) as conn:
        remaining = {
            row[0]
            for row in conn.execute("SELECT name FROM sqlite_master WHERE type='table' AND name != 'alembic_version'")
        }
        assert not remaining, f"downgrade base 后仍有残留业务表: {remaining}"

    _run_alembic(db_path, "upgrade", "head")
    _run_alembic(db_path, "check")
