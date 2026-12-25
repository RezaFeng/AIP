# -*- coding: utf-8 -*-
"""数据库基线迁移与模型结构一致性测试：验证单一基线 001_initial.py 升级降级往返、53 张 loom_* 表与零漂移。"""

from pathlib import Path
import sqlite3

from alembic.config import Config
from alembic.script import ScriptDirectory
import pytest
import sqlalchemy as sa

from tests.support.migrations import run_alembic_cmd, sqlite_alembic_env
from tests.support.paths import REPO_ROOT

pytestmark = pytest.mark.slow


def _run_alembic(db_path: Path, *args: str) -> None:
    run_alembic_cmd(sqlite_alembic_env(db_path), *args)


def test_single_initial_migration_roundtrip_and_zero_drift(tmp_path: Path) -> None:
    """验证 Loom 单一基线 001_initial.py 在隔离 SQLite 上满足 upgrade head -> check -> downgrade base -> upgrade head -> check 零漂移。"""
    version_files = sorted(p.name for p in (REPO_ROOT / "migrations" / "versions").glob("*.py"))
    expected_files = [
        "001_initial.py",
        "002_skill_and_mcp_tool_display_name.py",
        "003_message_artifact_annotations.py",
        "004_drop_unused_run_event_call_index.py",
    ]
    assert version_files == expected_files, f"迁移文件应为 {expected_files}，实际: {version_files}"

    alembic_cfg = Config(str(REPO_ROOT / "alembic.ini"))
    script_dir = ScriptDirectory.from_config(alembic_cfg)
    heads = script_dir.get_heads()
    assert heads == ["004"], f"迁移链应为单一 head ['004']，实际: {heads}"
    revisions = [rev.revision for rev in reversed(list(script_dir.walk_revisions("base", "heads")))]
    assert revisions == ["001", "002", "003", "004"], f"迁移链应为 ['001', '002', '003', '004']，实际: {revisions}"

    db_path = tmp_path / "loom_schema.db"
    _run_alembic(db_path, "upgrade", "head")
    _run_alembic(db_path, "check")

    engine = sa.create_engine(f"sqlite:///{db_path}")
    try:
        inspector = sa.inspect(engine)
        tables = set(inspector.get_table_names())
        business_tables = tables - {"alembic_version"}
        assert len(business_tables) == 53, f"业务表总数应为 53，实际: {len(business_tables)}: {sorted(business_tables)}"
        non_loom = sorted(t for t in business_tables if not t.startswith("loom_"))
        assert not non_loom, f"所有业务表必须以 loom_ 开头: {non_loom}"

        snapshot_cols = {col["name"] for col in inspector.get_columns("loom_run_step_snapshot")}
        assert {
            "id",
            "thread_id",
            "run_id",
            "owner_id",
            "parent_checkpoint_id",
            "node_name",
            "step_index",
            "message_refs_json",
            "state_json",
            "pending_interrupt_json",
            "metadata_json",
        } <= snapshot_cols
        snapshot_idxs = {idx["name"] for idx in inspector.get_indexes("loom_run_step_snapshot")}
        assert {
            "ix_loom_run_step_snapshot_thread_created_id",
            "ix_loom_run_step_snapshot_run_step",
        } <= snapshot_idxs

        action_cols = {col["name"] for col in inspector.get_columns("loom_run_tool_action")}
        assert {
            "id",
            "tenant_id",
            "run_id",
            "committed_step_id",
            "step_seq",
            "tool_call_id",
            "tool_name",
            "tool_version",
            "args_digest",
            "auth_ref",
            "effect",
            "recovery",
            "state",
            "failure_disposition",
            "dispatch_epoch",
            "external_receipt",
            "result_ref",
            "version",
        } <= action_cols
        action_idxs = {idx["name"] for idx in inspector.get_indexes("loom_run_tool_action")}
        assert {
            "ix_loom_run_tool_action_run_step",
            "ix_loom_run_tool_action_tenant_state",
            "ix_loom_run_tool_action_run_call",
        } <= action_idxs

        run_cols = {col["name"] for col in inspector.get_columns("loom_agent_run")}
        assert {
            "model_call_count",
            "tool_call_count",
            "reported_total_tokens",
            "worker_id",
            "lease_epoch",
            "recovery_attempt",
            "cancel_deadline_at",
            "root_max_total_actions",
            "root_max_model_calls",
            "root_max_total_tokens",
            "root_settled_actions",
            "root_settled_subagent_spawns",
            "root_settled_model_calls",
            "root_settled_total_tokens",
            "root_settled_steps",
            "root_reserved_actions",
            "root_budget_version",
        } <= run_cols
        run_idxs = {idx["name"] for idx in inspector.get_indexes("loom_agent_run")}
        assert {"ix_loom_agent_run_worker_id", "ix_loom_agent_run_state_worker_id"} <= run_idxs
        event_idxs = {idx["name"] for idx in inspector.get_indexes("loom_agent_run_event")}
        assert "ix_run_event_run_call_type_seq" not in event_idxs

        session_cols = {col["name"] for col in inspector.get_columns("loom_agent_session")}
        assert {"cancel_epoch", "cancelled_at"} <= session_cols

        sandbox_cols = {col["name"] for col in inspector.get_columns("loom_sandbox_lease")}
        assert {"provisioning_token", "provisioning_started_at"} <= sandbox_cols

        memory_cols = {col["name"] for col in inspector.get_columns("loom_memory_item")}
        assert {"search_text", "embedding", "embedding_key", "embedding_dim", "embedding_revision"} <= memory_cols

        skill_cols = {col["name"] for col in inspector.get_columns("loom_skill")}
        assert "display_name" in skill_cols

        mcp_tool_cols = {col["name"] for col in inspector.get_columns("loom_mcp_connection_tool")}
        assert "display_name" in mcp_tool_cols

        run_msg_cols = {col["name"] for col in inspector.get_columns("loom_agent_run_message")}
        assert "annotations" in run_msg_cols

        collab_msg_cols = {col["name"] for col in inspector.get_columns("loom_collab_message")}
        assert "annotations" in collab_msg_cols
    finally:
        engine.dispose()

    _run_alembic(db_path, "downgrade", "base")
    with sqlite3.connect(db_path) as conn:
        remaining = {row[0] for row in conn.execute("SELECT name FROM sqlite_master WHERE type='table' AND name != 'alembic_version'")}
        assert not remaining, f"downgrade base 后仍有残留业务表: {remaining}"

    _run_alembic(db_path, "upgrade", "head")
    _run_alembic(db_path, "check")
