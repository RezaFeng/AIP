# -*- coding: utf-8 -*-
"""数据库迁移与模型结构一致性测试：验证全量升级、Alembic check 及 112-118 迁移往返。"""

import json
import os
from pathlib import Path
import sqlite3
import subprocess
import sys

import pytest
import sqlalchemy as sa

pytestmark = pytest.mark.slow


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
        assert "yp_model_endpoint" not in tables
        model_cols = {col["name"] for col in inspector.get_columns("yp_model_catalog")}
        assert {"version", "provider_id", "external_id", "capability_overrides", "probe_status"} <= model_cols
        assert not ({"is_default", "default_slot", "model_family", "capabilities", "capabilities_verified"} & model_cols)
        provider_cols = {col["name"] for col in inspector.get_columns("yp_provider_connection")}
        assert "verify_ssl" not in provider_cols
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
            "INSERT INTO yp_run_artifact_read "
            "(run_id, owner_id, source_artifact_id, create_time, update_time, create_timestamp, update_timestamp, is_deleted, status) "
            "VALUES ('r1', 1, 'a1', '2026-12-10 00:00:00', '2026-12-10 00:00:00', 1, 1, 0, 1)"
        )
        conn.execute(
            "INSERT INTO yp_run_artifact_read "
            "(run_id, owner_id, source_artifact_id, create_time, update_time, create_timestamp, update_timestamp, is_deleted, status) "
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


def test_provider_thin_protocol_migration_115_roundtrip(tmp_path: Path) -> None:
    """验证 115 迁移无损回填 provider_id/external_id、收口协议与 OCR 槽位、删除 yp_model_endpoint 并支持可逆降级。"""
    db_path = tmp_path / "provider-115.db"

    _run_alembic(db_path, "upgrade", "114")
    with sqlite3.connect(db_path) as conn:
        ts = "2026-12-11 00:00:00"
        conn.execute(
            "INSERT INTO yp_provider_connection ("
            "id, name, name_key, kind, base_url, auth_type, auth_config, has_api_key, has_custom_headers, "
            "connect_timeout_seconds, first_token_timeout_seconds, stream_idle_timeout_seconds, verify_ssl, "
            "ca_bundle_path, creator_id, version, create_time, update_time, create_timestamp, update_timestamp, is_deleted, status"
            ") VALUES (1, 'vllm-old', 'vllm-old', 'vllm', 'http://127.0.0.1:8000/v1', 'none', '{}', 0, 0, "
            "5, 120, 30, 1, '/tmp/ca.pem', 1, 1, ?, ?, 1, 1, 0, 1)",
            (ts, ts),
        )
        conn.execute(
            "INSERT INTO yp_model_catalog ("
            "id, display_name, model_kind, model_family, capabilities, verified_capabilities, capabilities_verified, "
            "dialect_config, creator_id, version, create_time, update_time, create_timestamp, update_timestamp, is_deleted, status"
            ") VALUES (1, 'Legacy OCR', 'ocr', 'paddleocr', '[\"ocr\", \"text\"]', '[\"ocr\", \"text\"]', 1, "
            "'{}', 1, 1, ?, ?, 1, 1, 0, 1)",
            (ts, ts),
        )
        conn.execute(
            "INSERT INTO yp_model_endpoint ("
            "id, model_id, provider_id, external_id, weight, priority, enabled, version, "
            "create_time, update_time, create_timestamp, update_timestamp, is_deleted, status"
            ") VALUES (10, 1, 1, 'Qwen3-VL', 100, 0, 1, 1, ?, ?, 1, 1, 0, 1)",
            (ts, ts),
        )
        conn.execute(
            "INSERT INTO yp_model_default_slot (slot, model_id, updated_by, updated_at) VALUES ('ocr_default', 1, 1, ?)",
            (ts,),
        )
        conn.commit()

    _run_alembic(db_path, "upgrade", "115")
    with sqlite3.connect(db_path) as conn:
        tables = {row[0] for row in conn.execute("SELECT name FROM sqlite_master WHERE type='table'")}
        assert "yp_model_endpoint" not in tables
        prov = conn.execute("SELECT kind FROM yp_provider_connection WHERE id = 1").fetchone()
        assert prov == ("openai_chat",)
        prov_cols = {row[1] for row in conn.execute("PRAGMA table_info(yp_provider_connection)")}
        assert "ca_bundle_path" not in prov_cols
        model_row = conn.execute(
            "SELECT provider_id, external_id, model_kind, verified_capabilities, probe_status FROM yp_model_catalog WHERE id = 1"
        ).fetchone()
        assert model_row is not None
        assert model_row[0] == 1
        assert model_row[1] == "Qwen3-VL"
        assert model_row[2] == "chat"
        assert json.loads(model_row[3]) == ["text"]
        assert model_row[4] == "verified"
        assert conn.execute("SELECT COUNT(*) FROM yp_model_default_slot WHERE slot = 'ocr_default'").fetchone()[0] == 0

    _run_alembic(db_path, "downgrade", "114")
    with sqlite3.connect(db_path) as conn:
        tables = {row[0] for row in conn.execute("SELECT name FROM sqlite_master WHERE type='table'")}
        assert "yp_model_endpoint" in tables
        ep_row = conn.execute("SELECT model_id, provider_id, external_id FROM yp_model_endpoint WHERE model_id = 1").fetchone()
        assert ep_row == (1, 1, "Qwen3-VL")

    _run_alembic(db_path, "upgrade", "head")
    _run_alembic(db_path, "check")



def test_drop_provider_verify_ssl_migration_116_roundtrip(tmp_path: Path) -> None:
    """验证 116 迁移移除 yp_provider_connection.verify_ssl 并支持可逆降级。"""
    db_path = tmp_path / "provider-116.db"

    _run_alembic(db_path, "upgrade", "115")
    with sqlite3.connect(db_path) as conn:
        cols_115 = {row[1] for row in conn.execute("PRAGMA table_info(yp_provider_connection)")}
        assert "verify_ssl" in cols_115

    _run_alembic(db_path, "upgrade", "116")
    with sqlite3.connect(db_path) as conn:
        cols_116 = {row[1] for row in conn.execute("PRAGMA table_info(yp_provider_connection)")}
        assert "verify_ssl" not in cols_116

    _run_alembic(db_path, "downgrade", "115")
    with sqlite3.connect(db_path) as conn:
        cols_back = {row[1] for row in conn.execute("PRAGMA table_info(yp_provider_connection)")}
        assert "verify_ssl" in cols_back

    _run_alembic(db_path, "upgrade", "head")
    _run_alembic(db_path, "check")


def test_worker_runtime_migration_117_roundtrip(tmp_path: Path) -> None:
    """验证 117 迁移清理 yp_aps_tasks、新增 yp_distributed_lease、心跳水位列与热路径索引并支持可逆降级。"""
    db_path = tmp_path / "worker-117.db"

    _run_alembic(db_path, "upgrade", "116")
    with sqlite3.connect(db_path) as conn:
        tables_116 = {row[0] for row in conn.execute("SELECT name FROM sqlite_master WHERE type='table'")}
        assert "yp_aps_tasks" in tables_116
        assert "yp_distributed_lease" not in tables_116

    _run_alembic(db_path, "upgrade", "117")
    with sqlite3.connect(db_path) as conn:
        tables_117 = {row[0] for row in conn.execute("SELECT name FROM sqlite_master WHERE type='table'")}
        assert "yp_aps_tasks" not in tables_117
        assert "yp_distributed_lease" in tables_117
        hb_cols = {row[1] for row in conn.execute("PRAGMA table_info(yp_run_worker_heartbeat)")}
        assert {"hostname", "max_concurrency", "active_runs", "draining"} <= hb_cols
        run_indexes = {row[1] for row in conn.execute("PRAGMA index_list(yp_agent_run)")}
        assert {"ix_yp_agent_run_state_lease_expires", "ix_yp_agent_run_state_queue_expires"} <= run_indexes
        int_indexes = {row[1] for row in conn.execute("PRAGMA index_list(yp_run_interrupt)")}
        assert {"ix_yp_run_interrupt_state_kind_created", "ix_yp_run_interrupt_state_expires"} <= int_indexes
        eval_indexes = {row[1] for row in conn.execute("PRAGMA index_list(yp_prompt_evaluation)")}
        assert {"ix_yp_prompt_eval_state_saved_id", "ix_yp_prompt_eval_state_lease_expires"} <= eval_indexes

    _run_alembic(db_path, "downgrade", "116")
    with sqlite3.connect(db_path) as conn:
        tables_back = {row[0] for row in conn.execute("SELECT name FROM sqlite_master WHERE type='table'")}
        assert "yp_aps_tasks" in tables_back
        assert "yp_distributed_lease" not in tables_back
        hb_cols_back = {row[1] for row in conn.execute("PRAGMA table_info(yp_run_worker_heartbeat)")}
        assert not ({"hostname", "max_concurrency", "active_runs", "draining"} & hb_cols_back)

    _run_alembic(db_path, "upgrade", "head")
    _run_alembic(db_path, "check")


def test_drop_observability_schema_migration_118_roundtrip(tmp_path: Path) -> None:
    """验证 118 迁移删除 yp_model_call_record 表与 yp_agent_run.context_budget 列并支持可逆降级。"""
    db_path = tmp_path / "observability-118.db"

    _run_alembic(db_path, "upgrade", "117")
    with sqlite3.connect(db_path) as conn:
        tables_117 = {row[0] for row in conn.execute("SELECT name FROM sqlite_master WHERE type='table'")}
        assert "yp_model_call_record" in tables_117
        run_cols_117 = {row[1] for row in conn.execute("PRAGMA table_info(yp_agent_run)")}
        assert "context_budget" in run_cols_117

    _run_alembic(db_path, "upgrade", "118")
    with sqlite3.connect(db_path) as conn:
        tables_118 = {row[0] for row in conn.execute("SELECT name FROM sqlite_master WHERE type='table'")}
        assert "yp_model_call_record" not in tables_118
        run_cols_118 = {row[1] for row in conn.execute("PRAGMA table_info(yp_agent_run)")}
        assert "context_budget" not in run_cols_118

    _run_alembic(db_path, "downgrade", "117")
    with sqlite3.connect(db_path) as conn:
        tables_back = {row[0] for row in conn.execute("SELECT name FROM sqlite_master WHERE type='table'")}
        assert "yp_model_call_record" in tables_back
        run_cols_back = {row[1] for row in conn.execute("PRAGMA table_info(yp_agent_run)")}
        assert "context_budget" in run_cols_back

    _run_alembic(db_path, "upgrade", "head")
    _run_alembic(db_path, "check")


def test_drop_unused_run_event_index_migration_119_roundtrip(tmp_path: Path) -> None:
    """验证 119 迁移删除废弃索引 ix_run_event_type_created 并支持可逆降级。"""
    db_path = tmp_path / "run-event-index-119.db"

    _run_alembic(db_path, "upgrade", "118")
    with sqlite3.connect(db_path) as conn:
        indexes_118 = {row[1] for row in conn.execute("PRAGMA index_list(yp_agent_run_event)")}
        assert "ix_run_event_type_created" in indexes_118

    _run_alembic(db_path, "upgrade", "119")
    with sqlite3.connect(db_path) as conn:
        indexes_119 = {row[1] for row in conn.execute("PRAGMA index_list(yp_agent_run_event)")}
        assert "ix_run_event_type_created" not in indexes_119

    _run_alembic(db_path, "downgrade", "118")
    with sqlite3.connect(db_path) as conn:
        indexes_back = {row[1] for row in conn.execute("PRAGMA index_list(yp_agent_run_event)")}
        assert "ix_run_event_type_created" in indexes_back

    _run_alembic(db_path, "upgrade", "head")
    _run_alembic(db_path, "check")


def test_drop_sandbox_lease_jupyter_context_id_migration_120_roundtrip(tmp_path: Path) -> None:
    """验证 120 迁移删除废弃列 yp_sandbox_lease.jupyter_context_id 并支持可逆降级。"""
    db_path = tmp_path / "sandbox-lease-120.db"

    _run_alembic(db_path, "upgrade", "119")
    with sqlite3.connect(db_path) as conn:
        cols_119 = {row[1] for row in conn.execute("PRAGMA table_info(yp_sandbox_lease)")}
        assert "jupyter_context_id" in cols_119

    _run_alembic(db_path, "upgrade", "120")
    with sqlite3.connect(db_path) as conn:
        cols_120 = {row[1] for row in conn.execute("PRAGMA table_info(yp_sandbox_lease)")}
        assert "jupyter_context_id" not in cols_120

    _run_alembic(db_path, "downgrade", "119")
    with sqlite3.connect(db_path) as conn:
        cols_back = {row[1] for row in conn.execute("PRAGMA table_info(yp_sandbox_lease)")}
        assert "jupyter_context_id" in cols_back

    _run_alembic(db_path, "upgrade", "head")
    _run_alembic(db_path, "check")


def test_drop_legacy_tool_environment_build_columns_migration_123_roundtrip(tmp_path: Path) -> None:
    """验证 123 迁移清理 yp_user_tool_version 的 6 个废弃动态构建列、归一化 pending/building 状态并支持可逆降级。"""
    db_path = tmp_path / "tool-env-123.db"
    legacy_cols = {
        "environment_spec_hash",
        "environment_key",
        "environment_manifest",
        "environment_lease_token",
        "environment_lease_expires_at",
        "environment_attempts",
    }

    _run_alembic(db_path, "upgrade", "122")
    with sqlite3.connect(db_path) as conn:
        cols_122 = {row[1] for row in conn.execute("PRAGMA table_info(yp_user_tool_version)")}
        assert legacy_cols <= cols_122

    _run_alembic(db_path, "upgrade", "123")
    with sqlite3.connect(db_path) as conn:
        cols_123 = {row[1] for row in conn.execute("PRAGMA table_info(yp_user_tool_version)")}
        assert not (legacy_cols & cols_123)

    _run_alembic(db_path, "downgrade", "122")
    with sqlite3.connect(db_path) as conn:
        cols_back = {row[1] for row in conn.execute("PRAGMA table_info(yp_user_tool_version)")}
        assert legacy_cols <= cols_back

    _run_alembic(db_path, "upgrade", "head")
    _run_alembic(db_path, "check")


def test_run_step_snapshot_migration_129_roundtrip(tmp_path: Path) -> None:
    """验证 129 迁移创建单库事务步骤快照表 yp_run_step_snapshot 及其复合索引，并支持可逆降级。"""
    db_path = tmp_path / "run-step-snapshot-129.db"

    _run_alembic(db_path, "upgrade", "128")
    with sqlite3.connect(db_path) as conn:
        tables_128 = {row[0] for row in conn.execute("SELECT name FROM sqlite_master WHERE type='table'")}
        assert "yp_run_step_snapshot" not in tables_128

    _run_alembic(db_path, "upgrade", "129")
    with sqlite3.connect(db_path) as conn:
        tables_129 = {row[0] for row in conn.execute("SELECT name FROM sqlite_master WHERE type='table'")}
        assert "yp_run_step_snapshot" in tables_129
        cols = {row[1] for row in conn.execute("PRAGMA table_info(yp_run_step_snapshot)")}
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
        } <= cols
        idxs = {row[1] for row in conn.execute("PRAGMA index_list(yp_run_step_snapshot)")}
        assert {
            "ix_yp_run_step_snapshot_thread_id",
            "ix_yp_run_step_snapshot_run_id",
            "ix_yp_run_step_snapshot_owner_id",
            "ix_yp_run_step_snapshot_thread_created_id",
            "ix_yp_run_step_snapshot_run_step",
        } <= idxs

    _run_alembic(db_path, "downgrade", "128")
    with sqlite3.connect(db_path) as conn:
        tables_back = {row[0] for row in conn.execute("SELECT name FROM sqlite_master WHERE type='table'")}
        assert "yp_run_step_snapshot" not in tables_back

    _run_alembic(db_path, "upgrade", "head")
    _run_alembic(db_path, "check")
